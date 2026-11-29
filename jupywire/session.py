r"""Jupyter protocol 5.3 message construction, HMAC signing, ZMQ frame serialization, and websocket framing without traitlets.

```{python}
sess = Session(key=b"secret")
m = sess.msg("execute_request", {"code": "1 + 1", "silent": False})
frames = sess.serialize(m)
idents, rest = sess.feed_identities(frames)
decoded = sess.deserialize(rest)
```

Adapted from `jupyter_client.session` (BSD-3-Clause, Copyright (c) Jupyter Development Team; see the README Credits section) and wire-compatible with it: identical `<IDS|MSG>` delimiter, hex HMAC signature, header/parent/metadata/content JSON frames, raw trailing buffer frames, and `"Duplicate Signature"` replay check. Deliberate simplifications do not alter wire bytes: header dates stay ISO-8601 strings on `deserialize`, protocol v4 adaptation and fork guards are omitted, and socket `send`/`recv` live on transports.

Methods raise `ValueError` for unsupported signature schemes or digests, missing `DELIM`, unsigned/duplicate/invalid signatures, or non-string dict entries; `extract_header` raises `KeyError` when a dict has neither `header` nor `msg_id`; and `serialize`/`deserialize` raise `TypeError` for invalid content types or frame lists shorter than five elements.
"""
# - order: 1
# - title: Wire protocol sessions

import hashlib, hmac, json, os, struct, uuid
from datetime import datetime, timezone
from fastcore.basics import xdumps, revive_dates
from fastcore.nbio import jupyter_json_default

__all__ = [
    "Session",
    "to_frame", "from_frame",
    "extract_header", "validate_string_dict", "dumps", "loads",
    "DELIM", "protocol_version",
]

DELIM = b"<IDS|MSG>"
protocol_version = "5.3"


class Session:
    """Build, HMAC-sign, serialize, and deserialize Jupyter protocol messages for one identity.

    Create one `Session` per client or kernel identity. Call `msg` to construct a message dict, `serialize` to sign and pack ZMQ frames, and `feed_identities` followed by `deserialize` to verify and unpack inbound frames.
    """

    def __init__(
        self,
        key: bytes | None = None,              # HMAC signing key (`None` generates a random key; `b""` disables signing)
        signature_scheme: str = "hmac-sha256", # HMAC algorithm named `"hmac-<digest>"` from `hashlib.algorithms_available`
        username: str = "",                    # Header `username` (defaults to `$USER` or `"username"`)
        session: str | None = None,            # Session UUID string (generates a fresh UUID4 when omitted)
        digest_history_size: int = 2**16,      # Max seen signatures retained for replay protection (`0` disables history)
    ):
        self.session = session or str(uuid.uuid4())
        self.username = username or os.environ.get("USER", "username")
        self.metadata = {}
        if key is None: key = uuid.uuid4().hex.encode("ascii")  # jupyter_client parity: a fresh random key when unspecified
        if key:
            if not signature_scheme.startswith("hmac-"): raise ValueError(f"unsupported signature scheme: {signature_scheme!r}")
            digest = signature_scheme.removeprefix("hmac-")
            if digest not in hashlib.algorithms_available: raise ValueError(f"unsupported digest: {digest!r}")
            self.auth = hmac.HMAC(key, digestmod=getattr(hashlib, digest))
        else: self.auth = None
        self.digest_history = set()
        self.digest_history_size = digest_history_size
        self.message_count = 0
        self.pack, self.unpack = json_packer, json.loads

    def msg(
        self,
        msg_type: str,                   # Jupyter message type (e.g. `"execute_request"`)
        content: dict | None = None,     # Message payload dict
        parent: dict | None = None,      # Parent message or header dict extracted via `extract_header`
        header: dict | None = None,      # Explicit header dict (generated via `msg_header` when omitted)
        metadata: dict | None = None,    # Per-message metadata merged over `self.metadata`
    ) -> dict:                           # Pre-wire message dict with `header`, `msg_id`, `msg_type`, `parent_header`, `metadata`, `content`
        "Build a pre-wire Jupyter message dict ready for `serialize` or `to_frame`."
        header = self.msg_header(msg_type) if header is None else header
        parent_h = {} if parent is None else extract_header(parent)
        msg = dict(header=header, msg_id=header["msg_id"], msg_type=header["msg_type"], parent_header=parent_h,
            content=content or {}, metadata=self.metadata.copy())
        if metadata is not None: msg["metadata"].update(metadata)
        return msg

    def serialize(
        self,
        msg: dict,                                    # Message dict from `msg` (`content` may be `dict`, `str`, `bytes`, or `None`)
        ident: list[bytes] | bytes | None = None,     # Optional ZMQ routing identity frame(s) prepended before `DELIM`
    ) -> list[bytes]:                                 # `[ident..., DELIM, signature, p_header, p_parent, p_metadata, p_content]`
        "Sign and pack `msg` into a list of ZMQ wire frames."
        content = msg.get("content", {})
        if content is None: content = self.pack({})
        elif isinstance(content, dict): content = self.pack(content)
        elif isinstance(content, str): content = content.encode("utf8")
        elif not isinstance(content, bytes): raise TypeError(f"content incorrect type: {type(content)}")
        real_message = [self.pack(msg["header"]), self.pack(msg["parent_header"]), self.pack(msg["metadata"]), content]
        to_send = list(ident) if isinstance(ident, list) else [ident] if ident is not None else []
        to_send.append(DELIM)
        to_send.append(self.sign(real_message))
        to_send.extend(real_message)
        return to_send

    def feed_identities(
        self,
        msg_list: list,    # Raw ZMQ frame list containing `DELIM`
        copy: bool = True, # Retained for `jupyter_client` signature parity
    ) -> tuple[list[bytes], list]: # `(identities, remainder_after_delim)`
        "Split a received ZMQ frame list at `DELIM` into routing identities and message frames."
        for idx, m in enumerate(msg_list):
            if _bytes(m) == DELIM: return [bytes(_bytes(i)) for i in msg_list[:idx]], msg_list[idx + 1:]
        raise ValueError("DELIM not in msg_list")

    def deserialize(
        self,
        msg_list: list,       # `[signature, p_header, p_parent, p_metadata, p_content, *buffers]` after `feed_identities`
        content: bool = True, # Unpack JSON `content` and record signature in replay history (`False` peeks raw bytes without recording)
        copy: bool = True,    # Retained for `jupyter_client` signature parity
    ) -> dict:                # Message dict with `header`, `msg_id`, `msg_type`, `parent_header`, `metadata`, `content`, `buffers`
        """Verify the HMAC signature and unpack ZMQ message frames into a message dict.

        Trailing frames beyond element 5 are returned under `buffers` as `memoryview` objects.
        """
        msg_list = [_bytes(m) for m in msg_list[:5]] + list(msg_list[5:])
        if self.auth is not None:
            signature = msg_list[0]
            if not signature: raise ValueError("Unsigned Message")
            if signature in self.digest_history: raise ValueError("Duplicate Signature: %r" % signature)
            if content: self._add_digest(signature)  # only record when unpacking, not peeking
            if not hmac.compare_digest(signature, self.sign(msg_list[1:5])): raise ValueError("Invalid Signature: %r" % signature)
        if len(msg_list) < 5: raise TypeError("malformed message, must have at least 5 elements")
        header = self.unpack(msg_list[1])
        content_v = self.unpack(msg_list[4]) if content else msg_list[4]
        bufs = [memoryview(_bytes(b)) for b in msg_list[5:]]
        return dict(header=header, msg_id=header["msg_id"], msg_type=header["msg_type"], parent_header=self.unpack(msg_list[2]),
            metadata=self.unpack(msg_list[3]), content=content_v, buffers=bufs)

    def sign(
        self,
        msg_list: list, # Packed `[p_header, p_parent, p_metadata, p_content]` frames
    ) -> bytes:         # Hex-encoded HMAC digest, or `b""` when unauthenticated
        "Compute the hex HMAC digest over the four packed message frames."
        if self.auth is None: return b""
        h = self.auth.copy()
        for m in msg_list: h.update(_bytes(m))
        return h.hexdigest().encode()

    def msg_header(
        self,
        msg_type: str, # Jupyter message type
    ) -> dict:         # Fresh header dict with `msg_id`, `msg_type`, `username`, `session`, UTC `date`, and `version`
        "Create a new protocol 5.3 header dict using the next `msg_id`."
        return dict(msg_id=self.msg_id, msg_type=msg_type, username=self.username, session=self.session,
            date=utcnow(), version=protocol_version)

    @property
    def msg_id(self) -> str:
        "Return a unique `<session>_<pid>_<counter>` message ID and increment `message_count`."
        n = self.message_count
        self.message_count += 1
        return f"{self.session}_{os.getpid()}_{n}"

    @property
    def bsession(self) -> bytes:
        "Session identifier encoded as ASCII bytes."
        return self.session.encode("ascii")

    def _add_digest(self, signature: bytes):
        if self.digest_history_size == 0: return
        self.digest_history.add(signature)
        if len(self.digest_history) > self.digest_history_size:
            import random
            to_cull = random.sample(tuple(sorted(self.digest_history)), len(self.digest_history) // 10)
            self.digest_history.difference_update(to_cull)


"""## Websocket frames

Convert between Jupyter message dicts and the websocket framing used by `jupygate` and `rustygate`. Messages with non-empty `buffers` serialize as binary frames with a big-endian offset table; all other messages serialize as JSON text frames.
"""


def to_frame(
    msg: dict, # Jupyter message dict (optional `buffers` sequence of bytes-like objects)
) -> str | bytes: # JSON text frame when bufferless, or binary frame carrying JSON header plus raw buffers
    "Encode a message dict into a Jupyter websocket text or binary frame."
    body = dumps({k: v for k, v in msg.items() if k != "buffers"})
    if not msg.get("buffers"): return body
    parts = [body.encode("utf8"), *(bytes(b) for b in msg["buffers"])]
    offs = [4 * (len(parts) + 1)]
    for p in parts[:-1]: offs.append(offs[-1] + len(p))
    return b"".join([struct.pack(f"!{len(parts)+1}I", len(parts), *offs), *parts])


def from_frame(
    data: str | bytes, # Inbound websocket text (`str`) or binary (`bytes`/`bytearray`) frame
) -> dict:             # Decoded message dict with `buffers` always present as a list of `memoryview`s
    "Decode a Jupyter websocket text or binary frame into a message dict."
    if not isinstance(data, (bytes, bytearray)): return {"buffers": [], **loads(data)}
    n = struct.unpack("!I", data[:4])[0]
    offs = [*struct.unpack(f"!{n}I", data[4:4 * (n + 1)]), None]
    body, *bufs = [data[a:b] for a, b in zip(offs[:-1], offs[1:])]
    return {**loads(body.decode("utf8")), "buffers": [memoryview(b) for b in bufs]}


"""## Helpers"""


def extract_header(
    msg_or_header: dict, # Full message dict, bare header dict, or empty dict
) -> dict:               # Extracted header dict (or `{}` when input is empty)
    "Return the header dict from a message dict or bare header."
    if not msg_or_header: return {}
    if "header" in msg_or_header: return msg_or_header["header"]
    if "msg_id" in msg_or_header: return msg_or_header
    raise KeyError("no header found")


def validate_string_dict(
    dct: dict[str, str], # Mapping to validate
) -> None:
    "Verify that every key and value in `dct` is a `str`, raising `ValueError` otherwise."
    for k, v in dct.items():
        if not isinstance(k, str): raise ValueError("key %r in dict must be a string" % k)
        if not isinstance(v, str): raise ValueError("value %r in dict must be a string" % v)


def dumps(
    msg: dict, # Message dict to serialize
) -> str:      # JSON string using `fastcore.basics.xdumps`
    "Serialize a Jupyter message dict to JSON text."
    return xdumps(msg)


def loads(
    s: str, # JSON string representing a Jupyter message
):          # Decoded object with `header` and `parent_header` ISO dates revived
    "Deserialize a JSON message string and revive dates in `header` and `parent_header`."
    msg = json.loads(s)
    if isinstance(msg, dict):
        for k in ("header", "parent_header"):
            if isinstance(msg.get(k), dict): msg[k] = revive_dates(msg[k])
    return msg


def utcnow() -> datetime: return datetime.now(timezone.utc)


def json_packer(obj) -> bytes:
    return json.dumps(obj, default=jupyter_json_default, ensure_ascii=False, allow_nan=False,
        separators=(",", ":")).encode("utf8", errors="surrogateescape")


def _bytes(m) -> bytes:
    "A frame as bytes, whether it arrived as bytes or a non-copying frame (e.g. zmq.Frame), without importing any transport."
    return m if isinstance(m, bytes) else m.bytes


r"""#| hide
```{python}
_m = {"header": {"msg_id": "1", "msg_type": "display_data"}, "parent_header": {}, "metadata": {}, "content": {}, "buffers": [b"abc"]}
_rt = from_frame(to_frame(_m))
assert _rt["header"]["msg_id"] == "1" and bytes(_rt["buffers"][0]) == b"abc"
```
"""
