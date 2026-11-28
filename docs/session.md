---
title: Wire protocol and connections
description: Jupyter message signing, frame serialization, websocket frames, and connection files
order: 1
module: jupywire.session
---

`jupywire.session` implements Jupyter protocol 5.3 message creation, HMAC signing, and wire serialization without traitlets. `jupywire.connect` writes 0600 connection files with automatic free-port selection.

Import `jupywire.session` explicitly (`jupywire` does not re-export its submodules at top level).

```python
from jupywire.session import *
```

## Wire-format sessions

Create one `Session` per client or kernel identity. Call `msg` to construct a message dict, `serialize` to sign and pack it into ZMQ frames, and `feed_identities` followed by `deserialize` to verify and unpack inbound frames.

```python
sess = Session(key=b"secret")
m = sess.msg("execute_request", {"code": "1 + 1", "silent": False})
frames = sess.serialize(m)
idents, rest = sess.feed_identities(frames)
decoded = sess.deserialize(rest)
```

{{< doc Session >}}

{{< doc Session.msg >}}

{{< doc Session.serialize >}}

{{< doc Session.deserialize >}}

{{< doc Session.sign >}}

{{< doc Session.feed_identities >}}

## Websocket frames

`to_frame` and `from_frame` convert between message dicts and the Jupyter websocket framing used by `jupygate` and `rustygate`. Messages carrying binary buffers serialize as binary frames; all other messages serialize as JSON text frames.

{{< doc to_frame >}}

{{< doc from_frame >}}

## Connection files

{{< doc jupywire.connect.write_connection_file >}}

## Helpers

{{< doc extract_header >}}

{{< doc validate_string_dict >}}

{{< doc dumps >}}

{{< doc loads >}}
