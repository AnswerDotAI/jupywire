r"""Write Jupyter kernel connection files (`0600`) with automatic free-port selection.

```python
from jupywire.connect import write_connection_file

fname, cfg = write_connection_file(key=b"secret")
```

Adapted from `jupyter_client.connect` (BSD-3-Clause, Copyright (c) Jupyter Development Team; see the README Credits section). Omits CurveZMQ key support, defaults `ip` to `127.0.0.1` instead of probing local interfaces, and opens the file directly with permissions `0600`.
"""
# - order: 2
# - title: Connection files

import json, os, socket, stat, tempfile

__all__ = ["write_connection_file"]


def write_connection_file(
    fname: str | None = None,          # Target JSON path (creates a temporary `.json` file when omitted)
    shell_port: int = 0,               # Shell channel port (`0` selects a free port)
    iopub_port: int = 0,               # IOPub channel port (`0` selects a free port)
    stdin_port: int = 0,               # Stdin channel port (`0` selects a free port)
    hb_port: int = 0,                  # Heartbeat channel port (`0` selects a free port)
    control_port: int = 0,             # Control channel port (`0` selects a free port)
    ip: str = "",                      # Bind address (defaults to `"127.0.0.1"`)
    key: bytes = b"",                  # HMAC signing key written as a decoded UTF-8 string
    transport: str = "tcp",            # Transport protocol (`"tcp"` binds ephemeral sockets; `"ipc"` picks unused sequential suffixes)
    signature_scheme: str = "hmac-sha256", # Message signature scheme written to the connection JSON
    kernel_name: str = "",             # Optional kernelspec name stored in the file
    **kwargs,                          # Extra key-value entries merged into the connection dict
) -> tuple[str, dict]:                 # `(written_path, connection_dict)`
    """Write a Jupyter connection JSON file (`0600`), picking free ports for any left `0`.

    Creates the file with mode `0600` because it stores the kernel signing key. On POSIX systems, sets the sticky bit on the parent directory when permissions allow.
    """
    if not ip: ip = "127.0.0.1"
    if not fname:
        fd, fname = tempfile.mkstemp(".json")
        os.close(fd)
    ports, sockets = [], []
    ports_needed = sum(int(p <= 0) for p in (shell_port, iopub_port, stdin_port, control_port, hb_port))
    if transport == "tcp":
        for _ in range(ports_needed):
            sock = socket.socket()
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, b"\0" * 8)  # 8 null bytes = struct.pack('ii', (0,0))
            sock.bind((ip, 0))
            sockets.append(sock)
        for sock in sockets:
            port = sock.getsockname()[1]
            sock.close()
            ports.append(port)
    else:  # ipc: sequentially numbered paths that don't exist yet
        N = 1
        for _ in range(ports_needed):
            while os.path.exists(f"{ip}-{N!s}"): N += 1
            ports.append(N)
            N += 1
    if shell_port <= 0: shell_port = ports.pop(0)
    if iopub_port <= 0: iopub_port = ports.pop(0)
    if stdin_port <= 0: stdin_port = ports.pop(0)
    if control_port <= 0: control_port = ports.pop(0)
    if hb_port <= 0: hb_port = ports.pop(0)
    cfg = dict(shell_port=shell_port, iopub_port=iopub_port, stdin_port=stdin_port, control_port=control_port,
        hb_port=hb_port, ip=ip, key=key.decode(), transport=transport, signature_scheme=signature_scheme, kernel_name=kernel_name)
    cfg.update(kwargs)
    with _secure_open(fname) as f: f.write(json.dumps(cfg, indent=2))
    if hasattr(stat, "S_ISVTX"):
        # sticky-bit the parent dir, so only the owner can remove the file (EPERM etc suppressed: we may not own the dir)
        runtime_dir = os.path.dirname(fname)
        if runtime_dir:
            try: os.chmod(runtime_dir, os.stat(runtime_dir).st_mode | stat.S_ISVTX)
            except OSError: pass
    return fname, cfg


def _secure_open(fname: str):
    "Open `fname` for writing, created 0600 (the file carries the kernel's signing key)."
    return os.fdopen(os.open(fname, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600), "w")
