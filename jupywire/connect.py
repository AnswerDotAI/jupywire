r"""Write Jupyter kernel connection files (`0600`) with automatic free-port selection.

```python
from jupywire.connect import write_connection_file

fname, cfg = write_connection_file(key=b"secret")
```

Adapted from `jupyter_client.connect` (BSD-3-Clause, Copyright (c) Jupyter Development Team; see the README Credits section). Omits CurveZMQ key support, defaults `ip` to `127.0.0.1` instead of probing local interfaces, and replaces the file with permissions `0600`.
"""
# - order: 2
# - title: Connection files

import json, os, socket, stat, tempfile
from contextlib import ExitStack
from fastcore.xtras import atomic_save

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
    ports = dict(shell_port=shell_port, iopub_port=iopub_port, stdin_port=stdin_port, control_port=control_port, hb_port=hb_port)
    # Keep sockets bound until every missing port has been assigned.
    with ExitStack() as sockets:
        for name, port in ports.items():
            if port > 0: continue
            if transport == 'tcp':
                while True:
                    sock = sockets.enter_context(socket.socket())
                    sock.bind((ip, 0))
                    port = sock.getsockname()[1]
                    if port not in ports.values(): break
            else:
                port = 1
                while port in ports.values() or os.path.exists(f'{ip}-{port}'): port += 1
            ports[name] = port
    cfg = dict(ports, ip=ip, key=key.decode(), transport=transport, signature_scheme=signature_scheme, kernel_name=kernel_name, **kwargs)
    data = json.dumps(cfg, indent=2)
    target = atomic_save(fname, mode='w') if fname else tempfile.NamedTemporaryFile('w', suffix='.json', delete=False)
    with target as f: f.write(data)
    fname = fname or f.name
    runtime_dir = os.path.dirname(fname)
    if runtime_dir and hasattr(stat, "S_ISVTX"):
        # The sticky bit restricts deletion in shared directories. We may not own the directory.
        try: os.chmod(runtime_dir, os.stat(runtime_dir).st_mode | stat.S_ISVTX)
        except OSError: pass
    return fname, cfg
