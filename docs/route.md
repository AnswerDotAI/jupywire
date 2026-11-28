---
title: Client message routing
description: Transport-independent request routing, execution streaming, stdin handling, and pull queues
order: 2
module: jupywire.route
---

`RouterOps` is a mixin for async Jupyter kernel clients. A subclass supplies `execute`, `send`, and `session`, and passes every inbound channel-stamped message dict to `route`.

## Execution and requests

`run` sends an `execute_request` immediately and yields every parented shell, control, and iopub message until both `execute_reply` and idle status arrive. `reply` awaits only the `execute_reply`, and `exec_outs` collects rendered nbformat outputs. Use `request`, `shell`, and `control` for arbitrary protocol requests.

```python
async for msg in client.run("print('hi')"):
    if msg["msg_type"] == "stream":
        print(msg["content"]["text"], end="")

rep = await client.reply("x = 42")
outs = await client.exec_outs("x * 2")
```

{{< doc RouterOps >}}

{{< doc RouterOps.route >}}

{{< doc RouterOps.run >}}

{{< doc RouterOps.reply >}}

{{< doc RouterOps.exec_outs >}}

{{< doc RouterOps.request >}}

{{< doc RouterOps.shell >}}

{{< doc RouterOps.control >}}

## Interactive requests and comms

Typed helpers wrap common shell requests, stdin replies, and comm messages.

{{< doc RouterOps.complete >}}

{{< doc RouterOps.inspect >}}

{{< doc RouterOps.check >}}

{{< doc RouterOps.history >}}

{{< doc RouterOps.input >}}

{{< doc RouterOps.comm_open >}}

{{< doc RouterOps.comm_msg >}}

## Pull adapter and failure handling

`JmsgQueues` registers itself as `kc.on_jmsg` and `kc.jmsgq`, buffering inbound messages into per-channel asyncio queues. Call `fail_waiters` on transport loss or close; kernel death fails waiters with `DeadKernelError`.

{{< doc JmsgQueues >}}

{{< doc JmsgQueues.get >}}

{{< doc JmsgQueues.jmsg_for >}}

{{< doc RouterOps.fail_waiters >}}

{{< doc DeadKernelError >}}
