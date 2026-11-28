---
title: Evaluation helpers
description: High-level kernel evaluation, expression parsing, and namespace pushing
order: 3
module: jupywire.ops
---

`EvalOps` is a mixin layered on top of a kernel client's `reply` and `execute` seams. It adds Python-level remote calls (`eval`, `eval_expr`, `user_exprs`, `ipy`, `retr`) and fire-and-forget namespace injection (`xpush`, `xenv`).

## Calling into a kernel

Pass `sidecar_=True` to route small out-of-band calls through the kernel's persistent sidecar subshell while the main shell is busy. `ipy`, `retr`, and `xpush` default `sidecar_=True`; `eval` defaults `sidecar_=False`.

```python
val = await client.eval_expr("len(df)")
await client.eval("process_batch", batch_id=3)
client.xpush(threshold=0.5)
client.xenv(LOG_LEVEL="DEBUG")
```

{{< doc EvalOps >}}

{{< doc EvalOps.eval >}}

{{< doc EvalOps.eval_expr >}}

{{< doc EvalOps.user_exprs >}}

{{< doc EvalOps.ipy >}}

{{< doc EvalOps.retr >}}

{{< doc EvalOps.xpush >}}

{{< doc EvalOps.xenv >}}

## Helpers

{{< doc EvalError >}}

{{< doc iopub_msgs >}}

{{< doc parent_id >}}

{{< doc parse_expr >}}

{{< doc try_eval >}}
