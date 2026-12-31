r"""High-level kernel evaluation, expression parsing, and namespace helpers over a client's `reply` and `execute` seams.

`EvalOps` is a mixin for kernel clients (such as `conkernelclient.ConKernelClient` and `jupyasyncclient.JupyAsyncKernelClient`) that supply `reply(code, user_expressions=, timeout=, **kw)` and `execute(code, **kw)`. Pass `sidecar_=True` to route small out-of-band calls through the kernel's persistent `sidecar` subshell while the main shell is busy (`retr` and `xpush` default `sidecar_=True`; `eval` defaults `sidecar_=False`).

```python
val = await client.eval_expr("len(df)")
await client.eval("process_batch", batch_id=3)
client.xpush(threshold=0.5)
client.xenv(LOG_LEVEL="DEBUG")
```

`eval_expr` raises `EvalError` when the kernel raises; `eval` raises `EvalException` if the client cannot execute (such as a stopped kernel) and otherwise returns `"timeout"` or a stripped traceback string.
"""
# - order: 4
# - title: Evaluation helpers

from ast import literal_eval
from fastcore.utils import rtoken_hex, nested_idx
from fastcore.ansi import strip_ansi
from fastcore.nbio import preferred_out

__all__ = [
    "EvalOps",
    "EvalError", "EvalException",
    "parse_expr", "parent_id", "iopub_msgs", "output_types",
]

output_types = {'stream', 'execute_result', 'display_data', 'error'}


class EvalOps:
    """Mixin adding remote evaluation and fire-and-forget namespace writes over `reply` and `execute`.

    Subclasses implement `reply` and `execute`.
    """

    async def _eval_one(self, expr, code, timeout, **kwargs):
        reply = await self.user_exprs({'_': expr}, code, timeout, **kwargs)
        return reply['user_expressions']['_'] if reply['status'] == 'ok' else reply

    async def eval(
        self,
        func: str,                  # Kernel-side callable expression (or variable name when `call_=False`)
        *args,                      # Positional arguments serialized via `repr` into the kernel call
        timeout_: float = 60,       # Reply timeout in seconds
        literal_: bool = True,      # Parse Python literals with `parse_expr` (`False` returns raw string output)
        sidecar_: bool = False,     # Run on the persistent `"sidecar"` subshell instead of the main shell
        call_: bool = True,         # Call `func(*args, **kwargs)` (`False` evaluates `func` as an expression directly)
        msg_id_: str | None = None, # Explicit `msg_id` forwarded to `reply`
        **kwargs,                   # Keyword arguments serialized via `repr` into the kernel call
    ):                              # Reconstructed result, `"timeout"`, or stripped traceback string on kernel error
        """Run `func(*args, **kwargs)` in the kernel (awaiting coroutines) and return its reconstructed value.

        A bare variable goes straight to `user_expressions`. Calls and other expressions run as cell code to allow top-level `await`. Both use `store_history=False` and `stop_on_error=False`. Raises `EvalException` if `reply` fails with `TypeError` (such as a stopped kernel).
        """
        expr, code = func, ''
        if call_ or not func.isidentifier():
            vname = f'__{rtoken_hex(4)}'
            expr, code = f"globals().pop('{vname}')", f'{vname} = {func}'
            if call_: code = rf'''import asyncio
{code}(*{args!r}, **{kwargs!r})
if asyncio.iscoroutine({vname}): {vname} = await {vname}'''
        sub = 'sidecar' if sidecar_ else None
        try: cts = await self._eval_one(expr, code, timeout_, msg_id=msg_id_, subshell_id=sub, stop_on_error=False)
        except TimeoutError: return 'timeout'
        except TypeError as e: raise EvalException(f"Eval failed: {e}")  # e.g. kernel not running
        if cts['status'] != 'ok':
            if tb := cts.get('traceback'): return strip_ansi('\n'.join(tb))
            detail = ' '.join(filter(None, (cts.get('ename'), cts.get('evalue'))))
            return f"{cts['status']}: {detail}" if detail else cts['status']
        res = cts.get('data')
        if not res: return res
        res = preferred_out(res, html1st=False)[1]
        return parse_expr(res) if literal_ else res

    async def eval_expr(
        self,
        expr: str,                    # Python expression evaluated in the kernel
        code: str = '',               # Optional code executed before evaluating `expr`
        timeout: float | None = 10,   # Reply timeout in seconds
        **kwargs,                     # Extra keyword arguments forwarded to `user_exprs` and `reply`
    ):                                # Parsed literal via `parse_expr`, or raw `text/plain` repr
        "Evaluate `expr` in the kernel (optionally after `code`), raising `EvalError` if either step fails."
        r = await self._eval_one(expr, code, timeout, **kwargs)
        if r.get('status') != 'ok': raise EvalError(f"{r.get('ename')}: {r.get('evalue')}")
        return parse_expr(r['data']['text/plain'])

    async def user_exprs(
        self,
        exprs: dict[str, str],      # Mapping of result key to Python expression evaluated in the kernel
        code: str = '',             # Optional code executed in the same `execute_request`
        timeout: float | None = 10, # Reply timeout in seconds
        **kw,                       # Extra keyword arguments forwarded to `reply`
    ) -> dict:                      # Raw `execute_reply` `content` dict with unparsed `user_expressions`
        "Run `code` and evaluate `exprs` in one round trip with `store_history=False`."
        return (await self.reply(code, user_expressions=exprs, timeout=timeout, store_history=False, **kw))['content']

    async def retr(self, nm: str, sidecar_: bool = True):
        "Retrieve a single kernel variable value without calling it."
        return await self.eval(nm, call_=False, sidecar_=sidecar_)

    def xpush(self, sidecar_: bool = True, **kwargs):
        "Bind `kwargs` (serialized via `repr`) in the kernel's user namespace via fire-and-forget `get_ipython().push(...)`, returning the `msg_id` from `execute`."
        return self.execute(f'get_ipython().push({kwargs!r})', subshell_id='sidecar' if sidecar_ else None)

    def xenv(self, **kw) -> None:
        "Set `kw` entries (values coerced with `str`) in the kernel's `os.environ` via fire-and-forget `execute`."
        code = 'import os as __os\n'
        code += '\n'.join(f'__os.environ[{k!r}]={str(v)!r}' for k, v in kw.items())
        self.execute(code)

    def reply(self, code: str, user_expressions: dict | None = None, timeout: float | None = None, **kw):
        "Transport seam implemented by subclasses: send `code` and return an awaitable for `execute_reply`."
        raise NotImplementedError

    def execute(self, code: str, **kw):
        "Transport seam implemented by subclasses: send `code` without awaiting a reply, returning the generated `msg_id`."
        raise NotImplementedError


"""## Exceptions and helpers"""


class EvalError(Exception):
    "Raised by `EvalOps.eval_expr` when the kernel raises during code or expression evaluation."


class EvalException(Exception):
    "Raised by `EvalOps.eval` when the client cannot execute the call (for example, a stopped kernel)."


def parse_expr(s: str):
    "Parse `s` with `ast.literal_eval`, returning `s` unchanged if parsing fails."
    try: return literal_eval(s)
    except Exception: return s


def parent_id(msg: dict) -> str | None:
    "Return the `msg_id` of the request that `msg` responds to, or `None`."
    return nested_idx(msg, "parent_header", "msg_id") or None


def iopub_msgs(msgs: list[dict], msg_type: str | set | tuple | None = None) -> list[dict]:
    "Filter `msgs` to those whose `msg_type` matches `msg_type` (or return `msgs` unchanged when `None`)."
    if msg_type is None: return msgs
    types = {msg_type} if isinstance(msg_type, str) else msg_type
    return [m for m in msgs if m['msg_type'] in types]
