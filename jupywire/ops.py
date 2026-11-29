r"""High-level kernel evaluation, expression parsing, and namespace helpers over a client's `reply` and `execute` seams.

`EvalOps` is a mixin for kernel clients (such as `conkernelclient.ConKernelClient` and `jupyasyncclient.JupyAsyncKernelClient`) that supply `reply(code, user_expressions=, timeout=, **kw)` and `execute(code, **kw)`. Pass `sidecar_=True` to route small out-of-band calls through the kernel's persistent `sidecar` subshell while the main shell is busy (`ipy`, `retr`, `xpush`, and the `ipyfuncs` service methods default `sidecar_=True`; `eval` defaults `sidecar_=False`).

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

import asyncio
from ast import literal_eval
from fastcore.utils import rtoken_hex, nested_idx
from fastcore.ansi import strip_ansi
from fastcore.nbio import preferred_out

__all__ = [
    "EvalOps",
    "EvalError", "EvalException",
    "parse_expr", "try_eval", "parent_id", "iopub_msgs", "output_types",
]

output_types = {'stream', 'execute_result', 'display_data', 'error'}
_prims = str, int, float, complex, bool, tuple, list, dict, set, frozenset


class EvalOps:
    """Mixin adding remote evaluation, `get_ipython()` service calls, and fire-and-forget namespace writes over `reply` and `execute`.

    Subclasses implement `reply` and `execute`, and may override `_pre_ipy()` as a liveness check before `ipy` calls. Generated `ipyfuncs` helpers (`user_items`, `get_vars`, `eval_exprs`, `get_schemas`, `publish`, `ranked_complete`, `sig_help`) delegate through `ipy`.
    """

    async def eval(
        self,
        func: str,                  # Kernel-side callable expression (or variable name when `call_=False`)
        *args,                      # Positional arguments serialized via `repr` into the kernel call
        timeout_: float = 60,       # Reply timeout in seconds
        literal_: bool = True,      # Reconstruct primitive return values with `try_eval` (`False` returns raw string output)
        sidecar_: bool = False,     # Run on the persistent `"sidecar"` subshell instead of the main shell
        call_: bool = True,         # Call `func(*args, **kw)` (`False` evaluates `func` as an expression directly)
        msg_id_: str | None = None, # Explicit `msg_id` forwarded to `reply`
        **kw,                       # Keyword arguments serialized via `repr` into the kernel call
    ):                              # Reconstructed result, `"timeout"`, or stripped traceback string on kernel error
        """Run `func(*args, **kw)` in the kernel (awaiting coroutines) and return its reconstructed value.

        Uses `user_expressions` with `store_history=False` and `stop_on_error=False`. Raises `EvalException` if the underlying `reply` call fails with `TypeError` (such as a stopped kernel).
        """
        vname = f'__{rtoken_hex(4)}'
        if call_:
            code = f'''import asyncio
{vname} = {func}(*{args!r}, **{kw!r})
if asyncio.iscoroutine({vname}): {vname} = await {vname}
'''
        else: code = f'{vname} = {func}'
        exprs = dict(__res=vname, __typ=f"type({vname}).__name__", __del=f"globals().pop('{vname}', None)")
        kw2 = dict(user_expressions=exprs, timeout=timeout_, store_history=False, stop_on_error=False)
        if sidecar_: kw2['subshell_id'] = 'sidecar'
        if msg_id_ is not None: kw2['msg_id'] = msg_id_
        try: cts = (await self.reply(code, **kw2))['content']
        except TimeoutError: return 'timeout'
        except TypeError as e: raise EvalException(f"Eval failed: {e}")  # e.g. kernel not running
        if cts['status'] != 'ok':
            if tb := cts.get('traceback'): return strip_ansi('\n'.join(tb))
            detail = ' '.join(filter(None, (cts.get('ename'), cts.get('evalue'))))
            return f"{cts['status']}: {detail}" if detail else cts['status']
        typ = nested_idx(cts, 'user_expressions', '__typ', 'data', 'text/plain')
        if typ: typ = typ.strip("'")
        res = nested_idx(cts, 'user_expressions', '__res', 'data')
        if not res: return res
        res = preferred_out(res, html1st=False)[1]
        try: return try_eval(res, typ) if literal_ else res
        except Exception as e: return str(e)

    async def eval_expr(
        self,
        expr: str,                    # Python expression evaluated in the kernel
        code: str = '',               # Optional code executed before evaluating `expr`
        timeout: float | None = 10,   # Reply timeout in seconds
        **kw,                         # Extra keyword arguments forwarded to `user_exprs` and `reply`
    ):                                # Parsed literal via `parse_expr`, or raw `text/plain` repr
        "Evaluate `expr` in the kernel (optionally after `code`), raising `EvalError` if either step fails."
        cts = await self.user_exprs({'_': expr}, code, timeout=timeout, **kw)
        if cts['status'] != 'ok': raise EvalError(f"{cts.get('ename')}: {cts.get('evalue')}")
        r = cts['user_expressions']['_']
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

    async def ipy(
        self,
        meth: str,              # Method name on `get_ipython()`
        *args,                  # Positional arguments forwarded to `eval`
        sidecar_: bool = True,  # Run on the persistent `"sidecar"` subshell
        timeout_: float = 5,    # Reply timeout in seconds
        **kwargs,               # Keyword arguments forwarded to `eval`
    ):                          # Reconstructed return value from `eval`
        "Call `get_ipython().<meth>(*args, **kwargs)` serialized behind a per-client lock after `_pre_ipy()`."
        if not hasattr(self, '_ipylock'): self._ipylock = asyncio.Lock()
        self._pre_ipy()
        async with self._ipylock: return await self.eval('get_ipython().' + meth, sidecar_=sidecar_, timeout_=timeout_, *args, **kwargs)

    async def retr(
        self,
        nm: str,               # Variable or attribute expression to retrieve from the kernel
        sidecar_: bool = True, # Run on the persistent `"sidecar"` subshell
    ):                         # Reconstructed value from `eval`
        "Retrieve a single kernel variable value without calling it."
        return await self.eval(nm, call_=False, sidecar_=sidecar_, timeout_=60)

    def xpush(
        self,
        sidecar_: bool = True, # Send on the persistent `"sidecar"` subshell
        **kwargs,              # Name-value pairs bound in the kernel's user namespace via `repr`
    ):                         # `msg_id` returned by `execute`
        "Bind `kwargs` in the kernel's user namespace via fire-and-forget `get_ipython().push(...)`."
        return self.execute(f'get_ipython().push({kwargs!r})', subshell_id='sidecar' if sidecar_ else None)

    def xenv(
        self,
        **kw, # Environment variable names and values (coerced with `str`) set in the kernel's `os.environ`
    ) -> None:
        "Set `kw` entries in the kernel's `os.environ` via fire-and-forget `execute`."
        code = 'import os as __os\n'
        code += '\n'.join(f'__os.environ[{k!r}]={str(v)!r}' for k, v in kw.items())
        self.execute(code)

    def reply(
        self,
        code: str,                            # Code string to execute
        user_expressions: dict | None = None, # Optional Jupyter `user_expressions` dict
        timeout: float | None = None,         # Reply timeout in seconds
        **kw,                                 # Transport-specific execution options
    ):                                        # Awaitable resolving to the `execute_reply` message dict
        "Transport seam implemented by subclasses: send `code` and return an awaitable for `execute_reply`."
        raise NotImplementedError

    def execute(
        self,
        code: str, # Code string to send
        **kw,      # Transport-specific execution options
    ):             # Generated `msg_id`
        "Transport seam implemented by subclasses: send `code` without awaiting a reply."
        raise NotImplementedError

    def _pre_ipy(self): pass   # liveness hook: transports may raise their dead-kernel error here


def _mk_ipy(meth):
    async def f(self, *args, **kwargs): return await self.ipy(meth, *args, **kwargs)
    f.__name__, f.__qualname__ = meth, f"EvalOps.{meth}"
    f.__doc__ = f"Call `get_ipython().{meth}(*args, **kwargs)` through `EvalOps.ipy`."
    setattr(EvalOps, meth, f)


_ipy_funcs = ['user_items', 'get_vars', 'eval_exprs', 'get_schemas', 'publish', 'ranked_complete', 'sig_help']
for o in _ipy_funcs: _mk_ipy(o)


"""## Exceptions and helpers"""


class EvalError(Exception):
    "Raised by `EvalOps.eval_expr` when the kernel raises during code or expression evaluation."


class EvalException(Exception):
    "Raised by `EvalOps.eval` when the client cannot execute the call (for example, a stopped kernel)."


def parse_expr(
    s: str, # Repr string returned by a kernel `user_expressions` result
):          # `ast.literal_eval(s)` when valid, otherwise `s` unchanged
    "Parse `s` with `ast.literal_eval`, returning `s` unchanged if parsing fails."
    try: return literal_eval(s)
    except Exception: return s


def try_eval(
    s: str,               # Repr string to parse
    typ: str | None = None, # Optional kernel type name attached via a dynamic subclass when `s` parses to a primitive
):                        # Parsed (and optionally type-tagged) value, or `s` unchanged if parsing fails
    "Like `parse_expr`, wrapping parsed primitive values in a dynamic subclass named `typ` when provided."
    try:
        res = literal_eval(s)
        if typ and isinstance(res, _prims): res = type(typ, (type(res),), {})(res)
        return res
    except: return s


def parent_id(
    msg: dict, # Jupyter message dict
) -> str | None: # `parent_header.msg_id`, or `None` when absent or empty
    "Return the `msg_id` of the request that `msg` responds to, or `None`."
    return nested_idx(msg, "parent_header", "msg_id") or None


def iopub_msgs(
    msgs: list[dict],                 # Sequence of Jupyter message dicts
    msg_type: str | set | tuple | None = None, # Single `msg_type` string, collection of types, or `None` for all
) -> list[dict]:                      # Filtered message dicts in original order
    "Filter `msgs` to those whose `msg_type` matches `msg_type` (or return `msgs` unchanged when `None`)."
    if msg_type is None: return msgs
    types = {msg_type} if isinstance(msg_type, str) else msg_type
    return [m for m in msgs if m['msg_type'] in types]
