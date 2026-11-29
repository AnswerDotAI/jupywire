r"""Transport-independent message routing, execution streaming, stdin handling, and pull queues for async Jupyter kernel clients.

`RouterOps` is a mixin for kernel clients (such as `conkernelclient.ConKernelClient` and `jupyasyncclient.JupyAsyncKernelClient`). Subclasses supply `execute(code, msg_id=, ...)` (sync, non-awaiting), `send(msg, channel)` (transmitting a message dict and its `buffers`), and `session` (a `jupywire.session.Session`), then pass every inbound channel-stamped message dict to `route`.

```python
async for msg in client.run("print('hi')"):
    if msg["msg_type"] == "stream":
        print(msg["content"]["text"], end="")

rep = await client.reply("x = 42")
outs = await client.exec_outs("x * 2")
```

Every inbound message routes to its matching `run` or `request` waiter and then goes once to `on_jmsg` (keep `on_jmsg` a cheap dispatcher; an awaitable return blocks the transport read loop). Use `JmsgQueues` to pull those messages from per-channel queues. Gateway `restarting` and `execution_lost` notices fail pending waiters with `ConnectionError`; a `dead` status fails them with `DeadKernelError` and calls `on_dead(msg)` if set. See `DESIGN.md` for the full transport contract.
"""
# - order: 3
# - title: Client message routing

import asyncio, contextvars, inspect
from collections.abc import AsyncIterator, Awaitable, Callable
from queue import Empty
from typing import Literal
from fastcore.nbio import msg2out
from fastcore.utils import dict2obj

__all__ = ["RouterOps", "JmsgQueues", "DeadKernelError", "OUTPUT_MSGS", "COMM_MSGS"]

OUTPUT_MSGS = ('stream', 'display_data', 'execute_result', 'error')
COMM_MSGS = ('comm_open', 'comm_msg', 'comm_close')
_END = object()   # closes a run's message stream


class RouterOps:
    """Async Jupyter client routing mixin over a transport that calls `route(msg)`.

    Subclasses call `_init_router()` during initialization, supply `execute`, `send`, and `session`, and may set `on_jmsg`, `on_dead`, and `default_timeout` (seconds to wait when a call omits `timeout`; `None` waits forever).
    """
    default_timeout = None # Seconds to wait when a call passes no `timeout`; None waits forever

    def route(
        self,
        msg: dict, # Inbound channel-stamped Jupyter message dict
    ):             # Return value of `on_jmsg(msg)` when set (transport read loop awaits it if awaitable)
        """Route `msg` to its pending waiter or `run`, then notify `on_jmsg` once.

        Fills missing `msg_id`, `msg_type`, and `buffers` fields from `header` before routing. Stdin callbacks run in background tasks so the transport read loop stays live.
        """
        msg.setdefault('msg_id', msg.get('header', {}).get('msg_id'))
        msg.setdefault('msg_type', msg.get('header', {}).get('msg_type'))
        msg.setdefault('buffers', [])
        self._route(msg)
        return self._jmsg(msg)

    def run(
        self,
        code: str = '',                           # Code string to execute
        on_stdin: Callable | None = None,         # Sync or async callback receiving an `input_request` dict and returning the answer string
        timeout: float | None = None,             # Total run deadline in seconds (defaults to `default_timeout`)
        msg_id: str | None = None,                # Explicit `msg_id` (defaults to `new_msg_id()`)
        allow_stdin: bool | None = None,          # Allow kernel stdin prompts (defaults to `on_stdin is not None`)
        **kw,                                     # Extra keyword arguments forwarded to `execute`
    ) -> AsyncIterator[dict]:                     # Async generator yielding each parented shell, control, and iopub message
        """Send an `execute_request` immediately and yield every parented message until both `execute_reply` and `idle` status arrive.

        If `on_stdin` is set, its return value is sent as a parented `input_reply`; if `on_stdin` raises, the kernel is interrupted and the error is re-raised from the generator. Pass `allow_stdin=True` without `on_stdin` to handle prompts via `on_jmsg` and `input`.
        """
        mid = msg_id or self.new_msg_id()
        if allow_stdin is None: allow_stdin = on_stdin is not None
        if timeout is None: timeout = self.default_timeout
        end = None if timeout is None else asyncio.get_running_loop().time() + timeout
        r = self.runs[mid] = dict2obj(mid=mid, q=asyncio.Queue(), got_reply=False, got_idle=False, on_stdin=on_stdin,
            stdin_tasks=set(), error=None, stdin_context=contextvars.copy_context() if on_stdin else None)
        try: self.execute(code, msg_id=mid, allow_stdin=allow_stdin, **kw)
        except BaseException:
            self.runs.pop(mid, None)
            raise
        return self._run_gen(r, end)

    def reply(
        self,
        code: str = '',               # Code string to execute
        timeout: float | None = None, # Total run deadline in seconds (defaults to `default_timeout`)
        msg_id: str | None = None,    # Explicit `msg_id` (defaults to `new_msg_id()`)
        **kw,                         # Extra keyword arguments forwarded to `run` and `execute`
    ) -> Awaitable[dict]:             # Awaitable resolving to the `execute_reply` message dict
        """Send an `execute_request` immediately and return an awaitable for its `execute_reply`.

        The returned awaitable resolves only after both `execute_reply` and the request's `idle` status have been routed.
        """
        gen = self.run(code, timeout=timeout, msg_id=msg_id, **kw)
        async def _wait():
            async for m in gen:
                if m['msg_type'] == 'execute_reply': res = m
            return res
        return _wait()

    async def exec_outs(
        self,
        code: str = '', # Code string to execute
        **kw,           # Extra keyword arguments forwarded to `run`
    ) -> list[dict]:    # Rendered `nbformat`-style output dicts from `OUTPUT_MSGS`
        "Execute `code` and return its rendered `nbformat` outputs (`stream`, `display_data`, `execute_result`, `error`)."
        return [msg2out(m) async for m in self.run(code, **kw) if m['msg_type'] in OUTPUT_MSGS]

    def request(
        self,
        name: str,                    # Jupyter request `msg_type` (e.g. `"kernel_info_request"`)
        content: dict | None = None,  # Request payload dict
        channel: str = 'shell',       # Target channel (`"shell"` or `"control"`)
        timeout: float | None = None, # Reply timeout in seconds (defaults to `default_timeout`)
        buffers: list | None = None,  # Optional binary buffer frames
        msg_id: str | None = None,    # Explicit `msg_id` override
        metadata: dict | None = None, # Optional message metadata dict
        subshell_id: str | None = None, # Optional target subshell ID placed in `header`
    ) -> Awaitable[dict]:             # Awaitable resolving to the matching shell or control reply message
        "Send a named Jupyter protocol request immediately and return an awaitable for its reply."
        msg = self.session.msg(name, content or {}, metadata=metadata)
        if buffers: msg['buffers'] = buffers
        if msg_id: msg['header']['msg_id'] = msg_id
        if subshell_id: msg['header']['subshell_id'] = subshell_id
        mid = msg['header']['msg_id']
        w = self._filed(mid, timeout)
        return self._sent_or_clean(mid, w, lambda: self.send(msg, channel))

    def shell(
        self,
        name: str,                    # Shell request `msg_type` (e.g. `"complete_request"`)
        timeout: float | None = None, # Reply timeout in seconds (defaults to `default_timeout`)
        **content,                    # Request `content` fields
    ) -> Awaitable[dict]:             # Awaitable resolving to the shell reply message
        "Send a named request on the `shell` channel."
        return self.request(name, content, 'shell', timeout=timeout)

    def control(
        self,
        name: str,                    # Control request `msg_type` (e.g. `"interrupt_request"`)
        timeout: float | None = None, # Reply timeout in seconds (defaults to `default_timeout`)
        **content,                    # Request `content` fields
    ) -> Awaitable[dict]:             # Awaitable resolving to the control reply message
        "Send a named request on the `control` channel."
        return self.request(name, content, 'control', timeout=timeout)

    async def complete(
        self,
        code: str,                  # Code buffer to complete
        cursor_pos: int | None = None, # Cursor offset in `code` (defaults to `len(code)`)
        timeout: float | None = 15, # Reply timeout in seconds
    ) -> tuple[list[str], int]:     # `(matches, cursor_start)`
        "Request code completions for `code` at `cursor_pos`."
        cursor_pos = len(code) if cursor_pos is None else cursor_pos
        c = (await self.shell('complete_request', code=code, cursor_pos=cursor_pos, timeout=timeout))['content']
        return c.get('matches', []), c.get('cursor_start', cursor_pos)

    async def inspect(
        self,
        code: str,                  # Code buffer containing the target symbol
        cursor_pos: int | None = None, # Cursor offset in `code` (defaults to `len(code)`)
        detail_level: int = 0,      # Inspection verbosity (`0` summary, `1` detailed)
        timeout: float | None = 15, # Reply timeout in seconds
    ) -> str:                       # Plain-text inspection output, or `""` when nothing was found
        "Request plain-text object inspection for `code` at `cursor_pos`."
        cursor_pos = len(code) if cursor_pos is None else cursor_pos
        c = (await self.shell('inspect_request', code=code, cursor_pos=cursor_pos, detail_level=detail_level, timeout=timeout))['content']
        return c.get('data', {}).get('text/plain', '') if c.get('found') else ''

    async def check(
        self,
        code: str,                  # Cell code to check for completeness
        timeout: float | None = 15, # Reply timeout in seconds
    ) -> tuple[Literal['complete', 'incomplete', 'invalid', 'unknown'], str]: # `(status, indent)`
        "Check whether `code` forms a complete cell via `is_complete_request`."
        c = (await self.shell('is_complete_request', code=code, timeout=timeout))['content']
        return c.get('status', 'unknown'), c.get('indent', '')

    async def history(
        self,
        raw: bool = True,               # Return raw (untransformed) input strings
        output: bool = False,           # Include stored cell outputs
        hist_access_type: str = 'range', # Jupyter history mode (`"range"`, `"tail"`, or `"search"`)
        timeout: float | None = 15,     # Reply timeout in seconds
        **kw,                           # Mode-specific `history_request` parameters (e.g. `n`, `pattern`, `session`, `start`, `stop`)
    ) -> dict:                          # Full `history_reply` message dict
        "Request kernel execution history; `range` mode defaults to the whole current session (`session=0, start=0`)."
        if hist_access_type == 'range': kw = dict(session=0, start=0) | kw
        return await self.shell('history_request', raw=raw, output=output, hist_access_type=hist_access_type, timeout=timeout, **kw)

    def input(
        self,
        string: str,                 # User reply text sent as `input_reply`
        request: dict | None = None, # Specific `input_request` message dict (defaults to the most recent unmatched request seen by `route`)
    ) -> None:
        "Send an `input_reply` on the `stdin` channel answering `request` or the latest unmatched prompt."
        parent = request.get('header') if request is not None else self._last_stdin_req
        if parent == self._last_stdin_req: self._last_stdin_req = None
        self.send(self.session.msg('input_reply', dict(value=string), parent=parent), 'stdin')

    def comm_open(
        self,
        target_name: str,             # Registered kernel comm target name
        comm_id: str,                 # Unique comm identifier
        data: dict | None = None,     # Initial JSON payload
        buffers: list | None = None,  # Optional binary buffer frames
        metadata: dict | None = None, # Optional message metadata dict
    ) -> str:                         # Generated `msg_id`
        "Send a fire-and-forget `comm_open` message on the `shell` channel."
        return self._comm_send('comm_open', dict(comm_id=comm_id, target_name=target_name, data=data or {}), buffers, metadata)

    def comm_msg(
        self,
        comm_id: str,                 # Existing comm identifier
        data: dict | None = None,     # JSON payload
        buffers: list | None = None,  # Optional binary buffer frames
        metadata: dict | None = None, # Optional message metadata dict
    ) -> str:                         # Generated `msg_id`
        "Send a fire-and-forget `comm_msg` on the `shell` channel (comms never return replies)."
        return self._comm_send('comm_msg', dict(comm_id=comm_id, data=data or {}), buffers, metadata)

    def fail_waiters(
        self,
        exc: BaseException, # Exception delivered to all pending `reply()`/`request()` futures and `run()` generators
    ) -> None:
        "Fail every pending request future and active `run`, cancelling in-flight stdin tasks; called on death, transport loss, or close."
        for fut in self.replies.values():
            if not fut.done(): fut.set_exception(exc)
        for r in self.runs.values():
            if r.error is None: r['error'] = exc
            r.q.put_nowait(_END)
            for task in r.stdin_tasks: task.cancel()
        self.replies.clear()
        self.runs.clear()

    def new_msg_id(self) -> str:
        "Allocate a fresh `msg_id` from `self.session`."
        return self.session.msg_id

    def _init_router(self):
        self.replies = {}    # msg_id -> future resolved with the matching shell/control reply
        self.runs = {}       # msg_id -> run state
        self.on_jmsg, self.on_dead = None, None
        self._last_stdin_req = None

    def _route(self, msg):
        if msg['msg_type'] == 'status' and msg.get('content', {}).get('execution_state') == 'dead': return self._kernel_died(msg)
        if msg['msg_type'] == 'execution_lost' or msg['msg_type'] == 'status' and msg.get('content', {}).get('execution_state') == 'restarting':
            return self.fail_waiters(ConnectionError(msg.get('content', {}).get('error', 'kernel restarting')))
        parent = msg.get('parent_header', {}).get('msg_id')
        if msg.get('channel') == 'stdin':
            self._last_stdin_req = msg.get('header')
            if (r := self.runs.get(parent)) is not None and r.on_stdin is not None:
                task = asyncio.create_task(self._answer_stdin(r, msg), context=r.stdin_context.copy())
                r.stdin_tasks.add(task)
                task.add_done_callback(r.stdin_tasks.discard)
            return
        if (r := self.runs.get(parent)) is not None: return self._run_msg(parent, r, msg)
        if msg.get('channel') in ('shell', 'control'):   # only a real reply may resolve a future, never the request's own iopub
            if (fut := self.replies.pop(parent, None)) is not None and not fut.done(): return fut.set_result(msg)

    def _jmsg(self, msg):
        if self.on_jmsg is not None: return self.on_jmsg(msg)

    async def _answer_stdin(self, r, msg):
        "Call this run's stdin handler and send its answer to the requesting kernel."
        try:
            value = r.on_stdin(msg)
            if inspect.isawaitable(value): value = await value
            self.input(value, msg)
        except Exception as e:
            r['error'] = e
            try: await self.control('interrupt_request')
            except Exception: r.q.put_nowait(_END)

    def _run_msg(self, parent, r, msg):
        "Fold one message into its run: enqueue for its generator, and end the stream on reply plus idle."
        r.q.put_nowait(msg)
        mt = msg['msg_type']
        if mt == 'execute_reply': r['got_reply'] = True
        if mt == 'status' and msg['content'].get('execution_state') == 'idle': r['got_idle'] = True
        if r.got_reply and r.got_idle:
            self.runs.pop(parent)
            r.q.put_nowait(_END)

    def _kernel_died(self, msg):
        "Fail every waiter and run, then notify `on_dead`."
        self.fail_waiters(DeadKernelError('kernel died'))
        if self.on_dead is not None: self.on_dead(msg)

    def _filed(self, mid, timeout=None):
        "File a reply future for `mid` and return its awaitable; file before sending, so no reply can slip past. A None `timeout` falls back to the client's `default_timeout`."
        if timeout is None: timeout = self.default_timeout
        fut = self.replies[mid] = asyncio.get_running_loop().create_future()
        async def _wait():
            try: return await asyncio.wait_for(fut, timeout)
            finally: self.replies.pop(mid, None)
        return _wait()

    def _sent_or_clean(self, mid, w, f):
        "Run the send `f`; a failed send pops the entry and closes the unawaited waiter."
        try: f()
        except BaseException:
            self.replies.pop(mid, None)
            w.close()
            raise
        return w

    async def _run_gen(self, r, end):
        try:
            while True:
                async with asyncio.timeout_at(end): m = await r.q.get()
                if m is _END:
                    if r.error is not None: raise r.error
                    return
                yield m
        finally:
            self.runs.pop(r.mid, None)
            for task in r.stdin_tasks: task.cancel()

    def _comm_send(self, name, content, buffers=None, metadata=None):
        msg = self.session.msg(name, content, metadata=metadata)
        if buffers: msg['buffers'] = buffers
        self.send(msg, 'shell')
        return msg['header']['msg_id']


class JmsgQueues:
    """Pull adapter over `on_jmsg` with one `asyncio.Queue` per configured channel name.

    Attaches itself as `kc.on_jmsg` and `kc.jmsgq` on creation. Waits that omit `timeout` fall back to `kc.default_timeout` and raise `queue.Empty` when the timeout expires.
    """

    def __init__(
        self,
        kc, # Kernel client exposing `on_jmsg` and `default_timeout`
        queues: tuple[str, ...] = ('shell', 'control', 'iopub', 'stdin'), # Queue names; a message whose channel maps to no queue is dropped
        merge: dict[str, str] | None = None, # Channel-to-queue aliases, e.g. `dict(iopub='jmsg', stdin='jmsg')`
    ):
        self.queues = {k: asyncio.Queue() for k in queues}
        self.merge = merge or {}
        self.kc = kc
        kc.on_jmsg = self
        kc.jmsgq = self

    def __call__(self, msg):
        ch = msg.get('channel')
        if (q := self.queues.get(self.merge.get(ch, ch))) is not None: q.put_nowait(msg)

    async def get(
        self,
        queue: str,                   # Queue name from `self.queues`
        timeout: float | None = None, # Seconds to wait (defaults to `kc.default_timeout`)
    ) -> dict:                        # Next message dict on `queue`
        "Await the next message on `queue`, raising `queue.Empty` on timeout."
        return await self.jmsg_for(queue=queue, timeout=timeout)

    async def jmsg_for(
        self,
        *msg_types: str,                 # Message types to accept (any type when empty)
        pred: Callable | None = None,    # Optional predicate `pred(msg) -> bool`
        queue: str = 'jmsg',             # Queue name to pull from
        timeout: float | None = None,    # Seconds to wait (defaults to `kc.default_timeout`)
    ) -> dict:                           # First matching message dict
        "Await the next message on `queue` matching `msg_types` and `pred`, discarding non-matching messages and raising `queue.Empty` on timeout."
        if timeout is None: timeout = self.kc.default_timeout
        try:
            async with asyncio.timeout(timeout):
                while True:
                    m = await self.queues[queue].get()
                    if (not msg_types or m['msg_type'] in msg_types) and (pred is None or pred(m)): return m
        except asyncio.TimeoutError as e: raise Empty from e

    async def get_shell_msg(self, timeout: float | None = None) -> dict:
        "Await the next message on the `shell` queue."
        return await self.get('shell', timeout)

    async def get_iopub_msg(self, timeout: float | None = None) -> dict:
        "Await the next message on the `iopub` queue."
        return await self.get('iopub', timeout)

    async def get_stdin_msg(self, timeout: float | None = None) -> dict:
        "Await the next message on the `stdin` queue."
        return await self.get('stdin', timeout)

    async def get_control_msg(self, timeout: float | None = None) -> dict:
        "Await the next message on the `control` queue."
        return await self.get('control', timeout)

    async def get_jmsg(self, timeout: float | None = None) -> dict:
        "Await the next message on the `jmsg` queue."
        return await self.get('jmsg', timeout)


class DeadKernelError(RuntimeError):
    "Raised to pending `reply()`, `request()`, and `run()` waiters when the kernel reports a `dead` status."
