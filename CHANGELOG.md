<!-- do not remove -->

## 0.1.25

### New Features

- Retrieve bare kernel variables without creating temporary globals ([#29](https://github.com/AnswerDotAI/jupywire/pull/29)), thanks to [@jph00](https://github.com/jph00)


## 0.1.24

### New Features

- Share subshell controls across Jupyter clients ([#28](https://github.com/AnswerDotAI/jupywire/pull/28)), thanks to [@jph00](https://github.com/jph00)


## 0.1.23

### New Features

- Share debugger commands across kernel clients and create merged queues automatically ([#27](https://github.com/AnswerDotAI/jupywire/pull/27)), thanks to [@jph00](https://github.com/jph00)


## 0.1.22

### Breaking Changes

- Return ordinary Python literals from eval and retr ([#26](https://github.com/AnswerDotAI/jupywire/pull/26)), thanks to [@jph00](https://github.com/jph00)


## 0.1.21

### Bug Fixes

- Return booleans from kernel evaluation instead of their text ([#25](https://github.com/AnswerDotAI/jupywire/pull/25)), thanks to [@jph00](https://github.com/jph00)


## 0.1.20

### Bug Fixes

- Leave directory permissions unchanged when writing connection files ([#24](https://github.com/AnswerDotAI/jupywire/pull/24)), thanks to [@jph00](https://github.com/jph00)


## 0.1.19

### New Features

- Share request construction across Jupyter kernel clients ([#23](https://github.com/AnswerDotAI/jupywire/pull/23)), thanks to [@jph00](https://github.com/jph00)


## 0.1.18

### Bug Fixes

- Apply output clears and display updates in exec_outs ([#22](https://github.com/AnswerDotAI/jupywire/pull/22)), thanks to [@jph00](https://github.com/jph00)


## 0.1.17

### New Features

- Serialize and deserialize complete Jupyter ZMQ messages ([#21](https://github.com/AnswerDotAI/jupywire/pull/21)), thanks to [@jph00](https://github.com/jph00)


## 0.1.16

### New Features

- Remove deprecated ipyfuncs wrappers from EvalOps ([#19](https://github.com/AnswerDotAI/jupywire/pull/19)), thanks to [@jph00](https://github.com/jph00)

### Bug Fixes

- Fix channel allocation and request routing ([#20](https://github.com/AnswerDotAI/jupywire/pull/20)), thanks to [@jph00](https://github.com/jph00)


## 0.1.15

### New Features

- Default code to empty string in reply, run, and `exec_outs` ([#18](https://github.com/AnswerDotAI/jupywire/issues/18))


## 0.1.14

### New Features

- Fail waiters with ConnectionError on restart/`execution_lost`, add `default_timeout` to JmsgQueues, replace binary helpers with `to_frame`/`from_frame` ([#17](https://github.com/AnswerDotAI/jupywire/issues/17))


## 0.1.13

### Bugs Squashed

- Do not halt kernel execution on error when evaluating ops expressions ([#16](https://github.com/AnswerDotAI/jupywire/issues/16))


## 0.1.12

### New Features

- Rebuild reply() on run() so it resolves after the `execute_reply` and the request idle status, and infer stdin context from `on_stdin` ([#15](https://github.com/AnswerDotAI/jupywire/issues/15))


## 0.1.11

### New Features

- Add `on_dead` hook to RouterOps so apps can be notified when the kernel dies ([#14](https://github.com/AnswerDotAI/jupywire/issues/14))


## 0.1.10

### New Features

- Route every inbound message to `on_jmsg` once after request routing; add explicit `allow_stdin` override to run() ([#13](https://github.com/AnswerDotAI/jupywire/issues/13))


## 0.1.9

### New Features

- Route reentrant kernel services through a named sidecar ([#12](https://github.com/AnswerDotAI/jupywire/pull/12)), thanks to [@jph00](https://github.com/jph00)


## 0.1.8

### New Features

- Use fastcore `jupyter_json_default` instead of local `json_default` in session ([#11](https://github.com/AnswerDotAI/jupywire/issues/11))


## 0.1.7

### New Features

- run() is now an async generator that sends at call time ([#10](https://github.com/AnswerDotAI/jupywire/pull/10)), thanks to [@jph00](https://github.com/jph00)


## 0.1.6

### New Features

- Route stdin through run() via an `on_stdin` hook that sends the parented `input_reply`, with `allow_stdin` bound to the hook presence ([#9](https://github.com/AnswerDotAI/jupywire/issues/9))


## 0.1.5

### New Features

- Rework RouterOps: reply()/run()/`on_jmsg` replace three-tier queues and Run; add JmsgQueues, generic request seam, kernel-death handling ([#8](https://github.com/AnswerDotAI/jupywire/issues/8))
- Add jupywire.route with three-tier RouterOps message routing and Run, plus `eval_expr`/`user_exprs` in ops ([#7](https://github.com/AnswerDotAI/jupywire/issues/7))

### Bugs Squashed

- Fix eval error handling to report ename/evalue when kernel reply has no traceback ([#6](https://github.com/AnswerDotAI/jupywire/issues/6))


## 0.1.4

### New Features

- Replace priority subshell routing with kernmini priority:1 execute metadata; ipyfuncs default priority on, eval/retr off ([#5](https://github.com/AnswerDotAI/jupywire/issues/5))


## 0.1.3

### New Features

- Extract more ops ([#4](https://github.com/AnswerDotAI/jupywire/issues/4))


## 0.1.2

### New Features

- Make xpush/xenv sync fire-and-forget via new abstract execute() seam, alongside the awaited reply() seam ([#3](https://github.com/AnswerDotAI/jupywire/issues/3))


## 0.1.1

### New Features

- Inline `pack_frames`/`unpack_frames` in session.py ([#2](https://github.com/AnswerDotAI/jupywire/issues/2))


## 0.1.0

### New Features

- init release ([#1](https://github.com/AnswerDotAI/jupywire/issues/1))
