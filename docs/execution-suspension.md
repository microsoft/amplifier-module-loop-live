# Root execution suspension

A participating host can pause an accepted root execution at the streaming
engine's settled boundary, retire its process, and explicitly resume the same
generation after remounting. The original instruction stays in canonical
history once. A returned tool call that has not started waits for resume;
completed tool results are retained and are not dispatched again.

This first slice covers conventional providers and roots without live jobs.
It does not qualify delegate continuations, background jobs, opaque native
providers, application updates, or a change of the mounted execution graph.
Ordinary hosts that supply no suspension owner keep their current behavior.

The host supplies the streaming engine's existing `execution.suspension`
(`requested()` and durable `checkpoint(frame)`) and `execution.resume(frame)`
capabilities. The latter is the sole once-only continuation admission. It must
also validate the current writer, Stop authority and compatible mounted graph;
the engine validates history, its configuration and goal. No clock renews an
execution's authority.

Loop-live additionally uses:

- `live.suspend(envelope)`: persist the exact live envelope with the matching
  canonical history and native frame; asynchronously return `True` only after
  that save is confirmed. The envelope retains the original generation,
  accepted and pending inputs, steering dispositions and native continuation.
  Later accepted input replaces this same envelope before release; the native
  frame and canonical history stay unchanged while the execution is held.
- `live.suspended_execution`: that acknowledged envelope on a fresh mount.
  Supply the matching canonical history before starting the root with an empty
  prompt. Restoration starts no model request or tool.

`Runtime.request_pause(id)` holds further execution. Legitimate new input and
steering remain accepted by the existing queues, during both the pause request
and confirmed suspension, and are applied at the normal resume boundary.
Reading an already accepted input's receipt still works. Started ordinary tools
settle; the engine saves its continuation before the live owner saves attribution.
Only then does `session.suspended` confirm the boundary. If either save fails,
no further model request or tool starts and no successful suspension is reported.
A native frame alone, without an acknowledged live envelope, is not permission
to reconstruct a root. A turn that finishes normally without pending input keeps
its ordinary completion and has no continuation to replay. When accepted input
requires the normal next turn, that turn pauses at its first native boundary
before dispatch, retaining the same generation.

After `session.suspended`, `release_paused(id)` closes with status `paused`,
without reporting a finished or detached generation or rewriting its history.
An input accepted after that confirmation requires a refreshed envelope. A
queued release or resume waits for that save; a save in flight cannot confirm
new input it did not contain. The host retains its ordinary durable input
receipts until the latest envelope acknowledges their queued identities.
`resume_paused(id)` requests the saved turn. `session.resuming` describes this
request; it does not claim that native admission succeeded. The streaming
engine calls `execution.resume` before dispatch and refuses changed history,
configuration, goal, Stop or a consumed continuation. A successful response is
attributed to the original generation and input identities. Process-local
activation tokens are never serialized; pending input receives the admitted
current writer's token. Stop remains available while paused.

The real-Core tests in `tests/test_execution_suspension.py` use an offline
provider and fixture host persistence. They cover process release/remount,
parallel tool settlement, queued input under a new writer, both checkpoint
refusals and native resume refusals. They do not prove a host's durable storage,
live provider behavior, operating-system handoff or child/job suspension.
