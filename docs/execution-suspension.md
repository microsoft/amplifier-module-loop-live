# Execution suspension

A participating host can pause an accepted root execution at the streaming
engine's settled boundary, retire its process, and explicitly resume the same
generation after remounting. The original instruction stays in canonical
history once. A returned tool call that has not started waits for resume;
completed tool results are retained and are not dispatched again.

This covers conventional providers and cooperating delegated children, including
the existing background job path. Opaque native providers, application updates
and a change of the mounted execution graph remain outside this qualification.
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
- Optional `live.resume(envelope)`: the same host owner claims a checkpoint
  between turns once, before any child or queued turn resumes. Hosts without this
  callback retain root-turn suspension only. This is not a second resume store.

`Runtime.request_pause(id)` holds further execution. Legitimate new input and
steering remain accepted by the existing queues, during both the pause request
and confirmed suspension, and are applied at the normal resume boundary.
Reading an already accepted input's receipt still works. Started ordinary tools
settle; the engine saves its continuation before the live owner saves attribution.
Only then does `session.suspended` confirm the boundary. If either save fails,
no further model request or tool starts and no successful suspension is reported.
A native frame alone, without an acknowledged live envelope, is not permission
to reconstruct a root. A turn that finishes normally without pending input keeps
its ordinary completion and has no continuation to replay. With `live.resume`,
remaining jobs and queued inputs can pause between turns: the live envelope has
`generation: null`, `turn: null`, and a `boundary` containing history and loop
configuration fingerprints. There is no synthetic parent turn. The native loop
checks these fingerprints and the original paused-job references before and after
host admission; the host also verifies its writer, Stop authority and mounted
runtime, and durably consumes the envelope before returning `True`. A missing or
lost acknowledgement resumes nothing. A later child report or queued input is an
ordinary new turn. When accepted input requires continuation of the still-active
turn, that turn pauses at its first native boundary before dispatch, retaining the
same generation.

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

## Existing child and job owners

`live_job.wait` stays an observation. Pause wakes its existing wait with
`wake_reason: "paused"` and the current job identity/status; it does not claim
completion or serialize a Python wait stack. The streaming engine then saves
its ordinary boundary before another model request.

An owned background task must finish, or return an explicit native tool
continuation through its mounted tool's `resume_execution`. The existing
`live.jobs` JobStore records that continuation in the original call/job row with
status `paused`. The live envelope's `jobs` list contains only paused
`job_id`, `call_id`, original `parallel_group_id` and `continuation` fingerprints
of those rows. Completed
history is retained in its existing ledger and does not block or resume.
`session.pause_waiting` names current jobs that have not yet settled. An
external operation that cannot settle remains that specific unresolved job.

The parent saves its live envelope only after current job tasks settle and
their inbox events are processed. The host must also confirm owned child
teardown; a detached child or an accepted cancellation request is not proof.
On a suspended mount, open the same JobStore without running `recover()` against
the exact saved transcript: ordinary recovery may reconcile results and change
the history witness. Restoration verifies the paused job references and starts
nothing. After native parent resume admission, or the explicit between-turn
live-envelope admission, and revalidation, the existing job executor consumes each paused row before scheduling the original tool's
continuation. A subsequent process loss is uncertainty, never automatic replay.

The real Foundation delegate owns the original child/call attribution, remaining
deadline and completion contract. Its host owns child checkpoint, remount and
once-only native admission. Paused-job Cancel invokes the mounted tool's
`cancel_execution`, whose delegate implementation awaits acknowledged
`session.cancel` under the original parent/call identity. Only then does the
JobStore publish cancellation. A refused cancellation retains the checkpoint;
Stop also revokes a child frame that arrived while current work was settling.

The real-Core tests in `tests/test_execution_suspension.py` use an offline
provider and fixture host persistence. They cover process release/remount,
parallel tool settlement, queued input under a new writer, both checkpoint
refusals and native resume refusals. `tests/test_job_execution_suspension.py`
also mounts the actual delegate and native child loop, preserves a completed
parallel sibling, and exercises job claims, Cancel and teardown races. These
fixtures do not prove an application's durable storage, live providers or
operating-system handoff. They use published binary Core 2.0.2. The fixture's
finite child host captures the native suspension at the mounted orchestrator
boundary and verifies this invocation's acknowledged frame while Core retains
its normal `session.execute` lifecycle. The host consumes that held outcome
before publishing delegate completion. It also requires completed owned child
teardown; a typed exception or an earlier disk record alone is insufficient.

Between-turn qualification also finishes a real parent while its delegated child
is active, releases/remounts the loop, and resumes the child once without another
parent request. It covers accepted queued input, duplicate Resume, refused or
consumed claims, changed history/configuration/job ownership and Cancel during
admission. Native parent failure already closes this loop and settles its owned
jobs; independently persistent host children need their own qualification and are
not made resumable by this envelope extension.

History checking is linear in the admitted parent's transcript bytes. Capture
fingerprints history once; resume fingerprints immediately before and after the
asynchronous host claim. Restoration itself starts no execution and does not
repeat that scan. The focused test counts these passes independently of child
count while preserving refusal of changed history at either claim boundary.
