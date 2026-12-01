# Amplifier loop-live

An event-driven orchestrator for Amplifier. Hosts can submit identified user
messages and external observations while work runs, receive progress events,
and manage background delegation. Without a live runtime, execution returns a
normal finite result. Provider-native steering is optional; other providers
receive updates at request boundaries.

This is an experimental extraction from Amplifier Converge. It follows the
dependency on loop-streaming's implementation and is not yet a stable community
API. The optional CLI adapter has separate dependencies and packaging under
`adapters/cli`; importing the core never imports that adapter or either app.

## Install

Install into an Amplifier host environment (amplifier-core is a peer dependency):

```sh
uv pip install 'git+https://github.com/microsoft/amplifier-module-loop-live'
```

The repository is private during development; normal GitHub authentication is
required. The module has no executable. The CLI adapter supplies the terminal
experience; Amplifier Converge supplies its own browser and session host.

## Bundle configuration

```yaml
session:
  orchestrator:
    module: loop-live
    source: git+https://github.com/microsoft/amplifier-module-loop-live@main
    config:
      background_delegate: true
```

Keep the module source on `main`; consuming hosts stage and validate updates and
record installed revisions for rollback. Put this configuration in the host's
root bundle or standalone execution composition, alongside its context module.
Reusable behaviors leave orchestrator selection to that host. The former
`behaviors/live.yaml` selector has been removed; consumers of that path should
use the configuration above. YAML selects the loop; the application supplies its
live runtime. An ordinary host without that runtime keeps finite execution.

## Host contract

Create `amplifier_module_loop_live.runtime.Runtime`, register it as the
coordinator capability `live.runtime`, and own exactly one `session.execute()`
task. Submit `Input` values of kind `user`, `steer`, `service`, `cancel_job`, or
`stop`. A service must have a distinct source and cannot authorize actions.
Observe runtime events to distinguish acceptance, delivery, tool reports, and
verified outcomes. Stop and await the execution task before cleaning up a session.

Optional capabilities are `live.host` (a `HostAdapter`), `live.jobs` (a private
`JobStore`), `live.checkpoint`, and `live.attachments.encode`. The host owns
approval policy, transport authentication, persistence location, and shutdown.
`live_job.wait` sleeps until input or a child report arrives, or a background job settles, including
a sibling of the selected job. Its legacy `timeout` argument is accepted but no
longer causes periodic model requests. Use `live_job.read` for an immediate status
snapshot. Stop still cancels the foreground wait through ordinary loop teardown.
When the turn engine offers measured context maintenance, an actual wait also
offers that quiet interval to its checkpoint scheduler, including during an
active goal. This does not wait for compaction, cancel or restart a delegate,
or introduce a timer wake. Already-queued input takes precedence; new input or
a delegate result wakes the wait normally. Context keeps a paid checkpoint's
outcome known while answering new messages, and rejects stale publication if
its source or pending operations changed. Older engines without the optional hook
retain the same waiting behavior.

A host performing cooperative maintenance can call
`await runtime.request_maintenance(request_id, generation_id)` for the exact
active generation. This wakes `live_job.wait` once with `wake_reason="maintenance"`,
including a request registered immediately before the wait. Repeating the same
request never rearms it. `runtime.clear_maintenance(request_id)`, Stop, or the
generation ending invalidates the marker. It admits no input, starts no turn,
and neither cancels nor resumes a job. The host owns any save/return instruction,
child coordination and persistence; this is not a native suspension protocol.

Runtime history is bounded observation, not a replay log. Saved interrupted jobs
are evidence and are never automatically dispatched again.

For ordinary root tool media, the inherited STREAMING engine uses the host's
optional refs-only settlement, final post-hook boundary and durable checkpoint.
The host may return a request-local provider view from `prepare_provider`;
returning `None` preserves legacy mutation-only adapters. `execution_registration`
is an optional synchronous context manager yielding `(coordinator, hooks)`.
It observes actual late LIVE hooks and public tool mounts, then closes before
the first finite or live turn so a participating host can seal its hook graph.
The default is a no-op, not a media-qualification witness. Hosts retain media
enablement, final-hook qualification, checkpoint acknowledgment and teardown.
This does not add background-job media, child forwarding or CLI integration.

LIVE binds its own consumer-readiness registration at mount (STREAMING mount is
not invoked by inheritance). It refreshes immediately before closing finite or
live execution registration, after late hooks/tools and checkpoint installation.
The report is literal `ready: true/false`, independent of `cap.enabled` or a
previous image result. The host still seals and enables; cleanup withdraws
readiness, and post-hook observations cannot restore a retired consumer.

If a provider, hook, or host guard cancels an active turn, the live owner settles
through the same cancellation cleanup as Stop. It emits `generation.detached`
with cancellation unconfirmed and `session.closed` with cancelled status; it
does not report success or replay completed tools. Hosts must still reconcile
external effects before resuming interrupted work.

`JobStore.recover(transcript)` compares each saved call and result with the
checkpoint. A returned job whose exact evidence is already present reconciles
silently; the absence of an old display notice is not a recovery event. Missing
calls/results and queued receipts are repaired, conflicting results fail closed,
and newly uncertain outcomes are reported. The returned `recovered` list contains
jobs with actual restoration/change or newly reported uncertainty, not every
job loaded from the ledger.

Recovery notices retain their stable job/call identities and service provenance.
Their optional `metadata.recovery` object contains `version: 1`, `job_id`,
`call_id`, `status`, `outcome`, and `reason` (`restored_evidence`,
`changed_evidence`, or `uncertain_outcome`) for host presentation. The private
ledger remembers which result's uncertainty was announced, so compaction that
removes only the notice stays quiet. That fingerprint is not a checkpoint
acknowledgment: restoring an older checkpoint or losing tool evidence still
requires reconciliation, even if the same result was announced earlier.

Live responses carry generation and delivered-input identities, separate from
provisional assistant content and native steering acceptance. See the
[generation event contract](docs/generation-events.md) and [anchored steering](docs/anchored-steering.md) before using completion
events to resolve a host request or send a notification.

Hosts sharing session storage may supply optional `live.activation` fencing.
Ownership lasts through idle until the host stops and joins the execution task;
idle does not release the writer. The former `live.park` callback is no longer
invoked. See [host ownership](docs/host-ownership.md) for admission and migration.
The loop does not choose a storage format or acquire a lock on the host's behalf.

The initial native extension still uses `native_bundle_live`, `steer_live`, and
`close_live` on the selected provider. These are experimental, explicitly
advertised capabilities; selecting a model by name alone does not supply them.

## Try the terminal experience

The customized CLI branch adds a separate `amplifier live` command. See the
[CLI adapter installation guide](adapters/cli/README.md). Its terminal currently
has its own small command set; this does not replace the ordinary CLI REPL.

## Development and verification

```sh
uv sync --group dev
uv run pytest -q
uv build
```

Core tests run without the CLI adapter or any provider package. They exercise
finite execution, dynamic prompts, queued steering, background delegation with
approval hooks, input identity/backpressure, and interruption recovery. The
optional adapter and application integration are tested separately by Amplifier
Converge's runtime suite.

### Job ledger storage boundary

`JobStore` uses a stable `owner.lock`: nonblocking `flock` on macOS/Linux and a
retained, nonblocking byte-zero CRT lock on Windows. Close or process exit releases
ownership. The lock file is never truncated, replaced or unlinked. Saved records
are explicitly UTF-8. Pending work after process loss remains uncertain and is
never automatically replayed.

The host must supply a trusted private storage location. On POSIX, new directories
and files request modes `0700` and `0600`; existing storage is not repaired. On
Windows, these mode bits do **not** supply private ACLs. The host must establish
the private directory and safe inheritance **before** constructing `JobStore` or
writing any payload. `JobStore` does not validate or repair Windows ACLs and is
not a security boundary against an untrusted writer with access to its directory.

Each update writes and flushes a same-directory temporary file before atomic
replacement. POSIX retains file `fsync`, `os.replace`, and directory `fsync`.
Windows uses file `fsync` and `MoveFileExW(REPLACE_EXISTING | WRITE_THROUGH)`,
without cross-volume copy or an `O_DIRECTORY` emulation. These request OS flushing;
Windows directory-metadata durability and arbitrary filesystem/hardware power-loss
behavior are not qualified. A refused Windows replacement retains the old file
and in-memory row, raises its Windows error, and cleans up the owned temporary
file; it is not retried. If cleanup also fails, the original error is retained
with a cleanup note. POSIX directory-flush failure can occur after replacement:
that is an uncertain committed state, not permission to repeat a dispatch.

The focused `windows-job-ledger` CI job targets ordinary CPython 3.13 x64 with a
non-editable wheel outside the checkout and binary Core 2.0.2. It requires native
import, contention, close/crash/termination release, Unicode recovery, and refused
replacement checks without skips. Source/model tests on POSIX are not native
Windows acceptance; this lane does not qualify application integration, ACL
provisioning, a live provider, network storage or power-loss recovery.

See [provenance](PROVENANCE.md) for the extraction boundary and upstream dependencies.

### Host continuation admission

The mounted loop advertises `live.continuation_guard_supported: true`. A host may
register async `live.continuation_guard() -> bool`. The loop calls it immediately
before each automatic goal continuation, including after an awaited goal
evaluator. False clears the goal and returns the last response without submitting
a new model request. Exceptions fail closed. The initial turn for an explicit
input always runs; this guard does not cancel current work, replay input, grant
permissions, or create a second scheduler. Hosts own durable pause/resume state.

Participating hosts can also preserve and explicitly resume an accepted root
generation through the engine's native continuation. See
[execution suspension](docs/execution-suspension.md) for the existing child/job
owners, host acknowledgement boundary and unsupported execution modes.

## Contributing

> [!NOTE]
> This project is not currently accepting external contributions, but we're actively working toward opening this up. We value community input and look forward to collaborating in the future. For now, feel free to fork and experiment!

Most contributions require you to agree to a
Contributor License Agreement (CLA) declaring that you have the right to, and actually do, grant us
the rights to use your contribution. For details, visit [Contributor License Agreements](https://cla.opensource.microsoft.com).

When you submit a pull request, a CLA bot will automatically determine whether you need to provide
a CLA and decorate the PR appropriately (e.g., status check, comment). Simply follow the instructions
provided by the bot. You will only need to do this once across all repos using our CLA.

This project has adopted the [Microsoft Open Source Code of Conduct](https://opensource.microsoft.com/codeofconduct/).
For more information see the [Code of Conduct FAQ](https://opensource.microsoft.com/codeofconduct/faq/) or
contact [opencode@microsoft.com](mailto:opencode@microsoft.com) with any additional questions or comments.

## Trademarks

This project may contain trademarks or logos for projects, products, or services. Authorized use of Microsoft
trademarks or logos is subject to and must follow
[Microsoft's Trademark & Brand Guidelines](https://www.microsoft.com/legal/intellectualproperty/trademarks/usage/general).
Use of Microsoft trademarks or logos in modified versions of this project must not cause confusion or imply Microsoft sponsorship.
Any use of third-party trademarks or logos are subject to those third-party's policies.
