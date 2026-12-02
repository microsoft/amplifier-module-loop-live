"""Real Core, streaming, live and delegate owners with offline host persistence.

The fixture does not qualify an application's process handoff or filesystem.
"""
import asyncio
import json
from pathlib import Path
from types import SimpleNamespace

import pytest
from amplifier_core import AmplifierSession, HookResult
from amplifier_core.message_models import ToolCall
from amplifier_module_loop_streaming.suspension import ExecutionSuspended, ToolExecutionSuspended
from amplifier_module_tool_delegate import DelegateTool

from amplifier_module_loop_live.job_store import JobStore
from amplifier_module_loop_live.host import HostAdapter
from amplifier_module_loop_live.runtime import Input, Runtime
from test_execution_suspension import Effect, Owner, Provider, close


class ChildPaused(BaseException):
    def __init__(self, child):
        self.child = child


class Children:
    """Fixture host owns child history, native checkpoint, claim and teardown."""
    def __init__(self, root, runtime, provider, effect, counts):
        self.root, self.runtime = Path(root), runtime
        self.provider, self.effect, self.counts = provider, effect, counts
        self.active = set()
        self.terminal = []
        self.cancelled = set()
        self.admit_cancel = True
        self.checkpointed, self.finish_teardown = asyncio.Event(), asyncio.Event()
        self.tearing_down = asyncio.Event()
        self.finish_teardown.set()

    async def run(self, identity, instruction=None, *, resume=False):
        child_root = self.root / identity
        child_root.mkdir(exist_ok=True)
        session = AmplifierSession({"session": {
            "orchestrator": {"module": "loop-live", "config": {"min_delay_between_calls_ms": 0}},
            "context": {"module": "context-simple"}}, "providers": []}, session_id=identity)
        await session.initialize()
        self.active.add(identity)
        coordinator, paused = session.coordinator, None
        terminal = self.terminal
        class FiniteHost(HostAdapter):
            def finite_finished(self, scope, coordinator, status, result=""):
                terminal.append((identity, status))
        coordinator.register_capability("live.host", FiniteHost())
        await coordinator.mount("providers", self.provider, name="fixture")
        await coordinator.mount("tools", self.effect, name="effect")
        context = coordinator.get("context")
        owner = Owner(child_root, self.runtime, context)
        acknowledged = None
        async def checkpoint(frame):
            nonlocal acknowledged
            if await owner.checkpoint(frame) is True:
                acknowledged = frame
                self.checkpointed.set()
                return True
            return False
        coordinator.register_capability("execution.suspension", SimpleNamespace(
            requested=owner.requested, checkpoint=checkpoint))
        coordinator.register_capability("execution.resume", owner.claim)
        def check_frame(frame):
            owner.check()
            boundary = json.loads((child_root / "boundary.json").read_text())
            if (not owner.requested() or self.runtime.stop_requested
                    or acknowledged != frame or boundary["continuation"] != frame):
                raise ValueError("Child did not acknowledge this invocation's native pause")

        class FiniteExecution:
            """Fixture host captures native suspension before Core's string boundary."""
            def __init__(self, original):
                self.original, self.suspended = original, None

            def __getattr__(self, name):
                return getattr(self.original, name)

            async def execute(self, *args, **kwargs):
                try:
                    return await self.original.execute(*args, **kwargs)
                except ExecutionSuspended as suspended:
                    check_frame(suspended.continuation)
                    self.suspended = json.loads(json.dumps(suspended.continuation))
                    return ""  # Private return to Core; consumed before delegate completion.

        try:
            if resume:
                boundary = json.loads((child_root / "boundary.json").read_text())
                await context.set_messages(boundary["messages"])
                result = await coordinator.get("orchestrator").resume(boundary["continuation"], context,
                    coordinator.get("providers"), coordinator.get("tools"), coordinator.hooks, coordinator)
            else:
                execution = FiniteExecution(coordinator.get("orchestrator"))
                await coordinator.mount("orchestrator", execution)
                result = await session.execute(instruction)
                if execution.suspended is not None:
                    check_frame(execution.suspended)
                    raise ExecutionSuspended(execution.suspended)
        except ExecutionSuspended as suspended:
            # The same current acknowledgement is required on direct native resume.
            check_frame(suspended.continuation)
            paused = {"session_id": identity, "frame_id": acknowledged["id"]}
        finally:
            try:
                if acknowledged is not None:
                    self.tearing_down.set()
                    await self.finish_teardown.wait()
            finally:
                await session.cleanup()
                self.active.remove(identity)
        if paused:
            raise ChildPaused(paused)
        return {"session_id": identity, "output": result}

    async def spawn(self, **kwargs):
        self.counts["spawn"] += 1
        return await self.run(kwargs["sub_session_id"], kwargs["instruction"])

    def capture(self, error, delegation):
        if not isinstance(error, ChildPaused):
            return None
        assert error.child["session_id"] not in self.active
        return ToolExecutionSuspended({"version": 1, "kind": "delegate",
            "delegation": delegation, "child": error.child})

    async def resume(self, continuation):
        from amplifier_module_loop_live.scope import JOB_CALL
        if JOB_CALL.get():
            dispatch = self.parent._tool_dispatch_contexts[asyncio.current_task()]
            assert dispatch["parallel_group_id"] == continuation["delegation"]["parallel_group_id"]
        child = continuation["child"]
        boundary = json.loads((self.root / child["session_id"] / "boundary.json").read_text())
        assert boundary["continuation"]["id"] == child["frame_id"]
        self.counts["resume"] += 1
        return await self.run(child["session_id"], resume=True)

    async def cancel(self, *, session_id):
        if session_id in self.active or not self.admit_cancel:
            return False
        root = self.root / session_id
        boundary = json.loads((root / "boundary.json").read_text())
        (root / ("claimed-" + boundary["continuation"]["id"])).write_text("cancelled")
        self.cancelled.add(session_id)
        return True


async def start(root, provider, child_provider, effect, counts, *, restored=False, root_effect=None, between_turns=False):
    root = Path(root)
    runtime = Runtime(session_id="original-parent")
    session = AmplifierSession({"session": {
        "orchestrator": {"module": "loop-live", "config": {"min_delay_between_calls_ms": 0}},
        "context": {"module": "context-simple"}}, "agents": {"worker": {}}, "providers": []},
        session_id=runtime.session_id)
    await session.initialize()
    coordinator = session.coordinator
    await coordinator.mount("providers", provider, name="fixture")
    delegate = DelegateTool(coordinator, {"features": {"return_contract": {"enabled": False}},
                                         "settings": {"timeout": None}})
    await coordinator.mount("tools", delegate, name="delegate")
    if root_effect is not None:
        await coordinator.mount("tools", root_effect, name=root_effect.name)
    context = coordinator.get("context")
    owner = Owner(root, runtime, context)
    ledger = JobStore(root / "jobs")
    children = Children(root, runtime, child_provider, effect, counts)
    children.parent = coordinator
    for key, value in {"live.runtime": runtime, "live.jobs": ledger,
            "execution.suspension": owner, "execution.resume": owner.claim,
            "live.suspend": owner.live_checkpoint, "session.spawn": children.spawn,
            "session.suspension": children, "session.execution_resume": children.resume,
            "session.cancel": children.cancel}.items():
        coordinator.register_capability(key, value)
    if between_turns:
        coordinator.register_capability("live.resume", owner.claim_live)
    completions = []
    async def completed(event, data):
        completions.append(data)
        return HookResult()
    coordinator.hooks.register("delegate:agent_completed", completed)
    if restored:
        boundary = json.loads((root / "boundary.json").read_text())
        await context.set_messages(boundary["messages"])
        coordinator.register_capability("live.suspended_execution", json.loads((root / "live.json").read_text()))
    task = asyncio.create_task(session.execute(""))
    await runtime.wait_for(lambda e: e["type"] == "session.ready", 3)
    return SimpleNamespace(session=session, runtime=runtime, task=task, owner=owner,
        ledger=ledger, children=children, completions=completions, loop=coordinator.get("orchestrator"))


async def finish(state):
    await close(state.session, state.runtime, state.task)
    state.ledger.close()


async def delegate_and_wait(state, provider, child_provider):
    await state.runtime.submit(Input("user", "parent original", id="original-input"))
    await provider.request()
    await provider.reply(calls=[ToolCall(id="original-call", name="delegate", arguments={
        "agent": "worker", "instruction": "child original", "context_depth": "none", "async": True})])
    await provider.request()
    await child_provider.request()
    job_id = next(identity for identity, job in state.loop.jobs.items() if job["call_id"] == "original-call")
    waiting = asyncio.Event()
    maintain = state.loop.schedule_waiting_context_maintenance
    def entered_wait():
        waiting.set()
        return maintain()
    state.loop.schedule_waiting_context_maintenance = entered_wait
    await provider.reply(calls=[ToolCall(id="original-wait", name="live_job", arguments={
        "action": "wait", "job_id": job_id})])
    await asyncio.wait_for(waiting.wait(), 3)
    return job_id


async def pause_child(state, provider, child_provider):
    job_id = await delegate_and_wait(state, provider, child_provider)
    generation = state.runtime.generation["id"]
    await state.runtime.request_pause("pause")
    await state.runtime.wait_for(lambda e: e["type"] == "tool.post" and e.get("call_id") == "original-wait", 3)
    assert not state.runtime.pause_ready and not (state.owner.root / "live.json").exists()
    assert not state.loop.jobs[job_id]["task"].done()
    assert provider.requests.empty()
    await child_provider.reply(calls=[ToolCall(id="child-effect", name="effect", arguments={})])
    await state.runtime.wait_for(lambda e: e["type"] == "session.suspended", 3)
    assert not state.children.active
    assert not state.children.terminal
    assert state.ledger.rows["original-call"]["status"] == "paused"
    assert state.loop.jobs[job_id]["task"].done()
    return job_id, generation


async def test_actual_wait_and_delegate_resume_the_original_child_job_and_call(tmp_path):
    provider, child_provider, effect = Provider(), Provider(), Effect()
    counts = {"spawn": 0, "resume": 0}
    state = await start(tmp_path, provider, child_provider, effect, counts)
    try:
        job_id, generation = await pause_child(state, provider, child_provider)
        assert effect.count == 0 and counts == {"spawn": 1, "resume": 0}
        assert not state.completions
        await state.runtime.release_paused("pause")
        await asyncio.wait_for(state.task, 3)
    finally:
        await finish(state)
    state = await start(tmp_path, provider, child_provider, effect, counts, restored=True)
    try:
        assert counts == {"spawn": 1, "resume": 0} and effect.count == 0
        await state.runtime.resume_paused("pause")
        child_request = await child_provider.request()
        assert str(child_request.messages).count("child original") == 1
        assert effect.count == 1 and counts == {"spawn": 1, "resume": 1}
        request = await provider.request()
        assert "paused" in str(request.messages)
        assert str(request.messages).count("parent original") == 1
        assert next(iter(state.loop.jobs)) == job_id
        await provider.reply(calls=[ToolCall(id="resumed-wait", name="live_job", arguments={
            "action": "wait", "job_id": job_id})])
        await state.runtime.wait_for(lambda e: e["type"] == "tool.pre" and e.get("call_id") == "resumed-wait", 3)
        await child_provider.reply("child completed")
        request = await provider.request()
        assert "child completed" in str(request.messages)
        assert len(state.completions) == 1
        assert state.completions[0]["tool_call_id"] == "original-call"
        assert state.ledger.rows["original-call"]["status"] == "returned"
        results = [row for row in await state.session.coordinator.get("context").get_messages()
                   if row.get("tool_call_id") == "original-call"]
        assert len(results) == 1 and "child completed" in results[0]["content"]
        await provider.reply("parent completed")
        completed = await state.runtime.wait_for(lambda e: e["type"] == "generation.finished", 3)
        assert completed["generation_id"] == generation
        assert counts == {"spawn": 1, "resume": 1} and effect.count == 1
    finally:
        await finish(state)


@pytest.mark.parametrize("refusal", ["stop", "admission"])
async def test_parent_refusal_never_claims_or_resumes_its_paused_child(tmp_path, refusal):
    provider, child_provider, effect = Provider(), Provider(), Effect()
    counts = {"spawn": 0, "resume": 0}
    state = await start(tmp_path, provider, child_provider, effect, counts)
    try:
        await pause_child(state, provider, child_provider)
        if refusal == "stop":
            await state.runtime.submit(Input("stop", target="cancel"))
            await asyncio.wait_for(state.task, 3)
        else:
            state.owner.admit = False
            await state.runtime.resume_paused("pause")
            with pytest.raises(RuntimeError):
                await asyncio.wait_for(state.task, 3)
        assert counts == {"spawn": 1, "resume": 0} and effect.count == 0
        assert state.ledger.rows["original-call"]["status"] == ("cancelled" if refusal == "stop" else "paused")
        assert not state.children.active
        assert provider.requests.empty() and child_provider.requests.empty()
    finally:
        await finish(state)


async def test_terminal_history_is_preserved_without_blocking_or_replaying_jobs(tmp_path):
    ledger = JobStore(tmp_path / "jobs")
    ledger.begin(ToolCall(id="old-call", name="delegate", arguments={"instruction": "old"}),
                 "old-job", "old receipt")
    ledger.finish("old-call", "original saved outcome", "returned")
    ledger.close()
    provider, child_provider, effect = Provider(), Provider(), Effect()
    counts = {"spawn": 0, "resume": 0}
    state = await start(tmp_path, provider, child_provider, effect, counts)
    try:
        await pause_child(state, provider, child_provider)
        assert state.loop.jobs["old-job"]["result"] == "original saved outcome"
        saved = json.loads((tmp_path / "live.json").read_text())
        assert [row["call_id"] for row in saved["jobs"]] == ["original-call"]
        await state.runtime.release_paused("pause")
        await asyncio.wait_for(state.task, 3)
    finally:
        await finish(state)
    state = await start(tmp_path, provider, child_provider, effect, counts, restored=True)
    try:
        assert state.loop.jobs["old-job"]["result"] == "original saved outcome"
        assert counts == {"spawn": 1, "resume": 0}
        await state.runtime.release_paused("pause")
        await asyncio.wait_for(state.task, 3)
    finally:
        await finish(state)


async def test_job_checkpoint_failure_never_confirms_parent_pause(tmp_path, monkeypatch):
    provider, child_provider, effect = Provider(), Provider(), Effect()
    counts = {"spawn": 0, "resume": 0}
    state = await start(tmp_path, provider, child_provider, effect, counts)
    try:
        await delegate_and_wait(state, provider, child_provider)
        def refused(*args):
            raise OSError("fixture publication refused")
        monkeypatch.setattr(state.ledger, "suspend", refused)
        await state.runtime.request_pause("pause")
        await child_provider.reply(calls=[ToolCall(id="child-effect", name="effect", arguments={})])
        with pytest.raises(RuntimeError):
            await asyncio.wait_for(state.task, 3)
        assert not any(e["type"] == "session.suspended" for e in state.runtime.events)
        assert not (tmp_path / "live.json").exists()
        assert effect.count == 0 and counts == {"spawn": 1, "resume": 0}
        assert state.ledger.rows["original-call"]["status"] == "pending"
    finally:
        await finish(state)


def test_claimed_job_after_process_loss_recovers_uncertainty_without_replay(tmp_path):
    ledger = JobStore(tmp_path / "jobs")
    call = ToolCall(id="original-call", name="delegate", arguments={"instruction": "original"})
    continuation = {"version": 1, "kind": "delegate", "child": {"frame_id": "saved-frame"}}
    ledger.begin(call, "original-job", "original receipt")
    ledger.suspend(call.id, continuation)
    transcript, recovered = ledger.recover([])
    assert transcript == [] and recovered == []
    ledger.resume_paused(call.id, continuation)
    with pytest.raises(RuntimeError, match="consumed"):
        ledger.resume_paused(call.id, continuation)
    ledger.close()
    ledger = JobStore(tmp_path / "jobs")
    try:
        transcript, recovered = ledger.recover([])
        assert ledger.rows[call.id]["status"] == "interrupted"
        assert "unconfirmed" in ledger.rows[call.id]["result"]
        assert len(recovered) == 1
        assert any(row.get("tool_call_id") == call.id for row in transcript)
    finally:
        ledger.close()


@pytest.mark.parametrize("acknowledged", [False, True])
async def test_cancel_paused_child_needs_ack_and_preserves_original_job(tmp_path, acknowledged):
    provider, child_provider, effect = Provider(), Provider(), Effect()
    counts = {"spawn": 0, "resume": 0}
    state = await start(tmp_path, provider, child_provider, effect, counts)
    try:
        job_id, _ = await pause_child(state, provider, child_provider)
        state.children.admit_cancel = acknowledged
        cursor = state.runtime.sequence
        await state.runtime.submit(Input("cancel_job", target=job_id))
        await state.runtime.wait_for(lambda e: e["sequence"] > cursor and
            e["type"] == ("job.cancelled" if acknowledged else "command.rejected"), 3)
        await state.runtime.wait_for(lambda e: e["sequence"] > cursor and e["type"] == "session.suspended", 3)
        assert state.ledger.rows["original-call"]["status"] == ("cancelled" if acknowledged else "paused")
        assert bool(state.children.cancelled) is acknowledged
        assert effect.count == 0 and counts == {"spawn": 1, "resume": 0}
        await state.runtime.release_paused("pause")
        await asyncio.wait_for(state.task, 3)
    finally:
        await finish(state)
    if acknowledged:
        state = await start(tmp_path, provider, child_provider, effect, counts, restored=True)
        try:
            await state.runtime.resume_paused("pause")
            request = await provider.request()
            assert "cancelled" in str(request.messages)
            assert counts == {"spawn": 1, "resume": 0} and effect.count == 0
            assert state.loop.jobs[job_id]["status"] == "cancelled"
            await provider.reply("stopped child acknowledged")
            await state.runtime.wait_for(lambda e: e["type"] == "generation.finished", 3)
        finally:
            await finish(state)


async def test_stop_while_child_is_running_never_announces_a_pause(tmp_path):
    provider, child_provider, effect = Provider(), Provider(), Effect()
    counts = {"spawn": 0, "resume": 0}
    state = await start(tmp_path, provider, child_provider, effect, counts)
    try:
        await delegate_and_wait(state, provider, child_provider)
        await state.runtime.request_pause("pause")
        await state.runtime.submit(Input("stop", target="cancel"))
        await asyncio.wait_for(state.task, 3)
        assert state.runtime.events[-1]["status"] == "cancelled"
        assert not any(e["type"] == "session.suspended" for e in state.runtime.events)
        assert not state.children.active and effect.count == 0
        assert counts == {"spawn": 1, "resume": 0}
    finally:
        await finish(state)


async def test_stop_after_child_checkpoint_waits_for_teardown_not_a_pause_receipt(tmp_path):
    provider, child_provider, effect = Provider(), Provider(), Effect()
    counts = {"spawn": 0, "resume": 0}
    state = await start(tmp_path, provider, child_provider, effect, counts)
    try:
        state.children.finish_teardown.clear()
        await delegate_and_wait(state, provider, child_provider)
        await state.runtime.request_pause("pause")
        await child_provider.reply(calls=[ToolCall(id="child-effect", name="effect", arguments={})])
        await asyncio.wait_for(state.children.checkpointed.wait(), 3)
        await asyncio.wait_for(state.children.tearing_down.wait(), 3)
        assert state.children.active and not state.runtime.pause_ready
        assert state.ledger.rows["original-call"]["status"] == "pending"
        await state.runtime.submit(Input("stop", target="cancel"))
        await asyncio.wait_for(state.task, 3)
        assert not state.children.active and effect.count == 0
        assert not any(e["type"] == "session.suspended" for e in state.runtime.events)
        assert state.ledger.rows["original-call"]["status"] == "cancelled"
    finally:
        state.children.finish_teardown.set()
        await finish(state)


async def test_foreground_delegate_keeps_completed_parallel_sibling_through_remount(tmp_path):
    provider, child_provider, effect, root_effect = Provider(), Provider(), Effect(), Effect()
    root_effect.name = "root_effect"
    counts = {"spawn": 0, "resume": 0}
    state = await start(tmp_path, provider, child_provider, effect, counts, root_effect=root_effect)
    try:
        await state.runtime.submit(Input("user", "parent original", id="original-input"))
        await provider.request()
        await provider.reply(calls=[
            ToolCall(id="original-call", name="delegate", arguments={"agent": "worker",
                "instruction": "child original", "context_depth": "none"}),
            ToolCall(id="settled-sibling", name="root_effect", arguments={})])
        await child_provider.request()
        await asyncio.wait_for(root_effect.started.get(), 3)
        await state.runtime.request_pause("pause")
        await child_provider.reply(calls=[ToolCall(id="child-effect", name="effect", arguments={})])
        await state.runtime.wait_for(lambda e: e["type"] == "session.suspended", 3)
        assert not state.loop.jobs and not state.children.active
        assert root_effect.count == 1 and effect.count == 0
        assert state.runtime.suspended["continuation"]["phase"] == "settling_tools"
        await state.runtime.release_paused("pause")
        await asyncio.wait_for(state.task, 3)
    finally:
        await finish(state)
    state = await start(tmp_path, provider, child_provider, effect, counts,
                        restored=True, root_effect=root_effect)
    try:
        await state.runtime.resume_paused("pause")
        await child_provider.request()
        assert root_effect.count == 1 and effect.count == 1
        await child_provider.reply("child completed")
        request = await provider.request()
        assert "child completed" in str(request.messages)
        rows = await state.session.coordinator.get("context").get_messages()
        assert len([row for row in rows if row.get("tool_call_id") == "settled-sibling"]) == 1
        assert len(state.completions) == 1 and state.completions[0]["tool_call_id"] == "original-call"
        assert counts == {"spawn": 1, "resume": 1}
        await provider.reply("parent completed")
        await state.runtime.wait_for(lambda e: e["type"] == "generation.finished", 3)
    finally:
        await finish(state)


async def finished_parent(state, provider, child_provider, *, pause_at_completion=False):
    await state.runtime.submit(Input("user", "parent original", id="original-input"))
    await provider.request()
    await provider.reply(calls=[ToolCall(id="original-call", name="delegate", arguments={
        "agent": "worker", "instruction": "child original", "context_depth": "none", "async": True})])
    await provider.request()
    await child_provider.request()
    if pause_at_completion:
        async def checkpoint():
            await state.runtime.request_pause("between-turns")
        state.session.coordinator.register_capability("live.checkpoint", checkpoint)
    await provider.reply("parent finished")
    finished = await state.runtime.wait_for(lambda e: e["type"] == "generation.finished", 3)
    assert state.runtime.generation is None and finished["active_job_ids"]
    return finished


@pytest.mark.parametrize("pause_at_completion", [False, True])
async def test_finished_parent_pauses_and_resumes_only_its_original_child(tmp_path, pause_at_completion, monkeypatch):
    from amplifier_module_loop_live import suspension
    fingerprint, history_reads = suspension.fingerprint, []
    def observed(value):
        if isinstance(value, list):
            history_reads.append(len(value))
        return fingerprint(value)
    monkeypatch.setattr(suspension, 'fingerprint', observed)
    provider, child_provider, effect = Provider(), Provider(), Effect()
    counts = {"spawn": 0, "resume": 0}
    state = await start(tmp_path, provider, child_provider, effect, counts, between_turns=True)
    try:
        finished = await finished_parent(state, provider, child_provider,
                                         pause_at_completion=pause_at_completion)
        await state.runtime.request_pause("between-turns")
        await child_provider.reply(calls=[ToolCall(id="child-effect", name="effect", arguments={})])
        await state.runtime.wait_for(lambda e: e["type"] == "session.suspended", 3)
        envelope = json.loads((tmp_path / "live.json").read_text())
        assert len(history_reads) == 1  # Capture once, independently of child count.
        assert envelope["generation"] is None and envelope["turn"] is None
        assert len(envelope["jobs"]) == 1
        assert effect.count == 0 and counts == {"spawn": 1, "resume": 0}
        assert provider.requests.empty() and not state.children.active
        await state.runtime.release_paused("between-turns")
        await asyncio.wait_for(state.task, 3)
    finally:
        await finish(state)
    state = await start(tmp_path, provider, child_provider, effect, counts,
                        restored=True, between_turns=True)
    try:
        assert state.runtime.generation is None and provider.requests.empty()
        assert len(history_reads) == 1  # An inert restored mount needs no history scan.
        await state.runtime.resume_paused("between-turns")
        await state.runtime.resume_paused("between-turns")  # Duplicate control cannot dispatch twice.
        child_request = await child_provider.request()
        assert str(child_request.messages).count("child original") == 1
        assert effect.count == 1 and counts == {"spawn": 1, "resume": 1}
        assert provider.requests.empty()
        assert len(history_reads) == 3  # Fresh validation before and after claim.
        assert not any(e["type"].startswith("generation.") for e in state.runtime.events)
        await child_provider.reply("child completed")
        request = await provider.request()
        assert str(request.messages).count("parent original") == 1
        assert "child completed" in str(request.messages)
        await provider.reply("new report turn")
        report = await state.runtime.wait_for(lambda e: e["type"] == "generation.finished", 3)
        assert report["generation_id"] != finished["generation_id"]
        assert "original-input" not in report["input_ids"]
        assert len(state.completions) == 1
        assert counts == {"spawn": 1, "resume": 1} and effect.count == 1
    finally:
        await finish(state)


async def test_between_turn_pause_requires_explicit_host_envelope_admission(tmp_path):
    provider, child_provider, effect = Provider(), Provider(), Effect()
    counts = {"spawn": 0, "resume": 0}
    state = await start(tmp_path, provider, child_provider, effect, counts)
    try:
        await finished_parent(state, provider, child_provider)
        with pytest.raises(RuntimeError, match="does not support suspension"):
            await state.runtime.request_pause("unsupported")
        assert state.runtime.pause_epoch is None
        assert not (tmp_path / "live.json").exists()
    finally:
        await finish(state)


@pytest.mark.parametrize("change", ["refusal", "consumed", "history-before", "history-during",
                                    "config-before", "config-during", "jobs-during", "cancel-during"])
async def test_between_turn_admission_refusal_and_changed_binding_resume_nothing(tmp_path, change):
    provider, child_provider, effect = Provider(), Provider(), Effect()
    counts = {"spawn": 0, "resume": 0}
    state = await start(tmp_path, provider, child_provider, effect, counts, between_turns=True)
    try:
        await finished_parent(state, provider, child_provider)
        await state.runtime.request_pause("held")
        await child_provider.reply(calls=[ToolCall(id="child-effect", name="effect", arguments={})])
        await state.runtime.wait_for(lambda e: e["type"] == "session.suspended", 3)
        if change == "refusal":
            state.owner.admit = False
        elif change == "consumed":
            (tmp_path / "claimed-live-held").write_text("consumed")
        elif change == "history-before":
            await state.owner.context.set_messages([])
        elif change == "config-before":
            state.loop.config["max_iterations"] = 1
        else:
            original = state.owner.claim_live
            async def claim(envelope):
                accepted = await original(envelope)
                if change == "history-during":
                    await state.owner.context.set_messages([])
                elif change == "config-during":
                    state.loop.config["max_iterations"] = 1
                elif change == "jobs-during":
                    state.ledger.rows["original-call"]["job_id"] = "different-job"
                else:
                    await state.runtime.submit(Input("stop", target="cancel", id="cancel"))
                return accepted
            state.session.coordinator.register_capability("live.resume", claim)
        await state.runtime.resume_paused("held")
        if change == "cancel-during":
            await asyncio.wait_for(state.task, 3)
            assert state.runtime.events[-1]["status"] == "cancelled"
            assert len(state.children.cancelled) == 1
        else:
            with pytest.raises((RuntimeError, ValueError)):
                await asyncio.wait_for(state.task, 3)
        assert counts == {"spawn": 1, "resume": 0} and effect.count == 0
        assert provider.requests.empty() and child_provider.requests.empty()
    finally:
        await finish(state)


async def test_between_turn_queued_input_survives_release_and_remount(tmp_path):
    provider, child_provider, effect = Provider(), Provider(), Effect()
    counts = {"spawn": 0, "resume": 0}
    state = await start(tmp_path, provider, child_provider, effect, counts, between_turns=True)
    try:
        finished = await finished_parent(state, provider, child_provider)
        await state.runtime.request_pause("held")
        await child_provider.reply(calls=[ToolCall(id="child-effect", name="effect", arguments={})])
        await state.runtime.wait_for(lambda e: e["type"] == "session.suspended", 3)
        await state.runtime.submit(Input("user", "next original input", id="next-input"))
        await state.runtime.release_paused("held")
        await asyncio.wait_for(state.task, 3)
        assert provider.requests.empty()
        envelope = json.loads((tmp_path / "live.json").read_text())
        assert [row["id"] for row in envelope["pending"]] == ["next-input"]
        assert envelope["generation"] is None and envelope["turn"] is None
    finally:
        await finish(state)
    state = await start(tmp_path, provider, child_provider, effect, counts,
                        restored=True, between_turns=True)
    try:
        await state.runtime.resume_paused("held")
        await child_provider.request()
        request = await provider.request()
        assert str(request.messages).count("parent original") == 1
        assert str(request.messages).count("next original input") == 1
        delivered = await state.runtime.wait_for(lambda e: e["type"] == "input.delivered", 3)
        assert delivered["input_id"] == "next-input"
        assert delivered["generation_id"] != finished["generation_id"]
        assert counts == {"spawn": 1, "resume": 1} and effect.count == 1
        await provider.reply("next turn completed")
        next_finished = await state.runtime.wait_for(lambda e: e["type"] == "generation.finished", 3)
        await child_provider.reply("child completed")
        await provider.request()
        await provider.reply("child report completed")
        await state.runtime.wait_for(lambda e: e["type"] == "generation.finished"
                                    and e["sequence"] > next_finished["sequence"], 3)
    finally:
        await finish(state)
