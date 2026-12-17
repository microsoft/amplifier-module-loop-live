"""Portable host ownership: no application, lock store, or provider SDK imports."""

import asyncio
from contextlib import asynccontextmanager
from contextvars import ContextVar
from types import SimpleNamespace

import pytest

from amplifier_core import AmplifierSession
from amplifier_core.message_models import ToolCall
from amplifier_module_loop_live.runtime import Input, Runtime

from test_loop import Delegate, Provider


class Ownership:
    """Fixture implementation of the optional host activation capability."""

    def __init__(self):
        self.active = None
        self.bound = ContextVar("fixture_activation", default=None)

    def activate(self):
        self.active = object()
        self.bound.set(self.active)
        return self.active

    def current(self):
        return self.bound.get()

    def check(self, activation):
        if activation is None or activation is not self.active:
            raise RuntimeError("released or superseded activation")

    def bind(self, activation):
        self.check(activation)
        return self.bound.set(activation)

    def reset(self, token):
        self.bound.reset(token)

    def release(self, activation):
        self.check(activation)
        self.active = None

    @property
    def current_valid(self):
        return self.active is not None and self.current() is self.active


@asynccontextmanager
async def manager(ownership, park=None, *, native=False, errors=None):
    runtime = Runtime()
    runtime.capture_activation = ownership.current
    session = AmplifierSession({"session": {
        "orchestrator": {"module": "loop-live", "config": {
            "configured_bundle": True, "background_delegate": True,
            "min_delay_between_calls_ms": 0}},
        "context": {"module": "context-simple"}}, "providers": []},
        session_id=runtime.session_id)
    await session.initialize()
    provider, tool = Provider(), Delegate()
    if native:
        provider.native_bundle_live = True
        provider.steered = []

        async def steer(command):
            provider.steered.append(command)
            return False

        async def close():
            pass

        provider.steer_live, provider.close_live = steer, close
    await session.coordinator.mount("providers", provider, name="fixture")
    await session.coordinator.mount("tools", tool, name="delegate")
    checkpoints = []

    async def checkpoint(status=None):
        ownership.check(ownership.current())
        checkpoints.append((ownership.current(), status))

    for name, capability in {"live.runtime": runtime, "live.activation": ownership,
                             "live.park": park, "live.checkpoint": checkpoint}.items():
        session.coordinator.register_capability(name, capability)
    if errors is not None:
        loop = session.coordinator.get("orchestrator")
        execute = loop.execute

        async def capture(*args, **kwargs):
            try:
                return await execute(*args, **kwargs)
            except Exception as exc:
                errors.append(exc)
                raise

        loop.execute = capture
    task = asyncio.create_task(session.execute(""))
    try:
        await runtime.wait_for(lambda event: event["type"] == "session.ready", 3)
        yield SimpleNamespace(runtime=runtime, session=session, provider=provider,
                              tool=tool, task=task, checkpoints=checkpoints)
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        await session.cleanup()


@pytest.mark.asyncio
async def test_unbound_execute_fails_before_work_instead_of_losing_terminal_evidence():
    from amplifier_module_loop_live.orchestrator import BundleLiveOrchestrator

    ownership = Ownership()
    first = ownership.activate()
    runtime = Runtime()
    loop = BundleLiveOrchestrator({})
    coordinator = SimpleNamespace(get_capability=lambda name: ownership if name == "live.activation" else None)
    bound = ownership.bound.set(None)
    try:
        with pytest.raises(RuntimeError, match="released or superseded"):
            await loop._execute_live("", None, {}, {}, None, coordinator, runtime, None)
    finally:
        ownership.bound.reset(bound)
    assert ownership.current() is first
    assert not runtime.events
    assert not loop.running


@pytest.mark.asyncio
async def test_queue_captures_producing_task_not_latest_owner():
    ownership, runtime = Ownership(), Runtime()
    runtime.capture_activation = ownership.current
    first = ownership.activate()
    release = asyncio.Event()

    async def delayed_producer():
        await release.wait()
        await runtime.inbox.put(("child_report", {"report": "old"}))

    producer = asyncio.create_task(delayed_producer())
    ownership.release(first)
    second = ownership.activate()
    release.set()
    await producer
    runtime.inbox.put_nowait(("child_report", {"report": "new"}))
    old, new = runtime.inbox.get_nowait(), runtime.inbox.get_nowait()
    assert tuple(old) == ("child_report", {"report": "old"})
    assert old.activation is first
    assert new.activation is second
    with pytest.raises(RuntimeError, match="released or superseded"):
        ownership.bind(old.activation)
    ownership.bind(new.activation)
    assert ownership.current_valid


@pytest.mark.asyncio
async def test_duplicate_receipt_survives_host_reacquisition_without_requeue():
    ownership, runtime = Ownership(), Runtime()
    runtime.capture_activation = ownership.current
    first = ownership.activate()
    command = Input("user", "one task", id="same", activation=first)
    assert await runtime.submit(command) == "same"
    ownership.release(first)
    second = ownership.activate()
    assert await runtime.submit(Input("user", "one task", id="same", activation=second)) == "same"
    assert runtime.queued_inputs == 1
    assert runtime.inbox.qsize() == 1
    assert runtime.accepted["same"] is command
    assert len(runtime.events) == 1
    with pytest.raises(ValueError, match="different content"):
        await runtime.submit(Input("user", "changed task", id="same", activation=second))


@pytest.mark.asyncio
async def test_host_cannot_retire_between_dequeue_and_turn_start():
    ownership = Ownership()
    first = ownership.activate()
    async with manager(ownership) as live:
        event_loop = asyncio.get_running_loop()
        previous_factory = event_loop.get_task_factory()
        retirement_attempts = []

        def control_finished():
            # Model a host control finishing before the newly scheduled turn
            # gets its first execution slice. These are the host's idle checks.
            loop = live.session.coordinator.get("orchestrator")
            idle = not (live.runtime.queued_inputs or not live.runtime.inbox.empty()
                        or loop.pending or loop._active_jobs() or live.runtime.generation)
            retirement_attempts.append(idle)
            if idle:
                ownership.release(first)

        def schedule(loop, coroutine, **kwargs):
            if coroutine.cr_code.co_name == "turn":
                loop.call_soon(control_finished)
            if previous_factory:
                return previous_factory(loop, coroutine, **kwargs)
            return asyncio.Task(coroutine, loop=loop, **kwargs)

        event_loop.set_task_factory(schedule)
        try:
            await live.runtime.submit(Input("user", "first after idle", id="one", activation=first))
            await live.provider.request()
            assert retirement_attempts == [False]
            await live.provider.reply("completed with ownership")
            await live.runtime.wait_for(lambda event: event["type"] == "generation.finished", 3)
            starts = [e for e in live.runtime.events if e["type"] == "generation.started"]
            assert len(starts) == 1
            assert starts[0]["initial_input_id"] == "one"
            assert live.checkpoints == [(first, None)]
        finally:
            event_loop.set_task_factory(previous_factory)


@pytest.mark.asyncio
@pytest.mark.parametrize("command_activation", [None, object()])
async def test_bad_command_activation_fails_explicitly_without_hanging(command_activation):
    ownership = Ownership()
    ownership.activate()
    async with manager(ownership) as live:
        # Inbox production is admitted, but a malformed host supplied the
        # wrong turn token. This must become an explicit terminal failure.
        await live.runtime.submit(Input("user", "bad admission", activation=command_activation))
        with pytest.raises(RuntimeError, match="Manager turn failed"):
            await asyncio.wait_for(live.task, 3)
        assert live.runtime.closed
        assert live.provider.requests.empty()
        assert any(event["type"] == "generation.failed" for event in live.runtime.events)
        assert not any(event["type"] == "generation.finished" for event in live.runtime.events)
        assert all(status is not None for token, status in live.checkpoints)


@pytest.mark.asyncio
async def test_idle_keeps_writer_and_does_not_invoke_retired_parking_callback():
    ownership = Ownership()
    first = ownership.activate()
    parked = []

    async def park(*, activation):
        parked.append(activation)
        ownership.release(activation)

    async with manager(ownership, park) as live:
        await live.runtime.submit(Input("user", "first", id="one", activation=first))
        await live.provider.request()
        await live.provider.reply("first answer")
        await live.runtime.wait_for(lambda event: event["type"] == "session.idle"
                                   and event.get("text") == "first answer", 3)
        assert ownership.active is first
        await live.runtime.submit(Input("user", "second", id="two", activation=first))
        request = await live.provider.request()
        assert "second" in str(request.messages)
        await live.provider.reply("second answer")
        await live.runtime.wait_for(lambda event: event["type"] == "generation.finished"
                                   and event["input_ids"] == ["two"], 3)
        assert [token for token, status in live.checkpoints] == [first, first]
        assert parked == []
        await live.runtime.submit(Input("stop"))
        await asyncio.wait_for(live.task, 3)
        assert live.checkpoints[-1] == (first, "completed")


@pytest.mark.asyncio
@pytest.mark.parametrize("producer_token", ["stale", "missing", "foreign"])
@pytest.mark.parametrize("kind,payload", [
    ("child_report", {"sessionId": "child", "callId": "child-call", "reports": 2, "report": "late report"}),
    ("child_event", {"sessionId": "child", "callId": "child-call", "event": "session.closed"}),
    ("bundle_turn", ("late completion", None)),
    ("bundle_job", ("old-job", "late result", "returned")),
])
async def test_effectful_callback_after_release_cannot_borrow_new_owner(kind, payload, producer_token):
    ownership = Ownership()
    first = ownership.activate()
    async with manager(ownership) as live:
        await live.runtime.submit(Input("user", "first", activation=first))
        await live.provider.request()
        await live.provider.reply("complete")
        await live.runtime.wait_for(lambda event: event["type"] == "session.idle"
                                   and event.get("text") == "complete", 3)
        assert live.checkpoints == [(first, None)]
        loop = live.session.coordinator.get("orchestrator")
        context = live.session.coordinator.get("context")
        if kind == "bundle_job":
            # A known queued call gives the rejected callback a real identity.
            # Its result must not overwrite the receipt under another epoch.
            done = asyncio.get_running_loop().create_future()
            done.set_result(None)
            loop.jobs["old-job"] = {"task": done, "call_id": "job-call",
                                    "receipt": "queued receipt", "status": "pending"}
            await context.add_message({"role": "tool", "tool_call_id": "job-call", "content": "queued receipt"})
        messages = await context.get_messages()
        # Missing/foreign producers arrive while lifetime ownership is valid;
        # stale producers retain an old token across a later acquisition.
        release = asyncio.Event()
        async def old_producer():
            await release.wait()
            await live.runtime.inbox.put((kind, payload))
        bound = ownership.bound.set({"stale": first, "missing": None, "foreign": object()}[producer_token])
        try:
            producer = asyncio.create_task(old_producer())
        finally:
            ownership.bound.reset(bound)
        caller_token = first
        if producer_token == "stale":
            ownership.release(first)
            caller_token = ownership.activate()
        release.set()
        await producer
        with pytest.raises(RuntimeError, match="released or superseded"):
            await asyncio.wait_for(live.task, 3)
        assert live.provider.requests.empty()
        assert live.tool.calls == 0
        assert live.checkpoints == ([(first, None)] if producer_token == "stale"
                                    else [(first, None), (first, "error")])
        assert live.runtime.closed
        assert ownership.current() is caller_token
        assert await context.get_messages() == messages
        assert not loop.pending
        rejected = [event for event in live.runtime.events if event["type"] == "command.rejected"]
        assert len(rejected) == 1
        assert rejected[0]["callback_kind"] == kind
        assert rejected[0]["delivery"] == "not_admitted"
        assert rejected[0]["reason"] == "invalid_activation"
        assert rejected[0]["outcome"] == "unknown"
        if kind in {"child_report", "child_event"}:
            assert rejected[0]["child_session_id"] == "child"
            assert rejected[0]["call_id"] == "child-call"
        if kind == "child_report":
            assert rejected[0]["report_index"] == 2
        if kind == "bundle_job":
            assert rejected[0]["job_id"] == "old-job"
            assert rejected[0]["call_id"] == "job-call"
            assert loop.jobs["old-job"]["status"] == "pending"
            assert "result" not in loop.jobs["old-job"]
            assert not any(event["type"] == "job.returned" for event in live.runtime.events)
        assert all("activation" not in event for event in live.runtime.events)
        assert not any(event["type"] == "generation.failed" for event in live.runtime.events)
        assert len([event for event in live.runtime.events
                    if event["type"] == "generation.started"]) == 1


@pytest.mark.asyncio
async def test_rejection_observer_failure_does_not_replace_activation_error():
    ownership = Ownership()
    first = ownership.activate()
    errors = []
    async with manager(ownership, errors=errors) as live:
        original = RuntimeError("exact activation failure")
        bind = ownership.bind

        def reject(token):
            if token is None:
                raise original
            return bind(token)

        def observer(event):
            if event["type"] == "command.rejected":
                raise ValueError("private observer detail")

        ownership.bind = reject
        live.runtime.observer = observer
        bound = ownership.bound.set(None)
        try:
            await live.runtime.inbox.put(("child_report", {"sessionId": "child", "callId": "call"}))
        finally:
            ownership.bound.reset(bound)
        with pytest.raises(RuntimeError, match="exact activation failure") as failure:
            await asyncio.wait_for(live.task, 3)
        # Inspect the portable boundary: Core versions may wrap execute
        # failures without retaining Python exception chaining.
        assert errors == [original]
        assert original.__notes__ == ["Callback rejection observation failed: ValueError"]
        assert any(event["type"] == "command.rejected" and event["child_session_id"] == "child"
                   and event["call_id"] == "call" for event in live.runtime.events)
        assert live.checkpoints == [(first, "error")]
        assert live.provider.requests.empty()
        assert live.tool.calls == 0
        assert ownership.current() is first


@pytest.mark.asyncio
@pytest.mark.parametrize("producer_token", ["missing", "stale", "foreign"])
@pytest.mark.parametrize("payload", [
    {"event": "session.ready", "sessionId": "child"},
    {"event": "session.idle", "sessionId": "child", "report": "historical"},
    {"sessionId": "child", "status": "completed", "callId": "call"},
])
async def test_status_after_completion_is_observable_without_authority_or_new_work(producer_token, payload):
    ownership = Ownership()
    stale = ownership.activate()
    ownership.release(stale)
    first = ownership.activate()
    async with manager(ownership) as live:
        await live.runtime.submit(Input("user", "first", id="one", activation=first))
        await live.provider.request()
        await live.provider.reply("complete")
        finished = await live.runtime.wait_for(lambda e: e["type"] == "generation.finished", 3)
        token = {"missing": None, "stale": stale, "foreign": object()}[producer_token]
        bound = ownership.bound.set(token)
        try:
            await live.runtime.inbox.put(("child_event", payload))
        finally:
            ownership.bound.reset(bound)
        await live.runtime.wait_for(lambda e: e["type"] == "child.updated", 3)
        assert not live.task.done()
        assert live.provider.requests.empty()
        assert live.checkpoints == [(first, None)]
        assert live.runtime.generation is None
        assert [e for e in live.runtime.events if e["type"] == "generation.finished"] == [finished]
        assert not any(e["type"] in {"generation.failed", "input.queued"} and e.get("input_id") != "one"
                       for e in live.runtime.events)
        # The invalid status token must not contaminate the next effectful
        # callback or the owner's eventual shutdown checkpoint.
        await live.runtime.inbox.put(("child_report", {"report": "new evidence", "callId": "call"}))
        request = await live.provider.request()
        assert "new evidence" in str(request.messages)
        await live.provider.reply("observed")
        await live.runtime.wait_for(lambda e: e["type"] == "generation.finished" and e["text"] == "observed", 3)
        await live.runtime.submit(Input("stop"))
        await asyncio.wait_for(live.task, 3)
        assert live.checkpoints == [(first, None), (first, None), (first, "completed")]


@pytest.mark.asyncio
async def test_stop_after_writer_release_does_not_renew_or_checkpoint():
    ownership = Ownership()
    first = ownership.activate()
    async with manager(ownership) as live:
        await live.runtime.submit(Input("user", "first", activation=first))
        await live.provider.request()
        await live.provider.reply("complete")
        await live.runtime.wait_for(lambda e: e["type"] == "generation.finished", 3)
        ownership.release(first)
        await live.runtime.submit(Input("stop"))
        await asyncio.wait_for(live.task, 3)
        assert ownership.active is None
        assert live.checkpoints == [(first, None)]
        assert live.runtime.events[-1]["status"] == "completed"


@pytest.mark.asyncio
async def test_persistence_failure_is_not_hidden_by_stale_callback_authority():
    ownership = Ownership()
    first = ownership.activate()
    async with manager(ownership) as live:
        ownership.release(first)
        await live.runtime.inbox.put(("bundle_persistence_error", "OSError"))
        with pytest.raises(RuntimeError, match="Job evidence could not be saved"):
            await asyncio.wait_for(live.task, 3)
        assert any(e["type"] == "persistence.failed" and e["error_type"] == "OSError"
                   for e in live.runtime.events)
        assert live.checkpoints == []


@pytest.mark.asyncio
@pytest.mark.parametrize("command_activation", [None, object()])
@pytest.mark.parametrize("anchored", [False, True])
async def test_invalid_busy_input_cannot_borrow_turn_activation(command_activation, anchored):
    ownership = Ownership()
    first = ownership.activate()
    async with manager(ownership) as live:
        await live.runtime.submit(Input("user", "first", activation=first))
        await live.provider.request()
        command = Input("steer", "MUST NOT DELIVER", id="bad", activation=command_activation)
        if anchored:
            await live.runtime.submit_steering(command, live.runtime.generation["id"])
        else:
            await live.runtime.submit(command)
            await live.runtime.wait_for(lambda e: e["type"] == "input.queued" and e["input_id"] == "bad", 3)
        live.tool.release.set()
        await live.provider.reply(calls=[ToolCall(id="boundary", name="delegate", arguments={"async": False})])
        with pytest.raises(RuntimeError, match="Manager turn failed"):
            await asyncio.wait_for(live.task, 3)
        assert live.provider.requests.empty()
        messages = await live.session.coordinator.get("context").get_messages()
        assert "MUST NOT DELIVER" not in str(messages)
        assert not any(e["type"] == "input.delivered" and e["input_id"] == "bad" for e in live.runtime.events)


@pytest.mark.asyncio
@pytest.mark.parametrize("command_activation", [None, object()])
async def test_native_steering_checks_input_token_not_just_producer(command_activation):
    ownership = Ownership()
    first = ownership.activate()
    async with manager(ownership, native=True) as live:
        await live.runtime.submit(Input("user", "first", activation=first))
        await live.provider.request()
        # Idle work starts a normal turn; only the bad mid-turn input below
        # reaches native eligibility, where its own token must be checked.
        assert live.provider.steered == []
        await live.runtime.submit(Input("steer", "MUST NOT STEER", activation=command_activation))
        with pytest.raises(RuntimeError, match="released or superseded"):
            await asyncio.wait_for(live.task, 3)
        assert live.provider.steered == []
        assert live.provider.requests.empty()


@pytest.mark.asyncio
@pytest.mark.parametrize("kind,payload", [
    ("child_report", {"report": "child result"}),
    ("child_event", {"event": "session.closed"}),
])
async def test_admitted_child_followup_inherits_ownership(kind, payload):
    ownership = Ownership()
    first = ownership.activate()
    async with manager(ownership) as live:
        await live.runtime.inbox.put((kind, payload))
        request = await live.provider.request()
        assert "External observation" in str(request.messages)
        await live.provider.reply("child acknowledged")
        await live.runtime.wait_for(lambda event: event["type"] == "generation.finished", 3)
        assert live.checkpoints == [(first, None)]
        # Opaque host authority is never included in public event data.
        assert all("activation" not in event for event in live.runtime.events)


@pytest.mark.asyncio
async def test_background_delegate_followup_keeps_its_producing_owner():
    ownership = Ownership()
    first = ownership.activate()
    async with manager(ownership) as live:
        await live.runtime.submit(Input("user", "delegate this", activation=first))
        await live.provider.request()
        await live.provider.reply(calls=[ToolCall(id="work", name="delegate", arguments={})])
        await live.provider.request()
        await live.provider.reply("worker pending")
        await live.runtime.wait_for(lambda event: event["type"] == "generation.finished", 3)
        live.tool.release.set()
        request = await live.provider.request()
        assert "CHILD-RESULT" in str(request.messages)
        await live.provider.reply("worker reported")
        await live.runtime.wait_for(lambda event: event["type"] == "generation.finished"
                                   and event["text"] == "worker reported", 3)
        assert live.tool.calls == 1
        assert live.checkpoints == [(first, None), (first, None)]


@pytest.mark.asyncio
async def test_service_observation_handoff_keeps_queued_inputs_nonzero_across_await():
    ownership = Ownership()
    first = ownership.activate()
    async with manager(ownership) as live:
        loop = live.session.coordinator.get("orchestrator")
        observed_idle = []
        original_emit = live.runtime.emit

        async def guarded_emit(event_type, **data):
            if event_type == "observation.received":
                # Simulate a host park/idle check yielding on observation.received
                # before the orchestrator appends the input to loop.pending.
                await asyncio.sleep(0)
                idle = not (
                    live.runtime.queued_inputs
                    or not live.runtime.inbox.empty()
                    or live.runtime.generation
                    or loop.pending
                    or loop._active_jobs()
                )
                observed_idle.append((idle, live.runtime.queued_inputs, len(loop.pending)))
            return await original_emit(event_type, **data)

        live.runtime.emit = guarded_emit
        await live.runtime.submit(
            Input("service", "external notice", source="watcher", activation=first)
        )
        request = await live.provider.request()
        assert "external notice" in str(request.messages)
        await live.provider.reply("acknowledged")
        await live.runtime.wait_for(lambda event: event["type"] == "generation.finished", 3)
        assert observed_idle == [(False, 1, 0)]
        assert live.runtime.queued_inputs == 0
        assert live.checkpoints == [(first, None)]


@pytest.mark.asyncio
async def test_rejected_input_producer_activation_does_not_leak_queued_inputs():
    ownership = Ownership()
    first = ownership.activate()
    async with manager(ownership) as live:
        # Submit a genuine input from a producer task whose task-local captured
        # activation is missing (None) so activation.bind(captured) rejects it
        # before the orchestrator enters the input handler branch.
        token = ownership.bound.set(None)
        try:
            await live.runtime.submit(
                Input("user", "stale producer input", id="stale-producer-1", activation=first)
            )
        finally:
            ownership.bound.reset(token)
        with pytest.raises(RuntimeError, match="released or superseded"):
            await asyncio.wait_for(live.task, 3)
        rejected = [
            event for event in live.runtime.events
            if event["type"] == "command.rejected"
            and event.get("callback_kind") == "input"
            and event.get("input_id") == "stale-producer-1"
        ]
        assert len(rejected) == 1
        assert rejected[0]["reason"] == "invalid_activation"
        assert rejected[0]["delivery"] == "not_admitted"
        assert live.provider.requests.empty()
        assert live.runtime.inbox.empty()
        assert live.runtime.queued_inputs == 0
