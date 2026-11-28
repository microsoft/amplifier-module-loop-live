"""Real live-loop/managed-context integration with controlled provider and delegate.

These tests are fixture acceptance, not live provider or deployed-host evidence.
Run with the matching context-managed development module installed.
"""

import asyncio
import json
from types import SimpleNamespace

import pytest
import pytest_asyncio
from amplifier_core import AmplifierSession, ToolResult
from amplifier_core.message_models import ChatResponse, TextBlock, ToolCall

from amplifier_module_loop_live.orchestrator import mount as mount_loop
from amplifier_module_loop_live.runtime import Input, Runtime

boundary = pytest.importorskip("amplifier_module_context_managed.boundary")


class Provider:
    name = "fixture"
    default_model = "native-fixture"
    config = {}

    def __init__(self):
        self.requests, self.responses = asyncio.Queue(), asyncio.Queue()
        self.dispatched = []
        self.summary_started, self.summary_release = asyncio.Event(), asyncio.Event()
        self.summaries = 0

    def get_info(self):
        return SimpleNamespace(default_model=self.default_model,
                               capabilities=["request_budget:provider_count"])

    def supports_native_compaction(self):
        return True

    def validate_compacted_context(self, row):
        return (row.get("metadata") or {}).get("opaque") == "fixture"

    def request_budget(self, request, **kwargs):
        count = len(request.model_dump_json()) // 4
        return {"estimated_input_tokens": count, "input_limit_tokens": 16000,
                "context_token_budget": 0,
                "measurement": {"kind": "provider_count", "input_tokens": count,
                                "source": "fixture-json-size"}}

    async def compact_context(self, request, **kwargs):
        self.summaries += 1
        self.summary_started.set()
        await self.summary_release.wait()
        return {"kind": "native", "message": {"role": "user", "content": "COMPACTED EVIDENCE",
                "metadata": {"source": "context-managed", "ephemeral": True,
                             "persisted": True, "opaque": "fixture"}}}

    async def complete(self, request, **kwargs):
        self.dispatched.append(request)
        await self.requests.put(request)
        return await self.responses.get()

    def parse_tool_calls(self, response):
        return response.tool_calls or []

    async def request(self):
        waiting = asyncio.create_task(self.requests.get())
        try:
            done, _ = await asyncio.wait({waiting, self.session_task}, timeout=2,
                                         return_when=asyncio.FIRST_COMPLETED)
            if waiting in done:
                return waiting.result()
            if self.session_task in done:
                await self.session_task
            raise AssertionError("The live session did not dispatch the expected request")
        finally:
            waiting.cancel()
            await asyncio.gather(waiting, return_exceptions=True)

    async def reply(self, calls):
        await self.responses.put(ChatResponse(content=[TextBlock(text="Continuing the original task")],
                                              tool_calls=calls))


class Delegate:
    name = "delegate"
    description = "Controlled long-running delegate"
    input_schema = {"type": "object", "properties": {}}

    def __init__(self):
        self.release = asyncio.Event()
        self.releases = {}
        self.started = asyncio.Queue()
        self.calls = 0
        self.cancelled = False

    async def execute(self, arguments):
        self.calls += 1
        slot = arguments.get("slot")
        release = self.release if slot is None else self.releases.setdefault(slot, asyncio.Event())
        self.started.put_nowait(slot)
        try:
            await release.wait()
        except asyncio.CancelledError:
            self.cancelled = True
            raise
        return ToolResult(success=True, output={"report": "ORIGINAL DELEGATE FINISHED", "slot": slot})


@pytest_asyncio.fixture
async def waiting_session():
    runtime = Runtime()
    session = AmplifierSession({"session": {"orchestrator": {"module": "loop-live"},
                                "context": {"module": "context-managed"}}},
                               session_id=runtime.session_id)
    coordinator = session.coordinator
    # Mount the actual modules directly: source tests must not silently load an
    # older installed entry point with the same module name.
    await mount_loop(coordinator, {"configured_bundle": True, "min_delay_between_calls_ms": 0})
    await boundary.mount_boundary(coordinator, {"foreground_continuation": True,
        "compaction_schedule": "after_turn", "archive_recovery": True,
        "max_tokens": 16000, "summarize_trigger": .2, "native_min_new_tokens": 0,
        "compaction_notice_enabled": False})
    context = coordinator.get("context")
    history = [{"role": "user", "content": "ORIGINAL LONG RUNNING GOAL"}]
    for index in range(24):
        history.extend([
            {"role": "assistant", "content": "", "tool_calls": [{"id": f"old-{index}",
             "name": "read", "arguments": {"evidence": "a" * 400}}]},
            {"role": "tool", "tool_call_id": f"old-{index}", "content": "e" * 400},
        ])
    await context.set_messages(history)
    provider, delegate = Provider(), Delegate()
    await coordinator.mount("providers", provider, name="fixture")
    await coordinator.mount("tools", delegate, name="delegate")
    coordinator.register_capability("live.runtime", runtime)
    coordinator.session_state["goal"] = {"condition": "Finish the delegates", "turns_used": 0,
                                         "last_reason": None, "cap": None}
    loop = coordinator.get("orchestrator")
    task = asyncio.create_task(loop.execute("", context, coordinator.get("providers"),
                                           coordinator.get("tools"), coordinator.hooks, coordinator))
    provider.session_task = task
    try:
        await runtime.wait_for(lambda event: event["type"] == "session.ready", 2)
        yield SimpleNamespace(runtime=runtime, context=context, provider=provider,
                              delegate=delegate, loop=loop, task=task)
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        await session.cleanup()


@pytest.mark.asyncio
@pytest.mark.parametrize("human_timing", ["after_checkpoint", "during_checkpoint", "stop"])
async def test_wait_compacts_without_polling_and_preserves_human_and_delegate(waiting_session, human_timing):
    state = waiting_session
    runtime, context, provider, delegate = state.runtime, state.context, state.provider, state.delegate
    await runtime.submit(Input("user", "Continue the original goal", id="original-input"))
    initial = await provider.request()
    await provider.reply([ToolCall(id="original-call", name="delegate", arguments={"async": True})])
    await provider.request()
    job_id = next(iter(state.loop.jobs))
    delegate_task = state.loop.jobs[job_id]["task"]
    await provider.reply([ToolCall(id="first-wait", name="live_job", arguments={
        "action": "wait", "job_id": job_id, "timeout": .001})])
    await asyncio.wait_for(provider.summary_started.wait(), 2)
    maintenance = context._maintenance_task
    assert maintenance is not None and not maintenance.done()
    assert not delegate_task.done() and delegate.calls == 1
    assert len(provider.dispatched) == 2
    # UI-only child activity does not constitute a terminal report or new input.
    for _ in range(4):
        await runtime.inbox.put(("child_event", {"event": "provider:request", "sessionId": "child"}))
    await asyncio.sleep(.03)  # Deliberately longer than the retired .001 timeout.
    assert provider.requests.empty() and provider.summaries == 1

    if human_timing == "stop":
        await runtime.submit(Input("stop", target="cancel"))
        await asyncio.wait_for(state.task, 2)
        provider.summary_release.set()
        delegate.release.set()
        await asyncio.sleep(0)
        assert runtime.stop_requested
        assert provider.requests.empty() and len(provider.dispatched) == 2
        assert context.summary is None
        assert delegate.calls == 1
        return

    if human_timing == "after_checkpoint":
        provider.summary_release.set()
        await asyncio.wait_for(asyncio.shield(maintenance), 2)
        assert context.summary is not None
        assert provider.requests.empty()  # Maintenance itself never wakes the model.

    await runtime.submit(Input("user", "ANSWER THIS WHILE THE DELEGATE RUNS", id="human-update"))
    current = await provider.request()
    assert str(current.messages).count("ANSWER THIS WHILE THE DELEGATE RUNS") == 1
    assert "input_pending" in str(current.messages)
    assert not delegate.cancelled and not delegate_task.done() and delegate.calls == 1
    assert state.loop.jobs[job_id]["task"] is delegate_task
    if human_timing == "after_checkpoint":
        assert provider.request_budget(current)["estimated_input_tokens"] < provider.request_budget(initial)["estimated_input_tokens"] / 2
    else:
        # The human dispatch must precede completion of the paid background
        # summary; waiting for that summary would reintroduce the UI freeze.
        assert not provider.summary_release.is_set()
        provider.summary_release.set()
        await asyncio.gather(maintenance, return_exceptions=True)
        assert not context._foreground_unconfirmed
        assert context.summary is not None and provider.summaries == 1

    await provider.reply([ToolCall(id="second-wait", name="live_job", arguments={
        "action": "wait", "job_id": job_id})])
    await runtime.wait_for(lambda event: event["type"] == "tool.pre"
                          and event.get("call_id") == "second-wait", 2)
    delegate.release.set()
    completed = await provider.request()
    assert "ORIGINAL DELEGATE FINISHED" in str(completed.messages)
    assert delegate_task.done() and not delegate.cancelled and delegate.calls == 1
    assert sum(event["type"] == "job.returned" for event in runtime.events) == 1
    original_results = [row for row in context.messages if row.get("tool_call_id") == "original-call"]
    assert len(original_results) == 1
    assert "ORIGINAL DELEGATE FINISHED" in json.dumps(original_results)
    await runtime.submit(Input("stop", target="cancel"))
    await asyncio.wait_for(state.task, 2)
    assert runtime.stop_requested and provider.requests.empty()


@pytest.mark.asyncio
async def test_compacted_wait_reports_parallel_delegate_results_without_restarting(waiting_session):
    state = waiting_session
    runtime, provider, delegate = state.runtime, state.provider, state.delegate
    await runtime.submit(Input("user", "Run both delegates", id="parallel-input"))
    await provider.request()
    await provider.reply([ToolCall(id=f"call-{slot}", name="delegate", arguments={
        "async": True, "slot": slot}) for slot in ("one", "two")])
    await provider.request()
    # Queued receipts do not promise the child bodies have run yet. Observe
    # their actual start before asserting concurrency or releasing either one.
    started = await asyncio.wait_for(asyncio.gather(delegate.started.get(), delegate.started.get()), 2)
    assert set(started) == {"one", "two"}
    jobs = {job["call_id"]: (job_id, job["task"]) for job_id, job in state.loop.jobs.items()}
    assert len(jobs) == 2 and delegate.calls == 2
    first_id, first_task = jobs["call-one"]

    async def wait(call_id):
        await provider.reply([ToolCall(id=call_id, name="live_job", arguments={
            "action": "wait", "job_id": first_id})])
        await runtime.wait_for(lambda event: event["type"] == "tool.pre"
                              and event.get("call_id") == call_id, 2)

    await wait("parallel-wait")
    await asyncio.wait_for(provider.summary_started.wait(), 2)
    maintenance = state.context._maintenance_task
    provider.summary_release.set()
    await asyncio.wait_for(asyncio.shield(maintenance), 2)
    assert state.context.summary is not None and provider.requests.empty()
    await runtime.submit(Input("user", "Report both results separately", id="parallel-correction"))
    corrected = await provider.request()
    assert "Report both results separately" in str(corrected.messages)
    assert all(not task.done() for _, task in jobs.values())

    await wait("wait-for-first")
    delegate.releases["two"].set()
    second_done = await provider.request()
    assert "other_job_settled" in str(second_done.messages)
    assert "ORIGINAL DELEGATE FINISHED" in str(second_done.messages)
    assert not first_task.done() and jobs["call-two"][1].done()
    assert delegate.calls == 2 and not delegate.cancelled

    await wait("wait-for-first-again")
    delegate.releases["one"].set()
    both_done = await provider.request()
    assert "ORIGINAL DELEGATE FINISHED" in str(both_done.messages)
    assert all(task.done() for _, task in jobs.values())
    assert delegate.calls == 2 and not delegate.cancelled
    returned = [event for event in runtime.events if event["type"] == "job.returned"]
    assert {event["call_id"] for event in returned} == {"call-one", "call-two"}
    assert len(returned) == 2
    for call_id in ("call-one", "call-two"):
        results = [row for row in state.context.messages if row.get("tool_call_id") == call_id]
        assert len(results) == 1 and "ORIGINAL DELEGATE FINISHED" in json.dumps(results)
    await runtime.submit(Input("stop", target="cancel"))
    await asyncio.wait_for(state.task, 2)
    assert provider.requests.empty()
