"""Real Core roots suspend/remount with synthetic provider and host persistence.

These fixtures do not qualify delegates, live jobs, native providers or an
application's updater.
"""

import asyncio
import json
from pathlib import Path
from types import SimpleNamespace

import pytest

from amplifier_core import AmplifierSession, ToolResult
from amplifier_core.message_models import ChatResponse, TextBlock, ToolCall

from amplifier_module_loop_live.runtime import Input, Runtime


class Provider:
    name = "fixture"
    config = {}

    def __init__(self):
        self.requests, self.responses = asyncio.Queue(), asyncio.Queue()

    def get_info(self):
        return SimpleNamespace(default_model="fixture")

    async def complete(self, request, **kwargs):
        await self.requests.put(request)
        return await self.responses.get()

    def parse_tool_calls(self, response):
        return response.tool_calls or []

    async def request(self):
        return await asyncio.wait_for(self.requests.get(), 3)

    async def reply(self, text="", calls=None):
        await self.responses.put(ChatResponse(content=[TextBlock(text=text)], tool_calls=calls))


class Effect:
    name = "effect"
    description = "A counted deterministic effect"
    input_schema = {"type": "object", "properties": {}}

    def __init__(self, *, blocked=False):
        self.count = 0
        self.started = asyncio.Queue()
        self.release = asyncio.Event()
        if not blocked:
            self.release.set()

    def allows_concurrent_execution(self, arguments):
        return True

    async def execute(self, arguments):
        self.count += 1
        self.started.put_nowait(arguments)
        await self.release.wait()
        return ToolResult(success=True, output="effect completed")


class Owner:
    def __init__(self, root, runtime, context, ownership=None):
        self.root, self.runtime, self.context = Path(root), runtime, context
        self.root.mkdir(exist_ok=True)
        self.ownership = ownership
        self.native_ack = self.live_ack = self.admit = True

    def check(self):
        if self.ownership:
            self.ownership.check(self.ownership.current())

    def requested(self):
        return self.runtime.pause_epoch is not None

    async def checkpoint(self, frame):
        self.check()
        if not self.native_ack:
            return False
        (self.root / "boundary.json").write_text(json.dumps({
            "continuation": frame, "messages": await self.context.get_messages()
        }))
        return True

    async def live_checkpoint(self, envelope):
        self.check()
        if not self.live_ack:
            return False
        (self.root / "live.json").write_text(json.dumps(envelope))
        return True

    async def claim(self, frame):
        self.check()
        claimed = self.root / ("claimed-" + frame["id"])
        if claimed.exists() or self.requested() or self.runtime.stop_requested or not self.admit:
            return False
        claimed.write_text("consumed")
        return True

async def start(root, provider, effect, *, restored=False, ownership=None):
    runtime = Runtime(session_id="maintenance-root")
    session = AmplifierSession({"session": {
        "orchestrator": {"module": "loop-live", "config": {"min_delay_between_calls_ms": 0}},
        "context": {"module": "context-simple"}}, "providers": []},
        session_id=runtime.session_id)
    await session.initialize()
    coordinator = session.coordinator
    await coordinator.mount("providers", provider, name="fixture")
    await coordinator.mount("tools", effect, name="effect")
    context = coordinator.get("context")
    owner = Owner(root, runtime, context, ownership)
    if ownership:
        runtime.capture_activation = ownership.current
        coordinator.register_capability("live.activation", ownership)
    coordinator.register_capability("live.runtime", runtime)
    coordinator.register_capability("execution.suspension", owner)
    coordinator.register_capability("execution.resume", owner.claim)
    coordinator.register_capability("live.suspend", owner.live_checkpoint)
    if restored:
        boundary = json.loads((Path(root) / "boundary.json").read_text())
        await context.set_messages(boundary["messages"])
        coordinator.register_capability("live.suspended_execution",
                                        json.loads((Path(root) / "live.json").read_text()))
    task = asyncio.create_task(session.execute(""))
    await runtime.wait_for(lambda e: e["type"] == "session.ready", 3)
    return session, runtime, task


@pytest.mark.asyncio
async def test_pause_release_fresh_core_remount_explicit_resume_same_generation(tmp_path):
    provider, effect = Provider(), Effect()
    session, runtime, task = await start(tmp_path, provider, effect)
    try:
        await runtime.submit(Input("user", "original request", id="original-input"))
        await provider.request()
        generation = runtime.generation["id"]
        await runtime.request_pause("maintenance-epoch")
        await provider.reply(calls=[ToolCall(id="effect-call", name="effect", arguments={})])
        await runtime.wait_for(lambda e: e["type"] == "session.suspended", 3)
        assert effect.count == 0 and provider.requests.empty()
        assert runtime.generation["id"] == generation
        with pytest.raises(RuntimeError, match="held"):
            await runtime.submit(Input("user", "old browser new send"))
        await runtime.release_paused("maintenance-epoch")
        await asyncio.wait_for(task, 3)
        assert runtime.events[-1]["type"] == "session.closed"
        assert runtime.events[-1]["status"] == "paused"
        assert not any(e["type"] in {"generation.finished", "generation.failed", "generation.detached"}
                       for e in runtime.events)
    finally:
        if not task.done():
            task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        await session.cleanup()


    session, runtime, task = await start(tmp_path, provider, effect, restored=True)
    try:
        await runtime.wait_for(lambda e: e["type"] == "session.suspended", 3)
        assert effect.count == 0 and provider.requests.empty()
        await runtime.resume_paused("maintenance-epoch")
        request = await provider.request()
        assert effect.count == 1
        assert str(request.messages).count("original request") == 1
        await provider.reply("finished")
        finished = await runtime.wait_for(lambda e: e["type"] == "generation.finished", 3)
        assert finished["generation_id"] == generation
        assert finished["input_ids"] == ["original-input"]
        assert not any(e["type"] == "generation.started" for e in runtime.events)
        with pytest.raises(RuntimeError, match="changed"):
            await runtime.resume_paused("maintenance-epoch")
        assert effect.count == 1
    finally:
        await runtime.submit(Input("stop"))
        await asyncio.wait_for(task, 3)
        await session.cleanup()


async def close(session, runtime, task):
    if not task.done():
        task.cancel()
    await asyncio.gather(task, return_exceptions=True)
    await session.cleanup()


async def pause_and_release(root, provider, effect):
    session, runtime, task = await start(root, provider, effect)
    try:
        await runtime.submit(Input("user", "original request", id="original-input"))
        await provider.request()
        await runtime.request_pause("pause")
        await provider.reply(calls=[ToolCall(id="effect-call", name="effect", arguments={})])
        await runtime.wait_for(lambda e: e["type"] == "session.suspended", 3)
        await runtime.release_paused("pause")
        await asyncio.wait_for(task, 3)
        assert runtime.events[-1]["status"] == "paused"
    finally:
        await close(session, runtime, task)


@pytest.mark.parametrize("boundary", ["native", "live"])
async def test_unacknowledged_checkpoint_starts_no_further_operation(tmp_path, boundary):
    provider, effect = Provider(), Effect()
    session, runtime, task = await start(tmp_path, provider, effect)
    try:
        setattr(session.coordinator.get_capability("execution.suspension"), boundary + "_ack", False)
        await runtime.submit(Input("user", "original request", id="original-input"))
        await provider.request()
        await runtime.request_pause("pause")
        await provider.reply(calls=[ToolCall(id="effect-call", name="effect", arguments={})])
        with pytest.raises(RuntimeError):
            await asyncio.wait_for(task, 3)
        assert effect.count == 0 and provider.requests.empty()
        assert not any(e["type"] in {"session.suspended", "generation.finished"} for e in runtime.events)
    finally:
        await close(session, runtime, task)


@pytest.mark.parametrize("refusal", ["stop", "authority", "history", "configuration", "claimed"])
async def test_resume_requires_current_native_admission(tmp_path, refusal):
    provider, effect = Provider(), Effect()
    await pause_and_release(tmp_path, provider, effect)
    session, runtime, task = await start(tmp_path, provider, effect, restored=True)
    try:
        frame = runtime.suspended["continuation"]
        if refusal == "stop":
            await runtime.submit(Input("stop"))
            with pytest.raises(RuntimeError, match="changed"):
                await runtime.resume_paused("pause")
            await asyncio.wait_for(task, 3)
            assert runtime.events[-1]["status"] == "cancelled"
        else:
            if refusal == "authority":
                session.coordinator.get_capability("execution.suspension").admit = False
            elif refusal == "history":
                await session.coordinator.get("context").add_message({"role": "user", "content": "different history"})
            elif refusal == "configuration":
                session.coordinator.get("orchestrator").config["changed"] = True
            else:
                (tmp_path / ("claimed-" + frame["id"])).write_text("previously consumed")
            await runtime.resume_paused("pause")
            with pytest.raises(RuntimeError):
                await asyncio.wait_for(task, 3)
        assert effect.count == 0 and provider.requests.empty()
    finally:
        await close(session, runtime, task)


async def test_started_parallel_batch_settles_before_pause_and_is_not_replayed(tmp_path):
    provider, effect = Provider(), Effect(blocked=True)
    session, runtime, task = await start(tmp_path, provider, effect)
    try:
        await runtime.submit(Input("user", "original request", id="original-input"))
        await provider.request()
        await provider.reply(calls=[ToolCall(id=label, name="effect", arguments={}) for label in ("one", "two")])
        for _ in range(2):
            await asyncio.wait_for(effect.started.get(), 3)
        await runtime.request_pause("pause")
        assert not runtime.pause_ready
        effect.release.set()
        await runtime.wait_for(lambda e: e["type"] == "session.suspended", 3)
        assert effect.count == 2 and provider.requests.empty()
        await runtime.release_paused("pause")
        await asyncio.wait_for(task, 3)
    finally:
        await close(session, runtime, task)
    session, runtime, task = await start(tmp_path, provider, effect, restored=True)
    try:
        await runtime.resume_paused("pause")
        request = await provider.request()
        assert effect.count == 2
        assert [row.tool_call_id for row in request.messages if row.role == "tool"] == ["one", "two"]
        await provider.reply("finished")
        await runtime.wait_for(lambda e: e["type"] == "generation.finished", 3)
    finally:
        await close(session, runtime, task)


async def test_pending_input_keeps_identity_and_new_writer_after_remount(tmp_path):
    from test_activation import Ownership
    provider, effect = Provider(), Effect()
    first_owner = Ownership()
    original_activation = first_owner.activate()
    session, runtime, task = await start(tmp_path, provider, effect, ownership=first_owner)
    try:
        await runtime.submit(Input("user", "original request", id="original-input", activation=original_activation))
        await provider.request()
        await runtime.submit(Input("user", "later instruction", id="later-input", activation=original_activation))
        await runtime.wait_for(lambda e: e["type"] == "input.queued" and e.get("input_id") == "later-input", 3)
        await runtime.request_pause("pause")
        await provider.reply(calls=[ToolCall(id="effect-call", name="effect", arguments={})])
        await runtime.wait_for(lambda e: e["type"] == "session.suspended", 3)
        await runtime.release_paused("pause")
        await asyncio.wait_for(task, 3)
    finally:
        await close(session, runtime, task)
    first_owner.release(original_activation)
    second_owner = Ownership()
    second_owner.activate()
    session, runtime, task = await start(tmp_path, provider, effect, restored=True, ownership=second_owner)
    try:
        await runtime.resume_paused("pause")
        request = await provider.request()
        assert str(request.messages).count("original request") == 1
        assert str(request.messages).count("later instruction") == 1
        await provider.reply("finished")
        result = await runtime.wait_for(lambda e: e["type"] == "generation.finished", 3)
        assert result["input_ids"] == ["original-input", "later-input"]
        assert effect.count == 1
    finally:
        await close(session, runtime, task)


async def test_turn_finishing_during_pause_has_no_continuation_to_replay(tmp_path):
    provider, effect = Provider(), Effect()
    session, runtime, task = await start(tmp_path, provider, effect)
    try:
        await runtime.submit(Input("user", "original request", id="original-input"))
        await provider.request()
        await runtime.request_pause("pause")
        await provider.reply("finished normally")
        await runtime.wait_for(lambda e: e["type"] == "generation.finished", 3)
        assert runtime.pause_epoch is None and not runtime.pause_ready
        assert not runtime.suspended and not (tmp_path / "live.json").exists()
        assert effect.count == 0 and provider.requests.empty()
    finally:
        await close(session, runtime, task)


async def test_stop_during_live_checkpoint_never_announces_paused_or_dispatches(tmp_path):
    provider, effect = Provider(), Effect()
    session, runtime, task = await start(tmp_path, provider, effect)
    entered, finish_save = asyncio.Event(), asyncio.Event()
    save = session.coordinator.get_capability("live.suspend")
    async def delayed(envelope):
        entered.set()
        await finish_save.wait()
        return await save(envelope)
    session.coordinator.register_capability("live.suspend", delayed)
    try:
        await runtime.submit(Input("user", "original request", id="original-input"))
        await provider.request()
        await runtime.request_pause("pause")
        await provider.reply(calls=[ToolCall(id="effect-call", name="effect", arguments={})])
        await asyncio.wait_for(entered.wait(), 3)
        await runtime.submit(Input("stop"))
        finish_save.set()
        await asyncio.wait_for(task, 3)
        assert runtime.events[-1]["status"] == "cancelled"
        assert not any(e["type"] == "session.suspended" for e in runtime.events)
        assert effect.count == 0 and provider.requests.empty()
    finally:
        await close(session, runtime, task)


async def test_native_provider_refuses_pause_without_changing_ordinary_execution(tmp_path):
    provider, effect = Provider(), Effect()
    provider.native_bundle_live = True
    async def close_live():
        pass
    provider.close_live = close_live
    session, runtime, task = await start(tmp_path, provider, effect)
    try:
        await runtime.submit(Input("user", "original request", id="original-input"))
        await provider.request()
        with pytest.raises(RuntimeError, match="does not support"):
            await runtime.request_pause("pause")
        assert runtime.pause_epoch is None and not runtime.pause_ready
        await provider.reply("ordinary native answer")
        await runtime.wait_for(lambda e: e["type"] == "generation.finished", 3)
        assert not (tmp_path / "boundary.json").exists()
    finally:
        await close(session, runtime, task)

