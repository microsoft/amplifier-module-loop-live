import asyncio
from collections import deque
from types import SimpleNamespace

import pytest

from amplifier_module_loop_live.jobs import JobControl
from amplifier_module_loop_live.runtime import Runtime


@pytest.mark.asyncio
async def test_other_delegate_completion_wakes_wait():
    runtime = Runtime()
    loop = SimpleNamespace(runtime=runtime, pending=deque(), jobs={
        "one": {"call_id": "first", "status": "pending", "tool_call": {"name": "delegate"}}})
    task = asyncio.create_task(JobControl(loop).execute({"action": "wait", "job_id": "one"}))
    await asyncio.sleep(0)
    await runtime.emit("job.returned", job_id="two")
    result = await asyncio.wait_for(task, 1)
    assert result.output["wake_reason"] == "other_job_settled"
    assert result.output["status"] == "pending"


@pytest.mark.asyncio
async def test_wait_cancellation_does_not_cancel_delegate():
    runtime = Runtime()
    child = asyncio.create_task(asyncio.Event().wait())
    loop = SimpleNamespace(runtime=runtime, pending=deque(), jobs={
        "one": {"call_id": "first", "status": "pending", "task": child}})
    task = asyncio.create_task(JobControl(loop).execute({"action": "wait", "job_id": "one"}))
    await asyncio.sleep(0)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert not child.done()
    child.cancel()
    await asyncio.gather(child, return_exceptions=True)


@pytest.mark.asyncio
async def test_report_queued_before_wait_is_not_starved():
    from amplifier_module_loop_live.runtime import Input
    runtime = Runtime()
    loop = SimpleNamespace(runtime=runtime,
        pending=deque([Input("service", "completed sibling", source="amplifier-delegate")]),
        jobs={"one": {"call_id": "first", "status": "pending"}})
    result = await asyncio.wait_for(JobControl(loop).execute({"action": "wait", "job_id": "one"}), 1)
    assert result.output["wake_reason"] == "input_pending"
    assert len(loop.pending) == 1
