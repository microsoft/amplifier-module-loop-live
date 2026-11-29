import asyncio
from collections import deque
from types import SimpleNamespace

import pytest

from amplifier_module_loop_live.jobs import JobControl
from amplifier_module_loop_live.runtime import Input, Runtime


async def fixture():
    runtime = Runtime()
    await runtime.emit('generation.started', generation_id='original')
    child = asyncio.create_task(asyncio.Event().wait())
    job = {'call_id': 'original-call', 'status': 'pending', 'task': child}
    loop = SimpleNamespace(runtime=runtime, pending=deque(), jobs={'child': job})
    return runtime, child, job, JobControl(loop)


@pytest.mark.asyncio
@pytest.mark.parametrize('before_wait', [False, True])
async def test_maintenance_wakes_once_without_input_or_delegate_restart(before_wait):
    runtime, child, job, control = await fixture()
    waiter = None
    try:
        if before_wait:
            assert await runtime.request_maintenance('update', 'original')
        waiter = asyncio.create_task(control.execute({'action': 'wait', 'job_id': 'child'}))
        await asyncio.sleep(0)
        if not before_wait:
            assert await runtime.request_maintenance('update', 'original')
        result = await asyncio.wait_for(waiter, 1)
        assert result.output['wake_reason'] == 'maintenance'
        assert result.output['status'] == 'pending' and not result.output['settled']
        assert job['task'] is child and not child.done()
        assert not runtime.accepted and runtime.inbox.empty()
        assert await runtime.request_maintenance('update', 'original')
        waiter = asyncio.create_task(control.execute({'action': 'wait', 'job_id': 'child', 'timeout': 0}))
        await asyncio.sleep(.01)
        assert not waiter.done()  # Repeated inspection cannot create a polling loop.
        job.update(status='returned', result='saved partial progress')
        await runtime.emit('job.returned', job_id='child')
        result = await asyncio.wait_for(waiter, 1)
        assert result.output['wake_reason'] == 'settled'
        assert result.output['report'] == 'saved partial progress'
    finally:
        if waiter and not waiter.done():
            waiter.cancel()
        child.cancel()
        await asyncio.gather(child, *([waiter] if waiter else []), return_exceptions=True)


@pytest.mark.asyncio
@pytest.mark.parametrize('invalidate', ['clear', 'stop', 'generation'])
async def test_obsolete_maintenance_never_wakes_another_wait(invalidate):
    runtime, child, job, control = await fixture()
    waiter = None
    try:
        assert await runtime.request_maintenance('update', 'original')
        if invalidate == 'clear':
            runtime.clear_maintenance('other')
            assert runtime.maintenance_pending()
            runtime.clear_maintenance('update')
        elif invalidate == 'stop':
            await runtime.submit(Input('stop'))
            assert not await runtime.request_maintenance('new', 'original')
        else:
            await runtime.emit('generation.finished')
            assert not await runtime.request_maintenance('new', 'original')
            await runtime.emit('generation.started', generation_id='replacement')
        assert not runtime.maintenance_pending()
        if invalidate == 'stop':
            assert runtime.stop_requested
            return  # Ordinary Stop owns cancellation; maintenance never clears it.
        waiter = asyncio.create_task(control.execute({'action': 'wait', 'job_id': 'child'}))
        await asyncio.sleep(.01)
        assert not waiter.done() and not child.done()
        await runtime.submit(Input('user', 'hello'))
        assert (await asyncio.wait_for(waiter, 1)).output['wake_reason'] == 'input_pending'
    finally:
        if waiter and not waiter.done():
            waiter.cancel()
        child.cancel()
        await asyncio.gather(child, *([waiter] if waiter else []), return_exceptions=True)


@pytest.mark.asyncio
async def test_only_one_current_maintenance_owner_and_no_idle_start():
    runtime = Runtime()
    assert not await runtime.request_maintenance('update', 'absent')
    assert runtime.inbox.empty() and not runtime.accepted
    await runtime.emit('generation.started', generation_id='g')
    assert await runtime.request_maintenance('update', 'g')
    with pytest.raises(ValueError, match='Another maintenance'):
        await runtime.request_maintenance('other', 'g')
    runtime.clear_maintenance('update')
    assert await runtime.request_maintenance('other', 'g')


@pytest.mark.asyncio
async def test_real_manager_yields_then_reports_original_delegate_once():
    from amplifier_core import AmplifierSession
    from amplifier_core.message_models import ToolCall
    from test_loop import Provider, Delegate

    runtime = Runtime()
    session = AmplifierSession({'session': {
        'orchestrator': {'module': 'loop-live', 'config': {
            'configured_bundle': True, 'min_delay_between_calls_ms': 0}},
        'context': {'module': 'context-simple'}}, 'providers': []},
        session_id=runtime.session_id)
    await session.initialize()
    provider, delegate = Provider(), Delegate()
    await session.coordinator.mount('providers', provider, name='fixture')
    await session.coordinator.mount('tools', delegate, name='delegate')
    session.coordinator.register_capability('live.runtime', runtime)
    loop = session.coordinator.get('orchestrator')
    task = asyncio.create_task(session.execute(''))
    try:
        await runtime.wait_for(lambda e: e['type'] == 'session.ready', 3)
        await runtime.submit(Input('user', 'Original assignment'))
        await provider.request()
        generation = runtime.generation['id']
        await provider.reply(calls=[ToolCall(id='original-call', name='delegate',
                                             arguments={'async': True})])
        await provider.request()
        job_id = next(iter(loop.jobs))
        original = loop.jobs[job_id]['task']
        await provider.reply(calls=[ToolCall(id='wait-original', name='live_job',
            arguments={'action': 'wait', 'job_id': job_id})])
        await runtime.wait_for(lambda e: e['type'] == 'tool.pre'
                               and e.get('call_id') == 'wait-original', 3)
        assert await runtime.request_maintenance('update-boundary', generation)
        request = await provider.request()
        assert 'maintenance' in str(request.messages)
        assert loop.jobs[job_id]['task'] is original and not original.done()
        assert delegate.calls == 1 and runtime.generation['id'] == generation
        await provider.reply('Saved current progress; original delegate still working.')
        await runtime.wait_for(lambda e: e['type'] == 'generation.finished', 3)
        assert not original.done() and delegate.calls == 1
        delegate.release.set()
        request = await provider.request()
        assert 'CHILD-RESULT' in str(request.messages)
        assert sum(e['type'] == 'job.returned' for e in runtime.events) == 1
        assert delegate.calls == 1 and original.done()
        await provider.reply('Original delegate result received.')
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        await session.cleanup()
