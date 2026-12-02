"""Live input attribution around the streaming engine's native continuation.

The host saves this envelope with canonical history. There is no storage,
provider execution, or independent continuation admission in this module.
"""
from dataclasses import replace

from amplifier_module_loop_streaming.suspension import canonical_copy, fingerprint

from .runtime import Input


def input_data(command):
    return {key: value for key, value in vars(command).items() if key != "activation"}


def input_from(row, activation=None):
    if not isinstance(row, dict) or "activation" in row:
        raise ValueError("Invalid suspended input")
    return Input(**{**row, "attachments": tuple(row.get("attachments", ())), "activation": activation})


def snapshot(loop):
    runtime = loop.runtime
    jobs = paused_jobs(loop)
    return canonical_copy({"version": 1, "engine": "loop-live", "session_id": runtime.session_id,
        "epoch": runtime.pause_epoch, "generation": runtime.generation,
        "turn": runtime.suspended if runtime.generation is not None else None,
        **({"boundary": runtime.suspended} if runtime.generation is None else {}),
        "pending": [input_data(row) for row in loop.pending],
        "accepted": [input_data(row) for row in runtime.accepted.values()],
        "steering": [input_data(row) for row in runtime.pending_steering],
        "steering_outcomes": runtime.steering_outcomes, "steering_closed": runtime.steering_closed,
        "boundary_pending": loop._boundary_pending, "jobs": jobs})


def paused_jobs(loop):
    """Reference the existing job ledger; terminal history is not a resume gate."""
    ledger = loop.coordinator.get_capability("live.jobs")
    saved = []
    for identity, job in loop.jobs.items():
        if not job["task"].done():
            raise RuntimeError("An owned job has not settled")
        if job.get("result") is not None:
            continue
        row = ledger.rows.get(job["call_id"]) if ledger else None
        if (job.get("status") != "paused" or row is None or row.get("status") != "paused"
                or row.get("job_id") != identity or row.get("continuation") != job.get("continuation")):
            raise RuntimeError("An unfinished job has no acknowledged continuation")
        saved.append({"job_id": identity, "call_id": job["call_id"],
                      "parallel_group_id": row.get("parallel_group_id"),
                      "continuation": fingerprint(row["continuation"])})
    return sorted(saved, key=lambda row: row["call_id"])


def restore(loop, saved):
    runtime = loop.runtime
    saved = canonical_copy(saved)
    if (saved.get("version") != 1 or saved.get("engine") != "loop-live"
            or saved.get("session_id") != runtime.session_id
            or not isinstance(saved.get("epoch"), str) or not 1 <= len(saved["epoch"]) <= 128
            or runtime.accepted or loop.pending or not runtime.inbox.empty()):
        raise ValueError("Invalid live execution suspension")
    if saved.get("jobs", []) != paused_jobs(loop):
        raise ValueError("Suspended job ownership changed")
    generation, turn = saved.get("generation"), saved.get("turn")
    between_turns = generation is None and turn is None
    if between_turns:
        boundary = saved.get("boundary")
        if (not runtime.pause_between_turns_supported or not isinstance(boundary, dict)
                or set(boundary) != {"history", "configuration"}
                or any(not isinstance(value, str) or len(value) != 64 for value in boundary.values())):
            raise ValueError("Unsupported between-turn execution suspension")
    elif (not isinstance(generation, dict) or not generation.get("id") or not isinstance(turn, dict)
            or not isinstance(turn.get("continuation"), dict) or "boundary" in saved):
        raise ValueError("Suspended execution has no original generation and continuation")
    accepted = [input_from(row) for row in saved["accepted"]]
    if len({row.id for row in accepted}) != len(accepted):
        raise ValueError("Suspended execution input identity changed")
    if not between_turns:
        command = input_from(turn["command"])
        if (command not in accepted or generation.get("initial_input_id") not in {row.id for row in accepted}
                or command.id not in generation.get("input_ids", [])):
            raise ValueError("Suspended execution input identity changed")
    pending = [input_from(row) for row in saved["pending"]]
    steering = [input_from(row) for row in saved["steering"]]
    if (any(row not in accepted for row in steering) or any(row not in accepted and
            (row.kind != "service" or row.source in {"", "user", "system", "developer"}) for row in pending)):
        raise ValueError("Suspended execution contains unaccepted input")
    runtime.accepted.update({row.id: row for row in accepted})
    loop.pending.extend(pending)
    runtime.pending_steering.extend(steering)
    runtime.pause_epoch = saved["epoch"]
    runtime.suspended = saved["boundary"] if between_turns else turn
    runtime.generation = generation
    runtime.steering_outcomes = saved["steering_outcomes"]
    runtime.steering_closed = saved["steering_closed"]
    loop._boundary_pending = saved["boundary_pending"]
    runtime.pause_ready = True


def bind_pending(loop, activation):
    """A new writer's token is never serialized in the saved input ledger."""
    loop.pending = type(loop.pending)(replace(row, activation=activation) for row in loop.pending)
    loop.runtime.pending_steering = type(loop.runtime.pending_steering)(
        replace(row, activation=activation) for row in loop.runtime.pending_steering)


async def boundary(loop):
    """Between turns the live owner has history, but no streaming continuation."""
    return {"history": fingerprint(await loop.context.get_messages()),
            "configuration": fingerprint(loop.config)}


async def validate_boundary(loop, saved, jobs=None):
    if saved != await boundary(loop):
        raise ValueError("Between-turn execution history or configuration changed")
    if jobs is not None and jobs != paused_jobs(loop):
        raise ValueError("Suspended job ownership changed")
