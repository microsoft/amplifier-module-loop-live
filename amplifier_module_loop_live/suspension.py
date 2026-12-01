"""Live input attribution around the streaming engine's native continuation.

The host saves this envelope with canonical history. There is no storage,
provider execution, or independent continuation admission in this module.
"""
from dataclasses import replace

from amplifier_module_loop_streaming.suspension import canonical_copy

from .runtime import Input


def input_data(command):
    return {key: value for key, value in vars(command).items() if key != "activation"}


def input_from(row, activation=None):
    if not isinstance(row, dict) or "activation" in row:
        raise ValueError("Invalid suspended input")
    return Input(**{**row, "attachments": tuple(row.get("attachments", ())), "activation": activation})


def snapshot(loop):
    runtime = loop.runtime
    if loop.jobs:
        raise RuntimeError("Live job suspension is not supported")
    return canonical_copy({"version": 1, "engine": "loop-live", "session_id": runtime.session_id,
        "epoch": runtime.pause_epoch, "generation": runtime.generation, "turn": runtime.suspended,
        "pending": [input_data(row) for row in loop.pending],
        "accepted": [input_data(row) for row in runtime.accepted.values()],
        "steering": [input_data(row) for row in runtime.pending_steering],
        "steering_outcomes": runtime.steering_outcomes, "steering_closed": runtime.steering_closed,
        "boundary_pending": loop._boundary_pending})


def restore(loop, saved):
    runtime = loop.runtime
    saved = canonical_copy(saved)
    if (saved.get("version") != 1 or saved.get("engine") != "loop-live"
            or saved.get("session_id") != runtime.session_id
            or not isinstance(saved.get("epoch"), str) or not 1 <= len(saved["epoch"]) <= 128
            or loop.jobs or runtime.accepted or loop.pending or not runtime.inbox.empty()):
        raise ValueError("Invalid live execution suspension")
    generation, turn = saved.get("generation"), saved.get("turn")
    if (not isinstance(generation, dict) or not generation.get("id") or not isinstance(turn, dict)
            or not isinstance(turn.get("continuation"), dict)):
        raise ValueError("Suspended execution has no original generation and continuation")
    accepted = [input_from(row) for row in saved["accepted"]]
    command = input_from(turn["command"])
    if (len({row.id for row in accepted}) != len(accepted)
            or command not in accepted or generation.get("initial_input_id") not in {row.id for row in accepted}
            or command.id not in generation.get("input_ids", [])):
        raise ValueError("Suspended execution input identity changed")
    pending = [input_from(row) for row in saved["pending"]]
    steering = [input_from(row) for row in saved["steering"]]
    if any(row not in accepted for row in [*pending, *steering]):
        raise ValueError("Suspended execution contains unaccepted input")
    runtime.accepted.update({row.id: row for row in accepted})
    loop.pending.extend(pending)
    runtime.pending_steering.extend(steering)
    runtime.pause_epoch, runtime.suspended = saved["epoch"], turn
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
