"""Configuration that cannot mean anything is refused at the door.

A quota of zero that quietly becomes the default, a negative window that
expires on every read, a topic with a newline on the end: each of these was
accepted by an early draft and did something surprising later.
Also here: the budget's recovery event survives a read in between, and the
typed Message constructor accepts what the documentation shows.
"""

import math

import pytest

from cogbus import (
    BudgetState,
    LoopNode,
    LoopSupervisor,
    Message,
    MessageBus,
    NodeHealth,
    Priority,
    ResourceBudget,
    TopicError,
    validate_pattern,
    validate_topic,
)


class Worker(LoopNode):
    NAME = "worker"
    SUBSCRIBES_TO = ["work/todo"]

    async def process(self, message):
        return None


@pytest.mark.parametrize("bad", ["state/x\n", "state\n/x", "state/x\r"])
def test_a_topic_with_a_trailing_newline_is_refused(bad):
    with pytest.raises(TopicError):
        validate_topic(bad)
    with pytest.raises(TopicError):
        validate_pattern(bad)


@pytest.mark.parametrize("quota", [0, -5, 1.5, True])
def test_a_budget_quota_must_be_a_whole_number_of_at_least_one(clock, quota):
    budget = ResourceBudget(clock=clock)
    with pytest.raises(ValueError):
        budget.register("loop", quota=quota)


@pytest.mark.parametrize("window", [0, -1.0, math.nan, math.inf])
def test_a_budget_window_must_be_positive_and_finite(clock, window):
    budget = ResourceBudget(clock=clock)
    with pytest.raises(ValueError):
        budget.register("loop", window_seconds=window)
    with pytest.raises(ValueError):
        ResourceBudget(default_window_seconds=window, clock=clock)


@pytest.mark.parametrize(
    "settings",
    [
        {"check_interval": 0},
        {"check_interval": math.nan},
        {"initial_backoff": -1},
        {"initial_backoff": 10, "max_backoff": 5},
        {"error_window": 0},
        {"lifecycle_timeout": -1},
    ],
)
def test_supervisor_settings_that_cannot_work_are_refused(settings):
    with pytest.raises(ValueError):
        LoopSupervisor(**settings)


@pytest.mark.parametrize(
    "thresholds",
    [
        {"stuck_threshold": 0},
        {"error_threshold": 0},
        {"circuit_threshold": -1},
        {"max_failed_restarts": 0},
        {"expect_output_every": 0},
        {"circuit_reset_seconds": -1},
    ],
)
def test_node_thresholds_that_cannot_work_are_refused(thresholds):
    supervisor = LoopSupervisor()
    with pytest.raises(ValueError):
        supervisor.register(Worker(MessageBus()), **thresholds)


def test_a_bus_refuses_a_nan_handler_timeout():
    with pytest.raises(ValueError):
        MessageBus(handler_timeout=math.nan)
    with pytest.raises(ValueError):
        MessageBus(shutdown_grace=-1)


async def test_the_recovery_event_survives_a_read_in_between(clock):
    events = []

    async def sink(event):
        events.append(event["event"])

    budget = ResourceBudget(on_event=sink, clock=clock)
    budget.register("loop", quota=10, window_seconds=60)
    await budget.record_usage("loop", 10)             # exhausted
    clock.advance(61)
    assert budget.get_state("loop") is BudgetState.NORMAL   # this read rolls the window
    await budget.record_usage("loop", 1)

    assert events == ["exhausted", "window_rolled"]


async def test_a_snapshot_never_reports_an_expired_suspension(clock):
    budget = ResourceBudget(clock=clock)
    budget.register("loop", quota=10, window_seconds=60)
    await budget.record_usage("loop", 10)
    assert budget.snapshot()["loop"]["state"] == "suspended"

    clock.advance(61)
    assert budget.snapshot()["loop"]["state"] == "normal"


def test_a_message_takes_a_priority_by_name_and_keeps_a_priority():
    message = Message("sensor/temperature", {"celsius": 21.5}, priority="high")
    assert message.priority is Priority.HIGH
    assert Message("a/b", priority=3).priority is Priority.URGENT
    with pytest.raises(TypeError):
        Message("a/b", None)


# --- the supervisor's retained health and its backoff clock ----------------


async def test_a_health_snapshot_the_bus_turned_away_is_sent_again(clock):
    bus = MessageBus(max_queue_size=1)        # not running: the queue fills at once
    supervisor = LoopSupervisor(bus=bus, clock=clock)
    supervisor.register(Worker(bus))
    await bus.publish(Message("filler/x", {}, priority="high"))

    await supervisor.check_once()             # the snapshot is rejected
    assert bus.get_retained(supervisor.TOPIC_HEALTH) is None

    await bus.start()
    await bus.drain()
    await supervisor.check_once()             # nothing changed, but it is still owed
    await bus.stop()
    assert bus.get_retained(supervisor.TOPIC_HEALTH) is not None


async def test_the_retained_health_follows_a_budget_suspension(clock):
    bus = MessageBus()
    budget = ResourceBudget(clock=clock)
    supervisor = LoopSupervisor(bus=bus, budget=budget, clock=clock)
    budget.register("loop", quota=10)
    await supervisor.check_once()
    assert bus.get_retained(supervisor.TOPIC_HEALTH).payload["healthy"] is True

    await supervisor.record_usage("loop", 10)  # exhausted

    assert supervisor.get_system_health()["healthy"] is False
    assert bus.get_retained(supervisor.TOPIC_HEALTH).payload["healthy"] is False


async def test_the_backoff_does_not_reset_after_a_long_degraded_spell(clock):
    node = Worker(MessageBus())
    supervisor = LoopSupervisor(
        clock=clock, initial_backoff=1.0, backoff_reset_after=600, error_window=1000
    )
    supervisor.register(node, error_threshold=3, circuit_threshold=50)
    await node.start()
    for _ in range(3):                         # three restarts: the delay is now 8s
        await node.fail("flaky")
        await supervisor.check_once()
        clock.advance(100)
        await supervisor.check_once()
    assert node.running

    for _ in range(3):
        supervisor.record_error("worker", "limping")
    for _ in range(8):                         # 800s degraded, far past 600
        clock.advance(100)
        await supervisor.check_once()
    assert supervisor.get_node_health("worker").health is NodeHealth.DEGRADED
    clock.advance(300)                         # the errors age out of the window
    await supervisor.check_once()              # one healthy look is not a healthy spell
    assert supervisor.get_node_health("worker").health is NodeHealth.HEALTHY

    await node.fail("again")
    await supervisor.check_once()
    clock.advance(1.1)
    await supervisor.check_once()
    assert not node.running                    # still waiting out the 8s delay
