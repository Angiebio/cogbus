"""The supervisor: restart, health, and the circuit breaker.

Every test drives the supervisor by hand with ``check_once()`` and a clock the
test controls, so nothing here sleeps to find out what a timeout does.
"""

import asyncio

import pytest

from cogbus import LoopNode, LoopSupervisor, Message, MessageBus, NodeHealth, NodeState

from helpers import Recorder, eventually, running


class Worker(LoopNode):
    """Does trivial work; can be told to refuse to start, or handed poison."""

    NAME = "worker"
    SUBSCRIBES_TO = ["work/todo"]
    PUBLISHES_TO = ["work/done"]

    def __init__(self, bus, **kwargs):
        super().__init__(bus, **kwargs)
        self.refuse_starts = 0

    async def on_start(self):
        if self.refuse_starts > 0:
            self.refuse_starts -= 1
            raise ConnectionError("dependency is not ready")

    async def process(self, message):
        if message.payload.get("poison"):
            raise ValueError("cannot digest this")
        return message.reply("work/done", {})


def health_of(supervisor, name="worker"):
    return supervisor.get_node_health(name).health


# --- health ---------------------------------------------------------------


async def test_a_running_node_is_healthy(clock):
    node = Worker(MessageBus())
    supervisor = LoopSupervisor(clock=clock)
    supervisor.register(node)
    await node.start()

    await supervisor.check_once()

    assert health_of(supervisor) is NodeHealth.HEALTHY
    summary = supervisor.get_system_health()
    assert summary["healthy"] is True
    assert summary["healthy_count"] == 1 and summary["unhealthy_nodes"] == []


async def test_a_node_that_was_never_started_is_unknown_and_left_alone(clock):
    node = Worker(MessageBus())
    supervisor = LoopSupervisor(clock=clock)
    supervisor.register(node)

    await supervisor.check_once()
    clock.advance(1000)
    await supervisor.check_once()

    assert health_of(supervisor) is NodeHealth.UNKNOWN
    assert node.state is NodeState.CREATED
    assert supervisor.get_system_health()["healthy"] is False


async def test_a_quiet_node_is_idle_not_stuck(clock):
    node = Worker(MessageBus())
    supervisor = LoopSupervisor(clock=clock)
    supervisor.register(node, stuck_threshold=60)
    await node.start()

    await supervisor.check_once()
    clock.advance(86_400)
    await supervisor.check_once()

    assert health_of(supervisor) is NodeHealth.HEALTHY


async def test_a_node_stopped_on_purpose_is_not_resurrected(clock):
    node = Worker(MessageBus())
    supervisor = LoopSupervisor(clock=clock)
    supervisor.register(node)
    await node.start()
    await node.stop()

    for _ in range(3):
        await supervisor.check_once()
        clock.advance(1000)

    assert node.state is NodeState.STOPPED
    assert health_of(supervisor) is NodeHealth.STOPPED
    assert supervisor.get_system_health()["healthy"] is True


# --- restart --------------------------------------------------------------


async def test_a_crashed_node_is_restarted_after_the_backoff(clock):
    node = Worker(MessageBus())
    supervisor = LoopSupervisor(clock=clock, initial_backoff=1.0)
    supervisor.register(node)
    await node.start()
    await supervisor.check_once()

    await node.fail("lost the upstream connection")
    await supervisor.check_once()                      # notices, schedules
    assert health_of(supervisor) is NodeHealth.CRASHED
    assert node.state is NodeState.FAILED

    clock.advance(0.5)
    await supervisor.check_once()                      # too early
    assert node.state is NodeState.FAILED

    clock.advance(0.6)
    await supervisor.check_once()                      # due
    assert node.running
    status = supervisor.get_node_health("worker")
    assert status.health is NodeHealth.HEALTHY
    assert status.restart_count == 1


async def test_the_backoff_doubles_for_a_crash_loop_up_to_the_ceiling(clock):
    node = Worker(MessageBus())
    supervisor = LoopSupervisor(clock=clock, initial_backoff=1.0, max_backoff=4.0)
    supervisor.register(node)
    await node.start()

    for expected_delay in (1.0, 2.0, 4.0, 4.0):
        await node.fail("again")
        await supervisor.check_once()                  # schedules the restart
        clock.advance(expected_delay - 0.1)
        await supervisor.check_once()
        assert node.state is NodeState.FAILED, f"restarted before {expected_delay}s"
        clock.advance(0.2)
        await supervisor.check_once()
        assert node.running, f"not restarted after {expected_delay}s"

    assert supervisor.get_node_health("worker").restart_count == 4


async def test_the_backoff_starts_over_after_a_long_healthy_spell(clock):
    node = Worker(MessageBus())
    supervisor = LoopSupervisor(clock=clock, initial_backoff=1.0, backoff_reset_after=600)
    supervisor.register(node)
    await node.start()

    for _ in range(3):                                 # delay is now 8s
        await node.fail("flaky")
        await supervisor.check_once()
        clock.advance(100)
        await supervisor.check_once()
    assert node.running

    clock.advance(601)
    await supervisor.check_once()                      # healthy long enough: reset

    await node.fail("a fresh, unrelated failure")
    await supervisor.check_once()
    clock.advance(1.1)
    await supervisor.check_once()
    assert node.running


async def test_one_node_waiting_to_restart_does_not_blind_the_supervisor(clock):
    bus = MessageBus()
    sleeper, other = Worker(bus, name="sleeper"), Worker(bus, name="other")
    supervisor = LoopSupervisor(clock=clock, initial_backoff=300.0)
    supervisor.register(sleeper)
    supervisor.register(other)
    await sleeper.start()
    await other.start()

    await sleeper.fail("down for a while")
    await supervisor.check_once()                      # returns at once; no sleeping
    await other.fail("down as well")
    clock.advance(1)
    await supervisor.check_once()

    assert health_of(supervisor, "other") is NodeHealth.CRASHED


async def test_a_node_that_cannot_start_opens_its_circuit(clock):
    node = Worker(MessageBus())
    node.refuse_starts = 99
    supervisor = LoopSupervisor(clock=clock)
    supervisor.register(node, max_failed_restarts=3, circuit_reset_seconds=100_000)
    with pytest.raises(ConnectionError):
        await node.start()

    for _ in range(8):
        await supervisor.check_once()
        clock.advance(400)

    status = supervisor.get_node_health("worker")
    assert status.health is NodeHealth.CIRCUIT_OPEN
    assert status.failed_restarts == 3
    assert "dependency is not ready" in status.last_error
    assert supervisor.is_circuit_open("worker") and not supervisor.should_run("worker")
    assert supervisor.get_system_health()["stats"]["total_circuit_opens"] == 1


async def test_an_open_circuit_is_tried_again_after_the_cooldown(clock):
    node = Worker(MessageBus())
    node.refuse_starts = 3
    supervisor = LoopSupervisor(clock=clock)
    supervisor.register(node, max_failed_restarts=3, circuit_reset_seconds=1000)
    with pytest.raises(ConnectionError):
        await node.start()                             # refusal 1 of 3
    for _ in range(4):                                 # refusals 2 and 3, then...
        await supervisor.check_once()
        clock.advance(10)
    node.refuse_starts = 99
    for _ in range(4):                                 # ...a third failed restart
        await supervisor.check_once()
        clock.advance(10)
    assert supervisor.is_circuit_open("worker")

    node.refuse_starts = 0                             # the dependency comes back
    clock.advance(1001)
    await supervisor.check_once()                      # half-open: one more try

    assert node.running
    assert not supervisor.is_circuit_open("worker")
    await supervisor.check_once()
    assert health_of(supervisor) is NodeHealth.HEALTHY
    assert supervisor.get_node_health("worker").failed_restarts == 0


async def test_a_retry_after_the_cooldown_is_counted_like_any_restart(clock):
    bus = MessageBus()
    events = Recorder()
    bus.subscribe("supervisor/restart", events)
    node = Worker(bus)
    supervisor = LoopSupervisor(bus=bus, clock=clock)
    supervisor.register(node, circuit_threshold=1, circuit_reset_seconds=1)

    async with running(bus):
        await node.start()
        supervisor.record_error("worker", "bad")
        await supervisor.check_once()                  # opens the circuit
        node.refuse_starts = 1
        clock.advance(2)
        await supervisor.check_once()                  # the first retry is refused
        totals = supervisor.get_system_health()["stats"]
        assert totals["total_failed_restarts"] == 1 and totals["total_restarts"] == 0
        assert supervisor.is_circuit_open("worker")

        clock.advance(2)
        await supervisor.check_once()                  # the second one works
        assert node.running
        totals = supervisor.get_system_health()["stats"]
        assert totals["total_failed_restarts"] == 1 and totals["total_restarts"] == 1
        assert supervisor.get_node_health("worker").restart_count == 1
        await bus.drain()

    assert [p["node"] for p in events.payloads] == ["worker"]


# --- errors and the circuit breaker ---------------------------------------


async def test_errors_degrade_a_node_then_open_its_circuit_and_take_it_off_the_bus(clock):
    bus = MessageBus()
    node = Worker(bus)
    supervisor = LoopSupervisor(clock=clock)
    supervisor.register(node, error_threshold=2, circuit_threshold=4)

    async with running(bus):
        await node.start()
        for _ in range(2):
            await bus.publish(Message("work/todo", {"poison": True}))
        await bus.drain()
        await supervisor.check_once()
        assert health_of(supervisor) is NodeHealth.DEGRADED
        assert supervisor.get_node_health("worker").last_error == "ValueError: cannot digest this"

        for _ in range(2):
            await bus.publish(Message("work/todo", {"poison": True}))
        await bus.drain()
        await supervisor.check_once()
        assert health_of(supervisor) is NodeHealth.CIRCUIT_OPEN
        assert not node.running                        # open circuit: not called

        received = node.stats.received
        await bus.publish(Message("work/todo", {}))
        await bus.drain()
        assert node.stats.received == received


async def test_old_errors_are_forgotten(clock):
    bus = MessageBus()
    node = Worker(bus)
    supervisor = LoopSupervisor(clock=clock, error_window=60)
    supervisor.register(node, error_threshold=2)

    async with running(bus):
        await node.start()
        for _ in range(2):
            await bus.publish(Message("work/todo", {"poison": True}))
        await bus.drain()
        await supervisor.check_once()
        assert health_of(supervisor) is NodeHealth.DEGRADED

        clock.advance(61)
        await supervisor.check_once()
        assert health_of(supervisor) is NodeHealth.HEALTHY


async def test_errors_reported_by_hand_open_the_circuit_immediately(clock):
    node = Worker(MessageBus())
    supervisor = LoopSupervisor(clock=clock)
    supervisor.register(node, circuit_threshold=3)
    await node.start()

    for _ in range(3):
        supervisor.record_error("worker", "upstream said 500")

    assert supervisor.is_circuit_open("worker")
    assert supervisor.should_run("worker") is False


# --- stuck ----------------------------------------------------------------


async def test_a_node_busy_without_progress_is_reported_stuck(clock):
    class Hanger(LoopNode):
        NAME = "hanger"
        SUBSCRIBES_TO = ["work/todo"]

        def __init__(self, bus):
            super().__init__(bus)
            self.release = asyncio.Event()

        async def process(self, message):
            await self.release.wait()

    bus = MessageBus()
    node = Hanger(bus)
    supervisor = LoopSupervisor(clock=clock)
    supervisor.register(node, key="hanger", stuck_threshold=60)

    async with running(bus):
        await node.start()
        await bus.publish(Message("work/todo", {}))
        await eventually(lambda: node.stats.in_flight == 1)

        await supervisor.check_once()
        assert health_of(supervisor, "hanger") is NodeHealth.HEALTHY
        clock.advance(61)
        await supervisor.check_once()
        assert health_of(supervisor, "hanger") is NodeHealth.STUCK
        assert node.running                            # reported, never restarted

        node.release.set()
        await bus.drain()
        await supervisor.check_once()
        assert health_of(supervisor, "hanger") is NodeHealth.HEALTHY


async def test_silence_counts_as_stuck_only_where_output_is_expected(clock):
    bus = MessageBus()
    node = Worker(bus)
    supervisor = LoopSupervisor(clock=clock)
    supervisor.register(node, expect_output_every=30)

    async with running(bus):
        await node.start()
        await supervisor.check_once()
        clock.advance(31)
        await supervisor.check_once()
        assert health_of(supervisor) is NodeHealth.STUCK

        await bus.publish(Message("work/todo", {}))    # it speaks again
        await bus.drain()
        await supervisor.check_once()
        assert health_of(supervisor) is NodeHealth.HEALTHY


# --- reporting ------------------------------------------------------------


async def test_health_changes_are_published_on_the_bus(clock):
    bus = MessageBus()
    events = Recorder()
    bus.subscribe("supervisor/*", events)
    node = Worker(bus)
    supervisor = LoopSupervisor(bus=bus, clock=clock)
    supervisor.register(node)

    async with running(bus):
        await node.start()
        await supervisor.check_once()
        await node.fail("gone")
        await supervisor.check_once()
        clock.advance(2)
        await supervisor.check_once()
        await bus.drain()

    assert "supervisor/node_health" in events.topics
    assert "supervisor/restart" in events.topics
    snapshot = bus.get_retained("supervisor/health")
    assert snapshot.payload["healthy"] is True
    assert snapshot.source == "supervisor"


async def test_the_background_loop_checks_on_its_own_and_stops_cleanly():
    node = Worker(MessageBus())
    supervisor = LoopSupervisor(check_interval=0.005)
    supervisor.register(node)
    await node.start()

    await supervisor.start()
    await eventually(lambda: supervisor.get_system_health()["stats"]["health_checks"] >= 3)
    await supervisor.stop()

    assert supervisor.running is False
    assert health_of(supervisor) is NodeHealth.HEALTHY


async def test_an_unregistered_node_is_no_longer_watched(clock):
    node = Worker(MessageBus())
    supervisor = LoopSupervisor(clock=clock)
    supervisor.register(node)
    await node.start()
    assert supervisor.unregister("worker") is True

    await node.fail("nobody is watching")
    await supervisor.check_once()
    clock.advance(100)
    await supervisor.check_once()

    assert node.state is NodeState.FAILED
    assert supervisor.get_node_health("worker") is None


async def test_a_circuit_opened_between_checks_still_reaches_the_published_health(clock):
    bus = MessageBus()
    node = Worker(bus)
    supervisor = LoopSupervisor(bus=bus, clock=clock)
    supervisor.register(node, circuit_threshold=2)
    await node.start()
    await supervisor.check_once()
    assert bus.get_retained("supervisor/health").payload["healthy"] is True

    supervisor.record_error("worker", "reported by hand")
    supervisor.record_error("worker", "reported by hand")     # opens the circuit now
    await supervisor.check_once()

    snapshot = bus.get_retained("supervisor/health").payload
    assert snapshot["healthy"] is False
    assert snapshot["unhealthy_nodes"] == ["worker"]
    assert not node.running
