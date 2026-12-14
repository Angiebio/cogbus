"""Where features meet: cancellation, replay ordering, lifecycle races, hanging hooks.

Each feature works alone in the other test files. These tests are about what
happens when two of them collide, which is where a framework that promises
"parts can fail, stop and restart independently" is most likely to be lying.
Several of them were written from an independent review of an early draft, and
every one of them failed before it passed.
"""

import asyncio

import pytest

from cogbus import (
    LoopNode,
    LoopSupervisor,
    Message,
    MessageBus,
    NodeHealth,
    NodeState,
    SensorNode,
)

from helpers import Recorder, eventually, leftover_tasks, running


class Worker(LoopNode):
    NAME = "worker"
    SUBSCRIBES_TO = ["work/todo"]
    PUBLISHES_TO = ["work/done"]

    async def process(self, message):
        return message.reply("work/done", {})


def health_of(supervisor, name):
    return supervisor.get_node_health(name).health


# --- the bus: a cancelled subscriber --------------------------------------


@pytest.mark.parametrize("handler_timeout", [None, 5.0])
async def test_a_subscriber_raising_cancelled_error_does_not_stop_the_dispatcher(handler_timeout):
    bus = MessageBus(handler_timeout=handler_timeout)
    good = Recorder()
    calls = []

    async def cancels_itself(message):
        calls.append(message.payload["n"])
        if len(calls) == 1:
            raise asyncio.CancelledError()

    bus.subscribe("work/todo", cancels_itself, name="cancels_itself")
    bus.subscribe("work/todo", good, name="good")
    await bus.start()
    await bus.publish(Message("work/todo", {"n": 1}))
    await bus.publish(Message("work/todo", {"n": 2}))

    await asyncio.wait_for(bus.drain(), timeout=2)

    assert bus.running
    assert [p["n"] for p in good.payloads] == [1, 2]
    assert calls == [1, 2]
    assert bus.stats()["handler_cancelled"] == 1
    await bus.stop()
    assert leftover_tasks() == []


# --- the bus: retained replay against live delivery -----------------------


async def test_a_slow_retained_replay_never_overlaps_or_overwrites_a_newer_value():
    bus = MessageBus()
    await bus.start()
    await bus.publish(Message("state/level", {"v": 1}), retain=True)
    await bus.drain()

    barrier = asyncio.Event()
    state = {"value": None, "active": 0, "most_at_once": 0}
    finished = []

    async def handler(message):
        state["active"] += 1
        state["most_at_once"] = max(state["most_at_once"], state["active"])
        try:
            if message.payload["v"] == 1:
                await barrier.wait()               # the replay of the old value is slow
            state["value"] = message.payload["v"]
            finished.append(message.payload["v"])
        finally:
            state["active"] -= 1

    subscribing = asyncio.create_task(bus.subscribe_with_retained("state/level", handler))
    await eventually(lambda: state["active"] == 1)     # the replay of 1 is held in the handler
    await bus.publish(Message("state/level", {"v": 2}), retain=True)
    await asyncio.sleep(0.05)                          # room for a faulty bus to deliver 2 early
    barrier.set()
    await subscribing
    await asyncio.wait_for(bus.drain(), timeout=2)
    await bus.stop()

    assert state["most_at_once"] == 1
    assert finished == [1, 2]
    assert state["value"] == 2


async def test_a_late_subscriber_never_sees_an_older_value_after_a_newer_one():
    bus = MessageBus()                 # not started yet: both publishes are still queued
    await bus.publish(Message("state/level", {"v": 1}), retain=True)
    await bus.publish(Message("state/level", {"v": 2}), retain=True)
    late = Recorder()
    await bus.subscribe_with_retained("state/level", late)

    async with running(bus):
        await bus.drain()

    assert [p["v"] for p in late.payloads] == [2]


async def test_subscribe_with_retained_cannot_be_cancelled_half_way_and_leak_a_subscription():
    bus = MessageBus()
    await bus.publish(Message("state/level", {"v": 1}), retain=True)

    async def never_returns(message):
        await asyncio.Event().wait()

    task = asyncio.create_task(bus.subscribe_with_retained("state/level", never_returns))
    await asyncio.sleep(0.01)
    task.cancel()
    try:
        receipt = await task
    except asyncio.CancelledError:
        receipt = None

    # Either the caller holds the receipt, or nothing was left subscribed.
    assert receipt is not None or bus.stats()["subscriptions"] == 0


# --- nodes: lifecycle races ------------------------------------------------


async def test_two_simultaneous_starts_open_resources_once():
    class Slow(LoopNode):
        NAME = "slow"
        SUBSCRIBES_TO = ["work/todo"]

        def __init__(self, bus):
            super().__init__(bus)
            self.opened = 0

        async def on_start(self):
            self.opened += 1
            await asyncio.sleep(0.01)

        async def process(self, message):
            return None

    bus = MessageBus()
    node = Slow(bus)

    await asyncio.gather(node.start(), node.start())

    assert node.opened == 1
    assert bus.stats()["subscriptions"] == 1
    await node.stop()
    assert bus.stats()["subscriptions"] == 0


async def test_stop_after_fail_means_stopped_and_the_supervisor_leaves_the_node_alone(clock):
    node = Worker(MessageBus())
    supervisor = LoopSupervisor(clock=clock)
    supervisor.register(node)
    await node.start()

    await node.fail("something broke")
    await node.stop()                       # and then its owner switched it off

    assert node.state is NodeState.STOPPED
    for _ in range(3):
        await supervisor.check_once()
        clock.advance(100)
    assert node.state is NodeState.STOPPED
    assert health_of(supervisor, "worker") is NodeHealth.STOPPED


# --- nodes: stopping with work in hand -------------------------------------


class Careful(LoopNode):
    """Holds a resource open between on_start and on_stop, and notices misuse."""

    NAME = "careful"
    SUBSCRIBES_TO = ["work/todo"]
    PUBLISHES_TO = ["work/done"]
    STOP_GRACE = 0.05

    def __init__(self, bus):
        super().__init__(bus)
        self.resource_open = False
        self.used_a_closed_resource = False
        self.entered = asyncio.Event()
        self.hold = asyncio.Event()

    async def on_start(self):
        self.resource_open = True

    async def on_stop(self):
        self.resource_open = False

    async def process(self, message):
        self.entered.set()
        await self.hold.wait()
        if not self.resource_open:
            self.used_a_closed_resource = True
        return message.reply("work/done", {})


async def test_stop_does_not_release_resources_under_a_handler_that_is_still_working():
    bus = MessageBus()
    done = Recorder()
    bus.subscribe("work/done", done)
    node = Careful(bus)

    async with running(bus):
        await node.start()
        await bus.publish(Message("work/todo", {}))
        await node.entered.wait()
        await node.stop()                   # the handler is suspended half way through
        node.hold.set()                     # too late: that work ended when the grace ran out
        await bus.drain()

    assert node.used_a_closed_resource is False
    assert done.messages == []              # a stopped lifetime publishes nothing
    assert node.stats.in_flight == 0


async def test_stop_lets_work_that_finishes_inside_the_grace_period_complete():
    bus = MessageBus()
    done = Recorder()
    bus.subscribe("work/done", done)
    node = Careful(bus)
    node.STOP_GRACE = 2.0

    async with running(bus):
        await node.start()
        await bus.publish(Message("work/todo", {}))
        await node.entered.wait()
        asyncio.get_running_loop().call_later(0.02, node.hold.set)
        await node.stop()                   # waits for the handler, then closes the resource
        await bus.drain()

    assert node.used_a_closed_resource is False
    assert len(done.messages) == 1
    assert node.state is NodeState.STOPPED


async def test_a_node_can_fail_itself_from_inside_process_and_that_lifetime_publishes_nothing():
    class Quitter(LoopNode):
        NAME = "quitter"
        SUBSCRIBES_TO = ["work/todo"]
        PUBLISHES_TO = ["work/done"]

        async def process(self, message):
            await self.fail("cannot go on")
            return message.reply("work/done", {})

    bus = MessageBus()
    done = Recorder()
    bus.subscribe("work/done", done)
    node = Quitter(bus)

    async with running(bus):
        await node.start()
        await bus.publish(Message("work/todo", {}))
        await asyncio.wait_for(bus.drain(), timeout=2)

    assert node.state is NodeState.FAILED
    assert done.messages == []


# --- nodes and supervisor: honest accounting of work in hand ---------------


async def test_a_blocked_message_is_work_in_hand_even_after_an_earlier_failure(clock):
    class Hanger(LoopNode):
        NAME = "hanger"
        SUBSCRIBES_TO = ["work/todo"]

        async def process(self, message):
            await asyncio.Event().wait()

    bus = MessageBus()
    node = Hanger(bus)
    supervisor = LoopSupervisor(clock=clock)
    supervisor.register(node, stuck_threshold=60)

    async with running(bus):
        await node.start()
        await node.fail("the first life ended badly")
        await node.start()
        await bus.publish(Message("work/todo", {}))
        await eventually(lambda: node.stats.in_flight == 1)

        await supervisor.check_once()
        clock.advance(100)
        await supervisor.check_once()
        assert health_of(supervisor, "hanger") is NodeHealth.STUCK


async def test_a_blocked_sample_is_work_in_hand_and_is_reported_stuck(clock):
    class Frozen(SensorNode):
        NAME = "frozen"
        SAMPLE_INTERVAL = 0.01
        STOP_GRACE = 0.05

        async def sample(self):
            await asyncio.Event().wait()

    sensor = Frozen(MessageBus())
    supervisor = LoopSupervisor(clock=clock)
    supervisor.register(sensor, stuck_threshold=60)
    await sensor.start()
    await eventually(lambda: sensor.stats.in_flight == 1)

    await supervisor.check_once()
    clock.advance(61)
    await supervisor.check_once()

    assert health_of(supervisor, "frozen") is NodeHealth.STUCK
    await sensor.stop()
    assert leftover_tasks() == []


# --- the supervisor: a lifecycle hook that hangs ---------------------------


async def test_a_restart_hook_that_hangs_does_not_blind_the_supervisor(clock):
    bus = MessageBus()
    hanging, other = Worker(bus, name="hanging"), Worker(bus, name="other")
    gate = asyncio.Event()

    async def hangs():
        await gate.wait()

    supervisor = LoopSupervisor(clock=clock)
    supervisor.register(hanging)
    supervisor.register(other)
    await hanging.start()
    await other.start()
    await supervisor.check_once()

    hanging.on_start = hangs                        # its next start will never finish
    await hanging.fail("first failure")
    await supervisor.check_once()                   # notices, schedules the restart
    clock.advance(2)
    await asyncio.wait_for(supervisor.check_once(), timeout=2)    # launches it, and returns

    await other.fail("second failure")
    await asyncio.wait_for(supervisor.check_once(), timeout=2)
    assert health_of(supervisor, "other") is NodeHealth.CRASHED   # still being watched
    clock.advance(2)
    await asyncio.wait_for(supervisor.check_once(), timeout=2)
    assert other.running                                          # and restarted
    assert not hanging.running

    clock.advance(1000)                             # far past any restart deadline
    await asyncio.wait_for(supervisor.check_once(), timeout=2)
    await asyncio.sleep(0.01)                       # let the cancellation land
    await asyncio.wait_for(supervisor.check_once(), timeout=2)
    status = supervisor.get_node_health("hanging")
    assert status.failed_restarts >= 1
    assert "timed out" in status.last_error

    await supervisor.stop()
    assert leftover_tasks() == []


# --- added with the fixes: the contracts the first tests did not reach -----


async def test_work_from_an_ended_lifetime_cannot_publish_into_the_next_one():
    resumed = asyncio.Event()
    outcome = {}

    class Stubborn(LoopNode):
        NAME = "stubborn"
        SUBSCRIBES_TO = ["work/todo"]
        PUBLISHES_TO = ["work/done"]
        STOP_GRACE = 0.01
        CANCEL_GRACE = 0.01

        async def process(self, message):
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                await resumed.wait()            # ignores the cancellation
            try:
                await self.publish(Message("work/done", {}))
            except Exception as exc:
                outcome["error"] = exc

    bus = MessageBus()
    done = Recorder()
    bus.subscribe("work/done", done)
    node = Stubborn(bus)
    async with running(bus):
        await node.start()
        await bus.publish(Message("work/todo", {}))
        await eventually(lambda: node.stats.in_flight == 1)
        await node.stop()                       # the handler outlives its lifetime
        await node.start()                      # a new lifetime begins
        resumed.set()
        await eventually(lambda: "error" in outcome)

    assert type(outcome["error"]).__name__ == "NodeStateError"
    assert done.messages == []


async def test_a_fail_that_races_a_stop_records_the_error_and_the_stop_wins():
    class Quits(LoopNode):
        NAME = "quits"
        SUBSCRIBES_TO = ["work/todo"]
        STOP_GRACE = 2.0

        def __init__(self, bus):
            super().__init__(bus)
            self.entered = asyncio.Event()
            self.go = asyncio.Event()

        async def process(self, message):
            self.entered.set()
            await self.go.wait()
            await self.fail("gave up while being stopped")

    bus = MessageBus()
    node = Quits(bus)
    async with running(bus):
        await node.start()
        await bus.publish(Message("work/todo", {}))
        await node.entered.wait()
        asyncio.get_running_loop().call_later(0.02, node.go.set)
        await node.stop()

    assert node.state is NodeState.STOPPED
    assert node.stats.last_error == "gave up while being stopped"


async def test_a_take_down_whose_on_stop_hangs_does_not_blind_the_supervisor(clock):
    gate = asyncio.Event()

    class Sticky(Worker):
        async def on_stop(self):
            await gate.wait()

    bus = MessageBus()
    sticky, other = Sticky(bus, name="sticky"), Worker(bus, name="other")
    supervisor = LoopSupervisor(clock=clock, lifecycle_timeout=5)
    supervisor.register(sticky, circuit_threshold=1, error_threshold=1)
    supervisor.register(other)
    await sticky.start()
    await other.start()

    supervisor.record_error("sticky", "bad")             # opens the circuit
    await asyncio.wait_for(supervisor.check_once(), timeout=2)
    assert health_of(supervisor, "sticky") is NodeHealth.CIRCUIT_OPEN
    assert not sticky.running                            # off the bus, on_stop still hanging

    await other.fail("meanwhile")
    await asyncio.wait_for(supervisor.check_once(), timeout=2)
    assert health_of(supervisor, "other") is NodeHealth.CRASHED

    # Bounded without outside help (review pass 3): past lifecycle_timeout
    # the supervisor cancels the take-down AND the node's teardown, so the
    # hanging on_stop is told, and nothing is left to wait for. The gate is
    # never opened.
    clock.advance(6)
    await asyncio.wait_for(supervisor.check_once(), timeout=2)
    await supervisor.stop()
    await asyncio.wait_for(sticky.stop(), timeout=2)
    assert "on_stop" in sticky.stats.last_error
    await other.stop()
    assert not gate.is_set()
    assert leftover_tasks() == []


async def test_stop_reports_a_handler_that_ignores_cancellation():
    release = asyncio.Event()

    async def stubborn(message):
        while not release.is_set():             # ignores every cancellation
            try:
                await release.wait()
            except asyncio.CancelledError:
                pass

    bus = MessageBus(shutdown_grace=0.01)
    bus.subscribe("work/todo", stubborn, name="stubborn")
    await bus.start()
    await bus.publish(Message("work/todo", {}))
    await asyncio.sleep(0.01)
    await bus.stop()

    assert bus.stats()["late_handlers"] == 1
    release.set()
    await eventually(lambda: bus.stats()["late_handlers"] == 0)
    assert leftover_tasks() == []


async def test_stopping_a_node_that_never_started_records_the_intent(clock):
    node = Worker(MessageBus())
    supervisor = LoopSupervisor(clock=clock)
    supervisor.register(node)
    await node.stop()
    await supervisor.check_once()
    assert node.state is NodeState.STOPPED
    assert health_of(supervisor, "worker") is NodeHealth.STOPPED
