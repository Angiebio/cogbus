"""The second independent review: five lifecycle and replay defects, and the
small ones found next to them.

Each test is the reviewer's reproduction, turned into an assertion of the
contract it broke. Every one of them failed before it passed.
"""

import asyncio
from contextlib import suppress

import pytest

from cogbus import (
    LoopNode,
    LoopSupervisor,
    Message,
    MessageBus,
    NodeHealth,
    NodeState,
    NodeStateError,
    ResourceBudget,
    SensorNode,
)

from helpers import eventually


class Worker(LoopNode):
    NAME = "worker"
    SUBSCRIBES_TO = ["work/in"]
    PUBLISHES_TO = ["work/out"]

    async def process(self, message):
        return None


# --- 1. a cancelled stop() must not abandon the teardown --------------------


async def test_cancelling_stop_does_not_abandon_the_teardown():
    entered, release = asyncio.Event(), asyncio.Event()

    class N(Worker):
        STOP_GRACE = 0.05
        closed = False

        async def process(self, message):
            entered.set()
            await release.wait()

        async def on_stop(self):
            self.closed = True

    bus = MessageBus()
    node = N(bus)
    await node.start()
    await bus.start()
    await bus.publish(Message("work/in", {}))
    await entered.wait()

    stopping = asyncio.create_task(node.stop())
    await asyncio.sleep(0)                  # stop is waiting for the work in hand
    stopping.cancel()
    with suppress(asyncio.CancelledError):
        await stopping
    await node.stop()                       # joins the teardown already under way

    assert node.state is NodeState.STOPPED
    assert node.closed is True
    assert node.stats.in_flight == 0
    release.set()
    await bus.drain()
    await bus.stop()


async def test_a_start_after_a_cancelled_stop_waits_for_the_teardown():
    release = asyncio.Event()

    class N(Worker):
        closed = 0

        async def on_stop(self):
            await release.wait()
            self.closed += 1

    node = N(MessageBus())
    await node.start()
    stopping = asyncio.create_task(node.stop())
    await asyncio.sleep(0.01)               # inside on_stop
    stopping.cancel()
    with suppress(asyncio.CancelledError):
        await stopping
    starting = asyncio.create_task(node.start())
    await asyncio.sleep(0.01)
    assert not starting.done()              # never starts on top of a running teardown
    release.set()
    await starting

    assert node.closed == 1 and node.state is NodeState.RUNNING
    await node.stop()


# --- 2. an automatic restart must not undo an owner's stop -----------------


async def test_a_queued_automatic_restart_does_not_resurrect_a_stopped_node():
    entered, release = asyncio.Event(), asyncio.Event()

    class N(Worker):
        starts = 0

        async def on_start(self):
            self.starts += 1

        async def on_stop(self):
            entered.set()
            await release.wait()

    node = N(MessageBus())
    supervisor = LoopSupervisor(initial_backoff=0)
    supervisor.register(node)
    await node.start()

    failing = asyncio.create_task(node.fail("broken"))
    await entered.wait()
    stopping = asyncio.create_task(node.stop())
    await asyncio.sleep(0)                  # the owner is waiting for the cleanup

    await supervisor.check_once()           # schedules the restart
    await supervisor.check_once()           # launches it, behind the owner's stop
    release.set()
    await failing
    await stopping
    for _ in range(5):
        await asyncio.sleep(0)
    await supervisor.check_once()

    assert node.state is NodeState.STOPPED
    assert node.starts == 1
    assert supervisor.get_node_health("worker").health is NodeHealth.STOPPED
    await supervisor.stop()


# --- 3. the publication fence covers tasks started by on_start -------------


async def test_a_task_started_by_on_start_cannot_publish_into_a_later_lifetime():
    release = asyncio.Event()
    old_tasks = []

    class N(Worker):
        async def on_start(self):
            if not old_tasks:
                old_tasks.append(asyncio.create_task(self.old_work()))

        async def old_work(self):
            await release.wait()
            return await self.publish(Message("work/out", {"old": True}))

    node = N(MessageBus())
    await node.start()
    await node.stop()
    await node.start()
    release.set()

    with pytest.raises(NodeStateError):
        await old_tasks[0]
    await node.stop()


async def test_a_task_from_a_failed_start_cannot_publish_into_the_next_lifetime():
    release = asyncio.Event()
    leftovers = []

    class N(Worker):
        attempts = 0

        async def on_start(self):
            self.attempts += 1
            if self.attempts == 1:
                leftovers.append(asyncio.create_task(self.late()))
                raise ConnectionError("not yet")

        async def late(self):
            await release.wait()
            return await self.publish(Message("work/out", {}))

    node = N(MessageBus())
    with pytest.raises(ConnectionError):
        await node.start()
    await node.start()
    release.set()

    with pytest.raises(NodeStateError):
        await leftovers[0]
    await node.stop()


# --- 4. an explicit replay never puts older state after newer -------------


@pytest.mark.parametrize("ttl", [0, None])
async def test_an_explicit_replay_is_never_followed_by_an_older_value(ttl):
    bus = MessageBus()
    seen = []

    async def handler(message):
        seen.append(message.payload["v"])

    subscription = bus.subscribe("state/x", handler)
    await bus.publish(Message("state/x", {"v": 1}), retain=True)
    await bus.publish(Message("state/x", {"v": 2}, ttl_seconds=ttl), retain=True)
    await bus.replay_retained(subscription)

    await bus.start()
    await bus.drain()
    await bus.stop()

    assert seen == [2]


async def test_an_explicit_replay_leaves_other_topics_alone():
    bus = MessageBus()
    seen = []

    async def handler(message):
        seen.append((message.topic, message.payload["v"]))

    subscription = bus.subscribe("state/*", handler)
    await bus.publish(Message("state/x", {"v": 1}), retain=True)
    await bus.publish(Message("state/event", {"v": 9}))      # not retained
    await bus.replay_retained(subscription)

    await bus.start()
    await bus.drain()
    await bus.stop()

    assert seen == [("state/x", 1), ("state/event", 9)]


async def test_pending_replays_do_not_pile_up_for_subscriptions_that_are_gone():
    bus = MessageBus(max_queue_size=1)
    await bus.publish(Message("state/x", {"v": 1}), retain=True)

    async def handler(message):
        pass

    for _ in range(100):
        bus.unsubscribe(await bus.subscribe_with_retained("state/x", handler))
    kept = await bus.subscribe_with_retained("state/x", handler)
    await bus.replay_retained(kept)
    await bus.replay_retained(kept)

    assert bus.stats()["subscriptions"] == 1
    assert bus.stats()["replays_pending"] == 1


# --- 5. a sampler that dies is a failure, not a quiet healthy node ---------


async def test_a_sampler_cancelled_unexpectedly_fails_the_node():
    called = asyncio.Event()

    class N(SensorNode):
        NAME = "sensor"
        SAMPLE_INTERVAL = 0.01

        async def sample(self):
            called.set()
            raise asyncio.CancelledError()

    node = N(MessageBus())
    supervisor = LoopSupervisor()
    supervisor.register(node)
    await node.start()
    await called.wait()
    await eventually(lambda: node.state is NodeState.FAILED)
    await supervisor.check_once()

    assert node.stats.errors >= 1
    assert "cancel" in node.stats.last_error
    assert supervisor.get_node_health("sensor").health is NodeHealth.CRASHED
    await supervisor.stop()
    await node.stop()


# --- small findings in the same code ---------------------------------------


async def test_a_response_returned_after_the_stop_grace_is_not_published():
    class Late(Worker):
        STOP_GRACE = 0.02
        CANCEL_GRACE = 1.0

        async def process(self, message):
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                pass                                 # ignores it, and answers anyway
            return Message("work/out", {"late": True})

    bus = MessageBus()
    out = []

    async def record(message):
        out.append(message)

    bus.subscribe("work/out", record)
    node = Late(bus)
    await bus.start()
    await node.start()
    await bus.publish(Message("work/in", {}))
    await eventually(lambda: node.stats.in_flight == 1)
    await node.stop()
    await bus.drain()
    await bus.stop()

    assert out == []


async def test_a_handler_error_is_counted_even_when_the_bus_stops_mid_delivery():
    release = asyncio.Event()

    async def fails(message):
        raise RuntimeError("bad")

    async def blocks(message):
        await release.wait()

    bus = MessageBus(shutdown_grace=0.01)
    bus.subscribe("work/in", fails, name="fails")
    bus.subscribe("work/in", blocks, name="blocks")
    await bus.start()
    await bus.publish(Message("work/in", {}))
    await asyncio.sleep(0.01)
    await bus.stop()

    assert bus.stats()["handler_errors"] == 1


async def test_two_draining_stops_at_once_both_return():
    release = asyncio.Event()

    async def held(message):
        await release.wait()

    bus = MessageBus()
    bus.subscribe("work/in", held)
    await bus.start()
    await bus.publish(Message("work/in", {}))
    await asyncio.sleep(0.01)
    first = asyncio.create_task(bus.stop(drain=True))
    second = asyncio.create_task(bus.stop(drain=True))
    await asyncio.sleep(0.01)
    release.set()
    await asyncio.gather(first, second)

    assert not bus.running


async def test_unregistering_a_node_does_not_orphan_its_restart(clock):
    gate = asyncio.Event()

    class Hangs(Worker):
        tries = 0

        async def on_start(self):
            self.tries += 1
            if self.tries > 1:
                await gate.wait()

    node = Hangs(MessageBus())
    supervisor = LoopSupervisor(clock=clock)
    supervisor.register(node)
    await node.start()
    await node.fail("down")
    await supervisor.check_once()
    clock.advance(2)
    await supervisor.check_once()           # the restart is now hanging in on_start
    supervisor.unregister("worker")
    await supervisor.stop()                 # owns it still, and cancels it

    assert node.state is NodeState.FAILED
    gate.set()


async def test_the_retained_health_follows_a_budget_recovery_without_a_spend(clock):
    bus = MessageBus()
    budget = ResourceBudget(clock=clock)
    supervisor = LoopSupervisor(bus=bus, budget=budget, clock=clock)
    budget.register("loop", quota=10, window_seconds=60)
    await supervisor.record_usage("loop", 10)
    assert bus.get_retained(supervisor.TOPIC_HEALTH).payload["healthy"] is False

    clock.advance(61)
    await supervisor.check_once()

    assert supervisor.get_system_health()["healthy"] is True
    assert bus.get_retained(supervisor.TOPIC_HEALTH).payload["healthy"] is True


def test_a_sensor_refuses_a_nan_interval():
    class N(SensorNode):
        NAME = "sensor"

    with pytest.raises(ValueError):
        N(MessageBus(), sample_interval=float("nan"))


async def test_an_ordinary_subscriber_never_gets_history_still_queued_when_it_subscribed():
    # The first suite's version drained the bus before subscribing, so it could
    # not tell the subscription boundary from an empty queue.
    bus = MessageBus()
    await bus.publish(Message("chat/input", {"n": 1}))      # queued, not yet dispatched
    late = []

    async def record(message):
        late.append(message.payload["n"])

    bus.subscribe("chat/input", record)
    await bus.publish(Message("chat/input", {"n": 2}))
    await bus.start()
    await bus.drain()
    await bus.stop()

    assert late == [2]
