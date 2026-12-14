"""The third independent review: cleanup and cancellation.

Each test is the reviewer's reproduction, turned into an assertion of the
contract it broke, and each failed before it passed. Several assert that a
cleanup action actually completed (or was actually cancelled), because a task
that has merely disappeared proves nothing about the resource it held.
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
    NodeStateError,
    SensorNode,
)

from helpers import eventually, leftover_tasks


class Worker(LoopNode):
    NAME = "worker"
    PUBLISHES_TO = ["work/out"]

    async def process(self, message):
        return None


# --- A. a bus shutdown cancels each handler once and lets it clean up -------


async def test_bus_stop_lets_a_cancelled_handler_finish_its_async_cleanup():
    entered, cleaning, release = asyncio.Event(), asyncio.Event(), asyncio.Event()
    closed = []

    async def handler(message):
        try:
            entered.set()
            await asyncio.Event().wait()
        finally:
            cleaning.set()
            await release.wait()            # an ordinary asynchronous close
            closed.append(True)

    bus = MessageBus(shutdown_grace=1)
    bus.subscribe("work/in", handler)
    await bus.start()
    await bus.publish(Message("work/in"))
    await entered.wait()

    stopping = asyncio.create_task(bus.stop())
    await cleaning.wait()
    await asyncio.sleep(0.01)
    release.set()                           # well inside shutdown_grace
    await stopping

    assert closed == [True]
    assert bus.stats()["late_handlers"] == 0


# --- B. the supervisor's deadline reaches the teardown itself ---------------


async def test_the_supervisor_deadline_cancels_a_hanging_teardown_and_shutdown_completes():
    entered, release = asyncio.Event(), asyncio.Event()
    cancelled = []
    now = [0.0]

    class N(Worker):
        async def on_stop(self):
            entered.set()
            try:
                await release.wait()
            except asyncio.CancelledError:
                cancelled.append(True)
                raise

    node = N(MessageBus())
    supervisor = LoopSupervisor(clock=lambda: now[0], lifecycle_timeout=1)
    supervisor.register(node, circuit_threshold=1)
    await node.start()
    supervisor.record_error("worker", "bad")

    await supervisor.check_once()           # opens the circuit, takes the node down
    await entered.wait()
    now[0] = 2
    await supervisor.check_once()           # past the deadline
    await supervisor.stop()

    await asyncio.wait_for(node.stop(), timeout=2)   # does not wait for ever
    assert cancelled == [True]              # the hook itself was told
    assert node.state is NodeState.STOPPED
    assert "on_stop" in node.stats.last_error
    assert leftover_tasks() == []


# --- C. on_stop belongs to the lifetime it closes ----------------------------


async def test_on_stop_and_its_tasks_cannot_publish_after_the_lifetime_ends():
    release = asyncio.Event()
    jobs, immediate = [], []

    class N(Worker):
        async def on_stop(self):
            try:
                immediate.append(await self.publish(Message("work/out")))
            except NodeStateError as exc:
                immediate.append(exc)
            if not jobs:
                jobs.append(asyncio.create_task(self.late()))

        async def late(self):
            await release.wait()
            return await self.publish(Message("work/out"))

    node = N(MessageBus())
    await node.start()
    await node.stop()
    await node.start()
    release.set()

    assert isinstance(immediate[0], NodeStateError)
    with pytest.raises(NodeStateError):
        await jobs[0]
    await node.stop()


async def test_on_stop_after_a_failed_start_cannot_publish_into_the_next_lifetime():
    release = asyncio.Event()
    jobs = []

    class N(Worker):
        SUBSCRIBES_TO = ["work/in", "work/more"]
        attempts = 0

        async def on_stop(self):
            if not jobs:
                jobs.append(asyncio.create_task(self.late()))

        async def late(self):
            await release.wait()
            return await self.publish(Message("work/out"))

    bus = MessageBus()
    node = N(bus)
    real_subscribe, calls = bus.subscribe, []

    def second_subscribe_fails(*args, **kwargs):
        calls.append(args)
        if len(calls) == 2:
            raise RuntimeError("refused")
        return real_subscribe(*args, **kwargs)

    bus.subscribe = second_subscribe_fails
    with pytest.raises(RuntimeError):
        await node.start()                  # rolls back, running on_stop
    bus.subscribe = real_subscribe
    await node.start()
    release.set()

    with pytest.raises(NodeStateError):
        await jobs[0]
    await node.stop()


# --- D. a sampler cancelled anywhere fails the node --------------------------


@pytest.mark.parametrize("where", ["between_samples", "inside_sample"])
async def test_a_sampler_cancelled_from_outside_fails_the_node(where):
    sampled, hold = asyncio.Event(), asyncio.Event()

    class N(SensorNode):
        NAME = "sensor"
        SAMPLE_INTERVAL = 100

        async def sample(self):
            sampled.set()
            if where == "inside_sample":
                await hold.wait()

    node = N(MessageBus())
    supervisor = LoopSupervisor()
    supervisor.register(node)
    await node.start()
    await sampled.wait()
    await asyncio.sleep(0)
    node._sampler.cancel()
    await asyncio.gather(node._sampler, return_exceptions=True)
    await eventually(lambda: node.state is NodeState.FAILED)
    await supervisor.check_once()

    assert node.stats.errors >= 1
    assert supervisor.get_node_health("sensor").health is NodeHealth.CRASHED
    await supervisor.stop()
    await node.stop()


# --- small findings in the same code ------------------------------------------


async def test_a_stop_that_joins_a_failing_teardown_hears_the_failure():
    entered, release = asyncio.Event(), asyncio.Event()

    class N(Worker):
        async def on_stop(self):
            entered.set()
            await release.wait()
            raise OSError("close failed")

    node = N(MessageBus())
    await node.start()
    first = asyncio.create_task(node.stop())
    await entered.wait()
    first.cancel()
    with pytest.raises(asyncio.CancelledError):
        await first
    second = asyncio.create_task(node.stop())
    await asyncio.sleep(0.01)
    release.set()

    with pytest.raises(OSError, match="close failed"):
        await second
    assert node.state is NodeState.STOPPED
    await node.stop()                       # a later stop does not raise it again


async def test_unregistering_a_finished_restart_keeps_its_error(clock, caplog):
    gate = asyncio.Event()

    class N(Worker):
        tries = 0

        async def on_start(self):
            self.tries += 1
            if self.tries > 1:
                await gate.wait()
                raise ConnectionError("still down")

    node = N(MessageBus())
    supervisor = LoopSupervisor(clock=clock)
    supervisor.register(node)
    await node.start()
    await node.fail("down")
    await supervisor.check_once()
    clock.advance(2)
    await supervisor.check_once()           # the restart waits in on_start
    gate.set()
    await asyncio.sleep(0.01)               # ...and fails, before the next pass
    supervisor.unregister("worker")         # must not drop that error unseen

    assert "still down" in caplog.text
    await supervisor.stop()


async def test_replay_floors_do_not_accumulate_for_cleared_topics():
    bus = MessageBus()
    subscription = bus.subscribe("state/*", lambda m: asyncio.sleep(0))
    await bus.start()
    for n in range(50):
        topic = f"state/t{n}"
        await bus.publish(Message(topic, {}), retain=True)
        await bus.replay_retained(subscription)
        await bus.drain()
        bus.clear_retained(topic)
    await bus.stop()

    assert sum(len(f) for f in bus._floors.values()) == 0


@pytest.mark.parametrize("size", [float("nan"), float("inf"), 2.5, True, 0])
def test_queue_capacity_must_be_a_positive_whole_number(size):
    with pytest.raises(ValueError):
        MessageBus(max_queue_size=size)


async def test_a_node_cannot_be_swapped_under_a_running_lifecycle_call(clock):
    gate = asyncio.Event()

    class N(Worker):
        tries = 0

        async def on_start(self):
            self.tries += 1
            if self.tries > 1:
                await gate.wait()

    first = N(MessageBus())
    supervisor = LoopSupervisor(clock=clock)
    supervisor.register(first)
    await first.start()
    await first.fail("down")
    await supervisor.check_once()
    clock.advance(2)
    await supervisor.check_once()           # first's restart is in progress

    with pytest.raises(ValueError, match="in progress"):
        supervisor.register(N(MessageBus()))
    gate.set()
    await asyncio.sleep(0.01)
    await supervisor.stop()
    await first.stop()
