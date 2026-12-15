"""The sixth review (a re-check of a0fead6): everything but the registry.

The registry's findings have a file of their own, test_registry_lifetimes.py.
Each test here names the finding it reproduces; each failed before its fix.
"""

import asyncio
import sys

import pytest

from cogbus import (
    BudgetState,
    FrameworkError,
    LoopNode,
    LoopSupervisor,
    Message,
    MessageBus,
    NodeState,
    ResourceBudget,
)

from helpers import leftover_tasks


class Worker(LoopNode):
    NAME = "worker"
    SUBSCRIBES_TO = ["work/in"]

    async def process(self, message):
        return None


async def turns(count=30):
    for _ in range(count):
        await asyncio.sleep(0)


# --- P2: the undo of a timed-out restart had no deadline ----------------------


async def test_the_undo_of_a_timed_out_restart_gets_a_deadline_of_its_own(clock):
    # A supervised restart's on_start catches the deadline's cancellation and
    # returns; subscribing then fails, so the framework starts on_stop to undo
    # the start, and on_stop hangs. The old deadline had been spent on on_start
    # and never reached the undo: the errand never ended, and nothing could
    # restart the node again.
    starts, cancels, release = [], {"on_start": 0, "on_stop": 0}, asyncio.Event()
    refuse = []

    class N(Worker):
        async def on_start(self):
            starts.append(1)
            if len(starts) == 2:                # the supervisor's restart
                try:
                    await asyncio.sleep(3600)
                except asyncio.CancelledError:
                    cancels["on_start"] += 1    # and carries on regardless

        async def on_stop(self):
            if len(starts) == 2:
                try:
                    await release.wait()        # the undo hangs
                except asyncio.CancelledError:
                    cancels["on_stop"] += 1
                    raise

    bus = MessageBus()
    real_subscribe = bus.subscribe

    def subscribe(*args, **kwargs):
        if refuse:
            raise RuntimeError("no room for another subscription")
        return real_subscribe(*args, **kwargs)

    bus.subscribe = subscribe
    node = N(bus)
    supervisor = LoopSupervisor(clock=clock, initial_backoff=0, lifecycle_timeout=1)
    supervisor.register(node)
    await node.start()
    await node.fail("down")
    refuse.append(True)

    await supervisor.check_once()               # sees the crash
    await supervisor.check_once()               # launches the restart
    assert node.state is NodeState.STARTING
    # Past on_start's deadline; then the undo begins (a new phase, timed from
    # here); then past the undo's own deadline. The old code waited for ever
    # from this point (the review advanced 4, 10 and 100 seconds more).
    for seconds in (2, 2, 2):
        clock.advance(seconds)
        await supervisor.check_once()
        await turns()

    assert cancels == {"on_start": 1, "on_stop": 1}, "each hook gets one cancellation, at its deadline"
    assert node.state is NodeState.FAILED
    assert supervisor.get_node_health("worker").failed_restarts == 1

    refuse.clear()                              # and recovery is not blocked
    for _ in range(3):
        clock.advance(1)
        await supervisor.check_once()
        await turns()
    assert node.running
    assert len(starts) == 3
    await supervisor.stop()
    await node.stop()
    assert leftover_tasks() == []


# --- P2: retained-replay floors pinned by unrelated traffic -------------------


async def test_floors_are_let_go_per_topic_however_long_an_unrelated_message_waits():
    # One low-priority message stays queued, because high-priority traffic
    # never stops. Two hundred state topics are published, replayed and
    # cleared meanwhile. The old reclamation asked about the oldest queued
    # message on the whole bus, which was that low one: two hundred floors.
    bus = MessageBus(max_queue_size=4)
    seen, live = asyncio.Event(), asyncio.Event()

    async def keep_busy(message):
        await bus.publish(Message("busy/high", {}, priority="high"))

    async def watcher(message):
        seen.set()

    async def counter(message):
        live.set()          # no replay for this one, so the live message reaches it

    bus.subscribe("busy/high", keep_busy)
    subscription = bus.subscribe("state/*", watcher)
    bus.subscribe("state/*", counter)
    await bus.publish(Message("quiet/low", {}, priority="low"))     # waits behind everything
    await bus.publish(Message("busy/high", {}, priority="high"))
    await bus.start()
    for n in range(200):
        seen.clear()
        live.clear()
        topic = f"state/t{n}"
        assert await bus.publish(Message(topic, {}, priority="high"), retain=True)
        await bus.replay_retained(subscription)
        await asyncio.wait_for(seen.wait(), 2)          # the replay has arrived
        await asyncio.wait_for(live.wait(), 2)          # and the live message has left the queue
        bus.clear_retained(topic)
    floors = sum(len(f) for f in bus._floors.values())
    low_waiting = bus.stats()["queue_depth"]["low"]
    await bus.stop()

    assert low_waiting == 1, "the low message must still be waiting, or this tests nothing"
    assert floors <= 1, f"{floors} floors kept for topics with nothing left queued"


# --- P3: a concurrent budget report announced one transition twice ------------


async def test_each_budget_transition_is_announced_once_when_reports_overlap(clock):
    events, release = [], asyncio.Event()

    async def sink(event):
        events.append((event["event"], event["prior_state"], event["state"]))
        if event["event"] == "window_rolled":
            await release.wait()            # a slow sink, mid-announcement

    budget = ResourceBudget(default_quota=10, on_event=sink, clock=clock)
    budget.register("loop", window_seconds=60)
    await budget.record_usage("loop", 10)   # exhausted
    events.clear()
    clock.advance(61)                       # the window rolls on the next report

    first = asyncio.create_task(budget.record_usage("loop", 0))
    await turns()
    second = await budget.record_usage("loop", 10)
    release.set()
    await first

    assert second is BudgetState.SUSPENDED
    assert events == [
        ("window_rolled", "suspended", "normal"),
        ("exhausted", "normal", "suspended"),
    ], events
    assert budget.snapshot()["loop"]["spent"] == 10


# --- P2: eager task execution broke the framework's one-step boundaries --------
#
# Not supported in 0.1.0, and refused loudly (see README, "Known limitations").
# Under an eager task factory, create_task runs the new task's first steps
# before it returns, so user code (on_start, on_stop, a handler) runs in the
# middle of a framework function that assumed nothing else could. The review
# showed two of the results: check_once crashing ("dictionary changed size
# during iteration") and a bus.stop() from a handler that left the bus running.

eager_needed = pytest.mark.skipif(
    sys.version_info < (3, 12), reason="eager task factories arrived in Python 3.12"
)


@eager_needed
@pytest.mark.parametrize("factory", ["eager_task_factory", "create_eager_task_factory"])
async def test_an_eager_task_factory_is_refused_loudly_everywhere_work_begins(factory):
    loop = asyncio.get_running_loop()
    if factory == "eager_task_factory":
        loop.set_task_factory(asyncio.eager_task_factory)
    else:
        loop.set_task_factory(asyncio.create_eager_task_factory(asyncio.Task))
    try:
        bus = MessageBus()
        node = Worker(bus)
        supervisor = LoopSupervisor()
        supervisor.register(node)
        with pytest.raises(FrameworkError, match="eager"):
            await bus.start()
        with pytest.raises(FrameworkError, match="eager"):
            await node.start()
        with pytest.raises(FrameworkError, match="eager"):
            await supervisor.check_once()
        with pytest.raises(FrameworkError, match="eager"):
            await supervisor.start()
        assert not bus.running and not supervisor.running
        assert node.state is NodeState.CREATED
    finally:
        loop.set_task_factory(None)


@eager_needed
async def test_a_task_factory_that_is_not_eager_is_fine():
    loop = asyncio.get_running_loop()
    made = []

    def factory(loop, coro, **options):
        made.append(True)
        return asyncio.Task(coro, loop=loop, **options)

    loop.set_task_factory(factory)
    try:
        bus = MessageBus()
        node = Worker(bus)
        await bus.start()
        await node.start()
        await bus.publish(Message("work/in", {}))
        await bus.drain()
        await node.stop()
        await bus.stop()
        assert node.stats.processed == 1 and made
    finally:
        loop.set_task_factory(None)
