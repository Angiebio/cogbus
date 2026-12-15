"""The fourth independent review: who owns cancellation and cleanup.

The three findings had one cause, so they have one rule (docs/DESIGN-NOTES.md,
section 5b): a task is cancelled at most once, by whoever gets there first, and
every later owner waits for it instead of cancelling again; and code can act
only within the lifetime it was started in. Each test below is a reviewer's
reproduction, and each checks that a cleanup actually completed, because a
task that has merely finished proves nothing.
"""

import asyncio

import pytest

from cogbus import LoopNode, LoopSupervisor, Message, MessageBus, NodeState, NodeStateError

from helpers import eventually


class Worker(LoopNode):
    NAME = "worker"

    async def process(self, message):
        return None


# --- A. work from an ended lifetime cannot change the node's lifecycle -------


async def test_work_from_an_ended_lifetime_cannot_fail_the_restarted_node():
    release = asyncio.Event()
    jobs = []

    class N(Worker):
        async def on_start(self):
            if not jobs:
                jobs.append(asyncio.create_task(self.background()))

        async def background(self):
            await release.wait()
            await self.fail("old connection failed")

    node = N(MessageBus())
    await node.start()
    await node.stop()
    await node.start()
    release.set()

    with pytest.raises(NodeStateError):
        await jobs[0]
    assert node.state is NodeState.RUNNING          # the new lifetime is untouched
    await node.stop()


@pytest.mark.parametrize("action", ["stop", "start"])
async def test_work_from_an_ended_lifetime_cannot_stop_or_start_the_node(action):
    release = asyncio.Event()
    jobs = []

    class N(Worker):
        async def on_start(self):
            if not jobs:
                jobs.append(asyncio.create_task(self.background()))

        async def background(self):
            await release.wait()
            await getattr(self, action)()

    node = N(MessageBus())
    await node.start()
    await node.stop()
    if action == "stop":
        await node.start()                          # the old task would stop this one
    release.set()

    with pytest.raises(NodeStateError):
        await jobs[0]
    assert node.state is (NodeState.RUNNING if action == "stop" else NodeState.STOPPED)
    if action == "stop":
        await node.stop()


# --- B. a task already cancelled is waited for, never cancelled again --------


async def test_node_stop_does_not_cancel_again_a_handler_the_bus_timed_out():
    cleaning, release = asyncio.Event(), asyncio.Event()
    closed = []

    class N(Worker):
        SUBSCRIBES_TO = ["work/in"]
        STOP_GRACE = 0.01

        async def process(self, message):
            try:
                await asyncio.Event().wait()
            finally:
                cleaning.set()
                await release.wait()
                closed.append(True)

    bus = MessageBus(handler_timeout=0.01)
    node = N(bus)
    await bus.start()
    await node.start()
    await bus.publish(Message("work/in"))
    await cleaning.wait()                           # first cancellation: the bus deadline

    stopping = asyncio.create_task(node.stop())
    await asyncio.sleep(0.03)                       # past STOP_GRACE, inside CANCEL_GRACE
    release.set()
    await stopping
    await bus.drain()
    await bus.stop()

    assert closed == [True]
    assert node.stats.in_flight == 0


async def test_the_bus_deadline_does_not_cancel_again_a_handler_its_node_cancelled():
    cleaning, release = asyncio.Event(), asyncio.Event()
    closed = []

    class N(Worker):
        SUBSCRIBES_TO = ["work/in"]
        STOP_GRACE = 0.0
        CANCEL_GRACE = 1.0

        async def process(self, message):
            try:
                await asyncio.Event().wait()
            finally:
                cleaning.set()
                await release.wait()
                closed.append(True)

    bus = MessageBus(handler_timeout=0.05)
    node = N(bus)
    await bus.start()
    await node.start()
    await bus.publish(Message("work/in"))
    await eventually(lambda: node.stats.in_flight == 1)

    stopping = asyncio.create_task(node.stop())     # first cancellation: the node
    await cleaning.wait()
    await asyncio.sleep(0.1)                        # the bus deadline passes meanwhile
    release.set()
    await stopping
    await bus.drain()
    await bus.stop()

    assert closed == [True]


# --- C. the supervisor's stop waits for the cleanup its deadline began ------


async def test_supervisor_stop_does_not_interrupt_cleanup_its_deadline_started():
    cleaning, release = asyncio.Event(), asyncio.Event()
    closed, now = [], [0.0]

    class N(Worker):
        attempts = 0

        async def on_start(self):
            self.attempts += 1
            if self.attempts > 1:
                try:
                    await asyncio.Event().wait()
                finally:
                    cleaning.set()
                    await release.wait()
                    closed.append(True)

    node = N(MessageBus())
    supervisor = LoopSupervisor(initial_backoff=0, lifecycle_timeout=1, clock=lambda: now[0])
    supervisor.register(node)
    await node.start()
    await node.fail("down")
    await supervisor.check_once()                   # schedule
    await supervisor.check_once()                   # launch the restart

    now[0] = 2
    await supervisor.check_once()                   # the deadline cancels it, once
    await cleaning.wait()

    stopping = asyncio.create_task(supervisor.stop())
    await asyncio.sleep(0.01)
    release.set()                                   # within the stop's wait
    await stopping

    assert closed == [True]
    await node.stop()


# --- the smaller findings in the same place ---------------------------------


async def test_a_stop_waiting_on_the_lock_hears_how_the_teardown_ended():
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
    second = asyncio.create_task(node.stop())       # waits on the lifecycle lock
    await asyncio.sleep(0.01)
    release.set()

    results = await asyncio.gather(first, second, return_exceptions=True)
    assert all(isinstance(r, OSError) for r in results)
    await node.stop()                               # a later, independent stop is quiet


async def test_supervisor_stop_reports_a_restart_that_failed_since_the_last_pass(clock, caplog):
    gate = asyncio.Event()

    class N(Worker):
        tries = 0

        async def on_start(self):
            self.tries += 1
            if self.tries > 1:
                await gate.wait()
                raise ConnectionError("still down at shutdown")

    node = N(MessageBus())
    supervisor = LoopSupervisor(clock=clock)
    supervisor.register(node)
    await node.start()
    await node.fail("down")
    await supervisor.check_once()
    clock.advance(2)
    await supervisor.check_once()                   # the restart waits in on_start
    gate.set()
    await asyncio.sleep(0.01)                       # ...and fails before the next pass
    await supervisor.stop()

    assert "still down at shutdown" in caplog.text


async def test_replay_floors_are_reclaimed_while_other_traffic_keeps_flowing():
    # Deterministic since the sixth review: it used to assume that the other
    # queues drained between one replay and the next, which held on 3.13 and
    # not on 3.11 or 3.12. Now each step waits, on events, for the replay, for
    # the live message to leave the queue, and for one more tick after it.
    bus = MessageBus()
    seen, live, ticks = asyncio.Event(), asyncio.Event(), []

    async def ticker(message):
        ticks.append(True)
        await bus.publish(Message("tick/low", {}, priority="low"))   # always one queued

    async def watcher(message):
        seen.set()

    async def counter(message):
        live.set()

    bus.subscribe("tick/low", ticker)
    subscription = bus.subscribe("state/*", watcher)
    bus.subscribe("state/*", counter)
    await bus.start()
    await bus.publish(Message("tick/low", {}, priority="low"))
    for n in range(50):
        seen.clear()
        live.clear()
        topic = f"state/t{n}"
        await bus.publish(Message(topic, {}), retain=True)
        await bus.replay_retained(subscription)
        await asyncio.wait_for(seen.wait(), 2)
        await asyncio.wait_for(live.wait(), 2)
        before = len(ticks)
        await eventually(lambda: len(ticks) > before)   # the bus is busy, never idle
        bus.clear_retained(topic)
    floors = sum(len(f) for f in bus._floors.values())
    await bus.stop()

    assert floors <= 1
