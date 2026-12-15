"""Lifetimes: a lifecycle call acts on the lifetime it was made about, or not at all.

Most of these were one mistake in different clothes. A decision is made, the
code waits, the world changes, and the old decision is used anyway: a restart
that outlived its reason, a start from a life already over, a stop forgotten
because its caller gave up waiting. docs/DESIGN-NOTES.md, section 5b, has the
rule; tests/interleavings.py goes looking for the cases nobody thought of.
"""

import asyncio
from contextlib import suppress

import pytest

from cogbus import (
    LoopNode,
    LoopSupervisor,
    Message,
    MessageBus,
    NodeState,
    NodeStateError,
)

from helpers import eventually, leftover_tasks


class Worker(LoopNode):
    NAME = "worker"
    SUBSCRIBES_TO = ["work/in"]
    PUBLISHES_TO = ["work/out"]

    async def process(self, message):
        return None


async def turns(count=30):
    """Let everything that is ready run, without any real time passing."""
    for _ in range(count):
        await asyncio.sleep(0)


# --- a restart that is out of date ------------------------------------------


async def test_an_outdated_restart_never_cancels_the_owners_own_stop(clock):
    # The fifth review's reproduction: the node fails; the owner restarts it and
    # then stops it; a supervisor restart queued behind both reaches its deadline
    # while the owner's on_stop is in an ordinary, slow, asynchronous close.
    first_close, release = asyncio.Event(), asyncio.Event()
    finish = asyncio.Event()
    opened, closed = [], []

    class N(Worker):
        async def on_start(self):
            opened.append(True)

        async def on_stop(self):
            if not first_close.is_set():
                first_close.set()
                await release.wait()            # the failed life is slow to close
            else:
                await finish.wait()             # and so is the owner's
            closed.append(True)

    node = N(MessageBus())
    supervisor = LoopSupervisor(clock=clock, initial_backoff=0, lifecycle_timeout=1)
    supervisor.register(node)
    await node.start()
    failing = asyncio.create_task(node.fail("down"))
    await first_close.wait()

    starting = asyncio.create_task(node.start())        # the owner restarts it...
    await turns()
    stopping = asyncio.create_task(node.stop())         # ...and then stops it
    await supervisor.check_once()                       # meanwhile: schedule a restart
    await supervisor.check_once()                       # and launch it, last in line
    release.set()
    await failing
    await turns()

    clock.advance(2)                                    # past lifecycle_timeout
    await supervisor.check_once()
    await turns()
    finish.set()
    await starting
    await stopping                                      # raised CancelledError before

    assert node.state is NodeState.STOPPED
    assert len(closed) == len(opened)                   # every close that began, finished
    assert supervisor.get_node_health("worker").failed_restarts == 0    # not its failure
    await supervisor.stop()
    assert leftover_tasks() == []


async def test_a_deadline_leaves_alone_a_cleanup_the_owner_has_taken_over(clock):
    closing, finish = asyncio.Event(), asyncio.Event()
    closed = []

    class N(Worker):
        async def on_stop(self):
            closing.set()
            await finish.wait()
            closed.append(True)

    node = N(MessageBus())
    supervisor = LoopSupervisor(clock=clock, lifecycle_timeout=1)
    supervisor.register(node, circuit_threshold=1)
    await node.start()
    supervisor.record_error("worker", "bad")
    await supervisor.check_once()                       # takes the node off the bus
    await closing.wait()
    stopping = asyncio.create_task(node.stop())         # now its owner wants it stopped
    await turns()
    clock.advance(2)
    await supervisor.check_once()                       # the take-down is overdue
    await turns()
    assert not stopping.done()
    finish.set()
    await stopping

    assert closed == [True]
    assert node.state is NodeState.STOPPED
    await supervisor.stop()


# --- a start from a life that is over ---------------------------------------


async def test_work_from_an_ending_life_cannot_start_the_node_again():
    started, release, call = [], asyncio.Event(), asyncio.Event()
    busy, jobs = asyncio.Event(), []

    class N(Worker):
        async def on_start(self):
            started.append(True)
            jobs.append(asyncio.create_task(self.background()))

        async def background(self):
            await call.wait()
            await self.start()

        async def process(self, message):
            busy.set()
            await release.wait()

    bus = MessageBus()
    node = N(bus)
    await bus.start()
    await node.start()
    await bus.publish(Message("work/in"))
    await busy.wait()

    stopping = asyncio.create_task(node.stop())         # waits for the handler in hand
    await turns()
    stopping.cancel()                                   # the caller gives up; the stop does not
    with suppress(asyncio.CancelledError):
        await stopping
    call.set()                                          # inside the grace period
    await turns()
    release.set()

    with pytest.raises(NodeStateError):
        await jobs[0]
    await turns()
    assert node.state is NodeState.STOPPED
    assert started == [True]
    await bus.stop()


async def test_a_nodes_own_stop_does_not_overtake_its_owners_start():
    busy, go = asyncio.Event(), asyncio.Event()

    class N(Worker):
        async def process(self, message):
            busy.set()
            await go.wait()
            await self.stop()                           # about a life already being stopped

    bus = MessageBus()
    node = N(bus)
    await bus.start()
    await node.start()
    await bus.publish(Message("work/in"))
    await busy.wait()
    stopping = asyncio.create_task(node.stop())
    await turns()
    starting = asyncio.create_task(node.start())        # the owner's last word
    await turns()
    go.set()
    await stopping
    await starting

    assert node.running
    await node.stop()
    await bus.stop()


async def test_work_started_through_another_node_still_belongs_to_this_one():
    release, jobs = asyncio.Event(), []

    class Child(Worker):
        NAME = "child"

        async def on_start(self):
            jobs.append(asyncio.create_task(self.background()))

        async def background(self):
            await release.wait()
            await parent.fail("my child has died")

    class Parent(Worker):
        NAME = "parent"

        async def on_start(self):
            if not jobs:
                await child.start()

    bus = MessageBus()
    child, parent = Child(bus), Parent(bus)
    await parent.start()
    await parent.stop()
    await parent.start()                                # a new life, which the job is not part of
    release.set()

    with pytest.raises(NodeStateError):
        await jobs[0]
    assert parent.running
    await parent.stop()
    await child.stop()


# --- the owner's last word --------------------------------------------------


async def test_a_stop_is_not_forgotten_when_its_caller_stops_waiting(clock):
    closing, release = asyncio.Event(), asyncio.Event()

    class N(Worker):
        async def on_stop(self):
            closing.set()
            await release.wait()

    node = N(MessageBus())
    supervisor = LoopSupervisor(clock=clock, initial_backoff=0)
    supervisor.register(node)
    await node.start()
    failing = asyncio.create_task(node.fail("down"))
    await closing.wait()
    with pytest.raises(asyncio.TimeoutError):
        await asyncio.wait_for(node.stop(), timeout=0.01)
    release.set()
    await failing
    for _ in range(4):
        await supervisor.check_once()                   # would have restarted it

    assert node.state is NodeState.STOPPED


async def test_a_stop_called_during_on_start_holds_even_if_its_caller_gives_up():
    entered, release, closed = asyncio.Event(), asyncio.Event(), []

    class N(Worker):
        async def on_start(self):
            entered.set()
            await release.wait()

        async def on_stop(self):
            closed.append(True)

    bus = MessageBus()
    node = N(bus)
    starting = asyncio.create_task(node.start())
    await entered.wait()
    with pytest.raises(asyncio.TimeoutError):
        await asyncio.wait_for(node.stop(), timeout=0.01)
    release.set()
    await starting
    await eventually(lambda: node.state is NodeState.STOPPED)

    assert closed == [True]                             # what on_start opened is closed
    assert bus.stats()["subscriptions"] == 0


async def test_a_start_still_waiting_when_stop_is_called_never_begins():
    started, closing, release = [], asyncio.Event(), asyncio.Event()

    class N(Worker):
        async def on_start(self):
            started.append(True)

        async def on_stop(self):
            closing.set()
            await release.wait()

    node = N(MessageBus())
    await node.start()
    first = asyncio.create_task(node.stop())
    await closing.wait()
    starting = asyncio.create_task(node.start())
    await turns()
    last = asyncio.create_task(node.stop())
    await turns()
    release.set()
    await asyncio.gather(first, starting, last)

    assert node.state is NodeState.STOPPED
    assert started == [True]


async def test_a_node_may_decide_in_on_start_not_to_run():
    calls = []

    class N(Worker):
        async def on_start(self):
            calls.append("on_start")
            await self.stop()                           # returns: the node is waiting for us

        async def on_stop(self):
            calls.append("on_stop")

    node = N(MessageBus())
    await asyncio.wait_for(node.start(), timeout=2)     # waited for itself for ever before
    await eventually(lambda: node.state is NodeState.STOPPED)
    assert calls == ["on_start", "on_stop"]


async def test_on_start_cannot_start_its_own_node():
    class N(Worker):
        async def on_start(self):
            await self.start()

    node = N(MessageBus())
    with pytest.raises(NodeStateError, match="own work"):
        await asyncio.wait_for(node.start(), timeout=2)
    assert node.state is NodeState.FAILED


# --- whose cancellation is it? ----------------------------------------------


async def test_fail_does_not_pass_on_a_cancellation_meant_for_the_cleanup(clock):
    closing = asyncio.Event()

    class N(Worker):
        async def on_stop(self):
            closing.set()
            await asyncio.Event().wait()

    node = N(MessageBus())
    supervisor = LoopSupervisor(clock=clock, initial_backoff=0, lifecycle_timeout=1)
    supervisor.register(node)
    await node.start()
    failing = asyncio.create_task(node.fail("down"))
    await closing.wait()
    await supervisor.check_once()
    await supervisor.check_once()                       # the restart waits for the cleanup
    clock.advance(2)
    await supervisor.check_once()                       # which the deadline cancels

    await failing                                       # raised CancelledError before
    await supervisor.stop()
    await node.stop()


async def test_an_on_stop_that_awaits_a_task_it_cancelled_does_not_look_like_our_cancellation():
    class N(Worker):
        async def on_start(self):
            self.job = asyncio.create_task(asyncio.Event().wait())

        async def on_stop(self):
            self.job.cancel()
            await self.job                              # raises CancelledError: a common slip

    node = N(MessageBus())
    await node.start()
    with pytest.raises(NodeStateError, match="nobody cancelled it"):
        await node.stop()
    assert node.state is NodeState.STOPPED


async def test_a_handlers_own_timeout_does_not_swallow_the_nodes_cancellation():
    cleaning = asyncio.Event()

    class N(Worker):
        STOP_GRACE = 0.0
        CANCEL_GRACE = 0.5

        async def process(self, message):
            try:
                async with asyncio.timeout(0.01):
                    try:
                        await asyncio.Event().wait()
                    finally:
                        cleaning.set()                  # its own timeout is unwinding...
                        await asyncio.sleep(0.05)
            except TimeoutError:
                await asyncio.Event().wait()            # ...and it means to carry on

    bus = MessageBus()
    node = N(bus)
    await bus.start()
    await node.start()
    await bus.publish(Message("work/in"))
    await cleaning.wait()
    await node.stop()

    assert node.stats.in_flight == 0
    await bus.stop()
    assert leftover_tasks() == []


# --- what a stopped supervisor leaves behind --------------------------------


@pytest.mark.parametrize("overdue", [True, False])
async def test_supervisor_stop_waits_for_the_cleanup_it_began(clock, overdue):
    closing, closed = asyncio.Event(), []

    class N(Worker):
        async def on_stop(self):
            closing.set()
            try:
                await asyncio.sleep(0.05 if not overdue else 60)
            finally:
                await asyncio.sleep(0.05)               # an ordinary asynchronous close
                closed.append(True)

    node = N(MessageBus())
    supervisor = LoopSupervisor(clock=clock, lifecycle_timeout=1)
    supervisor.register(node, circuit_threshold=1)
    await node.start()
    supervisor.record_error("worker", "bad")
    await supervisor.check_once()                       # the circuit opens, the node is taken down
    await closing.wait()
    if overdue:
        clock.advance(2)
        await supervisor.check_once()                   # the deadline cancels the cleanup
    await supervisor.stop()

    assert closed == [True]
    assert leftover_tasks() == []


async def test_two_health_passes_at_once_do_not_trip_over_each_other(clock):
    class N(Worker):
        tries = 0

        async def on_start(self):
            self.tries += 1
            await turns(3)

    node = N(MessageBus())
    supervisor = LoopSupervisor(clock=clock, initial_backoff=0)
    supervisor.register(node)
    await node.start()
    await node.fail("down")
    await supervisor.check_once()
    passes = [asyncio.create_task(supervisor.check_once()) for _ in range(4)]
    await asyncio.gather(*passes)

    assert node.running and node.tries == 2
    assert supervisor.get_node_health("worker").restart_count == 1
    await node.stop()


async def test_a_second_crash_gets_its_own_delay(clock):
    node = Worker(MessageBus())
    supervisor = LoopSupervisor(clock=clock, initial_backoff=10)
    supervisor.register(node)
    await node.start()
    await node.fail("first")
    await supervisor.check_once()                       # a restart is due in ten seconds
    clock.advance(9)
    await node.start()                                  # its owner is quicker
    await node.fail("second")                           # and it fails again
    clock.advance(2)
    await supervisor.check_once()

    assert node.state is NodeState.FAILED               # not restarted on the first one's schedule
    clock.advance(11)
    await supervisor.check_once()
    assert node.running
    await node.stop()


# --- the bus has lifetimes too ----------------------------------------------


async def test_a_draining_stop_does_not_stop_the_bus_somebody_started_since():
    bus = MessageBus()
    await bus.start()
    drain = bus.drain

    async def drain_slowly():
        # Before the first stop() has looked again, another one has ended the
        # bus and somebody has started it anew.
        await drain()
        await bus.stop()
        await bus.start()

    bus.drain = drain_slowly
    await bus.stop(drain=True)

    assert bus.running
    await bus.stop()


async def test_bus_stop_does_not_swallow_its_callers_cancellation():
    bus = MessageBus()
    await bus.start()
    after = []

    async def shut_down():
        await bus.stop()
        after.append(True)

    task = asyncio.create_task(shut_down())
    await asyncio.sleep(0)                              # stop() is waiting for the dispatcher
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert after == []
    assert not bus.running


async def test_a_second_bus_stop_waits_for_the_same_handlers():
    busy, closed = asyncio.Event(), []

    async def handler(message):
        busy.set()
        try:
            await asyncio.Event().wait()
        finally:
            await asyncio.sleep(0.03)
            closed.append(True)

    bus = MessageBus()
    bus.subscribe("work/in", handler)
    await bus.start()
    await bus.publish(Message("work/in"))
    await busy.wait()
    first = asyncio.create_task(bus.stop())
    await turns(3)
    await bus.stop()

    assert closed == [True]
    await first


# --- found by a further read: work that waits for itself through a child task


async def test_on_start_may_decide_not_to_run_from_a_task_it_waits_for():
    class N(Worker):
        async def on_start(self):
            async with asyncio.TaskGroup() as group:
                group.create_task(self.check_config())

        async def check_config(self):
            await self.stop()                           # "this node should not run"

    node = N(MessageBus())
    await asyncio.wait_for(node.start(), timeout=2)     # hung for ever before
    await eventually(lambda: node.state is NodeState.STOPPED)


async def test_a_task_on_start_waits_for_cannot_start_the_node():
    class N(Worker):
        async def on_start(self):
            await asyncio.gather(self.start())          # gather runs it as a task

    node = N(MessageBus())
    with pytest.raises(NodeStateError):
        await asyncio.wait_for(node.start(), timeout=2)


@pytest.mark.parametrize("ending", ["stop", "fail"])
async def test_a_task_a_handler_waits_for_can_end_the_node_without_waiting_for_itself(ending):
    outcome, closed = [], []

    class N(Worker):
        STOP_GRACE = 1.0

        async def process(self, message):
            async with asyncio.TaskGroup() as group:
                group.create_task(self.decide())

        async def decide(self):
            await (self.stop() if ending == "stop" else self.fail("cannot go on"))
            outcome.append("returned")

        async def on_stop(self):
            closed.append(True)

    bus = MessageBus()
    node = N(bus)
    await bus.start()
    await node.start()
    loop = asyncio.get_running_loop()
    began = loop.time()
    await bus.publish(Message("work/in"))
    await eventually(lambda: closed, timeout=3)

    assert outcome == ["returned"]                      # raised CancelledError before
    assert loop.time() - began < 0.5                    # and the stop sat out its whole grace
    await bus.stop()


# --- found by a further read: a deadline against a stop ---------------------


async def test_a_deadline_does_not_cut_short_an_on_start_the_owners_stop_waits_for(clock):
    release, log = asyncio.Event(), []

    class N(Worker):
        async def on_start(self):
            log.append("on_start")
            if log.count("on_start") > 1:               # the supervisor's restart is slow
                await release.wait()

        async def on_stop(self):
            log.append("on_stop")

    node = N(MessageBus())
    supervisor = LoopSupervisor(clock=clock, initial_backoff=0, lifecycle_timeout=1)
    supervisor.register(node)
    await node.start()
    await node.fail("down")
    await supervisor.check_once()
    await supervisor.check_once()                       # the restart is in on_start
    stopping = asyncio.create_task(node.stop())         # the owner's word
    await turns()
    clock.advance(2)
    await supervisor.check_once()                       # an errand the owner has overtaken
    await turns()
    release.set()
    await stopping

    assert node.state is NodeState.STOPPED
    assert log[-2:] == ["on_start", "on_stop"]          # it finished, and then it was closed
    assert supervisor.get_node_health("worker").failed_restarts == 0
    await supervisor.stop()


async def test_a_stop_that_arrives_just_after_a_deadline_cut_its_cleanup_says_so(clock):
    closing = asyncio.Event()

    class N(Worker):
        async def on_stop(self):
            closing.set()
            await asyncio.Event().wait()

    node = N(MessageBus())
    supervisor = LoopSupervisor(clock=clock, lifecycle_timeout=1)
    supervisor.register(node, circuit_threshold=1)
    await node.start()
    supervisor.record_error("worker", "bad")
    await supervisor.check_once()                       # take-down: on_stop is running
    await closing.wait()
    clock.advance(2)
    stopping = asyncio.create_task(node.stop())         # ready in the same step as the pass,
    await supervisor.check_once()                       # which runs first and cuts the cleanup

    with pytest.raises(NodeStateError, match="cleanup cancelled"):
        await stopping                                  # too late to save, so it is told
    assert node.state is NodeState.STOPPED
    await supervisor.stop()


async def test_a_start_overtaken_by_a_stop_hears_it_at_once():
    entered, release = asyncio.Event(), asyncio.Event()

    class N(Worker):
        async def on_start(self):
            entered.set()
            await release.wait()

    node = N(MessageBus())
    first = asyncio.create_task(node.start())
    await entered.wait()
    second = asyncio.create_task(node.start())          # waits its turn
    await turns()
    stopping = asyncio.create_task(node.stop())         # overtakes it
    await turns()
    overtaken = second.done()
    release.set()
    await asyncio.gather(first, second, stopping)
    assert overtaken                                    # not left waiting on the first on_start
