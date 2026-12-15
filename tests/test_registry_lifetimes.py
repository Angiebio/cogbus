"""The registry's bulk calls keep the same promises a single node keeps.

A ``start_all`` or ``stop_all`` is a word to every node registered when it is
called, given at that moment, exactly as if the owner had called ``start`` or
``stop`` on each. The owner's last word wins, whether it was spoken to one node
or to all of them. A bulk call acts only on nodes that are still registered,
and a failed ``start_all`` takes down only the lives it opened itself.

The first three tests are the three sequences of the sixth review (the re-check
of a0fead6); the rest are the neighbours the same rule implies.
"""

import asyncio

import pytest

from cogbus import LoopNode, MessageBus, NodeRegistry, NodeState

from helpers import eventually


def make_node(name, *, gate=None, fails=None, journal=None):
    """A loop node whose on_start can be held at a gate, or made to fail."""

    class Node(LoopNode):
        async def on_start(self):
            if journal is not None:
                journal.append(("start", self.name))
            if gate is not None:
                await gate.wait()
            if fails is not None and fails.is_set():
                fails.clear()           # once per set
                raise RuntimeError(f"{self.name} cannot start")

        async def on_stop(self):
            if journal is not None:
                journal.append(("stop", self.name))

        async def process(self, message):
            return None

    return Node(MessageBus(), name=name)


async def turns(n=10):
    for _ in range(n):
        await asyncio.sleep(0)


# -- the review's three sequences ---------------------------------------------


async def test_a_later_stop_all_wins_over_an_earlier_start_all():
    # Review sequence 1: A's on_start is held; start_all is in it when stop_all
    # is called. stop_all stops B at once and waits for A. Released, the old
    # start_all used to go on and start B: both calls returned, B running.
    gate = asyncio.Event()
    a, b = make_node("a", gate=gate), make_node("b")
    registry = NodeRegistry()
    registry.register(a)
    registry.register(b)

    starting = asyncio.create_task(registry.start_all())
    await eventually(lambda: a.state is NodeState.STARTING)
    stopping = asyncio.create_task(registry.stop_all())
    await turns()
    gate.set()
    await starting
    await stopping

    assert a.state is NodeState.STOPPED
    assert b.state is NodeState.STOPPED, "an overtaken start_all started a node stop_all had stopped"


async def test_a_failed_start_all_rolls_back_only_the_lives_it_opened():
    # Review sequence 2: start_all starts A and is held in B's on_start. The
    # owner stops and restarts A by hand. B then fails. The old rollback called
    # A.stop(), closing the owner's newer life of A.
    gate, fails = asyncio.Event(), asyncio.Event()
    a, b = make_node("a"), make_node("b", gate=gate, fails=fails)
    registry = NodeRegistry()
    registry.register(a)
    registry.register(b)

    starting = asyncio.create_task(registry.start_all())
    await eventually(lambda: b.state is NodeState.STARTING)
    assert a.running
    await a.stop()
    await a.start()             # the owner's own, newer life of A
    fails.set()
    gate.set()
    with pytest.raises(RuntimeError, match="b cannot start"):
        await starting

    assert a.running, "the rollback closed a life the owner had opened, not start_all"
    assert b.state is NodeState.FAILED
    await a.stop()


async def test_start_all_leaves_alone_a_node_unregistered_and_stopped_meanwhile():
    # Review membership variant: while start_all is held in A, the owner
    # unregisters B and stops it. The old start_all, holding its list from
    # before, started B anyway.
    gate, journal = asyncio.Event(), []
    a, b = make_node("a", gate=gate), make_node("b", journal=journal)
    registry = NodeRegistry()
    registry.register(a)
    registry.register(b)

    starting = asyncio.create_task(registry.start_all())
    await eventually(lambda: a.state is NodeState.STARTING)
    registry.unregister("b")
    await b.stop()
    gate.set()
    await starting

    assert a.running
    assert b.state is NodeState.STOPPED and journal == [], "start_all started a node no longer its own"
    await registry.stop_all()


# -- the neighbours -------------------------------------------------------------


async def test_a_stop_given_to_one_node_during_start_all_is_not_overridden():
    # The same word without the unregister: the owner's stop to B is later
    # than start_all's, so it wins.
    gate, journal = asyncio.Event(), []
    a, b = make_node("a", gate=gate), make_node("b", journal=journal)
    registry = NodeRegistry()
    registry.register(a)
    registry.register(b)

    starting = asyncio.create_task(registry.start_all())
    await eventually(lambda: a.state is NodeState.STARTING)
    await b.stop()
    gate.set()
    await starting

    assert a.running
    assert b.state is NodeState.STOPPED and journal == []
    await registry.stop_all()


async def test_a_start_given_to_one_node_during_stop_all_is_not_overridden():
    # stop_all is held in A's on_stop; the owner starts B by hand meanwhile.
    # That start is the later word, so stop_all leaves B running.
    gate = asyncio.Event()

    class SlowStop(LoopNode):
        async def on_stop(self):
            await gate.wait()

        async def process(self, message):
            return None

    b, a = make_node("b"), SlowStop(MessageBus(), name="a")
    registry = NodeRegistry()
    registry.register(b)        # stop_all goes in reverse: a first, then b
    registry.register(a)
    await registry.start_all()

    stopping = asyncio.create_task(registry.stop_all())
    await eventually(lambda: a.state is NodeState.STOPPING)
    await b.stop()
    await b.start()             # the owner's later word to b
    gate.set()
    await stopping

    assert a.state is NodeState.STOPPED
    assert b.running, "stop_all overrode a start the owner gave b after it was called"
    await b.stop()


async def test_a_later_start_all_wins_over_an_earlier_stop_all():
    # stop_all is held in A's on_stop; start_all is called meanwhile. The old
    # stop_all went on to stop B, which start_all had just started.
    gate = asyncio.Event()

    class SlowStop(LoopNode):
        async def on_stop(self):
            await gate.wait()

        async def process(self, message):
            return None

    b, a = make_node("b"), SlowStop(MessageBus(), name="a")
    registry = NodeRegistry()
    registry.register(b)
    registry.register(a)
    await registry.start_all()

    stopping = asyncio.create_task(registry.stop_all())
    await eventually(lambda: a.state is NodeState.STOPPING)
    starting = asyncio.create_task(registry.start_all())
    await turns()
    gate.set()
    await stopping
    await starting

    assert a.running and b.running, "an overtaken stop_all stopped what a later start_all started"
    gate.set()
    await registry.stop_all()


async def test_a_failed_start_all_does_not_stop_a_node_that_was_already_running():
    fails = asyncio.Event()
    fails.set()
    a, b = make_node("a"), make_node("b", fails=fails)
    registry = NodeRegistry()
    registry.register(a)
    registry.register(b)
    await a.start()             # running before start_all: not its life to undo

    with pytest.raises(RuntimeError, match="b cannot start"):
        await registry.start_all()

    assert a.running
    await a.stop()


async def test_a_failed_start_all_does_not_roll_back_under_a_later_start_all():
    # Two start_alls: the earlier one fails at B; meanwhile a later one has
    # been called. Undoing A now would override the later call's word.
    gate, fails = asyncio.Event(), asyncio.Event()
    a, b = make_node("a"), make_node("b", gate=gate, fails=fails)
    registry = NodeRegistry()
    registry.register(a)
    registry.register(b)

    first = asyncio.create_task(registry.start_all())
    await eventually(lambda: b.state is NodeState.STARTING)
    second = asyncio.create_task(registry.start_all())
    await turns()
    fails.set()
    gate.set()
    with pytest.raises(RuntimeError, match="b cannot start"):
        await first
    await second

    assert a.running, "the earlier start_all's rollback overrode a later start_all"
    assert b.running
    await registry.stop_all()


async def test_two_stop_alls_both_return_with_everything_stopped():
    gate = asyncio.Event()

    class SlowStop(LoopNode):
        async def on_stop(self):
            await gate.wait()

        async def process(self, message):
            return None

    b, a = make_node("b"), SlowStop(MessageBus(), name="a")
    registry = NodeRegistry()
    registry.register(b)
    registry.register(a)
    await registry.start_all()

    first = asyncio.create_task(registry.stop_all())
    await eventually(lambda: a.state is NodeState.STOPPING)
    second = asyncio.create_task(registry.stop_all())
    await turns()
    gate.set()
    await first
    assert a.state is NodeState.STOPPED and b.state is NodeState.STOPPED
    await second
    assert a.state is NodeState.STOPPED and b.state is NodeState.STOPPED


async def test_a_failed_start_all_does_not_undo_a_node_the_owner_started_while_it_waited():
    # Found by the hunter in an earlier draft of this fix (its first run with
    # node swaps): start_all's start of A waits for A's old cleanup; meanwhile the
    # owner starts A by hand. start_all's start happens to open the new life,
    # but the owner's word is newer than start_all's. When B then fails, the
    # undo must leave A alone.
    release, fails = asyncio.Event(), asyncio.Event()

    class SlowClose(LoopNode):
        async def on_stop(self):
            await release.wait()

        async def process(self, message):
            return None

    a, b = SlowClose(MessageBus(), name="a"), make_node("b", fails=fails)
    registry = NodeRegistry()
    registry.register(a)
    registry.register(b)
    await a.start()
    failing = asyncio.create_task(a.fail("down"))       # its cleanup is slow
    await turns()

    starting = asyncio.create_task(registry.start_all())
    await turns()
    by_hand = asyncio.create_task(a.start())            # the owner's later word
    await turns()
    fails.set()
    release.set()
    await failing
    await by_hand
    with pytest.raises(RuntimeError, match="b cannot start"):
        await starting

    assert a.running, "the undo overrode a start the owner gave after start_all was called"
    await a.stop()


async def test_an_undo_gives_way_to_a_later_start_all_that_has_not_reached_the_node_yet():
    # The window where the registry's own call numbers matter, not just each
    # node's counters: a later start_all has been called but is held up at Y,
    # before it reaches X, when the earlier start_all fails and would undo X.
    # Undone then, X would be skipped by the later call (a stop is newer than
    # its word) and left stopped. (Deliberately broken copy R8: the
    # hunter did not reach this window in 4,000 seeds; this test does.)
    release_y, gate_b, fails = asyncio.Event(), asyncio.Event(), asyncio.Event()

    class SlowClose(LoopNode):
        async def on_stop(self):
            await release_y.wait()

        async def process(self, message):
            return None

    y, x = SlowClose(MessageBus(), name="y"), make_node("x")
    b = make_node("b", gate=gate_b, fails=fails)
    registry = NodeRegistry()
    for node in (y, x, b):
        registry.register(node)

    earlier = asyncio.create_task(registry.start_all())
    await eventually(lambda: b.state is NodeState.STARTING)
    stopping_y = asyncio.create_task(y.stop())          # Y is slow to close...
    await turns()
    later = asyncio.create_task(registry.start_all())   # ...so the later call waits at Y
    await turns()
    fails.set()
    gate_b.set()
    with pytest.raises(RuntimeError, match="b cannot start"):
        await earlier
    release_y.set()
    await stopping_y
    await later

    assert x.running, "an undo from an earlier call left the later start_all's node stopped"
    assert y.running and b.running
    await registry.stop_all()
