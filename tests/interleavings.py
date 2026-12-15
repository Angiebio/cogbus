"""A hunter for lifecycle races: random calls, in random orders, checked at every step.

The races that matter here need three or four things to happen in one exact
order, and people are bad at guessing the order. So this file does not guess.
It runs the real framework on an event loop whose clock and scheduling it
controls, throws a random script of starts, stops, failures, restarts,
cancelled callers and shutdowns at a few nodes, and after every single step
asks whether a promise made in docs/DESIGN-NOTES.md has just been broken.

Nothing in it knows how the framework works inside. It watches node hooks,
node states and what the calls return, so the same file runs against any
version of the package.

    python tests/interleavings.py --seeds 5000            look for trouble
    python tests/interleavings.py --minutes 10 --all      for a while, and list everything
    python tests/interleavings.py --seed 1234             replay one run, with its trace
    python tests/interleavings.py --seed 1234 --keep 0,3  the same run, only those calls
                                                          (a failure prints its own line)

(Run it with the package importable: ``pip install -e .``, or PYTHONPATH=src.)
A seed decides everything, so a failing one fails every time. (That needed
the framework to act on its tasks in a fixed order, not in the order of their
memory addresses, which is why it keeps them in dicts rather than sets.)
Before a failure is printed the script is shrunk: calls are dropped one by one
for as long as the same promise still breaks, which usually leaves one to five.

Half the seeds run ready tasks in the order asyncio would. The other half pick
any ready task, because "it works in the order asyncio happens to use" is not
a promise anybody made.
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import gc
import heapq
import itertools
import logging
import random
import sys
import time
from collections import Counter, deque

from cogbus import (
    LoopNode, LoopSupervisor, Message, MessageBus, NodeRegistry, NodeState, NodeStateError, SensorNode,
)

LIFECYCLE_TIMEOUT = 0.4         # the supervisor's deadline, in virtual seconds
SUPERVISOR_STOP_WAIT = 1.0      # what supervisor.stop() allows for cleanup
CALL_LIMIT = 60.0               # no call may take longer than this: that is a hang
STEP_LIMIT = 100_000            # nor may a run; most take a few hundred steps


class Broken(Exception):
    """A promise was broken. ``kind`` names the promise, ``args[0]`` the case."""

    def __init__(self, kind, detail):
        super().__init__(detail)
        self.kind = kind


class HookError(Exception):
    """What a hook in a script raises when the script says it should fail."""


# ---------------------------------------------------------------------------
# The event loop: virtual time, and a say in who runs next
# ---------------------------------------------------------------------------


class ScriptedLoop(asyncio.SelectorEventLoop):
    """An asyncio loop that runs one callback at a time, in an order we choose.

    Only public methods of the event loop are overridden. Everything asyncio
    schedules arrives through call_soon and call_at, and waits in our own two
    lists until ``_pump`` picks it and runs it with ``Handle._run``, the one
    private method used: it is what every asyncio loop calls to run a callback,
    and running callbacks ourselves is the point.

    One loop plays every seed, because making one opens a pair of sockets:
    thousands of them would use up the machine's ports.
    """

    def __init__(self):
        self.reset(random.Random(0), False, lambda: None)
        super().__init__()

    def reset(self, rng, any_order, after_each_step):
        """Forget the last run, clock and all."""
        self._waiting = deque()
        self._timers = []
        self._count = 0
        self._now = 1000.0
        self._rng = rng
        self._any_order = any_order
        self._after = after_each_step
        self._halted = False
        self.steps = 0
        self.broken = None
        self.tasks = []

    def create_task(self, coroutine, **options):
        task = super().create_task(coroutine, **options)
        self.tasks.append(task)
        return task

    def unfinished(self):
        """The tasks of this run that have not ended, apart from the one asking."""
        me = asyncio.current_task()
        return [task for task in self.tasks if task is not me and not task.done()]

    def time(self):
        return self._now

    def call_soon(self, callback, *args, context=None):
        handle = asyncio.Handle(callback, args, self, context)
        self._waiting.append(handle)
        return handle

    def call_at(self, when, callback, *args, context=None):
        handle = asyncio.TimerHandle(when, callback, args, self, context)
        self._count += 1
        heapq.heappush(self._timers, (when, self._count, handle))
        return handle

    def call_later(self, delay, callback, *args, context=None):
        return self.call_at(self._now + delay, callback, *args, context=context)

    def stop(self):
        self._halted = True
        super().stop()

    def run(self, coroutine):
        self._halted = False
        super().call_soon(self._pump)
        try:
            return self.run_until_complete(coroutine)
        except RuntimeError:
            if self.broken is not None:
                raise self.broken from None
            raise

    def _pump(self):
        while not self._halted:
            # Time passes a little while code runs, so a deadline can fall
            # between any two steps, as it does in life.
            self._now += self._rng.choice((0.0, 0.0, 0.0, 0.001, 0.004))
            while self._timers and (self._timers[0][0] <= self._now or not self._waiting):
                when, _, handle = heapq.heappop(self._timers)
                if not handle.cancelled():
                    self._now = max(self._now, when)
                    self._waiting.append(handle)
            if not self._waiting:
                self.halt(Broken("hang", "nothing is left to run, and calls are still waiting"))
                return
            if self._any_order and len(self._waiting) > 1:
                self._waiting.rotate(-self._rng.randrange(len(self._waiting)))
            handle = self._waiting.popleft()
            if handle.cancelled():
                continue
            handle._run()
            self.steps += 1
            if self.steps > STEP_LIMIT:
                self.halt(Broken("hang", f"still busy after {STEP_LIMIT} steps"))
                return
            try:
                self._after()
            except Broken as broken:
                self.halt(broken)
                return

    def halt(self, broken):
        if self.broken is None:
            self.broken = broken
        self.stop()


# ---------------------------------------------------------------------------
# The script: what will be called, when, and how the hooks behave
# ---------------------------------------------------------------------------


OWNER_CALLS = ("start", "start", "stop", "stop", "stop", "fail", "publish", "publish")
OTHER_CALLS = (
    "error", "error", "check", "supervise", "unsupervise", "unregister", "register",
    "bus start", "bus stop", "bus drain",
)


# The registry's calls (added 14 DEC 2026). They come from a random stream of
# their own and go at the end of the script, so the calls above, and every
# replay line printed before they existed (``--keep`` names calls by number),
# are exactly what they were.
REGISTRY_CALLS = ("start_all", "start_all", "stop_all", "stop_all", "leave", "join", "swap")


def write_script(seed):
    """The calls of one run: (when, what, node number, give up after or None)."""
    rng = random.Random(f"{seed}/script")
    nodes = rng.choice((1, 1, 2, 3))
    calls = [(0.0, "start", n, None) for n in range(nodes)]
    horizon = rng.choice((0.2, 0.8, 2.0))
    for _ in range(rng.randint(3, 14)):
        what = rng.choice(OWNER_CALLS if rng.random() < 0.75 else OTHER_CALLS)
        patience = None
        if what in ("start", "stop", "fail", "unsupervise", "bus stop", "bus drain") and rng.random() < 0.3:
            patience = rng.choice((0.0, 0.01, 0.1, 0.3)) * rng.random()
        calls.append((rng.random() * horizon, what, rng.randrange(nodes), patience))
    more = random.Random(f"{seed}/registry")
    if more.random() < 0.5:
        for _ in range(more.randint(1, 5)):
            what = more.choice(REGISTRY_CALLS)
            patience = None
            if what in ("start_all", "stop_all") and more.random() < 0.2:
                patience = more.choice((0.0, 0.01, 0.1, 0.3)) * more.random()
            calls.append((more.random() * horizon, what, more.randrange(nodes), patience))
    return nodes, calls


class Pause:
    """How long a hook takes: a few turns of the loop, some time, or nothing."""

    def __init__(self, rng, longest):
        self.turns = rng.choice((0, 0, 1, 2, 5))
        self.seconds = rng.choice(
            (0.0, 0.0, min(0.02, longest), min(0.2, longest), longest)
        ) * rng.random()

    async def __call__(self):
        for _ in range(self.turns):
            await asyncio.sleep(0)
        if self.seconds:
            await asyncio.sleep(self.seconds)


# ---------------------------------------------------------------------------
# One node under observation
# ---------------------------------------------------------------------------


class Watched:
    """What the outside world can tell about one node, and what it implies."""

    def __init__(self, name):
        self.name = name
        self.node = None
        self.state = NodeState.CREATED
        self.hook = None                # the lifecycle hook running now
        self.hook_by_supervisor = False
        self.hook_cancelled = False
        self.open = False               # on_start finished, on_stop has not begun
        self.life = 0                   # counts on_start calls
        self.life_ended = True
        self.ending_since = 0.0
        self.stop_called = False        # a stop was called since this life began
        self.held_stopped = False       # a stop returned; nobody has called start since
        self.told_to_stop = False       # the owner's last word was stop
        self.starts_in_flight = 0
        self.ends_in_flight = 0         # stop and fail calls that could end this life
        self.ended_this_step = False    # (one may have begun and returned in a single step)
        self.owner_stops = 0
        self.runs = 0                   # times it has reached RUNNING
        self.started_by_supervisor = False
        self.cut_short = False          # this life's on_stop was cancelled after a stop() was called
        self.ended_by_supervisor = False
        self.ran = False                # this life got as far as RUNNING
        self.handlers = Counter()       # life -> handlers running that honour cancellation
        self.begun_by = None            # the task whose start() began this life
        # The owner's last word to this node: (when, "start" or "stop", from).
        # "From" is "direct", or the number of a registry call, whose word is
        # given to every node registered at the moment it is called.
        self.last_word = (0, None, None)


_loops = []             # the one loop, once somebody has needed it


def the_loop():
    if not _loops:
        _loops.append(ScriptedLoop())
    return _loops[0]


class World:
    """One run: the framework, the script, the observations and the rules."""

    def __init__(self, seed, keep=None, order=0):
        self.seed = seed
        self.trace = []
        rng = random.Random(f"{seed}/world")
        self.any_order = seed % 2 == 1
        self.loop = the_loop()
        self.loop.reset(
            random.Random(f"{seed}/order/{order}"), self.any_order, self.check_every_step
        )
        count, calls = write_script(seed)
        self.calls = [c for i, c in enumerate(calls) if keep is None or i in keep]
        self.bus = MessageBus(
            handler_timeout=rng.choice((None, 0.1, 0.5)), shutdown_grace=1.0, clock=self.loop.time
        )
        self.bus_told_to_stop = False
        self.bus_calls = 0              # bus starts and stops in progress
        self.flaky = rng.random() < 0.15
        self.refusals = random.Random(f"{seed}/subscribe")
        self.real_subscribe, self.bus.subscribe = self.bus.subscribe, self.subscribe
        self.supervisor = LoopSupervisor(
            bus=self.bus,
            check_interval=rng.choice((0.02, 0.1)),
            initial_backoff=rng.choice((0.0, 0.0, 0.05)),
            max_backoff=0.2,
            error_window=5.0,
            lifecycle_timeout=LIFECYCLE_TIMEOUT,
            clock=self.loop.time,
        )
        self.watched = []
        for n in range(count):
            w = Watched(f"n{n}")
            kind = Sensor if rng.random() < 0.25 else Loop
            w.node = kind(self, w)
            self.watched.append(w)
            w.thresholds = dict(
                circuit_threshold=rng.choice((1, 3)), max_failed_restarts=2,
                circuit_reset_seconds=rng.choice((0.0, 0.3)),
            )
            self.supervisor.register(w.node, **w.thresholds)
        self.supervised = rng.random() < 0.85
        self.registry = NodeRegistry()
        for w in self.watched:
            self.registry.register(w.node)
        self.words = 0                  # owner's words given so far, to number them
        self.bulk = {}                  # task -> (number, kind) of a registry call
        self.plans = {}                 # registry call number -> the nodes it spoke to
        self.hook_count = Counter()
        self.callers = {}               # task -> ("owner" or "inside", what)
        self.loop.set_exception_handler(self.loop_complaint)

    # -- recording ----------------------------------------------------------

    def log(self, who, what):
        self.trace.append(f"{self.loop.time() - 1000:8.3f}  {who:<12} {what}")

    def broken(self, kind, detail):
        self.log("!!!", f"{kind}: {detail}")
        broken = Broken(kind, detail)
        self.loop.halt(broken)          # noted here: the framework may swallow what we raise
        raise broken

    def loop_complaint(self, loop, context):
        error = context.get("exception")
        if isinstance(error, Broken):
            self.loop.halt(error)
        elif self.loop.broken is None:
            self.log("!!!", f"unseen error: {context.get('message')} {error!r}")
            self.loop.halt(Broken("unseen error", f"{context.get('message')}: {error!r}"))

    def plan(self, w, what):
        """This call's own random numbers, unchanged when the script shrinks."""
        self.hook_count[w.name, what] += 1
        return random.Random(f"{self.seed}/{w.name}/{what}/{self.hook_count[w.name, what]}")

    def subscribe(self, *args, **kwargs):
        """The bus's own subscribe, which on some runs refuses now and then, so
        that a start can fail after on_start has finished."""
        if self.flaky and self.refusals.random() < 0.2:
            raise HookError("subscribe")
        return self.real_subscribe(*args, **kwargs)

    # -- the hooks of a node ------------------------------------------------

    async def on_start(self, w):
        who = self.callers.get(asyncio.current_task())
        by_supervisor = who is None
        if w.hook is not None:
            self.broken("hooks overlap", f"{w.name}: on_start began while {w.hook} was running")
        if w.open:
            self.broken("hooks overlap", f"{w.name}: on_start ran twice with no on_stop between")
        if who is not None and who[0] == "inside":
            self.broken("started from inside", f"{w.name}: work of an old life started a new one")
        if by_supervisor:
            if w.state is NodeState.STOPPED or w.held_stopped:
                self.broken("stopped node restarted", f"{w.name} was stopped, and was restarted")
            if w.stop_called:
                self.broken("stop overridden", f"{w.name} was restarted after a stop was called")
        w.life += 1
        w.begun_by = asyncio.current_task()
        w.life_ended, w.stop_called, w.ended_by_supervisor = False, False, False
        w.started_by_supervisor, w.ran, w.cut_short = by_supervisor, False, False
        life = w.life
        rng = self.plan(w, "on_start")
        if rng.random() < 0.6:
            job = asyncio.create_task(self.background(w, life, rng), name=f"{w.name}-inside")
            self.jobs[job] = None
            job.add_done_callback(self.forget_job)
        elif rng.random() < 0.15:
            await self.inside_call(w, life, rng.choice(("stop", "fail", "start", "publish")))
        await self.run_hook(w, "on_start", rng, fails=0.15, by_supervisor=by_supervisor)
        w.open = True

    async def on_stop(self, w):
        if w.hook is not None:
            self.broken("hooks overlap", f"{w.name}: on_stop began while {w.hook} was running")
        if not w.open:
            self.broken("hooks overlap", f"{w.name}: on_stop ran with nothing open")
        w.open = False
        w.life_ended = True
        await self.run_hook(w, "on_stop", self.plan(w, "on_stop"), fails=0.05)

    async def run_hook(self, w, which, rng, fails, by_supervisor=False):
        body, cleanup, fail = Pause(rng, 1.0), Pause(rng, 0.5), rng.random() < fails
        swallows = rng.random() < 0.1
        w.hook, w.hook_by_supervisor, w.hook_cancelled = which, by_supervisor, False
        self.log(w.name, f"{which} begins (life {w.life})")
        try:
            try:
                await body()
            except asyncio.CancelledError:
                self.log(w.name, f"{which} is cancelled, and cleans up")
                w.hook_cancelled = True
                if which == "on_stop":
                    self.judge_cancelled_cleanup(w)
                try:
                    await cleanup()
                except asyncio.CancelledError:
                    self.broken("cancelled twice", f"{w.name}: the cleanup of {which} was cut short")
                if not swallows:
                    raise
                self.log(w.name, f"{which} carries on regardless")
            if fail:
                raise HookError(which)
        except BaseException:
            w.life_ended = True         # a life whose on_start failed never began
            raise
        finally:
            w.hook = None
            self.log(w.name, f"{which} ends")

    def judge_cancelled_cleanup(self, w):
        if w.state is NodeState.STOPPING or w.stop_called:
            # Only a deadline that fell before the stop took the cleanup over
            # can do this, and then the stop must say so: judged when it returns.
            w.cut_short = True
        if self.loop.time() - w.ending_since < LIFECYCLE_TIMEOUT - 0.05:
            self.broken("cancelled early", f"{w.name}: on_stop was cancelled before any deadline")

    async def process(self, w):
        rng = self.plan(w, "process")
        body, cleanup = Pause(rng, 0.6), Pause(rng, 0.05)
        mood, stubborn, patient = rng.random(), rng.random() < 0.1, rng.random() < 0.8
        life = w.life
        self.log(w.name, f"handler begins (life {life})")
        w.handlers[life] += not stubborn
        try:
            try:
                if patient:
                    await body()
                else:
                    await self.give_up_then_wait(rng, cleanup)
            except asyncio.CancelledError:
                self.log(w.name, f"handler is cancelled (life {life})")
                try:
                    await cleanup()
                except asyncio.CancelledError:
                    self.broken("cancelled twice", f"{w.name}: a handler's cleanup was cut short")
                if not stubborn:
                    raise
                await asyncio.sleep(0.3)        # ignores it, and acts later
        finally:
            # (Not counted below: a stop does not wait for the handler that called it.)
            w.handlers[life] -= not stubborn
            self.log(w.name, f"handler ends (life {life})")
        if mood < 0.25:
            await self.inside_call(w, life, rng.choice(("stop", "fail", "start", "publish")))
        elif mood < 0.45:
            raise HookError("process")

    async def give_up_then_wait(self, rng, cleanup):
        """A handler with a timeout of its own inside, as half of real ones have."""
        try:
            async with asyncio.timeout(0.1 * rng.random()):
                try:
                    await asyncio.sleep(1)
                finally:
                    await cleanup()
        except TimeoutError:
            await asyncio.sleep(2.0)

    async def background(self, w, life, rng):
        for _ in range(rng.choice((1, 1, 2))):
            await Pause(rng, 1.5)()
            await self.inside_call(w, life, rng.choice(("stop", "fail", "start", "start", "publish")))

    async def inside_call(self, w, life, what):
        """A call made by the node's own work, which belongs to one life."""
        over_already = w.life_ended or w.life != life
        self.log(f"{w.name}/life {life}", f"calls {what}()" + (" though it is over" * over_already))
        me = asyncio.current_task()
        previous = self.callers.get(me)
        self.callers[me] = ("inside", what)
        ends = what in ("stop", "fail") and not over_already
        stop_called = w.stop_called
        if ends:
            w.ends_in_flight += 1
            w.ended_this_step = True
            w.stop_called |= what == "stop"
        try:
            if what == "publish":
                await w.node.publish(Message("out/any", {"life": life}))
            elif what == "fail":
                await w.node.fail(f"life {life} gave up")
            else:
                await getattr(w.node, what)()
        except NodeStateError:
            self.log(f"{w.name}/life {life}", f"{what}() is refused")
            if w.life == life:
                w.stop_called = stop_called     # a refused stop was never called, in effect
            return
        except HookError:
            return                                      # on_stop failed, and stop() said so
        finally:
            self.callers.pop(me, None)
            if previous is not None:
                self.callers[me] = previous
            if ends:
                w.ends_in_flight -= 1
        if over_already:
            self.broken("old life obeyed", f"{w.name}: {what}() from life {life} was accepted "
                        "after that life had ended")
        if what == "start" and (w.life != life or w.life_ended):
            self.broken("old life obeyed", f"{w.name}: start() from life {life} returned normally "
                        "although that life had ended")

    # -- the owner's calls --------------------------------------------------

    async def perform(self, number, when, what, n, patience):
        await asyncio.sleep(when)
        if what in ("start", "stop", "fail"):
            await self.owner_call(number, what, self.watched[n], patience)
        elif what == "publish":
            await self.bus.publish(Message(f"work/{self.watched[n].name}"))
        elif what in ("unsupervise", "bus stop", "bus drain"):
            await self.shut_down(number, what, patience)
        elif what in ("start_all", "stop_all"):
            await self.registry_call(number, what, patience)
        else:
            self.log("owner", f"#{number} {what} {self.watched[n].name}")
            try:
                await self.other_call(what, self.watched[n])
            except Exception as error:
                self.broken("unexpected error", f"{what} raised {error!r}")

    async def other_call(self, what, w):
        if what == "error":
            self.supervisor.record_error(w.name, "reported by hand")
        elif what == "check":
            await self.supervisor.check_once()
        elif what == "supervise":
            await self.supervisor.start()
        elif what == "unregister":
            self.supervisor.unregister(w.name)
        elif what == "register":
            self.supervisor.register(w.node, **w.thresholds)
        elif what == "leave":
            self.registry.unregister(w.name)
        elif what == "join":
            if w.name not in self.registry:
                self.registry.register(w.node)
        elif what == "swap":
            # A new object of the same kind takes the name in the registry
            # (not in the supervisor). The old one lives on, still the owner's
            # to call; the new one is watched like any other.
            fresh = Watched(w.name)
            fresh.node = type(w.node)(self, fresh)
            fresh.thresholds = w.thresholds
            self.watched.append(fresh)
            self.registry.unregister(w.name)
            self.registry.register(fresh.node)
        elif what == "bus start":
            self.bus_told_to_stop = False
            self.bus_calls += 1
            try:
                await self.bus.start()
            finally:
                self.bus_calls -= 1

    def give_word(self, w, kind, source):
        self.words += 1
        w.last_word = (self.words, kind, source)

    def call_begins(self, w, what):
        """What an owner's start, stop or fail implies, from its first step."""
        if what == "start":
            w.held_stopped, w.told_to_stop = False, False
            w.starts_in_flight += 1
        else:
            w.ends_in_flight += 1
            w.ended_this_step = True
        if what == "stop":
            w.owner_stops += 1
            w.stop_called = True
            w.told_to_stop = w.starts_in_flight == 0

    def call_ends(self, w, what):
        if what == "start":
            w.starts_in_flight -= 1
        else:
            w.ends_in_flight -= 1

    async def owner_call(self, number, what, w, patience):
        before = (w.life, w.owner_stops, w.runs - (w.state is NodeState.RUNNING))

        async def make_the_call():
            # A call exists from its first step: a task cancelled before that
            # never called anything.
            self.log("owner", f"#{number} calls {w.name}.{what}()")
            if what != "fail":
                self.give_word(w, what, "direct")
            self.call_begins(w, what)
            try:
                await (w.node.fail("told to") if what == "fail" else getattr(w.node, what)())
            finally:
                self.call_ends(w, what)

        call = asyncio.create_task(make_the_call(), name=f"call-{number}")
        self.callers[call] = ("owner", what)
        gave_up = await self.see_through(call, patience, f"#{number} {w.name}.{what}()")
        if call.cancelled():
            if not gave_up:
                self.broken("cancelled for nothing", f"{w.name}.{what}() raised CancelledError, and "
                            "nobody had cancelled it")
            self.log("owner", f"#{number} {w.name}.{what}() was given up")
            return
        self.judge_call(f"#{number} {w.name}.{what}()", w, what, call.exception(), before)

    def judge_call(self, label, w, what, error, before):
        """The promises an owner's call has to keep, judged when it returns."""
        lives_before, stops_before, runs_before = before
        said_so = isinstance(error, NodeStateError) and "cleanup cancelled" in str(error)
        if error is not None and not isinstance(error, HookError) and not said_so:
            self.broken("unexpected error", f"{w.name}.{what}() raised {error!r}")
        if what == "stop" and w.cut_short and w.life == lives_before and not said_so:
            self.broken("stop cancelled", f"{w.name}: the cleanup a stop() was relying on was cut "
                        "short, and the stop did not say so")
        self.log("owner", f"{label} " + ("returns" if error is None else "raises"))
        if what == "start" and error is None and w.owner_stops == stops_before:
            if w.life == lives_before and w.runs == runs_before:
                self.broken("start did nothing", f"{w.name}.start() returned without starting "
                            "anything, and no owner had called stop")
        # (Only in asyncio's order: in any order, a handler can be left waiting
        # for its turn until the node's CANCEL_GRACE has honestly run out.)
        slow = self.any_order or w.life != lives_before
        if what == "stop" and w.handlers[lives_before] and not slow:
            self.broken("handler outlives stop", f"{w.name}.stop() returned with a handler of that "
                        "life still running, one that honours cancellation")
        cut = "cleanup cancelled" in (w.node.stats.last_error or "")   # by a deadline, logged
        if what == "stop" and w.told_to_stop and w.starts_in_flight == 0 and w.life == lives_before:
            if (w.hook is not None or w.open) and not cut:
                self.broken("stop returned early", f"{w.name}.stop() returned, and the node is not closed")
            w.held_stopped = True

    # -- the registry's calls -------------------------------------------------

    async def registry_call(self, number, what, patience):
        """start_all or stop_all: a word to every registered node, given now."""

        async def make_the_call():
            self.log("owner", f"#{number} {what}")
            members = [w for w in self.watched if self.registry.get(w.name) is w.node]
            self.plans[number] = members
            for w in members:
                self.give_word(w, "start" if what == "start_all" else "stop", number)
            await getattr(self.registry, what)()

        call = asyncio.create_task(make_the_call(), name=f"call-{number}")
        self.callers[call] = ("owner", what)
        self.bulk[call] = (number, what)
        gave_up = await self.see_through(call, patience, f"#{number} {what}")
        if call.cancelled():
            if not gave_up:
                self.broken("cancelled for nothing", f"{what} raised CancelledError, and nobody "
                            "had cancelled it")
            self.log("owner", f"#{number} {what} was given up")
            return
        error = call.exception()
        if error is not None and not isinstance(error, HookError):
            self.broken("unexpected error", f"{what} raised {error!r}")
        self.log("owner", f"#{number} {what} " + ("returns" if error is None else "raises"))

    async def reaching(self, w, what, call):
        """A node's own start() or stop(): if a registry call is making it,
        judge it as that call reaching this node, and as an owner's call."""
        task = asyncio.current_task()
        bulk, who = self.bulk.get(task), self.callers.get(task)
        if bulk is None or (who is not None and who[0] == "inside"):
            return await call()
        number, kind = bulk
        self.log("owner", f"#{number} {kind} reaches {w.name}.{what}()")
        if w not in self.plans[number]:
            self.broken("not a member", f"{kind} #{number} reached {w.name}, which was not "
                        "registered when it was called")
        if self.registry.get(w.name) is not w.node:
            self.broken("not a member", f"{kind} #{number} reached {w.name} after it had left "
                        "the registry")
        _, latest, source = w.last_word
        if kind == "start_all" and what == "stop":
            # The undo of a failed start_all: only a life that call began, and
            # never after a newer start was given to the node.
            if w.begun_by is not task:
                self.broken("undo overreached", f"start_all #{number} stopped {w.name}, whose "
                            "life it had not begun")
            if latest == "start" and source != number:
                self.broken("undo overreached", f"start_all #{number} undid {w.name} after a later "
                            f"start (from {source})")
        elif latest != ("start" if kind == "start_all" else "stop"):
            self.broken("last word overridden", f"{kind} #{number} reached {w.name} after a later "
                        f"{latest} (from {source})")
        before = (w.life, w.owner_stops, w.runs - (w.state is NodeState.RUNNING))
        self.call_begins(w, what)
        try:
            await call()
        except asyncio.CancelledError:
            self.call_ends(w, what)
            raise
        except BaseException as error:
            self.call_ends(w, what)
            self.judge_call(f"#{number} {kind} -> {w.name}.{what}()", w, what, error, before)
            raise
        self.call_ends(w, what)
        self.judge_call(f"#{number} {kind} -> {w.name}.{what}()", w, what, None, before)

    async def see_through(self, call, patience, name):
        """Wait for a call, or give up on it after ``patience``. True if given up."""
        if patience is not None:
            await asyncio.wait({call}, timeout=patience)
            if not call.done():
                self.log("owner", f"gives up on {name}")
                call.cancel()
                await asyncio.wait({call}, timeout=CALL_LIMIT)
                if not call.done():
                    self.broken("hang", f"{name} does not end, even cancelled")
                return True
        await asyncio.wait({call}, timeout=CALL_LIMIT)
        if not call.done():
            self.broken("hang", f"{name} never returned")
        return False

    async def shut_down(self, number, what, patience=None):
        """Stop the supervisor or the bus, and check that it left nothing behind."""
        before = self.loop.time()

        async def make_the_call():
            self.log("owner", f"#{number} {what}")
            if what == "unsupervise":
                await self.supervisor.stop()
                return
            self.bus_told_to_stop = True
            self.bus_calls += 1
            try:
                await self.bus.stop(drain=what == "bus drain")
            finally:
                self.bus_calls -= 1

        call = asyncio.create_task(make_the_call(), name=f"call-{number}")
        gave_up = await self.see_through(call, patience, f"#{number} {what}")
        if call.cancelled():
            if not gave_up:
                self.broken("cancelled for nothing", f"{what} raised CancelledError")
            return
        if call.exception() is not None:
            self.broken("unexpected error", f"{what} raised {call.exception()!r}")
        self.log("owner", f"#{number} {what} returns")
        if what != "unsupervise":
            # (Judged only when no other start or stop of the bus is under way.)
            if self.bus_told_to_stop and not self.bus_calls and self.bus.stats()["running"]:
                self.broken("stop returned early", "bus.stop() returned and the bus is running")
            return
        if self.others_drive_the_supervisor or self.loop.time() - before >= SUPERVISOR_STOP_WAIT:
            return
        for w in self.watched:
            if w.hook == "on_start" and w.hook_by_supervisor:
                self.broken("left running", f"supervisor.stop() returned while its restart of {w.name} "
                            "was still in on_start")
            if w.hook == "on_stop" and not w.stop_called and (
                w.hook_cancelled or w.ended_by_supervisor
            ):
                self.broken("left running", f"supervisor.stop() returned while a cleanup it had "
                            f"{'cancelled' if w.hook_cancelled else 'started'}, the on_stop of "
                            f"{w.name}, was still running")
        names = [task.get_name() for task in self.loop.unfinished()]
        left = [name for name in names if name.startswith("supervisor")]
        if left:
            self.broken("left running", f"supervisor.stop() returned with {left} still running")

    # -- the rules that hold at every step ----------------------------------

    def circuit_is_open(self, w):
        # (Or was, when the take-down was sent off: the owner may have
        # unregistered the node in between, which forgets its circuit.)
        return self.supervisor.is_circuit_open(w.name) or w.node.stats.last_error == (
            "taken off the bus: circuit opened"
        )

    def check_every_step(self):
        for w in self.watched:
            self.check_one(w)
            w.ended_this_step = False

    def check_one(self, w):
        state = w.node.state
        if state is w.state:
            return
        before, w.state = w.state, state
        self.log(w.name, f"is {state.value}")
        if state is NodeState.RUNNING:
            w.ran, w.runs = True, w.runs + 1
        if state is NodeState.FAILED:
            w.life_ended = True
        if before in (NodeState.RUNNING, NodeState.STARTING):
            w.ending_since = self.loop.time()
        if before is NodeState.RUNNING and state in (NodeState.FAILED, NodeState.STOPPING):
            asked = w.ends_in_flight or w.ended_this_step
            w.ended_by_supervisor = not asked
            if not asked and not self.circuit_is_open(w):
                self.broken("ended by nobody", f"{w.name} went from running to {state.value}, and "
                            "no call in progress could have done that")
        if w.held_stopped and state is not NodeState.STOPPED:
            self.broken("stopped node moved", f"{w.name} was stopped, nobody has called start, and "
                        f"it is {state.value}")
        running = sum(x.node.state is NodeState.RUNNING for x in self.watched)
        if self.bus.stats()["subscriptions"] != running:
            self.broken("subscriptions", f"{self.bus.stats()['subscriptions']} subscriptions for "
                        f"{running} running nodes")

    # -- the run ------------------------------------------------------------

    def forget_job(self, job):
        self.jobs.pop(job, None)

    async def play(self):
        self.jobs = {}          # a dict, not a set: sets of tasks iterate in memory order
        self.others_drive_the_supervisor = any(
            c[1] in ("check", "supervise") for c in self.calls
        )
        await self.bus.start()
        if self.supervised:
            await self.supervisor.start()
        script = [
            asyncio.create_task(self.perform(i, *call), name=f"script-{i}")
            for i, call in enumerate(self.calls)
        ]
        for task in script:
            await task
        # Whoever is still at work finishes; then the last word of each owner
        # must be what we see.
        while self.jobs:
            await asyncio.wait(list(self.jobs))
        await asyncio.sleep(3.0)
        for w in self.watched:
            if w.told_to_stop and w.state is not NodeState.STOPPED:
                self.broken("stop forgotten", f"the owner's last word to {w.name} was stop, and it is "
                            f"{w.state.value}")
        self.others_drive_the_supervisor = False
        await self.shut_down("end", "unsupervise")
        for w in self.watched:
            await self.owner_call("end", "stop", w, None)
            if w.node.state is not NodeState.STOPPED:
                self.broken("stop returned early", f"{w.name} is {w.node.state.value} after stop()")
        await self.shut_down("end", "bus stop")
        while self.jobs:
            await asyncio.wait(list(self.jobs))
        await asyncio.sleep(1.0)            # for handlers that ignored their cancellation
        left = sorted(task.get_name() for task in self.loop.unfinished())
        if left:
            self.broken("left running", f"after everything was stopped: {left}")
        if self.bus.stats()["subscriptions"]:
            self.broken("subscriptions", "a stopped node is still subscribed")
        stats = self.bus.stats()
        calls = sum(int(entry["count"]) for entry in stats["handler_latency_ms"].values())
        fates = sum(v for k, v in stats.items() if k == "delivered" or k.startswith("handler_")
                    and isinstance(v, int))
        if calls != fates:
            self.broken("unaccounted", f"{calls} handler calls ended, and {fates} fates were counted")

    def run(self):
        """Play the script. Returns the Broken promise, or None."""
        try:
            self.loop.run(self.play())
        except Broken as broken:
            return broken
        finally:
            self.sweep()
        return None

    def sweep(self):
        """Throw away what a broken run left behind, quietly."""
        self.steps = self.loop.steps
        self.loop.set_exception_handler(lambda loop, context: None)
        left = [task for task in self.loop.tasks if not task.done()]
        for task in left:
            task._log_destroy_pending = False
            with contextlib.suppress(BaseException):    # whatever it says while closing
                task.get_coro().close()
        if left:
            # Collected now, not in the middle of the next run, where whatever
            # their finalisers do would change that run's order of events.
            self.loop.tasks = []
            gc.collect()


class Scripted:
    """The hooks of a node, played from the script."""

    PUBLISHES_TO = ["out/any"]
    STOP_GRACE = 0.15
    CANCEL_GRACE = 0.2              # a handler's cleanups, inner and outer, take up to 0.1

    def __init__(self, world, watched):
        self.SUBSCRIBES_TO = [f"work/{watched.name}"]
        super().__init__(world.bus, name=watched.name)
        self.world, self.watched = world, watched

    async def start(self):
        await self.world.reaching(self.watched, "start", super().start)

    async def stop(self):
        await self.world.reaching(self.watched, "stop", super().stop)

    async def on_start(self):
        await self.world.on_start(self.watched)

    async def on_stop(self):
        await self.world.on_stop(self.watched)

    async def process(self, message):
        await self.world.process(self.watched)


class Loop(Scripted, LoopNode):
    pass


class Sensor(Scripted, SensorNode):
    SAMPLE_INTERVAL = 0.2

    async def sample(self):
        await self.world.process(self.watched)


# ---------------------------------------------------------------------------
# Hunting
# ---------------------------------------------------------------------------


def play(seed, keep=None, order=0):
    world = World(seed, keep, order)
    return world, world.run()


def shrink(seed, kind, orders=12):
    """The fewest calls of this seed's script that still break the same promise.

    Dropping a call shifts everything after it, so each shorter script gets a
    few different orders to show the failure in. Returns (calls, order).
    """
    keep, order = list(range(len(write_script(seed)[1]))), 0
    shorter = True
    while shorter:
        shorter = False
        for index in list(keep):
            attempt = [k for k in keep if k != index]
            for other in range(orders):
                _, broken = play(seed, attempt, other)
                if broken is not None and broken.kind == kind:
                    keep, order, shorter = attempt, other, True
                    break
    return keep, order


def report(seed, keep, order, world, broken, lines=40):
    how = "any order" if world.any_order else "asyncio's order"
    kept = ",".join(map(str, keep))
    head = [f"seed {seed}: {broken.kind}", f"    {broken}", f"    ready tasks run in {how}",
            f"    replay: python tests/interleavings.py --seed {seed} --keep {kept} --order {order}", ""]
    trace = world.trace[-lines:]
    if len(world.trace) > lines:
        trace.insert(0, f"          ... {len(world.trace) - lines} earlier lines")
    return "\n".join(head + trace)


def hunt(seeds, stop_at=1, seconds=float("inf")):
    """Play seeds until one fails (or ``stop_at`` do), they run out, or time does.

    Returns the failures as (seed, kind), the seeds played, and the steps taken.
    """
    began, failures, played, steps = time.perf_counter(), [], 0, 0
    for seed in seeds:
        world, broken = play(seed)
        played, steps = played + 1, steps + world.steps
        if broken is not None:
            failures.append((seed, broken.kind))
            if stop_at and len(failures) >= stop_at:
                break
        if time.perf_counter() - began > seconds:
            break
    return failures, played, steps


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--seeds", type=int, default=2000, help="how many seeds to play")
    parser.add_argument("--first", type=int, default=0, help="the first seed")
    parser.add_argument("--minutes", type=float, help="play for this long instead")
    parser.add_argument("--seed", type=int, help="replay this one, and print its trace")
    parser.add_argument("--keep", help="with --seed: only these calls, such as 0,3,7")
    parser.add_argument("--order", type=int, default=0, help="with --seed: which order of tasks")
    parser.add_argument("--all", action="store_true", help="do not stop at the first failure")
    parser.add_argument("--lines", type=int, default=40, help="how much of the trace to print")
    options = parser.parse_args(argv)
    logging.disable(logging.CRITICAL)       # the framework logs loudly, and we break it on purpose

    if options.seed is not None:
        keep = [int(k) for k in options.keep.split(",")] if options.keep else None
        world, broken = play(options.seed, keep, options.order)
        if broken is None:
            print("\n".join(world.trace[-options.lines:]))
            print(f"seed {options.seed}: every promise kept ({world.steps} steps)")
            return 0
        everything = range(len(write_script(options.seed)[1]))
        print(report(options.seed, keep or everything, options.order, world, broken, options.lines))
        return 1

    began = time.perf_counter()
    seconds = 60 * options.minutes if options.minutes else float("inf")
    seeds = itertools.count(options.first) if options.minutes else range(
        options.first, options.first + options.seeds
    )
    failures, played, steps = hunt(seeds, 0 if options.all else 1, seconds)
    print(f"{played} seeds from {options.first}, {steps} steps, "
          f"{time.perf_counter() - began:.1f}s: {len(failures)} broken", flush=True)
    shown = set()
    for seed, kind in failures:
        if kind not in shown:
            shown.add(kind)
            keep, order = shrink(seed, kind)
            world, broken = play(seed, keep, order)
            print("\n" + report(seed, keep, order, world, broken, options.lines))
    if failures:
        print("\nby promise:", dict(Counter(kind for _, kind in failures)))
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
