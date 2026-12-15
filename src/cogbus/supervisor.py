"""The supervisor: the part that is still awake at three in the morning.

Long-running loops fail in ways a request handler never has time to. They
crash on day four. They hang on a call that never returns. They keep running
and fail every single message. Nobody is watching, because the whole point of
a long-running loop is that nobody has to.

The supervisor watches. It borrows from Erlang/OTP ("let it crash, and let
something else restart it") and from the circuit breaker in Nygard's
"Release It!":

    CRASHED       the node declared itself FAILED, or failed to start
                  -> restarted, with exponential backoff
    STUCK         the node has work in hand and has finished nothing for
                  too long -> reported; never restarted automatically
    DEGRADED      errors are accumulating -> reported
    CIRCUIT_OPEN  too many errors, or too many failed restarts
                  -> the node is taken off the bus (FAILED), and tried again
                  after a cooldown unless its owner has stopped it meanwhile
    STOPPED       somebody stopped it on purpose -> left alone
    HEALTHY       running, and none of the above

It reads each node's own counters (``node.stats``), so nodes need no
supervisor-specific code and never learn that they are being watched.

The supervisor never awaits a node's lifecycle hooks inside a health pass.
A restart, a take-down or a retry after cooldown is an errand: a task of its
own, one at a time per node. The pass sends it off and looks in on it later.
Each hook it waits on (the failed life's cleanup, its own on_start, the undo of
that start) gets ``lifecycle_timeout``; past that, the errand is cancelled and
counted as failed.
While a node has an errand in progress its health is held where it was.

An errand is about one life of the node, the one the supervisor saw go wrong,
and carries that life with it. If the owner stops or restarts the node first,
the errand has nothing left to do and ends without touching anything.

Limits worth knowing: it lives in the same process as the nodes, so it cannot
save you from a dead process, and it cannot interrupt a handler that blocks
the event loop without awaiting. See docs/DESIGN-NOTES.md.
"""

from __future__ import annotations

import asyncio
import logging
import time
from collections import deque
from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Callable, Coroutine, Deque, Dict, List, Optional, Set, Tuple

from ._eager import refuse_eager_tasks
from ._ownership import cancel_once
from .budget import BudgetState, ResourceBudget
from .bus import MessageBus
from .message import Message, Priority
from .node import BaseNode, NodeState, _Lifetime

logger = logging.getLogger(__name__)

# Event-loop turns the errands of one health pass get to finish in the same
# pass, before it moves on and looks again next time.
_SETTLE_TURNS = 20

# How long supervisor.stop() waits for its errands and the cleanup they began.
_STOP_WAIT_SECONDS = 1.0


class NodeHealth(Enum):
    HEALTHY = "healthy"
    DEGRADED = "degraded"
    STUCK = "stuck"
    CRASHED = "crashed"
    CIRCUIT_OPEN = "circuit_open"
    STOPPED = "stopped"
    UNKNOWN = "unknown"


# A system is healthy when every supervised node is in one of these.
_FINE = (NodeHealth.HEALTHY, NodeHealth.STOPPED)


def _health_key(health: Dict[str, Any]) -> str:
    return repr([(k, v) for k, v in health.items() if k != "stats"])


def _positive(name: str, value: float) -> None:
    # "not value > 0" also rejects NaN, which every ordinary comparison lets by.
    if not value > 0 or value == float("inf"):
        raise ValueError(f"{name} must be a positive, finite number of seconds, got {value!r}")


def _at_least(name: str, value: float, floor: float) -> None:
    if not value >= floor or value == float("inf"):
        raise ValueError(f"{name} must be a finite number no smaller than {floor}, got {value!r}")


@dataclass
class NodeStatus:
    """What the supervisor currently believes about one node."""

    name: str
    health: NodeHealth = NodeHealth.UNKNOWN
    error_count: int = 0            # errors inside the current error window
    restart_count: int = 0          # successful restarts, retries after a cooldown included
    failed_restarts: int = 0        # consecutive restart attempts that raised or timed out
    last_heartbeat: Optional[float] = None
    last_output: Optional[float] = None
    last_progress: Optional[float] = None
    circuit_opened_at: Optional[float] = None
    last_error: Optional[str] = None

    # Thresholds, set per node at register().
    stuck_threshold: float = 60.0
    error_threshold: int = 5
    circuit_threshold: int = 10
    circuit_reset_seconds: float = 300.0
    max_failed_restarts: int = 5
    expect_output_every: Optional[float] = None

    def to_dict(self) -> Dict[str, Any]:
        return {
            "name": self.name,
            "health": self.health.value,
            "error_count": self.error_count,
            "restart_count": self.restart_count,
            "failed_restarts": self.failed_restarts,
            "circuit_open": self.health is NodeHealth.CIRCUIT_OPEN,
            "last_error": self.last_error,
        }


@dataclass
class SupervisorStats:
    """Totals since the supervisor was made. Every restart is counted, whether
    it followed a crash or a circuit's cooldown."""

    started_at: Optional[float] = None
    health_checks: int = 0
    total_restarts: int = 0
    total_failed_restarts: int = 0
    total_circuit_opens: int = 0


@dataclass(eq=False)
class _Errand:
    """One lifecycle call made by the supervisor, and the lives it may touch.

    ``kind`` is "restart", "half_open" (the retry after a cooldown) or
    "take_down" (the circuit opened). ``lives`` holds the life it was sent to
    end or replace and, for a restart, the one it begins.
    """

    kind: str
    name: str
    node: BaseNode
    lives: Tuple[_Lifetime, ...]
    task: "asyncio.Task[bool]"
    started: float
    timed_out: bool = False
    counted: bool = False           # its failure has been recorded
    # What the errand is waiting on now: the failed life's cleanup, its own
    # on_start, or the undo of that start. Each gets its own deadline, timed
    # from the health pass that first saw it, so time spent waiting for one is
    # never charged to the next.
    phase: Tuple[Any, ...] = ()
    phase_since: float = 0.0

    def unfinished(self) -> "Set[asyncio.Task[Any]]":
        """What is still running on its account: itself, and the node's cleanup
        of one of its lives (unless the owner's stop() has taken that over)."""
        cleanup = self.node._supervised_cleanup(*self.lives)
        tasks = {self.task} if cleanup is None else {self.task, cleanup}
        return {task for task in tasks if not task.done()}

    def report_failure(self, _task: Any = None) -> None:
        """Log an error that no health pass is going to look at."""
        error = None if self.task.cancelled() else self.task.exception()
        if error is not None:
            logger.error(
                "supervisor: %s of %r failed after its last health pass: %s: %s",
                self.kind, self.name, type(error).__name__, error,
                exc_info=(type(error), error, error.__traceback__),
            )


@dataclass
class _Watch:
    """Private bookkeeping for one supervised node."""

    node: BaseNode
    status: NodeStatus
    backoff: float
    errors: Deque[float] = field(default_factory=deque)
    crashed: Optional[_Lifetime] = None     # the failed life next_restart_at is about
    next_restart_at: Optional[float] = None
    last_restart_at: Optional[float] = None
    restart_delay: float = 0.0
    running_since: Optional[float] = None
    healthy_since: Optional[float] = None
    seen_errors: int = 0
    seen_finished: int = 0
    seen_published: int = 0
    errand: Optional[_Errand] = None        # the lifecycle call in progress, if any
    # The health we last told the world about. Comparing against this, and
    # not against the previous pass, means a change made between passes (a
    # circuit opened by record_error, say) is still announced.
    announced: NodeHealth = NodeHealth.UNKNOWN


class LoopSupervisor:
    """Watches registered nodes and takes corrective action.

    bus                  optional; health changes are published on it under
                         ``topic_prefix`` (see the TOPIC_* attributes)
    budget               optional ResourceBudget consulted by ``should_run``
    check_interval       seconds to wait after one health pass before the next
                         (a fixed delay, so passes are slightly further apart)
    initial_backoff      delay before the first restart of a crashed node
    max_backoff          ceiling for the doubling restart delay
    backoff_reset_after  seconds of continuous health after which the delay
                         starts over
    error_window         seconds an error counts towards DEGRADED and the circuit
    lifecycle_timeout    seconds (on ``clock``) each hook a restart or take-down
                         waits on may take before the errand is cancelled and
                         counted as failed
    clock                monotonic clock, injectable for tests

    Drive it with ``start()`` for a background loop, or call ``check_once()``
    yourself, which is what the tests do.
    """

    def __init__(
        self,
        *,
        bus: Optional[MessageBus] = None,
        budget: Optional[ResourceBudget] = None,
        check_interval: float = 10.0,
        initial_backoff: float = 1.0,
        max_backoff: float = 300.0,
        backoff_reset_after: float = 600.0,
        error_window: float = 300.0,
        lifecycle_timeout: float = 30.0,
        topic_prefix: str = "supervisor",
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        _positive("check_interval", check_interval)
        _at_least("initial_backoff", initial_backoff, 0.0)
        _at_least("max_backoff", max_backoff, initial_backoff)
        _at_least("backoff_reset_after", backoff_reset_after, 0.0)
        _positive("error_window", error_window)
        _positive("lifecycle_timeout", lifecycle_timeout)

        self._bus = bus
        self.budget = budget
        self._check_interval = check_interval
        self._initial_backoff = initial_backoff
        self._max_backoff = max_backoff
        self._backoff_reset_after = backoff_reset_after
        self._error_window = error_window
        self._lifecycle_timeout = lifecycle_timeout
        self._clock = clock

        self._watches: Dict[str, _Watch] = {}
        self._stats = SupervisorStats()
        self._task: Optional[asyncio.Task] = None
        self._outbox: List[Tuple[str, Dict[str, Any], bool]] = []
        # The retained health snapshot is owed to the bus until the bus has
        # actually accepted one that reflects the latest change.
        self._health_dirty = True
        self._published_health: Optional[str] = None
        # Every errand with something still running, whether or not its node is
        # still registered; and monitors told to stop that have not ended yet.
        self._errands: List[_Errand] = []
        self._stopping: "Set[asyncio.Task[None]]" = set()

        self.TOPIC_HEALTH = f"{topic_prefix}/health"                # retained snapshot
        self.TOPIC_NODE_HEALTH = f"{topic_prefix}/node_health"      # one node changed
        self.TOPIC_RESTART = f"{topic_prefix}/restart"
        self.TOPIC_CIRCUIT_OPEN = f"{topic_prefix}/circuit_open"
        self.TOPIC_CIRCUIT_RESET = f"{topic_prefix}/circuit_reset"
        self.TOPIC_ALERT = f"{topic_prefix}/alert"                  # stuck nodes
        self.TOPIC_BUDGET = f"{topic_prefix}/budget"

        if bus is not None and bus.topics is not None:
            bus.topics.declare(
                self.TOPIC_HEALTH, retained=True, exist_ok=True,
                description="Aggregate system health (retained)",
            )
            for topic in (
                self.TOPIC_NODE_HEALTH, self.TOPIC_RESTART, self.TOPIC_CIRCUIT_OPEN,
                self.TOPIC_CIRCUIT_RESET, self.TOPIC_ALERT, self.TOPIC_BUDGET,
            ):
                bus.topics.declare(topic, exist_ok=True, description="Supervisor event")
        if budget is not None and bus is not None and budget.on_event is None:
            budget.on_event = self._on_budget_event

    # ------------------------------------------------------------------
    # Registration
    # ------------------------------------------------------------------

    def register(
        self,
        node: BaseNode,
        *,
        key: Optional[str] = None,
        stuck_threshold: float = 60.0,
        error_threshold: int = 5,
        circuit_threshold: int = 10,
        circuit_reset_seconds: float = 300.0,
        max_failed_restarts: int = 5,
        expect_output_every: Optional[float] = None,
    ) -> str:
        """Put a node under supervision. Returns the key it is filed under.

        stuck_threshold        seconds with work in hand and nothing finished
        error_threshold        errors in the window before DEGRADED
        circuit_threshold      errors in the window before the circuit opens
        circuit_reset_seconds  cooldown before an open circuit is retried
        max_failed_restarts    failed restarts in a row before the circuit opens
        expect_output_every    for nodes that should publish on a schedule
                               (a sensor, a heartbeat): silence longer than
                               this also counts as STUCK

        Registering the same key again swaps in the new node object and keeps
        the health history.
        """
        _positive("stuck_threshold", stuck_threshold)
        _at_least("circuit_reset_seconds", circuit_reset_seconds, 0.0)
        for label, count in (
            ("error_threshold", error_threshold),
            ("circuit_threshold", circuit_threshold),
            ("max_failed_restarts", max_failed_restarts),
        ):
            if isinstance(count, bool) or not isinstance(count, int) or count < 1:
                raise ValueError(f"{label} must be a whole number of at least 1, got {count!r}")
        if expect_output_every is not None:
            _positive("expect_output_every", expect_output_every)

        name = key or node.name
        existing = self._watches.get(name)
        if existing is not None:
            if existing.node is not node:
                errand = existing.errand
                if errand is not None and not errand.task.done():
                    raise ValueError(
                        f"cannot swap the node under {name!r}: a {errand.kind} "
                        "of the old node is in progress; wait for it, or "
                        "unregister first"
                    )
                self._let_go(existing)
                existing.node = node
                self._sync_counters(existing)
            return name
        watch = _Watch(
            node=node,
            status=NodeStatus(
                name=name,
                stuck_threshold=stuck_threshold,
                error_threshold=error_threshold,
                circuit_threshold=circuit_threshold,
                circuit_reset_seconds=circuit_reset_seconds,
                max_failed_restarts=max_failed_restarts,
                expect_output_every=expect_output_every,
            ),
            backoff=self._initial_backoff,
        )
        self._sync_counters(watch)
        # The stuck timer needs a starting point even if the node is already busy.
        watch.status.last_progress = self._clock()
        self._watches[name] = watch
        self._health_dirty = True
        return name

    def unregister(self, name: str) -> bool:
        """Stop supervising a node. Do this before retiring a node for good.

        An errand already under way for it stays the supervisor's: it is left
        to finish, its deadline still applies, and ``stop()`` cancels and joins
        it. Its error, if it has one, is logged.
        """
        watch = self._watches.pop(name, None)
        if watch is None:
            return False
        self._health_dirty = True
        self._let_go(watch)
        return True

    @staticmethod
    def _let_go(watch: _Watch) -> None:
        """No health pass will look at this errand again: see that its error is
        logged, now or when it ends. stop() still finds it in ``_errands``."""
        errand, watch.errand = watch.errand, None
        if errand is None:
            return
        if errand.task.done():
            errand.report_failure()
        else:
            errand.task.add_done_callback(errand.report_failure)

    @staticmethod
    def _sync_counters(watch: _Watch) -> None:
        stats = watch.node.stats
        watch.seen_errors = stats.errors
        watch.seen_finished = stats.completed
        watch.seen_published = stats.published

    # ------------------------------------------------------------------
    # Manual reports, for work the supervisor cannot see through node.stats
    # ------------------------------------------------------------------

    def record_heartbeat(self, name: str) -> None:
        """Say "this one is alive"."""
        watch = self._watches.get(name)
        if watch is not None:
            watch.status.last_heartbeat = self._clock()

    def record_output(self, name: str) -> None:
        """Say "this one just produced something"."""
        watch = self._watches.get(name)
        if watch is not None:
            now = self._clock()
            watch.status.last_output = now
            watch.status.last_heartbeat = now
            watch.status.last_progress = now

    def record_error(self, name: str, error: str) -> None:
        """Report an error by hand. Enough of them open the circuit."""
        watch = self._watches.get(name)
        if watch is None:
            return
        now = self._clock()
        watch.errors.append(now)
        watch.status.last_error = error
        self._count_errors(watch, now)

    async def record_usage(self, name: str, units: int) -> BudgetState:
        """Report spending against the budget (which also counts as output)."""
        self.record_output(name)
        if self.budget is None:
            return BudgetState.NORMAL
        return await self.budget.record_usage(name, units)

    # ------------------------------------------------------------------
    # Questions
    # ------------------------------------------------------------------

    def get_node_health(self, name: str) -> Optional[NodeStatus]:
        watch = self._watches.get(name)
        return watch.status if watch is not None else None

    def is_circuit_open(self, name: str) -> bool:
        watch = self._watches.get(name)
        return watch is not None and watch.status.health is NodeHealth.CIRCUIT_OPEN

    def should_run(self, name: str) -> bool:
        """May this loop take its next turn?

        False while its circuit is open or its budget is suspended. This is
        the one question a self-driving loop should ask before each round.
        """
        if self.is_circuit_open(name):
            return False
        if self.budget is not None:
            return self.budget.get_state(name) is not BudgetState.SUSPENDED
        return True

    def get_system_health(self) -> Dict[str, Any]:
        """One answer to "is the system all right?", plus the detail behind it."""
        statuses = {name: watch.status for name, watch in self._watches.items()}
        unhealthy = [name for name, s in statuses.items() if s.health not in _FINE]
        suspended: List[str] = []
        if self.budget is not None:
            suspended = [
                name
                for name, ledger in self.budget.snapshot().items()
                if ledger["state"] == BudgetState.SUSPENDED.value
            ]
        return {
            "healthy": not unhealthy and not suspended,
            "node_count": len(statuses),
            "healthy_count": sum(1 for s in statuses.values() if s.health is NodeHealth.HEALTHY),
            "unhealthy_nodes": unhealthy,
            "budget_suspended": suspended,
            "nodes": {name: s.to_dict() for name, s in statuses.items()},
            "stats": {
                "health_checks": self._stats.health_checks,
                "total_restarts": self._stats.total_restarts,
                "total_failed_restarts": self._stats.total_failed_restarts,
                "total_circuit_opens": self._stats.total_circuit_opens,
            },
        }

    # ------------------------------------------------------------------
    # Lifecycle
    # ------------------------------------------------------------------

    @property
    def running(self) -> bool:
        return self._task is not None and not self._task.done()

    async def start(self) -> None:
        refuse_eager_tasks("LoopSupervisor.start()")
        if self.running:
            return
        self._stats.started_at = time.time()
        self._task = asyncio.create_task(self._monitor(), name="supervisor")

    async def stop(self) -> None:
        """Stop watching. Do this before stopping the nodes at shutdown.

        A restart still in progress is cancelled and waited for. That usually
        leaves its node FAILED, but not always: an ``on_start`` that catches
        the cancellation and returns finishes the restart, and the node can be
        RUNNING when this returns. Stopping the nodes themselves afterwards,
        as a shutdown should, covers both.

        A node's cleanup is never cancelled here: one that an errand started,
        or that a deadline has already cancelled, is given the same second to
        finish. What is still running after that is logged and left, and the
        node's own ``stop()`` will wait for it. This happens whether or not
        the background loop was ever started.
        """
        monitor, self._task = self._task, None
        if monitor is not None and cancel_once(monitor):
            self._stopping.add(monitor)
            monitor.add_done_callback(self._stopping.discard)
        for watch in self._watches.values():
            self._settle(watch, self._clock())      # whatever ended since the last pass
            self._let_go(watch)
        waiting: "Set[asyncio.Task[Any]]" = set(self._stopping)
        for errand in self._errands:
            waiting |= errand.unfinished()
            cancel_once(errand.task)        # section 5b, rule 1
        # All of it was decided above, in one step. From here we only wait, so a
        # caller who gives up loses nothing but the waiting.
        if waiting:
            _, stubborn = await asyncio.wait(waiting, timeout=_STOP_WAIT_SECONDS)
            if stubborn:
                logger.error(
                    "supervisor: still running %.1fs after stop: %s",
                    _STOP_WAIT_SECONDS, ", ".join(sorted(t.get_name() for t in stubborn)),
                )

    async def _monitor(self) -> None:
        while True:
            try:
                await self.check_once()
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.error("supervisor: health check failed", exc_info=True)
            await asyncio.sleep(self._check_interval)

    # ------------------------------------------------------------------
    # The health check
    # ------------------------------------------------------------------

    async def check_once(self) -> None:
        """One pass over every node: observe, judge, act, report.

        The pass never sleeps and never waits on a node. Restart delays are a
        schedule (a due time per node), and restarts themselves run as tasks
        of their own, so a node waiting out a five-minute backoff, or one
        whose on_start hangs, does not blind the supervisor to every other
        node. A watchman who dozes at one bedside guards nobody else.

        Raises FrameworkError on an event loop with an eager task factory,
        which 0.1.0 does not support (README, "Known limitations").
        """
        refuse_eager_tasks("LoopSupervisor.check_once()")
        now = self._clock()
        # Everything up to the pause below is one step: each node is judged and
        # its errand launched with nothing able to change in between.
        self._errands = [errand for errand in self._errands if errand.unfinished()]
        for errand in self._errands:
            self._enforce_deadline(errand, now)
        for watch in self._watches.values():
            self._judge(watch, now)
        launched = [w.errand for w in self._watches.values() if w.errand and w.errand.started == now]
        # A few turns of the event loop, never real time: enough for a hook that
        # waits on nothing outside, so the common restart is settled in one pass.
        for _ in range(_SETTLE_TURNS):
            if all(errand.task.done() for errand in launched):
                break
            await asyncio.sleep(0)

        # The world may have changed while we paused: look at what is there now.
        for errand in launched:
            self._note_phase(errand, now)       # an on_start that began in this pass
        changed = False
        for name, watch in self._watches.items():
            status = watch.status
            self._settle(watch, now)
            if watch.errand is None:
                status.health = self._assess(watch, now)
                self._track_backoff_reset(watch, now)
            # else: the errand is still out; health is held as it was.

            before = watch.announced
            if status.health is not before:
                changed = True
                watch.announced = status.health
                # Good news is information; bad news is a warning.
                level = logging.INFO if status.health in _FINE else logging.WARNING
                logger.log(
                    level, "supervisor: %r went from %s to %s",
                    name, before.value, status.health.value,
                )
                self._queue(self.TOPIC_NODE_HEALTH, {"previous": before.value, **status.to_dict()})
                if status.health is NodeHealth.STUCK:
                    self._queue(
                        self.TOPIC_ALERT,
                        {"node": name, "reason": "stuck", "threshold": status.stuck_threshold},
                    )

        self._stats.health_checks += 1
        health = self.get_system_health()
        # Compared by content (a budget window that rolled over changes the
        # answer without any node changing), never by the pass counter.
        if changed or _health_key(health) != self._published_health:
            self._health_dirty = True
        if self._health_dirty:
            self._queue(self.TOPIC_HEALTH, health, retain=True)
        self._flush()

    def _judge(self, watch: _Watch, now: float) -> None:
        """Observe one node, decide, and launch at most one errand. Never waits."""
        self._settle(watch, now)
        if watch.errand is not None:
            return
        self._observe(watch, now)
        status = watch.status
        status.health = self._assess(watch, now)
        if status.health is NodeHealth.CRASHED:
            self._handle_crashed(watch, now)
        else:
            # No longer crashed: drop any restart that was scheduled, or
            # a stale due time would fire an instant restart next crash.
            watch.crashed = watch.next_restart_at = None
        if status.health is NodeHealth.CIRCUIT_OPEN:
            self._handle_open_circuit(watch, now)

    def _track_backoff_reset(self, watch: _Watch, now: float) -> None:
        # The delay starts over after a continuous healthy spell, not merely
        # some time after the last restart: a node that limped along DEGRADED
        # for an hour and looked fine once has not earned a fresh start.
        if watch.status.health is not NodeHealth.HEALTHY:
            watch.healthy_since = None
            return
        if watch.healthy_since is None:
            watch.healthy_since = now
        if (
            watch.last_restart_at is not None
            and now - watch.healthy_since > self._backoff_reset_after
        ):
            watch.backoff = self._initial_backoff
            watch.last_restart_at = None

    def _observe(self, watch: _Watch, now: float) -> None:
        """Read the node's own counters and update what we believe."""
        node, status = watch.node, watch.status
        stats = node.stats

        new_errors = stats.errors - watch.seen_errors
        if new_errors > 0:
            watch.errors.extend([now] * new_errors)
            status.last_error = stats.last_error
        watch.seen_errors = stats.errors

        # Progress is work finishing, counted on its own, apart from errors:
        # a fail() call is an error but finishes no work.
        finished = stats.completed
        if finished != watch.seen_finished or stats.in_flight == 0:
            status.last_progress = now
        watch.seen_finished = finished

        if stats.published != watch.seen_published:
            status.last_output = now
        watch.seen_published = stats.published

        if node.running:
            status.last_heartbeat = now
            if watch.running_since is None:
                watch.running_since = now
        else:
            watch.running_since = None

        self._count_errors(watch, now)

    def _count_errors(self, watch: _Watch, now: float) -> None:
        """Forget errors older than the window; open the circuit if too many remain."""
        errors, status = watch.errors, watch.status
        while errors and now - errors[0] > self._error_window:
            errors.popleft()
        status.error_count = len(errors)
        if (
            status.error_count >= status.circuit_threshold
            and status.health is not NodeHealth.CIRCUIT_OPEN
        ):
            self._open_circuit(watch, now, f"{status.error_count} errors in the window")

    def _assess(self, watch: _Watch, now: float) -> NodeHealth:
        node, status = watch.node, watch.status
        if status.health is NodeHealth.CIRCUIT_OPEN:
            return NodeHealth.CIRCUIT_OPEN
        state = node.state
        if state is NodeState.FAILED:
            return NodeHealth.CRASHED
        if state in (NodeState.STOPPED, NodeState.STOPPING):
            return NodeHealth.STOPPED
        if state in (NodeState.CREATED, NodeState.STARTING):
            return NodeHealth.UNKNOWN

        # Stuck means busy without progress, not merely quiet. A loop with no
        # input is idle, and idle is fine.
        if (
            node.stats.in_flight > 0
            and status.last_progress is not None
            and now - status.last_progress > status.stuck_threshold
        ):
            return NodeHealth.STUCK
        if status.expect_output_every is not None:
            reference = (
                status.last_output if status.last_output is not None else watch.running_since
            )
            if reference is not None and now - reference > status.expect_output_every:
                return NodeHealth.STUCK
        if status.error_count >= status.error_threshold:
            return NodeHealth.DEGRADED
        return NodeHealth.HEALTHY

    # ------------------------------------------------------------------
    # Corrective action
    # ------------------------------------------------------------------

    def _launch(
        self,
        watch: _Watch,
        kind: str,
        now: float,
        lives: Tuple[_Lifetime, ...],
        call: Coroutine[Any, Any, bool],
    ) -> None:
        name = watch.status.name
        task = asyncio.create_task(call, name=f"supervisor-{kind}-{name}")
        watch.errand = _Errand(kind, name, watch.node, lives, task, started=now)
        watch.errand.phase_since = now
        self._errands.append(watch.errand)

    @staticmethod
    def _note_phase(errand: _Errand, now: float) -> bool:
        """Record what the errand waits on now. True if that has just changed."""
        phase = (errand.node._life, errand.node.state)
        if phase == errand.phase:
            return False
        errand.phase, errand.phase_since = phase, now
        return True

    def _enforce_deadline(self, errand: _Errand, now: float) -> None:
        # Not "return once timed out": an on_start that swallows the deadline's
        # cancellation and returns can still fail to subscribe, and then the
        # undo of that start is a fresh cleanup task this errand waits on. It
        # gets a deadline of its own, like every other hook (sixth review).
        # Nothing is cancelled twice: cancel_once sees to that, task by task.
        if errand.task.done():
            return
        if self._note_phase(errand, now) or now - errand.phase_since <= self._lifecycle_timeout:
            return
        node = errand.node
        if (
            node._life not in errand.lives
            or node.state not in (NodeState.STARTING, NodeState.FAILED)
            or node._life.stop_asked
        ):
            # The owner has moved the node on, or is waiting for this very
            # on_start to finish so that it can stop the node: either way the
            # errand is no longer the supervisor's to cut short.
            return
        errand.timed_out = True
        cancel_once(errand.task)        # a no-op the second time, by design
        # Cancelling the errand alone would only end its waiting: a node's
        # cleanup is shielded from its callers. The deadline is meant for the
        # hook that hangs, so it reaches the cleanup too: of the errand's own
        # lives, and only while no stop() is relying on it.
        cleanup = node._supervised_cleanup(*errand.lives)
        if cleanup is not None:
            cancel_once(cleanup)

    def _settle(self, watch: _Watch, now: float) -> None:
        """Record how this node's errand ended, if it has."""
        errand = watch.errand
        if errand is None:
            return
        if errand.timed_out and not errand.counted:
            errand.counted = True
            self._errand_failed(
                watch, errand.kind, now,
                f"{errand.kind} timed out after {self._lifecycle_timeout:g}s", None,
            )
        if not errand.task.done():
            return
        watch.errand = None
        cancelled = errand.task.cancelled()
        error = None if cancelled else errand.task.exception()
        if errand.counted:
            return
        if cancelled:
            self._errand_failed(watch, errand.kind, now, f"{errand.kind} was cancelled", None)
        elif error is not None:
            self._errand_failed(
                watch, errand.kind, now,
                f"{errand.kind} failed: {type(error).__name__}: {error}", error,
            )
        elif errand.task.result():
            self._errand_succeeded(watch, errand.kind)
        else:
            # The node was no longer in the life we saw go wrong: its owner
            # stopped or restarted it first. Neither a success nor a failure.
            logger.info(
                "supervisor: no %s of %r; its owner acted first", errand.kind, watch.status.name
            )

    def _errand_failed(
        self, watch: _Watch, kind: str, now: float, reason: str, error: Optional[BaseException]
    ) -> None:
        status = watch.status
        exc_info = (type(error), error, error.__traceback__) if error is not None else None
        if kind == "take_down":
            logger.error(
                "supervisor: taking %r off the bus: %s", status.name, reason, exc_info=exc_info
            )
            return
        status.failed_restarts += 1
        self._stats.total_failed_restarts += 1
        logger.error("supervisor: %s for %r", reason, status.name, exc_info=exc_info)
        if kind == "half_open":
            status.last_error = f"restart after cooldown failed: {reason}"
            status.health = NodeHealth.UNKNOWN  # so the circuit can open again
            self._open_circuit(watch, now, "restart after cooldown failed")
        else:
            status.last_error = reason
            if status.failed_restarts >= status.max_failed_restarts:
                self._open_circuit(
                    watch, now, f"{status.failed_restarts} failed restarts in a row"
                )

    def _errand_succeeded(self, watch: _Watch, kind: str) -> None:
        status = watch.status
        if kind == "take_down":
            self._sync_counters(watch)      # our own fail() call is not the node's error
            return
        status.restart_count += 1
        status.failed_restarts = 0
        watch.errors.clear()
        status.error_count = 0
        self._stats.total_restarts += 1
        logger.warning("supervisor: restarted %r (restart %d)", status.name, status.restart_count)
        self._queue(
            self.TOPIC_RESTART,
            {
                "node": status.name,
                "restart_count": status.restart_count,
                "after_seconds": watch.restart_delay,
            },
        )

    def _handle_crashed(self, watch: _Watch, now: float) -> None:
        node, status = watch.node, watch.status
        if watch.next_restart_at is None or watch.crashed is not node._life:
            # A crash we had not seen (the owner may have restarted the node
            # since the last one, and it failed again): its own full delay.
            watch.crashed = node._life
            watch.next_restart_at = now + watch.backoff
            logger.warning(
                "supervisor: %r crashed; restart in %.2fs", status.name, watch.backoff
            )
            return
        if now < watch.next_restart_at:
            return

        watch.next_restart_at = None
        watch.restart_delay = watch.backoff
        # The delay doubles after every attempt, successful or not. A node that
        # restarts cleanly and falls over again is a crash loop, and a crash
        # loop should slow down too.
        watch.backoff = min(watch.backoff * 2, self._max_backoff)
        watch.last_restart_at = now
        self._launch_restart(watch, "restart", now)

    def _launch_restart(self, watch: _Watch, kind: str, now: float) -> None:
        failed, fresh = watch.node._life, _Lifetime(watch.node)
        self._launch(
            watch, kind, now, (failed, fresh), watch.node._supervised_restart(failed, fresh)
        )

    def _open_circuit(self, watch: _Watch, now: float, reason: str) -> None:
        status = watch.status
        status.health = NodeHealth.CIRCUIT_OPEN
        status.circuit_opened_at = now
        watch.next_restart_at = None
        self._stats.total_circuit_opens += 1
        logger.error("supervisor: circuit opened for %r (%s)", status.name, reason)
        self._queue(
            self.TOPIC_CIRCUIT_OPEN,
            {
                "node": status.name,
                "reason": reason,
                "retry_in_seconds": status.circuit_reset_seconds,
            },
        )

    def _handle_open_circuit(self, watch: _Watch, now: float) -> None:
        node, status = watch.node, watch.status
        # An open circuit means the node is not called: take it off the bus.
        # fail(), not stop(): FAILED is the supervisor's doing, so an owner who
        # stops the node during the cooldown is obeyed at the half-open retry.
        if node.running:
            life = node._life
            self._launch(
                watch, "take_down", now, (life,),
                node._supervised_take_down(life, "taken off the bus: circuit opened"),
            )
            return
        opened_at = status.circuit_opened_at
        if opened_at is None or now - opened_at < status.circuit_reset_seconds:
            return

        # Cooldown over: half-open. One clean slate, one more chance.
        status.circuit_opened_at = None
        status.failed_restarts = 0
        watch.errors.clear()
        status.error_count = 0
        watch.backoff = self._initial_backoff
        watch.restart_delay = now - opened_at
        status.health = NodeHealth.UNKNOWN
        self._queue(self.TOPIC_CIRCUIT_RESET, {"node": status.name})
        if node.state is NodeState.FAILED:
            self._launch_restart(watch, "half_open", now)

    # ------------------------------------------------------------------
    # Reporting
    # ------------------------------------------------------------------

    def _queue(self, topic: str, payload: Dict[str, Any], retain: bool = False) -> None:
        if self._bus is not None:
            self._outbox.append((topic, payload, retain))

    def _flush(self) -> None:
        outbox, self._outbox = self._outbox, []
        if self._bus is None:
            self._health_dirty = False
            return
        for topic, payload, retain in outbox:
            accepted = False
            try:
                accepted = self._bus.publish_nowait(
                    Message(topic, payload, priority=Priority.HIGH, source="supervisor"),
                    retain=retain,
                )
            except Exception:
                # Reporting on health must never be what takes the watcher down.
                logger.error("supervisor: could not publish %r", topic, exc_info=True)
            if topic == self.TOPIC_HEALTH:
                # Owed until the bus takes one; a full queue means try again
                # on the next pass rather than leave a stale retained truth.
                self._health_dirty = not accepted
                if accepted:
                    self._published_health = _health_key(payload)

    async def _on_budget_event(self, event: Dict[str, Any]) -> None:
        self._queue(self.TOPIC_BUDGET, event)
        # A budget change can change the system's answer to "healthy?", so the
        # retained snapshot follows it at once.
        self._queue(self.TOPIC_HEALTH, self.get_system_health(), retain=True)
        self._flush()
