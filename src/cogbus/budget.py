"""Resource budgets: a thermostat for loops that cost something.

A supervisor notices the loop that is stuck. This notices the loop that is
greedy: the one that would happily spend a day's quota of model tokens, API
calls or cents in an hour, retrying against a dead endpoint.

A budget is a thermostat, not a fuse. A loop should bend before it breaks:

    NORMAL      carry on
    THROTTLED   past the soft limit; do the cheaper version of the work
    SUSPENDED   quota spent; rest until the window rolls over

The budget is advisory. It counts, changes state and announces the change; it
never kills anything. A loop cooperates by reporting what it spent
(``record_usage``) and asking before its next round (``get_state``, ``hint`` or
the supervisor's ``should_run``). A loop that never asks is not governed, and
that is the honest limit of this design.

"Units" are whatever you decide to count. One budget, one unit.
"""

from __future__ import annotations

import logging
import time
from dataclasses import dataclass
from enum import Enum
from typing import Any, Awaitable, Callable, Dict, List, Optional

logger = logging.getLogger(__name__)

EventSink = Callable[[Dict[str, Any]], Awaitable[None]]


def _check_quota(label: str, value: int) -> None:
    if isinstance(value, bool) or not isinstance(value, int) or value < 1:
        raise ValueError(f"{label} must be a whole number of units, at least 1, got {value!r}")


def _check_window(label: str, value: float) -> None:
    # "not value > 0" also rejects NaN.
    if not value > 0 or value == float("inf"):
        raise ValueError(f"{label} must be a positive, finite number of seconds, got {value!r}")


class BudgetState(Enum):
    NORMAL = "normal"
    THROTTLED = "throttled"
    SUSPENDED = "suspended"


class BudgetPriority(Enum):
    """Who tightens first when a budget runs low.

    Priority does not buy a bigger quota. It buys a later soft limit, so the
    loop you can least afford to lose runs closest to the wire while
    background work yields early.
    """

    BACKGROUND = 1
    NORMAL = 2
    CRITICAL = 3


# The fraction of the quota at which a loop of each priority starts to throttle.
SOFT_FRACTION: Dict[BudgetPriority, float] = {
    BudgetPriority.BACKGROUND: 0.60,
    BudgetPriority.NORMAL: 0.80,
    BudgetPriority.CRITICAL: 0.95,
}


@dataclass
class BudgetLedger:
    """Accounting for one loop over one window.

    The window is fixed, not sliding: spending accumulates until
    ``window_seconds`` have passed and then returns to zero. A quota that
    resets at a known moment is easier to reason about at three in the morning
    than a decaying integral.
    """

    name: str
    quota: int
    priority: BudgetPriority
    window_seconds: float
    window_start: float
    spent: int = 0
    state: BudgetState = BudgetState.NORMAL
    # Set when a window rolls over while the loop was limited, and kept until
    # record_usage announces it, so a read in between cannot swallow the news.
    recovered_from: Optional[BudgetState] = None

    @property
    def soft_limit(self) -> int:
        return int(self.quota * SOFT_FRACTION[self.priority])

    @property
    def remaining(self) -> int:
        return max(0, self.quota - self.spent)

    def classify(self) -> BudgetState:
        if self.spent >= self.quota:
            return BudgetState.SUSPENDED
        if self.spent >= self.soft_limit:
            return BudgetState.THROTTLED
        return BudgetState.NORMAL

    def to_dict(self) -> Dict[str, Any]:
        return {
            "name": self.name,
            "priority": self.priority.name.lower(),
            "state": self.state.value,
            "spent": self.spent,
            "quota": self.quota,
            "soft_limit": self.soft_limit,
            "remaining": self.remaining,
            "window_seconds": self.window_seconds,
        }


class ResourceBudget:
    """Per-loop quotas over a fixed window, with graceful degradation.

    on_event  optional async callable given a dict each time a loop changes
              state ("state_change"), runs out ("exhausted") or gets a fresh
              window after being limited ("window_rolled")
    clock     monotonic clock, injectable for tests
    """

    def __init__(
        self,
        *,
        default_quota: int = 1_000_000,
        default_window_seconds: float = 86_400.0,
        on_event: Optional[EventSink] = None,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        _check_quota("default_quota", default_quota)
        _check_window("default_window_seconds", default_window_seconds)
        self._default_quota = default_quota
        self._default_window = default_window_seconds
        self.on_event = on_event
        self._clock = clock
        self._ledgers: Dict[str, BudgetLedger] = {}

    def register(
        self,
        name: str,
        *,
        quota: Optional[int] = None,
        priority: BudgetPriority = BudgetPriority.NORMAL,
        window_seconds: Optional[float] = None,
    ) -> BudgetLedger:
        """Set a loop's quota and priority.

        Registering again changes the settings but keeps what was already
        spent in the current window, so adjusting a quota at midday does not
        hand the loop a fresh one.
        """
        # None means "use the default". Zero is not None: it is refused,
        # rather than silently turned into the default.
        if quota is not None:
            _check_quota("quota", quota)
        if window_seconds is not None:
            _check_window("window_seconds", window_seconds)
        if not isinstance(priority, BudgetPriority):
            raise TypeError(f"priority must be a BudgetPriority, got {priority!r}")
        existing = self._ledgers.get(name)
        ledger = BudgetLedger(
            name=name,
            quota=self._default_quota if quota is None else quota,
            priority=priority,
            window_seconds=self._default_window if window_seconds is None else window_seconds,
            window_start=existing.window_start if existing else self._clock(),
            spent=existing.spent if existing else 0,
            recovered_from=existing.recovered_from if existing else None,
        )
        ledger.state = ledger.classify()
        self._ledgers[name] = ledger
        return ledger

    def _ledger(self, name: str) -> BudgetLedger:
        # A loop nobody registered still gets a ledger with the defaults.
        # Unknown must never quietly mean unlimited.
        if name not in self._ledgers:
            self.register(name)
        return self._ledgers[name]

    def _roll_if_expired(self, ledger: BudgetLedger) -> bool:
        now = self._clock()
        if now - ledger.window_start >= ledger.window_seconds:
            if ledger.state is not BudgetState.NORMAL and ledger.recovered_from is None:
                ledger.recovered_from = ledger.state
            ledger.spent = 0
            ledger.window_start = now
            ledger.state = BudgetState.NORMAL
            return True
        return False

    def get_state(self, name: str) -> BudgetState:
        ledger = self._ledger(name)
        self._roll_if_expired(ledger)
        return ledger.classify()

    def remaining(self, name: str) -> int:
        ledger = self._ledger(name)
        self._roll_if_expired(ledger)
        return ledger.remaining

    def can_spend(self, name: str, units: int) -> bool:
        """Would spending ``units`` now stay within the hard quota?"""
        ledger = self._ledger(name)
        self._roll_if_expired(ledger)
        if ledger.classify() is BudgetState.SUSPENDED:
            return False
        return ledger.spent + max(0, units) <= ledger.quota

    def hint(self, name: str) -> Dict[str, Any]:
        """What a loop should know before its next round.

        ``degrade`` means do the cheaper version; ``suspend`` means skip the
        round. What "cheaper" means is the loop's own business.
        """
        ledger = self._ledger(name)
        state = self.get_state(name)
        return {
            "state": state.value,
            "degrade": state is not BudgetState.NORMAL,
            "suspend": state is BudgetState.SUSPENDED,
            "remaining": ledger.remaining,
            "resets_in_seconds": max(
                0.0, ledger.window_start + ledger.window_seconds - self._clock()
            ),
        }

    def snapshot(self) -> Dict[str, Dict[str, Any]]:
        """Every ledger as a dict, with expired windows rolled over first."""
        for ledger in self._ledgers.values():
            self._roll_if_expired(ledger)
        return {name: ledger.to_dict() for name, ledger in self._ledgers.items()}

    async def record_usage(self, name: str, units: int) -> BudgetState:
        """Account for ``units`` just spent. Returns the loop's new state."""
        ledger = self._ledger(name)
        # The roll resets the state, and "your budget has just come back" is
        # the thing worth announcing. The roll may also have happened earlier,
        # in get_state() or snapshot(); recovered_from carries it to here.
        self._roll_if_expired(ledger)
        baseline = ledger.state
        ledger.spent += max(0, units)
        ledger.state = ledger.classify()
        state = ledger.state

        # Every announcement is decided, contents and all, before the first
        # await. The sink may be slow, and another report may change the
        # ledger meanwhile: compared after the await, this call would claim
        # that report's transition as its own too (sixth review).
        events: List[Dict[str, Any]] = []
        recovered, ledger.recovered_from = ledger.recovered_from, None
        if recovered is not None:
            events.append(self._event(ledger, "window_rolled", recovered))
        if state is not baseline:
            kind = "exhausted" if state is BudgetState.SUSPENDED else "state_change"
            events.append(self._event(ledger, kind, baseline))
        for event in events:
            await self._emit(ledger.name, event)
        return state

    @staticmethod
    def _event(ledger: BudgetLedger, kind: str, prior: BudgetState) -> Dict[str, Any]:
        return {"event": kind, "prior_state": prior.value, **ledger.to_dict()}

    async def _emit(self, name: str, event: Dict[str, Any]) -> None:
        if event["state"] == BudgetState.SUSPENDED.value:
            logger.warning("budget exhausted for %r: suspended until the window rolls", name)
        if self.on_event is None:
            return
        try:
            await self.on_event(event)
        except Exception:
            # Telemetry about the budget must not crash the loop the budget
            # exists to protect. Loud, and then on with the work.
            logger.error("budget event sink failed for %r", name, exc_info=True)
