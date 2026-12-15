"""Who may cancel a task: the first part of the framework that asks, and only it.

docs/DESIGN-NOTES.md, section 5b, rule 1. A handler deadline, the bus
stopping, a node stopping and the supervisor can each want to cancel the same
task. If each did, the second cancellation would land in the middle of the
cleanup the first one started (a ``finally`` awaiting a close), and the task
would end with its resource half closed while every leak check stayed green.
So every cancellation the framework makes goes through this helper, and a task
it has already cancelled is waited for, not hit again.
"""

from __future__ import annotations

import asyncio
import weakref

# Our own record, and not Task.cancelling(): that count is also raised, and then
# taken back, by every ``asyncio.timeout`` that expires inside a handler. Read
# at that moment it would say "already cancelled", our cancellation would never
# be made, and a handler that survived its own timeout would survive ours too.
_CANCELLED: "weakref.WeakSet[asyncio.Future]" = weakref.WeakSet()


def cancel_once(task: "asyncio.Future") -> bool:
    """Cancel ``task`` unless it has finished or the framework already did.

    Returns True if this call made the cancellation.
    """
    if task.done() or task in _CANCELLED:
        return False
    _CANCELLED.add(task)
    task.cancel()
    return True
