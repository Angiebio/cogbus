"""Who may cancel a task: the first, and only the first.

docs/DESIGN-NOTES.md, section 5b, rule 1. A handler deadline, the bus
stopping, a node stopping and the supervisor can each want to cancel the same
task. If each did, the second cancellation would land in the middle of the
cleanup the first one started (a ``finally`` awaiting a close), and the task
would end with its resource half closed while every leak check stayed green.
So every place in the framework that cancels a task it did not create goes
through this helper, and a task already cancelling is waited for, not hit again.
"""

from __future__ import annotations

import asyncio


def cancel_once(task: "asyncio.Future") -> bool:
    """Cancel ``task`` unless it is finished or already cancelling.

    Returns True if this call made the cancellation, so the caller owns it.
    ``Task.cancelling()`` (Python 3.11+) counts cancellation requests that the
    task has not withdrawn; asyncio itself withdraws them only inside
    ``asyncio.timeout`` and ``TaskGroup``, which this package does not use.
    """
    if task.done():
        return False
    cancelling = getattr(task, "cancelling", None)
    if cancelling is not None and cancelling() > 0:
        return False
    task.cancel()
    return True
