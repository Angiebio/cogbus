"""Eager task factories are not supported in 0.1.0. The standard ones are refused loudly (best-effort; see below).

Every lifecycle function in this package relies on one thing asyncio
normally guarantees: ``create_task`` returns before the new task takes its
first step. That is what lets a function create a task and then record it
(a node's cleanup, the bus's dispatcher, a supervisor's errand) with nothing
able to happen in between (docs/DESIGN-NOTES.md, section 5b).

An eager task factory (``asyncio.eager_task_factory``, Python 3.12 and later)
runs the new task at once, up to its first real suspension. User code then
runs in the middle of a framework function that assumed it could not: the
sixth review showed a health pass crashing and a bus that a handler had
stopped staying up. Making every task-creating site safe under eager
execution is possible, but it needs the interleaving hunter to drive eager
starts too, so that the fix is shown and not guessed at. Until then, the
framework says so at the door instead of failing somewhere strange.
"""

from __future__ import annotations

import asyncio
import weakref

from .errors import FrameworkError

# Loops whose current task factory has been tried and found not eager, and
# which factory that was. A loop asyncio made itself has none, and costs nothing.
_TRIED: "weakref.WeakKeyDictionary[asyncio.AbstractEventLoop, object]" = (
    weakref.WeakKeyDictionary()
)


def refuse_eager_tasks(who: str) -> None:
    """Raise FrameworkError if the running loop starts tasks eagerly.

    Called where work begins: ``MessageBus.start``, ``BaseNode.start``,
    ``LoopSupervisor.start`` and ``check_once``. Asked of the factory by
    trying it once, so a custom factory that runs the probe eagerly is caught too.
    Best-effort: the answer is cached per factory, so a factory that changes its
    behaviour later, or treats this probe differently from real work, can get past it.
    """
    loop = asyncio.get_running_loop()
    factory = loop.get_task_factory()
    if factory is None or _TRIED.get(loop) is factory:
        return
    ran = False

    async def probe() -> None:
        nonlocal ran
        ran = True

    task = loop.create_task(probe())
    if not task.done():
        task.cancel()               # it never ran, and never will
    if ran:
        raise FrameworkError(
            f"{who}: this event loop starts tasks eagerly (asyncio.eager_task_factory or "
            "similar), which cogbus 0.1.0 does not support. Its lifecycle code needs "
            "create_task to return before the new task runs. Remove the task factory "
            "(loop.set_task_factory(None)); see README, 'Known limitations'."
        )
    _TRIED[loop] = factory
