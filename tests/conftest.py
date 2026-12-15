"""Test support.

The suite needs nothing but pytest. Async tests are plain ``async def``
functions: the hook below runs each one in its own event loop, and holds it to
four things that ``asyncio.run`` alone would not:

- a soft timeout, so that a hung test fails instead of hanging the run;
- a hard watchdog for code that ignores cancellation (which defeats the soft
  timeout): if a test outlives it, every thread's stack is printed and the
  process exits, rather than hanging CI for hours;
- no leftover tasks. ``asyncio.run`` quietly cancels whatever a test left
  running, which would let a test pass without proving that the framework's
  own shutdown cleaned up. Here a leftover task fails the test, by name;
- no silent background failures. Anything the event loop reports to its
  exception handler during the test ("Task exception was never retrieved",
  an exception in a callback) fails the test too.
"""

import asyncio
import faulthandler
import gc
import inspect

import pytest

from helpers import FakeClock

TEST_TIMEOUT_SECONDS = 10.0
WATCHDOG_SECONDS = TEST_TIMEOUT_SECONDS + 20.0


async def _run_and_check(function, arguments):
    reports = []
    asyncio.get_running_loop().set_exception_handler(
        lambda loop, context: reports.append(context)
    )
    # asyncio.timeout, not wait_for: on Python 3.11 wait_for runs the test in a
    # task of its own, and the check for leftover tasks below would then find
    # this one still waiting for it.
    async with asyncio.timeout(TEST_TIMEOUT_SECONDS):
        await function(**arguments)
    # Give callbacks that are already scheduled one turn to finish, and let
    # finished tasks nobody looked at be collected, which is when the loop
    # reports an exception that was never retrieved.
    await asyncio.sleep(0)
    gc.collect()
    await asyncio.sleep(0)
    if reports:
        messages = "; ".join(str(c.get("message") or c.get("exception")) for c in reports)
        pytest.fail(f"the event loop reported {len(reports)} problem(s): {messages}")
    current = asyncio.current_task()
    leftovers = [t for t in asyncio.all_tasks() if t is not current and not t.done()]
    if leftovers:
        names = ", ".join(sorted(t.get_name() for t in leftovers))
        pytest.fail(f"the test left {len(leftovers)} task(s) running: {names}")


@pytest.hookimpl(tryfirst=True)
def pytest_pyfunc_call(pyfuncitem):
    function = pyfuncitem.obj
    if not inspect.iscoroutinefunction(function):
        return None
    # The test's own signature (public API) says which fixtures it asked for.
    wanted = inspect.signature(function).parameters
    arguments = {name: pyfuncitem.funcargs[name] for name in wanted}
    faulthandler.dump_traceback_later(WATCHDOG_SECONDS, exit=True)
    try:
        asyncio.run(_run_and_check(function, arguments))
    finally:
        faulthandler.cancel_dump_traceback_later()
    return True


@pytest.fixture
def clock():
    return FakeClock()
