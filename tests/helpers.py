"""Small helpers shared by the tests. Nothing here is part of the package."""

import asyncio
import contextlib


class FakeClock:
    """A clock the test moves by hand, so nothing has to sleep to test a timeout."""

    def __init__(self, start=1000.0):
        self.now = start

    def __call__(self):
        return self.now

    def advance(self, seconds):
        self.now += seconds


class Recorder:
    """An async handler that remembers every message it is given."""

    def __init__(self):
        self.messages = []

    async def __call__(self, message):
        self.messages.append(message)

    @property
    def topics(self):
        return [m.topic for m in self.messages]

    @property
    def payloads(self):
        return [dict(m.payload) for m in self.messages]


@contextlib.asynccontextmanager
async def running(bus):
    """Start a bus for the duration of a ``async with`` block."""
    await bus.start()
    try:
        yield bus
    finally:
        await bus.stop()


async def eventually(predicate, timeout=2.0, interval=0.005):
    """Wait until ``predicate()`` is true. Fails the test if it never is."""
    deadline = asyncio.get_running_loop().time() + timeout
    while not predicate():
        if asyncio.get_running_loop().time() > deadline:
            raise AssertionError("condition was not met in time")
        await asyncio.sleep(interval)


def leftover_tasks():
    """Tasks still alive apart from the one asking. After a clean shutdown: none."""
    current = asyncio.current_task()
    return [task for task in asyncio.all_tasks() if task is not current and not task.done()]
