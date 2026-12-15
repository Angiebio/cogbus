"""Sensor -> loop -> store, with typed topics, retained state and a supervisor.

    thermometer (SensorNode)  takes a reading every 20 ms
    smoother    (LoopNode)    keeps a moving average and publishes it as state
    history     (StoreNode)   remembers every average and answers questions

Part of the way through, the thermometer loses its instrument and declares
itself failed. The supervisor notices, waits out the backoff and restarts it.
Nothing else in the system knows or cares that this happened.

Run it, after `pip install -e .` from the repository root (see README.md):

    python examples/pipeline.py

The example imports the package the way your own code would, so it needs
the package installed; it does not reach into src/ by itself.
"""

import asyncio
import collections
import itertools

from cogbus import (
    LoopNode,
    LoopSupervisor,
    Message,
    MessageBus,
    NodeRegistry,
    SensorNode,
    StoreNode,
    TopicRegistry,
)

# Every topic the system speaks, declared once. The bus will refuse anything else.
topics = TopicRegistry()


class T:
    RAW = topics.declare("sensor/temperature", schema={"celsius": float})
    AVERAGE = topics.declare(
        "climate/average",
        schema={"celsius": float, "samples": int},
        retained=True,          # state: late subscribers are told the current value
    )
    QUERY = topics.declare("climate/query")
    RESULT = topics.declare("climate/result", schema={"count": int})


class Thermometer(SensorNode):
    NAME = "thermometer"
    PUBLISHES_TO = [T.RAW]
    SAMPLE_INTERVAL = 0.02

    def __init__(self, bus):
        super().__init__(bus)
        self._readings = itertools.cycle([20.0, 20.5, 21.0, 20.5])
        self._unplugged_once = False

    async def sample(self):
        if self.stats.samples == 5 and not self._unplugged_once:
            self._unplugged_once = True
            await self.fail("the instrument came unplugged")
            return None
        return Message(T.RAW, {"celsius": next(self._readings)})


class Smoother(LoopNode):
    NAME = "smoother"
    SUBSCRIBES_TO = [T.RAW]
    PUBLISHES_TO = [T.AVERAGE]

    def __init__(self, bus):
        super().__init__(bus)
        self._window = collections.deque(maxlen=4)

    async def process(self, message):
        self._window.append(message.payload["celsius"])
        average = sum(self._window) / len(self._window)
        return message.reply(T.AVERAGE, {"celsius": average, "samples": len(self._window)})


class History(StoreNode):
    NAME = "history"
    WRITE_TOPICS = [T.AVERAGE]
    READ_TOPICS = [T.QUERY]
    PUBLISHES_TO = [T.RESULT]

    def __init__(self, bus):
        super().__init__(bus)
        self.rows = []

    async def write(self, message):
        self.rows.append(message.payload["celsius"])

    async def read(self, message):
        latest = self.rows[-1] if self.rows else None
        return message.reply(T.RESULT, {"count": len(self.rows), "latest": latest})


async def main():
    bus = MessageBus(topics=topics, strict_topics=True)
    registry = NodeRegistry(topics=topics)
    for node in (Thermometer(bus), Smoother(bus), History(bus)):
        registry.register(node)

    # Check the wiring before anything runs. The question and the answer cross
    # the edge of the map (this script asks; this script listens), so say so.
    problems = registry.validate_topology(
        external_publishers=[T.QUERY], external_subscribers=[T.RESULT]
    )
    if problems:
        raise SystemExit("\n".join(str(problem) for problem in problems))
    print(registry.to_mermaid())
    print()

    supervisor = LoopSupervisor(bus=bus, check_interval=0.02, initial_backoff=0.05)
    for node in registry.all():
        supervisor.register(node)

    restarted = asyncio.Event()

    async def on_restart(message):
        print(f"supervisor restarted {message.payload['node']!r} "
              f"after {message.payload['after_seconds']}s")
        restarted.set()

    bus.subscribe(supervisor.TOPIC_RESTART, on_restart, name="console")

    await bus.start()
    await registry.start_all()          # stores, then loops, then sensors
    await supervisor.start()

    await asyncio.wait_for(restarted.wait(), timeout=10)
    await asyncio.sleep(0.1)            # let a few more readings flow

    # A subscriber that arrives now is told the current average first, ahead
    # of anything published after it subscribed.
    async def late(message):
        print(f"late subscriber is told the average is {message.payload['celsius']:.2f} C")

    subscription = await bus.subscribe_with_retained(T.AVERAGE, late, name="latecomer")
    await bus.drain()                   # the replay travels through the dispatcher
    bus.unsubscribe(subscription)

    # Ask the store a question over the bus, and wait for the answer.
    answer = asyncio.get_running_loop().create_future()

    async def on_result(message):
        if not answer.done():
            answer.set_result(message)

    bus.subscribe(T.RESULT, on_result, name="asker")
    await bus.publish(Message(T.QUERY, {}))
    result = await asyncio.wait_for(answer, timeout=10)
    print(f"history holds {result.payload['count']} averages")

    health = supervisor.get_system_health()
    print(f"system healthy: {health['healthy']}, restarts: {health['stats']['total_restarts']}")

    await supervisor.stop()             # first: no restart of its own under way as we stop
    await registry.stop_all()
    await bus.stop()


if __name__ == "__main__":
    asyncio.run(main())
