# cogbus

[![CI](https://github.com/Angiebio/cogbus/actions/workflows/ci.yml/badge.svg)](https://github.com/Angiebio/cogbus/actions/workflows/ci.yml)
[![Licence: Apache-2.0](https://img.shields.io/badge/licence-Apache--2.0-blue.svg)](LICENSE)
[![Python 3.11+](https://img.shields.io/badge/python-3.11%2B-blue.svg)](pyproject.toml)
[![Status: experimental](https://img.shields.io/badge/status-experimental-orange.svg)](#status)

**In-process publish/subscribe for long-running asyncio programs.** Nodes,
topics, retained state, wiring checks and supervision, in about 3,900 lines of
standard-library Python.

cogbus lets you build one program out of independent parts that never call each
other. Each part declares the topics it subscribes to and publishes on, and
the bus does the rest. On top of plain publish/subscribe it adds what
long-running loops turn out to need:

- **retained state** for parts that start late;
- **typed topics** that fail at the publisher;
- **a registry** that checks the wiring before anything runs;
- **a supervisor** that restarts what crashes.

The vocabulary is borrowed from ROS. The scope is one Python process.

## Installation

Python 3.11 or newer. There are no runtime dependencies. cogbus is not on PyPI
yet; install it from GitHub:

```
pip install git+https://github.com/Angiebio/cogbus.git
```

or from a clone, for development:

```
git clone https://github.com/Angiebio/cogbus.git
cd cogbus
pip install -e .
```

## Quickstart

```python
import asyncio
from cogbus import LoopNode, Message, MessageBus

class Shout(LoopNode):
    NAME = "shout"
    SUBSCRIBES_TO = ["chat/input"]
    PUBLISHES_TO = ["chat/response"]

    async def process(self, message):
        return message.reply("chat/response", {"text": message.payload["text"].upper()})

async def main():
    bus = MessageBus()

    async def show(message):
        print(f"{message.source} says: {message.payload['text']}")

    bus.subscribe("chat/response", show)
    node = Shout(bus)
    await bus.start()
    await node.start()
    await bus.publish(Message("chat/input", {"text": "hello, bus"}))
    await bus.drain()          # wait until everything queued has been delivered
    await node.stop()
    await bus.stop()

asyncio.run(main())
```

```
shout says: HELLO, BUS
```

`Shout` never learns who sent the message or who reads the answer. You can add
a second listener, replace the sender or restart the node, and nothing else
changes.

### State for latecomers

Some topics carry state, not events. Declare one as retained, and a part that
subscribes later is told the current value first:

```python
import asyncio
from cogbus import Message, MessageBus, TopicRegistry

topics = TopicRegistry()
MOOD = topics.declare("agent/mood", schema={"label": str}, retained=True)

async def main():
    bus = MessageBus(topics=topics, strict_topics=True)
    await bus.start()
    await bus.publish(Message(MOOD, {"label": "curious"}))
    await bus.drain()

    async def latecomer(message):
        print(f"joined late, and was told: {message.payload['label']}")

    await bus.subscribe_with_retained(MOOD, latecomer, name="latecomer")
    await bus.drain()
    await bus.stop()

asyncio.run(main())
```

```
joined late, and was told: curious
```

A larger example, [examples/pipeline.py](examples/pipeline.py), puts a
sensor, a loop and a store together. It checks the wiring and draws it as a
Mermaid diagram, then lets the supervisor restart the sensor after it fails
partway through.

## Concepts

| Primitive | What it is | In code |
|-----------|------------|---------|
| **Node** | A part that does one thing and declares its wiring | `LoopNode`, `StoreNode`, `SensorNode` |
| **Topic** | A named channel, such as `sensor/temperature` | a string, optionally declared in a `TopicRegistry` |
| **Message** | An immutable envelope with a payload | `Message(topic, payload)` |

One rule holds it together: **nodes do not call each other. They publish and
subscribe.**

- A **LoopNode** processes: a message comes in, work happens, a message goes out.
- A **StoreNode** holds: it answers write, read and delete requests.
- A **SensorNode** observes: it samples the world on a timer and reports.

[docs/CONCEPTS.md](docs/CONCEPTS.md) covers each of these in depth.

## Features

- **Wildcard subscriptions** with a small, exact grammar: `chat/*` matches one
  segment, `chat/**` everything below, and `**` everything.
- **Retained topics.** The last message on a state topic is kept for
  subscribers that arrive later, like a latched topic in ROS 1, transient-local
  durability in ROS 2, or a retained message in MQTT.
- **Typed topics.** Declare a payload schema once. A publish that doesn't fit
  raises at the publisher, not three nodes downstream.
- **Priorities and time to live.** Urgent messages go first, and expired ones
  are dropped.
- **Error isolation.** A failing subscriber never disturbs the others.
- **Wiring checks.** `NodeRegistry.validate_topology()` reports subscribers
  nobody publishes to, publishers nobody hears, and undeclared topics, before
  anything runs. `to_mermaid()` draws the result.
- **Supervision.** A node that fails is restarted with exponential backoff. A
  node that keeps failing has its circuit opened and is retried after a
  cooldown. A node that is busy but finishing nothing is reported as stuck.
- **Advisory budgets.** Per-loop quotas, in tokens, calls or cents, tell a loop
  to slow down at a soft limit and to stop at the quota. Nothing is enforced;
  a loop that asks before each round is governed by them.
- **Counters** on the bus for every fate a message can meet (delivered,
  rejected, expired, failed, timed out, cancelled), and a smaller set on each
  node. They are counts, not a per-message trace.

## When to use it, and when not to

cogbus fits when you have **several long-running asyncio loops in one
process** that must cooperate without knowing about each other. It was built
for an AI agent that runs for days, with a conversation loop, a background
reflection loop, memory writers and a few sensors on one event loop. It also
fits when you want to add, remove or restart parts without touching the
others, when some of what flows is state, or when you want to check the wiring
instead of finding a disconnected part at runtime.

Reach for something else in these cases:

| You need | Use |
|----------|-----|
| More than one process or machine | NATS, Redis, MQTT or ROS 2 |
| Messages that survive a crash, or delivery stronger than at-most-once | A durable broker, or Temporal |
| Durable multi-step workflows with retries and timers | Temporal |
| A language-model graph with checkpoints and human-in-the-loop pauses | LangGraph (it can run inside a node) |
| CPU-bound parallel work | Ray or `multiprocessing` |
| Robots and real time | ROS 2 |
| Two tasks and a queue | `asyncio.Queue` |

[docs/COMPARISON.md](docs/COMPARISON.md) compares these in detail, including
where the alternatives are simply better.

## Status

**0.1.0 is the first release, and it is experimental.** The design has been in
use inside the lab's own system since January 2026. This standalone port is
new and has no production use yet. Names and behaviour may change before 1.0,
and [CHANGELOG.md](CHANGELOG.md) will say when they do.

### Known limitations

These are the main ones to know before you start. The full list, with the
reasoning behind each, is in
[docs/DESIGN-NOTES.md, section 14](docs/DESIGN-NOTES.md#14-known-limitations).

- **One process, one event loop, no persistence.** If the process dies, every
  queued and retained message is lost.
- **Best-effort, at-most-once delivery.** A message can expire, be refused
  when its queue is full (`publish()` returns `False`), or be lost to a
  failing handler or a shutdown. Publishers are never slowed down.
- **Sequential dispatch.** Messages are delivered one at a time, in order
  within a priority. A slow handler delays everything behind it, so set
  `handler_timeout` or hand long work to a task of your own.
- **The supervisor shares the process it watches.** It can't rescue a dead
  process, or interrupt code that blocks the event loop.
- **Eager task scheduling is not supported.** No task cogbus creates may run
  before `create_task` returns. The bus, nodes and supervisor refuse the
  standard eager task factories when they start, but that check is
  best-effort: a custom factory, or eager execution switched on later, can get
  past it.

### Review and testing

Before release, the code went through seven rounds of independent review
focused on concurrency and lifecycle defects. The reviewers were AI models
working from the code and the tests. Each defect fixed in response is pinned by
a regression test, and what is still open is in the design notes linked
above. CI runs the suite on Python 3.11 to 3.14 on Linux, macOS and Windows,
and smoke-tests the built wheel.

## Documentation

- [Concepts](docs/CONCEPTS.md): nodes, topics, messages, retained state and supervision
- [Comparison](docs/COMPARISON.md): ROS 2, LangGraph, Temporal, Ray, asyncio queues, NATS and Redis
- [Design notes](docs/DESIGN-NOTES.md): decisions, limits, known limitations, and what is not built yet
- [Origin](docs/ORIGIN.md): why a small research lab built this
- [Examples](examples/): `echo.py` and `pipeline.py`

## Development

```
git clone https://github.com/Angiebio/cogbus.git
cd cogbus
python -m venv .venv
.venv/bin/python -m pip install pytest        # Windows: .venv\Scripts\python
.venv/bin/python -m pytest
```

The tests need only pytest, and they run from a fresh clone without
installing the package. The suite takes a few seconds. Supervisor, budget and
pending-request timing is tested with a clock the tests move by hand, and
lifecycle races are searched for by a seeded interleaving explorer
(`tests/interleavings.py`).

Contributions are welcome; see [CONTRIBUTING.md](CONTRIBUTING.md).

## About

cogbus is maintained by [The Real Cat AI Labs](https://therealcat.ai), a small
nonprofit research lab studying long-running AI agents with persistent memory.
It began as the internal wiring of the lab's own system, after too many
features were built and tested but never connected to anything.
[docs/ORIGIN.md](docs/ORIGIN.md) tells that story.

Questions, or anything you'd rather not raise in a public issue:
innovate@therealcat.ai. To report a security problem, please follow
[SECURITY.md](SECURITY.md).

## Licence

Apache License 2.0; see [LICENSE](LICENSE) and [NOTICE](NOTICE).
Copyright 2026 Angela N Johnson.
