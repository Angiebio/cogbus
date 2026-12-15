# cogbus

**A small ROS-inspired node, topic and bus framework for long-running asyncio loops. Standard library only.**

> Status: `0.1.0`, the first release, and experimental. Licence: Apache-2.0.
> The design has months of use inside the lab's own system; this standalone
> package is new and has no production use yet.

cogbus is an in-process framework for building one program out of independent
parts that talk only by publishing and subscribing to named topics. On top of
plain publish/subscribe it adds what long-running loops turn out to need:
retained state for parts that start late, typed topics, a registry that checks
the wiring before anything runs, and a supervisor that restarts what crashes.

It is about 3,600 lines of Python including comments, has no dependencies, and
is meant to be read in an afternoon.

## Quickstart

Python 3.11 or newer. From a clone of this repository:

```
pip install -e .
```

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

`Shout` never learns who sent the message or who reads the answer. That is the
whole idea: you can add a second listener, replace the sender, or restart the
node, and nothing else has to change.

## The three primitives

| Primitive | What it is | In code |
|-----------|------------|---------|
| **Node** | A part that does one thing and declares its wiring | `LoopNode`, `StoreNode`, `SensorNode` |
| **Topic** | A named channel, like `sensor/temperature` | a string; optionally declared in a `TopicRegistry` |
| **Message** | What travels: an immutable envelope with a payload | `Message(topic, payload)` |

and one rule, borrowed from robotics: **nodes do not call each other. They
publish and subscribe.**

Nodes come in three kinds, because that is how the work divides:

- a **LoopNode** processes things: a message comes in, work happens, a message goes out;
- a **StoreNode** holds things: it answers write, read and delete requests;
- a **SensorNode** observes things: it samples the world on a timer and reports.

## What you get

- **Wildcard subscriptions** with a small, exact grammar: `chat/*` (one
  segment), `chat/**` (everything below), `**` (everything).
- **Retained topics.** The last message on a state topic is kept and handed to
  anyone who subscribes later with `subscribe_with_retained`, as ROS 1
  latches a topic (ROS 2: transient-local durability) or MQTT retains a
  message. Nodes do this when they start: a restarted node is handed the
  present state through the bus, ahead of anything newer.
- **Typed topics.** Declare a topic's payload once; a publish that does not
  fit raises at the publisher, not three nodes downstream.
- **Priorities and time to live.** Urgent messages overtake; stale ones are dropped.
- **Error isolation.** One failing subscriber never disturbs the others.
- **A registry that checks the wiring.** It reports subscribers nobody
  publishes to, publishers nobody hears, and undeclared topics, before
  anything runs, and it can draw the system as a Mermaid diagram.
- **A supervisor.** A node that fails (it calls `fail()`, or its start raises)
  is restarted with exponential backoff; an exception on one message is an
  error, counted and survived, not a crash. Nodes that keep failing have their
  circuit opened and are retried after a cooldown; nodes that are busy but
  finishing nothing are reported as stuck.
- **Resource budgets.** Advisory per-loop quotas (tokens, calls, cents): past
  a soft limit a loop is told to slow down, at the quota to stop. Nothing is
  enforced; a loop that asks `supervisor.should_run(name)` before each round
  is governed by it.
- **Aggregate counters** on the bus for every fate a message and a handler
  call can meet (delivered, rejected, expired, failed, timed out, cancelled,
  cut off at shutdown); each node keeps a smaller set of its own. They
  are counts, not a per-message trace.

A larger example, [examples/pipeline.py](examples/pipeline.py), wires a sensor,
a loop and a store together, kills the sensor part of the way through and lets
the supervisor bring it back:

```mermaid
flowchart LR
    n0{{"thermometer"}}
    n1(["smoother"])
    n2[("history")]
    n0 -- "sensor/temperature" --> n1
    n1 -- "climate/average" --> n2
```

(The diagram is printed by the example itself, from `registry.to_mermaid()`.
After `pip install -e .`, run it with `python examples/pipeline.py`.)

## When to use it

- You have **several long-running asyncio loops in one process** that must
  cooperate without knowing about each other. The case it was built for is an
  AI agent that runs for days: a conversation loop, a background reflection
  loop, memory writers and a handful of sensors, all sharing one event loop.
- You want to **add, remove or restart a part** without editing the others.
- Some of what flows is **state rather than events**, and parts that start
  late need the current value.
- You want to **see and check the wiring** instead of discovering at runtime
  that a component was never connected.
- You want something **small enough to own**: no broker, no dependencies, no
  code generation.

## When not to use it

- **More than one process or machine.** Use NATS, Redis, MQTT or ROS 2. This
  bus lives in one event loop and has no network transport.
- **Messages that must survive a restart**, or any guarantee stronger than
  best-effort, at-most-once delivery (a message can expire, be shed when a
  queue is full, or be lost to a failing handler or a shutdown). Use a
  durable broker, or Temporal.
- **Durable multi-step workflows** with retries, timers and history. Use Temporal.
- **Orchestrating a language-model graph** with checkpoints and
  human-in-the-loop pauses. Use LangGraph; you can still run it inside a node.
- **CPU-bound parallel work.** Use Ray or `multiprocessing`.
- **Robots and real time.** Use ROS 2, which this borrows its vocabulary from.
- **Two tasks and a queue.** Use `asyncio.Queue`. You do not need a framework.

[docs/COMPARISON.md](docs/COMPARISON.md) goes through each of these properly,
including where the alternatives are simply better.

## Limits you should know before you start

- **One process, one event loop, no persistence.** A crash of the process
  loses every queued and retained message.
- **No backpressure.** Each priority has a bounded queue. When it is full,
  `publish()` returns `False` and the message is not accepted. Publishers are
  never slowed down.
- **A subscription hears only what is published after it** (a retained
  value, replayed first, is the exception). A stopping node may still publish
  results finished within its `STOP_GRACE`, and nothing after.
- **Dispatch is sequential.** Messages are delivered one at a time, first in,
  first out within a priority, and the next one waits until every subscriber
  of the current one has finished or overrun `handler_timeout`. A handler that
  awaits a 30-second model call delays everything behind it. Set
  `handler_timeout`, or hand long work to a task of your own.
- **The supervisor shares the process it watches.** It cannot rescue a dead
  process or interrupt code that blocks the event loop without awaiting.
- **Young code.** The design has months of use inside the lab's own system;
  none of this standalone code has production use. It is a port, not a copy,
  and it is new; treat it as experimental. It has been tested on Python
  3.11, 3.12 and 3.13 on Windows; the CI matrix (3.11 to 3.14 on Linux, macOS
  and Windows) is written and has not run yet.

[docs/DESIGN-NOTES.md](docs/DESIGN-NOTES.md) explains each limit and why it is there.

## Known limitations in 0.1.0

Seven independent reviews looked for concurrency and lifecycle defects before
release. These are what is still open, on purpose and in writing
(docs/DESIGN-NOTES.md, section 14, has the detail):

- **Eager task scheduling is not supported, and its refusal is best-effort.**
  cogbus needs non-eager task scheduling for as long as it runs: no task it
  creates may run before `create_task` returns. `MessageBus.start()`,
  `BaseNode.start()`, `LoopSupervisor.start()` and `check_once()` raise
  `FrameworkError` on a loop using the standard eager factories (Python 3.12
  and later) or any factory that runs their probe task eagerly. The check is
  best-effort and cached by factory identity; a selective or stateful
  factory, or eager execution switched on after startup, can get past it.
- **Shutting down from a handler:** hand the stop to a task of your own and
  return. `bus.stop()` from a handler cancels that handler, and
  `bus.stop(drain=True)` from a handler waits for itself.
- **Stop the nodes after the supervisor.** `supervisor.stop()` cannot hold
  back a restart whose `on_start` swallows the cancellation; that node can be
  left running.
- **A cleanup has no deadline unless it is a supervisor's.** A node whose
  `on_stop` never returns holds up every later `start()` and `stop()` of it.
- **Late handlers are not capped.** A handler that overruns `handler_timeout`
  and ignores cancellation keeps running while later messages start new
  handler tasks. They are counted (`late_handlers`) and waited for at
  shutdown, but nothing quarantines or limits them.
- **Bulk registry calls give way to later ones.** An overtaken `start_all` or
  `stop_all` is not interrupted: it lets the node it is on finish, then skips
  the rest. That can be before or after the later call has finished, and a
  `start_all` whose current node fails still raises, so wait for the latest
  call to know the outcome. A supervisor may restart a crashed node that a
  `stop_all` has not reached yet (it is stopped when the `stop_all` gets
  there).
- **Cancelling `stop_all()` ends the traversal.** Stops already issued stand,
  but nodes it has not reached are left untouched. Keep the shutdown task and
  await it, or call `stop_all()` again.
- **Bulk calls check membership by object identity.** Before each node, a
  bulk call asks whether that very object is still registered. Unregistering
  and re-registering the same object does not take it out of an earlier
  call's plan.
- **Budget events can arrive out of order.** Each event describes the
  `record_usage()` call that made it, but concurrent calls can finish
  delivering their events in any order through an `on_event` sink that
  awaits. The events are not a serialised feed of the current state;
  serialise reporting when ordering matters.
- **The interleaving hunter** (`tests/interleavings.py`) judges what a bulk
  call does at each node it reaches; it does not establish that the call
  reaches every node it should. It does not cover hooks that never finish,
  budgets, retained-replay ordering beyond a few messages, node replacement
  in the supervisor, nested nodes, eager execution, or real I/O. Unit tests
  cover parts of this one call at a time: they check that bulk calls reach
  their nodes in the basic cases, the eager tests establish only that the
  standard eager factories are refused, and nothing in the suite tests
  integration with real I/O.

## Documentation

- [docs/CONCEPTS.md](docs/CONCEPTS.md): nodes, topics, messages, retained state, supervision
- [docs/COMPARISON.md](docs/COMPARISON.md): ROS 2, LangGraph, Temporal, Ray, asyncio queues, NATS and Redis
- [docs/DESIGN-NOTES.md](docs/DESIGN-NOTES.md): decisions, limitations, and what is not built
- [docs/ORIGIN.md](docs/ORIGIN.md): why a small research lab built this
- [examples/](examples/): `echo.py` and `pipeline.py` (install first:
  `pip install -e .`)
- [CHANGELOG.md](CHANGELOG.md) and [CONTRIBUTING.md](CONTRIBUTING.md)

## Development

```
python -m venv .venv
.venv/bin/python -m pip install pytest        # Windows: .venv\Scripts\python
.venv/bin/python -m pytest
```

The tests need only pytest and run from a fresh clone without installing the
package. They finish in a few seconds. Supervisor, budget and pending-request
timing is tested with a clock the tests move by hand; handler timeouts,
sensors and lifecycle races use short real timers.

## Where it comes from

cogbus was built by [The Real Cat AI Labs](https://therealcat.ai), a small
nonprofit research lab that studies long-running AI agents with persistent
memory. It began as the internal wiring of the lab's own system, after one too
many features that were built and tested and never connected to anything.
The story is in [docs/ORIGIN.md](docs/ORIGIN.md).

## Contact

Questions, ideas, or anything you would rather not put in a public issue:
innovate@therealcat.ai. To report a security problem, see
[SECURITY.md](SECURITY.md).

## Licence

Apache License 2.0. See [LICENSE](LICENSE) and [NOTICE](NOTICE).
Copyright 2026 Angela N Johnson.

We chose a permissive licence with an explicit patent grant so that anyone can
build on this, including other open-source projects under permissive licences,
and so that it sits easily beside the systems it borrows from: Ray, NATS and
most of ROS 2 are Apache-2.0 too (ROS 2 also carries code from ROS 1 under
BSD-3-Clause).
