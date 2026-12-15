# Concepts

Three primitives and one rule. Everything else in the package is a consequence.

    Node      a part that does one thing and declares its wiring
    Topic     a named channel
    Message   what travels on a topic

    The rule: nodes do not call each other. They publish and subscribe.

## Why the rule

When component A calls component B, A has to know that B exists, where it
lives, what its method is called and what happens if it is missing. Add a
third component that also cares about the same event and you edit A again.
After a dozen components, every change touches several files and nobody can
say what is connected to what.

When A publishes on a topic instead, A knows one string. Who listens, whether
anybody listens, and how many there are is no longer A's business. You pay for
this with indirection: you can no longer follow the flow by reading one file.
The registry (below) exists to pay that cost back, by giving you a map and
checking it.

## Messages

```python
Message(
    topic="sensor/temperature",
    payload={"celsius": 21.5},
    priority="normal",       # low, normal, high, urgent
    ttl_seconds=None,        # drop it if it waits in the queue longer than this
)
```

| Field | Meaning |
|-------|---------|
| `topic` | Where it is going |
| `payload` | Your data: a mapping, read-only at the top level |
| `priority` | Order of delivery; higher first |
| `ttl_seconds` | Longest useful wait in the queue |
| `source` | The node that published it (filled in for you) |
| `trace_id` | A correlation id for a chain of messages |
| `timestamp` | Wall-clock creation time |

The envelope and the top level of its payload are immutable. One object is
handed to every subscriber, so nobody can change those under anybody else;
nested lists and dicts inside the payload are shared, not copied, so treat
them as read-only too. When you need a plain dict (to modify
it, or to pass to `json.dumps`), copy it: `dict(message.payload)`.

**Keep the thread.** When a node answers a message, build the answer with
`message.reply(topic, payload)`. The reply keeps the `trace_id`, so a single
piece of work can be followed through five nodes, provided your own logging
records it. (The framework's own log lines name the topic and the handler,
not the trace id.)

## Topics

A topic name is two or more segments joined by `/`, by convention
`domain/action`: `chat/input`, `state/mood`, `task/completed/job-42`.

Subscriptions may use patterns:

| Pattern | Matches | Does not match |
|---------|---------|----------------|
| `chat/input` | `chat/input` | anything else |
| `chat/*` | `chat/input`, `chat/response` | `chat/room/input` |
| `*/error` | `chat/error`, `memory/error` | `chat/input` |
| `chat/**` | `chat/input`, `chat/room/input` | `memory/query` |
| `**` | every topic | |

Matching is case-sensitive on every platform.

### Events and state

This distinction decides more designs than any other.

- An **event** is something that happened: a message arrived, a job finished.
  It happens once. Whoever was not listening missed it, and that is correct.
- **State** is something that is true: the current mood, the current
  configuration, whether the system is healthy. It stays true until it changes.

Ask "what happened?" and you want an event. Ask "what *is* it?" and you want
state. State belongs on a **retained topic**: the bus keeps the last message
and hands it, through the dispatcher and ahead of anything newer, to anyone
who subscribes later with `subscribe_with_retained` (nodes do this when they
start). A plain `subscribe` receives only what is published after it.

```python
await bus.publish(Message("state/mood", {"mood": "curious"}), retain=True)

# ...much later, a new component arrives:
await bus.subscribe_with_retained("state/mood", handler)   # current value arrives first
```

Without retention, every component that starts late needs a second code path
that goes and asks for the current value. With it, there is one path:
subscribe, and be told.

### Declaring topics

A `TopicRegistry` is one place to write down the topics your system speaks:

```python
topics = TopicRegistry()

class T:
    TEMPERATURE = topics.declare("sensor/temperature", schema={"celsius": float})
    MOOD = topics.declare("state/mood", retained=True)

bus = MessageBus(topics=topics, strict_topics=True)
```

With the registry attached, the bus

- checks each payload against the topic's schema when it is published;
- retains state topics without anyone passing `retain=True`;
- and, if `strict_topics=True`, refuses any topic that was never declared.

The last one turns the classic pub/sub bug, a typo in a topic string that
silently delivers to nobody, into an immediate exception.

## The bus

```
 publish(message)
      |
      |  topic well-formed?  declared?  payload fits?   -> otherwise raise, to the publisher
      |  queue for this priority has room?              -> otherwise return False
      v
 [urgent] [high] [normal] [low]       four bounded queues
      |
      v
 dispatcher: highest priority first, one message at a time
      |
      |  waited longer than its TTL?   -> dropped, counted as expired
      |  nobody subscribed?            -> counted as undelivered
      v
 every matching subscription made before the message was accepted is called;
 a failure in one is logged and counted, and never reaches the others
```

`await bus.drain()` waits until the queues are empty and every dispatch
triggered along the way has completed or overrun `handler_timeout`. (A handler
that overran and is still finishing, or a task a handler started, may outlive
it.) Use it in tests and at shutdown where you
would otherwise sleep and hope.

`bus.stats()` tells you what became of every message.

## Nodes

A node declares its wiring as class attributes and implements one method.

```
            LoopNode                    StoreNode                    SensorNode
       processes things               holds things               observes things

   in --> [ process ] --> out   write/read/delete --> [ ] --> result   [ sample ] --> reading
                                                                        (on a timer)
```

**LoopNode.** Implement `process(message)`. Return a message to publish it, or
`None`.

**StoreNode.** List `WRITE_TOPICS`, `READ_TOPICS` and `DELETE_TOPICS`, and
implement `write`, `read` and `delete`. Routing follows the declaration.

**SensorNode.** Implement `sample()`; after each reading the sensor waits
`SAMPLE_INTERVAL` seconds before the next (a fixed delay, so the period is the
reading time plus the interval). A sensor may also react to messages by implementing `process`.

### The wiring is a promise

`SUBSCRIBES_TO` and `PUBLISHES_TO` are checked. A node that publishes on a topic
missing from its `PUBLISHES_TO` raises `UndeclaredPublishError`. This is
deliberate strictness. The map of the system is drawn from these declarations,
and a map is only useful if nothing can step off it.

### Life of a node

```
   CREATED --start()--> RUNNING --stop()--> STOPPED
                           |                   |
                           |                start()
                        fail() or              |
                      start() raises           v
                           |                RUNNING
                           v
                        FAILED --start()--> RUNNING
```

- `start()` runs your `on_start()`, then subscribes, then queues the retained
  values it is owed (the bus delivers them first). Nothing reaches `process`
  before `on_start` has finished. If anything fails, the subscriptions are
  rolled back and the node is FAILED. While it runs, the node is STARTING.
- `stop()` unsubscribes, lets work in hand finish for up to `STOP_GRACE`
  seconds (results finished in that time are still published), cancels the
  rest, and only then runs your `on_stop()`, which may not publish. While it
  runs, the node is STOPPING. Stopping a FAILED node makes it STOPPED.
- `fail(error)` is how a node says "I cannot continue". It is different from an
  exception in `process`, which is one bad message, counted and survived.
- `start()` takes its turn: it waits for a start or a cleanup under way.
  `stop()` and `fail()` act the moment they are called: a stop called while
  `on_start` runs is carried out as soon as it finishes, and a start still
  waiting for its turn when `stop()` is called never begins (the owner's last
  word wins). Cancelling the caller of `stop()` gives up the waiting, never the
  stop. `fail()` on a node that is starting or stopping only records the
  error. Work left over from an ended lifetime can neither publish nor start,
  stop or fail the node. docs/DESIGN-NOTES.md, sections 5a and 5b, has the rules.

STOPPED and FAILED are separate states so that a supervisor can restart what
broke and leave alone what you switched off.

### Asking a question over topics

Pub/sub has no return address, so request and reply needs a correlation id and
a timeout. `PendingRequests` provides both:

```python
class Asker(LoopNode):
    NAME = "asker"
    SUBSCRIBES_TO = ["chat/input", "memory/result"]
    PUBLISHES_TO = ["memory/query", "chat/response"]

    def __init__(self, bus):
        super().__init__(bus)
        self.pending = PendingRequests(timeout_seconds=30)

    async def process(self, message):
        if message.topic == "chat/input":
            request_id = self.pending.track({"text": message.payload["text"]})
            return message.reply("memory/query", {"request_id": request_id})

        entry = self.pending.pop(message.payload.get("request_id"))
        if entry is None:
            return None                      # too late, or not ours
        context, _ = entry
        return message.reply("chat/response", {"text": context["text"]})
```

Requests that are never answered are forgotten once the timeout has passed,
so a responder that crashed does not leak memory in everyone who asked it
something. Expiry is lazy: stale entries are dropped (and counted in
`pending.expired`) the next time `track`, `pop` or `len` is called. Nothing
runs on a timer.

## The registry

```python
registry = NodeRegistry(topics=topics)
registry.register(Thermometer(bus))
registry.register(Smoother(bus))
registry.register(History(bus))

problems = registry.validate_topology()
await registry.start_all()        # stores, then loops, then sensors
...
await registry.stop_all()         # the reverse
```

`start_all()` and `stop_all()` speak to every node registered at the moment
they are called, as if you had called `start()` or `stop()` on each then. A
later word wins, whether you give it to one node or to all of them, and a
failed `start_all()` closes only the lives it opened (DESIGN-NOTES, 5c).

`validate_topology()` returns a list of findings:

| Finding | Meaning |
|---------|---------|
| `ORPHAN_SUBSCRIBER` | A node listens on a topic that nothing publishes |
| `DEAD_LETTER` | A node publishes on a topic that nothing listens to |
| `UNKNOWN_TOPIC` | A node names a topic missing from the `TopicRegistry` |

Run it at startup, or in a test, and fail on a non-empty list. Edges that leave
the map (an HTTP handler that publishes, a websocket that listens) are named
with `external_publishers=` and `external_subscribers=`.

`registry.to_mermaid()` draws the system. `node.describe()["connections"]`
counts the channels that meet at a node: a two is a pipe, and a seven is a hub
you should look at twice.

## The supervisor

```python
supervisor = LoopSupervisor(bus=bus)
for node in registry.all():
    supervisor.register(node)
await supervisor.start()
```

| Health | Meaning | What the supervisor does |
|--------|---------|--------------------------|
| `HEALTHY` | Running, nothing wrong | Nothing |
| `DEGRADED` | Errors are accumulating | Reports it |
| `STUCK` | Busy, and has finished nothing for too long | Reports it |
| `CRASHED` | The node failed, or could not start | Restarts it, with growing delays |
| `CIRCUIT_OPEN` | Too many errors or failed restarts | Takes the node off the bus (FAILED); retries after a cooldown unless you stopped it meanwhile |
| `STOPPED` | Stopped on purpose | Nothing |
| `UNKNOWN` | Registered but never started | Nothing |

Ask it things: `get_system_health()` for the whole picture,
`get_node_health(name)` for one node, `should_run(name)` before a self-driving
loop takes its next turn. If you gave it a bus, it also publishes
`supervisor/health` (retained), `supervisor/restart`, `supervisor/circuit_open`
and friends, so a dashboard is just another subscriber.

## Budgets

A `ResourceBudget` gives each loop a quota of whatever you count (tokens,
calls, cents) per window. Past a soft limit the loop is THROTTLED and should do
the cheaper version of its work. At the quota it is SUSPENDED until the window
rolls over. The budget advises. It does not enforce.

```python
budget = ResourceBudget()
budget.register("reflection", quota=200_000, window_seconds=3600)
supervisor = LoopSupervisor(bus=bus, budget=budget)

# each round of the reflection loop:
if not supervisor.should_run("reflection"):     # suspended, or circuit open
    return
...
await supervisor.record_usage("reflection", tokens_used)
```

## Putting it together

```python
bus = MessageBus(topics=topics, strict_topics=True)
registry = NodeRegistry(topics=topics)
supervisor = LoopSupervisor(bus=bus)

for node in (History(bus), Smoother(bus), Thermometer(bus)):
    registry.register(node)
    supervisor.register(node)

assert not registry.validate_topology()

await bus.start()
await registry.start_all()
await supervisor.start()
...
await supervisor.stop()       # first: no restart or take-down under way while nodes stop
await registry.stop_all()
await bus.stop(drain=True)
```

## Habits that go with the design

- **Wiring is the work.** A component is not finished when it passes its own
  tests. It is finished when `validate_topology()` is clean and you have seen a
  message arrive at the other end.
- **Fail loud.** Let exceptions out of `process`. The bus logs them once and
  protects the other subscribers. An `except: pass` hides the failure from
  everything that could have told you about it.
- **Do not hold references between nodes.** If a node needs something from
  another, that is a topic waiting to be named.
- **Do not block.** One thread runs everything. Synchronous work that takes
  long freezes every node and the supervisor too.
- **Keep handlers short.** Dispatch is sequential, so a slow handler delays
  every message behind it. See DESIGN-NOTES.md, section 2.
