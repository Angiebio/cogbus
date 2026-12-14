# How cogbus compares

This page tries to be the one you would want to find before choosing. It says
what each alternative is for, where cogbus fits beside it, and where the
alternative is simply better. In most rows the honest answer is "they solve a
different problem, and you may want both".

Descriptions of other projects reflect our understanding of them in 2026.
These points were checked against the projects' own documentation on 8
December 2026: ROS 2 durability and real-time, LangChain and LangGraph's two
APIs, Temporal's event history and activity retries, Ray actor restarts,
`asyncio.Queue` bounds, NATS JetStream and subjects, MQTT's `#`, Redis
Pub/Sub delivery, and AutoGen Core's topic model. The rest was written from
experience and memory. These projects move quickly: check their docs before
you decide, and tell us where we have them wrong.

## The short version

| | Built for | Crosses processes | Survives a restart | Delivery | You operate |
|---|---|---|---|---|---|
| **cogbus** | Cooperating long-running loops in one asyncio process | No | No | At most once, first in first out within a priority, in memory | Nothing |
| **ROS 2** | Robots: many processes, machines and languages | Yes (DDS or Zenoh) | Late joiners get the last samples (`transient_local`) while the publisher lives; surviving the publisher's restart needs vendor persistence configured outside the standard QoS | Configurable QoS | A ROS 2 installation |
| **LangGraph** | Long-running, stateful agents expressed as a graph | No (a deployment product exists) | Yes, with persistence configured | Not a message system | A database for persistence, if you want durability |
| **Temporal** | Business processes that must finish | Yes | Yes, by design | Durable, retried, replayed | A Temporal service and its database |
| **Ray actors** | Parallel and distributed compute | Yes | Optional actor restarts (off by default); the actor's state must be recovered from your own checkpoints | Addressed method calls | A Ray cluster (or one local runtime) |
| **asyncio.Queue** | Handing work between tasks | No | No | Each item to one consumer; backpressure when bounded (`maxsize > 0`) | Nothing |
| **NATS** | Messaging between services | Yes | With JetStream | At most once; at least once with JetStream | A NATS server |
| **Redis Pub/Sub** | Lightweight broadcast between services | Yes | No (Streams: yes) | At most once | A Redis server |

Rule of thumb: cogbus is what you reach for when the answer to "how many
processes?" is one, the answer to "for how long?" is days, and the answer to
"how many moving parts?" is more than you can keep in your head.

## ROS 2

**What it is for.** ROS 2 is the standard middleware for robots. A robot is
many programs (drivers, planners, controllers) in several languages, often on
several computers, and ROS 2 gives them nodes, typed topics, services, actions,
parameters, a launch system, recording and replay, and a very large ecosystem.
Transport is DDS (or Zenoh), with quality-of-service settings per topic.

**What cogbus took from it.** The vocabulary and the central rule: nodes, topics,
messages, and "nodes do not call each other". Retained topics are ROS 1's
latched topics (in ROS 2, the `TRANSIENT_LOCAL` durability setting). The idea
that a node declares its publishers and subscribers up front, so the system can
be drawn, is ROS's too.

**Where ROS 2 is simply better.**
- Anything with more than one process, machine or language. cogbus has no transport.
- Message types. ROS 2 messages are defined in an interface language and
  compiled for every client language. cogbus checks required keys and Python types
  on a dict at publish time, which is far weaker.
- Quality of service: reliability, history depth, deadlines, liveliness. cogbus
  has one behaviour and a TTL.
- Tooling. `ros2 topic echo`, `rqt_graph`, `ros2 bag`: you can inspect, graph
  and replay a running system from outside. cogbus has `bus.stats()` and
  `registry.to_mermaid()`, from inside.
- Managed lifecycle nodes, hardware drivers, navigation, manipulation, and a
  path to real-time execution (which depends on the executor, your own code
  and a real-time operating system, not on ROS 2 alone). If you are building
  a robot, build it on ROS 2.

**Where cogbus fits.** You like the ROS way of structuring a system, but your
"robot" is a single Python process with no hardware, and installing a robotics
distribution to pass dicts between coroutines would be absurd. That was exactly
our situation. If your project later grows a body, a node that bridges cogbus
topics to `rclpy` is the natural seam; nothing in this package does that yet.

## LangGraph and LangChain

**What they are for.** LangChain provides building blocks for language-model
applications (models, prompts, tools, retrievers) and an agent harness of its
own (`create_agent`). LangGraph
comes from the same team, can be used without LangChain, and describes itself
as "a low-level orchestration framework for building, managing, and deploying
long-running, stateful agents". With its Graph API, which its documentation
recommends for new agents, an agent is expressed as a graph: nodes are
functions that read and update a shared state object, edges (including
conditional ones and cycles) decide what runs next, and the state can be
persisted at every step, which gives you durable execution, pause and resume,
human approval in the middle of a run, and replay. Its Functional API offers
the same persistence and human-in-the-loop features around ordinary functions
(`@entrypoint`, `@task`), with plain control flow and no shared state schema.

**The real difference.** LangGraph is *orchestration*: it owns the control
flow of a run (a graph with shared state, or plain functions under the
Functional API), and runs can be paused, persisted and resumed.
cogbus is *choreography*: there is no graph and no shared state. Parts live for
as long as the process does and react to what appears on topics. LangGraph
answers "what happens next for this agent?". cogbus answers "which parts of my
system are alive, and who hears what?".

**Where LangGraph is simply better.**
- Anything specific to language models: tool calling, token streaming,
  structured output, tracing.
- Checkpoints. A LangGraph run can be stopped and resumed days later on another
  machine. A cogbus system that stops has forgotten everything in flight.
- Human-in-the-loop interrupts and replay ("time travel") for debugging a run.
- Explicit control flow. If your logic is "do A, then B or C depending on the
  result, loop until done", say so with edges, or as plain code with the
  Functional API. Expressing a strict sequence as
  a chain of topics is possible, and it is worse: the order is implicit and
  spread over several files.

**Where cogbus fits.** Around the runs, not inside them. A long-lived agent is
more than one task: something has to notice that a human has gone quiet, decide
that it is time to reflect, write a memory, keep a state value current for
whoever needs it, and restart the part that fell over at night. That is the
layer cogbus is for. The two compose well: call a LangGraph graph from inside a
`LoopNode.process`. cogbus is also the lighter choice when you want no
dependencies at all.

## Temporal

**What it is for.** Temporal is durable execution. You write a workflow as
ordinary code; the Temporal service keeps a durable event history of each
workflow execution, and if the worker dies another worker replays that history
to rebuild the workflow's state and carries on from where it was. Activities
(the parts with side effects) are retried according to policy, so one may run
more than once: Temporal recommends that activities be idempotent, and for a
payment that is your design work, not something the platform does for you.
Timers can last months.

**Where Temporal is simply better.** Every place where "this must complete"
matters: payments, provisioning, anything with money, compliance or a customer
waiting. Long sleeps. Retries with a record of each attempt. Workflows that
outlive deployments. cogbus offers none of this. If the process dies, its queued
messages, its retained state and whatever its nodes were doing are gone, and no
supervisor inside a dead process can help.

**What it costs.** A service to run (or a cloud subscription), a database
behind it, and the discipline of deterministic workflow code.

**Where cogbus fits.** It is not an alternative to Temporal; it sits at a
different level. cogbus coordinates components inside one process while that
process is alive. If some of what your nodes do must survive the process, have
the node start a Temporal workflow and publish the outcome when it completes.

## Ray actors

**What it is for.** Ray scales Python across cores and machines. Its actors are
stateful worker processes; you call their methods remotely and get futures
back. Around that sit a distributed object store, scheduling, autoscaling,
optional actor restarts, and libraries for serving, data and training.

**The real difference.** A Ray actor is addressed: you hold a handle and call a
method on it. That is the opposite of publish and subscribe, where the sender
does not know the receiver. And every Ray actor is a process with real
parallelism, where every cogbus node shares one thread.

**Where Ray is simply better.** CPU-bound or GPU-bound work. Anything that
needs more than one core or more than one machine. Serving models. Fault
tolerance across nodes of a cluster. cogbus gives you concurrency, not
parallelism: a node that computes for two seconds without awaiting freezes
every other node for two seconds.

**Where cogbus fits.** I/O-bound coordination, where the work is waiting on a
model API, a database or a timer, and where a cluster runtime would be far more
machinery than the problem needs. The two combine in the obvious way: a node's
`process` awaits a Ray task.

## Plain asyncio queues

**What they are for.** Handing items from one task to another. They are in the
standard library and they are very good.

**Where asyncio queues are simply better.**
- **Backpressure.** Give the queue a bound (`asyncio.Queue(maxsize=100)`; the
  default, `maxsize=0`, is unbounded) and `await queue.put(item)` waits when it
  is full, so a fast producer is slowed to the pace of a slow consumer. cogbus cannot do this:
  a full queue rejects the publish.
- **Isolation between consumers.** Give each consumer its own queue and a slow
  one delays nobody else. cogbus dispatches through one loop, so a slow
  subscriber delays every message behind it.
- **Work distribution.** Several workers taking from one queue share the load.
  cogbus has no competing-consumers mode: every subscriber gets every message.
- **Simplicity.** Two tasks and a queue is three concepts. If that is your
  whole design, a framework would only add words.

**Where cogbus fits.** When you notice you are building it yourself: a dict from
topic names to lists of queues, then wildcard matching, then "the new consumer
needs the last value", then a wrapper so one consumer's exception does not kill
the fan-out, then something to restart the consumer that died. cogbus is that
code, written once and tested. It is small enough that reading it is a fair
way to decide.

## NATS, and Redis pub/sub

**What they are for.** Carrying messages between separate programs. NATS is a
small, fast server with subjects, wildcards, request and reply, and load-shared
queue groups; its JetStream layer adds persistence, replay and
acknowledgements. Redis Pub/Sub is fire-and-forget broadcast on a server most
teams already run, and Redis Streams is its persistent, acknowledged
counterpart. (MQTT belongs to the same family and is the closest in spirit:
its retained messages are the same idea as cogbus's retained topics.)

**Where they are simply better.**
- Crossing a process, machine or language boundary. This is the whole point of
  a broker, and cogbus cannot do it at all.
- Persistence and replay (JetStream, Redis Streams).
- Independent consumers: each subscriber has its own connection and its own
  pace.
- Operations: monitoring, clustering, access control, years of production use
  at scales this project will never see.

**Where cogbus fits.** When everything is in one Python process. A broker would
then add a server to run, a network hop, and serialisation of every message.
What it would give back is persistence and replay (JetStream, Redis Streams):
if you need those even inside one process, use the broker. In process, a message is a reference to an object:
nothing is encoded and nothing is copied. cogbus also does something brokers do
not attempt: it manages the components themselves (their lifecycle, their
declared wiring, their health) and not only the messages between them.

**Growing out of it.** The wildcard grammar was chosen to map onto the
brokers': cogbus `*` and `**` are NATS `*` and `>`, and MQTT `+` and `#`, with two
translations: NATS separates tokens with `.` where cogbus uses `/`, and MQTT's
`#` also matches the parent level (`sport/#` matches `sport`), where cogbus's
`**` needs at least one more segment. If your
system outgrows one process, your topic names and your nodes' declarations
carry over. The bus itself does not: it has no transport interface today, and
we would rather say so than promise a migration nobody has done.

## Others worth knowing

- **Erlang/OTP and Elixir.** Supervision trees are theirs, and theirs are the
  real thing: isolated processes, preemptive scheduling, supervisors that can
  kill what they supervise. cogbus borrows the idea inside one cooperative event
  loop, with all the weakness that implies.
- **Event-driven agent runtimes.** Some agent frameworks now ship a
  topic-and-subscription runtime of their own (AutoGen's core layer is the one
  we know best). If you are already building on such a framework, use its
  runtime. cogbus is for when you want that shape without adopting an agent
  framework.
- **In-process signal libraries** such as `blinker` and `pyee`. Smaller and
  simpler than cogbus. They dispatch events; they have no queueing, lifecycle,
  retained state or supervision.
- **Task queues** such as Celery and Dramatiq. For background jobs handed to
  worker processes through a broker. A different problem.

## If you are still unsure

| If this is true | Use |
|---|---|
| There is a robot, or there will be | ROS 2 |
| The work is an agent whose steps you can draw as a graph, and it must survive interruption | LangGraph |
| Losing an in-flight step would cost money or trust | Temporal |
| The work is CPU-bound or needs many machines | Ray |
| You have one producer and one consumer | `asyncio.Queue` |
| The parts are separate programs | NATS, Redis or MQTT |
| The parts are coroutines in one long-lived process, and there are enough of them that the wiring has become the hard part | cogbus |

---

The points listed at the top were checked against each project's own
documentation on 8 December 2026. Projects change; if one of these sentences
has gone stale, please tell us.
