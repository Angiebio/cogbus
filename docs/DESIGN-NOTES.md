# Design notes

Decisions, the reasons for them, and the limits they leave you with. If a
sentence in the README made cogbus sound more capable than this page does,
believe this page.

## 1. Scope: one process, one event loop

cogbus came out of a system that is one Python process, so the bus passes object
references between coroutines. Nothing is serialised and nothing crosses a
socket. That is the source of its simplicity and of its hardest limits:

- **No transport.** There is no way to reach another process or machine, and
  no interface for adding one.
- **No persistence.** Queued messages, retained values, health history and
  budget ledgers all live in memory and vanish with the process.
- **One event loop per bus.** Start the bus inside the loop that will use it.
- **Not thread-safe.** Calling `publish_nowait` from another thread is a bug.
  Cross with `loop.call_soon_threadsafe(bus.publish_nowait, message)`.

## 2. Delivery

**At most once.** An accepted message is delivered to every subscription that
was made before it was accepted and still exists when it is dispatched. A
subscription never receives a message accepted before it was made, even one
still waiting in a queue; for state, that is what a retained replay is for
(section 5). A message is lost if the process exits first, if its TTL passes
while it waits, or if a handler raises. There is no retry and no dead-letter
queue. `bus.stats()` counts each of these fates separately (`rejected`,
`expired`, `undelivered`, and for each handler call exactly one of
`delivered`, `handler_errors`, `handler_timeouts`, `handler_cancelled` and
`handler_interrupted`, the last for calls cut off by `bus.stop()`). The counts
are aggregates, not a per-message trace. A retained replay dropped because its
subscription was removed first is not counted.

**Contained failures.** Each handler call runs as its own task. One that
raises, overruns `handler_timeout`, or ends cancelled (it cancelled itself,
or its node cancelled it while stopping) is counted and logged, and the other
handlers and the dispatcher carry on. Cancelling the dispatcher itself
(`bus.stop()`) is passed on to the handlers that are running. If the
dispatcher ever dies of a bug in the bus, it logs at CRITICAL and any `drain()`
waiting on it raises instead of waiting for ever.

**Ordered.** Higher priority first; first in, first out within a priority.
Sustained high-priority traffic will starve lower priorities indefinitely.
That is what strict priority means, and there is no ageing to soften it.

**Sequential, and this is the limit you will meet first.** The dispatcher takes
one message, calls all of its subscribers together, and takes the next message
only when every one of them has returned or overrun `handler_timeout`. This
keeps delivery first in, first out within a priority for each subscriber, and
keeps the dispatcher easy to reason about. (A handler that overran and ignored
its cancellation can still be running when the next delivery starts.) The
price is head-of-line blocking: a handler that awaits a 30-second model call
delays every message behind it, on every topic, including the supervisor's own
alerts if they travel on the same bus.

What you can do about it:

- Set `MessageBus(handler_timeout=...)`. A handler that overruns is cancelled
  and counted, and the bus moves on. The cancelled task is not forgotten: it is
  watched until it ends, and one that swallows the cancellation keeps running
  (Python cannot stop it). `stats()["late_handlers"]` shows how many such
  tasks are alive, and `bus.stop()` waits `shutdown_grace` seconds for them and
  then logs the survivors. Nothing caps how many can pile up (section 14).
- Hand long work to a task you create, return at once, and publish the result
  when it is ready. You then own that task's errors, and the supervisor no
  longer sees the work as in flight.
- Give telemetry its own bus.

What is not built: per-subscriber queues or concurrent dispatch.

**Shared payloads.** Every subscriber receives the same `Message` object. The
payload is read-only at the top level, so an accidental write fails loudly.
Nested lists and dicts are shared by reference and are not protected.

## 3. Backpressure: there is none

What exists is load shedding:

- each priority has its own bounded queue (`max_queue_size`, default 1000);
- when that queue is full, `publish()` returns `False` and the message is not
  accepted (reject the newest);
- `stats()["rejected"]` counts refusals, `stats()["queue_depth"]` shows the
  queues, and `stats()["handler_latency_ms"]` shows which subscriber is slow.

What does not exist: a publish that waits for room, per-subscriber queues, a
choice of drop policy, or automatic slow-consumer alerts. The numbers are there
for you to act on; nothing acts on them for you. If you need a producer to be
slowed to a consumer's pace, `asyncio.Queue` does that and this does not.

## 4. Typed topics: typed how far?

A `TopicSpec` schema is a mapping from required payload keys to Python types,
checked with `isinstance` when a message is published (with two courtesies: an
int satisfies a float, and a bool does not satisfy a number). An optional
`validator` callable can enforce anything else. That is all:

- nested structure is not checked unless your validator checks it;
- subscribers declare nothing, so nothing verifies what they expect;
- there is no schema versioning and no migration between versions.

For richer validation, call pydantic or jsonschema from a validator. A
"lenient" bus checks only the topics you declared; a `strict_topics=True` bus
refuses undeclared topics, which is what catches typos.

Payload checking is new in this package: the original, inside the lab's own
application, validated topic names only, so this part of the design has never been used in
practice. (Section 12 says what has been used, and what has not.)

## 5. Retained topics

- One value per topic: the last message accepted. No history.
- Set when the publish is accepted, not when it is delivered. A rejected
  publish never replaces the retained value.
- Replay goes **through the dispatcher**. `subscribe_with_retained` records
  the subscription and queues the retained values it is owed; the dispatcher
  delivers them before any queued live message. So a replayed value never runs
  at the same time as another delivery (unless an earlier handler overran its
  timeout and ignored the cancellation), never arrives after a newer value,
  and is never followed by an older value that was still queued. On a bus that
  is not running, the replay waits for `start()`.
- The same holds for an explicit `replay_retained(subscription)` on an older
  subscription: once a topic's retained value has been replayed to it, that
  subscription does not receive anything on that topic older than what it was
  shown. Other topics are untouched. A replay already pending for the same
  subscription and topic is updated, not queued twice, and pending replays are
  dropped when the subscription is removed.
- The bus remembers that floor (subscription, topic, sequence number) only
  while a message on that same topic, no newer than the floor, is still
  queued. It asks per topic: a low-priority message left waiting behind
  steady high-priority traffic does not hold every other topic's floors
  (sixth review), and an idle bus forgets them all.
- `subscribe_with_retained` does not wait for the handler, so it cannot be
  cancelled half way and leave a subscription the caller never received. To
  wait until the replay has been delivered, call `bus.drain()`.
- A message's TTL governs its time in the queue, not the life of the retained
  copy. A retained value stays until it is overwritten or `clear_retained`.
- Nodes are replayed retained values when they start (`REPLAY_RETAINED`), so a
  node restarted by the supervisor resumes with current state. `start()`
  queues the replay and returns; the values arrive through the bus.

## 5a. Node lifetimes

Each `start()` begins a lifetime of a node, and each `stop()` or `fail()` ends
one. These are the rules the framework enforces:

- **Lifecycle calls take turns.** Two simultaneous starts open resources once.
  A start never runs on top of a cleanup that is still under way; it waits for
  it. A stop that arrives while `on_start` is running is recorded at once, and
  carried out the moment `on_start` finishes (so a hanging `on_start` also
  holds up the stop's return, though not the decision).
- **`stop()` drains before it closes.** It unsubscribes, gives work in hand up
  to `STOP_GRACE` seconds (default 5) to finish, then ends the lifetime,
  cancels what is left, waits up to `CANCEL_GRACE` seconds (default 1) for
  that, and only then runs `on_stop`. Work that finishes inside `STOP_GRACE`
  may still publish its result; work that answers later, even after ignoring
  the cancellation, may not.
- **A stop is settled when it is called.** Only the waiting can be given up.
  If the caller of `stop()` is cancelled, or times out with `wait_for`, the
  cleanup carries on and the node still ends STOPPED, including a node that was
  FAILED and still cleaning up, or one still in `on_start`. Every `stop()` that
  waited for a cleanup raises what `on_stop` raised.
- **The owner's last word wins.** A `start()` that is still waiting for its
  turn when `stop()` is called has been overtaken: it returns without running
  `on_start`. (A start that has begun finishes, and is then stopped.)
- **`on_stop` runs as the lifetime it closes.** Neither it nor a task it
  creates can publish once that lifetime has ended (announce a departure
  before calling `stop()`). The same holds for the `on_stop` that undoes a
  failed start.
- **`fail()` ends the lifetime at once.** Other work in hand is cancelled
  without grace and nothing more from that lifetime is published. Called from
  inside `process` or `sample`, it never waits for its own task, and `on_stop`
  has already run when it returns: return straight away.
- **An explicit stop wins over a supervisor.** `stop()` on a FAILED or
  never-started node records STOPPED, so a supervisor leaves it alone. A
  `fail()` during a stop records the error and the node still ends STOPPED.
- **An ended lifetime cannot publish.** `publish()` raises `NodeStateError`
  for code belonging to a lifetime that has ended: work in `process` and
  `sample`, tasks they created, and tasks created by `on_start` (a start that
  fails or is cancelled ends its lifetime too). It also raises for a node that
  is not starting, running or stopping. A late result returned from `process`
  is discarded and logged instead.
- **A sensor whose sampler dies has failed.** A sampler cancelled by anything
  other than the node's own shutdown, inside `sample()` or between samples
  (including `sample()` raising `CancelledError`), records the error and
  fails the node, so a supervisor restarts it instead of seeing an idle,
  healthy sensor that samples nothing.
- **Work in hand is counted explicitly.** `stats.in_flight` counts `process`
  and `sample` calls under way, `stats.completed` the ones that have ended.
  Neither is derived from the error count, which also includes `fail()` calls.

What cannot be guaranteed: code that swallows cancellation keeps running after
its lifetime ends. The framework stops waiting for it, logs it, refuses what it
publishes and runs `on_stop` anyway; it cannot stop the code from touching a
resource that `on_stop` has closed. A start cancelled in the middle of
`on_start` does not run `on_stop` (on_start never finished); undoing a
half-finished `on_start` is `on_start`'s own job.

## 5b. Who may act, and when

Several parties can cancel a task or change a node's life: its owner, its own
work, the bus (a deadline, or stopping), the supervisor (an errand, its
deadline, or stopping) and the event loop shutting down. Four rules decide
between them. The first two say who; the last two say when.

1. **The framework cancels a task at most once.** Whoever in the framework
   cancels it first owns that cancellation; anyone who would cancel it later
   waits for it instead, with their own grace. So cleanup that a task runs
   after the framework cancelled it (a `finally`, an undo in `on_start`) is
   never interrupted by another part of the framework. The record is the
   framework's own, not `Task.cancelling()`: that count also rises, and falls
   again, inside every `asyncio.timeout` a handler uses, and read at that
   moment it would make a cancellation be skipped and lost.
2. **Work acts only within the life it belongs to.** Every handler, sampler,
   `on_start` and `on_stop` call, and every task they create, carries the
   lifetimes it belongs to (more than one when a node's hook starts another
   node). Once a life has ended, its work can neither publish nor `start`,
   `stop` or `fail` the node; each raises `NodeStateError`. The owner and the
   supervisor act from outside any life of the node. A stop or fail called by
   the node's own work speaks for its own life and no later one.
3. **Decide after waiting, never before.** A lifecycle call that has to wait
   waits in one place, which asks its question again every time the node
   changes and returns in the same step as the answer, so nothing can change
   between the answer and what the call does with it. Anything that changes a
   node's state is a plain function, which cannot wait half way. And every
   call is about one life, which it holds as an object: a supervisor's restart
   is about the life it saw fail (and the one it begins); if the owner has
   stopped or restarted the node in the meantime, the restart ends at once
   without touching anything, and its deadline can only ever cut short the
   hooks of those same lives.
4. **A stop, once called, is the owner's.** No supervisor deadline cuts short a
   cleanup a `stop()` is waiting on, or an `on_start` a `stop()` is waiting to
   follow, and no supervisor restarts the node afterwards. That includes a
   cleanup the supervisor began (a take-down, or a crash) that an owner's
   `stop()` has since taken over. One case goes the deadline's way, because it
   got there first: once the deadline has cancelled a FAILED node's cleanup, a
   `stop()` called while that cancelled cleanup is still finishing cannot save
   it, and raises `NodeStateError` to say so; a `stop()` called after it has
   ended returns normally, and the unfinished cleanup is recorded in
   `stats.last_error`. (Also in `BaseNode.stop()`'s own documentation.)

What the rules cost, written down rather than worked around:

- A task that swallows its one cancellation is never cancelled again by the
  framework. It is waited for (each owner's grace), counted where it is
  visible (`late_handlers`), logged, and left. Python offers no way to force it
  in any case.
- A node cannot restart itself from inside its own work: `stop()` then
  `start()` from a handler raises at the `start()`, because the handler belongs
  to the lifetime that ended. Call `fail()` and let a supervisor restart it, or
  have the owner do it.
- Work cannot wait for a stop that is waiting for that work. `stop()` or
  `fail()` called by the node's own work (in `on_start`, in a handler of a node
  that is already stopping, or in any task such code is waiting for, such as a
  `TaskGroup` child) records its decision and returns at once. Only a handler
  or sampler that calls them itself waits, because it alone is left out of the
  cleanup's wait. `start()` called by the node's own work is a no-op while the
  node runs and raises `NodeStateError` otherwise.
- `on_stop` cannot `fail()` or `stop()` the node it is closing.
- A task inherits the lifetimes of the code that created it, and code with no
  lifetime in its context counts as the owner. Start the bus and the
  supervisor from outside any node's hooks, or their tasks will count as part
  of that node's life; and a coroutine sent in from another thread, or a task
  the owner created and lends to node code, acts as the owner.
- `bus.stop()` called from a handler cancels that handler with the rest.
  `bus.stop(drain=True)` called from a handler is worse: `drain()` waits for
  the bus to fall idle, which it cannot do while that handler runs, so it
  waits until something outside stops the bus. To shut down on a message,
  hand the stop to a task of your own and return.
- The supervisor's restart is cancelled by `supervisor.stop()`, but an
  `on_start` that catches that cancellation and returns finishes the restart:
  the node can be RUNNING after `supervisor.stop()` returns. Stop the nodes
  after the supervisor, as a shutdown should anyway.

`tests/interleavings.py` checks these rules, and the promises of section 5a,
after every step of thousands of random interleavings; see CONTRIBUTING.md.

## 5c. Bulk calls: the registry

`NodeRegistry.start_all()` and `stop_all()` reach their nodes one at a time,
with awaits in between, so they are exactly the kind of call section 5b
warns about: a decision (which nodes, which lives) carried across awaits. The
sixth review found three ways that went wrong (a later `stop_all` overridden
by an earlier `start_all` that carried on; a failed `start_all` undoing a life
the owner had opened since; a node started after it had been unregistered).
They follow the same rules as a single node:

1. **A bulk call is a word to every node registered when it is called,**
   given at that moment, as if the owner had called `start()` or `stop()` on
   each one then. That "as if" is about precedence, not delivery: the word
   ranks against every other word by the moment it was made, but it reaches
   the nodes later, one at a time, in order, and a node it has not reached
   has not heard it. Nothing makes it arrive everywhere at once, or finish
   if the call is cancelled.
2. **The owner's last word wins, whoever spoke it.** A word given to one
   node after a bulk call (a direct `stop()` after `start_all`, a direct
   `start()` after `stop_all`) is newer, and the bulk call skips that node. A
   later bulk call overtakes an earlier one: `start_all` gives way to any
   later `start_all` or `stop_all`, and `stop_all` to a later `start_all`;
   the overtaken call is not interrupted, but once the node it is on has
   finished it skips the rest, undoes nothing, and returns. Two `stop_all`
   calls agree, so both carry on, and both return with everything stopped.
3. **It acts only on members.** Before each node it asks again whether that
   node is still registered, as the same object. A node replaced by another
   object since the call, or unregistered and not registered again, is left
   alone; one registered after it is not part of it. The question is about
   identity, not history: a node unregistered and then registered again as
   the same object is a member when the call reaches it, and the call acts
   on it.
4. **A failed `start_all` undoes only what it did.** It closes the lives its
   own task opened, newest first, and only while nobody has said anything
   newer to that node or to the registry. A node that was already running, or
   that its owner or another call has restarted since, is not its to undo.

What these rules cost: an overtaken call is not cut short in the middle of a
node; it skips its remaining nodes once the await it is in has settled. That
can be before or after the later call has finished, and a `start_all` whose
current node fails still raises that error, so wait for the latest call to
know the outcome. A supervisor may restart a crashed node that a `stop_all`
has not reached yet (the word is given at the call, but the node hears it
when its turn comes); the `stop_all` then stops it. Cancelling a `stop_all`
ends its traversal: the stops it has issued stand, and the nodes it has not
reached are untouched, so keep the shutdown task and await it, or call
`stop_all` again. And a node that crashed during a failed `start_all` and
was restarted by a supervisor is left to the supervisor.

`tests/interleavings.py` drives `start_all`, `stop_all`, `unregister` and
`register` among its other calls and checks these four rules at the moment
each bulk call reaches a node. It does not check that a call reaches every
node it should; the unit tests check that only in the basic cases.
`tests/test_registry_lifetimes.py` pins the review's three sequences and
their neighbours.

## 6. Supervision

The supervisor reads each node's own counters (`node.stats`), so nodes carry no
supervisor code. The decisions behind its behaviour:

- **A crash is a declared state, not an exception.** A handler that raises has
  made an *error*: it is counted, logged once with its traceback, and the node
  keeps running. A node *crashes* when it calls `fail()` or when its `start()`
  raises. One bad message should not take a component down, and only the
  component knows when it truly cannot continue.
- **Stopped is not crashed.** A node you stopped stays stopped. (The original
  could not tell the two apart and would restart what you had shut down.)
- **Backoff doubles after every restart attempt**, successful or not, up to
  `max_backoff`, and returns to `initial_backoff` after `backoff_reset_after`
  seconds of continuous health (as observed by health passes), not merely that
  long after the last restart.
- **The circuit opens** after `circuit_threshold` errors inside `error_window`,
  or `max_failed_restarts` failed restarts in a row. An open circuit stops the
  node, so it receives nothing. After `circuit_reset_seconds` it is started
  once more with a clean slate.
- **Stuck means busy without progress**: work in hand and nothing finished for
  `stuck_threshold` seconds. A node with no input is idle, not stuck. Stuck
  nodes are reported and never restarted automatically, because cancelling
  work in the middle is a decision for whoever wrote the node.
- **A health pass never sleeps and never waits on a node.** Restart delays are
  due times on a schedule, each for the crash it was set for: a node that is
  restarted by its owner and fails again gets its own full delay. A restart, a
  take-down or the retry after a cooldown is an errand: a task of its own, one
  at a time per node, about the life the supervisor judged (section 5b, rule
  3). Every node is judged and its errand sent off in one step; then the pass
  gives the errands a few turns of the event loop, so one that finishes at
  once is settled in the same pass, and one that waits is looked at again on
  later passes. Each hook an errand waits on (the failed life's cleanup, its
  own `on_start`, the undo of a start that failed after `on_start`) gets
  `lifecycle_timeout` (default 30 seconds, on the supervisor's clock), timed
  from the pass that first saw it; past that, the errand is cancelled, the
  cleanup of its own lives is cut short, and it is counted as failed. While a node has
  an errand in progress, its health is held where it was. A retry after a
  cooldown is counted like any restart, in `restart_count`, `total_restarts`
  and `total_failed_restarts`, and announced on `supervisor/restart`.
- **An open circuit takes the node off the bus with `fail()`**, not `stop()`,
  so that an owner who stops the node during the cooldown is obeyed: at the
  half-open retry the supervisor restarts the node only if it is still FAILED.
- **The retained health snapshot is owed until delivered.** It is republished
  on every change, after registration changes and after budget events, and
  retried on later passes until the bus accepts it.

Limits:

- **Same process, same event loop.** If synchronous code blocks the loop, the
  supervisor is blocked with it. If the process dies, so does the supervisor.
  Run the process under something that restarts processes (systemd, a
  container restart policy) as well.
- **Detection takes up to `check_interval` plus the length of a pass**
  (default ten seconds): the monitor waits `check_interval` after each pass,
  a fixed delay rather than a fixed rate. The same holds for sensors, whose
  period is the time a reading takes plus `SAMPLE_INTERVAL`.
- **Its bus events can be late.** They are ordinary messages, so they queue
  behind a slow handler. `get_system_health()` returns the latest assessment
  without waiting for the bus; node health is as of the last health pass.
- **Nothing is remembered across process restarts**: restart counts, open
  circuits and error windows start from zero.
- **Flat.** There are no supervision trees and no restart strategies such as
  "restart all siblings". Erlang/OTP has those, and does them properly.
- **Restart calls `start()` again**, so `on_start` must be safe to run twice.

## 7. Budgets

`ResourceBudget` is real and it is advisory. It counts units, moves a loop
through NORMAL, THROTTLED and SUSPENDED, and emits an event on each change. It
enforces nothing: a loop is governed only if it reports its spending and asks
before each round (`supervisor.should_run(name)` is the one-line way to ask).

- Ledgers are in memory. **A process that restarts gets a fresh budget**, so a
  crash loop can overspend. Persist `snapshot()` yourself if that matters.
- Windows are fixed, not sliding: a loop can spend close to twice its quota
  across a window boundary.
- One budget counts one kind of unit.

## 8. What "stubbed" meant

The original framework advertised three future features. Here is what each one
actually was, and what this package does about it.

| Name | In the original | In this package |
|------|-----------------|-----------------|
| `BackpressureDetector` | An empty class with a docstring | Not shipped. Load shedding and the counters in section 3 are what exists. |
| `ResourceBudget` | Described as a stub in older docs; implemented and tested by June 2026 | Ported, with "tokens" generalised to "units" |
| `SchemaRegistry` | An empty class with a docstring | Not shipped. Per-topic payload schemas (section 4) are the modest version. |

We would rather ship nothing than a class whose only content is a promise.

## 9. What was left behind

The original lives inside a larger application, which is not public. These
parts stayed there:

- **Tenant isolation.** The original bus carries a layer that keeps each agent
  to its own topics, woven through every method. It was left out because it
  encodes one application's idea of what a tenant is, and because isolation
  inside one process would be misleading if offered as a security feature of a
  public library (see SECURITY.md). It deserves its own design, not a hasty
  extraction.
- **Global singletons** (`get_bus()`, `get_registry()`, `get_supervisor()`).
  Here you create instances and pass them in, which makes tests independent
  and allows more than one bus per process.
- **The application's topic catalogue**, replaced by a `TopicRegistry` you fill.
- **An import-time registration decorator**, replaced by explicit `register()`.
- **An older "contracts" layer** (a shared context object, typed loop inputs
  and outputs, a table of canonical variable names), which was specific to the
  application.
- **A base class for loops that wake themselves** (on a timer or their own
  schedule) and must be guaranteed to stop. It is tied to the parent
  application's own loop-safety machinery, so it stayed behind.
  `supervisor.should_run()` and the budget are the hooks such a loop calls.

## 10. What the port changed

You cannot read the original, so this is not a porting guide. It is here
because each row is a design decision, and the old behaviour is the reason for
the new one.

| Area | Original | This package |
|------|----------|--------------|
| Wildcards | `fnmatch`: `*` crosses "/", and matching folds case on Windows only | Segment grammar: `*` is one segment, `**` is the tail, always case-sensitive. A lone `*` is an error; use `**`. |
| Message | Two types (a TypedDict on the bus, a dataclass in nodes), bridged by duck typing; source, timestamp and trace id were tucked into the payload under `_`-prefixed keys | One frozen `Message`; envelope fields stay on the envelope |
| TTL | Carried, documented, never enforced | Enforced at dispatch |
| Idle bus | Polled every 10 ms | Sleeps on an event |
| A node publishing outside its `PUBLISHES_TO` | Logged a warning | Raises `UndeclaredPublishError` (the bus itself refuses an undeclared topic only when `strict_topics=True`) |
| `StoreNode` routing | By substring of the topic ("get" in the name meant read) | By declared `WRITE_TOPICS`, `READ_TOPICS`, `DELETE_TOPICS` |
| `LoopNode.process` | Default logged a warning per message | Abstract: forgetting it fails at construction |
| Node start | Plain subscribe; no retained replay | Retained values are replayed |
| Node hooks | Override `start`/`stop` and call `super()` | Override `on_start`/`on_stop` |
| Node identity | Class-level `NAME` only | `NAME` or `name=` per instance |
| Supervisor input | Manual `record_error`/`record_output` calls | Reads `node.stats`; the manual calls remain |
| Restart trigger | Any registered node that was not running | Only FAILED nodes; STOPPED and never-started nodes are left alone |
| Failed restarts | Not counted: the circuit test looked only at successful restarts, and the backoff grew only after a success | Counted; enough in a row open the circuit; the backoff grows after every attempt |
| Open circuit | A flag callers were asked to check | The node is stopped |
| Errors | A running count with no time window | A count inside `error_window` |
| Stuck | No output for N seconds, even when idle | In flight without progress; silence only if `expect_output_every` is set |
| Health events | Topics were declared; the supervisor published none of them | Published when a bus is given |

## 11. Performance

No benchmarks are published yet, so assume nothing about throughput. What can
be said from the code:

- Matching is a linear scan over all subscriptions for every message. That is
  comfortable for hundreds of subscriptions and wrong for many thousands; a
  trie would be the fix.
- Queued messages are bounded by four queues of `max_queue_size` each, plus
  the retained replays owed to new subscriptions (at most one per retained
  topic per subscription). Add one retained message per retained topic and one
  small latency record per subscriber name. Not bounded: handler tasks that
  were cancelled and refuse to end (section 2).
- Every handler call is a task of its own (as it was before, inside `gather`).
- An idle bus and an idle supervisor cost one sleeping task each.

## 12. Compatibility and stability

- The design has months of use inside the lab's own system; none of this
  standalone code has production use. Treat this release as experimental.
- Declared for Python 3.11 and newer (3.10 reached end of life in October
  2026). CI runs the suite on Python 3.11, 3.12, 3.13 and 3.14 on Linux,
  macOS and Windows, and smoke-tests the built wheel in a clean virtual
  environment. All twelve jobs passed on the first public push (15 December
  2026). No type checker has been run over the package yet, although it
  ships a `py.typed` marker.
- This is a 0.x release. Names and behaviour may change before 1.0, and
  CHANGELOG.md will say when they do.

## 13. Candidates for later

Not promises. Roughly in the order we think they matter:

1. Per-subscriber queues, so one slow subscriber stops delaying the rest.
2. A publish that waits for room (real backpressure) as an option.
3. A dead-letter topic for messages whose handlers failed.
4. A transport interface, and a NATS bridge behind it.
5. A ROS 2 bridge node.
6. Payload schemas derived from dataclasses or TypedDicts.
7. Trace export (OpenTelemetry).
8. A subscription trie.

## 14. Known limitations

Seven independent reviews of this package looked for concurrency, lifecycle
and cleanup defects before release. The fourth found that the latest of them
shared one cause, the fifth that the rule written then covered tasks but not
lifetimes, and the sixth that the registry's bulk calls had not been brought
under it; sections 5b and 5c now cover all three, and `tests/interleavings.py`
looks for what no reviewer thought of. The seventh found that some of the
limits below were wider than first written, and they are written here as it
found them. Every reported reproduction from the first six is a regression
test (`tests/test_interactions.py`, `tests/test_validation.py`,
`tests/test_review_pass2.py` to `tests/test_review_pass4.py`,
`tests/test_lifetimes.py`, `tests/test_registry_lifetimes.py` and
`tests/test_review_pass6.py`), and CHANGELOG.md lists them. The findings that
were not fixed, and the limits the fixes leave, are these:

- **Eager task scheduling is not supported, and its refusal is
  best-effort.** cogbus needs non-eager task scheduling for as long as it
  runs. On Python 3.12 and later, `MessageBus.start()`, `BaseNode.start()`,
  `LoopSupervisor.start()` and `check_once()` raise `FrameworkError` on an
  event loop using the standard eager factories (`asyncio.eager_task_factory`
  and `asyncio.create_eager_task_factory`) or any factory that runs their
  probe task eagerly. Detection is cached by factory identity, and those four
  checks do not guard every later task creation: a selective or stateful
  factory, one that behaves differently for the probe, or eager execution
  switched on after startup, can get past it. The lifecycle code relies on a
  new task not running before the function that made it has recorded it
  (section 5b); under eager execution user code runs in the middle of those
  functions, and the sixth review showed a health pass crashing and a bus
  staying up after a handler stopped it. The seventh switched a factory
  that had passed the probe to eager behaviour and saw the same bus stay up.
  Supporting it means making each of the seven places that create a task
  safe, and teaching the hunter to start tasks eagerly so that the fix is
  shown, not assumed. Not in 0.1.0.
- **What the hunter does not cover.** `tests/interleavings.py` drives a few
  nodes through random lifecycle, supervisor, bus and registry calls on an
  event loop it controls. It does not cover: hooks that never finish (its
  hooks pause for bounded times, so a missing deadline shows only as slowness,
  not as a broken promise; the sixth review's undo-without-a-deadline was
  found by hand); budgets; retained replays and their ordering beyond the
  handful of messages the scripts publish; replacing a node object in the
  supervisor (it swaps objects only in the registry); nested nodes; eager task
  execution, real I/O or the platform's own event loops (it runs its own
  selector loop); and some of its checks run when a state changes, a call
  returns or the run ends, rather than after every callback. A node's
  publishing from inside its own life is allowed to be refused; the hunter
  does not insist that a valid one succeeds. Nor does it establish that a
  bulk call reaches every node it should: its registry checks judge what a
  call does at each node it reaches, and the seventh review's mutants that
  made `start_all` or `stop_all` return without visiting any node survived
  4,000 seeds. Unit tests cover only part of this, one call at a time: they
  catch a bulk call that misses its nodes in the basic cases, the eager
  tests establish only that the standard eager factories are refused, and
  nothing in the suite tests integration with real I/O.
- **`bus.stop(drain=True)` from a handler waits for itself** until something
  outside stops the bus or `handler_timeout` cancels the handler (section 5b).
- **`supervisor.stop()` cannot hold back a restart whose `on_start` swallows
  the cancellation**; the node can be RUNNING when it returns (section 5b).
- **Bulk calls have the boundaries of section 5c**: an overtaken `start_all`
  or `stop_all` is not interrupted, but skips its remaining nodes once the
  await it is in has settled, which can be before or after the later call
  has finished (a `start_all` whose current node fails still raises); a
  supervisor may restart a crashed node a `stop_all` has not reached yet; a
  node restarted by a supervisor during a failed `start_all` is not undone.
- **Cancelling `stop_all()` ends the traversal.** It stops one node at a
  time; stops already issued remain committed, but nodes it has not reached
  are untouched. Retain and await the shutdown task, or retry the bulk stop.
- **Membership is checked by object identity** when a bulk call reaches each
  node. Unregistering and re-registering the same object does not invalidate
  an earlier bulk call's plan: the call still acts on it (section 5c, rule 3).
  Tracking registration generations would close this; 0.1.0 does not.
- **Budget events can arrive out of order.** Each `record_usage()` call
  fixes its events, contents and all, before it awaits, so each event is a
  true account of the call that made it. But concurrent calls may deliver
  those snapshots out of order through an `on_event` sink that awaits: with
  a slow sink, a consumer can receive `exhausted` (SUSPENDED) and then an
  earlier call's THROTTLED events while the ledger is SUSPENDED. The events are
  not a serialised current-state feed; serialise reporting when ordering
  matters.

- **Late handlers are not capped.** A handler that outlives `handler_timeout`
  and ignores cancellation keeps running while later messages start new handler
  tasks. They are tracked, counted (`late_handlers`) and waited for at shutdown,
  but there is no per-subscriber quarantine or cap. Code that refuses
  cancellation cannot be forcibly stopped in Python.
- **Fixed-delay timing.** Sampling and supervision wait their interval after
  each round of work, so their period is work time plus interval (section 6).
- **Typing is unchecked.** `Message` now has a hand-written constructor whose
  annotations match what it accepts, but no type checker has been run over the
  package or the examples.
- **The wheel has been checked on one machine only.** It was built, installed
  in a clean environment and imported from outside the source tree by hand, on
  Python 3.13 on Windows. The CI step that does the same on every platform has
  not run yet.
- **A cleanup is bounded only by `on_stop`, unless it is the supervisor's.** A
  node whose `on_stop` never returns keeps every later `start()` and `stop()`
  of that node waiting; cancelling the caller does not end the cleanup (on
  purpose: incidental cancellation must not abandon cleanup). Bound slow closes
  inside `on_stop`. `lifecycle_timeout` applies only to the supervisor's own
  errands (its restarts, take-downs and retries) and to the cleanup of the
  life an errand is about, and only until a `stop()` takes that cleanup over:
  a `stop()` has no deadline, even on a supervised node (section 5b, rule 4).
  `supervisor.stop()` cancels its restarts and never a cleanup; it waits up to
  a second, all told, for its errands and for the cleanups they began or their
  deadlines cancelled, then logs what is still running and returns. The
  node's own `stop()` waits for the rest.
- **A cleanup cut off at the supervisor's deadline is not finished.** The
  node records it (`stats.last_error`), and a later restart runs `on_start`
  over whatever `on_stop` did not close. Make `on_start` tolerate that.
- **Swapping a node under a lifecycle call is refused.** `register()` raises
  while a restart or take-down of the old node object is in progress; wait,
  or unregister first. After `unregister()` and `register()` of the same node,
  the old errand may still be out while a new one is sent; both are about one
  life, so only one can act, and the other ends doing nothing.
- **`check_once()` called by hand keeps working after `stop()`.** The
  supervisor has no stopped state of its own: `stop()` ends the background
  loop and the errands under way, and a pass you run yourself afterwards can
  send new ones.
- **Budget recovery is announced late.** A loop whose budget window rolls over
  hears `window_rolled` on its next `record_usage`, not at the moment of the
  roll. Reads in between no longer lose the event.
