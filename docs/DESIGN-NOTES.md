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
queue. `bus.stats()` counts each of these fates separately (`expired`,
`undelivered`, `handler_errors`, `handler_timeouts`, `handler_cancelled`,
`rejected`). The counts are aggregates, not a per-message trace.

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

- **Lifecycle calls are serialised** by a lock per node. Two simultaneous
  starts open resources once. A stop that arrives while a start is in progress
  waits for the start to finish (so a hanging `on_start` also holds up the stop).
- **`stop()` drains before it closes.** It unsubscribes, gives work in hand up
  to `STOP_GRACE` seconds (default 5) to finish, then ends the lifetime,
  cancels what is left, waits up to `CANCEL_GRACE` seconds (default 1) for
  that, and only then runs `on_stop`. Work that finishes inside `STOP_GRACE`
  may still publish its result; work that answers later, even after ignoring
  the cancellation, may not.
- **A teardown is never abandoned by accident.** The work of `stop()` and
  `fail()` runs as a task of its own. If their caller is cancelled, the
  teardown carries on, and the next `start()` or `stop()` waits for it to
  finish first; a `stop()` that waited for another stop's teardown raises
  that teardown's error, if it had one. The one deliberate cancel is the
  supervisor's: when a restart or take-down outlives `lifecycle_timeout`, the
  supervisor cancels the node's teardown as well as its own call, so a hanging
  `on_stop` is told, and the node records that its teardown did not finish.
- **`on_stop` runs as the lifetime it closes.** Neither it nor a task it
  creates can publish once that lifetime has ended (announce a departure
  before calling `stop()`). The same holds for the `on_stop` that undoes a
  failed start.
- **`fail()` ends the lifetime at once.** Other work in hand is cancelled
  without grace and nothing more from that lifetime is published. Called from
  inside `process` or `sample`, it never waits for its own task, and `on_stop`
  has already run when it returns: return straight away.
- **An explicit stop wins.** `stop()` on a FAILED or never-started node records
  STOPPED, so a supervisor leaves it alone. A `fail()` during a stop records
  the error and the node still ends STOPPED. A supervisor's restart is
  conditional: inside the node's lifecycle lock it starts the node only if it
  is still FAILED in the lifetime the supervisor saw fail, so a restart that
  was queued behind the owner's `stop()` does nothing.
- **An ended lifetime cannot publish.** `publish()` raises `NodeStateError`
  for code belonging to a lifetime that has ended: work in `process` and
  `sample`, tasks they created, and tasks created by `on_start` (a start that
  fails or is cancelled ends its lifetime too). It also raises for a node that
  is not starting, running or stopping. A late result returned from `process`
  is discarded and logged instead.
- **A sensor whose sampler dies has failed.** A sampler cancelled by anything
  other than the node's own shutdown, inside `sample()` or between samples
  (including `sample()` raising `CancelledError`), records the error and
  fails the node, so a supervisor
  restarts it instead of seeing an idle, healthy sensor that samples nothing.
- **Work in hand is counted explicitly.** `stats.in_flight` counts `process`
  and `sample` calls under way, `stats.completed` the ones that have ended.
  Neither is derived from the error count, which also includes `fail()` calls.

What cannot be guaranteed: code that swallows cancellation keeps running after
its lifetime ends. The framework stops waiting for it, logs it, refuses what it
publishes and runs `on_stop` anyway; it cannot stop the code from touching a
resource that `on_stop` has closed. A start cancelled in the middle of
`on_start` does not run `on_stop` (on_start never finished); undoing a
half-finished `on_start` is `on_start`'s own job.

## 5b. Who owns cancellation and cleanup

Four parts of the framework can cancel a task: a handler deadline, the bus
stopping, a node stopping, and the supervisor (its deadline, or its own stop).
One rule decides between them, and the code holds to it at every site through
one helper:

1. **A task is cancelled at most once.** Whoever cancels it first owns that
   cancellation. Anyone who would cancel it later waits for it instead, with
   their own grace, and never cancels it again. So cleanup a task runs after
   its cancellation (a `finally`, an undo in `on_start`) is never interrupted
   by another part of the framework.
2. **Code acts only within the lifetime it was started in.** Every handler,
   sampler, `on_start` and `on_stop` call, and every task they create, carries
   the node lifetime it belongs to. Once that lifetime has ended, such code can
   neither publish nor `start`, `stop` or `fail` the node: each raises
   `NodeStateError`. The node's owner, or a supervisor, acts from outside any
   lifetime and is not limited by this.

What the rule costs, written down rather than worked around:

- A task that swallows its one cancellation is never cancelled again by the
  framework. It is waited for (each owner's grace), counted where it is
  visible (`late_handlers`), logged, and left. Python offers no way to force it
  in any case.
- A node cannot restart itself from inside its own work: `stop()` then
  `start()` from a handler raises at the `start()`, because the handler belongs
  to the lifetime that ended. Call `fail()` and let a supervisor restart it, or
  have the owner do it.
- `on_stop` cannot `fail()` or `stop()` the node it is closing.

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
  due times on a schedule. A restart, a take-down or the retry after a
  cooldown runs as its own task, one at a time per node; a hook that finishes
  at once is settled in the same pass, and one that waits is looked at again
  on later passes. One that outlives `lifecycle_timeout` (default 30 seconds,
  on the supervisor's clock) is cancelled and counted as a failed restart.
  While a node has such a call in progress, its health is held where it was.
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
| Undeclared publish | Logged a warning | Raises `UndeclaredPublishError` |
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
  2026). Tested so far on Python 3.13 on Windows only. The CI file covers
  3.11 to 3.14 on Linux, macOS and Windows, adds a
  smoke test of the built wheel, and has not yet run. No type checker has been
  run over the package yet either, although it ships a `py.typed` marker.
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

Three independent reviews of this package looked for concurrency,
lifecycle and cleanup defects before release; a fourth found that the last
of them shared one cause, and section 5b is the rule that replaced the
patches. Every reported reproduction is a regression test
(`tests/test_interactions.py`, `tests/test_validation.py` and
`tests/test_review_pass2.py` to `tests/test_review_pass4.py`), and
CHANGELOG.md lists them. The findings that were not fixed, and the limits
the fixes leave, are these:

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
- **A teardown is bounded only by `on_stop`, except one the supervisor
  started.** A node whose `on_stop` never returns keeps every later `start()`
  and `stop()` of that node waiting; cancelling the caller does not end the
  teardown (on purpose: incidental cancellation must not abandon cleanup).
  Bound slow closes inside `on_stop`. `lifecycle_timeout` applies only to the
  supervisor's own operations (its restarts, take-downs and retries): a
  `stop()` the owner called directly has no deadline, even on a supervised
  node. `supervisor.stop()` cancels only its own waiting, and waits up to a
  second for cleanup its own deadline started (rule 1, section 5b).
- **A teardown cut off at the supervisor's deadline is not finished.** The
  node records it (`stats.last_error`), and a later restart runs `on_start`
  over whatever `on_stop` did not close. Make `on_start` tolerate that.
- **Swapping a node under a lifecycle call is refused.** `register()` raises
  while a restart or take-down of the old node object is in progress; wait,
  or unregister first.
- **Budget recovery is announced late.** A loop whose budget window rolls over
  hears `window_rolled` on its next `record_usage`, not at the moment of the
  roll. Reads in between no longer lose the event.
