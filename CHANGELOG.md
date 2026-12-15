# Changelog

This project follows [Keep a Changelog](https://keepachangelog.com/) and, from
1.0 onwards, semantic versioning. Before 1.0, minor versions may break things.

## [0.1.0] - 2026-12-15

The first public version, under the Apache-2.0 licence: a port of the node,
topic and bus framework that had lived inside the lab's own application since
January 2026. It is a port and not a copy. The design has months of use inside
the lab's own system; none of this standalone code has production use. This
entry records how it differs from that original, which is not public, and what
six independent reviews changed before release.

### Added

- `TopicRegistry` and `TopicSpec`: declare topics, mark them retained, and give
  them a payload schema or validator that the bus checks on publish.
- `strict_topics=True`: a bus that refuses undeclared topics.
- `MessageBus.drain()`, `publish_nowait()`, `replay_retained()`,
  `replay_retained_nowait()`, `pending()`.
- `handler_timeout` for every bus (the original had it only in one mode).
- `BaseNode.fail()`, `on_start()`, `on_stop()`, and the `NodeState` enum with
  separate STOPPED and FAILED states.
- `Message.reply()` to carry a trace id down a chain.
- `NodeRegistry.to_mermaid()`, `TopologyIssue`, and `external_publishers` /
  `external_subscribers` for `validate_topology()`.
- Supervisor events on the bus (`supervisor/health`, `/node_health`,
  `/restart`, `/circuit_open`, `/circuit_reset`, `/alert`, `/budget`).
- `NodeHealth.STOPPED`, `expect_output_every`, `error_window`,
  `max_failed_restarts`, `backoff_reset_after`.
- Its own test suite and documentation, and `tests/interleavings.py`, which
  plays thousands of random interleavings of lifecycle calls and checks the
  lifecycle promises after every step.

### Changed

- **Wildcards** use a segment grammar: `*` is one segment, `**` is the tail.
  The original used `fnmatch`, where `*` crossed "/" and matching ignored case
  on Windows only. A lone `*` is now an error that tells you to use `**`.
- **One message type.** The original had a TypedDict on the bus and a dataclass
  in nodes. `Message` is now a single frozen dataclass with a read-only payload.
- **Explicit objects** replace the global `get_bus()`, `get_registry()` and
  `get_supervisor()` singletons. Nodes take the bus as a constructor argument.
- **Idle dispatch** waits on an event; the original polled every 10 ms.
- **A node publishing on a topic missing from its `PUBLISHES_TO` raises**
  `UndeclaredPublishError`; the original logged a warning. The bus itself
  carries any well-formed topic unless it is built with `strict_topics=True`.
- **`StoreNode` routes by declared topic lists**; the original looked for
  substrings such as "get" and "store" in the topic name.
- **`LoopNode.process` is abstract**; the original default warned per message.
- **Nodes are replayed retained values when they start.**
- **The supervisor reads `node.stats`** and no longer depends on manual
  reports, though `record_error`, `record_output` and `record_heartbeat` remain.
- **Only FAILED nodes are restarted.** Deliberately stopped nodes and nodes
  that were never started are left alone.
- **An open circuit takes the node off the bus** (it is failed, not stopped,
  so an owner's own stop during the cooldown is respected); the original only
  set a flag.
- **"Stuck" means in flight without progress.** The original meant "no output
  for N seconds", which flagged idle nodes.
- **Errors are counted inside a time window**; the original count never decayed.
- **Budgets count "units"**, and `hint()` no longer suggests model tiers.

### Fixed

Defects in the original that were found during the port:

- Time to live was documented and carried on every message but never enforced.
- Topic matching was case-insensitive on Windows and case-sensitive elsewhere.
- A restart attempt that raised was not counted, so a node that could never
  start was retried for ever without the circuit opening, and the backoff grew
  only after successful restarts.
- The supervisor restarted nodes that had been stopped on purpose.
- A retained message was stored even when the queue rejected the publish.
- Envelope fields (`_source`, `_timestamp`, `_trace_id`) were written into the
  payload, so raw subscribers saw them as data.
- `SensorNode.__init__` did not accept the arguments `BaseNode.__init__` did.
- A sensor restarted while its old sampling loop was still sleeping could end
  up with two sampling loops. (Found in this port's own first draft, too.)

### Removed

- The original application's tenant-isolation layer.
  See docs/DESIGN-NOTES.md, section 9.
- `BackpressureDetector` and `SchemaRegistry`, which were empty placeholders.
- The application's topic catalogue, the `@register_node` import-time
  decorator, and the older contracts and constants modules.

### Changed after the first independent review (before release)

Six concurrency and lifecycle defects found by an independent review, each
now pinned by a regression test:

- A handler that raised `CancelledError` stopped the dispatcher. Each handler
  now runs as its own task; its cancellation is counted (`handler_cancelled`)
  and contained. `drain()` raises if the dispatcher stops, instead of hanging.
- A retained replay could overlap a live delivery and finish after a newer
  value. Replays now go through the dispatcher, ahead of live messages, and a
  subscription receives only messages accepted after it was made.
  `subscribe_with_retained` no longer awaits the handler (call `drain()` to
  wait), so it cannot be cancelled half way. `replay_retained` queues and
  returns the number queued.
- Two simultaneous `start()` calls both opened resources, and `fail()` then
  `stop()` left a node FAILED for the supervisor to restart. Lifecycle calls
  are now serialised (new states STARTING and STOPPING) and an explicit stop
  always ends STOPPED.
- `stop()` closed resources while a handler was still using them. It now lets
  work in hand finish (`STOP_GRACE`), cancels the rest (`CANCEL_GRACE`), then
  runs `on_stop`; work from an ended lifetime cannot publish (`NodeStateError`).
- In-flight work was derived from the error count, so a stuck node could look
  healthy. `NodeStats.in_flight` and `completed` are now explicit counters.
- One hanging lifecycle hook blinded the whole supervisor. Restarts, take-downs
  and retries now run as tracked tasks with `lifecycle_timeout`.

Also: configuration is validated (topics refuse a trailing newline; a budget
quota of 0 is refused, not turned into the default; supervisor intervals and
thresholds are checked); the retained health snapshot is retried until the bus
accepts it; backoff resets after continuous health; a budget read no longer
swallows the `window_rolled` event and `snapshot()` rolls expired windows;
`Message` has an accurately typed constructor; the bus has `shutdown_grace` and
reports `late_handlers`; the test hook fails any test that leaves tasks running
and has a hard watchdog; the comparison document was corrected and re-checked
against each project's own documentation.

### Changed after the second independent review (before release)

Five defects found by a second review, each now pinned by a regression test
in `tests/test_review_pass2.py`:

- Cancelling `stop()` abandoned the teardown, and a second `stop()` then
  reported STOPPED with resources open. The teardown of `stop()` and `fail()`
  now runs as its own task; a cancelled caller does not end it, and the next
  `start()` or `stop()` waits for it.
- A supervisor restart queued behind the owner's `stop()` started the node
  again. Supervisor restarts are now conditional, checked inside the node's
  lifecycle lock: still FAILED, in the lifetime the supervisor saw fail.
- Tasks created by `on_start` could publish into a later lifetime. The
  publication fence now covers `on_start`, and a failed or cancelled start
  ends its lifetime.
- An explicit `replay_retained()` could deliver an older queued value after
  the newer retained one. A replay now sets a per-topic floor for that
  subscription; pending replays are coalesced and dropped on unsubscribe.
- A sensor whose sampler was cancelled from outside its own shutdown died
  silently and looked healthy. It now records the error and fails the node.

Also: the lifetime ends when `STOP_GRACE` does, so a result returned during
the cancellation grace is no longer published; a handler error is counted
even when the bus stops mid-delivery; two simultaneous `stop(drain=True)`
calls both return; `unregister` no longer orphans a restart in progress;
the retained health snapshot follows its content (a budget window rolling
over now updates it without a spend); `sample_interval` must be finite; the
test hook fails a test whose background task fails unseen.

### Changed after the third independent review (before release)

Four cleanup and cancellation defects, each pinned in
`tests/test_review_pass3.py`:

- `bus.stop()` cancelled running handlers twice, cutting short an ordinary
  asynchronous cleanup. Each is now cancelled once and given `shutdown_grace`.
- The supervisor's `lifecycle_timeout` cancelled only its own wait, not the
  node's shielded teardown, so a hanging `on_stop` blocked every later
  `stop()`. The deadline now cancels the teardown too, and the node records
  that its teardown did not finish.
- `on_stop` and tasks it created could publish after their lifetime ended.
  `on_stop` (including the one that undoes a failed start) now runs as the
  lifetime it closes.
- A sampler cancelled between samples died silently. The unexpected-cancel
  check now covers the whole sampling loop.

Also: a `stop()` that joins another stop's failing teardown raises its error;
`unregister` reports a lifecycle call that failed since the last pass; replay
floors are cleared whenever the dispatcher is idle; `max_queue_size` must be
a whole number of at least 1; `register()` refuses to swap a node object while
a lifecycle call of the old one is in progress.

### Changed after the fourth independent review (before release)

The three findings shared one cause (who owns cancellation and cleanup across
lifetimes), so they were fixed with one rule rather than three patches:
docs/DESIGN-NOTES.md, section 5b. Pinned in `tests/test_review_pass4.py`:

- A task an earlier `on_start` created could `fail()` the restarted node.
  Code from an ended lifetime now cannot publish, start, stop or fail the node.
- `stop()` cancelled again a handler the bus deadline had already cancelled,
  cutting short its cleanup; the reverse order did the same. Every cancel in
  the framework now goes through one helper: a task is cancelled at most once.
- `supervisor.stop()` cancelled again a restart its own deadline had
  cancelled, cutting short the undo in `on_start`. Same helper.

Also: a `stop()` that waited on the lock behind a failing teardown now raises
that teardown's error; `supervisor.stop()` reports a lifecycle call that failed
since the last pass; replay floors are reclaimed under continuous traffic, not
only when the bus falls idle; DESIGN-NOTES states that `lifecycle_timeout`
covers only the supervisor's own operations.

### Changed after the fifth independent review (before release)

The fifth review found two more races in the same place, and they were one
mistake: a decision was made, the code awaited, and the old decision was used
in a world that had moved on. The rule written after the fourth review
governed who may cancel a task; nothing governed which life of a node a call
was about. docs/DESIGN-NOTES.md, section 5b, now has four rules, and the
lifecycle code is written so that the mistake is hard to make again: a
lifetime is an object every call holds; a call that must wait does so in one
place, which asks its question again after every change; and state changes
only in plain functions, which cannot wait half way. Pinned in
`tests/test_lifetimes.py`:

- A supervisor restart that had gone out of date could cancel the owner's own
  later stop: the owner's `stop()` raised `CancelledError` and its `on_stop`
  never finished. A restart, take-down or retry now carries the lives it is
  about, ends at once if the owner has moved the node on, and its deadline
  reaches only the cleanup of those lives, and never one a `stop()` is relying
  on.
- A task from a life that was ending could start the node again after waiting
  through the stop's grace. A start now asks again after every wait.
- Found next to them by the new hunter: a stop whose caller gave up was
  forgotten (a FAILED node was then restarted, a starting one came up
  running); the caller of `fail()` received a `CancelledError` meant for the
  cleanup; `on_start` calling `stop()` or `start()` on its own node waited for
  itself for ever; a handler's own `asyncio.timeout` could make the node's
  cancellation be skipped, so `on_stop` ran under a live handler; an `on_stop`
  that awaited a task it had cancelled looked like a cancellation of its
  caller; a task started through another node's hook escaped the publication
  fence; two health passes at once could crash; a stopping bus could stop a
  dispatcher started after it; `bus.stop()` swallowed its caller's own
  cancellation, and a second `stop()` returned before the first one's handlers
  had finished; after an owner restart, a second crash was restarted on the
  first one's schedule.
- A restart's deadline was charged with the time it spent waiting for the
  failed life's cleanup, so the undo of a start that failed after `on_start`
  could be cut short before its `on_stop` had begun. Each hook an errand waits
  on now gets its own `lifecycle_timeout`.
- `supervisor.stop()` returned while a cleanup its take-down had begun, or its
  deadline had cancelled, was still running. It now waits up to a second for
  those too, and never cancels a cleanup itself.
- A schema of `object`, or of any type that is not a number, refused `True`
  and `False`. A flag is still refused where a number is asked for.
- A retry after a circuit's cooldown is now counted like any restart
  (`restart_count`, `total_restarts`, `total_failed_restarts`) and announced on
  `supervisor/restart`.
- A handler call cut off by `bus.stop()` is now counted, in the new
  `handler_interrupted`: every handler call is counted under exactly one fate.
  The README no longer claims node-level counters for every fate.

Also: the test runner used `asyncio.wait_for`, which on Python 3.11 runs the
test in a task of its own, so the check for leftover tasks failed eight tests
on 3.11 alone; it uses `asyncio.timeout` now. The framework acts on its tasks
in the order they began (it used to be the order of their memory addresses),
so a run on a deterministic event loop can be replayed exactly.

Behaviour that changed on purpose: `stop()` is settled when it is called, and
a `start()` still waiting for its turn at that moment returns without running
`on_start`; a `stop()` that takes over a failed node's cleanup raises what
`on_stop` raised; `stop()` called from `on_start`, or from a handler of a node
that is already stopping, returns at once instead of waiting for itself;
`start()` called from `on_start` raises `NodeStateError`; an `on_stop` that
ends in a `CancelledError` nobody sent raises `NodeStateError` instead.

### Changed after the sixth independent review (before release)

The sixth review was a re-check of the fifth's fix. It reproduced both of the
fifth's races 20 times of 20 on the code before that fix and none of 20 after,
and found that the same discipline had not reached the registry. Pinned in
`tests/test_registry_lifetimes.py` and `tests/test_review_pass6.py`:

- **`NodeRegistry.start_all()` and `stop_all()` acted on decisions made before
  their awaits.** A later `stop_all` was overridden by an earlier `start_all`
  that carried on and started what `stop_all` had stopped; a failed
  `start_all` undid a life its owner had opened since; a node was started after
  it had been unregistered and stopped. Bulk calls now follow
  docs/DESIGN-NOTES.md, section 5c: a bulk call is a word to every node
  registered when it is called; the owner's last word wins, whether spoken to
  one node or to all; a bulk call acts only on nodes still registered as the
  same object; and a failed `start_all` undoes only the lives its own task
  opened, while nobody has said anything newer. The hunter now drives
  `start_all`, `stop_all`, `unregister`, `register` and node replacement, and
  finds all three on the previous code without being told (259 of 4,000
  seeds broken); on this code it found one more hole in the first draft of
  the undo rule, now a test too.
- **The undo of a timed-out restart had no deadline.** An `on_start` that
  caught the deadline's cancellation and returned, then failed to subscribe,
  left the supervisor waiting for ever on the `on_stop` that undid it, and the
  node could not be restarted again. Every hook an errand waits on now gets its
  own `lifecycle_timeout`, the undo included; nothing is cancelled twice.
- **Retained-replay floors were pinned by unrelated traffic.** One
  low-priority message waiting behind steady high-priority traffic kept every
  topic's floor alive (200 floors for 200 cleared topics). Floors are now let go
  per topic, as soon as nothing on that topic below the floor is queued. The
  floor test that failed on Python 3.11 and 3.12 waits on events now, not on
  timing.
- **Eager task factories broke the framework's one-step boundaries**
  (`check_once` crashed; a bus stopped by a handler stayed up). Not supported
  in 0.1.0: `MessageBus.start()`, `BaseNode.start()`, `LoopSupervisor.start()`
  and `check_once()` raise `FrameworkError` when they find a task factory
  that runs tasks eagerly. Finding one is best-effort; see "Known
  limitations".
- **A budget transition could be announced twice** when two reports overlapped
  a slow event sink. Each call now decides its announcements before it awaits.

Also: `BaseNode.stop()` documents the one case the supervisor's deadline wins
(a `stop()` that overlaps a cleanup the deadline has already cancelled raises
`NodeStateError`; one that comes after that cleanup has ended returns normally,
and `stats.last_error` records what was left undone); `bus.stop()` warns that
`drain=True` from a handler waits for itself; `supervisor.stop()` no longer
promises that a cancelled restart leaves its node FAILED.

Behaviour that changed on purpose: `start_all` no longer stops nodes that were
already running when it failed; an overtaken `start_all` or `stop_all` skips
its remaining nodes once the node it is on has finished (section 5c); eager
task factories are refused where they are detected.

### Known limitations

In-process only; no persistence; no backpressure; sequential dispatch; late
handlers are tracked but not capped. See docs/DESIGN-NOTES.md, sections 2
and 14, which also has these, left open at release:

- Eager task scheduling is not supported. The four entry points refuse the
  standard eager factories (Python 3.12 and later) and any factory that runs
  their probe eagerly, but the check is best-effort and cached by factory
  identity: a selective or stateful factory, or eager execution switched on
  after startup, can get past it.
- `bus.stop(drain=True)` called from a handler waits for itself.
- `supervisor.stop()` cannot hold back a restart whose `on_start` swallows
  the cancellation; the node can be left RUNNING.
- Bulk registry calls: an overtaken `start_all` or `stop_all` is not
  interrupted, but skips the rest once the node it is on has finished, which
  can be before or after the later call has finished (and a `start_all`
  whose current node fails still raises); a supervisor may restart a crashed
  node that a `stop_all` has not reached yet; a node restarted by a
  supervisor during a failed `start_all` is not undone.
- Cancelling `stop_all()` ends its traversal: stops already issued stand,
  and nodes it has not reached are left untouched. Keep the shutdown task and
  await it, or retry.
- Bulk calls check membership by object identity when they reach each node,
  so unregistering and re-registering the same object does not take it out of
  an earlier call's plan.
- Concurrent `record_usage()` calls may deliver their budget events out of
  order through an `on_event` sink that awaits. The events are not a
  serialised feed of the current state; serialise reporting when ordering
  matters.
- What the interleaving hunter does not cover: whether a bulk call reaches
  every node it should (it judges what the call does at each node it
  reaches), hooks that never finish, budgets, retained-replay ordering beyond
  a few messages, node replacement in the supervisor, nested nodes, eager
  execution, real I/O and the platform's own event loops. Unit tests check
  only part of this: basic bulk-call reach, and that the standard eager
  factories are refused; nothing tests integration with real I/O.

Tested on Python 3.11, 3.12 and 3.13 on Windows only so far.
