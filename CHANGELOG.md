# Changelog

This project follows [Keep a Changelog](https://keepachangelog.com/) and, from
1.0 onwards, semantic versioning. Before 1.0, minor versions may break things.

## [0.1.0] - unreleased

The first public version, under the Apache-2.0 licence: a port of the node,
topic and bus framework that had lived inside the lab's own application since
January 2026. It is a port and not a copy. The design has months of use inside
the lab's own system; none of this standalone code has production use. This
entry records how it differs from that original, which is not public, and what
four independent reviews changed before release.

### Added

- `TopicRegistry` and `TopicSpec`: declare topics, mark them retained, and give
  them a payload schema or validator that the bus checks on publish.
- `strict_topics=True`: a bus that refuses undeclared topics.
- `MessageBus.drain()`, `publish_nowait()`, `replay_retained()`, `pending()`.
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
- Its own test suite (252 tests) and documentation.

### Changed

- **Wildcards** use a segment grammar: `*` is one segment, `**` is the tail.
  The original used `fnmatch`, where `*` crossed "/" and matching ignored case
  on Windows only. A lone `*` is now an error that tells you to use `**`.
- **One message type.** The original had a TypedDict on the bus and a dataclass
  in nodes. `Message` is now a single frozen dataclass with a read-only payload.
- **Explicit objects** replace the global `get_bus()`, `get_registry()` and
  `get_supervisor()` singletons. Nodes take the bus as a constructor argument.
- **Idle dispatch** waits on an event; the original polled every 10 ms.
- **Publishing on an undeclared topic raises**; the original logged a warning.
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

### Known limitations

In-process only; no persistence; no backpressure; sequential dispatch; late
handlers are tracked but not capped. See docs/DESIGN-NOTES.md, sections 2
and 14. Tested on Python 3.13 on Windows only so far.
