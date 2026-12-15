# Contributing

Thank you for looking. This is a small project from a small lab, and careful
contributions of any size are welcome: a clearer sentence in the docs counts.

## Getting set up

```
python -m venv .venv
.venv/bin/python -m pip install pytest        # Windows: .venv\Scripts\python
.venv/bin/python -m pytest
```

That is the whole toolchain. The suite runs from a fresh clone, needs only
pytest, and takes a few seconds.

## What we care about

**The standard library only.** The package has no runtime dependencies, and we
would like to keep it that way. If a feature needs a dependency, it probably
belongs in a separate package that builds on this one.

**Every claim is tested.** If the README or the docs say the framework does
something, a test shows it. If you change behaviour, change the sentence that
describes it in the same pull request. The README quickstart and both examples
are run by the test suite.

**Tests are written for a stranger.** A test's name is a sentence about
behaviour (`test_a_late_subscriber_receives_the_retained_value_first`), and
its body should make sense to someone who has not read the implementation.
Where the code takes a clock (the supervisor, budgets, pending requests,
time to live), tests pass a `FakeClock` and move it instead of sleeping.
Handler timeouts, sensors and lifecycle races use short real timers; keep
them short. A test that leaves a task running, or lets a background task
fail unseen, fails.

**Fail loud.** Do not add an `except` that hides an error. If something cannot
work, raise, and write the message for the person who will read it at a bad
moment: say what is wrong and what to do next.

**Comments say why.** The code already says what. A comment earns its place by
explaining a decision, and a short metaphor is welcome when it makes the
decision easier to remember. ("A watchman who dozes at one bedside guards
nobody else.")

**Plain words for people.** In prose we write "you" or "people", not "users",
and "AI" for AI systems, not "assistant".

**Limits are documented.** If your change has a cost or a case it does not
handle, add it to docs/DESIGN-NOTES.md. We would rather be read as modest than
found out.

**Lifecycle changes meet the hunter.** If you touch how nodes start, stop,
fail or are supervised, run `python tests/interleavings.py --minutes 5` (with
the package importable) before you open a pull request. It plays random
interleavings of lifecycle calls and checks the promises of DESIGN-NOTES,
sections 5a and 5b, after every step; the suite runs a few hundred of them,
which catches regressions but not the rare ones. If it finds something, it
prints a short trace and the line that replays it.

## Proposing a change

For anything larger than a fix, open an issue first and describe the problem
before the solution. Changes to delivery semantics (ordering, retention, what
happens when a queue is full) need particular care, because existing systems
quietly depend on them.

## Sign-off

By contributing you certify the Developer Certificate of Origin
(https://developercertificate.org): that you wrote the change or have the right
to submit it under the project's licence. Add a `Signed-off-by:` line to your
commits (`git commit -s`).

The project's licence is Apache-2.0 (see [LICENSE](LICENSE)). There is no
contributor agreement to sign: you keep the rights to what you wrote.

## Conduct

Be kind, be specific, and assume the other person is trying to make the thing
better. If something goes wrong between people here, write to
innovate@therealcat.ai.

## Security

Please do not report a security problem in a public issue. See
[SECURITY.md](SECURITY.md).
