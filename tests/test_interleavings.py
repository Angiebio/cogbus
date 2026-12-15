"""The hunter, briefly: a few hundred random interleavings on every run.

tests/interleavings.py explains itself. Run it from the command line for
thousands of seeds; here it plays enough to catch a regression in the rules
of docs/DESIGN-NOTES.md, section 5b, and prints a short replayable trace if it
does.
"""

import logging

import pytest

from interleavings import hunt, play, report, shrink


def test_three_hundred_interleavings_keep_every_promise():
    logging.disable(logging.CRITICAL)   # the framework logs every failure we cause on purpose
    try:
        failures, played, _ = hunt(range(300))
        if failures:
            seed, kind = failures[0]
            keep, order = shrink(seed, kind)
            world, broken = play(seed, keep, order)
            pytest.fail(report(seed, keep, order, world, broken), pytrace=False)
    finally:
        logging.disable(logging.NOTSET)
    assert played == 300
