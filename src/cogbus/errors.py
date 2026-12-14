"""Exceptions raised by the framework.

The house rule is fail loud: a wiring mistake should stop you at the moment you
make it, with a message that says what to do next. Every exception here derives
from FrameworkError, so one except clause can catch the framework's own
complaints without also swallowing yours.
"""

from __future__ import annotations


class FrameworkError(Exception):
    """Base class for every error the framework raises on purpose."""


class TopicError(FrameworkError, ValueError):
    """A topic name or subscription pattern is malformed."""


class UnknownTopicError(TopicError):
    """A strict bus was asked to carry a topic nobody declared."""


class PayloadTypeError(FrameworkError, TypeError):
    """A payload does not match the schema declared for its topic."""


class UndeclaredPublishError(FrameworkError):
    """A node tried to publish on a topic missing from its PUBLISHES_TO."""


class DuplicateNodeError(FrameworkError, ValueError):
    """Two nodes were registered under the same name."""


class BusNotRunningError(FrameworkError, RuntimeError):
    """An operation needs a started bus (for example ``drain``)."""


class NodeStateError(FrameworkError, RuntimeError):
    """A node was asked to do something its lifecycle state forbids.

    The usual case: code belonging to a lifetime of the node that has ended
    (it was stopped, or it failed) tried to publish.
    """
