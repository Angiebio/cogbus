"""The message: the only thing that ever travels on the bus.

A message is a sealed envelope. The address (topic), the urgency (priority) and
the postmark (source, trace_id, timestamp) are written on the outside, and the
letter itself (payload) stays inside. Keeping the postmark out of the payload
means a subscriber never has to wonder which keys are its data and which are
plumbing.
"""

from __future__ import annotations

import time
import uuid
from dataclasses import dataclass, replace
from enum import IntEnum
from types import MappingProxyType
from typing import Any, Mapping, Optional, Union


class Priority(IntEnum):
    """Delivery order. Higher goes first; equal priorities are first in, first out."""

    LOW = 0
    NORMAL = 1
    HIGH = 2
    URGENT = 3

    @classmethod
    def coerce(cls, value: Union["Priority", str, int]) -> "Priority":
        """Accept a Priority, its name in any case ("high"), or its number."""
        if isinstance(value, cls):
            return value
        if isinstance(value, str):
            try:
                return cls[value.upper()]
            except KeyError:
                names = ", ".join(p.name.lower() for p in cls)
                raise ValueError(f"unknown priority {value!r}; expected one of: {names}") from None
        return cls(value)


# The default payload: empty, and shared safely because it is read-only.
_NO_PAYLOAD: Mapping[str, Any] = MappingProxyType({})


def new_trace_id() -> str:
    """A fresh correlation id for a chain of messages."""
    return uuid.uuid4().hex


@dataclass(frozen=True, slots=True, init=False)
class Message:
    """An immutable envelope.

    topic        where it is going, for example ``"sensor/temperature"``
    payload      your data; a mapping, exposed read-only at the top level
    priority     Priority or its name; decides the order of delivery
    ttl_seconds  drop the message if it waits in the queue longer than this
    source       name of the node that published it (filled in by the node)
    trace_id     correlation id; use ``reply`` to carry it down a chain
    timestamp    wall-clock creation time, seconds since the epoch

    One message object is handed to every subscriber, so the payload is wrapped
    read-only: a subscriber that tries ``msg.payload["x"] = 1`` gets a TypeError
    instead of silently changing what the next subscriber sees. Nested values
    are still shared by reference; treat them as read-only too. When you need
    a plain dict (to change it, or for ``json.dumps``), take a copy with
    ``dict(message.payload)`` or ``message.to_dict()``.
    """

    topic: str
    payload: Mapping[str, Any]
    priority: Priority
    ttl_seconds: Optional[float]
    source: str
    trace_id: str
    timestamp: float

    # Written by hand rather than generated, so that its annotations say what
    # it really accepts (a priority's name or number as well as a Priority),
    # while the attribute itself is always a normalised Priority.
    def __init__(
        self,
        topic: str,
        payload: Mapping[str, Any] = _NO_PAYLOAD,
        priority: Union[Priority, str, int] = Priority.NORMAL,
        ttl_seconds: Optional[float] = None,
        source: str = "",
        trace_id: Optional[str] = None,
        timestamp: Optional[float] = None,
    ) -> None:
        if not isinstance(payload, Mapping):
            raise TypeError(
                f"payload must be a mapping (dict-like), got {type(payload).__name__}"
            )
        if ttl_seconds is not None and not ttl_seconds >= 0:
            raise ValueError("ttl_seconds cannot be negative (or NaN)")
        set_ = object.__setattr__
        set_(self, "topic", topic)
        set_(self, "payload", MappingProxyType(dict(payload)))
        set_(self, "priority", Priority.coerce(priority))
        set_(self, "ttl_seconds", ttl_seconds)
        set_(self, "source", source)
        set_(self, "trace_id", new_trace_id() if trace_id is None else trace_id)
        set_(self, "timestamp", time.time() if timestamp is None else timestamp)

    def reply(
        self,
        topic: str,
        payload: Optional[Mapping[str, Any]] = None,
        *,
        priority: Union[Priority, str, int, None] = None,
        ttl_seconds: Optional[float] = None,
    ) -> "Message":
        """A new message on another topic that keeps this one's trace_id.

        A thought that passes through five nodes should still be one thought
        when you read the logs afterwards. Replying, rather than building a
        fresh Message, is what keeps the thread unbroken.
        """
        return Message(
            topic=topic,
            payload=payload or {},
            priority=self.priority if priority is None else priority,
            ttl_seconds=ttl_seconds,
            trace_id=self.trace_id,
        )

    def with_source(self, source: str) -> "Message":
        """A copy stamped with the name of the node that sent it."""
        return replace(self, source=source)

    def to_dict(self) -> dict:
        """A plain-dict copy, for logs and for bridges to other systems."""
        return {
            "topic": self.topic,
            "payload": dict(self.payload),
            "priority": self.priority.name.lower(),
            "ttl_seconds": self.ttl_seconds,
            "source": self.source,
            "trace_id": self.trace_id,
            "timestamp": self.timestamp,
        }
