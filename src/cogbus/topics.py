"""Topics: named channels, a small pattern grammar, and optional typing.

A topic is a street address, not a function call. Whoever publishes on
``"sensor/temperature"`` does not know or care who is listening, and that
ignorance is the point: it is what lets you add, remove or restart a listener
without touching the speaker.

Names
    Two or more segments joined by "/", conventionally ``domain/action``:
    ``chat/input``, ``state/mood``, ``task/completed/job-42``. A segment may
    contain letters, digits, "-" and "_".

Patterns (for subscribing)
    ``*``   exactly one segment, in any position:      ``chat/*``
    ``**``  one or more trailing segments, last only:  ``chat/**``, or ``**``
            alone for every topic on the bus

    Matching is case-sensitive on every platform and ``*`` never crosses a
    "/". Both points are deliberate: shell-style globbing (fnmatch) folds case
    on Windows only, which makes a subscription mean different things on
    different machines.

Typing
    A TopicRegistry lets you declare the topics your system speaks, whether
    each one is *retained*, and what its payload must contain. The bus checks
    every publish against the declaration, so a malformed payload is stopped
    at the publisher's door instead of travelling three nodes downstream and
    failing somewhere unrelated.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from numbers import Number
from typing import Any, Callable, Iterator, List, Mapping, Optional, Tuple

from .errors import PayloadTypeError, TopicError, UnknownTopicError

# Checked with fullmatch: "$" alone would let a trailing newline through.
_SEGMENT = re.compile(r"[A-Za-z0-9_-]+")

ANY_ONE = "*"
ANY_REST = "**"


def _split(value: object, what: str) -> List[str]:
    if not isinstance(value, str):
        raise TopicError(f"{what} must be a string, got {type(value).__name__}")
    if not value:
        raise TopicError(f"{what} is empty")
    return value.split("/")


def validate_topic(topic: str) -> str:
    """Return ``topic`` if it is a well-formed concrete topic, else raise TopicError."""
    parts = _split(topic, "topic")
    if len(parts) < 2:
        raise TopicError(
            f"topic {topic!r} needs at least two segments, like 'domain/action'"
        )
    for part in parts:
        if not _SEGMENT.fullmatch(part):
            raise TopicError(
                f"topic {topic!r} has an invalid segment {part!r}: segments may "
                "contain letters, digits, '-' and '_' (wildcards belong in "
                "subscription patterns, not in topics)"
            )
    return topic


def validate_pattern(pattern: str) -> str:
    """Return ``pattern`` if it is a well-formed subscription pattern, else raise."""
    parts = _split(pattern, "pattern")
    if parts == [ANY_REST]:
        return pattern
    if parts == [ANY_ONE]:
        raise TopicError(
            "a lone '*' matches nothing, because every topic has at least two "
            "segments; use '**' to match every topic"
        )
    if len(parts) < 2:
        raise TopicError(
            f"pattern {pattern!r} needs at least two segments, like 'domain/*'"
        )
    last = len(parts) - 1
    for index, part in enumerate(parts):
        if part == ANY_REST:
            if index != last:
                raise TopicError(
                    f"pattern {pattern!r}: '**' is only allowed as the last segment"
                )
        elif part != ANY_ONE and not _SEGMENT.fullmatch(part):
            raise TopicError(f"pattern {pattern!r} has an invalid segment {part!r}")
    return pattern


def matches(pattern: str, topic: str) -> bool:
    """True if the concrete ``topic`` falls under ``pattern``."""
    p = pattern.split("/")
    t = topic.split("/")
    if p[-1] == ANY_REST:
        head = p[:-1]
        return len(t) > len(head) and all(
            a == ANY_ONE or a == b for a, b in zip(head, t)
        )
    return len(p) == len(t) and all(a == ANY_ONE or a == b for a, b in zip(p, t))


def overlaps(a: str, b: str) -> bool:
    """True if some topic could match both patterns.

    The registry uses this to ask "could anything this node publishes ever
    reach that subscriber?" when either side was declared with a wildcard.
    """
    pa = a.split("/")
    pb = b.split("/")
    for index in range(max(len(pa), len(pb))):
        sa = pa[index] if index < len(pa) else None
        sb = pb[index] if index < len(pb) else None
        if sa == ANY_REST:
            return sb is not None
        if sb == ANY_REST:
            return sa is not None
        if sa is None or sb is None:
            return False
        if sa != ANY_ONE and sb != ANY_ONE and sa != sb:
            return False
    return True


# A schema maps each required payload key to the type (or tuple of types) its
# value must have. Extra keys are always allowed: a schema is a floor, not a cage.
Schema = Mapping[str, Any]
Validator = Callable[[Mapping[str, Any]], None]


def _type_names(expected: Tuple[type, ...]) -> str:
    return " or ".join(t.__name__ for t in expected)


@dataclass(frozen=True, slots=True)
class TopicSpec:
    """What one topic promises.

    retained   keep the last message and hand it to late subscribers. Use it
               for state ("what IS the mood?"), not for events ("what
               HAPPENED?").
    schema     required payload keys and their types
    validator  any extra check; raise an exception to reject the payload
    """

    name: str
    description: str = ""
    retained: bool = False
    schema: Optional[Schema] = None
    validator: Optional[Validator] = None

    def check(self, payload: Mapping[str, Any]) -> None:
        """Raise PayloadTypeError unless ``payload`` satisfies this topic."""
        for key, expected in (self.schema or {}).items():
            if key not in payload:
                raise PayloadTypeError(
                    f"topic {self.name!r} requires payload key {key!r}"
                )
            types = expected if isinstance(expected, tuple) else (expected,)
            value = payload[key]
            if isinstance(value, bool):
                # Python calls True an int. A schema that asks for a number is
                # not satisfied by a flag; one that asks for bool, or for
                # something as wide as object, is.
                ok = any(
                    isinstance(value, kind) and (kind is bool or not issubclass(kind, Number))
                    for kind in types
                )
            else:
                # An int is an acceptable float (the usual numeric tower).
                ok = isinstance(value, types) or (float in types and isinstance(value, int))
            if not ok:
                raise PayloadTypeError(
                    f"topic {self.name!r}: payload key {key!r} must be "
                    f"{_type_names(types)}, got {type(value).__name__}"
                )
        if self.validator is not None:
            try:
                self.validator(payload)
            except PayloadTypeError:
                raise
            except Exception as exc:
                raise PayloadTypeError(
                    f"topic {self.name!r}: payload rejected by validator: {exc}"
                ) from exc


class TopicRegistry:
    """The list of topics a system speaks, written down in one place.

    ``declare`` returns the topic name, so a registry doubles as a tidy home
    for constants and your editor can autocomplete them::

        topics = TopicRegistry()

        class T:
            TICK = topics.declare("clock/tick", schema={"n": int})
            MOOD = topics.declare("state/mood", retained=True)

    Hand the registry to ``MessageBus(topics=topics)`` and the bus will check
    payloads and retain state topics on its own. With ``strict_topics=True`` it
    also refuses any topic that was never declared, which turns a typo in a
    topic string from a silent no-op into an immediate error.
    """

    def __init__(self) -> None:
        self._specs: dict[str, TopicSpec] = {}

    def declare(
        self,
        name: str,
        *,
        description: str = "",
        retained: bool = False,
        schema: Optional[Schema] = None,
        validator: Optional[Validator] = None,
        exist_ok: bool = False,
    ) -> str:
        """Declare a topic and return its name."""
        validate_topic(name)
        for key, expected in (schema or {}).items():
            kinds = expected if isinstance(expected, tuple) else (expected,)
            if not kinds or not all(isinstance(kind, type) for kind in kinds):
                raise TypeError(
                    f"schema for topic {name!r}: key {key!r} must map to a type or a "
                    "tuple of types, such as float or (int, str). For anything "
                    "richer, pass validator=..."
                )
        if name in self._specs:
            if exist_ok:
                return name
            raise TopicError(f"topic {name!r} is already declared")
        self._specs[name] = TopicSpec(
            name=name,
            description=description,
            retained=retained,
            schema=dict(schema) if schema else None,
            validator=validator,
        )
        return name

    def get(self, name: str) -> Optional[TopicSpec]:
        return self._specs.get(name)

    def require(self, name: str) -> TopicSpec:
        spec = self._specs.get(name)
        if spec is None:
            raise UnknownTopicError(
                f"topic {name!r} is not declared in this TopicRegistry"
            )
        return spec

    def is_retained(self, name: str) -> bool:
        spec = self._specs.get(name)
        return bool(spec and spec.retained)

    def names(self) -> frozenset:
        return frozenset(self._specs)

    def describe(self) -> List[dict]:
        """One row per topic, for generated docs and dashboards."""
        return [
            {
                "name": spec.name,
                "description": spec.description,
                "retained": spec.retained,
                "schema": {
                    key: _type_names(value if isinstance(value, tuple) else (value,))
                    for key, value in (spec.schema or {}).items()
                },
            }
            for spec in sorted(self._specs.values(), key=lambda s: s.name)
        ]

    def __contains__(self, name: object) -> bool:
        return name in self._specs

    def __iter__(self) -> Iterator[TopicSpec]:
        return iter(self._specs.values())

    def __len__(self) -> int:
        return len(self._specs)
