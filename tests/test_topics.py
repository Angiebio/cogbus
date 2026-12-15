"""Topic names, subscription patterns, and typed topics."""

import numbers

import pytest

from cogbus import (
    Message,
    MessageBus,
    PayloadTypeError,
    TopicError,
    TopicRegistry,
    UnknownTopicError,
    matches,
    overlaps,
    validate_pattern,
    validate_topic,
)


@pytest.mark.parametrize(
    "topic", ["chat/input", "task/completed/job-42", "a/b/c/d", "state/mood_2"]
)
def test_well_formed_topics_are_accepted(topic):
    assert validate_topic(topic) == topic


@pytest.mark.parametrize(
    "topic",
    ["", "chat", "chat/", "/chat", "chat//input", "chat/in put", "chat/*", "chat/input!", None, 7],
)
def test_malformed_topics_are_refused(topic):
    with pytest.raises(TopicError):
        validate_topic(topic)


@pytest.mark.parametrize("pattern", ["chat/input", "chat/*", "*/input", "a/*/c", "chat/**", "**"])
def test_well_formed_patterns_are_accepted(pattern):
    assert validate_pattern(pattern) == pattern


@pytest.mark.parametrize("pattern", ["", "chat", "chat/**/x", "chat/in*", "**/x"])
def test_malformed_patterns_are_refused(pattern):
    with pytest.raises(TopicError):
        validate_pattern(pattern)


def test_a_lone_star_is_refused_with_advice():
    with pytest.raises(TopicError, match=r"use '\*\*' to match every topic"):
        validate_pattern("*")


@pytest.mark.parametrize(
    "pattern, topic, expected",
    [
        ("chat/input", "chat/input", True),
        ("chat/input", "chat/output", False),
        ("chat/*", "chat/input", True),
        ("chat/*", "chat/room/input", False),
        ("*/input", "chat/input", True),
        ("a/*/c", "a/b/c", True),
        ("a/*/c", "a/b/d", False),
        ("chat/**", "chat/input", True),
        ("chat/**", "chat/room/input", True),
        ("chat/**", "chat", False),
        ("**", "anything/at/all", True),
        ("chat/*", "Chat/input", False),
    ],
)
def test_matching(pattern, topic, expected):
    assert matches(pattern, topic) is expected


@pytest.mark.parametrize(
    "a, b, expected",
    [
        ("chat/input", "chat/input", True),
        ("chat/*", "chat/input", True),
        ("chat/**", "chat/room/input", True),
        ("a/*/c", "a/b/*", True),
        ("chat/*", "chat/room/input", False),
        ("chat/input", "memory/query", False),
        ("**", "chat/*", True),
    ],
)
def test_overlap(a, b, expected):
    assert overlaps(a, b) is expected
    assert overlaps(b, a) is expected


def test_declare_returns_the_name_so_a_registry_can_hold_constants():
    topics = TopicRegistry()

    class T:
        TICK = topics.declare("clock/tick", description="one per second")
        MOOD = topics.declare("state/mood", retained=True)

    assert T.TICK == "clock/tick"
    assert "clock/tick" in topics and len(topics) == 2
    assert topics.is_retained(T.MOOD) and not topics.is_retained(T.TICK)
    assert topics.names() == {"clock/tick", "state/mood"}
    assert [row["name"] for row in topics.describe()] == ["clock/tick", "state/mood"]


def test_declaring_a_topic_twice_is_an_error_unless_you_say_so():
    topics = TopicRegistry()
    topics.declare("clock/tick")
    with pytest.raises(TopicError):
        topics.declare("clock/tick")
    assert topics.declare("clock/tick", exist_ok=True) == "clock/tick"


def test_require_names_the_missing_topic():
    with pytest.raises(UnknownTopicError, match="clock/tock"):
        TopicRegistry().require("clock/tock")


def test_a_schema_is_a_floor_not_a_cage():
    topics = TopicRegistry()
    topics.declare("sensor/temperature", schema={"celsius": float, "unit": str})
    spec = topics.require("sensor/temperature")

    spec.check({"celsius": 21.5, "unit": "C"})
    spec.check({"celsius": 21, "unit": "C"})                    # an int is a fine float
    spec.check({"celsius": 21.5, "unit": "C", "room": "lab"})   # extra keys are welcome


@pytest.mark.parametrize(
    "payload, complaint",
    [
        ({"unit": "C"}, "requires payload key 'celsius'"),
        ({"celsius": "warm", "unit": "C"}, "must be float, got str"),
        ({"celsius": True, "unit": "C"}, "must be float, got bool"),
    ],
)
def test_a_schema_rejects_what_does_not_fit(payload, complaint):
    topics = TopicRegistry()
    topics.declare("sensor/temperature", schema={"celsius": float, "unit": str})
    with pytest.raises(PayloadTypeError, match=complaint):
        topics.require("sensor/temperature").check(payload)


@pytest.mark.parametrize("value", [True, False])
@pytest.mark.parametrize("kind, fits", [
    (object, True), ((str, object), True), (bool, True), ((int, bool), True),
    (int, False), (float, False), ((int, str), False), (numbers.Number, False),
])
def test_a_flag_fits_whatever_is_not_a_number(value, kind, fits):
    topics = TopicRegistry()
    topics.declare("state/flag", schema={"value": kind})
    spec = topics.require("state/flag")
    if fits:
        spec.check({"value": value})
    else:
        with pytest.raises(PayloadTypeError):
            spec.check({"value": value})


def test_a_schema_may_offer_alternatives():
    topics = TopicRegistry()
    topics.declare("job/result", schema={"value": (int, str)})
    topics.require("job/result").check({"value": 3})
    topics.require("job/result").check({"value": "three"})
    with pytest.raises(PayloadTypeError, match="int or str"):
        topics.require("job/result").check({"value": 3.0})


def test_a_validator_can_say_no():
    def in_range(payload):
        if not -90 <= payload["celsius"] <= 60:
            raise ValueError("outside the range this planet offers")

    topics = TopicRegistry()
    topics.declare("sensor/temperature", schema={"celsius": float}, validator=in_range)
    topics.require("sensor/temperature").check({"celsius": 20.0})
    with pytest.raises(PayloadTypeError, match="outside the range"):
        topics.require("sensor/temperature").check({"celsius": 400.0})


async def test_the_bus_stops_a_bad_payload_at_the_publishers_door():
    topics = TopicRegistry()
    temperature = topics.declare("sensor/temperature", schema={"celsius": float})
    bus = MessageBus(topics=topics)

    assert await bus.publish(Message(temperature, {"celsius": 21.5}))
    with pytest.raises(PayloadTypeError):
        await bus.publish(Message(temperature, {"celsius": "warm"}))
    assert bus.pending() == 1


async def test_undeclared_topics_pass_a_lenient_bus_and_fail_a_strict_one():
    topics = TopicRegistry()
    topics.declare("chat/input")

    lenient = MessageBus(topics=topics)
    assert await lenient.publish(Message("chat/inptu", {}))   # the typo sails through

    strict = MessageBus(topics=topics, strict_topics=True)
    assert await strict.publish(Message("chat/input", {}))
    with pytest.raises(UnknownTopicError, match="chat/inptu"):
        await strict.publish(Message("chat/inptu", {}))       # the typo is caught


def test_a_strict_bus_needs_a_registry():
    with pytest.raises(ValueError):
        MessageBus(strict_topics=True)


def test_a_schema_is_made_of_types_and_says_so_when_it_is_not():
    topics = TopicRegistry()
    with pytest.raises(TypeError, match="must map to a type"):
        topics.declare("sensor/temperature", schema={"celsius": "float"})
