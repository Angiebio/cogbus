"""Publish and subscribe: the behaviour every other feature stands on."""

import asyncio
import dataclasses

import pytest

from cogbus import BusNotRunningError, Message, MessageBus, Priority, TopicError

from helpers import Recorder, running


async def test_a_published_message_reaches_its_subscriber():
    bus = MessageBus()
    got = Recorder()
    bus.subscribe("chat/input", got)

    async with running(bus):
        accepted = await bus.publish(Message("chat/input", {"text": "hello"}))
        await bus.drain()

    assert accepted is True
    assert got.payloads == [{"text": "hello"}]


async def test_every_subscriber_gets_its_own_delivery():
    bus = MessageBus()
    first, second = Recorder(), Recorder()
    bus.subscribe("chat/input", first)
    bus.subscribe("chat/input", second)

    async with running(bus):
        await bus.publish(Message("chat/input", {"text": "hello"}))
        await bus.drain()

    assert len(first.messages) == 1 and len(second.messages) == 1


async def test_publishing_to_nobody_is_allowed_and_counted():
    bus = MessageBus()
    async with running(bus):
        assert await bus.publish(Message("chat/input", {}))
        await bus.drain()

    stats = bus.stats()
    assert stats["published"] == 1
    assert stats["undelivered"] == 1
    assert stats["delivered"] == 0


async def test_star_matches_exactly_one_segment():
    bus = MessageBus()
    got = Recorder()
    bus.subscribe("chat/*", got)

    async with running(bus):
        for topic in ("chat/input", "chat/room/input", "other/input"):
            await bus.publish(Message(topic, {}))
        await bus.drain()

    assert got.topics == ["chat/input"]


async def test_double_star_matches_everything_below():
    bus = MessageBus()
    below_chat, everything = Recorder(), Recorder()
    bus.subscribe("chat/**", below_chat)
    bus.subscribe("**", everything)

    async with running(bus):
        for topic in ("chat/input", "chat/room/input", "other/input"):
            await bus.publish(Message(topic, {}))
        await bus.drain()

    assert below_chat.topics == ["chat/input", "chat/room/input"]
    assert everything.topics == ["chat/input", "chat/room/input", "other/input"]


async def test_matching_is_case_sensitive_on_every_platform():
    bus = MessageBus()
    got = Recorder()
    bus.subscribe("chat/input", got)

    async with running(bus):
        await bus.publish(Message("Chat/Input", {}))
        await bus.drain()

    assert got.messages == []


async def test_unsubscribe_stops_delivery():
    bus = MessageBus()
    got = Recorder()
    subscription = bus.subscribe("chat/input", got)

    async with running(bus):
        await bus.publish(Message("chat/input", {"n": 1}))
        await bus.drain()
        assert bus.unsubscribe(subscription) is True
        assert bus.unsubscribe(subscription) is False
        await bus.publish(Message("chat/input", {"n": 2}))
        await bus.drain()

    assert got.payloads == [{"n": 1}]


async def test_messages_published_before_start_wait_in_the_queue():
    bus = MessageBus()
    got = Recorder()
    bus.subscribe("chat/input", got)
    await bus.publish(Message("chat/input", {"early": True}))
    assert bus.pending() == 1

    async with running(bus):
        await bus.drain()

    assert got.payloads == [{"early": True}]


async def test_higher_priority_is_delivered_first():
    bus = MessageBus()
    got = Recorder()
    bus.subscribe("job/run", got)
    for priority in ("low", "normal", "urgent", "high"):
        await bus.publish(Message("job/run", {"p": priority}, priority=priority))

    async with running(bus):
        await bus.drain()

    assert [p["p"] for p in got.payloads] == ["urgent", "high", "normal", "low"]


async def test_equal_priority_is_first_in_first_out():
    bus = MessageBus()
    got = Recorder()
    bus.subscribe("job/run", got)
    for n in range(5):
        await bus.publish(Message("job/run", {"n": n}))

    async with running(bus):
        await bus.drain()

    assert [p["n"] for p in got.payloads] == [0, 1, 2, 3, 4]


async def test_one_failing_handler_does_not_disturb_the_others():
    bus = MessageBus()
    good = Recorder()

    async def bad(message):
        raise RuntimeError("this handler is broken")

    bus.subscribe("chat/input", bad, name="bad")
    bus.subscribe("chat/input", good, name="good")

    async with running(bus):
        await bus.publish(Message("chat/input", {"n": 1}))
        await bus.publish(Message("chat/input", {"n": 2}))
        await bus.drain()

    assert good.payloads == [{"n": 1}, {"n": 2}]
    stats = bus.stats()
    assert stats["handler_errors"] == 2
    assert stats["delivered"] == 2
    assert stats["running"] is False


async def test_a_message_that_waits_past_its_ttl_is_dropped(clock):
    bus = MessageBus(clock=clock)
    got = Recorder()
    bus.subscribe("job/run", got)
    await bus.publish(Message("job/run", {"stale": True}, ttl_seconds=5))
    await bus.publish(Message("job/run", {"fresh": True}, ttl_seconds=60))
    clock.advance(10)

    async with running(bus):
        await bus.drain()

    assert got.payloads == [{"fresh": True}]
    assert bus.stats()["expired"] == 1


async def test_a_full_queue_rejects_the_publish_and_says_so():
    """There is no backpressure: a full queue sheds load and tells the publisher."""
    bus = MessageBus(max_queue_size=2)

    results = [await bus.publish(Message("job/run", {"n": n})) for n in range(3)]

    assert results == [True, True, False]
    assert bus.pending() == 2
    assert bus.stats()["rejected"] == 1


async def test_each_priority_has_its_own_capacity():
    bus = MessageBus(max_queue_size=1)

    assert await bus.publish(Message("job/run", {}, priority=Priority.LOW)) is True
    assert await bus.publish(Message("job/run", {}, priority=Priority.LOW)) is False
    # Low-priority chatter has filled its queue; an urgent message still gets in.
    assert await bus.publish(Message("job/run", {}, priority=Priority.URGENT)) is True


async def test_handler_timeout_cancels_a_slow_handler_and_the_bus_moves_on():
    bus = MessageBus(handler_timeout=0.05)
    got = Recorder()

    async def slow(message):
        await asyncio.sleep(30)

    bus.subscribe("slow/lane", slow, name="slow")
    bus.subscribe("fast/lane", got)

    async with running(bus):
        await bus.publish(Message("slow/lane", {}))
        await bus.publish(Message("fast/lane", {}))
        await bus.drain()

    assert got.topics == ["fast/lane"]
    assert bus.stats()["handler_timeouts"] == 1


async def test_handlers_may_publish_and_drain_waits_for_the_whole_chain():
    bus = MessageBus()
    end = Recorder()

    async def relay(message):
        await bus.publish(message.reply("step/two", {"n": message.payload["n"] + 1}))

    bus.subscribe("step/one", relay)
    bus.subscribe("step/two", end)

    async with running(bus):
        await bus.publish(Message("step/one", {"n": 1}))
        await bus.drain()

    assert end.payloads == [{"n": 2}]


async def test_stop_with_drain_delivers_what_is_queued():
    bus = MessageBus()
    got = Recorder()
    bus.subscribe("job/run", got)
    await bus.start()
    for n in range(20):
        await bus.publish(Message("job/run", {"n": n}))
    await bus.stop(drain=True)

    assert len(got.messages) == 20


async def test_drain_needs_a_running_bus():
    with pytest.raises(BusNotRunningError):
        await MessageBus().drain()


async def test_a_malformed_topic_is_the_publishers_problem():
    bus = MessageBus()
    with pytest.raises(TopicError):
        await bus.publish(Message("no-domain", {}))
    with pytest.raises(TopicError):
        await bus.publish(Message("chat/*", {}))
    with pytest.raises(TypeError):
        await bus.publish({"topic": "chat/input"})


def test_a_message_is_read_only():
    message = Message("chat/input", {"n": 1})
    with pytest.raises(TypeError):
        message.payload["n"] = 2
    with pytest.raises(dataclasses.FrozenInstanceError):
        message.topic = "chat/other"


def test_a_message_copies_the_payload_it_was_given():
    original = {"n": 1}
    message = Message("chat/input", original)
    original["n"] = 99
    assert message.payload["n"] == 1


def test_priority_accepts_names_and_rejects_nonsense():
    assert Message("a/b", {}, priority="HIGH").priority is Priority.HIGH
    assert Message("a/b", {}, priority=3).priority is Priority.URGENT
    with pytest.raises(ValueError):
        Message("a/b", {}, priority="whenever")


def test_reply_keeps_the_trace_id():
    question = Message("memory/query", {"q": "where"})
    answer = question.reply("memory/result", {"a": "here"})
    assert answer.trace_id == question.trace_id
    assert answer.topic == "memory/result"
    assert Message("a/b").trace_id != question.trace_id


async def test_stats_include_latency_per_subscriber():
    bus = MessageBus()
    bus.subscribe("chat/input", Recorder(), name="listener")
    async with running(bus):
        await bus.publish(Message("chat/input", {}))
        await bus.drain()

    latency = bus.stats()["handler_latency_ms"]["listener"]
    assert latency["count"] == 1
    assert latency["max_ms"] >= 0


async def test_every_handler_call_is_counted_under_exactly_one_fate():
    busy, forever = asyncio.Event(), asyncio.Event()

    async def handler(message):
        fate = message.payload["fate"]
        if fate == "raises":
            raise RuntimeError("bad")
        if fate == "cancels itself":
            raise asyncio.CancelledError()
        if fate != "returns":
            busy.set()
            await forever.wait()

    bus = MessageBus(handler_timeout=0.02)
    bus.subscribe("job/run", handler, name="handler")
    await bus.start()
    for fate in ("returns", "raises", "cancels itself", "overruns"):
        await bus.publish(Message("job/run", {"fate": fate}))
    await bus.drain()
    busy.clear()
    await bus.publish(Message("job/run", {"fate": "is cut off"}))
    await busy.wait()
    await bus.stop()                                   # while the last one is running

    stats = bus.stats()
    fates = ["delivered", "handler_errors", "handler_cancelled", "handler_timeouts",
             "handler_interrupted"]
    assert {fate: stats[fate] for fate in fates} == dict.fromkeys(fates, 1)
    assert stats["handler_latency_ms"]["handler"]["count"] == 5


async def test_five_thousand_messages_cross_a_relay_in_order_and_none_go_missing():
    bus = MessageBus(max_queue_size=10_000)
    end = Recorder()

    async def relay(message):
        await bus.publish(message.reply("lane/two", {"n": message.payload["n"]}))

    async def faulty(message):
        if message.payload["n"] % 100 == 0:
            raise RuntimeError("one in a hundred")

    bus.subscribe("lane/one", relay, name="relay")
    bus.subscribe("lane/one", faulty, name="faulty")
    bus.subscribe("lane/two", end, name="end")

    async with running(bus):
        for n in range(5000):
            assert await bus.publish(Message("lane/one", {"n": n}))
        await bus.drain()

    assert [p["n"] for p in end.payloads] == list(range(5000))
    stats = bus.stats()
    assert stats["published"] == 10_000
    assert stats["handler_errors"] == 50
    assert stats["delivered"] == 5000 + 4950 + 5000
    assert stats["rejected"] == stats["expired"] == stats["undelivered"] == 0
    assert bus.pending() == 0


def test_a_payload_can_be_copied_out_as_a_plain_dict_for_json():
    import json

    message = Message("chat/input", {"text": "hello"}, priority="high")
    assert json.dumps(dict(message.payload)) == '{"text": "hello"}'
    assert json.loads(json.dumps(message.to_dict()))["priority"] == "high"
