"""Retained topics: how a late subscriber learns the current state.

Events happen once and are gone. State stays true until it changes. A
retained topic keeps its last message, so that whoever arrives later can be
told what is true now instead of waiting for the next change.
"""

from cogbus import Message, MessageBus, TopicRegistry

from helpers import Recorder, running


async def test_an_ordinary_subscriber_misses_what_came_before_it():
    bus = MessageBus()
    async with running(bus):
        await bus.publish(Message("chat/input", {"text": "anyone there?"}))
        await bus.drain()
        late = Recorder()
        bus.subscribe("chat/input", late)
        await bus.drain()

    assert late.messages == []


async def test_a_late_subscriber_receives_the_retained_value_first():
    bus = MessageBus()
    async with running(bus):
        await bus.publish(Message("state/mood", {"mood": "curious"}), retain=True)
        await bus.drain()

        late = Recorder()
        await bus.subscribe_with_retained("state/mood", late)
        await bus.drain()                   # the replay travels through the dispatcher

        assert late.payloads == [{"mood": "curious"}]


async def test_only_the_latest_value_is_retained():
    bus = MessageBus()
    async with running(bus):
        for mood in ("curious", "tired", "content"):
            await bus.publish(Message("state/mood", {"mood": mood}), retain=True)
        await bus.drain()

        late = Recorder()
        await bus.subscribe_with_retained("state/mood", late)
        await bus.drain()

    assert late.payloads == [{"mood": "content"}]


async def test_a_late_subscriber_also_gets_every_later_update():
    bus = MessageBus()
    async with running(bus):
        await bus.publish(Message("state/mood", {"mood": "curious"}), retain=True)
        await bus.drain()
        late = Recorder()
        await bus.subscribe_with_retained("state/mood", late)
        await bus.publish(Message("state/mood", {"mood": "content"}), retain=True)
        await bus.drain()

    assert [p["mood"] for p in late.payloads] == ["curious", "content"]


async def test_replay_honours_wildcards():
    bus = MessageBus()
    async with running(bus):
        await bus.publish(Message("state/mood", {"v": 1}), retain=True)
        await bus.publish(Message("state/energy", {"v": 2}), retain=True)
        await bus.publish(Message("config/theme", {"v": 3}), retain=True)
        await bus.drain()

        late = Recorder()
        await bus.subscribe_with_retained("state/*", late)
        await bus.drain()

    assert sorted(late.topics) == ["state/energy", "state/mood"]


async def test_a_topic_declared_retained_needs_no_flag():
    """The registry knows which topics are state, so publishers cannot forget."""
    topics = TopicRegistry()
    mood = topics.declare("state/mood", retained=True)
    tick = topics.declare("clock/tick")
    bus = MessageBus(topics=topics)

    await bus.publish(Message(mood, {"mood": "curious"}))
    await bus.publish(Message(tick, {"n": 1}))

    assert bus.retained_topics() == ["state/mood"]


async def test_the_flag_can_override_the_registry():
    topics = TopicRegistry()
    mood = topics.declare("state/mood", retained=True)
    bus = MessageBus(topics=topics)

    await bus.publish(Message(mood, {"mood": "private"}), retain=False)

    assert bus.get_retained(mood) is None


async def test_get_and_clear_retained():
    bus = MessageBus()
    await bus.publish(Message("state/mood", {"mood": "curious"}), retain=True)

    assert bus.get_retained("state/mood").payload["mood"] == "curious"
    assert bus.get_retained("state/energy") is None
    assert bus.clear_retained("state/mood") is True
    assert bus.clear_retained("state/mood") is False
    assert bus.get_retained("state/mood") is None


async def test_a_rejected_message_does_not_become_the_remembered_truth():
    bus = MessageBus(max_queue_size=1)
    assert await bus.publish(Message("state/mood", {"mood": "first"}), retain=True) is True
    assert await bus.publish(Message("state/mood", {"mood": "second"}), retain=True) is False

    assert bus.get_retained("state/mood").payload["mood"] == "first"


async def test_a_failing_handler_during_replay_is_contained():
    bus = MessageBus()
    await bus.publish(Message("state/mood", {"mood": "curious"}), retain=True)

    async def bad(message):
        raise RuntimeError("cannot cope with moods")

    subscription = await bus.subscribe_with_retained("state/mood", bad, name="bad")
    async with running(bus):
        await bus.drain()

    assert subscription in bus._subscriptions       # still subscribed
    assert bus.stats()["handler_errors"] == 1
