"""The three kinds of node, and the life each one leads."""

import asyncio

import pytest

from cogbus import (
    LoopNode,
    Message,
    MessageBus,
    NodeState,
    PendingRequests,
    SensorNode,
    StoreNode,
    TopicError,
    UndeclaredPublishError,
)

from helpers import FakeClock, Recorder, eventually, running


# --- LoopNode: processes things -----------------------------------------


class Doubler(LoopNode):
    NAME = "doubler"
    SUBSCRIBES_TO = ["numbers/raw"]
    PUBLISHES_TO = ["numbers/doubled"]

    async def process(self, message):
        if message.payload["n"] < 0:
            raise ValueError("negative numbers upset this node")
        return message.reply("numbers/doubled", {"n": message.payload["n"] * 2})


async def test_a_loop_node_from_creation_to_stop():
    bus = MessageBus()
    out = Recorder()
    bus.subscribe("numbers/doubled", out)
    node = Doubler(bus)
    assert node.state is NodeState.CREATED

    async with running(bus):
        await node.start()
        assert node.running
        await bus.publish(Message("numbers/raw", {"n": 21}))
        await bus.drain()
        assert out.payloads == [{"n": 42}]
        assert out.messages[0].source == "doubler"

        await node.stop()
        assert node.state is NodeState.STOPPED
        await bus.publish(Message("numbers/raw", {"n": 1}))
        await bus.drain()

    assert len(out.messages) == 1          # a stopped node hears nothing
    assert (node.stats.received, node.stats.processed, node.stats.published) == (1, 1, 1)


async def test_starting_twice_does_not_subscribe_twice():
    bus = MessageBus()
    node = Doubler(bus)
    await node.start()
    await node.start()
    assert bus.stats()["subscriptions"] == 1


async def test_reply_carries_the_trace_id_through_a_node():
    bus = MessageBus()
    out = Recorder()
    bus.subscribe("numbers/doubled", out)
    node = Doubler(bus)
    question = Message("numbers/raw", {"n": 2})

    async with running(bus):
        await node.start()
        await bus.publish(question)
        await bus.drain()

    assert out.messages[0].trace_id == question.trace_id


async def test_an_error_in_process_is_counted_and_the_node_carries_on():
    bus = MessageBus()
    out = Recorder()
    bus.subscribe("numbers/doubled", out)
    node = Doubler(bus)

    async with running(bus):
        await node.start()
        await bus.publish(Message("numbers/raw", {"n": -1}))
        await bus.publish(Message("numbers/raw", {"n": 4}))
        await bus.drain()

    assert out.payloads == [{"n": 8}]
    assert node.running
    assert node.stats.errors == 1
    assert "ValueError" in node.stats.last_error
    assert node.stats.in_flight == 0


async def test_two_instances_of_one_class_take_different_names():
    bus = MessageBus()
    first, second = Doubler(bus, name="doubler-a"), Doubler(bus, name="doubler-b")
    assert (first.name, second.name) == ("doubler-a", "doubler-b")


def test_a_node_needs_a_name():
    class Nameless(LoopNode):
        async def process(self, message):
            return None

    with pytest.raises(ValueError, match="needs a name"):
        Nameless(MessageBus())


def test_a_loop_node_must_implement_process():
    class Hollow(LoopNode):
        NAME = "hollow"

    with pytest.raises(TypeError):
        Hollow(MessageBus())


def test_bad_wiring_is_caught_when_the_node_is_built():
    class Greedy(LoopNode):
        NAME = "greedy"
        SUBSCRIBES_TO = ["*"]

        async def process(self, message):
            return None

    with pytest.raises(TopicError):
        Greedy(MessageBus())


async def test_publishing_on_an_undeclared_topic_is_an_error():
    class Rogue(LoopNode):
        NAME = "rogue"
        SUBSCRIBES_TO = ["door/knock"]
        PUBLISHES_TO = ["door/answer"]

        async def process(self, message):
            return Message("somewhere/else", {})

    bus = MessageBus()
    node = Rogue(bus)
    with pytest.raises(UndeclaredPublishError, match="somewhere/else"):
        await node.publish(Message("somewhere/else", {}))

    async with running(bus):
        await node.start()
        await bus.publish(Message("door/knock", {}))
        await bus.drain()

    assert node.stats.errors == 1
    assert "UndeclaredPublishError" in node.stats.last_error


async def test_a_failed_start_leaves_nothing_behind():
    class Fragile(LoopNode):
        NAME = "fragile"
        SUBSCRIBES_TO = ["a/in", "b/in"]

        async def on_start(self):
            raise ConnectionError("database is not up yet")

        async def process(self, message):
            return None

    bus = MessageBus()
    node = Fragile(bus)
    with pytest.raises(ConnectionError):
        await node.start()

    assert node.state is NodeState.FAILED
    assert bus.stats()["subscriptions"] == 0
    assert "database is not up yet" in node.stats.last_error


async def test_fail_takes_a_node_off_the_bus_and_marks_it_failed():
    bus = MessageBus()
    node = Doubler(bus)
    await node.start()

    await node.fail(ConnectionError("lost the upstream"))

    assert node.state is NodeState.FAILED
    assert bus.stats()["subscriptions"] == 0
    assert "lost the upstream" in node.stats.last_error


async def test_a_node_that_starts_late_is_told_the_current_state():
    class MoodWatcher(LoopNode):
        NAME = "mood_watcher"
        SUBSCRIBES_TO = ["state/mood"]

        def __init__(self, bus):
            super().__init__(bus)
            self.seen = []

        async def process(self, message):
            self.seen.append(message.payload["mood"])

    bus = MessageBus()
    await bus.publish(Message("state/mood", {"mood": "curious"}), retain=True)
    node = MoodWatcher(bus)

    await node.start()          # the bus is not running yet: the replay waits for it
    assert node.seen == []

    async with running(bus):
        await bus.drain()

    assert node.seen == ["curious"]


def test_describe_counts_connections():
    info = Doubler(MessageBus()).describe()
    assert info["type"] == "loop"
    assert info["connections"] == 2
    assert info["subscribes_to"] == ["numbers/raw"]


# --- StoreNode: holds things --------------------------------------------


class Notes(StoreNode):
    NAME = "notes"
    WRITE_TOPICS = ["notes/write"]
    READ_TOPICS = ["notes/query"]
    DELETE_TOPICS = ["notes/delete"]
    PUBLISHES_TO = ["notes/result"]

    def __init__(self, bus):
        super().__init__(bus)
        self.data = {}

    async def write(self, message):
        self.data[message.payload["key"]] = message.payload["value"]

    async def read(self, message):
        key = message.payload["key"]
        return message.reply("notes/result", {"key": key, "value": self.data.get(key)})

    async def delete(self, message):
        self.data.pop(message.payload["key"], None)


def test_a_store_subscribes_to_exactly_its_declared_operations():
    assert Notes.SUBSCRIBES_TO == ("notes/write", "notes/query", "notes/delete")


async def test_a_store_writes_reads_and_deletes_over_the_bus():
    bus = MessageBus()
    results = Recorder()
    bus.subscribe("notes/result", results)
    store = Notes(bus)

    async with running(bus):
        await store.start()
        await bus.publish(Message("notes/write", {"key": "tea", "value": "oolong"}))
        await bus.publish(Message("notes/query", {"key": "tea"}))
        await bus.publish(Message("notes/delete", {"key": "tea"}))
        await bus.publish(Message("notes/query", {"key": "tea"}))
        await bus.drain()

    assert [p["value"] for p in results.payloads] == ["oolong", None]


async def test_store_routing_never_guesses_from_the_spelling_of_a_topic():
    """'budget/set' contains the letters g-e-t. It is still a write."""

    class Budgets(StoreNode):
        NAME = "budgets"
        WRITE_TOPICS = ["budget/set"]

        def __init__(self, bus):
            super().__init__(bus)
            self.writes = 0

        async def write(self, message):
            self.writes += 1

    bus = MessageBus()
    store = Budgets(bus)
    async with running(bus):
        await store.start()
        await bus.publish(Message("budget/set", {"limit": 10}))
        await bus.drain()

    assert store.writes == 1 and store.stats.errors == 0


# --- SensorNode: observes things ----------------------------------------


class Ticker(SensorNode):
    NAME = "ticker"
    PUBLISHES_TO = ["clock/tick"]
    SAMPLE_INTERVAL = 0.005

    def __init__(self, bus, **kwargs):
        super().__init__(bus, **kwargs)
        self.n = 0

    async def sample(self):
        self.n += 1
        if self.n == 2:
            raise RuntimeError("one bad reading")
        return Message("clock/tick", {"n": self.n})


async def test_a_sensor_samples_on_a_timer_until_it_is_stopped():
    bus = MessageBus()
    ticks = Recorder()
    bus.subscribe("clock/tick", ticks)
    sensor = Ticker(bus)

    async with running(bus):
        await sensor.start()
        await eventually(lambda: len(ticks.messages) >= 3)
        await sensor.stop()
        await bus.drain()
        count = len(ticks.messages)
        await asyncio.sleep(0.03)
        await bus.drain()

    assert len(ticks.messages) == count            # stopped means stopped
    assert sensor.state is NodeState.STOPPED


async def test_one_bad_sample_is_counted_and_sampling_continues():
    bus = MessageBus()
    ticks = Recorder()
    bus.subscribe("clock/tick", ticks)
    sensor = Ticker(bus)

    async with running(bus):
        await sensor.start()
        await eventually(lambda: len(ticks.messages) >= 2)
        await sensor.stop()

    assert sensor.stats.errors == 1
    assert [p["n"] for p in ticks.payloads[:2]] == [1, 3]


async def test_a_sensor_can_be_purely_event_driven():
    class KnockCounter(SensorNode):
        NAME = "knock_counter"
        SUBSCRIBES_TO = ["door/*"]
        PUBLISHES_TO = ["sensor/busy"]
        SAMPLE_INTERVAL = None

        def __init__(self, bus):
            super().__init__(bus)
            self.count = 0

        async def process(self, message):
            self.count += 1
            if self.count == 3:
                return Message("sensor/busy", {"knocks": self.count})

    bus = MessageBus()
    alerts = Recorder()
    bus.subscribe("sensor/busy", alerts)
    sensor = KnockCounter(bus)

    async with running(bus):
        await sensor.start()
        for _ in range(3):
            await bus.publish(Message("door/knock", {}))
        await bus.drain()
        await sensor.stop()

    assert alerts.payloads == [{"knocks": 3}]
    assert sensor.stats.samples == 0


async def test_a_sensor_can_declare_itself_broken_from_inside_sample():
    class Dying(SensorNode):
        NAME = "dying"
        SAMPLE_INTERVAL = 0.005

        async def sample(self):
            await self.fail("the instrument is unplugged")

    sensor = Dying(MessageBus())
    await sensor.start()
    # ...and the sampler has finished too (its fail() waits for on_stop).
    await eventually(lambda: sensor.state is NodeState.FAILED and sensor.stats.in_flight == 0)
    assert "unplugged" in sensor.stats.last_error


# --- PendingRequests: request and reply over topics ----------------------


def test_pending_requests_hand_back_the_context_once():
    pending = PendingRequests(timeout_seconds=30)
    request_id = pending.track({"asked_by": "chat"}, trace_id="t-1")

    assert len(pending) == 1
    assert pending.pop(request_id) == ({"asked_by": "chat"}, "t-1")
    assert pending.pop(request_id) is None
    assert pending.pop(None) is None


def test_pending_requests_forget_what_is_never_answered():
    clock = FakeClock()
    pending = PendingRequests(timeout_seconds=30, clock=clock)
    request_id = pending.track({"asked_by": "chat"})

    clock.advance(31)

    assert pending.pop(request_id) is None
    assert len(pending) == 0 and pending.expired == 1


async def test_a_sensor_restarted_straight_after_failing_has_only_one_sampler():
    class Flaky(SensorNode):
        NAME = "flaky"
        SAMPLE_INTERVAL = 0.02

        def __init__(self, bus):
            super().__init__(bus)
            self.broke_once = False

        async def sample(self):
            if not self.broke_once:
                self.broke_once = True
                await self.fail("first reading failed")

    sensor = Flaky(MessageBus())
    await sensor.start()
    await eventually(lambda: sensor.state is NodeState.FAILED)
    await sensor.start()                       # restarted while the old loop still sleeps
    await asyncio.sleep(0.08)

    samplers = [t for t in asyncio.all_tasks() if t.get_name() == "flaky-sampler" and not t.done()]
    assert len(samplers) == 1
    await sensor.stop()


async def test_request_and_reply_over_topics_with_pending_requests():
    """The pattern shown in docs/CONCEPTS.md, run for real."""

    class Asker(LoopNode):
        NAME = "asker"
        SUBSCRIBES_TO = ["chat/input", "memory/result"]
        PUBLISHES_TO = ["memory/query", "chat/response"]

        def __init__(self, bus):
            super().__init__(bus)
            self.pending = PendingRequests(timeout_seconds=30)

        async def process(self, message):
            if message.topic == "chat/input":
                request_id = self.pending.track({"text": message.payload["text"]})
                return message.reply("memory/query", {"request_id": request_id})

            entry = self.pending.pop(message.payload.get("request_id"))
            if entry is None:
                return None                      # too late, or not ours
            context, _ = entry
            return message.reply("chat/response", {"text": context["text"]})

    class Memory(LoopNode):
        NAME = "memory"
        SUBSCRIBES_TO = ["memory/query"]
        PUBLISHES_TO = ["memory/result"]

        async def process(self, message):
            return message.reply("memory/result", dict(message.payload))

    bus = MessageBus()
    answers = Recorder()
    bus.subscribe("chat/response", answers)
    asker, memory = Asker(bus), Memory(bus)
    question = Message("chat/input", {"text": "where did I leave my keys?"})

    async with running(bus):
        await asker.start()
        await memory.start()
        await bus.publish(question)
        await bus.publish(Message("memory/result", {"request_id": "not-a-real-id"}))
        await bus.drain()

    assert answers.payloads == [{"text": "where did I leave my keys?"}]
    assert answers.messages[0].trace_id == question.trace_id    # one thread, four hops
    assert len(asker.pending) == 0


async def test_no_message_reaches_a_node_before_on_start_has_finished():
    class SlowStarter(LoopNode):
        NAME = "slow_starter"
        SUBSCRIBES_TO = ["work/todo"]

        def __init__(self, bus):
            super().__init__(bus)
            self.ready = False
            self.saw_ready = []

        async def on_start(self):
            await asyncio.sleep(0.02)          # opening a connection, say
            self.ready = True

        async def process(self, message):
            self.saw_ready.append(self.ready)

    bus = MessageBus()
    node = SlowStarter(bus)
    async with running(bus):
        starting = asyncio.create_task(node.start())
        await asyncio.sleep(0)                 # on_start is now under way
        await bus.publish(Message("work/todo", {}))      # nobody is listening yet
        await starting
        await bus.publish(Message("work/todo", {}))
        await bus.drain()

    assert node.saw_ready == [True]


async def test_nothing_arrives_while_on_stop_is_taking_things_apart():
    class Careful(LoopNode):
        NAME = "careful"
        SUBSCRIBES_TO = ["work/todo"]

        def __init__(self, bus):
            super().__init__(bus)
            self.subscriptions_during_stop = None

        async def on_stop(self):
            self.subscriptions_during_stop = self.bus.stats()["subscriptions"]

        async def process(self, message):
            return None

    bus = MessageBus()
    node = Careful(bus)
    await node.start()
    await node.stop()

    assert node.subscriptions_during_stop == 0


class Opener(LoopNode):
    NAME = "opener"
    SUBSCRIBES_TO = ["state/mood", "state/energy"]

    def __init__(self, bus):
        super().__init__(bus)
        self.open = False
        self.hold = None

    async def on_start(self):
        self.open = True
        if self.hold is not None:
            await self.hold.wait()

    async def on_stop(self):
        self.open = False

    async def process(self, message):
        return None


async def test_a_start_that_fails_after_on_start_closes_what_on_start_opened():
    # start() no longer awaits anything after on_start (replays go through
    # the dispatcher), so the failure is provoked where subscribing happens.
    bus = MessageBus()
    node = Opener(bus)
    real_subscribe = bus.subscribe
    calls = []

    def second_subscribe_fails(*args, **kwargs):
        calls.append(args)
        if len(calls) == 2:
            raise RuntimeError("the bus refused")
        return real_subscribe(*args, **kwargs)

    bus.subscribe = second_subscribe_fails
    with pytest.raises(RuntimeError, match="the bus refused"):
        await node.start()

    assert node.state is NodeState.FAILED
    assert node.open is False                  # on_stop ran
    assert bus.stats()["subscriptions"] == 0   # the first subscription was rolled back


async def test_a_start_cancelled_inside_on_start_leaves_nothing_subscribed():
    bus = MessageBus()
    node = Opener(bus)
    node.hold = asyncio.Event()

    starting = asyncio.create_task(node.start())
    await eventually(lambda: node.state is NodeState.STARTING and node.open)
    starting.cancel()
    with pytest.raises(asyncio.CancelledError):
        await starting

    assert node.state is NodeState.FAILED
    assert bus.stats()["subscriptions"] == 0
    # on_start did not finish, so on_stop is not run for it: undoing a
    # half-finished on_start is on_start's own business (see DESIGN-NOTES).


def test_a_node_must_be_one_of_the_three_kinds():
    from cogbus import BaseNode

    class Kindless(BaseNode):
        NAME = "kindless"

        async def process(self, message):
            return None

    with pytest.raises(TypeError, match="LoopNode, StoreNode or SensorNode"):
        Kindless(MessageBus())
