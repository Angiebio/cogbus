"""The registry: lifecycle in a sensible order, and a map you can check."""

import pytest

from cogbus import (
    DuplicateNodeError,
    LoopNode,
    Message,
    MessageBus,
    NodeRegistry,
    NodeState,
    NodeType,
    SensorNode,
    StoreNode,
    TopicRegistry,
)


def make_nodes(bus, journal):
    """One node of each kind; each writes its name in the journal on start and stop."""

    class Recording:
        async def on_start(self):
            journal.append(("start", self.name))

        async def on_stop(self):
            journal.append(("stop", self.name))

    class Thermometer(Recording, SensorNode):
        NAME = "thermometer"
        PUBLISHES_TO = ["sensor/temperature"]
        SAMPLE_INTERVAL = None

    class Averager(Recording, LoopNode):
        NAME = "averager"
        SUBSCRIBES_TO = ["sensor/temperature"]
        PUBLISHES_TO = ["climate/write"]

        async def process(self, message):
            return message.reply("climate/write", dict(message.payload))

    class History(Recording, StoreNode):
        NAME = "history"
        WRITE_TOPICS = ["climate/write"]

        async def write(self, message):
            return None

    # Registered in the "wrong" order on purpose.
    return [Thermometer(bus), Averager(bus), History(bus)]


async def test_stores_start_first_and_stop_last():
    bus, journal = MessageBus(), []
    registry = NodeRegistry()
    for node in make_nodes(bus, journal):
        registry.register(node)

    await registry.start_all()
    await registry.stop_all()

    assert journal == [
        ("start", "history"), ("start", "averager"), ("start", "thermometer"),
        ("stop", "thermometer"), ("stop", "averager"), ("stop", "history"),
    ]


async def test_a_name_can_only_be_registered_once():
    bus = MessageBus()
    registry = NodeRegistry()
    first, *_ = make_nodes(bus, [])
    again, *_ = make_nodes(bus, [])
    assert registry.register(first) is first
    with pytest.raises(DuplicateNodeError, match="thermometer"):
        registry.register(again)
    assert registry.unregister("thermometer") is True
    assert registry.unregister("thermometer") is False


async def test_lookup_by_name_and_by_type():
    registry = NodeRegistry()
    for node in make_nodes(MessageBus(), []):
        registry.register(node)

    assert registry.get("averager").name == "averager"
    assert registry.get("nobody") is None
    assert [n.name for n in registry.by_type(NodeType.STORE)] == ["history"]
    assert len(registry) == 3 and "history" in registry
    assert registry.status()["by_type"] == {"loop": 1, "store": 1, "sensor": 1}


async def test_if_one_node_cannot_start_the_others_are_stopped_again():
    class Broken(LoopNode):
        NAME = "broken"

        async def on_start(self):
            raise RuntimeError("no licence to operate")

        async def process(self, message):
            return None

    bus, journal = MessageBus(), []
    registry = NodeRegistry()
    nodes = make_nodes(bus, journal)
    for node in (*nodes, Broken(bus)):
        registry.register(node)

    with pytest.raises(RuntimeError, match="no licence"):
        await registry.start_all()

    assert all(not node.running for node in registry.all())
    assert registry.get("history").state is NodeState.STOPPED
    assert registry.get("broken").state is NodeState.FAILED
    assert bus.stats()["subscriptions"] == 0


def test_the_topology_lists_who_talks_to_whom():
    registry = NodeRegistry()
    for node in make_nodes(MessageBus(), []):
        registry.register(node)

    topology = registry.topology()

    assert {(e["from"], e["to"], e["topic"]) for e in topology["edges"]} == {
        ("thermometer", "averager", "sensor/temperature"),
        ("averager", "history", "climate/write"),
    }
    assert registry.validate_topology() == []


def test_validation_finds_listeners_nobody_talks_to_and_talkers_nobody_hears():
    class Lonely(LoopNode):
        NAME = "lonely"
        SUBSCRIBES_TO = ["chat/input"]
        PUBLISHES_TO = ["chat/response"]

        async def process(self, message):
            return None

    registry = NodeRegistry()
    registry.register(Lonely(MessageBus()))

    issues = registry.validate_topology()

    assert sorted(issue.kind for issue in issues) == ["DEAD_LETTER", "ORPHAN_SUBSCRIBER"]
    assert "lonely subscribe to 'chat/input' but nothing publishes it" in str(issues[0])

    # The edges that leave the map are named, and the map closes.
    assert registry.validate_topology(
        external_publishers=["chat/input"], external_subscribers=["chat/response"]
    ) == []


def test_a_wildcard_subscriber_counts_as_a_listener():
    class Auditor(LoopNode):
        NAME = "auditor"
        SUBSCRIBES_TO = ["**"]

        async def process(self, message):
            return None

    registry = NodeRegistry()
    bus = MessageBus()
    for node in (*make_nodes(bus, []), Auditor(bus)):
        registry.register(node)

    assert registry.validate_topology() == []


def test_topics_missing_from_the_topic_registry_are_reported():
    topics = TopicRegistry()
    topics.declare("sensor/temperature")
    registry = NodeRegistry(topics=topics)
    for node in make_nodes(MessageBus(), []):
        registry.register(node)

    issues = registry.validate_topology()

    assert [(i.kind, i.topic) for i in issues] == [("UNKNOWN_TOPIC", "climate/write")]
    assert set(issues[0].nodes) == {"averager", "history"}


def test_the_map_can_be_drawn():
    registry = NodeRegistry()
    for node in make_nodes(MessageBus(), []):
        registry.register(node)

    diagram = registry.to_mermaid()

    assert diagram.startswith("flowchart LR")
    assert '-- "sensor/temperature" -->' in diagram
    assert '[("history")]' in diagram


async def test_messages_flow_through_a_registered_system():
    bus, journal = MessageBus(), []
    registry = NodeRegistry()
    for node in make_nodes(bus, journal):
        registry.register(node)
    await bus.start()
    await registry.start_all()

    await registry.get("thermometer").publish(Message("sensor/temperature", {"celsius": 20.5}))
    await bus.drain()
    await registry.stop_all()
    await bus.stop()

    assert registry.get("history").stats.processed == 1
