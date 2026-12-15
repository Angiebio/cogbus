"""The node registry: the phone book, and the map.

Register your nodes here and three things become possible. You can start and
stop the whole system in a sensible order. You can draw it, because the
registry knows who publishes and who subscribes to what. And you can ask it
the question that catches most wiring mistakes before anything runs: is
anybody actually listening to this, and is anybody actually saying it?
"""

from __future__ import annotations

import asyncio
import logging
import time
from dataclasses import dataclass
from typing import Any, Dict, Iterable, List, Optional, Tuple

from .errors import DuplicateNodeError
from .node import BaseNode, NodeType, _Lifetime
from .topics import TopicRegistry, overlaps

logger = logging.getLogger(__name__)

# Things that hold state come up first and go down last, so that by the time
# anything can ask a question, whatever answers it is already awake.
START_ORDER: Tuple[NodeType, ...] = (NodeType.STORE, NodeType.LOOP, NodeType.SENSOR)

ORPHAN_SUBSCRIBER = "ORPHAN_SUBSCRIBER"
DEAD_LETTER = "DEAD_LETTER"
UNKNOWN_TOPIC = "UNKNOWN_TOPIC"


@dataclass(frozen=True, slots=True)
class TopologyIssue:
    """One finding from ``validate_topology``.

    ORPHAN_SUBSCRIBER  nodes listen on a topic that nothing publishes
    DEAD_LETTER        nodes publish on a topic that nothing listens to
    UNKNOWN_TOPIC      a node names a topic missing from the TopicRegistry
    """

    kind: str
    topic: str
    nodes: Tuple[str, ...]

    def __str__(self) -> str:
        who = ", ".join(self.nodes)
        if self.kind == ORPHAN_SUBSCRIBER:
            return f"{self.kind}: {who} subscribe to {self.topic!r} but nothing publishes it"
        if self.kind == DEAD_LETTER:
            return f"{self.kind}: {who} publish {self.topic!r} but nothing subscribes to it"
        return f"{self.kind}: {who} use {self.topic!r}, which is not a declared topic"


class NodeRegistry:
    """Holds the nodes of one system."""

    def __init__(self, topics: Optional[TopicRegistry] = None) -> None:
        self.topics = topics
        self._nodes: Dict[str, BaseNode] = {}
        self._started_at: Optional[float] = None
        self._calls = 0             # start_all and stop_all calls so far, numbered
        self._last_start_all = 0    # the number of the latest start_all

    # ------------------------------------------------------------------
    # Registration
    # ------------------------------------------------------------------

    def register(self, node: BaseNode) -> BaseNode:
        """Add a node. Returns it, so ``n = registry.register(MyNode(bus))`` reads well."""
        if node.name in self._nodes:
            raise DuplicateNodeError(
                f"a node named {node.name!r} is already registered; give this one "
                "its own name with name=..."
            )
        self._nodes[node.name] = node
        return node

    def unregister(self, name: str) -> bool:
        return self._nodes.pop(name, None) is not None

    def get(self, name: str) -> Optional[BaseNode]:
        return self._nodes.get(name)

    def all(self) -> List[BaseNode]:
        return list(self._nodes.values())

    def by_type(self, node_type: NodeType) -> List[BaseNode]:
        return [node for node in self._nodes.values() if node.NODE_TYPE is node_type]

    def __len__(self) -> int:
        return len(self._nodes)

    def __contains__(self, name: object) -> bool:
        return name in self._nodes

    # ------------------------------------------------------------------
    # Lifecycle
    # ------------------------------------------------------------------

    # A bulk call is a word to every node registered when it is called, given
    # at that moment, and it takes precedence as if the owner had called start() or
    # stop() on each one then (precedence only: delivery is still one node at a time). It reaches the nodes one at a time, with awaits in between, and the
    # world moves on in those awaits: so before each node it asks again whether
    # its word is still the last one (DESIGN-NOTES, section 5c).
    #
    # Practically: each call takes a number. start_all gives way to any later
    # bulk call, stop_all only to a later start_all (two stops agree, so both
    # carry on and both return with everything stopped). A node the owner has
    # spoken to directly since the call, or that has left the registry, is
    # skipped. And the undo of a failed start_all touches only the lives that
    # call opened, while nobody has said anything newer.

    def _ours(self, node: BaseNode) -> bool:
        """Still registered, as this very object (not unregistered or replaced)."""
        return self._nodes.get(node.name) is node

    async def start_all(self) -> None:
        """Start every node: stores, then loops, then sensors.

        If one fails to start, the lives this call opened are closed again
        and the error is raised. Nodes that were already running are not this
        call's to undo.

        The owner's last word wins here too. The call speaks to the nodes
        registered when it is made. A later ``start_all`` or ``stop_all``
        overtakes it: it is not interrupted, but once the node it is on has
        finished it skips the rest, undoes nothing, and returns (or raises,
        if that node failed), leaving the rest to the later call. A node
        stopped by hand, or unregistered, after the call was made is left
        alone; one unregistered and registered again as the same object is
        not (DESIGN-NOTES, section 5c).
        """
        self._calls += 1
        mine = self._calls
        self._last_start_all = mine
        # The word is given now: what each node had heard from its owner at
        # this moment is the baseline every later question is asked against.
        plan = [
            (node, node._starts, node._stops)
            for node_type in START_ORDER
            for node in self.by_type(node_type)
        ]
        opened: List[Tuple[BaseNode, _Lifetime, int, int]] = []
        try:
            for node, starts, stops in plan:
                # Asked afresh before every node: the await before it may have
                # changed any of this.
                if self._calls != mine:
                    logger.info("registry: start_all overtaken by a later call; it stops here")
                    return
                if not self._ours(node) or node._stops != stops:
                    continue
                before = node._life
                await node.start()
                # Read in the step start() returned in, so nothing came between.
                life = node._life
                if life is not before and life.opener is asyncio.current_task():
                    # Ours to undo only while ours is the one start the node
                    # has been given since this call (another, even one that
                    # waited behind ours and found the node running, is newer).
                    opened.append((node, life, starts + 1, stops))
        except BaseException:
            await self._undo(mine, opened)
            raise
        if self._calls == mine:
            self._started_at = time.time()

    async def _undo(
        self, mine: int, opened: List[Tuple[BaseNode, _Lifetime, int, int]]
    ) -> None:
        """Close the lives a failed start_all opened, newest first, while its
        word is still the last one about each of them: the node has heard no
        start but this call's own, and no stop, since the call was made."""
        for node, life, starts, stops in reversed(opened):
            if self._calls != mine:
                logger.info("registry: rollback abandoned; a later call has the last word")
                return
            if not (
                self._ours(node)
                and node._life is life
                and node._starts == starts
                and node._stops == stops
            ):
                continue        # moved on, or spoken to since: not ours to undo
            try:
                await node.stop()
            except Exception:
                logger.error(
                    "registry: %r failed to stop during rollback", node.name, exc_info=True
                )

    async def stop_all(self) -> None:
        """Stop every node in reverse order: sensors, then loops, then stores.

        One node failing to stop does not prevent the others from stopping.

        The call speaks to the nodes registered when it is made. A later
        ``start_all`` overtakes it (once the node it is on has finished, it
        skips the rest and returns); a later ``stop_all`` agrees with it, and
        both go on to the end. A node started by hand, or unregistered, after
        the call was made is left alone. Cancelling the call ends it where it
        is: nodes it has not reached are left as they are.
        """
        self._calls += 1
        mine = self._calls
        plan = [
            (node, node._starts)
            for node_type in reversed(START_ORDER)
            for node in reversed(self.by_type(node_type))
        ]
        for node, starts in plan:
            if self._last_start_all > mine:
                logger.info("registry: stop_all overtaken by a later start_all; it stops here")
                return
            if not self._ours(node) or node._starts != starts:
                continue
            try:
                await node.stop()
            except Exception:
                logger.error("registry: %r failed to stop", node.name, exc_info=True)

    # ------------------------------------------------------------------
    # The map
    # ------------------------------------------------------------------

    def topology(self) -> Dict[str, Any]:
        """Who publishes what, who subscribes to what, and the edges between them."""
        publishers: Dict[str, List[str]] = {}
        subscribers: Dict[str, List[str]] = {}
        for name, node in self._nodes.items():
            for topic in node.PUBLISHES_TO:
                publishers.setdefault(topic, []).append(name)
            for topic in node.SUBSCRIBES_TO:
                subscribers.setdefault(topic, []).append(name)

        edges = [
            {"from": source, "to": target, "topic": published}
            for published, sources in publishers.items()
            for pattern, targets in subscribers.items()
            if overlaps(published, pattern)
            for source in sources
            for target in targets
        ]
        return {
            "nodes": [node.describe() for node in self._nodes.values()],
            "edges": edges,
            "publishers": publishers,
            "subscribers": subscribers,
        }

    def validate_topology(
        self,
        *,
        external_publishers: Iterable[str] = (),
        external_subscribers: Iterable[str] = (),
    ) -> List[TopologyIssue]:
        """Find wiring that cannot work. An empty list means the map is closed.

        Real systems have edges that leave the map: an HTTP endpoint publishes
        ``chat/input``, a websocket relays ``chat/response``. Name those in
        ``external_publishers`` and ``external_subscribers`` so they are not
        reported as mistakes.
        """
        topology = self.topology()
        publishers: Dict[str, List[str]] = topology["publishers"]
        subscribers: Dict[str, List[str]] = topology["subscribers"]
        published = [*publishers, *external_publishers]
        subscribed = [*subscribers, *external_subscribers]
        issues: List[TopologyIssue] = []

        for pattern, nodes in subscribers.items():
            if not any(overlaps(pattern, topic) for topic in published):
                issues.append(TopologyIssue(ORPHAN_SUBSCRIBER, pattern, tuple(nodes)))

        for topic, nodes in publishers.items():
            if not any(overlaps(topic, pattern) for pattern in subscribed):
                issues.append(TopologyIssue(DEAD_LETTER, topic, tuple(nodes)))

        if self.topics is not None:
            used: Dict[str, List[str]] = {}
            for mapping in (publishers, subscribers):
                for topic, nodes in mapping.items():
                    used.setdefault(topic, []).extend(nodes)
            for topic, nodes in used.items():
                if "*" not in topic and topic not in self.topics:
                    issues.append(
                        TopologyIssue(UNKNOWN_TOPIC, topic, tuple(dict.fromkeys(nodes)))
                    )
        return issues

    def to_mermaid(self) -> str:
        """The map as a Mermaid flowchart, ready to paste into Markdown."""
        lines = ["flowchart LR"]
        shapes = {NodeType.LOOP: '(["{}"])', NodeType.STORE: '[("{}")]', NodeType.SENSOR: '{{{{"{}"}}}}'}
        ids = {name: f"n{index}" for index, name in enumerate(self._nodes)}
        for name, node in self._nodes.items():
            lines.append("    " + ids[name] + shapes[node.NODE_TYPE].format(name))
        for edge in self.topology()["edges"]:
            lines.append(f'    {ids[edge["from"]]} -- "{edge["topic"]}" --> {ids[edge["to"]]}')
        return "\n".join(lines)

    def status(self) -> Dict[str, Any]:
        return {
            "started_at": self._started_at,
            "node_count": len(self._nodes),
            "by_type": {t.value: len(self.by_type(t)) for t in NodeType},
            "states": {name: node.state.value for name, node in self._nodes.items()},
        }
