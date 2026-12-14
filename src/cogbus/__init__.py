"""A small ROS-inspired node, topic and bus framework for long-running asyncio loops.

Three primitives:

    Node     does things        LoopNode, StoreNode, SensorNode
    Topic    a named channel    "domain/action", optionally typed and retained
    Message  what travels       an immutable envelope with a payload

and one rule: nodes do not call each other. They publish and subscribe.

See README.md for a quickstart and docs/ for concepts, design notes and an
honest comparison with the alternatives.
"""

from .budget import BudgetLedger, BudgetPriority, BudgetState, ResourceBudget
from .bus import BusStats, MessageBus, Subscription
from .errors import (
    BusNotRunningError,
    DuplicateNodeError,
    FrameworkError,
    NodeStateError,
    PayloadTypeError,
    TopicError,
    UndeclaredPublishError,
    UnknownTopicError,
)
from .message import Message, Priority, new_trace_id
from .node import (
    BaseNode,
    LoopNode,
    NodeState,
    NodeStats,
    NodeType,
    PendingRequests,
    SensorNode,
    StoreNode,
)
from .registry import NodeRegistry, TopologyIssue
from .supervisor import LoopSupervisor, NodeHealth, NodeStatus, SupervisorStats
from .topics import (
    TopicRegistry,
    TopicSpec,
    matches,
    overlaps,
    validate_pattern,
    validate_topic,
)

__version__ = "0.1.0"

__all__ = [
    "Message", "Priority", "new_trace_id",
    "TopicRegistry", "TopicSpec", "matches", "overlaps", "validate_pattern", "validate_topic",
    "MessageBus", "Subscription", "BusStats",
    "BaseNode", "LoopNode", "StoreNode", "SensorNode",
    "NodeType", "NodeState", "NodeStats", "PendingRequests",
    "NodeRegistry", "TopologyIssue",
    "LoopSupervisor", "NodeHealth", "NodeStatus", "SupervisorStats",
    "ResourceBudget", "BudgetLedger", "BudgetPriority", "BudgetState",
    "FrameworkError", "TopicError", "UnknownTopicError", "PayloadTypeError",
    "UndeclaredPublishError", "DuplicateNodeError", "BusNotRunningError", "NodeStateError",
]
