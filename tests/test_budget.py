"""Resource budgets: bend before you break."""

from cogbus import (
    BudgetPriority,
    BudgetState,
    LoopNode,
    LoopSupervisor,
    MessageBus,
    ResourceBudget,
)

from helpers import Recorder, running


async def test_a_loop_is_throttled_at_the_soft_limit_and_suspended_at_the_quota(clock):
    budget = ResourceBudget(default_quota=100, clock=clock)
    budget.register("thinker")

    assert await budget.record_usage("thinker", 50) is BudgetState.NORMAL
    assert await budget.record_usage("thinker", 30) is BudgetState.THROTTLED     # 80 of 100
    assert budget.hint("thinker")["degrade"] is True
    assert budget.can_spend("thinker", 20) is True
    assert budget.can_spend("thinker", 21) is False
    assert await budget.record_usage("thinker", 20) is BudgetState.SUSPENDED
    assert budget.remaining("thinker") == 0
    assert budget.hint("thinker")["suspend"] is True


async def test_priority_decides_who_tightens_first(clock):
    budget = ResourceBudget(default_quota=100, clock=clock)
    budget.register("explorer", priority=BudgetPriority.BACKGROUND)
    budget.register("heartbeat", priority=BudgetPriority.CRITICAL)

    assert await budget.record_usage("explorer", 60) is BudgetState.THROTTLED
    assert await budget.record_usage("heartbeat", 60) is BudgetState.NORMAL
    assert await budget.record_usage("heartbeat", 35) is BudgetState.THROTTLED
    # Priority buys a later soft limit, never a bigger quota.
    assert await budget.record_usage("heartbeat", 5) is BudgetState.SUSPENDED


async def test_a_new_window_restores_the_budget(clock):
    budget = ResourceBudget(default_quota=100, default_window_seconds=3600, clock=clock)
    await budget.record_usage("thinker", 100)
    assert budget.get_state("thinker") is BudgetState.SUSPENDED
    assert budget.hint("thinker")["resets_in_seconds"] == 3600

    clock.advance(3600)

    assert budget.get_state("thinker") is BudgetState.NORMAL
    assert budget.remaining("thinker") == 100


async def test_every_change_of_state_is_announced(clock):
    events = []

    async def sink(event):
        events.append((event["event"], event["prior_state"], event["state"]))

    budget = ResourceBudget(
        default_quota=100, default_window_seconds=3600, on_event=sink, clock=clock
    )
    await budget.record_usage("thinker", 85)
    await budget.record_usage("thinker", 5)             # still throttled: no event
    await budget.record_usage("thinker", 10)
    clock.advance(3600)
    await budget.record_usage("thinker", 1)

    assert events == [
        ("state_change", "normal", "throttled"),
        ("exhausted", "throttled", "suspended"),
        ("window_rolled", "suspended", "normal"),
    ]


async def test_a_loop_nobody_registered_is_still_accounted_for(clock):
    budget = ResourceBudget(default_quota=10, clock=clock)
    assert await budget.record_usage("stranger", 10) is BudgetState.SUSPENDED
    assert "stranger" in budget.snapshot()


async def test_changing_a_quota_does_not_refund_what_was_spent(clock):
    budget = ResourceBudget(default_quota=100, clock=clock)
    await budget.record_usage("thinker", 90)

    ledger = budget.register("thinker", quota=1000)

    assert ledger.spent == 90
    assert budget.get_state("thinker") is BudgetState.NORMAL


async def test_a_failing_event_sink_does_not_break_the_accounting(clock):
    async def broken(event):
        raise RuntimeError("the dashboard is down")

    budget = ResourceBudget(default_quota=10, on_event=broken, clock=clock)
    assert await budget.record_usage("thinker", 10) is BudgetState.SUSPENDED


async def test_the_supervisor_gate_consults_the_budget(clock):
    class Thinker(LoopNode):
        NAME = "thinker"

        async def process(self, message):
            return None

    bus = MessageBus()
    events = Recorder()
    bus.subscribe("supervisor/budget", events)
    budget = ResourceBudget(default_quota=100, clock=clock)
    supervisor = LoopSupervisor(bus=bus, budget=budget, clock=clock)
    node = Thinker(bus)
    supervisor.register(node)

    async with running(bus):
        await node.start()
        assert supervisor.should_run("thinker") is True
        await supervisor.record_usage("thinker", 100)
        await bus.drain()

    assert supervisor.should_run("thinker") is False
    assert supervisor.get_system_health()["budget_suspended"] == ["thinker"]
    assert events.payloads[-1]["event"] == "exhausted"
