"""Tests for TrustPropagator BFS traversal and cycle safety."""

from datetime import datetime
from unittest.mock import MagicMock, call

import pytest

from governa.agent.trust_propagator import TrustPropagator
from governa.models import TrustSignal


# ── Fixtures ──────────────────────────────────────────────────────────────────

def _signal(origin: str = "a") -> TrustSignal:
    return TrustSignal(
        entity_fqn=origin,
        signal_type="pii",
        value="cpf",
        propagated_from=None,
        propagation_depth=0,
        created_at=datetime.now(),
    )


def _om_with_graph(graph: dict[str, list[str]]) -> MagicMock:
    """
    Build a mock om_client where get_downstream_entities follows `graph`.
    graph = {"a": ["b", "c"], "b": ["d"], "c": [], "d": []}
    """
    om = MagicMock()
    om.get_downstream_entities.side_effect = lambda fqn: graph.get(fqn, [])
    return om


# ── Linear chain ──────────────────────────────────────────────────────────────

class TestLinearChain:
    def test_signal_reaches_all_downstream(self):
        # A → B → C → D
        om = _om_with_graph({"A": ["B"], "B": ["C"], "C": ["D"], "D": []})
        propagator = TrustPropagator(om)
        result = propagator.propagate("A", _signal("A"))

        applied = {s.entity_fqn for s in result}
        assert applied == {"B", "C", "D"}

    def test_propagation_depth_increments(self):
        om = _om_with_graph({"A": ["B"], "B": ["C"], "C": []})
        propagator = TrustPropagator(om)
        result = propagator.propagate("A", _signal("A"))

        by_fqn = {s.entity_fqn: s for s in result}
        assert by_fqn["B"].propagation_depth == 1
        assert by_fqn["C"].propagation_depth == 2

    def test_propagated_from_tracks_origin(self):
        om = _om_with_graph({"A": ["B"], "B": [], })
        propagator = TrustPropagator(om)
        result = propagator.propagate("A", _signal("A"))

        assert result[0].propagated_from == "A"

    def test_signal_type_and_value_preserved(self):
        om = _om_with_graph({"A": ["B"], "B": []})
        propagator = TrustPropagator(om)
        signal = TrustSignal("A", "quality_score", 0.95, None, 0, datetime.now())
        result = propagator.propagate("A", signal)

        assert result[0].signal_type == "quality_score"
        assert result[0].value == 0.95

    def test_no_downstream_returns_empty(self):
        om = _om_with_graph({"A": []})
        propagator = TrustPropagator(om)
        result = propagator.propagate("A", _signal("A"))
        assert result == []
        om.apply_trust_signal.assert_not_called()


# ── Fan-out (one source, multiple downstream) ─────────────────────────────────

class TestFanOut:
    def test_signal_reaches_all_branches(self):
        # A → B, A → C, A → D
        om = _om_with_graph({"A": ["B", "C", "D"], "B": [], "C": [], "D": []})
        propagator = TrustPropagator(om)
        result = propagator.propagate("A", _signal("A"))

        assert {s.entity_fqn for s in result} == {"B", "C", "D"}

    def test_all_direct_children_have_depth_1(self):
        om = _om_with_graph({"A": ["B", "C"], "B": [], "C": []})
        propagator = TrustPropagator(om)
        result = propagator.propagate("A", _signal("A"))

        for s in result:
            assert s.propagation_depth == 1


# ── Fan-in (cycle guard) ──────────────────────────────────────────────────────

class TestFanIn:
    def test_signal_applied_exactly_once_to_shared_target(self):
        """B and C both point to D — D should receive the signal only once."""
        om = _om_with_graph({"A": ["B", "C"], "B": ["D"], "C": ["D"], "D": []})
        propagator = TrustPropagator(om)
        propagator.propagate("A", _signal("A"))

        applied_fqns = [c.args[0].entity_fqn for c in om.apply_trust_signal.call_args_list]
        assert applied_fqns.count("D") == 1

    def test_total_signals_correct_in_diamond(self):
        # Diamond: A→B, A→C, B→D, C→D
        om = _om_with_graph({"A": ["B", "C"], "B": ["D"], "C": ["D"], "D": []})
        propagator = TrustPropagator(om)
        result = propagator.propagate("A", _signal("A"))

        # B, C, D — D only once
        assert len(result) == 3
        assert {s.entity_fqn for s in result} == {"B", "C", "D"}

    def test_cycle_does_not_loop_infinitely(self):
        # Circular: A→B, B→C, C→A (cycle)
        om = _om_with_graph({"A": ["B"], "B": ["C"], "C": ["A"]})
        propagator = TrustPropagator(om)
        result = propagator.propagate("A", _signal("A"))

        # Should not loop; A is in visited from the start
        assert len(result) == 2  # B and C
        assert {s.entity_fqn for s in result} == {"B", "C"}


# ── max_depth ─────────────────────────────────────────────────────────────────

class TestMaxDepth:
    def test_max_depth_stops_propagation(self):
        # A → B → C → D (depth 3 from A)
        om = _om_with_graph({"A": ["B"], "B": ["C"], "C": ["D"], "D": []})
        propagator = TrustPropagator(om)
        result = propagator.propagate("A", _signal("A"), max_depth=2)

        applied = {s.entity_fqn for s in result}
        assert "D" not in applied
        assert "B" in applied
        assert "C" in applied

    def test_max_depth_zero_propagates_nothing(self):
        om = _om_with_graph({"A": ["B"], "B": []})
        propagator = TrustPropagator(om)
        result = propagator.propagate("A", _signal("A"), max_depth=0)
        assert result == []

    def test_max_depth_1_propagates_only_direct_children(self):
        om = _om_with_graph({"A": ["B"], "B": ["C"], "C": []})
        propagator = TrustPropagator(om)
        result = propagator.propagate("A", _signal("A"), max_depth=1)
        assert [s.entity_fqn for s in result] == ["B"]


# ── apply_trust_signal call verification ─────────────────────────────────────

class TestSignalApplication:
    def test_apply_called_for_each_reachable_entity(self):
        om = _om_with_graph({"A": ["B", "C"], "B": [], "C": []})
        propagator = TrustPropagator(om)
        propagator.propagate("A", _signal("A"))

        assert om.apply_trust_signal.call_count == 2

    def test_apply_not_called_for_origin(self):
        om = _om_with_graph({"A": ["B"], "B": []})
        propagator = TrustPropagator(om)
        propagator.propagate("A", _signal("A"))

        applied_fqns = [c.args[0].entity_fqn for c in om.apply_trust_signal.call_args_list]
        assert "A" not in applied_fqns
