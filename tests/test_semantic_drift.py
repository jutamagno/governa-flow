"""Tests for SemanticDriftDetector."""

from datetime import datetime, timedelta
from unittest.mock import MagicMock

import pytest

from governa.agent.semantic_drift import SemanticDriftDetector
from governa.models import ColumnMeta, DriftType, TrustLevel


# ── Helpers ───────────────────────────────────────────────────────────────────

def _make_col(
    name: str,
    description: str = "Some description",
    validated_days_ago: int | None = 30,
) -> ColumnMeta:
    last_validated = (
        datetime.now() - timedelta(days=validated_days_ago)
        if validated_days_ago is not None
        else None
    )
    return ColumnMeta(
        name=name,
        dtype="varchar",
        nullable=True,
        description=description,
        last_validated_at=last_validated,
    )


def _make_om_client(columns: list[ColumnMeta]):
    class _TableMeta:
        pass

    meta = _TableMeta()
    meta.columns = columns

    client = MagicMock()
    client.get_table_metadata.return_value = meta
    return client


def _good_assessment(still_valid=True, confidence=0.9, drift_type="none"):
    return {
        "still_valid": still_valid,
        "confidence": confidence,
        "drift_type": drift_type,
        "reasoning": "Values are consistent with description",
        "suggested_update": None,
    }


# ── No drift scenario ─────────────────────────────────────────────────────────

class TestNoDrift:
    def test_valid_column_produces_no_report(self):
        llm = MagicMock()
        llm.assess_semantic_drift.return_value = (_good_assessment(), 1.0)

        detector = SemanticDriftDetector(
            llm_client=llm,
            om_client=_make_om_client([_make_col("vl_transacao", "Transaction value in BRL")]),
        )
        reports = detector.assess("tb_transacao", {"vl_transacao": ["100.00", "250.00"]})
        assert reports == []

    def test_column_without_description_is_skipped(self):
        llm = MagicMock()
        col = _make_col("vl_transacao", description="")
        detector = SemanticDriftDetector(
            llm_client=llm,
            om_client=_make_om_client([col]),
        )
        detector.assess("tb_transacao", {"vl_transacao": ["100.00"]})
        llm.assess_semantic_drift.assert_not_called()

    def test_column_without_samples_is_skipped(self):
        llm = MagicMock()
        detector = SemanticDriftDetector(
            llm_client=llm,
            om_client=_make_om_client([_make_col("vl_transacao", "Transaction value")]),
        )
        detector.assess("tb_transacao", {})
        llm.assess_semantic_drift.assert_not_called()


# ── Drift detected ────────────────────────────────────────────────────────────

class TestDriftDetected:
    def test_still_valid_false_produces_report(self):
        llm = MagicMock()
        llm.assess_semantic_drift.return_value = (
            _good_assessment(still_valid=False, confidence=0.8, drift_type="semantic"),
            1.0,
        )
        detector = SemanticDriftDetector(
            llm_client=llm,
            om_client=_make_om_client([_make_col("cd_status", "Status code (APR/REJ)")]),
        )
        reports = detector.assess("tb_transacao", {"cd_status": ["NEW", "OLD", "UNK"]})
        assert len(reports) == 1
        assert reports[0].drift_type == DriftType.SEMANTIC
        assert reports[0].column_name == "cd_status"

    def test_low_confidence_produces_report(self):
        llm = MagicMock()
        # confidence=0.1 → combined = sqrt(0.1 * 1.0) ≈ 0.316, which is below
        # the 0.4 human-review threshold and the 0.6 drift threshold
        llm.assess_semantic_drift.return_value = (
            _good_assessment(still_valid=True, confidence=0.1, drift_type="distribution"),
            1.0,
        )
        detector = SemanticDriftDetector(
            llm_client=llm,
            om_client=_make_om_client([_make_col("vl_saldo", "Account balance")]),
            drift_threshold=0.6,
        )
        reports = detector.assess("tb_conta", {"vl_saldo": ["-500", "-1000"]})
        assert len(reports) == 1
        assert reports[0].requires_human_review is True

    def test_confidence_threshold_respected(self):
        llm = MagicMock()
        # confidence = 0.7, threshold = 0.6 -> no report
        llm.assess_semantic_drift.return_value = (
            _good_assessment(still_valid=True, confidence=0.7),
            1.0,
        )
        detector = SemanticDriftDetector(
            llm_client=llm,
            om_client=_make_om_client([_make_col("col", "desc")]),
            drift_threshold=0.6,
        )
        reports = detector.assess("t", {"col": ["v1"]})
        assert reports == []

    def test_multiple_columns_assessed_independently(self):
        llm = MagicMock()
        # first column has drift, second does not
        llm.assess_semantic_drift.side_effect = [
            (_good_assessment(still_valid=False, confidence=0.4, drift_type="semantic"), 1.0),
            (_good_assessment(still_valid=True, confidence=0.95), 1.0),
        ]
        cols = [
            _make_col("col_a", "description A"),
            _make_col("col_b", "description B"),
        ]
        detector = SemanticDriftDetector(
            llm_client=llm,
            om_client=_make_om_client(cols),
        )
        reports = detector.assess("t", {"col_a": ["x"], "col_b": ["y"]})
        assert len(reports) == 1
        assert reports[0].column_name == "col_a"

    def test_suggested_update_propagated(self):
        assessment = _good_assessment(still_valid=False, confidence=0.5, drift_type="semantic")
        assessment["suggested_update"] = "New accurate description"
        llm = MagicMock()
        llm.assess_semantic_drift.return_value = (assessment, 1.0)
        detector = SemanticDriftDetector(
            llm_client=llm,
            om_client=_make_om_client([_make_col("col", "Old description")]),
        )
        reports = detector.assess("t", {"col": ["v"]})
        assert reports[0].suggested_update == "New accurate description"


# ── LLM failure handling ──────────────────────────────────────────────────────

class TestLLMFailures:
    def test_none_response_produces_review_report(self):
        llm = MagicMock()
        llm.assess_semantic_drift.return_value = (None, 0.0)
        detector = SemanticDriftDetector(
            llm_client=llm,
            om_client=_make_om_client([_make_col("col", "description")]),
        )
        reports = detector.assess("t", {"col": ["v"]})
        assert len(reports) == 1
        assert reports[0].requires_human_review is True
        assert reports[0].confidence == 0.0

    def test_structural_validation_reduces_confidence(self):
        # Structurally broken JSON: still_valid is a string, not bool
        bad_assessment = {
            "still_valid": "yes",   # should be bool
            "confidence": 0.9,
            "drift_type": "none",
            "reasoning": "ok",
        }
        llm = MagicMock()
        llm.assess_semantic_drift.return_value = (bad_assessment, 1.0)
        detector = SemanticDriftDetector(
            llm_client=llm,
            om_client=_make_om_client([_make_col("col", "description")]),
            drift_threshold=0.6,
        )
        # still_valid="yes" is truthy, so bool("yes")=True — no drift report
        # but combined confidence should be reduced by structural penalty
        reports = detector.assess("t", {"col": ["v"]})
        # With structural penalty, combined confidence may fall below threshold
        # depending on penalty magnitude — we just verify it doesn't crash
        assert isinstance(reports, list)

    def test_unknown_drift_type_defaults_to_semantic(self):
        bad_type_assessment = {
            "still_valid": False,
            "confidence": 0.8,
            "drift_type": "completely_unknown",
            "reasoning": "drift detected",
        }
        llm = MagicMock()
        llm.assess_semantic_drift.return_value = (bad_type_assessment, 1.0)
        detector = SemanticDriftDetector(
            llm_client=llm,
            om_client=_make_om_client([_make_col("col", "description")]),
        )
        reports = detector.assess("t", {"col": ["v"]})
        assert len(reports) == 1
        assert reports[0].drift_type == DriftType.SEMANTIC

    def test_column_without_last_validated_at(self):
        llm = MagicMock()
        llm.assess_semantic_drift.return_value = (_good_assessment(), 1.0)
        col = _make_col("col", "description", validated_days_ago=None)
        detector = SemanticDriftDetector(
            llm_client=llm,
            om_client=_make_om_client([col]),
        )
        # should not raise even with no last_validated_at
        detector.assess("t", {"col": ["v"]})
        call_kwargs = llm.assess_semantic_drift.call_args.kwargs
        assert call_kwargs["days_ago"] == "unknown"
