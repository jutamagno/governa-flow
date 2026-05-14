"""Tests for LLMEvaluator and OllamaClient JSON extraction."""

import json
from unittest.mock import MagicMock, patch

import pytest

from governa.llm.evaluator import LLMEvaluator
from governa.llm.client import OllamaClient, _extract_json_text


# ── _extract_json_text ────────────────────────────────────────────────────────

class TestExtractJsonText:
    def test_bare_json(self):
        text = '{"still_valid": true, "confidence": 0.9}'
        assert json.loads(_extract_json_text(text))["confidence"] == 0.9

    def test_markdown_code_block(self):
        text = '```json\n{"is_pii": false, "confidence": 0.95}\n```'
        assert json.loads(_extract_json_text(text))["is_pii"] is False

    def test_markdown_without_json_label(self):
        text = '```\n{"key": "value"}\n```'
        assert json.loads(_extract_json_text(text))["key"] == "value"

    def test_json_with_surrounding_prose(self):
        text = 'Here is my analysis:\n{"drift_type": "semantic"}\nThat is all.'
        assert json.loads(_extract_json_text(text))["drift_type"] == "semantic"

    def test_returns_original_if_no_json_found(self):
        text = "no json here"
        assert _extract_json_text(text) == "no json here"


# ── LLMEvaluator.score_description ───────────────────────────────────────────

class TestScoreDescription:
    def setup_method(self):
        self.ev = LLMEvaluator()

    def test_good_description(self):
        result = self.ev.score_description(
            "vl_transacao", "Monetary value of the financial transaction in BRL"
        )
        assert result.score >= 0.9
        assert result.penalties == []

    def test_too_short_penalised(self):
        result = self.ev.score_description("vl_transacao", "value")
        assert result.score < 0.7
        assert any("short" in p for p in result.penalties)

    def test_description_is_column_name_penalised(self):
        result = self.ev.score_description("vl_transacao", "vl transacao")
        assert result.score < 0.6
        assert any("column name" in p for p in result.penalties)

    def test_hedging_penalised(self):
        result = self.ev.score_description(
            "cd_status", "This might possibly represent the status code"
        )
        assert result.score < 0.8
        assert any("hedging" in p for p in result.penalties)

    def test_very_long_penalised(self):
        long_desc = " ".join(["word"] * 40)
        result = self.ev.score_description("col", long_desc)
        assert result.score < 0.9
        assert any("long" in p for p in result.penalties)

    def test_generic_phrase_penalised(self):
        result = self.ev.score_description("col", "This column contains the transaction amount")
        assert any("generic" in p for p in result.penalties)

    def test_score_clamped_to_zero(self):
        terrible = "maybe possibly unclear could perhaps"
        result = self.ev.score_description("x", terrible)
        assert 0.0 <= result.score <= 1.0


# ── LLMEvaluator.validate_drift_response ─────────────────────────────────────

class TestValidateDriftResponse:
    def setup_method(self):
        self.ev = LLMEvaluator()

    def test_valid_response_scores_high(self):
        parsed = {
            "still_valid": False,
            "confidence": 0.85,
            "drift_type": "semantic",
            "reasoning": "Sample values are numeric but description says categorical",
            "suggested_update": "Numeric identifier for transaction type",
        }
        result = self.ev.validate_drift_response(parsed)
        assert result.score >= 0.95
        assert result.penalties == []

    def test_invalid_still_valid_penalised(self):
        parsed = {"still_valid": "yes", "confidence": 0.8, "drift_type": "none", "reasoning": "ok"}
        result = self.ev.validate_drift_response(parsed)
        assert any("still_valid" in p for p in result.penalties)

    def test_confidence_out_of_range_penalised(self):
        parsed = {"still_valid": True, "confidence": 1.5, "drift_type": "none", "reasoning": "ok"}
        result = self.ev.validate_drift_response(parsed)
        assert any("confidence" in p for p in result.penalties)

    def test_unknown_drift_type_penalised(self):
        parsed = {"still_valid": True, "confidence": 0.9, "drift_type": "unknown_type", "reasoning": "ok"}
        result = self.ev.validate_drift_response(parsed)
        assert any("drift_type" in p for p in result.penalties)

    def test_empty_reasoning_penalised(self):
        parsed = {"still_valid": True, "confidence": 0.9, "drift_type": "none", "reasoning": ""}
        result = self.ev.validate_drift_response(parsed)
        assert any("reasoning" in p for p in result.penalties)


# ── LLMEvaluator.validate_pii_response ───────────────────────────────────────

class TestValidatePiiResponse:
    def setup_method(self):
        self.ev = LLMEvaluator()

    def test_valid_pii_response(self):
        parsed = {"is_pii": True, "pii_category": "cpf", "lgpd_basis_required": True, "confidence": 0.99}
        result = self.ev.validate_pii_response(parsed)
        assert result.score >= 0.95
        assert result.penalties == []

    def test_valid_non_pii_response(self):
        parsed = {"is_pii": False, "pii_category": "none", "lgpd_basis_required": False, "confidence": 0.9}
        result = self.ev.validate_pii_response(parsed)
        assert result.score >= 0.95

    def test_inconsistent_pii_true_category_none(self):
        parsed = {"is_pii": True, "pii_category": "none", "confidence": 0.8}
        result = self.ev.validate_pii_response(parsed)
        assert any("inconsistent" in p for p in result.penalties)

    def test_inconsistent_pii_false_category_set(self):
        parsed = {"is_pii": False, "pii_category": "cpf", "confidence": 0.8}
        result = self.ev.validate_pii_response(parsed)
        assert any("inconsistent" in p for p in result.penalties)

    def test_invalid_category_penalised(self):
        parsed = {"is_pii": True, "pii_category": "passport", "confidence": 0.9}
        result = self.ev.validate_pii_response(parsed)
        assert any("pii_category" in p for p in result.penalties)


# ── LLMEvaluator.combined_drift_confidence ───────────────────────────────────

class TestCombinedDriftConfidence:
    def setup_method(self):
        self.ev = LLMEvaluator()

    def test_both_high(self):
        c = self.ev.combined_drift_confidence(0.9, 0.9)
        assert abs(c - 0.9) < 0.01

    def test_zero_kills_result(self):
        assert self.ev.combined_drift_confidence(0.0, 1.0) == 0.0
        assert self.ev.combined_drift_confidence(1.0, 0.0) == 0.0

    def test_geometric_mean(self):
        c = self.ev.combined_drift_confidence(0.64, 1.0)
        assert abs(c - 0.8) < 0.01


# ── OllamaClient.generate_json (mocked) ──────────────────────────────────────

class TestOllamaClientGenerateJson:
    def _client_with_response(self, text: str) -> OllamaClient:
        client = OllamaClient()
        client.generate = MagicMock(return_value=text)
        return client

    def test_clean_json_succeeds_first_try(self):
        client = self._client_with_response('{"still_valid": true, "confidence": 0.9, "drift_type": "none", "reasoning": "ok"}')
        parsed, conf = client.generate_json(
            "prompt", required_keys=["still_valid", "confidence", "drift_type", "reasoning"]
        )
        assert parsed["still_valid"] is True
        assert conf > 0.9

    def test_markdown_json_extracted(self):
        client = self._client_with_response('```json\n{"is_pii": false, "confidence": 0.95, "pii_category": "none"}\n```')
        parsed, conf = client.generate_json("prompt", required_keys=["is_pii", "confidence"])
        assert parsed["is_pii"] is False
        assert conf > 0.0

    def test_missing_required_key_reduces_confidence(self):
        client = self._client_with_response('{"still_valid": true}')
        parsed, conf = client.generate_json(
            "prompt", required_keys=["still_valid", "confidence", "drift_type", "reasoning"]
        )
        assert parsed is not None
        assert conf < 0.8

    def test_all_retries_exhausted_returns_none(self):
        client = OllamaClient()
        client.generate = MagicMock(return_value="not valid json at all !!!")
        parsed, conf = client.generate_json("prompt", retries=3)
        assert parsed is None
        assert conf == 0.0

    def test_select_tool_returns_valid_tool(self):
        tools = {"get_table_lineage": "fetch lineage", "assess_semantic_drift": "assess drift"}
        client = OllamaClient()
        client.generate = MagicMock(return_value="get_table_lineage")
        result = client.select_tool(memory_snapshot=[], tools=tools)
        assert result == "get_table_lineage"

    def test_select_tool_done_returns_none(self):
        tools = {"some_tool": "does something"}
        client = OllamaClient()
        client.generate = MagicMock(return_value="DONE")
        assert client.select_tool([], tools) is None

    def test_select_tool_fuzzy_match(self):
        tools = {"assess_semantic_drift": "assess drift"}
        client = OllamaClient()
        client.generate = MagicMock(return_value="I think you should use assess_semantic_drift now.")
        result = client.select_tool([], tools)
        assert result == "assess_semantic_drift"

    def test_select_tool_unrecognised_returns_none(self):
        tools = {"some_tool": "does something"}
        client = OllamaClient()
        client.generate = MagicMock(return_value="hallucinated_tool_xyz")
        result = client.select_tool([], tools)
        assert result is None
