"""
Scores LLM outputs for quality and guards against hallucinations.

Confidence penalties are applied for:
- Hedging language ("might", "possibly", "unclear")
- Descriptions too short (<4 words) or too long (>35 words)
- Description that is just the column name rephrased
- Generic filler phrases
- JSON responses with type mismatches on expected fields
"""

import re
from dataclasses import dataclass

_HEDGING = frozenset(
    {
        "might", "possibly", "could", "perhaps", "maybe", "unclear",
        "unknown", "uncertain", "not sure", "probably", "likely",
        "appears to", "seems to", "seems like",
    }
)

_GENERIC_PHRASES = frozenset(
    {
        "this column contains", "stores the", "represents the",
        "holds the", "contains the value of", "this field",
        "column that", "field that",
    }
)

_VALID_DRIFT_TYPES = {"none", "semantic", "distribution"}
_VALID_PII_CATEGORIES = {"cpf", "cnpj", "name", "contact", "dob", "financial", "sensitive", "none"}


@dataclass
class EvaluationResult:
    score: float            # 0.0–1.0
    penalties: list[str]    # human-readable reasons for deductions


class LLMEvaluator:
    """Stateless scorer — instantiate once and reuse."""

    def score_description(self, col_name: str, description: str) -> EvaluationResult:
        """Score a free-text column description."""
        score = 1.0
        penalties = []
        lower = description.lower().strip()
        words = lower.split()

        if len(words) < 4:
            score -= 0.35
            penalties.append("description too short (<4 words)")

        if len(words) > 35:
            score -= 0.15
            penalties.append("description suspiciously long (>35 words)")

        col_clean = re.sub(r"[_\-]", " ", col_name).lower()
        if lower == col_clean or lower == col_name.lower():
            score -= 0.50
            penalties.append("description is just the column name")

        hedging_hits = [w for w in _HEDGING if w in lower]
        if hedging_hits:
            score -= 0.12 * len(hedging_hits)
            penalties.append(f"hedging language: {hedging_hits}")

        generic_hits = [p for p in _GENERIC_PHRASES if p in lower]
        if generic_hits:
            score -= 0.10
            penalties.append(f"generic filler: {generic_hits}")

        return EvaluationResult(score=max(0.0, min(1.0, score)), penalties=penalties)

    def validate_drift_response(self, parsed: dict) -> EvaluationResult:
        """Validate structure and value ranges of a drift assessment JSON."""
        score = 1.0
        penalties = []

        if not isinstance(parsed.get("still_valid"), bool):
            score -= 0.25
            penalties.append("still_valid is not a boolean")

        conf = parsed.get("confidence")
        if not isinstance(conf, (int, float)) or not (0.0 <= float(conf) <= 1.0):
            score -= 0.20
            penalties.append("confidence is not a float in [0, 1]")

        drift_type = str(parsed.get("drift_type", "")).lower()
        if drift_type not in _VALID_DRIFT_TYPES:
            score -= 0.25
            penalties.append(f"drift_type '{drift_type}' not in {_VALID_DRIFT_TYPES}")

        reasoning = parsed.get("reasoning", "")
        if not isinstance(reasoning, str) or len(reasoning.strip()) < 5:
            score -= 0.15
            penalties.append("reasoning is empty or too short")

        # suggested_update must be string or null
        suggested = parsed.get("suggested_update")
        if suggested is not None and not isinstance(suggested, str):
            score -= 0.10
            penalties.append("suggested_update is not a string or null")

        return EvaluationResult(score=max(0.0, min(1.0, score)), penalties=penalties)

    def validate_pii_response(self, parsed: dict) -> EvaluationResult:
        """Validate structure of a PII detection JSON."""
        score = 1.0
        penalties = []

        if not isinstance(parsed.get("is_pii"), bool):
            score -= 0.30
            penalties.append("is_pii is not a boolean")

        category = str(parsed.get("pii_category", "")).lower()
        if category not in _VALID_PII_CATEGORIES:
            score -= 0.25
            penalties.append(f"pii_category '{category}' not in valid set")

        conf = parsed.get("confidence")
        if not isinstance(conf, (int, float)) or not (0.0 <= float(conf) <= 1.0):
            score -= 0.20
            penalties.append("confidence is not a float in [0, 1]")

        # Consistency: if is_pii=True then category should not be "none"
        if parsed.get("is_pii") is True and category == "none":
            score -= 0.20
            penalties.append("is_pii=True but pii_category=none (inconsistent)")

        if parsed.get("is_pii") is False and category != "none":
            score -= 0.10
            penalties.append("is_pii=False but pii_category is set (inconsistent)")

        return EvaluationResult(score=max(0.0, min(1.0, score)), penalties=penalties)

    def combined_drift_confidence(
        self,
        llm_raw_confidence: float,
        structural_score: float,
    ) -> float:
        """
        Blend the LLM's self-reported confidence with our structural validation score.
        Geometric mean so that a zero in either dimension kills the result.
        """
        return (llm_raw_confidence * structural_score) ** 0.5
