"""
Detects semantic drift as defined in:
  "Schema Lineage Extraction at Scale: Multilingual Pipelines, Composite
   Evaluation, and Language-Model Benchmarks." arXiv:2508.07179, 2025.

Semantic drift = the gap that opens between stored metadata and actual data
content as transformation pipelines evolve over time.
"""

import logging
from datetime import datetime

from governa.llm.evaluator import LLMEvaluator
from governa.models import DriftReport, DriftType

logger = logging.getLogger(__name__)

_SAFE_DRIFT_TYPES = {t.name.lower(): t for t in DriftType}


class SemanticDriftDetector:
    """
    For each column in a table, compares the stored description against fresh
    sample data and flags drift when confidence falls below drift_threshold.

    om_client must implement:
        get_table_metadata(table_name: str) -> object with .columns: list[ColumnMeta]
    llm_client must implement:
        assess_semantic_drift(col_name, previous_description, current_sample,
                              sibling_columns, days_ago) -> (dict|None, float)
    """

    def __init__(
        self,
        llm_client,
        om_client,
        drift_threshold: float = 0.6,
    ):
        self.llm = llm_client
        self.om = om_client
        self.drift_threshold = drift_threshold
        self._evaluator = LLMEvaluator()

    def assess(
        self, table_name: str, fresh_samples: dict[str, list]
    ) -> list[DriftReport]:
        """
        Returns one DriftReport per column where confidence < drift_threshold
        or where still_valid=False.
        """
        stored_meta = self.om.get_table_metadata(table_name)
        sibling_names = [c.name for c in stored_meta.columns]
        reports: list[DriftReport] = []

        for col in stored_meta.columns:
            if not col.description:
                continue

            samples = fresh_samples.get(col.name, [])
            if not samples:
                continue

            days_ago: int | str
            if col.last_validated_at:
                days_ago = max(0, (datetime.now() - col.last_validated_at).days)
            else:
                days_ago = "unknown"

            parsed, json_confidence = self.llm.assess_semantic_drift(
                col_name=col.name,
                previous_description=col.description,
                current_sample=samples,
                sibling_columns=sibling_names,
                days_ago=days_ago,
            )

            if parsed is None:
                logger.warning(
                    "LLM failed to produce valid JSON for %s.%s — flagging for review",
                    table_name,
                    col.name,
                )
                reports.append(
                    DriftReport(
                        table_name=table_name,
                        column_name=col.name,
                        drift_type=DriftType.SEMANTIC,
                        previous_description=col.description,
                        current_sample=samples,
                        llm_assessment="LLM failed to produce parseable assessment",
                        confidence=0.0,
                        detected_at=datetime.now(),
                        requires_human_review=True,
                    )
                )
                continue

            structural = self._evaluator.validate_drift_response(parsed)
            if structural.penalties:
                logger.warning(
                    "Drift response for %s.%s has structural issues: %s",
                    table_name,
                    col.name,
                    structural.penalties,
                )

            llm_conf = float(parsed.get("confidence", 0.0))
            combined_conf = self._evaluator.combined_drift_confidence(
                llm_conf, structural.score
            )

            still_valid = bool(parsed.get("still_valid", True))

            if not still_valid or combined_conf < self.drift_threshold:
                raw_drift_type = str(parsed.get("drift_type", "semantic")).lower()
                drift_type = _SAFE_DRIFT_TYPES.get(raw_drift_type, DriftType.SEMANTIC)

                reports.append(
                    DriftReport(
                        table_name=table_name,
                        column_name=col.name,
                        drift_type=drift_type,
                        previous_description=col.description,
                        current_sample=samples,
                        llm_assessment=parsed.get("reasoning", ""),
                        confidence=combined_conf,
                        detected_at=datetime.now(),
                        requires_human_review=combined_conf < 0.4,
                        suggested_update=parsed.get("suggested_update"),
                    )
                )

        return reports
