"""
Autonomous agent for reasoning over the data governance knowledge graph.
Architecture inspired by KG-Agent (Jiang et al., 2024, arXiv:2402.11163).

The agent maintains a toolbox of operations on the OpenMetadata KG and
autonomously selects the next tool based on current memory state, continuing
until the task is complete or max_iterations is reached.
"""

import logging
from datetime import datetime

from governa.agent.semantic_drift import SemanticDriftDetector
from governa.agent.trust_propagator import TrustPropagator
from governa.models import AgentReport, DriftReport, SchemaEvent, TrustSignal

logger = logging.getLogger(__name__)


class LineageReasoningAgent:
    TOOLS = {
        "get_table_lineage":      "Fetch upstream/downstream tables from OpenMetadata",
        "get_column_descriptions": "Retrieve stored descriptions for this table",
        "assess_semantic_drift":  "Run LLM drift assessment for all columns",
        "propagate_trust_signal": "Push PII/quality/compliance tags downstream",
        "flag_for_review":        "Create a review task in OpenMetadata",
        "update_description":     "Update column description where drift was confirmed",
        "compute_impact":         "Calculate downstream impact score of detected changes",
    }

    def __init__(self, om_client, llm_client, max_iterations: int = 10):
        self.om = om_client
        self.llm = llm_client
        self.max_iterations = max_iterations
        self._detector = SemanticDriftDetector(llm_client=llm_client, om_client=om_client)
        self._propagator = TrustPropagator(om_client=om_client)
        self.memory: list[dict] = []

    def run(self, event: SchemaEvent) -> AgentReport:
        """
        Autonomous reasoning loop. Iterates until all columns are assessed and
        signals propagated, or max_iterations is reached.
        """
        self.memory = [{"event": event.event_type, "table": event.table_name, "step": 0}]
        report = AgentReport(
            event_id=event.event_id,
            table_name=event.table_name,
            steps_taken=0,
        )
        table_fqn = self.om.fqn(event.table_name)
        fresh_samples = {col.name: col.sample_values for col in event.columns}

        for iteration in range(self.max_iterations):
            tool = self.llm.select_tool(
                memory_snapshot=self.memory[-3:],
                tools=self.TOOLS,
            )
            if tool is None:
                logger.info("Agent completed after %d steps", iteration)
                break

            result = self._execute(tool, event, table_fqn, fresh_samples, report)
            self.memory.append({"step": iteration + 1, "tool": tool, "result": str(result)[:200]})
            report.steps_taken = iteration + 1

        report.completed_at = datetime.now()
        return report

    # ── Tool implementations ──────────────────────────────────────────────────

    def _execute(
        self,
        tool: str,
        event: SchemaEvent,
        table_fqn: str,
        fresh_samples: dict,
        report: AgentReport,
    ) -> object:
        try:
            if tool == "get_table_lineage":
                return self._tool_get_lineage(table_fqn)
            if tool == "get_column_descriptions":
                return self._tool_get_descriptions(event.table_name)
            if tool == "assess_semantic_drift":
                return self._tool_assess_drift(event.table_name, fresh_samples, report)
            if tool == "propagate_trust_signal":
                return self._tool_propagate(event, table_fqn, report)
            if tool == "flag_for_review":
                return self._tool_flag_review(report)
            if tool == "update_description":
                return self._tool_update_descriptions(event.table_name, report)
            if tool == "compute_impact":
                return self._tool_compute_impact(table_fqn, report)
            logger.warning("Unknown tool requested: %s", tool)
            return None
        except Exception as exc:
            logger.exception("Tool %s raised an error", tool)
            report.error = str(exc)
            return None

    def _tool_get_lineage(self, table_fqn: str) -> dict:
        downstream = self.om.get_downstream_entities(table_fqn)
        result = {"table_fqn": table_fqn, "downstream_count": len(downstream), "downstream": downstream}
        self.memory.append({"lineage": result})
        return result

    def _tool_get_descriptions(self, table_name: str) -> dict:
        meta = self.om.get_table_metadata(table_name)
        described = {c.name: c.description for c in meta.columns if c.description}
        return {"described_columns": len(described), "columns": list(described.keys())}

    def _tool_assess_drift(
        self, table_name: str, fresh_samples: dict, report: AgentReport
    ) -> dict:
        drift_reports = self._detector.assess(table_name, fresh_samples)
        report.drift_reports.extend(drift_reports)
        report.columns_flagged_for_review += sum(1 for r in drift_reports if r.requires_human_review)
        return {
            "drift_detected": len(drift_reports),
            "requires_review": sum(1 for r in drift_reports if r.requires_human_review),
        }

    def _tool_propagate(
        self, event: SchemaEvent, table_fqn: str, report: AgentReport
    ) -> dict:
        pii_columns = [c for c in event.columns if c.pii_detected]
        signals_sent = 0
        for col in pii_columns:
            signal = TrustSignal(
                entity_fqn=f"{table_fqn}.{col.name}",
                signal_type="pii",
                value=col.pii_type or "unknown",
                propagated_from=None,
                propagation_depth=0,
                created_at=datetime.now(),
            )
            propagated = self._propagator.propagate(table_fqn, signal)
            signals_sent += len(propagated)

        report.trust_signals_propagated += signals_sent
        return {"signals_propagated": signals_sent}

    def _tool_flag_review(self, report: AgentReport) -> dict:
        flagged = [r.column_name for r in report.drift_reports if r.requires_human_review]
        # In production: create review tasks in OpenMetadata via API.
        # For now: logged and stored in the report.
        logger.info("Flagged for review: %s", flagged)
        return {"flagged_columns": flagged}

    def _tool_update_descriptions(self, table_name: str, report: AgentReport) -> dict:
        updated = 0
        for r in report.drift_reports:
            if r.suggested_update and not r.requires_human_review:
                self.om.update_column_description(
                    table_name,
                    r.column_name,
                    r.suggested_update,
                    confidence=r.confidence,
                )
                updated += 1
        report.columns_enriched += updated
        return {"updated_columns": updated}

    def _tool_compute_impact(self, table_fqn: str, report: AgentReport) -> dict:
        downstream = self.om.get_downstream_entities(table_fqn)
        drift_count = len(report.drift_reports)
        impact_score = round(drift_count * len(downstream) / max(1, self.max_iterations), 3)
        return {
            "downstream_tables": len(downstream),
            "drift_count": drift_count,
            "impact_score": impact_score,
        }

    def _compile_report(self) -> list[dict]:
        return self.memory
