"""
DAG: llm_enrichment

For each table, fetches fresh sample data from Postgres, runs:
  1. Column description generation (CoT + multi-expert)
  2. PII detection (LGPD expert)
  3. Semantic drift assessment against stored descriptions

Results are written to S3 (governa-schemas bucket).
OpenMetadata enrichment happens in publish_metadata DAG (Week 3).

Schedule: daily at 02:00.
"""

import json
import os
from datetime import datetime, timedelta

from airflow.decorators import dag, task

TABLES = [
    "tb_cliente",
    "tb_transacao",
    "tb_produto_fin",
    "tb_perfil_risco",
    "tb_conta",
    "tb_limite_credito",
]

SAMPLE_SIZE = int(os.getenv("GOVERNA_SAMPLE_SIZE", "50"))

default_args = {
    "owner": "governa",
    "retries": 1,
    "retry_delay": timedelta(minutes=10),
}


@dag(
    dag_id="llm_enrichment",
    default_args=default_args,
    schedule="0 2 * * *",
    start_date=datetime(2025, 1, 1),
    catchup=False,
    tags=["governa", "llm"],
)
def llm_enrichment_dag():

    @task()
    def fetch_samples(table_name: str) -> dict:
        """Read SAMPLE_SIZE rows per table, serialize per-column samples to S3."""
        import psycopg2
        import pandas as pd
        from governa.s3_client import SCHEMA_BUCKET, upload_json

        conn = psycopg2.connect(os.environ["DATABASE_URL"])
        df = pd.read_sql(
            f"SELECT * FROM {table_name} ORDER BY RANDOM() LIMIT {SAMPLE_SIZE}",
            conn,
        )
        conn.close()

        samples: dict[str, list] = {}
        for col in df.columns:
            samples[col] = [
                str(v) for v in df[col].dropna().tolist()[:SAMPLE_SIZE]
            ]

        payload = {
            "table_name": table_name,
            "sampled_at": datetime.now().isoformat(),
            "row_count": len(df),
            "columns": list(df.columns),
            "samples": samples,
        }
        key = f"samples/{table_name}/latest.json"
        upload_json(SCHEMA_BUCKET, key, payload)
        return payload

    @task()
    def enrich_columns(sample_payload: dict) -> dict:
        """
        Run LLM description + PII detection for each column.
        Returns enrichment results keyed by column name.
        """
        from governa.llm.client import OllamaClient
        from governa.llm.evaluator import LLMEvaluator
        from governa.s3_client import SCHEMA_BUCKET, upload_json

        table_name = sample_payload["table_name"]
        samples = sample_payload["samples"]
        sibling_columns = sample_payload["columns"]

        llm = OllamaClient()
        evaluator = LLMEvaluator()
        enriched = {}

        for col_name in sibling_columns:
            col_samples = samples.get(col_name, [])

            # Column description
            try:
                description = llm.describe_column(
                    col_name=col_name,
                    dtype="unknown",   # schema info comes from schema_events
                    nullable=True,
                    sample_values=col_samples,
                    sibling_columns=sibling_columns,
                )
                desc_score = evaluator.score_description(col_name, description)
            except Exception as exc:
                description = ""
                desc_score = type("_", (), {"score": 0.0, "penalties": [str(exc)]})()

            # PII detection
            pii_result, pii_json_conf = llm.detect_pii(
                col_name=col_name,
                dtype="unknown",
                sample_values=col_samples,
            )
            pii_structural = (
                evaluator.validate_pii_response(pii_result).score
                if pii_result
                else 0.0
            )

            enriched[col_name] = {
                "description": description,
                "description_confidence": desc_score.score,
                "description_penalties": desc_score.penalties,
                "pii": pii_result,
                "pii_confidence": (pii_json_conf * pii_structural) ** 0.5 if pii_result else 0.0,
            }

        payload = {
            "table_name": table_name,
            "enriched_at": datetime.now().isoformat(),
            "columns": enriched,
        }
        key = f"enrichment/{table_name}/latest.json"
        upload_json(SCHEMA_BUCKET, key, payload)
        return payload

    @task()
    def detect_drift(sample_payload: dict) -> dict:
        """
        Run semantic drift detection against stored enrichment (if available).
        Produces a drift report stored in S3.
        """
        from governa.llm.client import OllamaClient
        from governa.s3_client import SCHEMA_BUCKET, download_json, upload_json

        table_name = sample_payload["table_name"]
        fresh_samples = sample_payload["samples"]

        # Load previously stored enrichment as the "stored metadata" source.
        # On first run there is no prior enrichment — skip drift detection.
        try:
            stored = download_json(SCHEMA_BUCKET, f"enrichment/{table_name}/previous.json")
        except Exception:
            return {"table_name": table_name, "drift_reports": [], "skipped": True}

        # Build a lightweight om_client stub from stored enrichment
        class _StoredMeta:
            pass

        class _Col:
            def __init__(self, name, desc, validated_at):
                self.name = name
                self.description = desc
                self.last_validated_at = (
                    datetime.fromisoformat(validated_at) if validated_at else None
                )

        class _StubOmClient:
            def get_table_metadata(self, _table_name):
                meta = _StoredMeta()
                meta.columns = [
                    _Col(
                        name=col_name,
                        desc=col_data.get("description", ""),
                        validated_at=stored.get("enriched_at"),
                    )
                    for col_name, col_data in stored.get("columns", {}).items()
                ]
                return meta

        from governa.agent.semantic_drift import SemanticDriftDetector

        detector = SemanticDriftDetector(
            llm_client=OllamaClient(),
            om_client=_StubOmClient(),
        )
        reports = detector.assess(table_name, fresh_samples)

        payload = {
            "table_name": table_name,
            "detected_at": datetime.now().isoformat(),
            "drift_count": len(reports),
            "drift_reports": [
                {
                    "column_name": r.column_name,
                    "drift_type": r.drift_type.value,
                    "confidence": r.confidence,
                    "requires_human_review": r.requires_human_review,
                    "llm_assessment": r.llm_assessment,
                    "suggested_update": r.suggested_update,
                }
                for r in reports
            ],
        }
        key = f"drift/{table_name}/latest.json"
        upload_json(SCHEMA_BUCKET, key, payload)
        return payload

    @task()
    def rotate_enrichment(enrich_payload: dict) -> None:
        """Copy latest enrichment to previous so next run can diff against it."""
        from governa.s3_client import SCHEMA_BUCKET, download_json, upload_json

        table_name = enrich_payload["table_name"]
        try:
            current = download_json(SCHEMA_BUCKET, f"enrichment/{table_name}/latest.json")
            upload_json(SCHEMA_BUCKET, f"enrichment/{table_name}/previous.json", current)
        except Exception:
            pass  # no previous enrichment yet

    for table in TABLES:
        samples = fetch_samples(table)
        enrichment = enrich_columns(samples)
        drift = detect_drift(samples)
        rotate_enrichment(enrichment)


llm_enrichment_dag()
