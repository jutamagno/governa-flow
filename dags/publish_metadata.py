"""
DAG: publish_metadata

Reads enrichment results from S3 and publishes to OpenMetadata:
  1. Create/update table entities with enriched column descriptions
  2. Apply PII tags from LLM detection results
  3. Propagate trust signals downstream through the lineage graph
  4. Register known lineage relationships (tb_transacao → tb_perfil_risco, etc.)

Schedule: daily at 04:00 (after llm_enrichment at 02:00).
"""

import os
from datetime import datetime, timedelta

from airflow.decorators import dag, task

LINEAGE_MAP = [
    # (source_table, target_table, transformation_type, column_mappings)
    ("tb_transacao", "tb_perfil_risco", "aggregated", {
        "id_cliente": "id_cliente",
        "vl_transacao": "vl_total_90d",
    }),
    ("tb_cliente", "tb_limite_credito", "joined", {
        "id_cliente": "id_cliente",
    }),
    ("tb_perfil_risco", "tb_limite_credito", "joined", {
        "id_cliente": "id_cliente",
        "cd_score_risco": "cd_motivo_limit",
    }),
]

TABLES = [
    "tb_cliente",
    "tb_transacao",
    "tb_produto_fin",
    "tb_perfil_risco",
    "tb_conta",
    "tb_limite_credito",
]

default_args = {
    "owner": "governa",
    "retries": 1,
    "retry_delay": timedelta(minutes=10),
}


@dag(
    dag_id="publish_metadata",
    default_args=default_args,
    schedule="0 4 * * *",
    start_date=datetime(2025, 1, 1),
    catchup=False,
    tags=["governa", "openmetadata"],
)
def publish_metadata_dag():

    @task()
    def ensure_om_setup() -> bool:
        """Bootstrap OpenMetadata service/database/schema hierarchy."""
        from governa.openmetadata_client import OpenMetadataClient
        om = OpenMetadataClient(host=os.environ.get("OPENMETADATA_HOST", "http://openmetadata:8585"))
        om.setup()
        return True

    @task()
    def publish_table_schema(table_name: str) -> dict:
        """Push schema + enriched descriptions to OpenMetadata."""
        import uuid
        from governa.openmetadata_client import OpenMetadataClient
        from governa.s3_client import SCHEMA_BUCKET, download_json
        from governa.models import ColumnMeta, SchemaEvent, TrustLevel

        om = OpenMetadataClient(host=os.environ.get("OPENMETADATA_HOST", "http://openmetadata:8585"))

        try:
            enrichment = download_json(SCHEMA_BUCKET, f"enrichment/{table_name}/latest.json")
        except Exception:
            enrichment = {"columns": {}}

        try:
            fingerprint_data = download_json(SCHEMA_BUCKET, f"fingerprints/{table_name}.json")
            schema_columns = fingerprint_data.get("columns", [])
        except Exception:
            schema_columns = []

        col_enrichment = enrichment.get("columns", {})
        columns = []
        for col_info in schema_columns:
            col_name = col_info["name"]
            enrich = col_enrichment.get(col_name, {})
            pii_data = enrich.get("pii") or {}
            columns.append(
                ColumnMeta(
                    name=col_name,
                    dtype=col_info.get("dtype", "VARCHAR"),
                    nullable=col_info.get("nullable", True),
                    description=enrich.get("description", ""),
                    description_confidence=enrich.get("description_confidence", 0.0),
                    pii_detected=bool(pii_data.get("is_pii", False)),
                    pii_type=pii_data.get("pii_category") if pii_data.get("is_pii") else None,
                    trust_level=TrustLevel.REVIEW_NEEDED,
                )
            )

        if not columns:
            return {"table_name": table_name, "published": False, "reason": "no_columns"}

        event = SchemaEvent(
            event_id=str(uuid.uuid4()),
            event_type="table_updated",
            table_name=table_name,
            database="governa",
            schema="public",
            columns=columns,
            source_system="governa-flow",
        )
        fqn = om.publish_table(event)
        return {"table_name": table_name, "published": bool(fqn), "fqn": fqn}

    @task()
    def propagate_pii_signals(table_name: str) -> dict:
        """For each PII column found, propagate trust signal downstream."""
        from governa.openmetadata_client import OpenMetadataClient
        from governa.s3_client import SCHEMA_BUCKET, download_json
        from governa.models import TrustSignal
        from governa.agent.trust_propagator import TrustPropagator
        from datetime import datetime

        om = OpenMetadataClient(host=os.environ.get("OPENMETADATA_HOST", "http://openmetadata:8585"))
        propagator = TrustPropagator(om_client=om)

        try:
            enrichment = download_json(SCHEMA_BUCKET, f"enrichment/{table_name}/latest.json")
        except Exception:
            return {"table_name": table_name, "signals_propagated": 0}

        table_fqn = om.fqn(table_name)
        signals_propagated = 0

        for col_name, col_data in enrichment.get("columns", {}).items():
            pii = col_data.get("pii") or {}
            if not pii.get("is_pii"):
                continue
            signal = TrustSignal(
                entity_fqn=table_fqn,
                signal_type="pii",
                value=pii.get("pii_category", "unknown"),
                propagated_from=None,
                propagation_depth=0,
                created_at=datetime.now(),
            )
            propagated = propagator.propagate(table_fqn, signal)
            signals_propagated += len(propagated)

        return {"table_name": table_name, "signals_propagated": signals_propagated}

    @task()
    def register_lineage(_setup_done: bool) -> dict:
        """Register the known lineage relationships between tables."""
        from governa.openmetadata_client import OpenMetadataClient
        from governa.models import LineageInfo

        om = OpenMetadataClient(host=os.environ.get("OPENMETADATA_HOST", "http://openmetadata:8585"))
        registered = 0

        for source, target, transform_type, col_map in LINEAGE_MAP:
            lineage = LineageInfo(
                source_fqn=om.fqn(source),
                target_fqn=om.fqn(target),
                pipeline_name="governa-flow.publish_metadata",
                transformation_type=transform_type,
                column_mappings=col_map,
            )
            om.publish_lineage(lineage)
            registered += 1

        return {"lineage_edges_registered": registered}

    setup = ensure_om_setup()
    publish_results = publish_table_schema.expand(table_name=TABLES)
    pii_results = propagate_pii_signals.expand(table_name=TABLES)
    lineage_result = register_lineage(setup)

    setup >> publish_results
    setup >> pii_results
    setup >> lineage_result


publish_metadata_dag()
