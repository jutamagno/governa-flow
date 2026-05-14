"""
DAG: ingest_schemas

Detects tables in Postgres and publishes schema_events to Kafka.
On subsequent runs, compares the current schema fingerprint against
the previously stored version in S3, emitting "table_updated" events
only when columns have changed.

Schedule: every 30 minutes.
"""

import hashlib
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

default_args = {
    "owner": "governa",
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
}


@dag(
    dag_id="ingest_schemas",
    default_args=default_args,
    schedule="*/30 * * * *",
    start_date=datetime(2025, 1, 1),
    catchup=False,
    tags=["governa", "ingest"],
)
def ingest_schemas_dag():

    @task()
    def detect_schema(table_name: str) -> dict:
        """
        Query information_schema for current column definitions.
        Returns schema fingerprint + column list.
        """
        import psycopg2

        conn = psycopg2.connect(os.environ["DATABASE_URL"])
        cur = conn.cursor()
        cur.execute(
            """
            SELECT column_name, data_type, is_nullable
            FROM information_schema.columns
            WHERE table_schema = 'public'
              AND table_name   = %s
            ORDER BY ordinal_position
            """,
            (table_name,),
        )
        rows = cur.fetchall()
        cur.close()
        conn.close()

        columns = [
            {"name": r[0], "dtype": r[1], "nullable": r[2] == "YES"}
            for r in rows
        ]
        fingerprint = hashlib.md5(json.dumps(columns).encode()).hexdigest()
        return {
            "table_name": table_name,
            "columns": columns,
            "fingerprint": fingerprint,
            "detected_at": datetime.now().isoformat(),
        }

    @task()
    def fetch_samples(schema_info: dict) -> dict:
        """Add sample values to each column for LLM context."""
        import psycopg2

        conn = psycopg2.connect(os.environ["DATABASE_URL"])
        cur = conn.cursor()
        table_name = schema_info["table_name"]

        for col in schema_info["columns"]:
            cur.execute(
                f"SELECT {col['name']} FROM {table_name} WHERE {col['name']} IS NOT NULL LIMIT 5"
            )
            col["sample_values"] = [str(r[0]) for r in cur.fetchall()]

        cur.close()
        conn.close()
        return schema_info

    @task()
    def publish_if_changed(schema_info: dict) -> dict:
        """
        Compare fingerprint against last stored version.
        Publish schema event to Kafka only if schema changed or is new.
        """
        import uuid
        from kafka import KafkaProducer
        from governa.s3_client import SCHEMA_BUCKET, download_json, upload_json

        table_name = schema_info["table_name"]
        fingerprint = schema_info["fingerprint"]

        # Check stored fingerprint
        prev_key = f"fingerprints/{table_name}.json"
        try:
            prev = download_json(SCHEMA_BUCKET, prev_key)
            prev_fingerprint = prev.get("fingerprint", "")
            event_type = "table_updated" if prev_fingerprint != fingerprint else None
        except Exception:
            event_type = "table_created"

        if event_type is None:
            return {"table_name": table_name, "published": False, "reason": "no_change"}

        # Store updated fingerprint
        upload_json(SCHEMA_BUCKET, prev_key, {"fingerprint": fingerprint, "stored_at": datetime.now().isoformat()})

        # Publish to Kafka
        event = {
            "event_id": str(uuid.uuid4()),
            "event_type": event_type,
            "table_name": table_name,
            "database": "governa",
            "schema": "public",
            "source_system": "postgres",
            "occurred_at": schema_info["detected_at"],
            "columns": schema_info["columns"],
        }
        producer = KafkaProducer(
            bootstrap_servers=os.environ.get("KAFKA_BROKERS", "kafka:9092")
        )
        producer.send(
            os.environ.get("GOVERNA_SCHEMA_TOPIC", "schema_events"),
            key=table_name.encode(),
            value=json.dumps(event).encode(),
        )
        producer.flush()
        return {"table_name": table_name, "published": True, "event_type": event_type}

    for table in TABLES:
        schema = detect_schema(table)
        schema_with_samples = fetch_samples(schema)
        publish_if_changed(schema_with_samples)


ingest_schemas_dag()
