"""
DAG: quality_check

Runs Great Expectations quality checks on all banking tables.
Results are stored in S3 (governa-samples bucket) and published
as quality_report events to the schema_events Kafka topic.

Schedule: every 6 hours.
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

default_args = {
    "owner": "governa",
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}


@dag(
    dag_id="quality_check",
    default_args=default_args,
    schedule="0 */6 * * *",
    start_date=datetime(2025, 1, 1),
    catchup=False,
    tags=["governa", "quality"],
)
def quality_check_dag():

    @task()
    def check_table(table_name: str) -> dict:
        import pandas as pd
        import psycopg2

        from governa.quality import run_quality_check
        from governa.s3_client import SAMPLES_BUCKET, upload_json

        db_url = os.environ["DATABASE_URL"]
        conn = psycopg2.connect(db_url)
        df = pd.read_sql(f"SELECT * FROM {table_name} LIMIT 10000", conn)
        conn.close()

        result = run_quality_check(df, table_name)

        report = {
            "table_name": result.table_name,
            "total_rows": result.total_rows,
            "passed": result.passed,
            "failed": result.failed,
            "success_rate": result.success_rate,
            "failures": result.failures,
            "backend": result.backend,
            "checked_at": datetime.now().isoformat(),
        }

        key = f"quality/{table_name}/{datetime.now().strftime('%Y/%m/%d/%H')}.json"
        upload_json(SAMPLES_BUCKET, key, report)
        return report

    @task()
    def publish_summary(reports: list[dict]) -> None:
        import uuid
        from kafka import KafkaProducer

        producer = KafkaProducer(
            bootstrap_servers=os.environ.get("KAFKA_BROKERS", "kafka:9092")
        )
        for report in reports:
            event = {
                "event_id": str(uuid.uuid4()),
                "event_type": "quality_report",
                "table_name": report["table_name"],
                "occurred_at": report["checked_at"],
                "quality": {
                    "success_rate": report["success_rate"],
                    "failed_checks": report["failed"],
                    "total_checks": report["passed"] + report["failed"],
                },
            }
            producer.send(
                os.environ.get("GOVERNA_SCHEMA_TOPIC", "schema_events"),
                key=report["table_name"].encode(),
                value=json.dumps(event).encode(),
            )
        producer.flush()

    reports = check_table.expand(table_name=TABLES)
    publish_summary(reports)


quality_check_dag()
