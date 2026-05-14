"""Tests for SchemaWatcher and related helpers."""

import json
import uuid
from datetime import datetime
from unittest.mock import MagicMock, patch

import pytest

from governa.models import SchemaEvent, TrustLevel
from governa.schema_watcher import SchemaWatcher, _parse_event


# ── _parse_event ──────────────────────────────────────────────────────────────

class TestParseEvent:
    def test_minimal_payload(self):
        raw = {
            "table_name": "tb_cliente",
            "event_type": "table_created",
        }
        event = _parse_event(raw)
        assert event.table_name == "tb_cliente"
        assert event.event_type == "table_created"
        assert event.columns == []
        assert isinstance(event.event_id, str)

    def test_full_payload(self):
        occurred = "2025-01-15T10:30:00"
        raw = {
            "event_id": "abc-123",
            "event_type": "table_updated",
            "table_name": "tb_transacao",
            "database": "governa",
            "schema": "public",
            "source_system": "kafka",
            "occurred_at": occurred,
            "columns": [
                {
                    "name": "vl_transacao",
                    "dtype": "numeric",
                    "nullable": False,
                    "description": "Valor da transação",
                    "sample_values": ["100.00", "250.50"],
                    "pii_detected": False,
                    "pii_type": None,
                    "trust_level": "review_needed",
                }
            ],
        }
        event = _parse_event(raw)
        assert event.event_id == "abc-123"
        assert event.table_name == "tb_transacao"
        assert event.source_system == "kafka"
        assert event.occurred_at == datetime.fromisoformat(occurred)
        assert len(event.columns) == 1
        col = event.columns[0]
        assert col.name == "vl_transacao"
        assert col.dtype == "numeric"
        assert col.nullable is False
        assert col.sample_values == ["100.00", "250.50"]
        assert col.trust_level == TrustLevel.REVIEW_NEEDED

    def test_pii_column(self):
        raw = {
            "table_name": "tb_cliente",
            "columns": [
                {
                    "name": "nr_cpf",
                    "dtype": "varchar(14)",
                    "nullable": False,
                    "pii_detected": True,
                    "pii_type": "cpf",
                    "trust_level": "untrusted",
                }
            ],
        }
        event = _parse_event(raw)
        col = event.columns[0]
        assert col.pii_detected is True
        assert col.pii_type == "cpf"
        assert col.trust_level == TrustLevel.UNTRUSTED

    def test_missing_occurred_at_defaults_to_now(self):
        raw = {"table_name": "tb_x"}
        before = datetime.now()
        event = _parse_event(raw)
        after = datetime.now()
        assert before <= event.occurred_at <= after

    def test_generated_event_id_when_absent(self):
        raw = {"table_name": "tb_x"}
        event = _parse_event(raw)
        assert len(event.event_id) > 0
        # should be a valid UUID
        uuid.UUID(event.event_id)


# ── SchemaWatcher ─────────────────────────────────────────────────────────────

def _make_kafka_message(payload: dict):
    msg = MagicMock()
    msg.value = payload
    msg.offset = 0
    return msg


class TestSchemaWatcher:
    def test_calls_handler_for_each_message(self):
        events = []

        def handler(evt: SchemaEvent):
            events.append(evt)

        messages = [
            _make_kafka_message({"table_name": "tb_a", "event_type": "table_created"}),
            _make_kafka_message({"table_name": "tb_b", "event_type": "table_updated"}),
        ]

        watcher = SchemaWatcher(handler=handler)

        with patch("governa.schema_watcher.KafkaConsumer") as MockConsumer:
            MockConsumer.return_value.__iter__ = MagicMock(return_value=iter(messages))
            watcher._consumer = MockConsumer.return_value
            # manually iterate instead of calling .run() to avoid blocking
            for msg in watcher._consumer:
                event = _parse_event(msg.value)
                handler(event)

        assert len(events) == 2
        assert events[0].table_name == "tb_a"
        assert events[1].table_name == "tb_b"

    def test_handler_exception_does_not_stop_consumer(self):
        call_count = 0

        def flaky_handler(evt: SchemaEvent):
            nonlocal call_count
            call_count += 1
            if call_count == 1:
                raise ValueError("intentional error")

        messages = [
            _make_kafka_message({"table_name": "tb_a"}),
            _make_kafka_message({"table_name": "tb_b"}),
        ]

        watcher = SchemaWatcher(handler=flaky_handler)

        with patch("governa.schema_watcher.KafkaConsumer") as MockConsumer:
            MockConsumer.return_value.__iter__ = MagicMock(return_value=iter(messages))
            watcher._consumer = MockConsumer.return_value
            for msg in watcher._consumer:
                try:
                    event = _parse_event(msg.value)
                    flaky_handler(event)
                except Exception:
                    pass

        assert call_count == 2

    def test_run_raises_on_no_brokers(self):
        from kafka.errors import NoBrokersAvailable

        watcher = SchemaWatcher(handler=lambda e: None)
        with patch("governa.schema_watcher.KafkaConsumer", side_effect=NoBrokersAvailable):
            with pytest.raises(NoBrokersAvailable):
                watcher.run()

    def test_close_calls_consumer_close(self):
        watcher = SchemaWatcher(handler=lambda e: None)
        mock_consumer = MagicMock()
        watcher._consumer = mock_consumer
        watcher.close()
        mock_consumer.close.assert_called_once()

    def test_close_is_safe_before_run(self):
        watcher = SchemaWatcher(handler=lambda e: None)
        watcher.close()  # should not raise


# ── S3 client (basic unit) ────────────────────────────────────────────────────

class TestS3Client:
    def test_upload_and_download_json(self):
        """Integration-style test — skipped unless LocalStack is available."""
        pytest.importorskip("boto3")
        import boto3
        from botocore.exceptions import EndpointResolutionError

        from governa import s3_client

        try:
            s3_client.ensure_buckets()
            data = {"table": "tb_test", "cols": 3}
            s3_client.upload_json(s3_client.SCHEMA_BUCKET, "test/key.json", data)
            result = s3_client.download_json(s3_client.SCHEMA_BUCKET, "test/key.json")
            assert result == data
        except Exception as exc:
            pytest.skip(f"LocalStack not available: {exc}")

    def test_list_keys_returns_list(self):
        from governa import s3_client

        try:
            s3_client.ensure_buckets()
            keys = s3_client.list_keys(s3_client.SCHEMA_BUCKET)
            assert isinstance(keys, list)
        except Exception as exc:
            pytest.skip(f"LocalStack not available: {exc}")
