"""Tests for the FastAPI application routes."""

import json
from unittest.mock import MagicMock, patch

import pytest
from fastapi.testclient import TestClient

from api.main import app
from api.deps import get_om_client, get_schema_bucket, get_samples_bucket


# ── Test client fixture ───────────────────────────────────────────────────────

@pytest.fixture
def client():
    return TestClient(app)


# ── Helpers for dependency overrides ─────────────────────────────────────────

def _override_schema_bucket(bucket_name: str = "test-schemas"):
    app.dependency_overrides[get_schema_bucket] = lambda: bucket_name
    yield
    app.dependency_overrides.pop(get_schema_bucket, None)


def _override_samples_bucket(bucket_name: str = "test-samples"):
    app.dependency_overrides[get_samples_bucket] = lambda: bucket_name
    yield
    app.dependency_overrides.pop(get_samples_bucket, None)


def _override_om(mock_om: MagicMock):
    app.dependency_overrides[get_om_client] = lambda: mock_om
    yield
    app.dependency_overrides.pop(get_om_client, None)


# ── Health + root ─────────────────────────────────────────────────────────────

class TestHealth:
    def test_health_returns_ok(self, client):
        resp = client.get("/health")
        assert resp.status_code == 200
        assert resp.json()["status"] == "ok"

    def test_root_lists_endpoints(self, client):
        resp = client.get("/")
        assert resp.status_code == 200
        data = resp.json()
        assert "/drift" in data["endpoints"]
        assert "/schemas" in data["endpoints"]


# ── /schemas ──────────────────────────────────────────────────────────────────

class TestSchemas:
    def test_list_tables(self, client):
        resp = client.get("/schemas")
        assert resp.status_code == 200
        tables = resp.json()["tables"]
        assert "tb_cliente" in tables
        assert "tb_transacao" in tables

    def test_get_schema_not_found_table(self, client):
        resp = client.get("/schemas/tb_nonexistent")
        assert resp.status_code == 404

    def test_get_schema_s3_missing(self, client):
        with patch("api.routes.schemas.s3_client.download_json", side_effect=Exception("not found")):
            resp = client.get("/schemas/tb_cliente")
        assert resp.status_code == 404

    def test_get_schema_returns_enrichment(self, client):
        enrichment = {
            "table_name": "tb_cliente",
            "enriched_at": "2025-01-01T00:00:00",
            "columns": {
                "nr_cpf": {
                    "description": "CPF do cliente (LGPD: dado pessoal)",
                    "description_confidence": 0.95,
                    "pii": {"is_pii": True, "pii_category": "cpf"},
                }
            },
        }
        with patch("api.routes.schemas.s3_client.download_json", return_value=enrichment):
            resp = client.get("/schemas/tb_cliente")
        assert resp.status_code == 200
        data = resp.json()
        assert data["table"] == "tb_cliente"
        assert "nr_cpf" in data["columns"]


# ── /lineage ──────────────────────────────────────────────────────────────────

class TestLineage:
    def test_lineage_from_openmetadata(self, client):
        mock_om = MagicMock()
        mock_om.fqn.return_value = "governa-postgres.governa.public.tb_transacao"
        mock_om.get_downstream_entities.return_value = [
            "governa-postgres.governa.public.tb_perfil_risco"
        ]
        app.dependency_overrides[get_om_client] = lambda: mock_om
        try:
            resp = client.get("/lineage/tb_transacao")
            assert resp.status_code == 200
            data = resp.json()
            assert data["source"] == "openmetadata"
            assert len(data["downstream"]) == 1
        finally:
            app.dependency_overrides.pop(get_om_client, None)

    def test_lineage_falls_back_to_static(self, client):
        mock_om = MagicMock()
        mock_om.fqn.return_value = "governa-postgres.governa.public.tb_transacao"
        mock_om.get_downstream_entities.side_effect = Exception("OpenMetadata unavailable")
        app.dependency_overrides[get_om_client] = lambda: mock_om
        try:
            resp = client.get("/lineage/tb_transacao")
            assert resp.status_code == 200
            data = resp.json()
            assert data["source"] == "static_fallback"
            assert "tb_perfil_risco" in data["downstream"]
        finally:
            app.dependency_overrides.pop(get_om_client, None)

    def test_table_without_lineage_returns_empty(self, client):
        mock_om = MagicMock()
        mock_om.fqn.return_value = "governa-postgres.governa.public.tb_produto_fin"
        mock_om.get_downstream_entities.side_effect = Exception("unavailable")
        app.dependency_overrides[get_om_client] = lambda: mock_om
        try:
            resp = client.get("/lineage/tb_produto_fin")
            assert resp.status_code == 200
            assert resp.json()["downstream"] == []
        finally:
            app.dependency_overrides.pop(get_om_client, None)


# ── /quality ──────────────────────────────────────────────────────────────────

class TestQuality:
    def test_returns_quality_report(self, client):
        report = {
            "success_rate": 0.9,
            "passed": 9,
            "failed": 1,
            "total_rows": 500,
            "failures": [{"expectation": "not_null", "column": "ds_email", "reason": "12 nulls"}],
            "checked_at": "2025-01-01T06:00:00",
            "backend": "pandas_fallback",
        }
        with patch("api.routes.quality.s3_client.download_json", return_value=report):
            resp = client.get("/quality/tb_cliente")
        assert resp.status_code == 200
        data = resp.json()
        assert data["success_rate"] == 0.9
        assert data["failed"] == 1

    def test_missing_report_returns_404(self, client):
        with patch("api.routes.quality.s3_client.download_json", side_effect=Exception("not found")):
            with patch("api.routes.quality.s3_client.list_keys", return_value=[]):
                resp = client.get("/quality/tb_cliente")
        assert resp.status_code == 404


# ── /drift ────────────────────────────────────────────────────────────────────

class TestDrift:
    def test_returns_drift_report(self, client):
        report = {
            "table_name": "tb_transacao",
            "detected_at": "2025-01-15T02:30:00",
            "drift_count": 2,
            "drift_reports": [
                {
                    "column_name": "cd_tipo_transac",
                    "drift_type": "semantic",
                    "confidence": 0.45,
                    "requires_human_review": True,
                    "llm_assessment": "New values not covered by old description",
                    "suggested_update": "Transaction type code (PIX, TED, DOC, NEW)",
                },
                {
                    "column_name": "vl_transacao",
                    "drift_type": "distribution",
                    "confidence": 0.52,
                    "requires_human_review": False,
                    "llm_assessment": "Value range has expanded",
                    "suggested_update": None,
                },
            ],
        }
        with patch("api.routes.drift.s3_client.download_json", return_value=report):
            resp = client.get("/drift/tb_transacao")

        assert resp.status_code == 200
        data = resp.json()
        assert data["drift_count"] == 2
        assert data["requires_review_count"] == 1
        assert data["drift_reports"][0]["column_name"] == "cd_tipo_transac"

    def test_no_drift_report_returns_404(self, client):
        with patch("api.routes.drift.s3_client.download_json", side_effect=Exception("not found")):
            resp = client.get("/drift/tb_transacao")
        assert resp.status_code == 404

    def test_drift_report_empty_reports_list(self, client):
        report = {
            "table_name": "tb_cliente",
            "detected_at": "2025-01-15T02:30:00",
            "drift_count": 0,
            "drift_reports": [],
        }
        with patch("api.routes.drift.s3_client.download_json", return_value=report):
            resp = client.get("/drift/tb_cliente")

        assert resp.status_code == 200
        data = resp.json()
        assert data["drift_count"] == 0
        assert data["requires_review_count"] == 0
        assert data["drift_reports"] == []
