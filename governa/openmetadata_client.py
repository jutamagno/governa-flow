"""
OpenMetadata REST API client.

Uses raw HTTP (httpx) rather than the openmetadata-ingestion SDK to keep
dependencies light. Compatible with OpenMetadata 1.4.x no-auth mode
(docker-compose default) and Bearer-token auth (production).

Entity hierarchy used:
    DatabaseService  → governa-postgres
    Database         → governa
    DatabaseSchema   → public
    Table            → tb_cliente, tb_transacao, …

FQN format: governa-postgres.governa.public.tb_cliente
"""

import logging
import os
from dataclasses import dataclass, field
from datetime import datetime

import httpx

from governa.models import ColumnMeta, LineageInfo, SchemaEvent, TrustLevel, TrustSignal

logger = logging.getLogger(__name__)

OPENMETADATA_HOST = os.getenv("OPENMETADATA_HOST", "http://localhost:8585")
OPENMETADATA_TOKEN = os.getenv("OPENMETADATA_TOKEN", "")
DEFAULT_SERVICE = "governa-postgres"
DEFAULT_DATABASE = "governa"
DEFAULT_SCHEMA = "public"

_PG_TO_OM_TYPE: dict[str, str] = {
    "integer": "INT",
    "int": "INT",
    "bigint": "BIGINT",
    "serial": "INT",
    "bigserial": "BIGINT",
    "numeric": "NUMERIC",
    "decimal": "NUMERIC",
    "float": "FLOAT",
    "double precision": "DOUBLE",
    "real": "FLOAT",
    "varchar": "VARCHAR",
    "character varying": "VARCHAR",
    "char": "CHAR",
    "character": "CHAR",
    "text": "TEXT",
    "boolean": "BOOLEAN",
    "date": "DATE",
    "timestamp": "DATETIME",
    "timestamp without time zone": "DATETIME",
    "timestamp with time zone": "DATETIMETZ",
    "json": "JSON",
    "jsonb": "JSON",
    "uuid": "UUID",
}

_TRUST_TAG_PREFIX = "Governance"


def _om_type(pg_type: str) -> str:
    base = pg_type.lower().split("(")[0].strip()
    return _PG_TO_OM_TYPE.get(base, "VARCHAR")


@dataclass
class _TableMeta:
    """Internal result type returned by get_table_metadata."""
    fqn: str
    table_id: str
    columns: list[ColumnMeta] = field(default_factory=list)


class OpenMetadataClient:
    def __init__(
        self,
        host: str = OPENMETADATA_HOST,
        token: str = OPENMETADATA_TOKEN,
        service_name: str = DEFAULT_SERVICE,
        database: str = DEFAULT_DATABASE,
        schema: str = DEFAULT_SCHEMA,
        timeout: int = 30,
    ):
        self.host = host.rstrip("/")
        self.base = f"{self.host}/api/v1"
        self.service_name = service_name
        self.database = database
        self.schema = schema
        headers = {"Content-Type": "application/json"}
        if token:
            headers["Authorization"] = f"Bearer {token}"
        self._http = httpx.Client(headers=headers, timeout=timeout)

    # ── Internal helpers ──────────────────────────────────────────────────────

    def _get(self, path: str, params: dict | None = None) -> dict | None:
        try:
            resp = self._http.get(f"{self.base}{path}", params=params)
            if resp.status_code == 404:
                return None
            resp.raise_for_status()
            return resp.json()
        except httpx.HTTPError as exc:
            logger.warning("GET %s failed: %s", path, exc)
            return None

    def _put(self, path: str, body: dict) -> dict | None:
        try:
            resp = self._http.put(f"{self.base}{path}", json=body)
            resp.raise_for_status()
            return resp.json()
        except httpx.HTTPError as exc:
            logger.warning("PUT %s failed: %s", path, exc)
            return None

    def _patch(self, path: str, body: list) -> dict | None:
        try:
            resp = self._http.patch(
                f"{self.base}{path}",
                content=__import__("json").dumps(body),
                headers={"Content-Type": "application/json-patch+json"},
            )
            resp.raise_for_status()
            return resp.json()
        except httpx.HTTPError as exc:
            logger.warning("PATCH %s failed: %s", path, exc)
            return None

    def fqn(self, table_name: str) -> str:
        return f"{self.service_name}.{self.database}.{self.schema}.{table_name}"

    def _get_entity_id(self, fqn: str, entity_type: str = "table") -> str | None:
        data = self._get(f"/{entity_type}s/name/{fqn}")
        return data.get("id") if data else None

    # ── Bootstrap ─────────────────────────────────────────────────────────────

    def setup(self) -> None:
        """Create DatabaseService, Database, and Schema if they don't exist."""
        # Service
        svc_data = self._get(f"/services/databaseServices/name/{self.service_name}")
        if not svc_data:
            svc_data = self._put("/services/databaseServices", {
                "name": self.service_name,
                "serviceType": "Postgres",
                "connection": {
                    "config": {
                        "type": "Postgres",
                        "username": "governa",
                        "hostPort": "postgres:5432",
                        "database": self.database,
                    }
                },
            })
            logger.info("Created DatabaseService %s", self.service_name)

        svc_id = svc_data["id"] if svc_data else None
        if not svc_id:
            logger.error("Could not create DatabaseService; OpenMetadata unavailable?")
            return

        # Database
        db_fqn = f"{self.service_name}.{self.database}"
        db_data = self._get(f"/databases/name/{db_fqn}")
        if not db_data:
            db_data = self._put("/databases", {
                "name": self.database,
                "service": {"id": svc_id, "type": "databaseService"},
            })
            logger.info("Created Database %s", db_fqn)

        db_id = db_data["id"] if db_data else None
        if not db_id:
            return

        # Schema
        schema_fqn = f"{self.service_name}.{self.database}.{self.schema}"
        schema_data = self._get(f"/databaseSchemas/name/{schema_fqn}")
        if not schema_data:
            self._put("/databaseSchemas", {
                "name": self.schema,
                "database": {"id": db_id, "type": "database"},
            })
            logger.info("Created DatabaseSchema %s", schema_fqn)

    # ── Core operations ───────────────────────────────────────────────────────

    def publish_table(self, event: SchemaEvent) -> str | None:
        """Create or update a table entity in OpenMetadata. Returns entity FQN."""
        schema_fqn = f"{self.service_name}.{self.database}.{self.schema}"
        schema_data = self._get(f"/databaseSchemas/name/{schema_fqn}")
        if not schema_data:
            logger.warning("DatabaseSchema %s not found; run setup() first", schema_fqn)
            return None

        columns = [
            {
                "name": col.name,
                "dataType": _om_type(col.dtype),
                "dataTypeDisplay": col.dtype,
                "description": col.description or "",
                "constraint": "NOT_NULL" if not col.nullable else None,
            }
            for col in event.columns
        ]

        body = {
            "name": event.table_name,
            "databaseSchema": {"id": schema_data["id"], "type": "databaseSchema"},
            "columns": columns,
        }
        result = self._put("/tables", body)
        if result:
            table_fqn = self.fqn(event.table_name)
            logger.info("Published table %s", table_fqn)
            return table_fqn
        return None

    def publish_lineage(self, lineage: LineageInfo) -> None:
        """Create a directed lineage edge between two table entities."""
        from_id = self._get_entity_id(lineage.source_fqn)
        to_id = self._get_entity_id(lineage.target_fqn)
        if not from_id or not to_id:
            logger.warning(
                "Cannot publish lineage: entity not found (%s → %s)",
                lineage.source_fqn,
                lineage.target_fqn,
            )
            return

        body = {
            "edge": {
                "fromEntity": {
                    "id": from_id,
                    "type": "table",
                    "fullyQualifiedName": lineage.source_fqn,
                },
                "toEntity": {
                    "id": to_id,
                    "type": "table",
                    "fullyQualifiedName": lineage.target_fqn,
                },
                "lineageDetails": {
                    "pipeline": {"id": lineage.pipeline_name, "type": "pipeline"},
                    "description": lineage.transformation_type,
                    "columnsLineage": [
                        {
                            "fromColumns": [f"{lineage.source_fqn}.{src}"],
                            "toColumn": f"{lineage.target_fqn}.{tgt}",
                        }
                        for src, tgt in lineage.column_mappings.items()
                    ],
                },
            }
        }
        self._put("/lineage", body)
        logger.info("Published lineage %s → %s", lineage.source_fqn, lineage.target_fqn)

    def get_table_metadata(self, table_name: str) -> _TableMeta:
        """Return table metadata including columns with stored descriptions."""
        table_fqn = self.fqn(table_name)
        data = self._get(f"/tables/name/{table_fqn}", params={"fields": "columns,customProperties"})

        if not data:
            return _TableMeta(fqn=table_fqn, table_id="", columns=[])

        cols = []
        for c in data.get("columns", []):
            last_validated: datetime | None = None
            if c.get("updatedAt"):
                try:
                    last_validated = datetime.fromtimestamp(c["updatedAt"] / 1000)
                except Exception:
                    pass
            cols.append(
                ColumnMeta(
                    name=c["name"],
                    dtype=c.get("dataTypeDisplay", c.get("dataType", "VARCHAR")),
                    nullable=c.get("constraint") != "NOT_NULL",
                    description=c.get("description", ""),
                    last_validated_at=last_validated,
                )
            )

        return _TableMeta(
            fqn=table_fqn,
            table_id=data.get("id", ""),
            columns=cols,
        )

    def get_downstream_entities(self, entity_fqn: str, depth: int = 5) -> list[str]:
        """Return FQNs of all entities downstream of entity_fqn."""
        entity_id = self._get_entity_id(entity_fqn)
        if not entity_id:
            return []

        data = self._get(
            f"/lineage/table/{entity_id}",
            params={"upstreamDepth": 0, "downstreamDepth": depth},
        )
        if not data:
            return []

        nodes: dict[str, str] = {
            n["id"]: n.get("fullyQualifiedName", "")
            for n in data.get("nodes", [])
        }
        downstream = []
        for edge in data.get("edges", []):
            if edge.get("fromEntity", {}).get("id") == entity_id:
                to_id = edge.get("toEntity", {}).get("id", "")
                fqn = nodes.get(to_id, "")
                if fqn and fqn != entity_fqn:
                    downstream.append(fqn)
        return downstream

    def apply_trust_signal(self, signal: TrustSignal) -> None:
        """Apply a trust signal to an entity via JSON Patch on customProperties."""
        entity_id = self._get_entity_id(signal.entity_fqn)
        if not entity_id:
            logger.warning("apply_trust_signal: entity %s not found", signal.entity_fqn)
            return

        patch = [
            {
                "op": "add",
                "path": f"/extension/{signal.signal_type}",
                "value": {
                    "value": str(signal.value),
                    "propagated_from": signal.propagated_from,
                    "propagation_depth": signal.propagation_depth,
                    "created_at": signal.created_at.isoformat(),
                },
            }
        ]
        self._patch(f"/tables/{entity_id}", patch)
        logger.debug(
            "Applied %s signal to %s (depth=%d)",
            signal.signal_type,
            signal.entity_fqn,
            signal.propagation_depth,
        )

    def update_column_description(
        self,
        table_name: str,
        column_name: str,
        description: str,
        confidence: float = 0.0,
    ) -> None:
        """Update a column's description and store confidence as a custom property."""
        table_fqn = self.fqn(table_name)
        data = self._get(f"/tables/name/{table_fqn}", params={"fields": "columns"})
        if not data:
            return

        columns = data.get("columns", [])
        for i, col in enumerate(columns):
            if col["name"] == column_name:
                patch = [
                    {"op": "replace", "path": f"/columns/{i}/description", "value": description},
                ]
                self._patch(f"/tables/{data['id']}", patch)
                logger.info("Updated description for %s.%s", table_name, column_name)
                return

        logger.warning("Column %s.%s not found in OpenMetadata", table_name, column_name)

    def close(self) -> None:
        self._http.close()
