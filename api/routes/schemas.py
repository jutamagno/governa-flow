from fastapi import APIRouter, Depends, HTTPException

from api.deps import get_om_client, get_schema_bucket
from governa import s3_client
from governa.openmetadata_client import OpenMetadataClient

router = APIRouter(prefix="/schemas", tags=["schemas"])

KNOWN_TABLES = [
    "tb_cliente",
    "tb_transacao",
    "tb_produto_fin",
    "tb_perfil_risco",
    "tb_conta",
    "tb_limite_credito",
]


@router.get("")
def list_tables():
    """List all known tables."""
    return {"tables": KNOWN_TABLES}


@router.get("/{table}")
def get_schema(
    table: str,
    bucket: str = Depends(get_schema_bucket),
):
    """
    Return the latest enriched schema for a table.
    Reads from the S3 enrichment output produced by llm_enrichment DAG.
    """
    if table not in KNOWN_TABLES:
        raise HTTPException(status_code=404, detail=f"Table '{table}' not found")

    try:
        enrichment = s3_client.download_json(bucket, f"enrichment/{table}/latest.json")
    except Exception:
        raise HTTPException(
            status_code=404,
            detail=f"No enrichment found for '{table}'. Run `make seed` first.",
        )

    return {
        "table": table,
        "enriched_at": enrichment.get("enriched_at"),
        "columns": enrichment.get("columns", {}),
    }
