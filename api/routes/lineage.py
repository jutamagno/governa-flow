from fastapi import APIRouter, Depends, HTTPException

from api.deps import get_om_client
from governa.openmetadata_client import OpenMetadataClient

router = APIRouter(prefix="/lineage", tags=["lineage"])

# Fallback lineage map used when OpenMetadata is not running
_STATIC_LINEAGE: dict[str, list[str]] = {
    "tb_transacao":    ["tb_perfil_risco"],
    "tb_cliente":      ["tb_limite_credito"],
    "tb_perfil_risco": ["tb_limite_credito"],
}


@router.get("/{table}")
def get_lineage(
    table: str,
    depth: int = 3,
    om: OpenMetadataClient = Depends(get_om_client),
):
    """
    Return the downstream lineage graph for a table.
    Falls back to a static map when OpenMetadata is unavailable.
    """
    try:
        table_fqn = om.fqn(table)
        downstream = om.get_downstream_entities(table_fqn, depth=depth)
        if downstream is not None:
            return {
                "table": table,
                "fqn": table_fqn,
                "downstream": downstream,
                "source": "openmetadata",
            }
    except Exception:
        pass

    # Static fallback
    downstream = _STATIC_LINEAGE.get(table, [])
    return {
        "table": table,
        "fqn": f"governa-postgres.governa.public.{table}",
        "downstream": downstream,
        "source": "static_fallback",
    }
