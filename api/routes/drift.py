from fastapi import APIRouter, Depends, HTTPException

from api.deps import get_schema_bucket
from governa import s3_client

router = APIRouter(prefix="/drift", tags=["drift"])


@router.get("/{table}")
def get_drift_report(
    table: str,
    bucket: str = Depends(get_schema_bucket),
):
    """
    Return the latest semantic drift report for a table.

    Reads from the S3 output produced by llm_enrichment DAG.
    Each entry describes a column where the stored description no longer
    matches the current data distribution.
    """
    try:
        report = s3_client.download_json(bucket, f"drift/{table}/latest.json")
    except Exception:
        raise HTTPException(
            status_code=404,
            detail=f"No drift report for '{table}'. Run llm_enrichment DAG first.",
        )

    drift_reports = report.get("drift_reports", [])
    requires_review = [r for r in drift_reports if r.get("requires_human_review")]

    return {
        "table": table,
        "detected_at": report.get("detected_at"),
        "drift_count": report.get("drift_count", len(drift_reports)),
        "requires_review_count": len(requires_review),
        "drift_reports": drift_reports,
    }
