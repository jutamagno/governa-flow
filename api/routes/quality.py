from fastapi import APIRouter, Depends, HTTPException

from api.deps import get_samples_bucket
from governa import s3_client

router = APIRouter(prefix="/quality", tags=["quality"])


@router.get("/{table}")
def get_quality_report(
    table: str,
    bucket: str = Depends(get_samples_bucket),
):
    """
    Return the latest quality report for a table.
    Reads from the S3 output produced by quality_check DAG.
    """
    try:
        report = s3_client.download_json(bucket, f"quality/{table}/latest.json")
    except Exception:
        # Try any available report (may be under a timestamp path)
        keys = s3_client.list_keys(bucket, prefix=f"quality/{table}/")
        if not keys:
            raise HTTPException(
                status_code=404,
                detail=f"No quality report for '{table}'. Run quality_check DAG first.",
            )
        report = s3_client.download_json(bucket, keys[-1])

    return {
        "table": table,
        "success_rate": report.get("success_rate"),
        "passed": report.get("passed"),
        "failed": report.get("failed"),
        "total_rows": report.get("total_rows"),
        "failures": report.get("failures", []),
        "checked_at": report.get("checked_at"),
        "backend": report.get("backend"),
    }
