"""
Great Expectations runner for banking tables.

Expectations are inferred from column name conventions used in Brazilian
legacy banking systems:
  id_*  — primary/foreign key, not null
  cd_*  — code/category, not null
  vl_*  — monetary value, not null, >= 0
  qt_*  — quantity, not null, >= 0
  dt_*  — date/timestamp, not null
  nr_*  — number/identifier, not null
  nm_*  — name, not null
  ds_*  — description, nullable OK
  fl_*  — boolean flag, not null, in {True, False}
  pc_*  — percentage, 0–100
"""

import logging
from dataclasses import dataclass, field
from typing import Any

import pandas as pd

try:
    import great_expectations as gx
    _GX_AVAILABLE = True
except ImportError:
    _GX_AVAILABLE = False

logger = logging.getLogger(__name__)


@dataclass
class QualityResult:
    table_name: str
    total_rows: int
    passed: int
    failed: int
    success_rate: float
    failures: list[dict] = field(default_factory=list)
    backend: str = "great_expectations"


def _infer_expectations(df: pd.DataFrame) -> list[dict[str, Any]]:
    """Build an expectation list from column name conventions."""
    specs = []
    for col in df.columns:
        prefix = col.split("_")[0] if "_" in col else col

        if prefix in ("id", "cd", "nr", "vl", "qt", "dt", "nm", "fl"):
            specs.append({"type": "not_null", "col": col})

        if prefix in ("vl", "qt"):
            specs.append({"type": "min_value", "col": col, "value": 0})

        if prefix == "fl":
            specs.append({"type": "in_set", "col": col, "set": [True, False, 0, 1]})

        if prefix == "pc":
            specs.append({"type": "between", "col": col, "min": 0, "max": 100})

        if col == "nr_cpf":
            specs.append({"type": "regex", "col": col, "pattern": r"^\d{3}\.\d{3}\.\d{3}-\d{2}$"})

        if col in ("cd_tipo_transac",):
            specs.append({"type": "in_set", "col": col, "set": ["PIX", "TED", "DOC", "DEP", "SAQ", "TAR"]})

        if col == "cd_status":
            specs.append({"type": "in_set", "col": col, "set": ["APR", "PND", "REJ", "CAN"]})

    return specs


def _run_pandas_checks(df: pd.DataFrame, specs: list[dict]) -> list[dict]:
    """Fallback checker when GX is not available."""
    failures = []
    for spec in specs:
        col = spec["col"]
        if col not in df.columns:
            failures.append({"expectation": spec["type"], "column": col, "reason": "column not found"})
            continue

        try:
            if spec["type"] == "not_null":
                null_count = int(df[col].isna().sum())
                if null_count > 0:
                    failures.append({
                        "expectation": "not_null",
                        "column": col,
                        "reason": f"{null_count} null values found",
                    })

            elif spec["type"] == "min_value":
                numeric = pd.to_numeric(df[col], errors="coerce")
                below = int((numeric < spec["value"]).sum())
                if below > 0:
                    failures.append({
                        "expectation": "min_value",
                        "column": col,
                        "reason": f"{below} values below {spec['value']}",
                    })

            elif spec["type"] == "in_set":
                invalid = df[col][~df[col].isin(spec["set"])].count()
                if invalid > 0:
                    failures.append({
                        "expectation": "in_set",
                        "column": col,
                        "reason": f"{invalid} values not in {spec['set']}",
                    })

            elif spec["type"] == "regex":
                invalid = df[col].dropna()[~df[col].dropna().str.match(spec["pattern"])].shape[0]
                if invalid > 0:
                    failures.append({
                        "expectation": "regex",
                        "column": col,
                        "reason": f"{invalid} values don't match pattern {spec['pattern']}",
                    })

            elif spec["type"] == "between":
                numeric = pd.to_numeric(df[col], errors="coerce")
                out = int(((numeric < spec["min"]) | (numeric > spec["max"])).sum())
                if out > 0:
                    failures.append({
                        "expectation": "between",
                        "column": col,
                        "reason": f"{out} values outside [{spec['min']}, {spec['max']}]",
                    })
        except Exception as exc:
            logger.warning("Check %s on %s failed with error: %s", spec["type"], col, exc)

    return failures


def _run_gx_checks(df: pd.DataFrame, specs: list[dict]) -> list[dict]:
    """Run checks via Great Expectations in-memory validator."""
    context = gx.get_context(mode="ephemeral")
    ds = context.sources.add_pandas("governa")
    asset = ds.add_dataframe_asset("batch")
    request = asset.build_batch_request(dataframe=df)
    validator = context.get_validator(batch_request=request)

    for spec in specs:
        col = spec["col"]
        if col not in df.columns:
            continue
        t = spec["type"]
        try:
            if t == "not_null":
                validator.expect_column_values_to_not_be_null(col)
            elif t == "min_value":
                validator.expect_column_values_to_be_between(col, min_value=spec["value"])
            elif t == "in_set":
                validator.expect_column_values_to_be_in_set(col, value_set=spec["set"])
            elif t == "regex":
                validator.expect_column_values_to_match_regex(col, regex=spec["pattern"])
            elif t == "between":
                validator.expect_column_values_to_be_between(col, min_value=spec["min"], max_value=spec["max"])
        except Exception as exc:
            logger.warning("GX expectation %s on %s raised: %s", t, col, exc)

    results = validator.validate()
    failures = []
    for r in results.results:
        if not r.success:
            failures.append({
                "expectation": r.expectation_config.expectation_type,
                "column": r.expectation_config.kwargs.get("column"),
                "reason": str(r.result),
            })
    return failures


def run_quality_check(df: pd.DataFrame, table_name: str) -> QualityResult:
    """
    Run quality expectations on a DataFrame.
    Uses Great Expectations when available, falls back to pandas checks.
    """
    specs = _infer_expectations(df)
    total = len(specs)

    if _GX_AVAILABLE:
        try:
            failures = _run_gx_checks(df, specs)
            backend = "great_expectations"
        except Exception as exc:
            logger.warning("GX run failed (%s), falling back to pandas checks", exc)
            failures = _run_pandas_checks(df, specs)
            backend = "pandas_fallback"
    else:
        logger.info("great_expectations not installed, using pandas fallback")
        failures = _run_pandas_checks(df, specs)
        backend = "pandas_fallback"

    passed = total - len(failures)
    success_rate = passed / total if total > 0 else 1.0

    return QualityResult(
        table_name=table_name,
        total_rows=len(df),
        passed=passed,
        failed=len(failures),
        success_rate=success_rate,
        failures=failures,
        backend=backend,
    )
