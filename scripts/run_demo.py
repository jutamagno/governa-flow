"""
End-to-end demo of the governa-flow governance pipeline.

Runs without Ollama by using a deterministic mock LLM that simulates
real model responses. Pass --real-llm to use Ollama.

Usage:
    python scripts/run_demo.py            # mock LLM (no Ollama needed)
    python scripts/run_demo.py --real-llm # uses OLLAMA_BASE_URL
"""

import argparse
import json
import os
import sys
from datetime import datetime

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from governa.agent.semantic_drift import SemanticDriftDetector
from governa.agent.trust_propagator import TrustPropagator
from governa.models import ColumnMeta, DriftType, TrustLevel, TrustSignal


# ── Mock infrastructure ───────────────────────────────────────────────────────

class DemoLLMClient:
    """Deterministic mock that simulates well-calibrated LLM responses."""

    def describe_column(self, col_name, dtype, nullable, sample_values, sibling_columns):
        prefixes = {
            "vl": "Monetary value", "cd": "Category code", "nr": "Numeric identifier",
            "dt": "Date/timestamp", "nm": "Name", "ds": "Description",
            "fl": "Boolean flag", "qt": "Quantity", "id": "Primary/foreign key",
        }
        prefix = col_name.split("_")[0] if "_" in col_name else col_name
        base = prefixes.get(prefix, "Data field")
        return f"{base} for {col_name.replace('_', ' ')} ({dtype})"

    def assess_semantic_drift(self, col_name, previous_description, current_sample,
                              sibling_columns, days_ago):
        desc_lower = previous_description.lower()
        samples = [str(s) for s in current_sample]
        samples_lower = [s.lower() for s in samples]

        # Negative value check
        if any(kw in desc_lower for kw in ("positive", "non-negative", ">= 0", "≥ 0")):
            try:
                nums = [float(s) for s in samples if s.replace("-", "").replace(".", "").isdigit()]
                if nums and min(nums) < 0:
                    return ({"still_valid": False, "confidence": 0.88,
                             "drift_type": "semantic",
                             "reasoning": "Negative values contradict 'non-negative' constraint",
                             "suggested_update": f"Value of {col_name} (can be negative)"}, 0.95)
            except Exception:
                pass

        # Value-set mismatch: description mentions specific codes
        for val in samples_lower[:5]:
            if len(val) <= 4 and val.isupper():  # looks like a code
                if val not in desc_lower:
                    return ({"still_valid": False, "confidence": 0.79,
                             "drift_type": "semantic",
                             "reasoning": f"Value '{val.upper()}' not mentioned in description",
                             "suggested_update": None}, 0.9)

        # Range check: description says "between X and Y"
        import re
        range_match = re.search(r"between\s+([\d,]+)\s+and\s+([\d,]+)", desc_lower)
        if range_match:
            try:
                low = float(range_match.group(1).replace(",", ""))
                high = float(range_match.group(2).replace(",", ""))
                nums = [float(s.replace(",", "")) for s in samples
                        if s.replace(",", "").replace(".", "").lstrip("-").isdigit()]
                if nums and (max(nums) > high * 5 or min(nums) < low):
                    return ({"still_valid": False, "confidence": 0.84,
                             "drift_type": "distribution",
                             "reasoning": f"Values exceed stated range [{low}, {high}]",
                             "suggested_update": None}, 0.95)
            except Exception:
                pass

        return ({"still_valid": True, "confidence": 0.87,
                 "drift_type": "none",
                 "reasoning": "Sample values appear consistent with description",
                 "suggested_update": None}, 0.95)

    def detect_pii(self, col_name, dtype, sample_values):
        pii_signals = {
            "cpf": ["cpf", "nr_cpf"], "name": ["nm_", "nome", "name"],
            "contact": ["email", "telefone", "phone"], "dob": ["nascimento", "birth"],
            "financial": ["saldo", "limite", "renda", "salary"],
        }
        for category, keywords in pii_signals.items():
            if any(kw in col_name.lower() for kw in keywords):
                return ({"is_pii": True, "pii_category": category,
                         "lgpd_basis_required": True, "confidence": 0.95}, 0.95)
        return ({"is_pii": False, "pii_category": "none",
                 "lgpd_basis_required": False, "confidence": 0.90}, 0.95)


class DemoOmClient:
    """In-memory OpenMetadata stub for the demo."""

    def __init__(self, tables: dict[str, list[ColumnMeta]]):
        self._tables = tables
        self._signals: list[TrustSignal] = []
        self._descriptions: dict[tuple[str, str], str] = {}

    def fqn(self, table_name: str) -> str:
        return f"governa-postgres.governa.public.{table_name}"

    def get_table_metadata(self, table_name: str):
        class _Meta:
            pass
        m = _Meta()
        m.columns = self._tables.get(table_name, [])
        return m

    def get_downstream_entities(self, fqn: str) -> list[str]:
        lineage = {
            self.fqn("tb_transacao"):    [self.fqn("tb_perfil_risco")],
            self.fqn("tb_cliente"):      [self.fqn("tb_limite_credito")],
            self.fqn("tb_perfil_risco"): [self.fqn("tb_limite_credito")],
        }
        return lineage.get(fqn, [])

    def apply_trust_signal(self, signal: TrustSignal) -> None:
        self._signals.append(signal)

    def update_column_description(self, table_name, col_name, description, confidence=0.0):
        self._descriptions[(table_name, col_name)] = description


# ── Demo scenarios ────────────────────────────────────────────────────────────

def build_demo_tables() -> dict[str, list[ColumnMeta]]:
    """Build demo tables with a mix of clean and drifted columns."""
    now = datetime.now()
    return {
        "tb_transacao": [
            ColumnMeta("id_transacao",    "integer",  False, "Unique transaction identifier"),
            ColumnMeta("id_cliente",      "integer",  False, "Customer foreign key"),
            ColumnMeta("vl_transacao",    "numeric",  False,
                       "Transaction amount in BRL, between 1 and 500",
                       sample_values=["45000.00", "120000.50", "300000.00", "78000.25"],
                       last_validated_at=datetime(2024, 6, 1)),
            ColumnMeta("cd_tipo_transac", "char(3)",  False,
                       "Transfer type: TED or DOC",
                       sample_values=["PIX", "PIX", "TED", "PIX", "DOC"],
                       last_validated_at=datetime(2024, 6, 1)),
            ColumnMeta("cd_status",       "char(3)",  False,
                       "Processing status: APR, PND, or REJ",
                       sample_values=["APR", "APR", "PND", "REJ"],
                       last_validated_at=now),
        ],
        "tb_cliente": [
            ColumnMeta("id_cliente",   "integer",      False, "Unique customer identifier"),
            ColumnMeta("nm_cliente",   "varchar(120)", False, "Full legal name of the customer"),
            ColumnMeta("nr_cpf",       "varchar(14)",  False,
                       "Brazilian tax ID (CPF), always non-null",
                       sample_values=["123.456.789-00", "987.654.321-01"],
                       pii_detected=True, pii_type="cpf"),
            ColumnMeta("vl_saldo",     "numeric",      False,
                       "Account balance, always non-negative",
                       sample_values=["-500.00", "-1200.00", "300.00", "-75.50"],
                       last_validated_at=datetime(2024, 9, 1)),
        ],
    }


def _section(title: str) -> None:
    print(f"\n{'─' * 60}")
    print(f"  {title}")
    print('─' * 60)


# ── Main demo ─────────────────────────────────────────────────────────────────

def run_demo(use_real_llm: bool = False) -> None:
    print("\n╔══════════════════════════════════════════╗")
    print("║         governa-flow · demo run          ║")
    print("╚══════════════════════════════════════════╝")

    if use_real_llm:
        from governa.llm.client import OllamaClient
        llm = OllamaClient()
        print(f"\nUsing real Ollama LLM: {llm.model}")
    else:
        llm = DemoLLMClient()
        print("\nUsing demo mock LLM (pass --real-llm for Ollama)")

    tables = build_demo_tables()
    om = DemoOmClient(tables)

    # ── Step 1: Show tables ───────────────────────────────────────────────────
    _section("1. Tables under governance")
    for table_name, cols in tables.items():
        described = sum(1 for c in cols if c.description)
        pii_cols = [c.name for c in cols if c.pii_detected]
        print(f"  {table_name:30s}  {len(cols)} cols  "
              f"{described} described  PII: {pii_cols or 'none'}")

    # ── Step 2: Semantic drift detection ─────────────────────────────────────
    _section("2. Semantic drift detection")
    detector = SemanticDriftDetector(llm_client=llm, om_client=om, drift_threshold=0.6)
    all_reports = []

    for table_name, cols in tables.items():
        fresh_samples = {c.name: c.sample_values for c in cols if c.sample_values}
        reports = detector.assess(table_name, fresh_samples)
        all_reports.extend(reports)
        status = f"⚠  {len(reports)} drift(s)" if reports else "✓  clean"
        print(f"  {table_name:30s}  {status}")
        for r in reports:
            review_flag = " [NEEDS REVIEW]" if r.requires_human_review else ""
            print(f"    └─ {r.column_name}: {r.drift_type.value} drift "
                  f"(conf={r.confidence:.2f}){review_flag}")
            print(f"       {r.llm_assessment}")
            if r.suggested_update:
                print(f"       → Suggested: {r.suggested_update}")

    # ── Step 3: PII trust propagation ────────────────────────────────────────
    _section("3. PII trust signal propagation")
    propagator = TrustPropagator(om_client=om)
    pii_cols = [c for cols in tables.values() for c in cols if c.pii_detected]

    total_propagated = 0
    for col in pii_cols:
        table_name = next(t for t, cols in tables.items() if col in cols)
        table_fqn = om.fqn(table_name)
        signal = TrustSignal(
            entity_fqn=table_fqn,
            signal_type="pii",
            value=col.pii_type or "unknown",
            propagated_from=None,
            propagation_depth=0,
            created_at=datetime.now(),
        )
        propagated = propagator.propagate(table_fqn, signal)
        total_propagated += len(propagated)
        if propagated:
            targets = [s.entity_fqn.split(".")[-1] for s in propagated]
            print(f"  {col.name} ({col.pii_type}) → propagated to: {targets}")

    # ── Step 4: Summary ───────────────────────────────────────────────────────
    _section("4. Summary")
    print(f"  Tables checked:          {len(tables)}")
    print(f"  Drift reports:           {len(all_reports)}")
    print(f"  Requiring human review:  {sum(1 for r in all_reports if r.requires_human_review)}")
    print(f"  Trust signals propagated:{total_propagated}")
    print(f"  PII columns protected:   {len(pii_cols)}")
    print()
    print("  To see full drift reports: GET http://localhost:8000/drift/tb_transacao")
    print("  API docs:                  http://localhost:8000/docs")
    print()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--real-llm", action="store_true")
    args = parser.parse_args()
    run_demo(use_real_llm=args.real_llm)
