"""
Benchmark: baseline vs. SemanticDriftDetector agent.

Runs both pipelines against the 50 scenarios from generate_scenarios.py
and computes precision, recall, F1, and description quality metrics.

No Ollama required: uses a deterministic heuristic mock LLM by default.
Pass --real-llm to use Ollama (OLLAMA_BASE_URL must be reachable).

Usage:
    python benchmark/run_benchmark.py            # mock LLM
    python benchmark/run_benchmark.py --real-llm # Ollama
"""

import argparse
import json
import os
import re
import sys
from dataclasses import asdict, dataclass, field
from datetime import datetime

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from governa.agent.semantic_drift import SemanticDriftDetector
from governa.llm.evaluator import LLMEvaluator
from governa.models import ColumnMeta

RESULTS_DIR = os.path.join(os.path.dirname(__file__), "results")
SCENARIOS_PATH = os.path.join(RESULTS_DIR, "scenarios.json")


# ── Mock LLM ──────────────────────────────────────────────────────────────────

class HeuristicLLMClient:
    """
    Heuristic mock for reproducible benchmark runs without Ollama.
    Implements the same interface as OllamaClient.
    """

    def describe_column(self, col_name, dtype, nullable, sample_values, sibling_columns):
        prefixes = {
            "vl": "Monetary value", "cd": "Category code", "nr": "Numeric identifier",
            "dt": "Date or timestamp", "nm": "Name", "ds": "Textual description",
            "fl": "Boolean indicator", "qt": "Count or quantity", "id": "Identifier",
            "pc": "Percentage value",
        }
        prefix = col_name.split("_")[0] if "_" in col_name else col_name
        base = prefixes.get(prefix, "Data field")
        return f"{base} representing {col_name.replace('_', ' ')} in banking context."

    def assess_semantic_drift(self, col_name, previous_description, current_sample,
                              sibling_columns, days_ago):
        desc = previous_description.lower()
        samples = [str(s) for s in current_sample]
        samples_lower = [s.lower() for s in samples]
        sample_str = " ".join(samples_lower)

        signals: list[str] = []

        # Rule 1: negative value check
        if any(kw in desc for kw in ("non-negative", "always non-negative", ">= 0", "positive")):
            nums = []
            for s in samples:
                try:
                    nums.append(float(s.replace(",", "")))
                except ValueError:
                    pass
            if nums and min(nums) < 0:
                signals.append("Negative values violate stated non-negative constraint.")

        # Rule 2: explicit value set check
        mentioned_codes = re.findall(r"\b([A-Z]{2,4})\b", previous_description)
        if mentioned_codes:
            sample_codes = re.findall(r"\b([A-Z]{2,5})\b", " ".join(samples).upper())
            unexpected = [c for c in sample_codes if c not in mentioned_codes
                          and c not in ("BRL", "ISO", "CPF", "CNPJ")]
            if unexpected:
                signals.append(f"Unexpected code values: {unexpected[:3]}")

        # Rule 3: numeric range check
        range_match = re.search(r"between\s+([\d,]+)\s+and\s+([\d,]+)", desc)
        if range_match:
            try:
                low = float(range_match.group(1).replace(",", ""))
                high = float(range_match.group(2).replace(",", ""))
                nums = [float(s.replace(",", "")) for s in samples
                        if re.fullmatch(r"-?[\d.]+", s.replace(",", ""))]
                if nums and max(nums) > high * 5:
                    signals.append(f"Values exceed stated upper bound of {high} by >5x.")
            except (ValueError, AttributeError):
                pass

        # Rule 4: format change (digit-only vs. punctuated)
        if "unformatted" in desc or "digits" in desc:
            if any(re.search(r"\d\.\d{3}\.\d{3}-\d{2}", s) for s in samples):
                signals.append("Values appear formatted (punctuated) when description says unformatted.")

        # Rule 5: scale confusion (percent vs decimal)
        if re.search(r"between\s+\d+%?\s+and\s+\d+%", desc):
            nums = []
            for s in samples:
                try:
                    nums.append(float(s))
                except ValueError:
                    pass
            if nums and max(nums) < 1.0 and all(n < 1.0 for n in nums):
                signals.append("All values < 1.0, description suggests percentage scale.")

        if signals:
            return (
                {"still_valid": False, "confidence": 0.82,
                 "drift_type": "semantic",
                 "reasoning": signals[0],
                 "suggested_update": None},
                0.92,
            )
        return (
            {"still_valid": True, "confidence": 0.85,
             "drift_type": "none",
             "reasoning": "Sample values appear consistent with stored description.",
             "suggested_update": None},
            0.92,
        )

    def detect_pii(self, col_name, dtype, sample_values):
        pii_map = {
            "cpf": ["cpf"], "name": ["nm_", "nome"], "contact": ["email", "telefone"],
            "dob": ["nascimento", "birth"], "financial": ["saldo", "limite", "renda"],
        }
        for category, kws in pii_map.items():
            if any(kw in col_name.lower() for kw in kws):
                return ({"is_pii": True, "pii_category": category,
                         "lgpd_basis_required": True, "confidence": 0.95}, 0.95)
        return ({"is_pii": False, "pii_category": "none",
                 "lgpd_basis_required": False, "confidence": 0.9}, 0.9)


# ── Stub OpenMetadata client ──────────────────────────────────────────────────

class _StubOmClient:
    def __init__(self, description: str, col_name: str, table_name: str):
        self._description = description
        self._col_name = col_name
        self._table_name = table_name

    def get_table_metadata(self, _table_name):
        class _Meta:
            pass
        m = _Meta()
        m.columns = [
            ColumnMeta(
                name=self._col_name,
                dtype="varchar",
                nullable=True,
                description=self._description,
                last_validated_at=datetime(2024, 1, 1),
            )
        ]
        return m


# ── Pipelines ─────────────────────────────────────────────────────────────────

def run_baseline(scenario: dict, llm) -> dict:
    """
    Baseline: single LLM description call. No drift detection.
    """
    description = llm.describe_column(
        col_name=scenario["col_name"],
        dtype=scenario["dtype"],
        nullable=scenario["nullable"],
        sample_values=scenario["current_samples"],
        sibling_columns=[],
    )
    evaluator = LLMEvaluator()
    score = evaluator.score_description(scenario["col_name"], description)
    return {
        "drift_detected": False,  # baseline has no drift detection capability
        "description": description,
        "description_score": score.score,
    }


def run_agent(scenario: dict, llm) -> dict:
    """
    Agent: full SemanticDriftDetector pipeline with confidence scoring.
    """
    om = _StubOmClient(
        description=scenario["stored_description"],
        col_name=scenario["col_name"],
        table_name=scenario["table_name"],
    )
    detector = SemanticDriftDetector(llm_client=llm, om_client=om, drift_threshold=0.6)
    reports = detector.assess(
        table_name=scenario["table_name"],
        fresh_samples={scenario["col_name"]: scenario["current_samples"]},
    )
    evaluator = LLMEvaluator()
    desc_score = evaluator.score_description(
        scenario["col_name"], scenario["stored_description"]
    )
    return {
        "drift_detected": len(reports) > 0,
        "drift_reports": [
            {"drift_type": r.drift_type.value, "confidence": r.confidence,
             "requires_human_review": r.requires_human_review}
            for r in reports
        ],
        "description_score": desc_score.score,
    }


# ── Metrics ───────────────────────────────────────────────────────────────────

@dataclass
class Metrics:
    tp: int = 0
    fp: int = 0
    tn: int = 0
    fn: int = 0

    @property
    def precision(self) -> float:
        return self.tp / (self.tp + self.fp) if (self.tp + self.fp) > 0 else 0.0

    @property
    def recall(self) -> float:
        return self.tp / (self.tp + self.fn) if (self.tp + self.fn) > 0 else 0.0

    @property
    def f1(self) -> float:
        p, r = self.precision, self.recall
        return 2 * p * r / (p + r) if (p + r) > 0 else 0.0

    @property
    def accuracy(self) -> float:
        total = self.tp + self.fp + self.tn + self.fn
        return (self.tp + self.tn) / total if total > 0 else 0.0


def compute_metrics(results: list[dict]) -> Metrics:
    m = Metrics()
    for r in results:
        detected = r["result"]["drift_detected"]
        expected = r["scenario"]["expected_drift"]
        if detected and expected:
            m.tp += 1
        elif detected and not expected:
            m.fp += 1
        elif not detected and not expected:
            m.tn += 1
        else:
            m.fn += 1
    return m


# ── Main ──────────────────────────────────────────────────────────────────────

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--real-llm", action="store_true")
    args = parser.parse_args()

    # Load or generate scenarios
    if not os.path.exists(SCENARIOS_PATH):
        print("Scenarios not found — generating...")
        import importlib.util
        spec = importlib.util.spec_from_file_location(
            "generate_scenarios",
            os.path.join(os.path.dirname(__file__), "generate_scenarios.py"),
        )
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
        mod.main()

    with open(SCENARIOS_PATH) as f:
        data = json.load(f)
    scenarios = data["scenarios"]
    print(f"Loaded {len(scenarios)} scenarios ({data['drift_count']} drift, {data['stable_count']} stable)")

    if args.real_llm:
        from governa.llm.client import OllamaClient
        llm = OllamaClient()
        llm_label = f"ollama:{llm.model}"
        print(f"Using real LLM: {llm_label}")
    else:
        llm = HeuristicLLMClient()
        llm_label = "heuristic_mock"
        print("Using heuristic mock LLM")

    # Run both pipelines
    baseline_results, agent_results = [], []
    for i, s in enumerate(scenarios):
        baseline_results.append({"scenario": s, "result": run_baseline(s, llm)})
        agent_results.append({"scenario": s, "result": run_agent(s, llm)})
        if (i + 1) % 10 == 0:
            print(f"  Processed {i + 1}/{len(scenarios)} scenarios...")

    baseline_m = compute_metrics(baseline_results)
    agent_m = compute_metrics(agent_results)

    avg_baseline_desc = sum(r["result"]["description_score"] for r in baseline_results) / len(baseline_results)
    avg_agent_desc = sum(r["result"]["description_score"] for r in agent_results) / len(agent_results)

    human_review_count = sum(
        1 for r in agent_results
        for rep in r["result"].get("drift_reports", [])
        if rep.get("requires_human_review")
    )

    output = {
        "run_at": datetime.now().isoformat(),
        "llm": llm_label,
        "scenarios": {"total": len(scenarios), "drift": data["drift_count"], "stable": data["stable_count"]},
        "baseline": {
            "tp": baseline_m.tp, "fp": baseline_m.fp, "tn": baseline_m.tn, "fn": baseline_m.fn,
            "precision": round(baseline_m.precision, 3),
            "recall": round(baseline_m.recall, 3),
            "f1": round(baseline_m.f1, 3),
            "accuracy": round(baseline_m.accuracy, 3),
            "avg_description_score": round(avg_baseline_desc, 3),
            "semantic_drift_detected_pct": 0.0,
        },
        "agent": {
            "tp": agent_m.tp, "fp": agent_m.fp, "tn": agent_m.tn, "fn": agent_m.fn,
            "precision": round(agent_m.precision, 3),
            "recall": round(agent_m.recall, 3),
            "f1": round(agent_m.f1, 3),
            "accuracy": round(agent_m.accuracy, 3),
            "avg_description_score": round(avg_agent_desc, 3),
            "semantic_drift_detected_pct": round(agent_m.tp / data["drift_count"] * 100, 1),
            "columns_flagged_for_review": human_review_count,
        },
    }

    path = os.path.join(RESULTS_DIR, "benchmark_results.json")
    with open(path, "w") as f:
        json.dump(output, f, indent=2)

    # Print summary table
    print("\n" + "=" * 62)
    print(f"  {'Metric':<35} {'Baseline':>10}  {'Agent':>10}")
    print("=" * 62)
    metrics_rows = [
        ("Precision",              f"{baseline_m.precision:.1%}", f"{agent_m.precision:.1%}"),
        ("Recall",                 f"{baseline_m.recall:.1%}",    f"{agent_m.recall:.1%}"),
        ("F1",                     f"{baseline_m.f1:.1%}",        f"{agent_m.f1:.1%}"),
        ("Accuracy",               f"{baseline_m.accuracy:.1%}",  f"{agent_m.accuracy:.1%}"),
        ("Semantic drift detected",f"0 / {data['drift_count']}",  f"{agent_m.tp} / {data['drift_count']}"),
        ("Avg description score",  f"{avg_baseline_desc:.2f}",    f"{avg_agent_desc:.2f}"),
        ("Columns flagged (review)","-",                           str(human_review_count)),
    ]
    for label, base_val, agent_val in metrics_rows:
        print(f"  {label:<35} {base_val:>10}  {agent_val:>10}")
    print("=" * 62)
    print(f"\nResults → {path}")


if __name__ == "__main__":
    main()
