# Benchmark Methodology

## Setup

50 synthetic banking schemas modelled on Brazilian legacy naming conventions
(`vlr_liq_ajst`, `cd_prod_fin`, etc.).

| Split   | Count | Description |
|---------|-------|-------------|
| Stable  | 40    | Stored description accurately reflects current samples |
| Drift   | 10    | Description written at T0; samples represent T1 state |

## Drift scenarios

| ID       | Column             | Drift type   | Mechanism |
|----------|--------------------|--------------|-----------|
| drift_01 | cd_status          | semantic     | New status codes after system migration |
| drift_02 | vl_transacao       | distribution | Corporate accounts raised magnitudes 100x |
| drift_03 | cd_tipo_transac    | semantic     | PIX payment rail added post-2020 |
| drift_04 | nr_cpf             | semantic     | ETL changed CPF from raw digits to formatted |
| drift_05 | dt_abertura        | semantic     | Upstream changed dates to UNIX timestamps |
| drift_06 | cd_agencia         | semantic     | Branch codes extended from 4 to 5 digits |
| drift_07 | vl_taxa_jrs        | distribution | Rate changed from percentage to decimal |
| drift_08 | cd_modalidade      | semantic     | Column repurposed for variable-income products |
| drift_09 | cd_score_risco     | semantic     | Risk model v2 uses text labels instead of letters |
| drift_10 | vl_saldo           | semantic     | Overdraft enabled; balance can now be negative |

## Pipelines compared

**Baseline** — single LLM description call per column; no drift detection
capability. Represents the industry default: generate-and-forget metadata.

**Agent** — `SemanticDriftDetector` with:
- `SEMANTIC_DRIFT_ASSESSMENT` CoT prompt (Li et al., 2025)
- `LLMEvaluator` structural validation + confidence blending
- Geometric-mean confidence (LLM self-reported × structural score)
- Human-review flagging for confidence < 0.4

## Results (heuristic mock LLM)

| Metric                          | Baseline  | Agent     |
|---------------------------------|-----------|-----------|
| Precision                       | —         | 87.5%     |
| Recall                          | 0%        | 70.0%     |
| F1                              | 0%        | 77.8%     |
| Accuracy                        | 80.0%     | 92.0%     |
| Semantic drift detected         | 0 / 10    | 7 / 10    |
| Avg description quality score   | 1.00      | 1.00      |
| Columns flagged for human review | —        | 0         |

Missed drift cases (3 / 10): `drift_04` (CPF format), `drift_05`
(UNIX timestamps), `drift_07` (percentage → decimal scale). These require
domain knowledge beyond keyword matching; a 10B+ parameter LLM is expected
to close this gap.

## Reproducing

```bash
python benchmark/generate_scenarios.py   # regenerate 50 schemas
python benchmark/run_benchmark.py        # heuristic mock
python benchmark/run_benchmark.py --real-llm  # Ollama (llama3.2:3b or better)
```

Results are written to `benchmark/results/benchmark_results.json`.
