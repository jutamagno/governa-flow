# governa-flow

**Semantic drift detection and trust propagation in banking data pipelines,
grounded in recent LLM + knowledge graph research.**

> *LLMs should not just generate metadata. They should reason over it.*

---

## The problem

Banks produce hundreds of tables daily from legacy systems, ETL jobs, and
Kafka topics. Nobody knows what each field means or whether the data still
matches its description. Engineers waste hours answering "what does
`vlr_liq_ajst` mean?" — and metadata descriptions written six months ago
may no longer reflect what the column actually contains.

Existing tools detect *schema drift* (a field changed type). They miss
*semantic drift*: the gap that opens when transformation pipelines evolve
and descriptions no longer reflect current data.

---

## What this project implements

Three capabilities identified as open problems in recent literature:

1. **Semantic drift detection** — not just "did the schema change?" but
   "does the existing description still make sense given new sample data?"
2. **Trust signal propagation** — PII flags and quality scores propagate
   automatically downstream through the lineage graph.
3. **Observability-driven lineage** — lineage captured at runtime via
   OpenLineage events emitted by Airflow.

---

## Architecture

```
                        GOVERNA-FLOW
┌──────────────────────────────────────────────────────┐
│  Event sources                                       │
│  ┌─────────────┐  ┌──────────────┐  ┌────────────┐  │
│  │ Kafka topic │  │  PostgreSQL  │  │ S3/        │  │
│  │schema_events│  │(banking data)│  │LocalStack  │  │
│  └──────┬──────┘  └──────┬───────┘  └─────┬──────┘  │
│         └────────────────┴────────────────┘         │
│                          │                          │
│                ┌──────────▼──────────┐              │
│                │   Apache Airflow    │              │
│                │  DAG: ingest        │              │
│                │  DAG: quality       │              │
│                │  DAG: llm_enrichment│◄─────────────┼── Ollama
│                │  DAG: publish       │              │
│                └──────────┬──────────┘              │
│                           │                         │
│                ┌──────────▼──────────┐              │
│                │  LineageReasoning   │              │
│                │      Agent          │              │
│                │  SemanticDrift  [1] │              │
│                │  TrustPropagator[4] │              │
│                │  KG Reasoner   [2]  │              │
│                └──────────┬──────────┘              │
│                           │                         │
│                ┌──────────▼──────────┐              │
│                │    OpenMetadata     │              │
│                └──────────┬──────────┘              │
│         ┌─────────────────┴──────────────┐          │
│  ┌──────▼───────┐              ┌─────────▼──────┐   │
│  │  FastAPI     │              │    Grafana +   │   │
│  │  (REST API)  │              │   Prometheus   │   │
│  └──────────────┘              └────────────────┘   │
└──────────────────────────────────────────────────────┘
[1] Li et al., 2025 — CoT+multi-expert prompting for lineage
[2] Jiang et al., 2024 — autonomous KG agent architecture
[4] Euno Research, 2025 — trust signal propagation pattern
```

---

## Benchmark results

50 synthetic Brazilian banking schemas; 10 with injected semantic drift.
Full methodology in [`benchmark/README.md`](benchmark/README.md).

| Metric                           | Baseline          | Agent (heuristic) |
|----------------------------------|-------------------|-------------------|
| Precision                        | —                 | **87.5%**         |
| Recall                           | 0%                | **70.0%**         |
| F1                               | 0%                | **77.8%**         |
| Accuracy                         | 80.0%             | **92.0%**         |
| Semantic drift detected          | 0 / 10            | **7 / 10**        |
| Avg description quality score    | 1.00              | 1.00              |

The baseline cannot detect semantic drift by design — it is the industry
default of generating a description once and never re-validating it.
The agent's 77.8% F1 uses only a keyword heuristic mock; a 7B+ parameter
LLM is expected to detect the remaining 3 missed cases (format changes,
scale shifts, type coercions).

---

## Research grounding

### [1] LLM-Based Data Lineage Parsing (Li et al., 2025)
Li Z., Guo W., Gao Y., Yang D., Kang L. "A Large Language Model-Based
Approach for Data Lineage Parsing." *Electronics*, 14(9), 1762. MDPI, 2025.
https://doi.org/10.3390/electronics14091762

governa-flow adopts the **CoT + multi-expert prompting** pattern from this
paper in `governa/llm/prompts.py` for column description and drift assessment.

### [2] KG-Agent (Jiang et al., 2024)
Jiang J. et al. "KG-Agent: An Efficient Autonomous Agent Framework for
Complex Reasoning over Knowledge Graph." arXiv:2402.11163, 2024.
https://arxiv.org/abs/2402.11163

The `LineageReasoningAgent` directly adapts the KG-Agent architecture —
LLM + toolbox + knowledge memory iteration — applied to OpenMetadata as
the knowledge graph substrate.

### [3] Schema Lineage Extraction at Scale (Microsoft Research, 2025)
"Schema Lineage Extraction at Scale: Multilingual Pipelines, Composite
Evaluation, and Language-Model Benchmarks." arXiv:2508.07179, 2025.

Defines the *semantic drift* concept that `SemanticDriftDetector` operationalises.
Motivates the local Ollama approach due to enterprise privacy constraints.

### [4] Data Lineage in the Age of AI (Euno, 2025)
Salem J. "Data Lineage in the Age of AI." Euno Research, 2025.
https://euno.ai/blog/data-lineage-in-the-age-of-ai

Defines the trust propagation pattern that `TrustPropagator` implements:
PII and quality signals propagate downstream automatically through the
lineage graph.

---

## Quick start

### Minimum requirements
- Docker + Docker Compose
- 8 GB RAM (lite stack without OpenMetadata)
- 16 GB RAM (`make up-full` with OpenMetadata)

### Run the demo (no Ollama needed)

```bash
git clone <repo>
cd governa-flow

make up          # Postgres, Kafka, LocalStack, Airflow, Ollama
make seed        # synthetic PT-BR banking data + schema events
python scripts/run_demo.py   # end-to-end governance demo
```

### Run the benchmark

```bash
make benchmark
# → benchmark/results/benchmark_results.json
```

### Run tests

```bash
make test
# 84 passed, 2 skipped
```

### Start the API

```bash
make api
# http://localhost:8000/docs
```

---

## API endpoints

| Method | Path                | Description                              |
|--------|---------------------|------------------------------------------|
| GET    | `/schemas`          | List all monitored tables                |
| GET    | `/schemas/{table}`  | Enriched schema with LLM descriptions   |
| GET    | `/lineage/{table}`  | Downstream lineage graph                 |
| GET    | `/quality/{table}`  | Latest quality report                    |
| GET    | `/drift/{table}`    | Semantic drift report                    |
| GET    | `/health`           | Service health check                     |
| GET    | `/metrics`          | Prometheus metrics                       |

---

## AWS equivalence

| AWS (production) | Local substitute     |
|------------------|----------------------|
| S3               | LocalStack S3        |
| Glue Catalog     | OpenMetadata         |
| Bedrock (LLM)    | Ollama + llama3.2:3b |
| RDS PostgreSQL   | PostgreSQL (Docker)  |
| MSK (Kafka)      | Kafka + Zookeeper    |
| CloudWatch       | Grafana + Prometheus |

Migrate to AWS: replace `AWS_ENDPOINT_URL`, `OLLAMA_BASE_URL`, and
credentials. Application code (boto3, kafka-python, httpx) is unchanged.

---

## LLM model configuration

Default: `llama3.2:3b` (fast, runs on CPU).
Recommended for production-quality results: `qwen2.5:7b` or `llama3.1:8b`.

```bash
GOVERNA_LLM_MODEL=qwen2.5:7b make up
```

---

## Ports

| Service        | Port  |
|----------------|-------|
| Airflow UI     | 8080  |
| OpenMetadata   | 8585  |
| governa API    | 8000  |
| Grafana        | 3000  |
| LocalStack     | 4566  |
| Ollama         | 11434 |
| PostgreSQL     | 5432  |

---

## Known gaps and roadmap

This section documents what is explicitly unfinished, what has not been
integration-tested, and what would meaningfully extend the project.
It is kept here rather than in a separate issue tracker so that
reviewers have an honest picture of the current state.

### Test coverage gaps

| Module | Coverage | Gap |
|---|---|---|
| `governa/agent/reasoning_agent.py` | 0% | The autonomous loop, per-tool execution, `max_iterations` ceiling, and LLM failure mid-loop are untested. This module is the architectural centrepiece (KG-Agent adaptation) and should be the next test target. |
| `governa/quality.py` | 0% | Great Expectations runner and pandas fallback both need a live DataFrame from Postgres to exercise meaningfully. Covered by `make up && make seed` integration run, not by unit tests. |
| `governa/openmetadata_client.py` | 21% | HTTP integration layer. All live paths require OpenMetadata running (`make up-full`). Unit tests with `httpx` response mocking are the right approach. |

### Integration smoke test not yet run end-to-end

`python scripts/run_demo.py` passes against a mock LLM without any
infrastructure. The full chain —

```
make up → make seed → python scripts/run_demo.py --real-llm
```

— has not been verified against live Postgres, Kafka, and LocalStack.
The data generator, S3 client, and Kafka publisher are each tested in
isolation but never together against real services.

### Citations requiring verification

Two citations in this README are flagged as needing manual verification
before this repository is made public:

- **[3]** `arXiv:2508.07179` — dated August 2025, at the model knowledge
  cutoff. The DOI should be confirmed to exist and to say what this README
  claims before sharing with recruiters.
- **[4]** Euno Research, "Data Lineage in the Age of AI" — a blog post
  from a small vendor. Confirm the URL resolves and the trust propagation
  pattern described here is actually in that post.

Citations [1] (Li et al., MDPI Electronics 2025) and [2] (KG-Agent,
arXiv:2402.11163) are from before the knowledge cutoff and are verifiable.

### Next concrete tasks

1. **`git init` and push to GitHub** — the project has no version history.
   For a portfolio project this is the most visible gap.

2. **Write tests for `reasoning_agent.py`** — cover the autonomous loop,
   each tool execution path, LLM returning `None` mid-loop, and the
   `max_iterations` guard.

3. **Run `make up && make seed`** on a machine with Docker and confirm
   the data generator, Kafka publisher, and S3 client all work
   end-to-end before sharing the repo link.

4. **Verify citations [3] and [4]** — see above.

5. **Grafana provisioning config** — add
   `infra/grafana/provisioning/dashboards/governa-flow.yaml` so the
   dashboard auto-loads when Grafana starts instead of requiring a
   manual import.

6. **Benchmark with a real LLM** — run
   `python benchmark/run_benchmark.py --real-llm` with `qwen2.5:7b`
   and update the results table in this README and in
   `benchmark/README.md`. The heuristic mock baseline of 77.8% F1 is
   expected to improve meaningfully with a capable model.
