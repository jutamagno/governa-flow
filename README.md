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

### [3] Schema Lineage Extraction at Scale (Yin et al., 2025)
Yin J., Chen Y-W., Lee M-L., Liu X. "Schema Lineage Extraction at Scale: Multilingual Pipelines, Composite
Evaluation, and Language-Model Benchmarks." arXiv:2508.07179, 2025.
https://arxiv.org/abs/2508.07179

Defines the *semantic drift* concept that `SemanticDriftDetector` operationalises.
Motivates the local Ollama approach due to enterprise privacy constraints.

### [4] Data Lineage in the Age of AI (Euno, 2025)
Salem J. "Data Lineage in the Age of AI." Euno Research, 2025.
https://euno.ai/blog/data-lineage-in-the-age-of-ai

Defines the trust propagation pattern that `TrustPropagator` implements:
PII and quality signals propagate downstream automatically through the
lineage graph.

---

## Prerequisites

- Docker + Docker Compose
- Python 3.11+
- **8 GB RAM** — lite stack (no OpenMetadata)
- **16 GB RAM** — full stack (`make up-full` with OpenMetadata + Elasticsearch)

---

## Quick start

```bash
git clone https://github.com/jutamagno/governa-flow
cd governa-flow
pip install -r requirements.txt

# Start infrastructure (Postgres, Kafka, LocalStack S3, Airflow, Ollama)
make up

# Generate synthetic PT-BR banking schemas and publish events (~30s)
make seed

# Run end-to-end governance demo (mock LLM, no GPU needed)
make demo
```

Full stack with OpenMetadata (16 GB RAM required):

```bash
make up-full   # adds MySQL + Elasticsearch + OpenMetadata
```

### Run tests

```bash
make test
# 84 passed, 2 skipped — ~15s
```

### Start the REST API

```bash
make api
# http://localhost:8000/docs
```

### Run the benchmark

```bash
make benchmark
# → benchmark/results/benchmark_results.json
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

## Project structure

```
governa-flow/
├── governa/
│   ├── agent/
│   │   ├── reasoning_agent.py   LineageReasoningAgent — LLM + toolbox loop (KG-Agent pattern)
│   │   ├── semantic_drift.py    SemanticDriftDetector — compares description vs. data sample
│   │   └── trust_propagator.py  TrustPropagator — PII + quality signals downstream
│   ├── llm/
│   │   ├── client.py            Ollama HTTP client (httpx, no SDK dependency)
│   │   ├── evaluator.py         LLM-based column description evaluator
│   │   └── prompts.py           CoT + multi-expert prompt templates [1]
│   ├── models.py                Pydantic schemas — SchemaInfo, DriftReport, QualityReport
│   ├── openmetadata_client.py   OpenMetadata REST API integration
│   ├── quality.py               Great Expectations runner + pandas fallback
│   ├── s3_client.py             boto3 S3 client (works with LocalStack)
│   └── schema_watcher.py        Kafka consumer for schema_events topic
├── api/
│   └── routes/                  FastAPI routers — schemas, lineage, quality, drift
├── dags/
│   ├── ingest_schemas.py        Airflow DAG — ingest schema events from Kafka
│   ├── quality_check.py         Airflow DAG — run quality checks on banking tables
│   ├── llm_enrichment.py        Airflow DAG — LLM description + drift detection
│   └── publish_metadata.py      Airflow DAG — publish to OpenMetadata via OpenLineage
├── data_generator/
│   └── generate_banking_data.py Synthetic PT-BR banking schemas (50 tables, injected drift)
├── benchmark/
│   ├── generate_scenarios.py    Generate 50 synthetic schemas with 10 drift scenarios
│   ├── run_benchmark.py         Baseline vs. agent comparison
│   └── results/                 benchmark_results.json, scenarios.json
├── scripts/
│   ├── run_demo.py              End-to-end demo (works with mock LLM)
│   ├── setup_localstack.py      Create S3 buckets in LocalStack
│   └── setup_openmetadata.py    Bootstrap OpenMetadata metadata entities
├── infra/
│   ├── docker-compose.yml       Full infrastructure definition
│   ├── grafana/dashboards/      Governa-flow dashboard JSON
│   ├── localstack/init-s3.sh    S3 bucket initialization
│   └── prometheus.yml           Prometheus scrape config
└── tests/                       84 unit tests (5 test files)
```

---

## Environment variables

All variables are set inside `infra/docker-compose.yml`. Override with environment variables before calling `make up`:

| Variable | Default | Description |
|---|---|---|
| `GOVERNA_LLM_MODEL` | `llama3.2:3b` | Ollama model for LLM reasoning (see [LLM model configuration](#llm-model-configuration)) |
| `OPENMETADATA_TOKEN` | `""` | OpenMetadata JWT token (only needed with `make up-full`) |
| `DATABASE_URL` | `postgresql://governa:governa@postgres:5432/governa` | App database |
| `KAFKA_BROKERS` | `kafka:9092` | Kafka bootstrap servers |
| `AWS_ENDPOINT_URL` | `http://localstack:4566` | S3 endpoint (LocalStack locally, real S3 in production) |
| `AWS_ACCESS_KEY_ID` | `test` | AWS credentials (LocalStack accepts any value) |
| `AWS_SECRET_ACCESS_KEY` | `test` | AWS credentials |
| `OPENMETADATA_HOST` | `http://openmetadata:8585` | OpenMetadata API base URL |

---

## Ports

| Service | Port | Notes |
|---|---|---|
| governa API | `8000` | REST API + Swagger UI at `/docs` |
| Airflow UI | `8080` | Credentials: `admin` / `admin` |
| OpenMetadata | `8585` | Only with `make up-full` (16 GB RAM) |
| Grafana | `3000` | Credentials: `admin` / `admin` |
| Prometheus | `9090` | Metrics scraping |
| Kafka | `9092` | Plaintext, auto-creates topics |
| LocalStack | `4566` | S3 API endpoint |
| Ollama | `11434` | LLM inference |
| PostgreSQL | `5432` | App DB (`governa:governa`) |

---

## Test coverage

84 tests pass, 2 skipped. Current coverage by module:

| Module | Coverage | Notes |
|---|---|---|
| `governa/agent/semantic_drift.py` | High | Drift detection logic fully tested |
| `governa/agent/trust_propagator.py` | High | PII propagation through lineage graph |
| `governa/llm/evaluator.py` | High | Mock LLM responses cover all paths |
| `governa/schema_watcher.py` | High | Kafka consumer with mocked producer |
| `governa/openmetadata_client.py` | 21% | HTTP integration layer; live paths require `make up-full` |
| `governa/agent/reasoning_agent.py` | 0% | Autonomous KG-Agent loop not yet unit-tested |
| `governa/quality.py` | 0% | Great Expectations runner needs live Postgres; covered by `make up && make seed` integration run |

---

## Roadmap

- [ ] **Tests for `reasoning_agent.py`** — cover the autonomous loop, per-tool execution, LLM returning `None` mid-loop, and the `max_iterations` guard; this is the architectural centrepiece and should be the next test target
- [ ] **End-to-end integration smoke test** — run `make up && make seed && python scripts/run_demo.py --real-llm` against live Postgres, Kafka, and LocalStack; the three components are tested in isolation but not together
- [ ] **Benchmark with a real LLM** — run `python benchmark/run_benchmark.py --real-llm` with `qwen2.5:7b`; the heuristic mock baseline of 77.8% F1 is expected to improve meaningfully; update results table here and in `benchmark/README.md`
- [ ] **Grafana auto-provisioning** — add `infra/grafana/provisioning/dashboards/governa-flow.yaml` so the dashboard loads automatically on `make up` instead of requiring a manual JSON import
- [ ] **`openmetadata_client.py` unit tests** — mock `httpx` responses for all REST paths; currently only 21% coverage because every live path requires OpenMetadata running
- [ ] **`git init` and push to GitHub** — the project has no version history; for a portfolio project this is the most visible gap
- [ ] **Multi-bank tenancy** — all schema events go to a single Kafka topic and a single Postgres schema; add `bank_id` partitioning to support multiple institutions without data leakage between tenants
- [ ] **Streaming drift alerts** — `SemanticDriftDetector` runs on-demand via Airflow DAG; add a continuous Kafka consumer that detects drift in real time as new sample data arrives and publishes to a `drift.alerts` topic
- [ ] **Confluent Schema Registry integration** — replace the raw Kafka JSON schema events with Avro + Confluent Schema Registry for backward-compatibility enforcement at the message level
