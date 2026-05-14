"""
Generate 50 synthetic banking schemas for the benchmark.

Output: benchmark/results/scenarios.json

Structure:
  - 40 stable scenarios (description accurately reflects samples)
  - 10 drift scenarios (description is stale; samples changed)

Ground-truth label per scenario: expected_drift (bool).
Drift type: one of "semantic" | "distribution".
"""

import json
import os
import random
import sys
from dataclasses import asdict, dataclass, field

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

SEED = 42
random.seed(SEED)

RESULTS_DIR = os.path.join(os.path.dirname(__file__), "results")
os.makedirs(RESULTS_DIR, exist_ok=True)


@dataclass
class ColumnScenario:
    scenario_id: str
    table_name: str
    col_name: str
    dtype: str
    nullable: bool
    # Description that was written at time T0
    stored_description: str
    # Sample values from time T1 (current state)
    current_samples: list[str]
    # Ground truth
    expected_drift: bool
    expected_drift_type: str  # "none" | "semantic" | "distribution"
    drift_explanation: str = ""


# ── Drift scenarios (10) ──────────────────────────────────────────────────────

DRIFT_SCENARIOS: list[ColumnScenario] = [
    ColumnScenario(
        "drift_01", "tb_transacao", "cd_status", "char(3)", False,
        "Processing status code: APR (approved), PND (pending), or REJ (rejected).",
        ["NEW", "EXP", "ARQ", "NEW", "EXP"],
        True, "semantic",
        "New status codes introduced after system migration; description not updated.",
    ),
    ColumnScenario(
        "drift_02", "tb_transacao", "vl_transacao", "numeric", False,
        "Transaction value in BRL, typically between 1 and 500.",
        ["45000.00", "120000.50", "300000.00", "78000.25", "210000.00"],
        True, "distribution",
        "Corporate account onboarding increased transaction magnitudes by 100x.",
    ),
    ColumnScenario(
        "drift_03", "tb_transacao", "cd_tipo_transac", "char(3)", False,
        "Transfer type code: TED (wire transfer) or DOC (bank order).",
        ["PIX", "PIX", "PIX", "TED", "PIX"],
        True, "semantic",
        "PIX launched in 2020; legacy description predates new payment rail.",
    ),
    ColumnScenario(
        "drift_04", "tb_cliente", "nr_cpf", "varchar(14)", False,
        "Brazilian tax ID (CPF) stored as 11 unformatted digits e.g. 12345678900.",
        ["123.456.789-00", "987.654.321-01", "111.222.333-44"],
        True, "semantic",
        "ETL pipeline changed CPF storage format to include punctuation.",
    ),
    ColumnScenario(
        "drift_05", "tb_conta", "dt_abertura", "date", False,
        "Account opening date in ISO 8601 format (YYYY-MM-DD).",
        ["1672531200", "1704067200", "1640995200", "1609459200"],
        True, "semantic",
        "Upstream system started emitting UNIX timestamps instead of date strings.",
    ),
    ColumnScenario(
        "drift_06", "tb_cliente", "cd_agencia", "char(4)", False,
        "4-digit branch code identifying the customer's home branch.",
        ["12345", "67890", "11111", "22222", "33333"],
        True, "semantic",
        "New branch coding system extended codes from 4 to 5 digits.",
    ),
    ColumnScenario(
        "drift_07", "tb_produto_fin", "vl_taxa_jrs", "numeric", False,
        "Annual interest rate, typically between 5% and 15%.",
        ["0.05", "0.12", "0.08", "0.115", "0.095"],
        True, "distribution",
        "Rate representation changed from percentage (12.5) to decimal (0.125).",
    ),
    ColumnScenario(
        "drift_08", "tb_produto_fin", "cd_modalidade", "char(3)", False,
        "Fixed-income product category: CDB, LCI, or LCA.",
        ["ETF", "FII", "BDR", "ETF", "FII"],
        True, "semantic",
        "Platform expanded to variable-income products; column repurposed.",
    ),
    ColumnScenario(
        "drift_09", "tb_perfil_risco", "cd_score_risco", "char(1)", False,
        "Risk grade on A/B/C scale where A is highest risk.",
        ["ALTO", "BAIXO", "MEDIO", "ALTO", "MEDIO"],
        True, "semantic",
        "Risk model v2 replaced letter grades with Portuguese text labels.",
    ),
    ColumnScenario(
        "drift_10", "tb_conta", "vl_saldo", "numeric", False,
        "Current account balance in BRL, always non-negative.",
        ["-500.00", "-1200.00", "-75.50", "-3000.00", "300.00"],
        True, "semantic",
        "Credit line feature enabled overdraft; balance can now be negative.",
    ),
]

# ── Stable scenarios (40) — programmatically generated ───────────────────────

_STABLE_TEMPLATES = [
    # (table, col_name, dtype, description, sample_factory)
    ("tb_cliente",     "id_cliente",      "integer",     "Unique auto-increment customer identifier.",
     lambda: [str(random.randint(1, 100000)) for _ in range(5)]),
    ("tb_cliente",     "nm_cliente",      "varchar(120)", "Full legal name of the account holder.",
     lambda: ["Ana Silva", "João Santos", "Maria Costa", "Pedro Lima", "Carla Rocha"]),
    ("tb_cliente",     "dt_nascimento",   "date",        "Customer date of birth in ISO 8601 format.",
     lambda: ["1985-03-15", "1990-07-22", "1978-11-01", "2000-04-30", "1965-09-14"]),
    ("tb_cliente",     "cd_uf",           "char(2)",     "Brazilian state abbreviation (UF) of customer address.",
     lambda: ["SP", "RJ", "MG", "RS", "BA"]),
    ("tb_cliente",     "ds_email",        "varchar(120)", "Customer email address for notifications.",
     lambda: ["a@b.com", "c@d.com", "e@f.com", "g@h.com", "i@j.com"]),
    ("tb_conta",       "nr_conta",        "varchar(12)", "Bank account number including check digit.",
     lambda: ["123456-7", "234567-8", "345678-9", "456789-0", "567890-1"]),
    ("tb_conta",       "cd_tipo_conta",   "char(2)",     "Account type: CC (checking), CP (savings), CI (investment).",
     lambda: ["CC", "CP", "CC", "CI", "CP"]),
    ("tb_conta",       "vl_saldo_stable", "numeric",     "Current account balance, always non-negative.",
     lambda: ["500.00", "1200.00", "75.50", "3000.00", "10.00"]),
    ("tb_conta",       "fl_ativo",        "boolean",     "Whether the account is currently active.",
     lambda: ["True", "True", "False", "True", "True"]),
    ("tb_transacao",   "id_transacao",    "integer",     "Unique auto-increment transaction identifier.",
     lambda: [str(random.randint(1000000, 9999999)) for _ in range(5)]),
    ("tb_transacao",   "ds_descricao",    "varchar(200)", "Free-text description provided by customer at time of transaction.",
     lambda: ["Pagamento aluguel", "Transferência", "Compra online", "Saque", "Depósito"]),
    ("tb_transacao",   "nr_doc_externo",  "varchar(40)", "External document reference number from originating system.",
     lambda: ["DOC-001", "DOC-002", "DOC-003", "DOC-004", "DOC-005"]),
    ("tb_produto_fin", "cd_prod_fin",     "char(6)",     "6-character product code uniquely identifying a financial product.",
     lambda: ["P00001", "P00002", "P00003", "P00004", "P00005"]),
    ("tb_produto_fin", "ds_prod_fin",     "varchar(80)", "Human-readable product name shown to customers.",
     lambda: ["CDB 120% CDI", "LCI 95% CDI", "LCA 90% CDI", "Tesouro Direto", "Debêntures ABC"]),
    ("tb_produto_fin", "fl_disponivel",   "boolean",     "Whether the product is currently available for new subscriptions.",
     lambda: ["True", "False", "True", "True", "False"]),
    ("tb_produto_fin", "dt_vigencia",     "date",        "Date until which the product remains valid and active.",
     lambda: ["2026-12-31", "2027-06-30", "2025-09-01", "2030-01-01", "2028-03-15"]),
    ("tb_perfil_risco","id_cliente",      "integer",     "Foreign key referencing the customer in tb_cliente.",
     lambda: [str(random.randint(1, 100000)) for _ in range(5)]),
    ("tb_perfil_risco","qt_trans_90d",    "integer",     "Count of approved transactions in the last 90 days.",
     lambda: [str(random.randint(0, 200)) for _ in range(5)]),
    ("tb_perfil_risco","vl_total_90d",    "numeric",     "Sum of all approved transaction values in the last 90 days.",
     lambda: [str(round(random.uniform(0, 50000), 2)) for _ in range(5)]),
    ("tb_perfil_risco","vl_medio_90d",    "numeric",     "Average transaction value over the last 90 days.",
     lambda: [str(round(random.uniform(0, 2000), 2)) for _ in range(5)]),
    ("tb_perfil_risco","vl_max_transac",  "numeric",     "Maximum single transaction value in the last 90 days.",
     lambda: [str(round(random.uniform(0, 10000), 2)) for _ in range(5)]),
    ("tb_limite_credito","id_cliente",    "integer",     "Foreign key referencing the customer in tb_cliente.",
     lambda: [str(random.randint(1, 100000)) for _ in range(5)]),
    ("tb_limite_credito","vl_limite_aprov","numeric",    "Total approved credit limit in BRL.",
     lambda: [str(round(random.uniform(1000, 100000), 2)) for _ in range(5)]),
    ("tb_limite_credito","vl_limite_util","numeric",     "Amount of the credit limit currently in use.",
     lambda: [str(round(random.uniform(0, 20000), 2)) for _ in range(5)]),
    ("tb_limite_credito","fl_bloqueado",  "boolean",     "Whether the credit line is blocked due to risk or default.",
     lambda: ["False", "False", "True", "False", "False"]),
    ("tb_limite_credito","dt_revisao",    "date",        "Date of the last scheduled credit limit review.",
     lambda: ["2025-01-15", "2024-12-01", "2025-03-20", "2024-11-10", "2025-06-01"]),
    # Extra variants with different column patterns
    ("tb_transacao",   "cd_status_stable","char(3)",     "Processing status: APR (approved), PND (pending), REJ (rejected).",
     lambda: ["APR", "APR", "PND", "REJ", "APR"]),
    ("tb_transacao",   "vl_transacao_stable","numeric",  "Transaction value in BRL, typically between 1 and 500.",
     lambda: [str(round(random.uniform(1, 500), 2)) for _ in range(5)]),
    ("tb_transacao",   "cd_tipo_stable",  "char(3)",     "Transfer type: PIX, TED, DOC, DEP, SAQ, or TAR.",
     lambda: ["PIX", "TED", "DOC", "PIX", "SAQ"]),
    ("tb_cliente",     "nr_telefone",     "varchar(20)", "Customer mobile phone number including area code.",
     lambda: ["(11) 99999-0001", "(21) 98888-0002", "(31) 97777-0003"]),
    ("tb_conta",       "nr_agencia",      "char(4)",     "4-digit branch number where the account was opened.",
     lambda: ["0001", "0042", "1234", "0007", "0099"]),
    ("tb_produto_fin", "vl_taxa_jrs_stable","numeric",   "Annual interest rate as a percentage, e.g. 12.5 means 12.5%.",
     lambda: [str(round(random.uniform(5, 15), 4)) for _ in range(5)]),
    ("tb_cliente",     "dt_cadastro",     "timestamp",   "Timestamp when the customer record was first created.",
     lambda: ["2021-03-01 10:00:00", "2020-07-15 14:30:00", "2022-11-20 09:15:00"]),
    ("tb_conta",       "dt_abertura",     "date",        "Date when the account was opened, in ISO 8601 format.",
     lambda: ["2020-01-15", "2019-06-30", "2022-03-01", "2021-09-14", "2023-02-28"]),
    ("tb_limite_credito","cd_motivo_limit","char(4)",    "Reason code for the applied credit limit: SCOR, REND, HIST, or CRED.",
     lambda: ["SCOR", "REND", "HIST", "CRED", "SCOR"]),
    ("tb_perfil_risco","cd_score_stable", "char(1)",     "Risk grade on A/B/C scale where A is highest risk.",
     lambda: ["A", "B", "C", "B", "A"]),
    ("tb_transacao",   "id_conta",        "integer",     "Foreign key referencing the originating account in tb_conta.",
     lambda: [str(random.randint(1, 50000)) for _ in range(5)]),
    ("tb_transacao",   "id_cliente",      "integer",     "Foreign key referencing the customer in tb_cliente.",
     lambda: [str(random.randint(1, 100000)) for _ in range(5)]),
    ("tb_conta",       "id_cliente",      "integer",     "Foreign key referencing the account owner in tb_cliente.",
     lambda: [str(random.randint(1, 100000)) for _ in range(5)]),
    ("tb_cliente",     "cd_agencia_stable","char(4)",    "4-digit branch code identifying the customer's home branch.",
     lambda: ["0001", "0042", "1234", "0007", "0099"]),
]


def generate_stable_scenarios() -> list[ColumnScenario]:
    scenarios = []
    for i, (table, col, dtype, desc, sample_fn) in enumerate(_STABLE_TEMPLATES):
        scenarios.append(ColumnScenario(
            scenario_id=f"stable_{i+1:02d}",
            table_name=table,
            col_name=col,
            dtype=dtype,
            nullable=(col.startswith("ds_") or col.startswith("nr_doc")),
            stored_description=desc,
            current_samples=sample_fn(),
            expected_drift=False,
            expected_drift_type="none",
        ))
    return scenarios


def main():
    stable = generate_stable_scenarios()
    all_scenarios = stable + DRIFT_SCENARIOS

    assert len(all_scenarios) == 50, f"Expected 50 scenarios, got {len(all_scenarios)}"
    assert sum(1 for s in all_scenarios if s.expected_drift) == 10
    assert sum(1 for s in all_scenarios if not s.expected_drift) == 40

    output = {
        "total": len(all_scenarios),
        "drift_count": sum(1 for s in all_scenarios if s.expected_drift),
        "stable_count": sum(1 for s in all_scenarios if not s.expected_drift),
        "generated_at": __import__("datetime").datetime.now().isoformat(),
        "scenarios": [
            {
                "scenario_id": s.scenario_id,
                "table_name": s.table_name,
                "col_name": s.col_name,
                "dtype": s.dtype,
                "nullable": s.nullable,
                "stored_description": s.stored_description,
                "current_samples": s.current_samples,
                "expected_drift": s.expected_drift,
                "expected_drift_type": s.expected_drift_type,
                "drift_explanation": s.drift_explanation,
            }
            for s in all_scenarios
        ],
    }

    path = os.path.join(RESULTS_DIR, "scenarios.json")
    with open(path, "w") as f:
        json.dump(output, f, indent=2, ensure_ascii=False)

    print(f"Generated {len(all_scenarios)} scenarios → {path}")
    print(f"  Stable:  {output['stable_count']}")
    print(f"  Drift:   {output['drift_count']}")


if __name__ == "__main__":
    main()
