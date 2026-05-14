"""
Generates synthetic PT-BR banking data in PostgreSQL and schema events in Kafka.

Tables created:
  tb_cliente        — customer master
  tb_transacao      — transactions
  tb_produto_fin    — financial products
  tb_perfil_risco   — risk profile (downstream of tb_transacao)
  tb_conta          — accounts
  tb_limite_credito — credit limits (downstream of tb_cliente + tb_perfil_risco)
"""

import json
import logging
import os
import random
import uuid
from datetime import datetime, timedelta

import psycopg2
from faker import Faker
from kafka import KafkaProducer

logger = logging.getLogger(__name__)
logging.basicConfig(level=logging.INFO)

fake = Faker("pt_BR")

PG_DSN = os.getenv(
    "DATABASE_URL",
    "postgresql://governa:governa@localhost:5432/governa",
)
KAFKA_BROKERS = os.getenv("KAFKA_BROKERS", "localhost:9092")
SCHEMA_TOPIC = os.getenv("GOVERNA_SCHEMA_TOPIC", "schema_events")

N_CLIENTES = int(os.getenv("N_CLIENTES", "500"))
N_TRANSACOES = int(os.getenv("N_TRANSACOES", "5000"))
N_PRODUTOS = int(os.getenv("N_PRODUTOS", "20"))

# ── DDL ──────────────────────────────────────────────────────────────────────

DDL = """
CREATE TABLE IF NOT EXISTS tb_cliente (
    id_cliente      SERIAL PRIMARY KEY,
    nm_cliente      VARCHAR(120) NOT NULL,
    nr_cpf          VARCHAR(14)  NOT NULL UNIQUE,
    dt_nascimento   DATE         NOT NULL,
    cd_agencia      CHAR(4)      NOT NULL,
    cd_uf           CHAR(2)      NOT NULL,
    ds_email        VARCHAR(120),
    nr_telefone     VARCHAR(20),
    dt_cadastro     TIMESTAMP    NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS tb_conta (
    id_conta        SERIAL PRIMARY KEY,
    id_cliente      INT NOT NULL REFERENCES tb_cliente(id_cliente),
    nr_agencia      CHAR(4) NOT NULL,
    nr_conta        VARCHAR(12) NOT NULL UNIQUE,
    cd_tipo_conta   CHAR(2) NOT NULL,  -- CC=corrente, CP=poupança, CI=investimento
    vl_saldo        NUMERIC(15,2) NOT NULL DEFAULT 0,
    dt_abertura     DATE NOT NULL,
    fl_ativo        BOOLEAN NOT NULL DEFAULT TRUE
);

CREATE TABLE IF NOT EXISTS tb_produto_fin (
    cd_prod_fin     CHAR(6) PRIMARY KEY,
    ds_prod_fin     VARCHAR(80) NOT NULL,
    vl_taxa_jrs     NUMERIC(8,4) NOT NULL,
    cd_modalidade   CHAR(3) NOT NULL,  -- CDB, LCI, LCA, DEB, FND
    dt_vigencia     DATE NOT NULL,
    fl_disponivel   BOOLEAN NOT NULL DEFAULT TRUE
);

CREATE TABLE IF NOT EXISTS tb_transacao (
    id_transacao    SERIAL PRIMARY KEY,
    id_cliente      INT NOT NULL REFERENCES tb_cliente(id_cliente),
    id_conta        INT REFERENCES tb_conta(id_conta),
    vl_transacao    NUMERIC(15,2) NOT NULL,
    cd_tipo_transac CHAR(3) NOT NULL,  -- PIX, TED, DOC, DEP, SAQ, TAR
    cd_status       CHAR(3) NOT NULL,  -- APR, PND, REJ, CAN
    dt_transacao    TIMESTAMP NOT NULL DEFAULT NOW(),
    ds_descricao    VARCHAR(200),
    nr_doc_externo  VARCHAR(40)
);

CREATE TABLE IF NOT EXISTS tb_perfil_risco (
    id_cliente      INT PRIMARY KEY REFERENCES tb_cliente(id_cliente),
    qt_trans_90d    INT NOT NULL DEFAULT 0,
    vl_total_90d    NUMERIC(15,2) NOT NULL DEFAULT 0,
    vl_medio_90d    NUMERIC(15,2) NOT NULL DEFAULT 0,
    vl_max_transac  NUMERIC(15,2) NOT NULL DEFAULT 0,
    cd_score_risco  CHAR(1) NOT NULL DEFAULT 'M',  -- A=alto, M=médio, B=baixo
    dt_atualizacao  TIMESTAMP NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS tb_limite_credito (
    id_cliente      INT PRIMARY KEY REFERENCES tb_cliente(id_cliente),
    vl_limite_aprov NUMERIC(15,2) NOT NULL DEFAULT 0,
    vl_limite_util  NUMERIC(15,2) NOT NULL DEFAULT 0,
    cd_motivo_limit CHAR(4),           -- SCOR, REND, HIST, CRED
    dt_revisao      DATE NOT NULL,
    fl_bloqueado    BOOLEAN NOT NULL DEFAULT FALSE
);
"""

# ── Seed data generators ──────────────────────────────────────────────────────

AGENCIAS = [f"{i:04d}" for i in range(1, 51)]
MODALIDADES = ["CDB", "LCI", "LCA", "DEB", "FND"]
TIPO_TRANSAC = ["PIX", "TED", "DOC", "DEP", "SAQ", "TAR"]
STATUS = ["APR", "APR", "APR", "PND", "REJ", "CAN"]  # APR weighted higher
TIPO_CONTA = ["CC", "CP", "CI"]
MOTIVO_LIMIT = ["SCOR", "REND", "HIST", "CRED"]


def _cpf() -> str:
    digits = [random.randint(0, 9) for _ in range(9)]
    for _ in range(2):
        s = sum((len(digits) + 1 - i) * d for i, d in enumerate(digits))
        digits.append((11 - s % 11) % 10)
    raw = "".join(map(str, digits))
    return f"{raw[:3]}.{raw[3:6]}.{raw[6:9]}-{raw[9:]}"


def seed_clientes(cur, n: int) -> list[int]:
    ids = []
    for _ in range(n):
        cur.execute(
            """
            INSERT INTO tb_cliente (nm_cliente, nr_cpf, dt_nascimento, cd_agencia,
                                    cd_uf, ds_email, nr_telefone)
            VALUES (%s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (nr_cpf) DO NOTHING
            RETURNING id_cliente
            """,
            (
                fake.name(),
                _cpf(),
                fake.date_of_birth(minimum_age=18, maximum_age=80),
                random.choice(AGENCIAS),
                fake.estado_sigla(),
                fake.email(),
                fake.phone_number(),
            ),
        )
        row = cur.fetchone()
        if row:
            ids.append(row[0])
    return ids


def seed_contas(cur, cliente_ids: list[int]) -> list[int]:
    ids = []
    for cid in cliente_ids:
        cur.execute(
            """
            INSERT INTO tb_conta (id_cliente, nr_agencia, nr_conta, cd_tipo_conta,
                                   vl_saldo, dt_abertura)
            VALUES (%s, %s, %s, %s, %s, %s)
            RETURNING id_conta
            """,
            (
                cid,
                random.choice(AGENCIAS),
                f"{random.randint(100000, 999999)}-{random.randint(0,9)}",
                random.choice(TIPO_CONTA),
                round(random.uniform(0, 50000), 2),
                fake.date_between(start_date="-10y", end_date="today"),
            ),
        )
        ids.append(cur.fetchone()[0])
    return ids


def seed_produtos(cur) -> list[str]:
    codes = []
    for i in range(N_PRODUTOS):
        code = f"P{i:05d}"
        cur.execute(
            """
            INSERT INTO tb_produto_fin (cd_prod_fin, ds_prod_fin, vl_taxa_jrs,
                                         cd_modalidade, dt_vigencia)
            VALUES (%s, %s, %s, %s, %s)
            ON CONFLICT DO NOTHING
            """,
            (
                code,
                fake.catch_phrase(),
                round(random.uniform(0.5, 15.0), 4),
                random.choice(MODALIDADES),
                fake.future_date(end_date="+5y"),
            ),
        )
        codes.append(code)
    return codes


def seed_transacoes(cur, cliente_ids: list[int], conta_ids: list[int], n: int) -> None:
    for _ in range(n):
        cid = random.choice(cliente_ids)
        cur.execute(
            """
            INSERT INTO tb_transacao (id_cliente, id_conta, vl_transacao,
                                       cd_tipo_transac, cd_status, dt_transacao, ds_descricao)
            VALUES (%s, %s, %s, %s, %s, %s, %s)
            """,
            (
                cid,
                random.choice(conta_ids),
                round(random.uniform(1, 50000), 2),
                random.choice(TIPO_TRANSAC),
                random.choice(STATUS),
                fake.date_time_between(start_date="-180d", end_date="now"),
                fake.sentence(nb_words=5),
            ),
        )


def seed_perfil_risco(cur) -> None:
    cur.execute("""
        INSERT INTO tb_perfil_risco (id_cliente, qt_trans_90d, vl_total_90d,
                                      vl_medio_90d, vl_max_transac, cd_score_risco)
        SELECT
            t.id_cliente,
            COUNT(*)                        AS qt_trans_90d,
            COALESCE(SUM(vl_transacao), 0)  AS vl_total_90d,
            COALESCE(AVG(vl_transacao), 0)  AS vl_medio_90d,
            COALESCE(MAX(vl_transacao), 0)  AS vl_max_transac,
            CASE
                WHEN SUM(vl_transacao) > 100000 THEN 'A'
                WHEN SUM(vl_transacao) > 20000  THEN 'M'
                ELSE 'B'
            END
        FROM tb_transacao t
        WHERE t.dt_transacao > NOW() - INTERVAL '90 days'
          AND t.cd_status = 'APR'
        GROUP BY t.id_cliente
        ON CONFLICT (id_cliente) DO UPDATE
            SET qt_trans_90d   = EXCLUDED.qt_trans_90d,
                vl_total_90d   = EXCLUDED.vl_total_90d,
                vl_medio_90d   = EXCLUDED.vl_medio_90d,
                vl_max_transac = EXCLUDED.vl_max_transac,
                cd_score_risco = EXCLUDED.cd_score_risco,
                dt_atualizacao = NOW()
    """)


def seed_limites(cur, cliente_ids: list[int]) -> None:
    for cid in cliente_ids:
        cur.execute(
            """
            INSERT INTO tb_limite_credito (id_cliente, vl_limite_aprov, vl_limite_util,
                                            cd_motivo_limit, dt_revisao)
            VALUES (%s, %s, %s, %s, %s)
            ON CONFLICT DO NOTHING
            """,
            (
                cid,
                round(random.uniform(0, 100000), 2),
                round(random.uniform(0, 20000), 2),
                random.choice(MOTIVO_LIMIT),
                fake.date_between(start_date="-1y", end_date="+1y"),
            ),
        )


# ── Schema event publisher ────────────────────────────────────────────────────

TABLE_SCHEMAS: dict[str, list[dict]] = {
    "tb_cliente": [
        {"name": "id_cliente",    "dtype": "integer",       "nullable": False},
        {"name": "nm_cliente",    "dtype": "varchar(120)",   "nullable": False},
        {"name": "nr_cpf",        "dtype": "varchar(14)",    "nullable": False},
        {"name": "dt_nascimento", "dtype": "date",           "nullable": False},
        {"name": "cd_agencia",    "dtype": "char(4)",        "nullable": False},
        {"name": "cd_uf",         "dtype": "char(2)",        "nullable": False},
        {"name": "ds_email",      "dtype": "varchar(120)",   "nullable": True},
        {"name": "nr_telefone",   "dtype": "varchar(20)",    "nullable": True},
        {"name": "dt_cadastro",   "dtype": "timestamp",      "nullable": False},
    ],
    "tb_transacao": [
        {"name": "id_transacao",    "dtype": "integer",     "nullable": False},
        {"name": "id_cliente",      "dtype": "integer",     "nullable": False},
        {"name": "id_conta",        "dtype": "integer",     "nullable": True},
        {"name": "vl_transacao",    "dtype": "numeric",     "nullable": False},
        {"name": "cd_tipo_transac", "dtype": "char(3)",     "nullable": False},
        {"name": "cd_status",       "dtype": "char(3)",     "nullable": False},
        {"name": "dt_transacao",    "dtype": "timestamp",   "nullable": False},
        {"name": "ds_descricao",    "dtype": "varchar(200)", "nullable": True},
        {"name": "nr_doc_externo",  "dtype": "varchar(40)", "nullable": True},
    ],
    "tb_produto_fin": [
        {"name": "cd_prod_fin",   "dtype": "char(6)",     "nullable": False},
        {"name": "ds_prod_fin",   "dtype": "varchar(80)", "nullable": False},
        {"name": "vl_taxa_jrs",   "dtype": "numeric",     "nullable": False},
        {"name": "cd_modalidade", "dtype": "char(3)",     "nullable": False},
        {"name": "dt_vigencia",   "dtype": "date",        "nullable": False},
        {"name": "fl_disponivel", "dtype": "boolean",     "nullable": False},
    ],
    "tb_perfil_risco": [
        {"name": "id_cliente",     "dtype": "integer", "nullable": False},
        {"name": "qt_trans_90d",   "dtype": "integer", "nullable": False},
        {"name": "vl_total_90d",   "dtype": "numeric", "nullable": False},
        {"name": "vl_medio_90d",   "dtype": "numeric", "nullable": False},
        {"name": "vl_max_transac", "dtype": "numeric", "nullable": False},
        {"name": "cd_score_risco", "dtype": "char(1)", "nullable": False},
        {"name": "dt_atualizacao", "dtype": "timestamp", "nullable": False},
    ],
    "tb_conta": [
        {"name": "id_conta",      "dtype": "integer",     "nullable": False},
        {"name": "id_cliente",    "dtype": "integer",     "nullable": False},
        {"name": "nr_agencia",    "dtype": "char(4)",     "nullable": False},
        {"name": "nr_conta",      "dtype": "varchar(12)", "nullable": False},
        {"name": "cd_tipo_conta", "dtype": "char(2)",     "nullable": False},
        {"name": "vl_saldo",      "dtype": "numeric",     "nullable": False},
        {"name": "dt_abertura",   "dtype": "date",        "nullable": False},
        {"name": "fl_ativo",      "dtype": "boolean",     "nullable": False},
    ],
    "tb_limite_credito": [
        {"name": "id_cliente",      "dtype": "integer", "nullable": False},
        {"name": "vl_limite_aprov", "dtype": "numeric", "nullable": False},
        {"name": "vl_limite_util",  "dtype": "numeric", "nullable": False},
        {"name": "cd_motivo_limit", "dtype": "char(4)", "nullable": True},
        {"name": "dt_revisao",      "dtype": "date",    "nullable": False},
        {"name": "fl_bloqueado",    "dtype": "boolean", "nullable": False},
    ],
}


def publish_schema_events(producer: KafkaProducer, cur) -> None:
    for table_name, columns in TABLE_SCHEMAS.items():
        # fetch a few real sample values per column
        samples: dict[str, list] = {}
        for col in columns:
            try:
                cur.execute(
                    f"SELECT {col['name']} FROM {table_name} WHERE {col['name']} IS NOT NULL LIMIT 5"
                )
                samples[col["name"]] = [str(r[0]) for r in cur.fetchall()]
            except Exception:
                samples[col["name"]] = []

        event = {
            "event_id": str(uuid.uuid4()),
            "event_type": "table_created",
            "table_name": table_name,
            "database": "governa",
            "schema": "public",
            "source_system": "postgres",
            "occurred_at": datetime.now().isoformat(),
            "columns": [
                {**col, "sample_values": samples.get(col["name"], [])}
                for col in columns
            ],
        }
        producer.send(
            SCHEMA_TOPIC,
            key=table_name.encode(),
            value=json.dumps(event).encode(),
        )
        logger.info("Published schema event for %s", table_name)

    producer.flush()


# ── Main ──────────────────────────────────────────────────────────────────────

def main() -> None:
    conn = psycopg2.connect(PG_DSN)
    conn.autocommit = False
    cur = conn.cursor()

    logger.info("Creating tables…")
    cur.execute(DDL)
    conn.commit()

    logger.info("Seeding %d clientes…", N_CLIENTES)
    cliente_ids = seed_clientes(cur, N_CLIENTES)
    conn.commit()

    logger.info("Seeding contas…")
    conta_ids = seed_contas(cur, cliente_ids)
    conn.commit()

    logger.info("Seeding %d produtos…", N_PRODUTOS)
    seed_produtos(cur)
    conn.commit()

    logger.info("Seeding %d transações…", N_TRANSACOES)
    seed_transacoes(cur, cliente_ids, conta_ids, N_TRANSACOES)
    conn.commit()

    logger.info("Building perfil_risco…")
    seed_perfil_risco(cur)
    conn.commit()

    logger.info("Seeding limites_credito…")
    seed_limites(cur, cliente_ids)
    conn.commit()

    cur.close()

    logger.info("Publishing schema events to Kafka…")
    conn2 = psycopg2.connect(PG_DSN)
    cur2 = conn2.cursor()
    producer = KafkaProducer(bootstrap_servers=KAFKA_BROKERS)
    publish_schema_events(producer, cur2)
    cur2.close()
    conn2.close()

    logger.info("Done.")


if __name__ == "__main__":
    main()
