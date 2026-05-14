from dataclasses import dataclass, field
from datetime import datetime
from enum import Enum


class TrustLevel(Enum):
    CERTIFIED = "certified"
    REVIEW_NEEDED = "review_needed"
    UNTRUSTED = "untrusted"


class DriftType(Enum):
    SCHEMA = "schema"
    SEMANTIC = "semantic"
    DISTRIBUTION = "distribution"


@dataclass
class ColumnMeta:
    name: str
    dtype: str
    nullable: bool
    description: str = ""
    description_confidence: float = 0.0
    sample_values: list = field(default_factory=list)
    pii_detected: bool = False
    pii_type: str | None = None
    trust_level: TrustLevel = TrustLevel.REVIEW_NEEDED
    last_validated_at: datetime | None = None


@dataclass
class SchemaEvent:
    event_id: str
    event_type: str          # "table_created" | "table_updated" | "column_added" | "column_removed"
    table_name: str
    database: str
    schema: str
    columns: list[ColumnMeta] = field(default_factory=list)
    source_system: str = ""  # e.g. "kafka", "postgres", "s3"
    occurred_at: datetime = field(default_factory=datetime.now)
    raw_payload: dict = field(default_factory=dict)


@dataclass
class LineageInfo:
    source_fqn: str          # fully qualified name of upstream entity
    target_fqn: str          # fully qualified name of downstream entity
    pipeline_name: str       # Airflow DAG or job name
    transformation_type: str # "direct" | "aggregated" | "filtered" | "joined"
    column_mappings: dict[str, str] = field(default_factory=dict)  # source_col -> target_col
    created_at: datetime = field(default_factory=datetime.now)


@dataclass
class DriftReport:
    table_name: str
    column_name: str
    drift_type: DriftType
    previous_description: str
    current_sample: list
    llm_assessment: str
    confidence: float
    detected_at: datetime
    requires_human_review: bool
    suggested_update: str | None = None


@dataclass
class TrustSignal:
    entity_fqn: str
    signal_type: str         # "pii" | "quality_score" | "certified"
    value: str | float | bool
    propagated_from: str | None   # None if this is the origin
    propagation_depth: int
    created_at: datetime


@dataclass
class AgentReport:
    event_id: str
    table_name: str
    steps_taken: int
    drift_reports: list[DriftReport] = field(default_factory=list)
    trust_signals_propagated: int = 0
    columns_enriched: int = 0
    columns_flagged_for_review: int = 0
    completed_at: datetime = field(default_factory=datetime.now)
    error: str | None = None
