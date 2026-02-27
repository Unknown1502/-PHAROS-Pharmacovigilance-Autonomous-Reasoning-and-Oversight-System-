"""
PHAROS — Pydantic Domain Models
All data structures used across the four agents and the API layer.
"""

from __future__ import annotations

from datetime import datetime
from enum import Enum
from typing import Any, Dict, List, Optional

from pydantic import BaseModel, Field


# ── Enumerations ──────────────────────────────────────────────────────────────


class Severity(str, Enum):
    CRITICAL = "critical"
    HIGH = "high"
    MONITORING = "monitoring"
    NONE = "none"


class SignalStatus(str, Enum):
    DETECTED = "detected"
    UNDER_REVIEW = "under_review"
    CONFIRMED = "confirmed"
    DISMISSED = "dismissed"
    ESCALATED = "escalated"
    RESOLVED = "resolved"


class ReportType(str, Enum):
    MEDWATCH_3500A = "medwatch_3500a"
    PSUR_SECTION = "psur_section"
    CASE_NARRATIVE = "case_narrative"


class ActionType(str, Enum):
    SLACK_ALERT = "slack_alert"
    JIRA_TICKET = "jira_ticket"
    EMAIL_ALERT = "email_alert"
    ESCALATION = "escalation"
    REPORT_GENERATED = "report_generated"


# ── Core Domain Models ────────────────────────────────────────────────────────


class DrugInfo(BaseModel):
    name: str
    generic_name: Optional[str] = None
    brand_name: Optional[str] = None
    indication: Optional[str] = None
    dosage: Optional[str] = None
    route: Optional[str] = None
    role: Optional[str] = None  # "suspect" | "concomitant" | "interacting"


class ReactionInfo(BaseModel):
    event_type: str
    meddra_pt: Optional[str] = None  # MedDRA Preferred Term code
    severity: Optional[str] = None
    outcome: Optional[str] = None  # "recovered" | "fatal" | "ongoing" | "unknown"


class PatientInfo(BaseModel):
    age: Optional[float] = None
    age_unit: Optional[str] = None  # "year" | "month" | "day"
    sex: Optional[str] = None  # "1" = male, "2" = female
    weight_kg: Optional[float] = None


class GeoInfo(BaseModel):
    country: Optional[str] = None
    country_code: Optional[str] = None
    state: Optional[str] = None
    city: Optional[str] = None
    location: Optional[Dict[str, float]] = None  # {"lat": ..., "lon": ...}


class SignalFlags(BaseModel):
    prr_score: Optional[float] = None
    ic_score: Optional[float] = None
    is_signal: bool = False
    signal_severity: Severity = Severity.NONE
    detected_at: Optional[datetime] = None
    cluster_id: Optional[str] = None


class AdverseEvent(BaseModel):
    report_id: str
    source: str  # "faers" | "eudravigilance" | "social" | "synthetic"
    report_date: Optional[datetime] = None
    receive_date: Optional[datetime] = None
    ingested_at: datetime = Field(default_factory=datetime.utcnow)
    drug: DrugInfo
    reactions: List[ReactionInfo] = Field(default_factory=list)
    patient: Optional[PatientInfo] = None
    serious: bool = False
    serious_criteria: List[str] = Field(default_factory=list)
    narrative: Optional[str] = None
    narrative_embedding: Optional[List[float]] = None
    primary_reaction: str = ""
    geo: Optional[GeoInfo] = None
    signal_flags: SignalFlags = Field(default_factory=SignalFlags)
    regulatory_status: str = "pending"
    report_hash: Optional[str] = None


class GeoCluster(BaseModel):
    centroid: Optional[Dict[str, float]] = None  # {"lat": ..., "lon": ...}
    countries: List[str] = Field(default_factory=list)
    radius_km: Optional[float] = None


class Signal(BaseModel):
    signal_id: str
    drug_name: str
    event_type: str
    prr_score: float
    ic_score: float
    case_count: int
    severity: Severity
    detected_at: datetime = Field(default_factory=datetime.utcnow)
    temporal_window_start: Optional[datetime] = None
    temporal_window_end: Optional[datetime] = None
    geo_cluster: Optional[GeoCluster] = None
    status: SignalStatus = SignalStatus.DETECTED
    related_report_ids: List[str] = Field(default_factory=list)
    analyst_reasoning: Optional[str] = None
    report_id: Optional[str] = None
    action_taken: Optional[str] = None
    acknowledged_by: Optional[str] = None
    acknowledged_at: Optional[datetime] = None


class RegulatoryReport(BaseModel):
    report_id: str
    signal_id: str
    report_type: ReportType
    drug_name: str
    event_type: str
    generated_at: datetime = Field(default_factory=datetime.utcnow)
    generated_by: str = "PHAROS-SCRIBE"
    content_text: str
    content_json: Optional[Dict[str, Any]] = None
    pdf_path: Optional[str] = None
    status: str = "draft"
    submitted_at: Optional[datetime] = None


class ActionAuditLog(BaseModel):
    event_id: str
    timestamp: datetime = Field(default_factory=datetime.utcnow)
    agent: str
    action_type: ActionType
    signal_id: Optional[str] = None
    drug_name: Optional[str] = None
    severity: Optional[Severity] = None
    destination: str
    payload_summary: str
    success: bool
    response_code: Optional[int] = None
    escalated: bool = False


# ── API Response Models ───────────────────────────────────────────────────────


class PharosStatus(BaseModel):
    status: str
    active_agents: List[str]
    total_reports_indexed: int
    active_signals: int
    last_ingestion: Optional[datetime] = None
    message: str = "PHAROS is operational"


class SignalDetectionResult(BaseModel):
    signal: Signal
    supporting_reports: List[str]
    prr_calculation_detail: Dict[str, Any]
    geo_analysis: Optional[Dict[str, Any]] = None
    analyst_reasoning: str
