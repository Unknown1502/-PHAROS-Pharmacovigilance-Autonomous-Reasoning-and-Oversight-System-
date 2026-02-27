"""
PHAROS — Test Suite
Tests for all four agents, the ingestion pipeline, report generator,
and the orchestrator.
"""

from __future__ import annotations

import json
import pytest
from datetime import datetime
from typing import Any, Dict, List
from unittest.mock import AsyncMock, MagicMock, patch

from pharos.models import (
    AdverseEvent,
    DrugInfo,
    GeoCluster,
    GeoInfo,
    PatientInfo,
    ReactionInfo,
    RegulatoryReport,
    ReportType,
    Signal,
    Severity,
    SignalFlags,
    SignalStatus,
)


# ── Fixtures ──────────────────────────────────────────────────────────────────


@pytest.fixture
def sample_adverse_event() -> AdverseEvent:
    return AdverseEvent(
        report_id="SYNTH-TEST-001",
        source="synthetic",
        report_date=datetime(2026, 1, 15),
        receive_date=datetime(2026, 1, 15),
        ingested_at=datetime(2026, 1, 16),
        drug=DrugInfo(
            name="CARDIVEX",
            generic_name="cardivexumab",
            indication="hypertension",
            route="oral",
            role="1",
        ),
        reactions=[
            ReactionInfo(
                event_type="Sudden vision loss",
                severity="serious",
                outcome="not recovered",
            )
        ],
        patient=PatientInfo(age=62.0, age_unit="year", sex="1"),
        serious=True,
        serious_criteria=["lifethreatening"],
        narrative="Patient (male, 62 years) received CARDIVEX and experienced sudden vision loss.",
        geo=GeoInfo(
            country_code="JP",
            location={"lat": 36.2, "lon": 138.25},
        ),
        signal_flags=SignalFlags(),
        regulatory_status="pending",
    )


@pytest.fixture
def sample_signal() -> Signal:
    return Signal(
        signal_id="SIG-TEST001",
        drug_name="CARDIVEX",
        event_type="Sudden vision loss",
        prr_score=6.7234,
        ic_score=5.7234,
        case_count=47,
        severity=Severity.CRITICAL,
        detected_at=datetime(2026, 2, 25, 10, 0, 0),
        geo_cluster=GeoCluster(
            centroid={"lat": 30.5, "lon": 120.3},
            countries=["JP", "KR", "IN"],
            radius_km=3000.0,
        ),
        status=SignalStatus.DETECTED,
        related_report_ids=["SYNTH-001", "SYNTH-002", "SYNTH-003"],
        analyst_reasoning=(
            "PRR = 6.7234 (CRITICAL threshold >= 5.0). "
            "Temporal spike detected in last 7 days. "
            "Geographic cluster: JP, KR, IN."
        ),
    )


# ── Model Tests ───────────────────────────────────────────────────────────────


class TestModels:
    def test_adverse_event_serialisation(self, sample_adverse_event: AdverseEvent) -> None:
        """Adverse events must round-trip through JSON without data loss."""
        json_str = sample_adverse_event.model_dump_json()
        loaded = AdverseEvent.model_validate_json(json_str)
        assert loaded.report_id == sample_adverse_event.report_id
        assert loaded.drug.name == "CARDIVEX"
        assert loaded.reactions[0].event_type == "Sudden vision loss"
        assert loaded.serious is True

    def test_signal_serialisation(self, sample_signal: Signal) -> None:
        """Signals must round-trip through JSON."""
        json_str = sample_signal.model_dump_json()
        loaded = Signal.model_validate_json(json_str)
        assert loaded.signal_id == sample_signal.signal_id
        assert loaded.prr_score == pytest.approx(6.7234, rel=1e-4)
        assert loaded.severity == Severity.CRITICAL
        assert loaded.geo_cluster is not None
        assert "JP" in loaded.geo_cluster.countries

    def test_severity_enum_values(self) -> None:
        assert Severity.CRITICAL.value == "critical"
        assert Severity.HIGH.value == "high"
        assert Severity.MONITORING.value == "monitoring"
        assert Severity.NONE.value == "none"

    def test_signal_flags_default(self) -> None:
        flags = SignalFlags()
        assert flags.is_signal is False
        assert flags.signal_severity == Severity.NONE
        assert flags.prr_score is None

    def test_geo_cluster_model(self) -> None:
        cluster = GeoCluster(
            centroid={"lat": 35.0, "lon": 139.0},
            countries=["JP", "KR"],
            radius_km=2000.0,
        )
        assert len(cluster.countries) == 2
        assert cluster.centroid["lat"] == 35.0


# ── FAERS Ingestion Tests ──────────────────────────────────────────────────────


class TestFAERSIngestion:
    def test_transform_faers_report_basic(self) -> None:
        """Test transformation of a minimal FAERS API response object."""
        from pharos.ingestion.faers_ingestor import transform_faers_report

        raw = {
            "safetyreportid": "TEST12345",
            "serious": "1",
            "receiptdate": "20260115",
            "occurcountry": "US",
            "patient": {
                "patientonsetage": "55",
                "patientonsetageunit": "801",
                "patientsex": "1",
                "drug": [
                    {
                        "medicinalproduct": "ASPIRIN",
                        "drugindication": "Analgesic",
                        "drugadministrationroute": "048",
                        "drugcharacterization": "1",
                        "activesubstance": {"activesubstancename": "acetylsalicylic acid"},
                    }
                ],
                "reaction": [
                    {"reactionmeddrapt": "Gastrointestinal haemorrhage", "reactionoutcome": "1"}
                ],
            },
        }

        event = transform_faers_report(raw)
        assert event.report_id == "TEST12345"
        assert event.drug.name == "ASPIRIN"
        assert len(event.reactions) == 1
        assert event.reactions[0].event_type == "Gastrointestinal haemorrhage"
        assert event.serious is True
        assert event.geo.country_code == "US"
        assert event.geo.location is not None
        assert event.source == "faers"

    def test_transform_faers_report_missing_fields(self) -> None:
        """Transform should not raise on minimal/empty report."""
        from pharos.ingestion.faers_ingestor import transform_faers_report

        raw = {
            "safetyreportid": "MINIMAL001",
            "serious": "0",
            "patient": {
                "drug": [{"medicinalproduct": "TESTDRUG"}],
                "reaction": [],
            },
        }
        event = transform_faers_report(raw)
        assert event.report_id == "MINIMAL001"
        assert event.serious is False
        assert event.reactions == []

    def test_report_hash_deterministic(self) -> None:
        """Same raw data must produce the same hash for deduplication."""
        from pharos.ingestion.faers_ingestor import transform_faers_report

        raw = {
            "safetyreportid": "HASH001",
            "serious": "1",
            "patient": {
                "drug": [{"medicinalproduct": "DRUGHASH"}],
                "reaction": [{"reactionmeddrapt": "Rash"}],
            },
        }
        event1 = transform_faers_report(raw)
        event2 = transform_faers_report(raw)
        assert event1.report_hash == event2.report_hash


# ── Synthetic Generator Tests ─────────────────────────────────────────────────


class TestSyntheticGenerator:
    def test_generate_report(self) -> None:
        from pharos.ingestion.synthetic_generator import generate_report

        event = generate_report(drug_name="CARDIVEX", reaction_override="Sudden vision loss")
        assert event.drug.name == "CARDIVEX"
        assert event.reactions[0].event_type == "Sudden vision loss"
        assert event.serious is True
        assert event.source == "synthetic"

    def test_generate_signal_burst_count(self) -> None:
        from pharos.ingestion.synthetic_generator import generate_signal_burst

        events = generate_signal_burst(
            drug_name="CARDIVEX",
            reaction="Vision loss",
            count=20,
            cluster_countries=["JP", "KR"],
        )
        assert len(events) == 20

    def test_burst_cluster_dominance(self) -> None:
        """80% of reports should land in cluster countries."""
        from pharos.ingestion.synthetic_generator import generate_signal_burst

        cluster_countries = ["JP"]
        events = generate_signal_burst(
            drug_name="CARDIVEX",
            reaction="Vision loss",
            count=100,
            cluster_countries=cluster_countries,
        )
        in_cluster = sum(
            1 for e in events if e.geo and e.geo.country_code in cluster_countries
        )
        assert in_cluster >= 60  # At least 60% in JP cluster


# ── Report Generator Tests ────────────────────────────────────────────────────


class TestReportGenerator:
    def test_generate_medwatch(self, sample_signal: Signal, tmp_path) -> None:
        from pharos.reports.report_generator import ReportGenerator

        generator = ReportGenerator(output_dir=tmp_path)
        report = generator.generate(
            sample_signal,
            ReportType.MEDWATCH_3500A,
            related_report_ids=["RPT-001", "RPT-002"],
        )

        assert report.signal_id == "SIG-TEST001"
        assert report.drug_name == "CARDIVEX"
        assert report.report_type == ReportType.MEDWATCH_3500A
        assert "CARDIVEX" in report.content_text
        assert "6.7234" in report.content_text or "6.72" in report.content_text
        assert "CRITICAL" in report.content_text

    def test_generate_psur_section(self, sample_signal: Signal, tmp_path) -> None:
        from pharos.reports.report_generator import ReportGenerator

        generator = ReportGenerator(output_dir=tmp_path)
        report = generator.generate(sample_signal, ReportType.PSUR_SECTION)
        assert "PERIODIC SAFETY UPDATE" in report.content_text
        assert report.status == "draft"

    def test_generate_case_narrative(self, sample_signal: Signal, tmp_path) -> None:
        from pharos.reports.report_generator import ReportGenerator

        generator = ReportGenerator(output_dir=tmp_path)
        report = generator.generate(sample_signal, ReportType.CASE_NARRATIVE)
        assert "CASE NARRATIVE" in report.content_text
        assert "CARDIVEX" in report.content_text

    def test_generate_all_returns_three_reports(self, sample_signal: Signal, tmp_path) -> None:
        from pharos.reports.report_generator import ReportGenerator

        generator = ReportGenerator(output_dir=tmp_path)
        reports = generator.generate_all(sample_signal)
        assert len(reports) == 3
        report_types = {r.report_type for r in reports}
        assert ReportType.MEDWATCH_3500A in report_types
        assert ReportType.PSUR_SECTION in report_types
        assert ReportType.CASE_NARRATIVE in report_types

    def test_report_file_written(self, sample_signal: Signal, tmp_path) -> None:
        from pharos.reports.report_generator import ReportGenerator

        generator = ReportGenerator(output_dir=tmp_path)
        report = generator.generate(sample_signal, ReportType.MEDWATCH_3500A)
        pdf_path = report.pdf_path
        assert pdf_path is not None
        import os
        assert os.path.exists(pdf_path)


# ── Analyst Agent Severity Classification ────────────────────────────────────


class TestAnalystSeverityClassification:
    def setup_method(self) -> None:
        """Mock settings to avoid needing a .env file."""
        from unittest.mock import patch

        self.patcher = patch("pharos.agents.analyst_agent.get_settings")
        self.mock_settings = self.patcher.start()
        mock = MagicMock()
        mock.prr_critical_threshold = 5.0
        mock.prr_high_threshold = 2.0
        mock.prr_monitoring_threshold = 1.5
        mock.min_case_count = 3
        self.mock_settings.return_value = mock

    def teardown_method(self) -> None:
        self.patcher.stop()

    def test_classify_critical(self) -> None:
        from pharos.agents.analyst_agent import AnalystAgent

        agent = AnalystAgent()
        assert agent._classify_severity(6.5, 10) == Severity.CRITICAL
        assert agent._classify_severity(5.0, 5) == Severity.CRITICAL

    def test_classify_high(self) -> None:
        from pharos.agents.analyst_agent import AnalystAgent

        agent = AnalystAgent()
        assert agent._classify_severity(3.5, 5) == Severity.HIGH
        assert agent._classify_severity(2.0, 3) == Severity.HIGH

    def test_classify_monitoring(self) -> None:
        from pharos.agents.analyst_agent import AnalystAgent

        agent = AnalystAgent()
        assert agent._classify_severity(1.8, 2) == Severity.MONITORING

    def test_classify_none(self) -> None:
        from pharos.agents.analyst_agent import AnalystAgent

        agent = AnalystAgent()
        # PRR below monitoring threshold
        assert agent._classify_severity(1.2, 10) == Severity.NONE
        # Case count below minimum for HIGH
        assert agent._classify_severity(3.0, 2) == Severity.NONE


# ── Herald Slack Payload Tests ────────────────────────────────────────────────


class TestHeraldSlackPayload:
    def test_critical_payload_contains_drug(self, sample_signal: Signal) -> None:
        from pharos.agents.herald_agent import _build_slack_payload

        payload = _build_slack_payload(sample_signal, "RPT-MEDWATCH-001")
        payload_str = json.dumps(payload)
        assert "CARDIVEX" in payload_str
        assert "Sudden vision loss" in payload_str

    def test_payload_has_attachments(self, sample_signal: Signal) -> None:
        from pharos.agents.herald_agent import _build_slack_payload

        payload = _build_slack_payload(sample_signal)
        assert "attachments" in payload
        assert len(payload["attachments"]) > 0
        assert "color" in payload["attachments"][0]

    def test_critical_payload_color_red(self, sample_signal: Signal) -> None:
        """Critical signals must use red Slack attachment color."""
        from pharos.agents.herald_agent import _build_slack_payload

        assert sample_signal.severity == Severity.CRITICAL
        payload = _build_slack_payload(sample_signal)
        assert payload["attachments"][0]["color"] == "#FF0000"
