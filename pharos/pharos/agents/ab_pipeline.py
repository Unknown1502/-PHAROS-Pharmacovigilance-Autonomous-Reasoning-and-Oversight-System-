"""
PHAROS Agent Builder Pipeline
------------------------------
End-to-end pharmacovigilance pipeline powered by Elastic Agent Builder.

Each PHAROS stage delegates intelligence and ES|QL analytics to a dedicated
Kibana Agent Builder agent instead of running raw ES|QL in Python.

Architecture:
    Python Orchestrator (this file)
        └─► Kibana Agent Builder /converse
                └─► LLM (Elastic Managed LLM)
                        ├─► pharos-volume-monitor  (ES|QL tool)
                        ├─► pharos-prr-drug-reactions (ES|QL tool)
                        ├─► pharos-adverse-search  (index_search tool)
                        └─► ... (other tools as needed)

Compliance:
    Uses Elastic Agent Builder as the reasoning framework per hackathon rules.
    No OpenAI key required — Elastic's Managed LLM handles reasoning.
"""

from __future__ import annotations

import json
import re
import uuid
from datetime import datetime
from pathlib import Path
from typing import Any, Optional

from loguru import logger

from pharos.kibana_client import get_kibana_client
from pharos.models import GeoCluster, RegulatoryReport, ReportType, Severity, Signal, SignalStatus
from pharos.es_client import (
    INDEX_ADVERSE_EVENTS,
    INDEX_AUDIT_LOG,
    INDEX_REGULATORY_REPORTS,
    INDEX_SIGNALS,
    bulk_index,
)

# ─────────────────────────────────────────────────────────────────────────────
# JSON extraction helper
# ─────────────────────────────────────────────────────────────────────────────


def _extract_json(text: str) -> Any:
    """
    Extract JSON from an Agent Builder response.
    Handles raw JSON, markdown code blocks, and partial text wrapping.
    """
    if not text:
        return None

    # Try parsing as-is first
    try:
        return json.loads(text.strip())
    except json.JSONDecodeError:
        pass

    # Strip markdown code fences: ```json ... ``` or ``` ... ```
    fenced = re.search(r"```(?:json)?\s*([\s\S]+?)\s*```", text)
    if fenced:
        try:
            return json.loads(fenced.group(1))
        except json.JSONDecodeError:
            pass

    # Find the first {...} or [...] block in the response
    for match in re.finditer(r"(\{[\s\S]*\}|\[[\s\S]*\])", text):
        try:
            return json.loads(match.group(0))
        except json.JSONDecodeError:
            continue

    logger.warning(f"_extract_json: could not parse response: {text[:200]}")
    return None


# ─────────────────────────────────────────────────────────────────────────────
# Stage 1 — SENTINEL via Agent Builder
# ─────────────────────────────────────────────────────────────────────────────


async def run_sentinel(drug_name: str, reaction: Optional[str] = None) -> dict:
    """
    Calls the pharos-sentinel Agent Builder agent to detect volume anomalies.

    The agent uses:
      - pharos-volume-monitor (ES|QL): report counts by drug in last 24h
      - pharos-reaction-spike (ES|QL): drug-reaction pair spikes over 7 days

    Returns a dict with volume_alerts and reaction_spikes.
    """
    kb = get_kibana_client()

    context = f"Focus on drug: {drug_name.upper()}"
    if reaction:
        context += f", reaction: {reaction}"

    message = (
        f"Check for volume anomalies in the adverse event database. {context}. "
        f"Use your tools to query the data, then return JSON with volume_alerts "
        f"and reaction_spikes. Look for drugs with >50 reports in the last 24 hours."
    )

    logger.info(f"SENTINEL (Agent Builder): querying pharos-sentinel for {drug_name}")
    raw = await kb.converse("pharos-sentinel", message)

    result = _extract_json(raw)
    if not result:
        logger.warning("SENTINEL: Agent Builder response could not be parsed as JSON")
        result = {
            "volume_alerts": [],
            "reaction_spikes": [],
            "summary": raw[:500] if raw else "No response",
        }

    logger.info(
        f"SENTINEL (Agent Builder): {len(result.get('volume_alerts', []))} volume alerts, "
        f"{len(result.get('reaction_spikes', []))} reaction spikes"
    )
    return result


# ─────────────────────────────────────────────────────────────────────────────
# Stage 2 — ANALYST via Agent Builder
# ─────────────────────────────────────────────────────────────────────────────


async def run_analyst(drug_name: str, reaction: Optional[str] = None) -> list[Signal]:
    """
    Calls the pharos-analyst Agent Builder agent to calculate PRR and detect signals.

    The agent uses:
      - pharos-prr-drug-reactions (ES|QL): per-drug reaction counts
      - pharos-prr-all-reactions  (ES|QL): population baseline
      - pharos-prr-totals         (ES|QL): total count denominators

    It computes PRR internally (instructed in system prompt) and returns signals as JSON.
    Results are persisted to pharos-signals index.
    """
    kb = get_kibana_client()

    context = f"Focus on drug: {drug_name.upper()}"
    if reaction:
        context += f" and especially watch for reaction: {reaction}"

    message = (
        f"Calculate the Proportional Reporting Ratio (PRR) for adverse drug events. "
        f"{context}. "
        f"Query your tools to get the drug-reaction counts, all-drug baseline counts, "
        f"and drug totals. Then compute PRR = (drug_reaction/drug_total) / "
        f"(other_drugs_reaction/other_drugs_total) for each reaction with at least 3 cases. "
        f"Return JSON with a 'signals' array. Include only reactions with PRR >= 2.0. "
        f"Classify severity as CRITICAL (PRR>=10, cases>=20), HIGH (PRR>=5, cases>=10), "
        f"or MONITORING (PRR>=2, cases>=3)."
    )

    logger.info(f"ANALYST (Agent Builder): querying pharos-analyst for {drug_name}")
    raw = await kb.converse("pharos-analyst", message)

    result = _extract_json(raw)
    signals: list[Signal] = []

    if not result or "signals" not in result:
        logger.warning(
            "ANALYST: Agent Builder response did not contain 'signals' key — "
            f"raw: {(raw or '')[:300]}"
        )
        return signals

    for item in result.get("signals", []):
        try:
            drug = str(item.get("drug_name", drug_name)).upper()
            rxn = str(item.get("reaction", "UNKNOWN"))
            prr = float(item.get("prr", 0))
            cases = int(item.get("case_count", 0))
            sev_str = str(item.get("severity", "MONITORING")).upper()
            analysis = str(item.get("analysis", ""))

            try:
                severity = Severity(sev_str.lower())
            except ValueError:
                severity = Severity.MONITORING

            signal = Signal(
                signal_id=f"SIG-{uuid.uuid4().hex[:10].upper()}",
                drug_name=drug,
                event_type=rxn,
                prr_score=round(prr, 4),
                ic_score=round(max(0, prr - 1.0), 4),
                case_count=cases,
                severity=severity,
                temporal_window_start=datetime.utcnow().replace(
                    hour=0, minute=0, second=0, microsecond=0
                ),
                temporal_window_end=datetime.utcnow(),
                geo_cluster=GeoCluster(countries=[], centroid={"lat": 0, "lon": 0}, radius_km=0),
                analyst_reasoning=(
                    f"[via Elastic Agent Builder] {analysis}"
                ),
                status=SignalStatus.DETECTED,
            )
            signals.append(signal)
            logger.info(
                f"ANALYST (Agent Builder): signal detected → "
                f"{signal.signal_id} | {drug} | {rxn} | PRR={prr:.2f} | {sev_str}"
            )
        except Exception as exc:
            logger.error(f"ANALYST: Failed to parse signal item {item}: {exc}")
            continue

        # Persist separately — don't let ES connection errors lose the signal
        try:
            doc = json.loads(signal.model_dump_json())
            doc["_id"] = signal.signal_id
            await bulk_index(INDEX_SIGNALS, [doc])
        except Exception as exc:
            logger.warning(f"ANALYST: Signal {signal.signal_id} not persisted (will continue): {exc}")

    return signals


# ─────────────────────────────────────────────────────────────────────────────
# Stage 3 — SCRIBE via Agent Builder
# ─────────────────────────────────────────────────────────────────────────────


async def _scribe_one(kb: Any, signal: Signal, reports_dir: Path) -> list[RegulatoryReport]:
    """Generate reports for a single signal — called in parallel via asyncio.gather."""
    message = (
        f"Generate all three regulatory documents for this safety signal:\n"
        f"  Drug: {signal.drug_name}\n"
        f"  Reaction: {signal.event_type}\n"
        f"  PRR: {signal.prr_score:.2f}\n"
        f"  Case Count: {signal.case_count}\n"
        f"  Severity: {signal.severity.value.upper()}\n"
        f"  Signal ID: {signal.signal_id}\n\n"
        f"Use your pharos-signal-cases tool to retrieve supporting cases. "
        f"Then return JSON with medwatch, psur_section, and case_narrative fields."
    )
    logger.info(f"SCRIBE (Agent Builder): generating reports for {signal.signal_id}")
    raw = await kb.converse("pharos-scribe", message)
    result = _extract_json(raw)
    if not result:
        logger.warning(f"SCRIBE: Could not parse JSON for {signal.signal_id}, using raw text")
        result = {
            "medwatch": raw or "Report content unavailable.",
            "psur_section": raw or "Report content unavailable.",
            "case_narrative": raw or "Report content unavailable.",
        }

    doc_map = {
        "MEDWATCH": result.get("medwatch", ""),
        "PSUR_SECTION": result.get("psur_section", ""),
        "CASE_NARRATIVE": result.get("case_narrative", ""),
    }
    report_type_map = {
        "MEDWATCH": ReportType.MEDWATCH_3500A,
        "PSUR_SECTION": ReportType.PSUR_SECTION,
        "CASE_NARRATIVE": ReportType.CASE_NARRATIVE,
    }
    signal_reports: list[RegulatoryReport] = []
    for rtype_str, content in doc_map.items():
        if not content:
            continue
        report = RegulatoryReport(
            report_id=f"RPT-AB-{rtype_str[:3]}-{signal.signal_id}",
            signal_id=signal.signal_id,
            drug_name=signal.drug_name,
            event_type=signal.event_type,
            report_type=report_type_map[rtype_str],
            content_text=content,
            generated_by="pharos-scribe (Elastic Agent Builder)",
        )
        signal_reports.append(report)
        _write_report_file(reports_dir, report)

    # Bulk index (non-fatal)
    if signal_reports:
        try:
            docs = [json.loads(r.model_dump_json()) | {"_id": r.report_id} for r in signal_reports]
            idx = await bulk_index(INDEX_REGULATORY_REPORTS, docs)
            logger.info(f"SCRIBE: {idx['indexed']} reports persisted for {signal.signal_id}")
        except Exception as exc:
            logger.warning(f"SCRIBE: ES persistence skipped for {signal.signal_id}: {exc}")

    return signal_reports


async def run_scribe(signals: list[Signal]) -> list[RegulatoryReport]:
    """
    Calls the pharos-scribe Agent Builder agent to generate regulatory reports.
    All signals are processed in parallel via asyncio.gather for minimum latency.
    """
    if not signals:
        return []
    kb = get_kibana_client()
    reports_dir = _ensure_reports_dir()
    # Fire all signal report requests simultaneously
    import asyncio as _aio
    results = await _aio.gather(
        *[_scribe_one(kb, sig, reports_dir) for sig in signals],
        return_exceptions=True,
    )
    all_reports: list[RegulatoryReport] = []
    for sig, res in zip(signals, results):
        if isinstance(res, Exception):
            logger.error(f"SCRIBE: Failed for {sig.signal_id}: {res}")
        else:
            all_reports.extend(res)
    return all_reports


# ─────────────────────────────────────────────────────────────────────────────
# Stage 4 — HERALD via Agent Builder
# ─────────────────────────────────────────────────────────────────────────────


async def _herald_one(kb: Any, signal: Signal) -> dict:
    """Route alerts for a single signal — called in parallel via asyncio.gather."""
    message = (
        f"Create escalation alerts for this safety signal:\n"
        f"  Signal ID: {signal.signal_id}\n"
        f"  Drug: {signal.drug_name}\n"
        f"  Reaction: {signal.event_type}\n"
        f"  PRR: {signal.prr_score:.2f}\n"
        f"  Cases: {signal.case_count}\n"
        f"  Severity: {signal.severity.value.upper()}\n\n"
        f"Apply the escalation matrix and return JSON with channels, "
        f"slack_message, jira_title, jira_description, email_subject, "
        f"email_body, regulatory_clock_started, and escalation_rationale."
    )
    logger.info(
        f"HERALD (Agent Builder): routing alert for {signal.signal_id} [{signal.severity.value.upper()}]"
    )
    raw = await kb.converse("pharos-herald", message)
    result = _extract_json(raw)
    if not result:
        result = {
            "channels": [],
            "slack_message": raw or "",
            "jira_title": f"[{signal.severity.value.upper()}] {signal.drug_name} — {signal.event_type}",
            "email_subject": f"PHAROS Alert: {signal.drug_name} safety signal",
            "regulatory_clock_started": (signal.severity == Severity.CRITICAL),
            "escalation_rationale": "Agent Builder response could not be parsed.",
        }

    dispatch = {
        "signal_id": signal.signal_id,
        "drug_name": signal.drug_name,
        "severity": signal.severity.value.upper(),
        **result,
    }
    logger.info(
        f"HERALD (Agent Builder): dispatched → {signal.signal_id} | "
        f"channels={result.get('channels', [])} | "
        f"regulatory_clock={result.get('regulatory_clock_started', False)}"
    )
    # Audit log
    audit_doc = {
        "_id": f"HERALD-AB-{signal.signal_id}-{datetime.utcnow().strftime('%Y%m%d%H%M%S')}",
        "@timestamp": datetime.utcnow().isoformat(),
        "agent": "PHAROS-HERALD",
        "action_type": "alert_dispatched",
        "signal_id": signal.signal_id,
        "drug_name": signal.drug_name,
        "severity": signal.severity.value,
        "channels": result.get("channels", []),
        "regulatory_clock_started": result.get("regulatory_clock_started", False),
        "success": True,
    }
    try:
        await bulk_index(INDEX_AUDIT_LOG, [audit_doc])
    except Exception as exc:
        logger.warning(f"HERALD: Audit log not persisted for {signal.signal_id}: {exc}")

    return dispatch


async def run_herald(signals: list[Signal]) -> list[dict]:
    """
    Calls the pharos-herald Agent Builder agent to format escalation alerts.
    All signals are processed in parallel via asyncio.gather for minimum latency.
    """
    if not signals:
        return []
    kb = get_kibana_client()
    import asyncio as _aio
    results = await _aio.gather(
        *[_herald_one(kb, sig) for sig in signals],
        return_exceptions=True,
    )
    dispatches: list[dict] = []
    for sig, res in zip(signals, results):
        if isinstance(res, Exception):
            logger.error(f"HERALD: Failed for {sig.signal_id}: {res}")
        else:
            dispatches.append(res)
    return dispatches


# ─────────────────────────────────────────────────────────────────────────────
# Utility helpers
# ─────────────────────────────────────────────────────────────────────────────


def _ensure_reports_dir() -> Path:
    rdir = Path("reports") / "generated"
    rdir.mkdir(parents=True, exist_ok=True)
    return rdir


def _write_report_file(reports_dir: Path, report: RegulatoryReport) -> None:
    fname = f"{report.report_id}.txt"
    try:
        (reports_dir / fname).write_text(report.content_text, encoding="utf-8")
        logger.info(f"SCRIBE: Report saved → {reports_dir / fname}")
    except Exception as exc:
        logger.error(f"SCRIBE: Failed to write report file: {exc}")
