"""
PHAROS — SCRIBE Agent
Orchestrates the generation of regulatory reports from confirmed signals
and persists them to Elasticsearch for audit and downstream retrieval.

Maps to the Elastic Agent Builder "SCRIBE" agent using:
    - Search tool   : retrieve all related adverse event reports for a signal
    - Workflows     : trigger report generation upon signal confirmation
"""

from __future__ import annotations

import json
from datetime import datetime
from typing import Any, Dict, List, Optional

from loguru import logger

from pharos.config import get_settings
from pharos.es_client import (
    INDEX_ADVERSE_EVENTS,
    INDEX_AUDIT_LOG,
    INDEX_REGULATORY_REPORTS,
    INDEX_SIGNALS,
    bulk_index,
    get_client,
    run_esql,
)
from pharos.models import (
    ActionAuditLog,
    ActionType,
    RegulatoryReport,
    ReportType,
    Signal,
    SignalStatus,
)
from pharos.reports.report_generator import ReportGenerator


class ScribeAgent:
    """
    SCRIBE performs automated regulatory document generation:

    Step 1 — Retrieve all supporting case reports for the signal (Search tool)
    Step 2 — Generate MedWatch 3500A, PSUR section, Case Narrative
    Step 3 — Persist reports to Elasticsearch (regulatory_reports index)
    Step 4 — Update signal status to UNDER_REVIEW
    Step 5 — Log the report generation to the audit log
    """

    AGENT_NAME = "PHAROS-SCRIBE"

    def __init__(self) -> None:
        self.settings = get_settings()
        self.generator = ReportGenerator()

    # ── Step 1: Retrieve Supporting Reports ──────────────────────────────────

    async def fetch_supporting_report_ids(
        self, signal: Signal, limit: int = 100
    ) -> List[str]:
        """
        Use ES|QL to retrieve report IDs that match the signal's
        drug and event type within the signal's temporal window.
        This represents the SCRIBE agent using the Search tool.
        """
        drug_upper = signal.drug_name.upper()
        event_keyword = signal.event_type.split()[0]

        query = f"""
            FROM {INDEX_ADVERSE_EVENTS}
            | WHERE drug.name == "{drug_upper}"
            | WHERE primary_reaction LIKE "*{event_keyword}*"
            | WHERE serious == true
            | SORT report_date DESC
            | KEEP report_id
            | LIMIT {limit}
        """.strip()

        try:
            results = await run_esql(query)
            ids = [r["report_id"] for r in results if r.get("report_id")]
            logger.info(
                f"SCRIBE: Found {len(ids)} supporting reports for signal {signal.signal_id}"
            )
            return ids
        except Exception as exc:
            logger.error(f"SCRIBE: Failed to fetch supporting reports: {exc}")
            return []

    # ── Step 2 + 3: Generate and Persist Reports ─────────────────────────────

    async def generate_and_persist(self, signal: Signal) -> List[RegulatoryReport]:
        """
        Generate all regulatory report types and index them into Elasticsearch.
        """
        related_ids = await self.fetch_supporting_report_ids(signal)

        # Generate reports (CPU-bound, run synchronously — acceptable for demo scale)
        reports = self.generator.generate_all(signal, related_ids)

        # Persist each report to Elasticsearch
        docs: List[Dict[str, Any]] = []
        for report in reports:
            doc = json.loads(report.model_dump_json())
            doc["_id"] = report.report_id
            docs.append(doc)

        if docs:
            result = await bulk_index(INDEX_REGULATORY_REPORTS, docs)
            logger.info(
                f"SCRIBE: Persisted {result['indexed']} reports to Elasticsearch "
                f"for signal {signal.signal_id}"
            )

        return reports

    # ── Step 4: Update Signal Status ─────────────────────────────────────────

    async def update_signal_status(
        self, signal_id: str, new_status: SignalStatus
    ) -> None:
        """Update a signal's status in the signals index."""
        client = get_client()
        try:
            await client.update(
                index=INDEX_SIGNALS,
                id=signal_id,
                body={"doc": {"status": new_status.value}},
            )
            logger.info(f"SCRIBE: Signal {signal_id} status -> {new_status.value}")
        except Exception as exc:
            logger.error(f"SCRIBE: Failed to update signal status: {exc}")

    # ── Step 5: Audit Logging ─────────────────────────────────────────────────

    async def _log_action(
        self, signal: Signal, reports: List[RegulatoryReport], success: bool
    ) -> None:
        log = ActionAuditLog(
            event_id=f"SCRIBE-{signal.signal_id}-{datetime.utcnow().strftime('%Y%m%d%H%M%S')}",
            agent=self.AGENT_NAME,
            action_type=ActionType.REPORT_GENERATED,
            signal_id=signal.signal_id,
            drug_name=signal.drug_name,
            severity=signal.severity,
            destination="elasticsearch:regulatory_reports",
            payload_summary=(
                f"Generated {len(reports)} reports for signal {signal.signal_id}: "
                + ", ".join(r.report_type.value for r in reports)
            ),
            success=success,
        )
        doc = json.loads(log.model_dump_json())
        doc["_id"] = log.event_id
        await bulk_index(INDEX_AUDIT_LOG, [doc])

    # ── Full Agent Run ────────────────────────────────────────────────────────

    async def run(self, signals: List[Signal]) -> Dict[str, Any]:
        """
        Full SCRIBE agent execution cycle.
        Processes each confirmed signal and generates regulatory reports.
        """
        logger.info(f"SCRIBE agent starting: processing {len(signals)} signals.")

        all_reports: List[RegulatoryReport] = []
        failures = 0

        for signal in signals:
            try:
                reports = await self.generate_and_persist(signal)
                await self.update_signal_status(signal.signal_id, SignalStatus.UNDER_REVIEW)

                # Attach first report ID back to signal for HERALD reference
                if reports:
                    signal.report_id = reports[0].report_id

                await self._log_action(signal, reports, success=True)
                all_reports.extend(reports)

            except Exception as exc:
                logger.error(f"SCRIBE: Failed for signal {signal.signal_id}: {exc}")
                await self._log_action(signal, [], success=False)
                failures += 1

        logger.info(
            f"SCRIBE complete: {len(all_reports)} reports generated, "
            f"{failures} failures."
        )

        return {
            "agent": self.AGENT_NAME,
            "reports_generated": len(all_reports),
            "signals_processed": len(signals),
            "failures": failures,
            "report_ids": [r.report_id for r in all_reports],
        }
