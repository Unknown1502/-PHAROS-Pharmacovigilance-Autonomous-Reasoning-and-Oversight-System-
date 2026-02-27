"""
PHAROS — SENTINEL Agent
Responsible for monitoring ingestion health, detecting volume anomalies,
and triggering downstream signal analysis when report thresholds are crossed.

This agent maps to the Elastic Agent Builder "SENTINEL" agent definition,
using the Elasticsearch Search tool to monitor report volumes and the
Elastic Workflows tool to trigger the ANALYST pipeline.
"""

from __future__ import annotations

import asyncio
from datetime import datetime, timedelta
from typing import Any, Dict, List, Optional

from loguru import logger

from pharos.config import get_settings
from pharos.es_client import INDEX_ADVERSE_EVENTS, INDEX_AUDIT_LOG, bulk_index, run_esql
from pharos.models import ActionAuditLog, ActionType, AdverseEvent, Severity
from pharos.ingestion.faers_ingestor import ingest_faers


class SentinelAgent:
    """
    SENTINEL monitors the adverse event index for volume spikes
    and routes reports to the ANALYST agent for signal detection.

    Elastic Agent Builder tool usage:
        - Search tool  : query the adverse_events index for recent report counts
        - Workflows    : trigger the analyst workflow when threshold is breached
    """

    AGENT_NAME = "PHAROS-SENTINEL"

    def __init__(self) -> None:
        self.settings = get_settings()

    # ── Volume Monitoring ─────────────────────────────────────────────────────

    async def check_ingestion_volume(
        self, drug_name: Optional[str] = None, window_hours: int = 24
    ) -> Dict[str, Any]:
        """
        Use ES|QL to count reports ingested in the last N hours,
        broken down by drug name and reaction type.
        This is the primary 'think' step of the SENTINEL agent.
        """
        drug_filter = ""
        if drug_name:
            drug_filter = f'| WHERE drug.name == "{drug_name.upper()}"'

        query = f"""
            FROM {INDEX_ADVERSE_EVENTS}
            | WHERE ingested_at >= NOW() - {window_hours * 60} minutes
            {drug_filter}
            | STATS
                report_count     = COUNT(*),
                unique_reactions = COUNT_DISTINCT(primary_reaction)
              BY drug.name
            | SORT report_count DESC
            | LIMIT 20
        """.strip()

        try:
            results = await run_esql(query)
            logger.info(
                f"SENTINEL volume check: {len(results)} drug groups found "
                f"in last {window_hours}h window."
            )
            return {"window_hours": window_hours, "drug_volumes": results}
        except Exception as exc:
            logger.error(f"SENTINEL volume check failed: {exc}")
            return {"window_hours": window_hours, "drug_volumes": [], "error": str(exc)}

    async def detect_volume_anomaly(
        self, drug_name: str, reaction: Optional[str] = None, threshold: int = 10
    ) -> Dict[str, Any]:
        """
        Compare report volume in the last 7 days vs the prior 83 days.
        A 3x increase over baseline is flagged as an anomaly.

        This represents the SENTINEL agent's reasoning step before calling
        the ANALYST agent.
        """
        drug_upper = drug_name.upper()
        reaction_filter = f'| WHERE primary_reaction LIKE "*{reaction}*"' if reaction else ""

        recent_query = f"""
            FROM {INDEX_ADVERSE_EVENTS}
            | WHERE drug.name == "{drug_upper}"
            | WHERE report_date >= NOW() - 7 days
            {reaction_filter}
            | STATS recent_count = COUNT(*)
        """.strip()

        baseline_query = f"""
            FROM {INDEX_ADVERSE_EVENTS}
            | WHERE drug.name == "{drug_upper}"
            | WHERE report_date >= NOW() - 90 days
            | WHERE report_date < NOW() - 7 days
            {reaction_filter}
            | STATS baseline_count = COUNT(*)
        """.strip()

        try:
            recent_results = await run_esql(recent_query)
            baseline_results = await run_esql(baseline_query)

            recent_count = recent_results[0]["recent_count"] if recent_results else 0
            baseline_raw = baseline_results[0]["baseline_count"] if baseline_results else 0
            # Normalise baseline to a 7-day equivalent
            baseline_7d = max(1, baseline_raw / (83 / 7))

            fold_change = recent_count / baseline_7d
            is_anomaly = recent_count >= threshold and fold_change >= 3.0

            result = {
                "drug_name": drug_upper,
                "reaction": reaction,
                "recent_7d_count": recent_count,
                "baseline_7d_equivalent": round(baseline_7d, 2),
                "fold_change": round(fold_change, 2),
                "is_anomaly": is_anomaly,
                "threshold": threshold,
            }

            if is_anomaly:
                logger.warning(
                    f"SENTINEL anomaly detected: {drug_upper} / {reaction} — "
                    f"{recent_count} reports in 7 days ({fold_change:.1f}x baseline)"
                )

            return result

        except Exception as exc:
            logger.error(f"SENTINEL anomaly detection failed: {exc}")
            return {"error": str(exc), "is_anomaly": False}

    # ── Ingestion Triggers ────────────────────────────────────────────────────

    async def run_scheduled_ingestion(
        self, drug_names: Optional[List[str]] = None, days_back: int = 7
    ) -> Dict[str, Any]:
        """
        Scheduled nightly FAERS ingestion with anomaly detection on completion.
        Called by the Elastic Workflow cron trigger.
        """
        logger.info(f"SENTINEL: Starting scheduled FAERS ingestion (days_back={days_back})")
        results = {}

        if drug_names:
            for drug in drug_names:
                summary = await ingest_faers(drug_name=drug, days_back=days_back, max_pages=5)
                results[drug] = summary
        else:
            summary = await ingest_faers(days_back=days_back, max_pages=10)
            results["all"] = summary

        logger.info(f"SENTINEL: Ingestion complete — {results}")
        return {"ingestion_results": results, "timestamp": datetime.utcnow().isoformat()}

    # ── Audit Logging ─────────────────────────────────────────────────────────

    async def _log_action(
        self,
        action_type: ActionType,
        destination: str,
        payload_summary: str,
        success: bool,
        signal_id: Optional[str] = None,
        drug_name: Optional[str] = None,
    ) -> None:
        log = ActionAuditLog(
            event_id=f"SENTINEL-{datetime.utcnow().strftime('%Y%m%d%H%M%S%f')}",
            agent=self.AGENT_NAME,
            action_type=action_type,
            signal_id=signal_id,
            drug_name=drug_name,
            destination=destination,
            payload_summary=payload_summary,
            success=success,
        )
        import json
        doc = json.loads(log.model_dump_json())
        doc["_id"] = log.event_id
        await bulk_index(INDEX_AUDIT_LOG, [doc])

    # ── Full Agent Run ────────────────────────────────────────────────────────

    async def run(
        self,
        drug_name: Optional[str] = None,
        ingest_fresh: bool = False,
        days_back: int = 7,
    ) -> Dict[str, Any]:
        """
        Full SENTINEL agent execution cycle:
        1. Optionally trigger fresh FAERS ingestion.
        2. Scan indexed reports for volume anomalies.
        3. Return anomaly summary for the ANALYST agent to act on.
        """
        logger.info("SENTINEL agent starting run.")

        step_results: Dict[str, Any] = {"agent": self.AGENT_NAME, "timestamp": datetime.utcnow().isoformat()}

        if ingest_fresh:
            ingestion = await self.run_scheduled_ingestion(
                drug_names=[drug_name] if drug_name else None,
                days_back=days_back,
            )
            step_results["ingestion"] = ingestion

        volume = await self.check_ingestion_volume(drug_name=drug_name)
        step_results["volume_check"] = volume

        anomalies = []
        if drug_name:
            anomaly = await self.detect_volume_anomaly(drug_name=drug_name)
            anomalies.append(anomaly)
            await self._log_action(
                action_type=ActionType.SLACK_ALERT,
                destination="analyst_pipeline",
                payload_summary=f"Anomaly scan for {drug_name}: is_anomaly={anomaly.get('is_anomaly')}",
                success=True,
                drug_name=drug_name,
            )

        step_results["anomalies"] = anomalies
        step_results["requires_analyst"] = any(a.get("is_anomaly") for a in anomalies)

        logger.info(f"SENTINEL run complete: {step_results}")
        return step_results
