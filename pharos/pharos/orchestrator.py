"""
PHAROS — Multi-Agent Orchestrator
Coordinates the four-agent pipeline:
  SENTINEL -> ANALYST -> SCRIBE -> HERALD

This is the top-level controller that the API, CLI, and Elastic Workflows
invoke to run a complete pharmacovigilance analysis cycle.
"""

from __future__ import annotations

import asyncio
from datetime import datetime
from typing import Any, Dict, List, Optional

from loguru import logger

from pharos.agents.analyst_agent import AnalystAgent
from pharos.agents.herald_agent import HeraldAgent
from pharos.agents.scribe_agent import ScribeAgent
from pharos.agents.sentinel_agent import SentinelAgent
from pharos.es_client import INDEX_ADVERSE_EVENTS, count_documents, ensure_indices_exist
from pharos.models import Signal, Severity


class PharosOrchestrator:
    """
    End-to-end pharmacovigilance pipeline orchestrator.

    Pipeline:
        1. SENTINEL  — ingestion health check + anomaly detection
        2. ANALYST   — PRR calculation + geo + temporal + similarity analysis
        3. SCRIBE    — regulatory report generation
        4. HERALD    — escalation dispatch (Slack, Jira, email)

    All four agents share the same Elasticsearch serverless backend.
    Agent outputs are passed directly between stages; all intermediate
    state is also persisted to Elasticsearch for auditability.
    """

    def __init__(self) -> None:
        self.sentinel = SentinelAgent()
        self.analyst = AnalystAgent()
        self.scribe = ScribeAgent()
        self.herald = HeraldAgent()

    async def run_full_pipeline(
        self,
        drug_name: str,
        event_type: Optional[str] = None,
        ingest_fresh: bool = False,
        days_back: int = 7,
        window_days: int = 90,
    ) -> Dict[str, Any]:
        """
        Execute the complete PHAROS pipeline end to end.

        Returns a structured dict containing outputs from all four agents
        and the final list of detected and dispatched signals.
        """
        started_at = datetime.utcnow()
        logger.info(
            f"PHAROS pipeline starting: drug={drug_name}, reaction={event_type}, "
            f"ingest_fresh={ingest_fresh}"
        )

        result: Dict[str, Any] = {
            "pipeline_id": f"RUN-{started_at.strftime('%Y%m%d%H%M%S')}",
            "drug_name": drug_name,
            "event_type": event_type,
            "started_at": started_at.isoformat(),
        }

        # ── Stage 1: SENTINEL ────────────────────────────────────────────────
        logger.info("Stage 1/4: SENTINEL — monitoring and ingestion")
        sentinel_output = await self.sentinel.run(
            drug_name=drug_name,
            ingest_fresh=ingest_fresh,
            days_back=days_back,
        )
        result["sentinel"] = sentinel_output

        requires_analyst = sentinel_output.get("requires_analyst", True)
        if not requires_analyst and not ingest_fresh:
            # No anomaly detected and no forced analysis — short-circuit
            logger.info("PHAROS: SENTINEL found no anomaly. Pipeline halted.")
            result["status"] = "no_anomaly"
            result["signals"] = []
            result["completed_at"] = datetime.utcnow().isoformat()
            return result

        # ── Stage 2: ANALYST ─────────────────────────────────────────────────
        logger.info("Stage 2/4: ANALYST — signal detection")
        signals: List[Signal] = await self.analyst.run(
            drug_name=drug_name,
            event_type=event_type,
            window_days=window_days,
        )
        result["analyst"] = {
            "signals_detected": len(signals),
            "signal_ids": [s.signal_id for s in signals],
            "severities": [s.severity.value for s in signals],
        }

        if not signals:
            logger.info("PHAROS: ANALYST found no actionable signals.")
            result["status"] = "no_signals"
            result["signals"] = []
            result["completed_at"] = datetime.utcnow().isoformat()
            return result

        # ── Stage 3: SCRIBE ──────────────────────────────────────────────────
        logger.info(f"Stage 3/4: SCRIBE — generating reports for {len(signals)} signal(s)")
        scribe_output = await self.scribe.run(signals)
        result["scribe"] = scribe_output

        # ── Stage 4: HERALD ──────────────────────────────────────────────────
        logger.info(f"Stage 4/4: HERALD — dispatching alerts for {len(signals)} signal(s)")
        herald_output = await self.herald.run(signals)
        result["herald"] = herald_output

        # ── Summary ──────────────────────────────────────────────────────────
        completed_at = datetime.utcnow()
        elapsed_seconds = (completed_at - started_at).total_seconds()

        result["status"] = "completed"
        result["signals"] = [
            {
                "signal_id": s.signal_id,
                "drug_name": s.drug_name,
                "event_type": s.event_type,
                "prr_score": s.prr_score,
                "case_count": s.case_count,
                "severity": s.severity.value,
                "geo_countries": (
                    s.geo_cluster.countries if s.geo_cluster else []
                ),
                "report_id": s.report_id,
            }
            for s in signals
        ]
        result["completed_at"] = completed_at.isoformat()
        result["elapsed_seconds"] = round(elapsed_seconds, 2)

        logger.info(
            f"PHAROS pipeline complete in {elapsed_seconds:.2f}s — "
            f"{len(signals)} signals detected and dispatched."
        )
        return result

    async def run_demo(
        self,
        drug_name: str = "CARDIVEX",
        reaction: str = "Sudden vision loss",
        inject_count: int = 50,
        cluster_countries: Optional[List[str]] = None,
    ) -> Dict[str, Any]:
        """
        Full end-to-end demo run:
        1. Inject synthetic signal burst into Elasticsearch
        2. Execute the full PHAROS pipeline
        3. Return comprehensive results for the demo video

        This is the single function you call during the live demonstration.
        """
        from pharos.ingestion.synthetic_generator import inject_demo_burst

        logger.info(
            f"PHAROS DEMO: Injecting {inject_count} synthetic reports for "
            f"{drug_name} / {reaction}"
        )

        # Inject the burst
        injection_result = await inject_demo_burst(
            drug_name=drug_name,
            reaction=reaction,
            count=inject_count,
            cluster_countries=cluster_countries or ["JP", "KR", "IN"],
        )

        logger.info(f"PHAROS DEMO: Injection complete — {injection_result}")

        # Short wait for Elasticsearch to index
        await asyncio.sleep(2)

        # Run the full pipeline
        pipeline_result = await self.run_full_pipeline(
            drug_name=drug_name,
            event_type=reaction,
            ingest_fresh=False,  # Already injected above
            window_days=90,
        )

        return {
            "demo": True,
            "injection": injection_result,
            "pipeline": pipeline_result,
        }

    async def get_system_status(self) -> Dict[str, Any]:
        """
        Return the current operational status of the PHAROS system.
        Called by the /status API endpoint and Kibana.
        """
        from pharos.es_client import (
            INDEX_AUDIT_LOG,
            INDEX_REGULATORY_REPORTS,
            INDEX_SIGNALS,
        )

        total_reports = await count_documents(INDEX_ADVERSE_EVENTS)
        active_signals = await count_documents(INDEX_SIGNALS)
        total_reg_reports = await count_documents(INDEX_REGULATORY_REPORTS)
        total_actions = await count_documents(INDEX_AUDIT_LOG)

        return {
            "status": "operational",
            "active_agents": ["SENTINEL", "ANALYST", "SCRIBE", "HERALD"],
            "indices": {
                "adverse_events": total_reports,
                "signals": active_signals,
                "regulatory_reports": total_reg_reports,
                "audit_log": total_actions,
            },
            "timestamp": datetime.utcnow().isoformat(),
        }
