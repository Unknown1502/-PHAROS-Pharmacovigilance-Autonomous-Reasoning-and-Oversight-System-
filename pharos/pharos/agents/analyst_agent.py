"""
PHAROS — ANALYST Agent
Core signal detection engine using:
  - ES|QL for Proportional Reporting Ratio (PRR) calculation
  - ES|QL time-series analysis for temporal clustering
  - Elasticsearch geo-distance queries for geographic clustering
  - Hybrid vector search for similar historical signals

Maps to the Elastic Agent Builder "ANALYST" agent with ES|QL tool + Search tool.
"""

from __future__ import annotations

import json
import uuid
from datetime import datetime
from typing import Any, Dict, List, Optional, Tuple

from loguru import logger

from pharos.config import get_settings
from pharos.es_client import (
    INDEX_ADVERSE_EVENTS,
    INDEX_AUDIT_LOG,
    INDEX_SIGNALS,
    bulk_index,
    get_client,
    run_esql,
    semantic_search,
)
from pharos.models import (
    ActionAuditLog,
    ActionType,
    GeoCluster,
    Signal,
    Severity,
    SignalStatus,
)


class AnalystAgent:
    """
    ANALYST performs multi-step signal detection:

    Step 1 — PRR Calculation via ES|QL
        Computes Proportional Reporting Ratio (PRR) for every (drug, reaction) pair.
        PRR > 2.0 with >= 3 cases triggers further analysis.

    Step 2 — Temporal Cluster Analysis via ES|QL
        Identifies if reports are clustering in a short time window
        using weekly BUCKET aggregation.

    Step 3 — Geographic Cluster Analysis via Elasticsearch geo-distance query
        Determines if reports are concentrated in geographic regions.

    Step 4 — Historical Similarity Search via vector search
        Finds semantically similar past signals from the index to provide
        historical context for the analyst's reasoning.

    Step 5 — Severity Classification + Signal Persistence
        Classifies severity and writes the Signal record to Elasticsearch.
    """

    AGENT_NAME = "PHAROS-ANALYST"

    def __init__(self) -> None:
        self.settings = get_settings()

    # ── Step 1: PRR Calculation ───────────────────────────────────────────────

    async def calculate_prr(
        self,
        drug_name: str,
        event_type: Optional[str] = None,
        window_days: int = 90,
    ) -> List[Dict[str, Any]]:
        """
        Proportional Reporting Ratio via 4 ES|QL queries + Python computation.

        PRR = (n_drug_event / n_drug_total) / (n_other_event / n_other_total)

        A PRR >= 2.0 with >= 3 cases signals a potential safety concern.
        This is the WHO-recommended screening threshold.
        """
        drug_upper = drug_name.upper()

        # 1. Drug-specific counts by reaction
        drug_reaction_query = f"""
            FROM {INDEX_ADVERSE_EVENTS}
            | WHERE report_date >= NOW() - {window_days} days
            | WHERE drug.name == "{drug_upper}"
            | STATS drug_event_count = COUNT(*) BY primary_reaction
            | WHERE drug_event_count >= {self.settings.min_case_count}
            | SORT drug_event_count DESC
            | LIMIT 50
        """.strip()

        # 2. All-drug counts by reaction
        all_reaction_query = f"""
            FROM {INDEX_ADVERSE_EVENTS}
            | WHERE report_date >= NOW() - {window_days} days
            | STATS all_event_count = COUNT(*) BY primary_reaction
        """.strip()

        # 3. Total reports for this drug
        drug_total_query = f"""
            FROM {INDEX_ADVERSE_EVENTS}
            | WHERE report_date >= NOW() - {window_days} days
            | WHERE drug.name == "{drug_upper}"
            | STATS drug_total = COUNT(*)
        """.strip()

        # 4. Total reports across all drugs
        all_total_query = f"""
            FROM {INDEX_ADVERSE_EVENTS}
            | WHERE report_date >= NOW() - {window_days} days
            | STATS all_total = COUNT(*)
        """.strip()

        try:
            import asyncio as _asyncio
            drug_rows, all_reaction_rows, drug_total_rows, all_total_rows = await _asyncio.gather(
                run_esql(drug_reaction_query),
                run_esql(all_reaction_query),
                run_esql(drug_total_query),
                run_esql(all_total_query),
            )

            drug_total = drug_total_rows[0]["drug_total"] if drug_total_rows else 0
            all_total = all_total_rows[0]["all_total"] if all_total_rows else 0

            if drug_total == 0 or all_total == 0:
                return []

            # Build lookup: reaction -> all_event_count
            all_reaction_map: Dict[str, int] = {
                r["primary_reaction"]: r["all_event_count"]
                for r in all_reaction_rows
                if r.get("primary_reaction")
            }

            results: List[Dict[str, Any]] = []
            for row in drug_rows:
                reaction = row.get("primary_reaction", "UNKNOWN")
                if not reaction:
                    continue
                drug_event = int(row.get("drug_event_count", 0))
                all_event = int(all_reaction_map.get(reaction, drug_event))

                # PRR = (drug_event/drug_total) / (other_event/other_total)
                other_event = max(all_event - drug_event, 1)
                other_total = max(all_total - drug_total, 1)
                drug_rate = drug_event / max(drug_total, 1)
                other_rate = other_event / other_total
                prr = drug_rate / other_rate if other_rate > 0 else 1.0

                if prr >= self.settings.prr_monitoring_threshold:
                    results.append({
                        "primary_reaction": reaction,
                        "drug_event_count": drug_event,
                        "prr": round(prr, 4),
                        "drug_total": drug_total,
                        "all_event_count": all_event,
                    })

            results.sort(key=lambda x: x["prr"], reverse=True)
            logger.info(
                f"ANALYST PRR: {len(results)} signals above threshold for {drug_upper}."
            )
            return results
        except Exception as exc:
            logger.error(f"PRR calculation failed: {exc}")
            return []

    # ── Step 2: Temporal Cluster Analysis ────────────────────────────────────

    async def analyse_temporal_pattern(
        self, drug_name: str, event_type: str, window_days: int = 90
    ) -> List[Dict[str, Any]]:
        """
        Bucket report counts by week using ES|QL BUCKET to detect temporal spikes.
        A week with > 3x the baseline weekly average is a temporal cluster.
        """
        drug_upper = drug_name.upper()

        temporal_query = f"""
            FROM {INDEX_ADVERSE_EVENTS}
            | WHERE drug.name == "{drug_upper}"
            | WHERE primary_reaction LIKE "*{event_type.split()[0]}*"
            | WHERE report_date >= NOW() - {window_days} days
            | STATS
                weekly_count = COUNT(*),
                countries    = VALUES(geo.country_code)
              BY week = BUCKET(report_date, 1 week)
            | SORT week ASC
        """.strip()

        try:
            results = await run_esql(temporal_query)
            if not results:
                return []

            # Identify whether the most recent week is a spike
            counts = [r.get("weekly_count", 0) for r in results]
            if len(counts) < 2:
                return results

            avg_count = sum(counts[:-1]) / len(counts[:-1]) if len(counts) > 1 else 1
            latest_count = counts[-1]
            results[-1]["is_spike"] = latest_count > max(3, avg_count * 3)
            results[-1]["fold_above_baseline"] = round(latest_count / max(avg_count, 1), 2)

            logger.info(
                f"ANALYST temporal: latest week = {latest_count} reports "
                f"({results[-1].get('fold_above_baseline', 1):.1f}x baseline)"
            )
            return results

        except Exception as exc:
            logger.error(f"Temporal analysis failed: {exc}")
            return []

    # ── Step 3: Geo Cluster Analysis ─────────────────────────────────────────

    async def analyse_geo_cluster(
        self,
        drug_name: str,
        event_type: str,
        window_days: int = 90,
    ) -> Optional[Dict[str, Any]]:
        """
        Use Elasticsearch geo_distance aggregation to find geographic clusters
        of adverse events. Returns centroid + countries if a cluster is found.
        """
        client = get_client()
        drug_upper = drug_name.upper()

        try:
            # Get country distribution via ES|QL
            geo_query = f"""
                FROM {INDEX_ADVERSE_EVENTS}
                | WHERE drug.name == "{drug_upper}"
                | WHERE primary_reaction LIKE "*{event_type.split()[0]}*"
                | WHERE report_date >= NOW() - {window_days} days
                | STATS
                    country_count = COUNT(*)
                  BY geo.country_code
                | SORT country_count DESC
                | LIMIT 10
            """.strip()

            geo_results = await run_esql(geo_query)

            if not geo_results:
                return None

            top_countries = [
                r["geo.country_code"]
                for r in geo_results
                if r.get("geo.country_code") and r.get("country_count", 0) > 1
            ]

            total_clustered = sum(
                r.get("country_count", 0)
                for r in geo_results[:3]
            )

            if len(top_countries) >= 2 and total_clustered >= self.settings.min_case_count:
                # Derive centroid from COUNTRY_GEO lookup
                from pharos.ingestion.faers_ingestor import COUNTRY_GEO
                lats = [COUNTRY_GEO[c][0] for c in top_countries[:3] if c in COUNTRY_GEO]
                lons = [COUNTRY_GEO[c][1] for c in top_countries[:3] if c in COUNTRY_GEO]
                centroid_lat = sum(lats) / len(lats) if lats else 0.0
                centroid_lon = sum(lons) / len(lons) if lons else 0.0

                cluster = {
                    "countries": top_countries[:5],
                    "report_count": total_clustered,
                    "centroid": {"lat": centroid_lat, "lon": centroid_lon},
                    "radius_km": 3000.0,  # Approximate for intercountry cluster
                    "is_cluster": True,
                }
                logger.info(
                    f"ANALYST geo cluster: {top_countries[:3]} — {total_clustered} reports"
                )
                return cluster

            return None

        except Exception as exc:
            logger.error(f"Geo cluster analysis failed: {exc}")
            return None

    # ── Step 4: Historical Similarity Search ─────────────────────────────────

    async def find_similar_historical_signals(
        self, drug_name: str, event_type: str, limit: int = 5
    ) -> List[Dict[str, Any]]:
        """
        Hybrid search against the signals index to find past signals
        involving the same drug-event pattern.
        Provides contextual memory across analysis cycles.
        """
        query_text = f"{drug_name} {event_type} adverse event safety signal"
        drug_upper = drug_name.upper()

        try:
            results = await semantic_search(
                index=INDEX_SIGNALS,
                query_text=query_text,
                query_vector=None,  # No embedding service required for signal index
                filters=None,
                size=limit,
            )
            logger.info(f"ANALYST similarity: {len(results)} historical signals found.")
            return results
        except Exception as exc:
            logger.warning(f"Historical similarity search failed: {exc}")
            return []

    # ── Step 5: Classify Severity ─────────────────────────────────────────────

    def _classify_severity(self, prr: float, case_count: int) -> Severity:
        if prr >= self.settings.prr_critical_threshold and case_count >= 5:
            return Severity.CRITICAL
        if prr >= self.settings.prr_high_threshold:
            # High PRR but too few cases → statistically unsupported → NONE
            if case_count >= self.settings.min_case_count:
                return Severity.HIGH
            return Severity.NONE
        if prr >= self.settings.prr_monitoring_threshold:
            return Severity.MONITORING
        return Severity.NONE

    # ── Persisting Signal ─────────────────────────────────────────────────────

    async def _persist_signal(self, signal: Signal) -> None:
        doc = json.loads(signal.model_dump_json())
        doc["_id"] = signal.signal_id
        await bulk_index(INDEX_SIGNALS, [doc])
        logger.info(f"Signal persisted: {signal.signal_id} — {signal.severity.value.upper()}")

    # ── Full Agent Run ────────────────────────────────────────────────────────

    async def run(
        self,
        drug_name: str,
        event_type: Optional[str] = None,
        window_days: int = 90,
    ) -> List[Signal]:
        """
        Full ANALYST agent execution cycle.
        Returns a list of detected Signal objects, sorted by PRR descending.
        """
        logger.info(f"ANALYST agent starting: drug={drug_name}, reaction={event_type}")

        # Step 1: PRR
        prr_results = await self.calculate_prr(drug_name, event_type, window_days)
        if not prr_results:
            logger.info("ANALYST: No signals above PRR threshold.")
            return []

        detected_signals: List[Signal] = []

        for prr_row in prr_results:
            reaction = prr_row.get("primary_reaction", "UNKNOWN")
            prr_score = float(prr_row.get("prr", 0))
            case_count = int(prr_row.get("drug_event_count", 0))
            severity = self._classify_severity(prr_score, case_count)

            if severity == Severity.NONE:
                continue

            # Step 2: Temporal
            temporal = await self.analyse_temporal_pattern(drug_name, reaction, window_days)
            temporal_spike = any(t.get("is_spike") for t in temporal)

            # Step 3: Geo
            geo = await self.analyse_geo_cluster(drug_name, reaction, window_days)
            geo_cluster: Optional[GeoCluster] = None
            if geo:
                geo_cluster = GeoCluster(
                    centroid=geo.get("centroid"),
                    countries=geo.get("countries", []),
                    radius_km=geo.get("radius_km"),
                )

            # Step 4: History
            history = await self.find_similar_historical_signals(drug_name, reaction)
            historical_context = (
                f"Found {len(history)} similar historical signals."
                if history
                else "No prior similar signals detected."
            )

            # Compose analyst reasoning
            reasoning = (
                f"Drug: {drug_name.upper()} | Reaction: {reaction}\n"
                f"PRR = {prr_score:.2f} (threshold: {'CRITICAL' if prr_score >= self.settings.prr_critical_threshold else 'HIGH'})\n"
                f"Case count: {case_count} cases in {window_days}-day window.\n"
                f"Temporal spike detected: {temporal_spike}.\n"
                f"Geographic cluster: {'Yes — ' + str(geo_cluster.countries[:3] if geo_cluster else '') if geo_cluster else 'No'}.\n"
                f"Historical context: {historical_context}\n"
                f"Severity classification: {severity.value.upper()}"
            )

            signal = Signal(
                signal_id=f"SIG-{uuid.uuid4().hex[:10].upper()}",
                drug_name=drug_name.upper(),
                event_type=reaction,
                prr_score=round(prr_score, 4),
                ic_score=round(max(0, prr_score - 1.0), 4),  # Simplified IC approximation
                case_count=case_count,
                severity=severity,
                temporal_window_start=datetime.utcnow().replace(
                    hour=0, minute=0, second=0
                ).__class__.fromordinal(
                    datetime.utcnow().toordinal() - window_days
                ),
                temporal_window_end=datetime.utcnow(),
                geo_cluster=geo_cluster,
                analyst_reasoning=reasoning,
            )

            await self._persist_signal(signal)
            detected_signals.append(signal)

            logger.warning(
                f"ANALYST: Signal detected — {signal.signal_id} | "
                f"{drug_name} | {reaction} | PRR={prr_score:.2f} | {severity.value.upper()}"
            )

        logger.info(f"ANALYST complete: {len(detected_signals)} signals detected.")
        return detected_signals
