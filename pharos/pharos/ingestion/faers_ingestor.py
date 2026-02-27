"""
PHAROS — FDA FAERS Adverse Event Ingestion Pipeline
Fetches public adverse event reports from the FDA openFDA API and indexes
them into Elasticsearch for downstream signal detection.

Reference: https://open.fda.gov/apis/drug/event/
Rate limit : 240 requests/minute (unauthenticated), 1,000/minute (with key).
"""

from __future__ import annotations

import asyncio
import hashlib
import json
from datetime import date, datetime, timedelta
from typing import Any, Dict, List, Optional, Tuple
from uuid import uuid4

import aiohttp
from loguru import logger
from tenacity import retry, stop_after_attempt, wait_exponential

from pharos.config import get_settings
from pharos.es_client import INDEX_ADVERSE_EVENTS, bulk_index, ensure_indices_exist
from pharos.models import (
    AdverseEvent,
    DrugInfo,
    GeoInfo,
    PatientInfo,
    ReactionInfo,
    SignalFlags,
)

# Country code → geo coordinates lookup (top-20 reporting countries)
COUNTRY_GEO: Dict[str, Tuple[float, float]] = {
    "US": (37.09, -95.71),
    "DE": (51.17, 10.45),
    "GB": (55.38, -3.44),
    "FR": (46.23, 2.21),
    "JP": (36.20, 138.25),
    "CA": (56.13, -106.35),
    "AU": (-25.27, 133.78),
    "IT": (41.87, 12.57),
    "BR": (-14.24, -51.93),
    "NL": (52.13, 5.29),
    "ES": (40.46, -3.75),
    "CH": (46.82, 8.23),
    "SE": (60.13, 18.64),
    "DK": (56.26, 9.50),
    "IN": (20.59, 78.96),
    "KR": (35.91, 127.77),
    "MX": (23.63, -102.55),
    "AR": (-38.42, -63.62),
    "ZA": (-30.56, 22.94),
    "CN": (35.86, 104.20),
}


# ── Transform ─────────────────────────────────────────────────────────────────


def _build_narrative(raw: Dict[str, Any]) -> str:
    """Construct a clinical narrative from raw FAERS fields."""
    drug_name = "Unknown drug"
    drugs = raw.get("patient", {}).get("drug", [])
    if drugs:
        drug_name = drugs[0].get("medicinalproduct", "Unknown drug")

    reaction_list = ", ".join(
        r.get("reactionmeddrapt", "unknown")
        for r in raw.get("patient", {}).get("reaction", [])
    )
    patient = raw.get("patient", {})
    age = patient.get("patientonsetage", "unknown")
    sex_code = patient.get("patientsex", "0")
    sex_map = {"1": "male", "2": "female", "0": "unknown"}
    sex = sex_map.get(str(sex_code), "unknown")

    return (
        f"Patient ({sex}, age {age}) received {drug_name}. "
        f"Adverse reactions reported: {reaction_list}. "
        f"Serious report: {raw.get('serious', 'N/A')}."
    )


def _parse_date(val: Optional[str]) -> Optional[datetime]:
    if not val:
        return None
    val = str(val).strip()
    for fmt in ("%Y%m%d", "%Y-%m-%d", "%Y%m"):
        try:
            return datetime.strptime(val[:len(fmt.replace("%", "XX").replace("X", ""))], fmt)
        except ValueError:
            continue
    return None


def transform_faers_report(raw: Dict[str, Any]) -> AdverseEvent:
    """Map a raw FAERS API result object to the PHAROS AdverseEvent model."""
    patient = raw.get("patient", {})
    drugs_raw = patient.get("drug", [{}])
    reactions_raw = patient.get("reaction", [])

    # Take the first suspect drug as the primary drug
    primary_drug_raw = drugs_raw[0] if drugs_raw else {}
    primary_drug = DrugInfo(
        name=primary_drug_raw.get("medicinalproduct", "UNKNOWN").upper(),
        generic_name=primary_drug_raw.get("activesubstance", {}).get("activesubstancename"),
        indication=primary_drug_raw.get("drugindication"),
        dosage=primary_drug_raw.get("drugdosagetext"),
        route=primary_drug_raw.get("drugadministrationroute"),
        role=primary_drug_raw.get("drugcharacterization"),  # "1" = suspect
    )

    reactions = [
        ReactionInfo(
            event_type=r.get("reactionmeddrapt", "UNKNOWN"),
            outcome=str(r.get("reactionoutcome", "")),
        )
        for r in reactions_raw
    ]

    patient_info = PatientInfo(
        age=float(patient["patientonsetage"]) if patient.get("patientonsetage") else None,
        age_unit=patient.get("patientonsetageunit"),
        sex=str(patient.get("patientsex", "")),
        weight_kg=float(patient["patientweight"]) if patient.get("patientweight") else None,
    )

    country_code = raw.get("occurcountry", "")
    lat_lon = COUNTRY_GEO.get(country_code)
    geo = GeoInfo(
        country=country_code,
        country_code=country_code,
        location={"lat": lat_lon[0], "lon": lat_lon[1]} if lat_lon else None,
    )

    serious = raw.get("serious") == "1"
    serious_criteria = []
    for key in ("seriousnesscongenitalanomali", "seriousnessdeath", "seriousnessdisabling",
                "seriousnesshospitalization", "seriousnesslifethreatening", "seriousnessother"):
        if str(raw.get(key, "")) == "1":
            serious_criteria.append(key.replace("seriousness", ""))

    narrative = _build_narrative(raw)
    report_safetyreportid = str(raw.get("safetyreportid", str(uuid4())))

    # Deterministic hash for deduplication
    hash_input = f"{report_safetyreportid}:{primary_drug.name}:{','.join(r.event_type for r in reactions)}"
    report_hash = hashlib.sha256(hash_input.encode()).hexdigest()

    return AdverseEvent(
        report_id=report_safetyreportid,
        source="faers",
        report_date=_parse_date(raw.get("receiptdate")),
        receive_date=_parse_date(raw.get("receiptdate")),
        ingested_at=datetime.utcnow(),
        drug=primary_drug,
        reactions=reactions,
        primary_reaction=reactions[0].event_type if reactions else "",
        patient=patient_info,
        serious=serious,
        serious_criteria=serious_criteria,
        narrative=narrative,
        geo=geo,
        signal_flags=SignalFlags(),
        regulatory_status="pending",
        report_hash=report_hash,
    )


# ── API Fetcher ───────────────────────────────────────────────────────────────


class FAERSIngestionPipeline:
    """
    Asynchronous pipeline that pages through the FDA FAERS API
    and bulk-indexes documents into Elasticsearch.
    """

    def __init__(
        self,
        drug_name: Optional[str] = None,
        days_back: int = 90,
        page_size: int = 100,
        max_pages: int = 10,
    ) -> None:
        self.settings = get_settings()
        self.drug_name = drug_name
        self.days_back = days_back
        self.page_size = page_size
        self.max_pages = max_pages

    def _build_search_params(self, skip: int = 0) -> Dict[str, Any]:
        end_date = date.today()
        start_date = end_date - timedelta(days=self.days_back)

        search_parts = [
            f'receiptdate:[{start_date.strftime("%Y%m%d")} TO {end_date.strftime("%Y%m%d")}]',
            "serious:1",
        ]
        if self.drug_name:
            safe_name = self.drug_name.replace('"', '\\"')
            search_parts.append(f'patient.drug.medicinalproduct:"{safe_name}"')

        params: Dict[str, Any] = {
            "search": " AND ".join(search_parts),
            "limit": self.page_size,
            "skip": skip,
        }
        if self.settings.faers_api_key:
            params["api_key"] = self.settings.faers_api_key

        return params

    @retry(stop=stop_after_attempt(3), wait=wait_exponential(multiplier=1, min=2, max=10))
    async def _fetch_page(
        self, session: aiohttp.ClientSession, skip: int
    ) -> Tuple[List[Dict[str, Any]], int]:
        params = self._build_search_params(skip)
        async with session.get(self.settings.faers_api_base, params=params) as resp:
            if resp.status == 404:
                return [], 0
            resp.raise_for_status()
            data = await resp.json()
            results = data.get("results", [])
            total = data.get("meta", {}).get("results", {}).get("total", 0)
            return results, total

    async def run(self) -> Dict[str, Any]:
        """
        Execute the full ingestion pipeline.
        Returns a summary dict with counts.
        """
        await ensure_indices_exist()

        total_indexed = 0
        total_skipped = 0
        pages_fetched = 0
        total_available = None

        connector = aiohttp.TCPConnector(limit=5)
        async with aiohttp.ClientSession(connector=connector) as session:
            skip = 0
            while True:
                if self.max_pages and pages_fetched >= self.max_pages:
                    logger.info(f"Reached max pages ({self.max_pages}). Stopping.")
                    break

                logger.info(
                    f"Fetching FAERS page {pages_fetched + 1} "
                    f"(skip={skip}, limit={self.page_size})..."
                )
                try:
                    raw_results, total = await self._fetch_page(session, skip)
                except Exception as exc:
                    logger.error(f"FAERS API fetch failed: {exc}")
                    break

                if total_available is None:
                    total_available = total
                    logger.info(f"Total matching FAERS reports available: {total}")

                if not raw_results:
                    logger.info("No more results. Ingestion complete.")
                    break

                events: List[Dict[str, Any]] = []
                for raw in raw_results:
                    try:
                        event = transform_faers_report(raw)
                        doc = json.loads(event.model_dump_json())
                        doc["_id"] = event.report_id
                        events.append(doc)
                    except Exception as exc:
                        logger.warning(f"Skipping malformed report: {exc}")
                        total_skipped += 1

                if events:
                    result = await bulk_index(INDEX_ADVERSE_EVENTS, events)
                    total_indexed += result["indexed"]

                skip += self.page_size
                pages_fetched += 1
                await asyncio.sleep(0.3)  # Respect rate limits

        summary = {
            "total_indexed": total_indexed,
            "total_skipped": total_skipped,
            "pages_fetched": pages_fetched,
            "total_available": total_available,
            "drug_filter": self.drug_name,
        }
        logger.info(f"FAERS ingestion complete: {summary}")
        return summary


async def ingest_faers(
    drug_name: Optional[str] = None,
    days_back: int = 90,
    max_pages: int = 10,
) -> Dict[str, Any]:
    """Convenience wrapper for the FAERS ingestion pipeline."""
    pipeline = FAERSIngestionPipeline(
        drug_name=drug_name,
        days_back=days_back,
        max_pages=max_pages,
    )
    return await pipeline.run()
