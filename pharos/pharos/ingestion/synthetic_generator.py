"""
PHAROS — Synthetic Data Injector
Generates realistic adverse event reports for demonstration and testing purposes.
Used in the live demo to show real-time signal detection.
"""

from __future__ import annotations

import json
import random
from datetime import datetime, timedelta
from typing import Any, Dict, List, Optional
from uuid import uuid4

from loguru import logger

from pharos.es_client import INDEX_ADVERSE_EVENTS, bulk_index, ensure_indices_exist
from pharos.ingestion.faers_ingestor import COUNTRY_GEO
from pharos.models import (
    AdverseEvent,
    DrugInfo,
    GeoInfo,
    PatientInfo,
    ReactionInfo,
    SignalFlags,
)

# ── Realistic Clinical Vocabularies ──────────────────────────────────────────

SYNTHETIC_DRUGS = {
    "CARDIVEX": {  # Fictional cardiovascular drug for demo
        "generic": "cardivexumab",
        "indications": ["hypertension", "heart failure", "atrial fibrillation"],
        "routes": ["oral", "intravenous"],
    },
    "NEURALPHA": {  # Fictional neuropathy drug
        "generic": "neuralphamide",
        "indications": ["peripheral neuropathy", "chronic pain"],
        "routes": ["oral"],
    },
}

REACTION_PROFILES: Dict[str, List[str]] = {
    "CARDIVEX": [
        "Sudden vision loss",
        "Severe hypotension",
        "Ventricular tachycardia",
        "Acute myocardial infarction",
        "Anaphylaxis",
    ],
    "NEURALPHA": [
        "Severe hepatotoxicity",
        "Acute liver failure",
        "Jaundice",
        "Elevated liver enzymes",
    ],
}

COUNTRY_POOL_DEMO = ["US", "DE", "JP", "GB", "FR", "IN", "KR", "AU", "CA", "BR"]

OUTCOME_POOL = ["recovered", "not recovered", "fatal", "unknown", "recovering"]


# ── Generator ─────────────────────────────────────────────────────────────────


def _random_date(days_back: int = 90) -> datetime:
    delta = random.randint(0, days_back)
    return datetime.utcnow() - timedelta(days=delta)


def _cluster_date(cluster_days_back: int = 30, jitter: int = 7) -> datetime:
    """Generate a date within a tight cluster window — simulates a signal burst."""
    base = datetime.utcnow() - timedelta(days=cluster_days_back)
    jitter_delta = random.randint(-jitter, jitter)
    return base + timedelta(days=jitter_delta)


def _cluster_country(primary_countries: List[str]) -> str:
    """80% chance of landing in the primary cluster countries."""
    if random.random() < 0.8:
        return random.choice(primary_countries)
    return random.choice(COUNTRY_POOL_DEMO)


def generate_report(
    drug_name: str = "CARDIVEX",
    reaction_override: Optional[str] = None,
    serious: bool = True,
    date_override: Optional[datetime] = None,
    country_override: Optional[str] = None,
) -> AdverseEvent:
    """Generate a single synthetic adverse event report."""
    drug_meta = SYNTHETIC_DRUGS.get(drug_name, SYNTHETIC_DRUGS["CARDIVEX"])
    reaction_list = REACTION_PROFILES.get(drug_name, ["Unknown adverse reaction"])

    reaction_name = reaction_override or random.choice(reaction_list)
    country_code = country_override or random.choice(COUNTRY_POOL_DEMO)
    lat_lon = COUNTRY_GEO.get(country_code)

    report_date = date_override or _random_date()
    report_id = f"SYNTH-{uuid4().hex[:12].upper()}"
    age = random.randint(18, 85)
    sex = random.choice(["1", "2"])  # 1=Male, 2=Female

    narrative = (
        f"Patient ({('male' if sex == '1' else 'female')}, {age} years) presented with "
        f"{reaction_name.lower()} following administration of {drug_name}. "
        f"Event was {'serious and life-threatening' if serious else 'non-serious'}. "
        f"Report originated from {country_code}."
    )

    return AdverseEvent(
        report_id=report_id,
        source="synthetic",
        report_date=report_date,
        receive_date=report_date,
        ingested_at=datetime.utcnow(),
        drug=DrugInfo(
            name=drug_name,
            generic_name=drug_meta["generic"],
            indication=random.choice(drug_meta["indications"]),
            route=random.choice(drug_meta["routes"]),
            role="1",  # suspect
        ),
        reactions=[
            ReactionInfo(
                event_type=reaction_name,
                outcome=random.choice(OUTCOME_POOL),
                severity="serious" if serious else "moderate",
            )
        ],
        primary_reaction=reaction_name,
        patient=PatientInfo(age=float(age), age_unit="year", sex=sex),
        serious=serious,
        serious_criteria=["lifethreatening", "hospitalization"] if serious else [],
        narrative=narrative,
        geo=GeoInfo(
            country_code=country_code,
            location={"lat": lat_lon[0], "lon": lat_lon[1]} if lat_lon else None,
        ),
        signal_flags=SignalFlags(),
        regulatory_status="pending",
    )


def generate_signal_burst(
    drug_name: str = "CARDIVEX",
    reaction: str = "Sudden vision loss",
    count: int = 50,
    cluster_countries: Optional[List[str]] = None,
    cluster_days_back: int = 14,
) -> List[AdverseEvent]:
    """
    Generate a burst of reports that deliberately form a detectable signal.
    Used in the live demo to trigger the ANALYST agent.
    """
    cluster_countries = cluster_countries or ["JP", "KR", "IN"]
    events: List[AdverseEvent] = []

    for _ in range(count):
        country = _cluster_country(cluster_countries)
        date = _cluster_date(cluster_days_back=cluster_days_back)
        event = generate_report(
            drug_name=drug_name,
            reaction_override=reaction,
            serious=True,
            date_override=date,
            country_override=country,
        )
        events.append(event)

    logger.info(
        f"Generated {count} synthetic reports: drug={drug_name}, "
        f"reaction={reaction}, cluster_countries={cluster_countries}"
    )
    return events


async def inject_background_noise(
    signal_reaction: str = "Sudden vision loss",
    background_count: int = 300,
) -> Dict[str, Any]:
    """
    Inject realistic background adverse event reports for multiple drugs
    so that PRR calculation has a meaningful baseline to compare against.

    Injects:
      - CARDIVEX reports with OTHER reactions (not the signal reaction)
      - NEURALPHA reports with various reactions
      - A small baseline of the signal reaction in a third drug (reflects background rate)
    """
    await ensure_indices_exist()

    docs: List[Dict[str, Any]] = []

    cardivex_reactions = [r for r in REACTION_PROFILES["CARDIVEX"] if r != signal_reaction]
    neuralpha_reactions = REACTION_PROFILES["NEURALPHA"]

    # 120 CARDIVEX reports with other reactions (non-signal background)
    for _ in range(120):
        ev = generate_report(
            drug_name="CARDIVEX",
            reaction_override=random.choice(cardivex_reactions),
            serious=random.random() < 0.4,
            date_override=_random_date(days_back=90),
            country_override=random.choice(COUNTRY_POOL_DEMO),
        )
        doc = json.loads(ev.model_dump_json())
        doc["_id"] = ev.report_id
        docs.append(doc)

    # 120 NEURALPHA reports
    for _ in range(120):
        ev = generate_report(
            drug_name="NEURALPHA",
            reaction_override=random.choice(neuralpha_reactions),
            serious=random.random() < 0.3,
            date_override=_random_date(days_back=90),
            country_override=random.choice(COUNTRY_POOL_DEMO),
        )
        doc = json.loads(ev.model_dump_json())
        doc["_id"] = ev.report_id
        docs.append(doc)

    # 5 reports for a third drug with the same signal reaction (background rate ~1.7%)
    for _ in range(5):
        import uuid as _uuid
        report_id = f"SYNTH-BG-{_uuid.uuid4().hex[:10].upper()}"
        country_code = random.choice(COUNTRY_POOL_DEMO)
        lat_lon = COUNTRY_GEO.get(country_code)
        ev = AdverseEvent(
            report_id=report_id,
            source="synthetic",
            report_date=_random_date(days_back=90),
            receive_date=_random_date(days_back=90),
            ingested_at=datetime.utcnow(),
            drug=DrugInfo(name="VASCOTAB", generic_name="vascotabine", indication="hypertension"),
            reactions=[ReactionInfo(event_type=signal_reaction, outcome="unknown")],
            primary_reaction=signal_reaction,
            patient=PatientInfo(age=float(random.randint(30, 70)), age_unit="year"),
            serious=True,
            narrative=f"Background report: {signal_reaction} with VASCOTAB.",
            geo=GeoInfo(
                country_code=country_code,
                location={"lat": lat_lon[0], "lon": lat_lon[1]} if lat_lon else None,
            ),
            signal_flags=SignalFlags(),
        )
        doc = json.loads(ev.model_dump_json())
        doc["_id"] = ev.report_id
        docs.append(doc)

    result = await bulk_index(INDEX_ADVERSE_EVENTS, docs)
    logger.info(f"Background noise injection complete: {result}")
    return result


async def inject_demo_burst(
    drug_name: str = "CARDIVEX",
    reaction: str = "Sudden vision loss",
    count: int = 50,
    cluster_countries: Optional[List[str]] = None,
) -> Dict[str, Any]:
    """
    Inject a signal-triggering burst of synthetic reports into Elasticsearch.
    This is the primary function called during the live demo.
    """
    await ensure_indices_exist()

    events = generate_signal_burst(
        drug_name=drug_name,
        reaction=reaction,
        count=count,
        cluster_countries=cluster_countries or ["JP", "KR", "IN"],
    )

    docs: List[Dict[str, Any]] = []
    for event in events:
        doc = json.loads(event.model_dump_json())
        doc["_id"] = event.report_id
        docs.append(doc)

    result = await bulk_index(INDEX_ADVERSE_EVENTS, docs)
    logger.info(f"Demo burst injection complete: {result}")
    return {
        "injected": result["indexed"],
        "drug_name": drug_name,
        "reaction": reaction,
        "cluster_countries": cluster_countries or ["JP", "KR", "IN"],
    }
