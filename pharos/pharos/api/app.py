"""
PHAROS — FastAPI Application
RESTful API exposing the PHAROS multi-agent pipeline to external consumers
(Kibana, the demo UI, Elastic Workflows webhooks, and CI/CD pipelines).
"""

from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
from typing import Any, Dict, List, Optional

from fastapi import BackgroundTasks, FastAPI, HTTPException, Query
from fastapi.middleware.cors import CORSMiddleware
from loguru import logger
from pydantic import BaseModel

from pharos.es_client import close_client, ensure_indices_exist
from pharos.orchestrator import PharosOrchestrator


# ── Request / Response Schemas ────────────────────────────────────────────────


class PipelineRequest(BaseModel):
    drug_name: str
    event_type: Optional[str] = None
    ingest_fresh: bool = False
    days_back: int = 7
    window_days: int = 90


class DemoRequest(BaseModel):
    drug_name: str = "CARDIVEX"
    reaction: str = "Sudden vision loss"
    inject_count: int = 50
    cluster_countries: Optional[List[str]] = None


class IngestRequest(BaseModel):
    drug_name: Optional[str] = None
    days_back: int = 7
    max_pages: int = 5


# ── Lifespan ──────────────────────────────────────────────────────────────────


@asynccontextmanager
async def lifespan(app: FastAPI):
    logger.info("PHAROS API starting up — initialising Elasticsearch indices...")
    await ensure_indices_exist()
    logger.info("PHAROS API ready.")
    yield
    logger.info("PHAROS API shutting down — closing Elasticsearch client.")
    await close_client()


# ── FastAPI App ───────────────────────────────────────────────────────────────


app = FastAPI(
    title="PHAROS — Pharmacovigilance Autonomous Reasoning and Oversight System",
    description=(
        "A four-agent AI system built on Elastic Agent Builder that detects "
        "drug safety signals from FDA FAERS data using ES|QL, hybrid vector search, "
        "and Elastic Workflows-driven escalation."
    ),
    version="1.0.0",
    lifespan=lifespan,
    docs_url="/docs",
    redoc_url="/redoc",
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

orchestrator = PharosOrchestrator()


# ── Health & Status ───────────────────────────────────────────────────────────


@app.get("/", tags=["Health"])
async def root() -> Dict[str, str]:
    return {
        "system": "PHAROS",
        "status": "operational",
        "description": "Pharmacovigilance Autonomous Reasoning and Oversight System",
    }


@app.get("/health", tags=["Health"])
async def health() -> Dict[str, str]:
    return {"status": "ok"}


@app.get("/status", tags=["Health"])
async def system_status() -> Dict[str, Any]:
    """Return live Elasticsearch document counts and agent status."""
    return await orchestrator.get_system_status()


# ── Pipeline Endpoints ────────────────────────────────────────────────────────


@app.post("/pipeline/run", tags=["Pipeline"])
async def run_pipeline(request: PipelineRequest) -> Dict[str, Any]:
    """
    Execute the full PHAROS four-agent pipeline:
    SENTINEL -> ANALYST -> SCRIBE -> HERALD.

    This is the primary entry point for a complete pharmacovigilance analysis cycle.
    """
    logger.info(f"API: Pipeline run requested for drug={request.drug_name}")
    try:
        result = await orchestrator.run_full_pipeline(
            drug_name=request.drug_name,
            event_type=request.event_type,
            ingest_fresh=request.ingest_fresh,
            days_back=request.days_back,
            window_days=request.window_days,
        )
        return result
    except Exception as exc:
        logger.error(f"Pipeline execution error: {exc}")
        raise HTTPException(status_code=500, detail=str(exc))


@app.post("/pipeline/demo", tags=["Pipeline"])
async def run_demo(request: DemoRequest) -> Dict[str, Any]:
    """
    Run the PHAROS live demonstration:
    1. Injects synthetic adverse event reports forming a detectable signal.
    2. Runs the full pipeline against the injected data.
    3. Returns signals, reports, and dispatch results.

    Used during the hackathon demo video.
    """
    logger.info(
        f"API: Demo run requested — drug={request.drug_name}, "
        f"reaction={request.reaction}, count={request.inject_count}"
    )
    try:
        result = await orchestrator.run_demo(
            drug_name=request.drug_name,
            reaction=request.reaction,
            inject_count=request.inject_count,
            cluster_countries=request.cluster_countries,
        )
        return result
    except Exception as exc:
        logger.error(f"Demo run error: {exc}")
        raise HTTPException(status_code=500, detail=str(exc))


# ── SENTINEL Endpoints ────────────────────────────────────────────────────────


@app.get("/sentinel/volume", tags=["SENTINEL"])
async def sentinel_volume(
    drug_name: Optional[str] = Query(None),
    window_hours: int = Query(24),
) -> Dict[str, Any]:
    """Check report ingestion volumes for the last N hours."""
    return await orchestrator.sentinel.check_ingestion_volume(drug_name, window_hours)


@app.get("/sentinel/anomaly", tags=["SENTINEL"])
async def sentinel_anomaly(
    drug_name: str = Query(...),
    reaction: Optional[str] = Query(None),
    threshold: int = Query(10),
) -> Dict[str, Any]:
    """Detect volume anomalies against 90-day baseline."""
    return await orchestrator.sentinel.detect_volume_anomaly(drug_name, reaction, threshold)


@app.post("/sentinel/ingest", tags=["SENTINEL"])
async def trigger_ingest(
    request: IngestRequest, background_tasks: BackgroundTasks
) -> Dict[str, str]:
    """
    Trigger a background FAERS ingestion job.
    Returns immediately; ingestion runs asynchronously.
    """
    from pharos.ingestion.faers_ingestor import ingest_faers

    async def _ingest() -> None:
        await ingest_faers(
            drug_name=request.drug_name,
            days_back=request.days_back,
            max_pages=request.max_pages,
        )

    background_tasks.add_task(_ingest)
    return {
        "status": "ingestion_started",
        "drug_name": request.drug_name or "all",
        "message": "FAERS ingestion running in background.",
    }


# ── ANALYST Endpoints ─────────────────────────────────────────────────────────


@app.get("/analyst/prr", tags=["ANALYST"])
async def get_prr(
    drug_name: str = Query(...),
    event_type: Optional[str] = Query(None),
    window_days: int = Query(90),
) -> Dict[str, Any]:
    """Calculate PRR for a drug/event pair using ES|QL."""
    results = await orchestrator.analyst.calculate_prr(drug_name, event_type, window_days)
    return {"drug_name": drug_name, "prr_results": results}


@app.get("/analyst/temporal", tags=["ANALYST"])
async def get_temporal(
    drug_name: str = Query(...),
    event_type: str = Query(...),
    window_days: int = Query(90),
) -> Dict[str, Any]:
    """Analyse temporal report patterns over a time window."""
    results = await orchestrator.analyst.analyse_temporal_pattern(
        drug_name, event_type, window_days
    )
    return {"drug_name": drug_name, "temporal_data": results}


@app.get("/analyst/geo", tags=["ANALYST"])
async def get_geo(
    drug_name: str = Query(...),
    event_type: str = Query(...),
    window_days: int = Query(90),
) -> Dict[str, Any]:
    """Detect geographic clusters for a drug/event pair."""
    result = await orchestrator.analyst.analyse_geo_cluster(drug_name, event_type, window_days)
    return {"drug_name": drug_name, "geo_cluster": result}


# ── Indexing Query Endpoints ──────────────────────────────────────────────────


@app.get("/signals", tags=["Data"])
async def list_signals(
    severity: Optional[str] = Query(None),
    drug_name: Optional[str] = Query(None),
    limit: int = Query(20),
) -> Dict[str, Any]:
    """List detected signals from Elasticsearch."""
    from pharos.es_client import get_client, INDEX_SIGNALS

    client = get_client()
    must_clauses = []
    if severity:
        must_clauses.append({"term": {"severity": severity}})
    if drug_name:
        must_clauses.append({"term": {"drug_name": drug_name.upper()}})

    body: Dict[str, Any] = {
        "size": limit,
        "sort": [{"detected_at": {"order": "desc"}}],
        "query": {"bool": {"must": must_clauses}} if must_clauses else {"match_all": {}},
    }

    response = await client.search(index=INDEX_SIGNALS, body=body)
    hits = response["hits"]["hits"]
    return {
        "total": response["hits"]["total"]["value"],
        "signals": [h["_source"] for h in hits],
    }


@app.get("/reports", tags=["Data"])
async def list_reports(
    signal_id: Optional[str] = Query(None),
    limit: int = Query(20),
) -> Dict[str, Any]:
    """List generated regulatory reports."""
    from pharos.es_client import get_client, INDEX_REGULATORY_REPORTS

    client = get_client()
    must_clauses = []
    if signal_id:
        must_clauses.append({"term": {"signal_id": signal_id}})

    body: Dict[str, Any] = {
        "size": limit,
        "sort": [{"generated_at": {"order": "desc"}}],
        "query": {"bool": {"must": must_clauses}} if must_clauses else {"match_all": {}},
    }

    response = await client.search(index=INDEX_REGULATORY_REPORTS, body=body)
    hits = response["hits"]["hits"]
    return {
        "total": response["hits"]["total"]["value"],
        "reports": [h["_source"] for h in hits],
    }


@app.get("/audit-log", tags=["Data"])
async def list_audit_log(limit: int = Query(50)) -> Dict[str, Any]:
    """Return the most recent entries from the PHAROS audit log."""
    from pharos.es_client import get_client, INDEX_AUDIT_LOG

    client = get_client()
    response = await client.search(
        index=INDEX_AUDIT_LOG,
        body={
            "size": limit,
            "sort": [{"timestamp": {"order": "desc"}}],
            "query": {"match_all": {}},
        },
    )
    hits = response["hits"]["hits"]
    return {
        "total": response["hits"]["total"]["value"],
        "entries": [h["_source"] for h in hits],
    }
