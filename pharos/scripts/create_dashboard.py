"""
create_dashboard.py — Create PHAROS Kibana dashboard via saved-objects API.

Uses legacy 'visualization' saved objects (not Lens) because Kibana 9.x's
by-value Lens embedding format is not supported via the NDJSON import API.
"""
from __future__ import annotations

import asyncio
import json
import os
import sys
from pathlib import Path

import aiohttp
from dotenv import load_dotenv
from loguru import logger

# ── Load environment ──────────────────────────────────────────────────────────
load_dotenv(Path(__file__).parent.parent / ".env")

KIBANA_URL = os.getenv("KIBANA_ENDPOINT", "").rstrip("/")
API_KEY    = os.getenv("KIBANA_API_KEY", "") or os.getenv("ELASTIC_API_KEY", "")

HEADERS = {
    "Authorization": f"ApiKey {API_KEY}",
    "kbn-xsrf": "true",
    "Content-Type": "application/json",
}

# ── Identifiers ───────────────────────────────────────────────────────────────
DV_ADVERSE   = "pharos-dv-adverse-events"
DV_SIGNALS   = "pharos-dv-signals"
DASHBOARD_ID = "pharos-safety-dashboard"

VIZ_METRIC_EVENTS  = "pharos-viz-metric-events"
VIZ_METRIC_SIGNALS = "pharos-viz-metric-signals"
VIZ_EVENTS_BY_DRUG = "pharos-viz-events-by-drug"
VIZ_VOLUME_TREND   = "pharos-viz-volume-trend"
VIZ_TOP_PAIRS      = "pharos-viz-top-pairs"
VIZ_SIGNALS_TABLE  = "pharos-viz-signals-table"


# ── HTTP helpers ──────────────────────────────────────────────────────────────
async def _get_session() -> aiohttp.ClientSession:
    resolver  = aiohttp.AsyncResolver(nameservers=["8.8.8.8", "8.8.4.4"])
    connector = aiohttp.TCPConnector(ssl=True, resolver=resolver)
    return aiohttp.ClientSession(headers=HEADERS, connector=connector)


async def kibana_post(session: aiohttp.ClientSession, path: str, body: dict) -> dict:
    url = f"{KIBANA_URL}{path}"
    async with session.post(url, json=body, timeout=aiohttp.ClientTimeout(total=30)) as r:
        text = await r.text()
        if r.status not in (200, 201):
            logger.error(f"POST {path} -> {r.status}: {text[:300]}")
        return json.loads(text) if text else {}


async def kibana_delete(session: aiohttp.ClientSession, path: str) -> None:
    url = f"{KIBANA_URL}{path}"
    async with session.delete(url, timeout=aiohttp.ClientTimeout(total=15)) as r:
        await r.text()


async def import_ndjson(objects: list[dict]) -> dict:
    """Import saved objects via multipart NDJSON.
    Uses a fresh session without Content-Type so aiohttp sets the boundary.
    """
    ndjson = "\n".join(json.dumps(o) for o in objects)
    url    = f"{KIBANA_URL}/api/saved_objects/_import?overwrite=true"
    hdrs   = {"Authorization": f"ApiKey {API_KEY}", "kbn-xsrf": "true"}
    resolver  = aiohttp.AsyncResolver(nameservers=["8.8.8.8", "8.8.4.4"])
    connector = aiohttp.TCPConnector(ssl=True, resolver=resolver)
    async with connector:
        async with aiohttp.ClientSession(headers=hdrs, connector=connector) as s:
            form = aiohttp.FormData()
            form.add_field("file", ndjson.encode(), filename="pharos.ndjson",
                           content_type="application/x-ndjson")
            async with s.post(url, data=form, timeout=aiohttp.ClientTimeout(total=30)) as r:
                text   = await r.text()
                result = json.loads(text) if text else {}
                if not result.get("success"):
                    logger.warning(f"Import partial: {text[:600]}")
                return result


# ── Saved-object builders (legacy 'visualization' format) ─────────────────────

def _search_source(dv_id: str) -> str:
    return json.dumps({
        "index": dv_id,
        "query": {"language": "kuery", "query": ""},
        "filter": [],
    })


def _viz_ref(dv_id: str) -> list[dict]:
    return [{"name": "kibanaSavedObjectMeta.searchSourceJSON.index",
             "type": "index-pattern", "id": dv_id}]


def _vis_obj(obj_id: str, title: str, dv_id: str, vis_state: dict) -> dict:
    return {
        "id": obj_id,
        "type": "visualization",
        "attributes": {
            "title": title,
            "visState": json.dumps({**vis_state, "title": title}),
            "uiStateJSON": "{}",
            "description": "",
            "kibanaSavedObjectMeta": {"searchSourceJSON": _search_source(dv_id)},
        },
        "references": _viz_ref(dv_id),
    }


# ── Individual visualizations ─────────────────────────────────────────────────

def viz_metric_count(obj_id: str, title: str, dv_id: str) -> dict:
    state = {
        "type": "metric",
        "params": {
            "addTooltip": True,
            "addLegend": False,
            "type": "metric",
            "metric": {
                "percentageMode": False,
                "useRanges": False,
                "colorSchema": "Green to Red",
                "metricColorMode": "None",
                "colorsRange": [{"from": 0, "to": 10000}],
                "labels": {"show": True},
                "invertColors": False,
                "style": {"bgFill": "#000", "bgColor": False, "labelColor": False,
                          "subText": "", "fontSize": 60},
            },
        },
        "aggs": [
            {"id": "1", "enabled": True, "type": "count", "schema": "metric", "params": {}},
        ],
    }
    return _vis_obj(obj_id, title, dv_id, state)


def viz_bar_by_field(obj_id: str, title: str, dv_id: str,
                     field: str, size: int = 10, label: str = "") -> dict:
    """Horizontal bar chart using Vega-Lite (works in Kibana 9.x)."""
    axis_label = label or field
    index = dv_id.replace("pharos-dv-", "pharos-", 1)
    spec = {
        "$schema": "https://vega.github.io/schema/vega-lite/v5.json",
        "data": {
            "url": {
                "index": index,
                "body": {
                    "size": 0,
                    "aggs": {
                        "by_field": {
                            "terms": {"field": field, "size": size,
                                      "order": {"_count": "desc"}}
                        }
                    }
                }
            },
            "format": {"type": "json", "property": "aggregations.by_field.buckets"}
        },
        "mark": "bar",
        "encoding": {
            "x": {"field": "doc_count", "type": "quantitative", "title": "Count"},
            "y": {"field": "key", "type": "ordinal", "sort": "-x", "title": axis_label},
            "color": {"value": "#00BFB3"},
            "tooltip": [
                {"field": "key", "type": "nominal", "title": axis_label},
                {"field": "doc_count", "type": "quantitative", "title": "Count"}
            ]
        }
    }
    state = {"type": "vega", "aggs": [], "params": {"spec": json.dumps(spec)}}
    return _vis_obj(obj_id, title, dv_id, state)


def viz_area_trend(obj_id: str, title: str, dv_id: str,
                   time_field: str, split_field: str) -> dict:
    """Stacked area chart over time using Vega-Lite (works in Kibana 9.x)."""
    index = dv_id.replace("pharos-dv-", "pharos-", 1)
    spec = {
        "$schema": "https://vega.github.io/schema/vega-lite/v5.json",
        "data": {
            "url": {
                "index": index,
                "body": {
                    "size": 0,
                    "aggs": {
                        "over_time": {
                            "date_histogram": {
                                "field": time_field,
                                "calendar_interval": "1d",
                                "min_doc_count": 0
                            },
                            "aggs": {
                                "by_drug": {
                                    "terms": {"field": split_field, "size": 5,
                                              "order": {"_count": "desc"}}
                                }
                            }
                        }
                    }
                }
            },
            "format": {"type": "json", "property": "aggregations.over_time.buckets"}
        },
        "transform": [
            {"flatten": ["by_drug.buckets"], "as": ["drug_bucket"]},
            {"calculate": "datum.drug_bucket.key", "as": "drug"},
            {"calculate": "datum.drug_bucket.doc_count", "as": "count"},
            {"calculate": "toDate(datum.key)", "as": "date"}
        ],
        "mark": {"type": "area", "interpolate": "monotone"},
        "encoding": {
            "x": {"field": "date", "type": "temporal", "title": "Date"},
            "y": {"field": "count", "type": "quantitative",
                  "title": "Reports", "stack": "zero"},
            "color": {"field": "drug", "type": "nominal", "title": "Drug"}
        }
    }
    state = {"type": "vega", "aggs": [], "params": {"spec": json.dumps(spec)}}
    return _vis_obj(obj_id, title, dv_id, state)


def viz_table(obj_id: str, title: str, dv_id: str) -> dict:
    """PRR signal bar chart using Vega-Lite — replaces unsupported table type."""
    index = dv_id.replace("pharos-dv-", "pharos-", 1)
    spec = {
        "$schema": "https://vega.github.io/schema/vega-lite/v5.json",
        "data": {
            "url": {
                "index": index,
                "body": {
                    "size": 20,
                    "sort": [{"prr_score": {"order": "desc"}}],
                    "_source": ["drug_name", "event_type", "prr_score",
                                "case_count", "severity"]
                }
            },
            "format": {"type": "json", "property": "hits.hits"}
        },
        "transform": [
            {"calculate": "datum._source.drug_name + ' / ' + datum._source.event_type",
             "as": "signal"},
            {"calculate": "datum._source.prr_score", "as": "prr"},
            {"calculate": "datum._source.case_count", "as": "cases"},
            {"calculate": "datum._source.severity", "as": "severity"}
        ],
        "mark": "bar",
        "encoding": {
            "x": {"field": "prr", "type": "quantitative", "title": "PRR Score"},
            "y": {"field": "signal", "type": "ordinal", "sort": "-x",
                  "title": "Drug / Reaction"},
            "color": {
                "field": "prr", "type": "quantitative",
                "scale": {"scheme": "orangered"},
                "title": "PRR"
            },
            "tooltip": [
                {"field": "signal", "type": "nominal", "title": "Signal"},
                {"field": "prr", "type": "quantitative", "title": "PRR Score",
                 "format": ".2f"},
                {"field": "cases", "type": "quantitative", "title": "Cases"},
                {"field": "severity", "type": "nominal", "title": "Severity"}
            ]
        }
    }
    state = {"type": "vega", "aggs": [], "params": {"spec": json.dumps(spec)}}
    return _vis_obj(obj_id, title, dv_id, state)


# ── Dashboard ─────────────────────────────────────────────────────────────────

def build_dashboard() -> dict:
    def panel(viz_id: str, x: int, y: int, w: int, h: int) -> dict:
        return {
            "type": "visualization",
            "id": viz_id,
            "panelIndex": viz_id,
            "gridData": {"x": x, "y": y, "w": w, "h": h, "i": viz_id},
            "embeddableConfig": {"enhancements": {}},
        }

    panels = [
        panel(VIZ_METRIC_EVENTS,   0,  0, 12,  8),
        panel(VIZ_METRIC_SIGNALS, 12,  0, 12,  8),
        panel(VIZ_EVENTS_BY_DRUG, 24,  0, 24,  8),
        panel(VIZ_VOLUME_TREND,    0,  8, 48, 14),
        panel(VIZ_TOP_PAIRS,       0, 22, 24, 14),
        panel(VIZ_SIGNALS_TABLE,  24, 22, 24, 14),
    ]

    references = [
        {"type": "visualization", "id": VIZ_METRIC_EVENTS,  "name": VIZ_METRIC_EVENTS},
        {"type": "visualization", "id": VIZ_METRIC_SIGNALS, "name": VIZ_METRIC_SIGNALS},
        {"type": "visualization", "id": VIZ_EVENTS_BY_DRUG, "name": VIZ_EVENTS_BY_DRUG},
        {"type": "visualization", "id": VIZ_VOLUME_TREND,   "name": VIZ_VOLUME_TREND},
        {"type": "visualization", "id": VIZ_TOP_PAIRS,      "name": VIZ_TOP_PAIRS},
        {"type": "visualization", "id": VIZ_SIGNALS_TABLE,  "name": VIZ_SIGNALS_TABLE},
        {"type": "index-pattern", "id": DV_ADVERSE,          "name": "pharos-adverse-events"},
        {"type": "index-pattern", "id": DV_SIGNALS,          "name": "pharos-signals"},
    ]

    return {
        "type": "dashboard",
        "id": DASHBOARD_ID,
        "attributes": {
            "title": "PHAROS \u2014 Safety Intelligence Dashboard",
            "description": (
                "Real-time pharmacovigilance monitoring powered by Elastic Agent Builder. "
                "Tracks adverse drug event volumes, PRR safety signals, regulatory reports, "
                "and escalation alerts across the PHAROS pipeline."
            ),
            "timeRestore": True,
            "timeTo": "now",
            "timeFrom": "now-30d",
            "refreshInterval": {"pause": False, "value": 60000},
            "kibanaSavedObjectMeta": {
                "searchSourceJSON": json.dumps(
                    {"query": {"query": "", "language": "kuery"}, "filter": []}
                )
            },
            "panelsJSON": json.dumps(panels),
            "optionsJSON": json.dumps(
                {"useMargins": True, "syncColors": True, "hidePanelTitles": False}
            ),
        },
        "references": references,
    }


# ── Main ──────────────────────────────────────────────────────────────────────

async def main() -> None:
    if not KIBANA_URL or not API_KEY:
        logger.error("KIBANA_ENDPOINT and KIBANA_API_KEY must be set in .env")
        sys.exit(1)

    logger.info(f"Connecting to Kibana: {KIBANA_URL}")
    session = await _get_session()

    # ── 1. Create data views ──────────────────────────────────────────────────
    logger.info("Creating data views...")
    for dv_id, index, title, ts in [
        (DV_ADVERSE, "pharos-adverse-events", "PHAROS Adverse Events", "report_date"),
        (DV_SIGNALS, "pharos-signals",         "PHAROS Safety Signals", "detected_at"),
    ]:
        await kibana_delete(session, f"/api/data_views/data_view/{dv_id}")
        resp = await kibana_post(
            session, "/api/data_views/data_view",
            {"data_view": {"id": dv_id, "title": index, "name": title, "timeFieldName": ts}},
        )
        ok = resp.get("data_view", {}).get("id") == dv_id
        logger.info(f"  {'OK' if ok else 'FAIL'} Data view: {title} -> {index}")

    # ── 2. Import visualizations + dashboard ──────────────────────────────────
    logger.info("Importing visualizations and dashboard...")

    objects = [
        viz_metric_count(VIZ_METRIC_EVENTS,  "Total Adverse Events",          DV_ADVERSE),
        viz_metric_count(VIZ_METRIC_SIGNALS, "Active Safety Signals",          DV_SIGNALS),
        viz_bar_by_field(VIZ_EVENTS_BY_DRUG, "Adverse Events by Drug (30 days)",
                         DV_ADVERSE, "drug.name.keyword", label="Drug"),
        viz_area_trend(  VIZ_VOLUME_TREND,   "Adverse Event Volume Over Time",
                         DV_ADVERSE, "report_date", "drug.name.keyword"),
        viz_bar_by_field(VIZ_TOP_PAIRS,      "Top Reactions by Report Count",
                         DV_ADVERSE, "primary_reaction", label="Reaction"),
        viz_table(       VIZ_SIGNALS_TABLE,  "Active Safety Signals Table",    DV_SIGNALS),
        build_dashboard(),
    ]

    result = await import_ndjson(objects)
    await session.close()

    ok_ids    = {r["id"] for r in result.get("successResults", [])}
    errors    = result.get("errors", [])
    ok_count  = len(ok_ids)
    err_count = len(errors)

    for err in errors:
        logger.warning(f"  ! {err.get('id')}: {err}")

    print()
    print("-" * 60)
    print(f"  Dashboard: {DASHBOARD_ID}")
    print(f"  Imported:  {ok_count}/{ok_count + err_count} objects")
    if err_count:
        print(f"  Errors:    {err_count}")
    print()
    print("  Open in Kibana:")
    print(f"  {KIBANA_URL}/app/dashboards#/view/{DASHBOARD_ID}")
    print("-" * 60)

    if result.get("success") or DASHBOARD_ID in ok_ids:
        logger.success("PHAROS dashboard created successfully.")
        sys.exit(0)
    else:
        logger.error("Dashboard creation failed - check errors above.")
        sys.exit(1)


if __name__ == "__main__":
    asyncio.run(main())
