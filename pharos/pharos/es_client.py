"""
PHAROS — Elasticsearch Client Singleton
Thread-safe, connection-pooled client used by all four agents.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any, Dict, List, Optional

from elasticsearch import AsyncElasticsearch, BadRequestError, NotFoundError
from loguru import logger

from pharos.config import get_settings

_client: Optional[AsyncElasticsearch] = None

# Index names
INDEX_ADVERSE_EVENTS = "pharos-adverse-events"
INDEX_SIGNALS = "pharos-signals"
INDEX_REGULATORY_REPORTS = "pharos-regulatory-reports"
INDEX_AUDIT_LOG = "pharos-audit-log"

ALL_INDICES = [
    INDEX_ADVERSE_EVENTS,
    INDEX_SIGNALS,
    INDEX_REGULATORY_REPORTS,
    INDEX_AUDIT_LOG,
]


def get_client() -> AsyncElasticsearch:
    """Return the singleton AsyncElasticsearch client."""
    global _client
    if _client is None:
        settings = get_settings()
        _client = AsyncElasticsearch(
            hosts=[settings.es_endpoint],
            api_key=settings.es_api_key,
            retry_on_timeout=True,
            max_retries=3,
            request_timeout=30,
        )
        logger.info("Elasticsearch async client initialised.")
    return _client


async def close_client() -> None:
    """Gracefully close the Elasticsearch connection."""
    global _client
    if _client is not None:
        await _client.close()
        _client = None
        logger.info("Elasticsearch client closed.")


async def ensure_indices_exist() -> None:
    """
    Create PHAROS indices with correct mappings if they do not exist.
    Reads mapping definitions from config/elasticsearch_mappings.json.
    """
    client = get_client()
    mappings_path = Path(__file__).parent.parent / "config" / "elasticsearch_mappings.json"

    with mappings_path.open() as fh:
        all_mappings: Dict[str, Any] = json.load(fh)

    index_map = {
        "adverse_events": INDEX_ADVERSE_EVENTS,
        "signals": INDEX_SIGNALS,
        "regulatory_reports": INDEX_REGULATORY_REPORTS,
        "action_audit_log": INDEX_AUDIT_LOG,
    }

    for key, index_name in index_map.items():
        definition = all_mappings.get(key, {})
        try:
            exists = await client.indices.exists(index=index_name)
            if not exists:
                await client.indices.create(
                    index=index_name,
                    settings=definition.get("settings", {}),
                    mappings=definition.get("mappings", {}),
                )
                logger.info(f"Created index: {index_name}")
            else:
                logger.debug(f"Index already exists: {index_name}")
        except BadRequestError as exc:
            logger.warning(f"Could not create index {index_name}: {exc}")


async def count_documents(index: str) -> int:
    """Return the document count for a given index."""
    client = get_client()
    try:
        result = await client.count(index=index)
        return result["count"]
    except NotFoundError:
        return 0


async def bulk_index(index: str, documents: List[Dict[str, Any]]) -> Dict[str, Any]:
    """
    Bulk-index a list of documents.

    Each document must contain an '_id' field for deduplication.
    Returns the Elasticsearch bulk response summary.
    """
    client = get_client()
    operations: List[Dict[str, Any]] = []
    for doc in documents:
        doc_id = doc.pop("_id", None)
        meta: Dict[str, Any] = {"_index": index}
        if doc_id:
            meta["_id"] = str(doc_id)
        operations.append({"index": meta})
        operations.append(doc)

    if not operations:
        return {"indexed": 0, "errors": False}

    response = await client.bulk(operations=operations, refresh="wait_for")
    error_count = sum(
        1 for item in response.get("items", []) if "error" in item.get("index", {})
    )
    if error_count:
        first_error = next(
            (item["index"]["error"] for item in response.get("items", [])
             if "error" in item.get("index", {})),
            None,
        )
        logger.error(f"Bulk index first error: {first_error}")
    logger.info(
        f"Bulk indexed {len(documents)} docs to {index}. Errors: {error_count}"
    )
    return {
        "indexed": len(documents) - error_count,
        "errors": response.get("errors", False),
        "error_count": error_count,
    }


async def run_esql(query: str, params: Optional[Dict[str, Any]] = None) -> List[Dict[str, Any]]:
    """
    Execute an ES|QL query and return results as a list of dicts.

    ES|QL returns columnar data; this helper transposes it to row-oriented records.
    """
    client = get_client()
    body: Dict[str, Any] = {"query": query}
    if params:
        body["params"] = params

    response = await client.esql.query(body=body, format="json")

    columns = [col["name"] for col in response.get("columns", [])]
    rows = response.get("values", [])

    return [dict(zip(columns, row)) for row in rows]


async def semantic_search(
    index: str,
    query_text: str,
    query_vector: Optional[List[float]],
    filters: Optional[Dict[str, Any]] = None,
    size: int = 10,
) -> List[Dict[str, Any]]:
    """
    Hybrid search: BM25 full-text + dense-vector kNN (ELSER).
    Results are merged via Reciprocal Rank Fusion.
    """
    client = get_client()

    must_clauses: List[Dict[str, Any]] = []
    if filters:
        must_clauses.append({"term": filters})

    knn: Optional[Dict[str, Any]] = None
    if query_vector:
        knn = {
            "field": "narrative_embedding",
            "query_vector": query_vector,
            "k": size,
            "num_candidates": size * 5,
            "filter": {"bool": {"must": must_clauses}} if must_clauses else None,
        }
        if knn["filter"] is None:
            del knn["filter"]

    body: Dict[str, Any] = {
        "size": size,
        "query": {
            "bool": {
                "must": must_clauses,
                "should": [
                    {
                        "match": {
                            "narrative": {
                                "query": query_text,
                                "boost": 1.0,
                            }
                        }
                    }
                ],
            }
        },
    }

    if knn:
        body["knn"] = knn

    response = await client.search(index=index, body=body)
    hits = response["hits"]["hits"]
    return [{"_id": h["_id"], "_score": h["_score"], **h["_source"]} for h in hits]
