"""
PHAROS — Elasticsearch Index Setup Script
Run this once after configuring your .env to create all required indices.

Usage:
    python scripts/setup_elasticsearch.py
"""

from __future__ import annotations

import asyncio
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent))

from loguru import logger
from pharos.es_client import (
    ALL_INDICES,
    INDEX_ADVERSE_EVENTS,
    INDEX_AUDIT_LOG,
    INDEX_REGULATORY_REPORTS,
    INDEX_SIGNALS,
    close_client,
    count_documents,
    ensure_indices_exist,
    get_client,
)


async def main() -> None:
    logger.info("PHAROS Elasticsearch Setup — Starting")

    # Verify connection
    client = get_client()
    try:
        info = await client.info()
        logger.info(f"Connected to Elasticsearch: {info['version']['number']}")
    except Exception as exc:
        logger.error(f"Failed to connect to Elasticsearch: {exc}")
        logger.error("Check your ES_ENDPOINT and ES_API_KEY in .env")
        sys.exit(1)

    # Delete existing indices to pick up mapping changes
    logger.info("Removing any existing PHAROS indices (fresh mapping)...")
    for index in ALL_INDICES:
        try:
            exists = await client.indices.exists(index=index)
            if exists:
                await client.indices.delete(index=index)
                logger.info(f"  Deleted: {index}")
        except Exception as exc:
            logger.warning(f"  Could not delete {index}: {exc}")

    # Create indices
    logger.info("Creating PHAROS indices with mappings...")
    await ensure_indices_exist()

    # Report document counts
    logger.info("Index status:")
    for index in ALL_INDICES:
        count = await count_documents(index)
        logger.info(f"  {index}: {count} documents")

    await close_client()
    logger.info("PHAROS Elasticsearch Setup — Complete")


if __name__ == "__main__":
    asyncio.run(main())
