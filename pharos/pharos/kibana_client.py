"""
PHAROS Kibana Client
--------------------
Async client for the Elastic Agent Builder API (Kibana).
Uses the same API key as Elasticsearch — no separate credential needed.

Endpoints used:
  POST /api/agent_builder/tools     – create/update an ES|QL or index_search tool
  POST /api/agent_builder/agents    – create/update an agent
  POST /api/agent_builder/converse  – invoke an agent (returns LLM reasoning + tool results)
  DELETE /api/agent_builder/tools/{id}
  DELETE /api/agent_builder/agents/{id}
"""

from __future__ import annotations

import json
import os
from typing import Any

import asyncio
import requests as _requests
from loguru import logger


class KibanaAgentBuilderClient:
    """Thin async wrapper around the Kibana Agent Builder REST API."""

    def __init__(self, kibana_url: str, api_key: str) -> None:
        self.base = kibana_url.rstrip("/")
        self._headers = {
            "Authorization": f"ApiKey {api_key}",
            "kbn-xsrf": "true",
            "Content-Type": "application/json",
        }

    # ------------------------------------------------------------------ #
    # Internal helpers                                                     #
    # ------------------------------------------------------------------ #

    async def _request(self, method: str, path: str, body: dict | None = None, retries: int = 3) -> tuple[int, str]:
        """Make an async HTTP request with retry logic.

        Runs `requests` (urllib3) in a thread via asyncio.to_thread so that the
        socket.getaddrinfo monkey-patch (applied in run_demo_agent_builder.py) is
        respected.  This avoids the asyncio ProactorEventLoop bypassing the patch
        on Windows when using async HTTP clients (httpx/aiohttp).
        """
        url = f"{self.base}{path}"
        last_err: Exception | None = None
        headers = self._headers

        def _sync(attempt_body: dict | None) -> tuple[int, str]:
            fn = getattr(_requests, method)
            kwargs: dict = {"headers": headers, "timeout": 90, "verify": True}
            if attempt_body is not None:
                kwargs["json"] = attempt_body
            resp = fn(url, **kwargs)
            return resp.status_code, resp.text

        for attempt in range(retries):
            try:
                return await asyncio.to_thread(_sync, body)
            except (_requests.exceptions.ConnectionError, _requests.exceptions.Timeout, OSError) as exc:
                last_err = exc
                wait = 2 ** attempt
                logger.warning(f"Kibana connection error (attempt {attempt+1}/{retries}), retrying in {wait}s: {exc}")
                await asyncio.sleep(wait)
        raise ConnectionError(f"Kibana unreachable after {retries} attempts: {last_err}")

    async def _post(self, path: str, body: dict) -> dict:
        status, raw = await self._request("post", path, body=body)
        if status not in (200, 201):
            logger.error(f"Kibana POST {path} → {status}: {raw[:400]}")
            return {"error": raw, "status": status}
        try:
            return json.loads(raw)
        except json.JSONDecodeError:
            return {"text": raw}

    async def _delete(self, path: str) -> bool:
        try:
            status, _ = await self._request("delete", path)
            return status in (200, 204)
        except Exception:
            return False  # Ignore delete failures (resource may not exist)

    async def _get(self, path: str) -> dict:
        status, raw = await self._request("get", path)
        if status != 200:
            return {"error": raw, "status": status}
        try:
            return json.loads(raw)
        except json.JSONDecodeError:
            return {"text": raw}

    # ------------------------------------------------------------------ #
    # Tools API                                                            #
    # ------------------------------------------------------------------ #

    async def upsert_tool(self, tool_def: dict) -> dict:
        """Create or overwrite a tool.  Agent Builder returns the tool object."""
        tool_id = tool_def["id"]
        # Try delete first (idempotent upsert)
        await self._delete(f"/api/agent_builder/tools/{tool_id}")
        result = await self._post("/api/agent_builder/tools", tool_def)
        if "error" not in result:
            logger.info(f"Kibana: Tool '{tool_id}' created.")
        return result

    async def delete_tool(self, tool_id: str) -> bool:
        ok = await self._delete(f"/api/agent_builder/tools/{tool_id}")
        if ok:
            logger.info(f"Kibana: Tool '{tool_id}' deleted.")
        return ok

    # ------------------------------------------------------------------ #
    # Agents API                                                           #
    # ------------------------------------------------------------------ #

    async def upsert_agent(self, agent_def: dict) -> dict:
        """Create or overwrite an agent."""
        agent_id = agent_def["id"]
        await self._delete(f"/api/agent_builder/agents/{agent_id}")
        result = await self._post("/api/agent_builder/agents", agent_def)
        if "error" not in result:
            logger.info(f"Kibana: Agent '{agent_id}' created.")
        return result

    async def delete_agent(self, agent_id: str) -> bool:
        ok = await self._delete(f"/api/agent_builder/agents/{agent_id}")
        if ok:
            logger.info(f"Kibana: Agent '{agent_id}' deleted.")
        return ok

    async def get_agent(self, agent_id: str) -> dict:
        return await self._get(f"/api/agent_builder/agents/{agent_id}")

    # ------------------------------------------------------------------ #
    # Converse API                                                         #
    # ------------------------------------------------------------------ #

    async def converse(
        self,
        agent_id: str,
        message: str,
        session_id: str | None = None,
    ) -> str:
        """
        Send a message to an Agent Builder agent and return the text response.

        The agent uses Elastic's Managed LLM to reason, selects ES|QL or search
        tools from the pharos-* indices, and returns a structured answer.
        """
        body: dict[str, Any] = {"agent_id": agent_id, "input": message}
        if session_id:
            body["session_id"] = session_id

        logger.debug(f"Kibana converse → agent={agent_id}: {message[:120]}...")
        result = await self._post("/api/agent_builder/converse", body)

        if "error" in result:
            logger.error(f"Kibana converse error for {agent_id}: {result['error'][:300]}")
            return ""

        # Agent Builder API returns: {"response": {"message": "..."}, "steps": [...], ...}
        response = result.get("response")
        if isinstance(response, dict):
            msg = response.get("message", "")
            if isinstance(msg, str) and msg:
                return msg
            # If message is not a plain string, stringify it
            if msg:
                return json.dumps(msg)

        if isinstance(response, str) and response:
            return response

        # Fallback: other field names (legacy/alternative shapes)
        for field in ("output", "content", "message", "text", "answer"):
            if field in result and isinstance(result[field], str):
                return result[field]

        # Fallback: last message role=assistant in messages list
        messages = result.get("messages", [])
        for msg in reversed(messages):
            if isinstance(msg, dict) and msg.get("role") == "assistant":
                content = msg.get("content", "")
                if isinstance(content, str):
                    return content
                if isinstance(content, list):
                    for part in content:
                        if isinstance(part, dict) and part.get("type") == "text":
                            return part.get("text", "")

        # Last resort: return the raw JSON so callers can still parse it
        logger.warning(f"Kibana: Unknown response shape from {agent_id}: {list(result.keys())}")
        return json.dumps(result)


def get_kibana_client() -> KibanaAgentBuilderClient:
    """Factory that reads credentials from environment variables."""
    url = os.getenv("KIBANA_ENDPOINT", "")
    # Accept KIBANA_API_KEY (preferred) or ES_API_KEY (same key works for both)
    key = os.getenv("KIBANA_API_KEY", "") or os.getenv("ES_API_KEY", "")
    if not url or not key:
        raise RuntimeError(
            "KIBANA_ENDPOINT and KIBANA_API_KEY (or ES_API_KEY) must be set in .env"
        )
    return KibanaAgentBuilderClient(kibana_url=url, api_key=key)
