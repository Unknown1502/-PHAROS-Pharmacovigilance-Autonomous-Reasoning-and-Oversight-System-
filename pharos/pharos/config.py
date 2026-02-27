"""
PHAROS — Central Configuration
Loads all settings from environment variables via pydantic-settings.
"""

from __future__ import annotations

from functools import lru_cache
from typing import Literal

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        case_sensitive=False,
        extra="ignore",
    )

    # ── Elasticsearch ────────────────────────────────────────────────────────
    es_endpoint: str = Field(..., description="Elasticsearch serverless endpoint URL")
    es_api_key: str = Field(..., description="Elasticsearch API key")

    # ── Kibana ───────────────────────────────────────────────────────────────
    kibana_endpoint: str = Field(..., description="Kibana serverless endpoint URL")
    kibana_api_key: str = Field(..., description="Kibana API key")

    # ── LLM ──────────────────────────────────────────────────────────────────
    llm_provider: Literal["openai", "anthropic", "azure_openai"] = "openai"
    openai_api_key: str = ""
    anthropic_api_key: str = ""

    # ── Slack ────────────────────────────────────────────────────────────────
    slack_webhook_critical: str = ""
    slack_webhook_high: str = ""
    slack_webhook_monitoring: str = ""
    slack_bot_token: str = ""

    # ── Jira ─────────────────────────────────────────────────────────────────
    jira_base_url: str = ""
    jira_user_email: str = ""
    jira_api_token: str = ""
    jira_project_key: str = "SAFETY"

    # ── Email ────────────────────────────────────────────────────────────────
    smtp_host: str = "smtp.gmail.com"
    smtp_port: int = 587
    smtp_user: str = ""
    smtp_password: str = ""
    safety_officer_email: str = ""
    regulatory_email: str = ""
    vp_safety_email: str = ""

    # ── FDA FAERS ────────────────────────────────────────────────────────────
    faers_api_base: str = "https://api.fda.gov/drug/event.json"
    faers_api_key: str = ""

    # ── Application ──────────────────────────────────────────────────────────
    pharos_api_host: str = "0.0.0.0"
    pharos_api_port: int = 8000
    pharos_log_level: str = "INFO"

    # ── Signal Detection Thresholds ──────────────────────────────────────────
    prr_critical_threshold: float = 5.0
    prr_high_threshold: float = 2.0
    prr_monitoring_threshold: float = 1.5
    geo_cluster_radius_km: float = 500.0
    temporal_window_days: int = 90
    min_case_count: int = 3


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    return Settings()
