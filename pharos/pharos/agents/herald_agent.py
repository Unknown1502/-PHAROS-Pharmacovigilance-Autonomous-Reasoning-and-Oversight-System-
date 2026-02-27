"""
PHAROS — HERALD Agent
The action-execution agent: sends Slack alerts, creates Jira tickets,
dispatches email notifications, and orchestrates escalation chains.

Maps to the Elastic Agent Builder "HERALD" agent using:
    - Elastic Workflows : multi-step escalation automation
    - Search tool       : retrieve signal context before dispatching alerts
"""

from __future__ import annotations

import asyncio
import json
import smtplib
import ssl
from datetime import datetime
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText
from typing import Any, Dict, List, Optional
from uuid import uuid4

import aiohttp
import requests
from loguru import logger
from tenacity import retry, stop_after_attempt, wait_exponential

from pharos.config import get_settings
from pharos.es_client import INDEX_AUDIT_LOG, INDEX_SIGNALS, bulk_index, get_client
from pharos.models import ActionAuditLog, ActionType, Signal, Severity, SignalStatus


# ── Slack Payload Builders ────────────────────────────────────────────────────


def _build_slack_payload(signal: Signal, report_id: Optional[str] = None) -> Dict[str, Any]:
    """Build a rich Slack Block Kit message for a detected signal."""
    severity_icons = {
        Severity.CRITICAL: ":rotating_light:",
        Severity.HIGH: ":warning:",
        Severity.MONITORING: ":mag:",
    }
    severity_colors = {
        Severity.CRITICAL: "#FF0000",
        Severity.HIGH: "#FF8C00",
        Severity.MONITORING: "#FFD700",
    }

    icon = severity_icons.get(signal.severity, ":information_source:")
    color = severity_colors.get(signal.severity, "#808080")

    geo_text = (
        f"Geographic cluster: {', '.join(signal.geo_cluster.countries[:5])}"
        if signal.geo_cluster
        else "No geographic cluster detected"
    )

    fields = [
        {"type": "mrkdwn", "text": f"*Drug:*\n`{signal.drug_name}`"},
        {"type": "mrkdwn", "text": f"*Reaction:*\n`{signal.event_type}`"},
        {"type": "mrkdwn", "text": f"*PRR Score:*\n`{signal.prr_score:.4f}`"},
        {"type": "mrkdwn", "text": f"*Cases (90d):*\n`{signal.case_count}`"},
        {"type": "mrkdwn", "text": f"*Severity:*\n`{signal.severity.value.upper()}`"},
        {"type": "mrkdwn", "text": f"*Geography:*\n{geo_text}"},
    ]

    blocks = [
        {
            "type": "header",
            "text": {
                "type": "plain_text",
                "text": f"PHAROS Drug Safety Signal Detected",
            },
        },
        {
            "type": "section",
            "text": {
                "type": "mrkdwn",
                "text": (
                    f"{icon} *{signal.severity.value.upper()} SAFETY SIGNAL*\n"
                    f"Signal ID: `{signal.signal_id}`\n"
                    f"Detected at: {signal.detected_at.strftime('%Y-%m-%d %H:%M:%S UTC')}"
                ),
            },
        },
        {"type": "section", "fields": fields},
        {
            "type": "section",
            "text": {
                "type": "mrkdwn",
                "text": f"*Analyst Reasoning:*\n```{signal.analyst_reasoning[:500]}```",
            },
        },
    ]

    if report_id:
        blocks.append(
            {
                "type": "section",
                "text": {
                    "type": "mrkdwn",
                    "text": f"Regulatory report generated: `{report_id}`",
                },
            }
        )

    blocks.append({"type": "divider"})

    return {
        "attachments": [
            {
                "color": color,
                "blocks": blocks,
                "fallback": (
                    f"PHAROS SIGNAL: {signal.drug_name} / "
                    f"{signal.event_type} — PRR={signal.prr_score:.2f}"
                ),
            }
        ]
    }


# ── HERALD Agent ──────────────────────────────────────────────────────────────


class HeraldAgent:
    """
    HERALD dispatches verified safety signals to operational channels
    and maintains a complete audit trail in Elasticsearch.

    Escalation chain:
        CRITICAL → Slack (critical channel) + Jira (P1) + Email (safety officer + VP)
        HIGH     → Slack (high channel) + Jira (P2) + Email (safety officer)
        MONITORING → Weekly Slack digest (monitoring channel)
    """

    AGENT_NAME = "PHAROS-HERALD"

    def __init__(self) -> None:
        self.settings = get_settings()

    # ── Slack ─────────────────────────────────────────────────────────────────

    async def _send_slack(
        self, webhook_url: str, payload: Dict[str, Any], signal: Signal
    ) -> bool:
        if not webhook_url or "XXXX" in webhook_url or "hooks.slack.com/services/XXXX" in webhook_url:
            logger.info(
                f"HERALD Slack (simulated): Signal={signal.signal_id}, "
                f"Drug={signal.drug_name}, Severity={signal.severity.value.upper()}"
            )
            return True  # Treat as success for demo

        try:
            async with aiohttp.ClientSession() as session:
                async with session.post(
                    webhook_url, json=payload, timeout=aiohttp.ClientTimeout(total=10)
                ) as resp:
                    success = resp.status == 200
                    if not success:
                        body = await resp.text()
                        logger.error(f"HERALD Slack failed: {resp.status} — {body}")
                    return success
        except Exception as exc:
            logger.error(f"HERALD Slack error: {exc}")
            return False

    def _select_webhook(self, severity: Severity) -> str:
        mapping = {
            Severity.CRITICAL: self.settings.slack_webhook_critical,
            Severity.HIGH: self.settings.slack_webhook_high,
            Severity.MONITORING: self.settings.slack_webhook_monitoring,
        }
        return mapping.get(severity, "")

    # ── Jira ──────────────────────────────────────────────────────────────────

    def _create_jira_ticket(self, signal: Signal) -> Optional[Dict[str, Any]]:
        """Create a Jira issue for the detected signal (synchronous REST call)."""
        if not self.settings.jira_base_url or not self.settings.jira_api_token:
            logger.warning("HERALD: Jira not configured. Logging ticket details only.")
            ticket = {
                "summary": f"[PHAROS] Safety Signal: {signal.drug_name} / {signal.event_type}",
                "signal_id": signal.signal_id,
                "severity": signal.severity.value,
            }
            logger.info(f"HERALD Jira ticket (simulated): {ticket}")
            return {"key": f"SAFETY-{signal.signal_id[:6]}", "simulated": True}

        priority_map = {
            Severity.CRITICAL: "Highest",
            Severity.HIGH: "High",
            Severity.MONITORING: "Medium",
        }

        geo_clause = (
            f"Geographic cluster: {', '.join(signal.geo_cluster.countries[:5])}"
            if signal.geo_cluster
            else "No geographic cluster."
        )

        payload = {
            "fields": {
                "project": {"key": self.settings.jira_project_key},
                "summary": (
                    f"[PHAROS SIGNAL] {signal.severity.value.upper()} — "
                    f"{signal.drug_name} / {signal.event_type}"
                ),
                "description": {
                    "type": "doc",
                    "version": 1,
                    "content": [
                        {
                            "type": "paragraph",
                            "content": [
                                {"type": "text", "text": (
                                    f"Signal ID: {signal.signal_id}\n"
                                    f"Drug: {signal.drug_name}\n"
                                    f"Reaction: {signal.event_type}\n"
                                    f"PRR: {signal.prr_score:.4f}\n"
                                    f"Cases: {signal.case_count}\n"
                                    f"{geo_clause}\n\n"
                                    f"Analyst Reasoning:\n{signal.analyst_reasoning}"
                                )}
                            ],
                        }
                    ],
                },
                "issuetype": {"name": "Task"},
                "priority": {"name": priority_map.get(signal.severity, "Medium")},
                "labels": ["pharos", "pharmacovigilance", signal.drug_name.lower()],
            }
        }

        try:
            # Skip if Jira credentials are placeholders
            if (not self.settings.jira_api_token
                    or "<" in self.settings.jira_api_token
                    or "<" in self.settings.jira_base_url):
                logger.warning("HERALD: Jira not configured — skipping ticket creation.")
                return None
            resp = requests.post(
                f"{self.settings.jira_base_url}/rest/api/3/issue",
                json=payload,
                auth=(self.settings.jira_user_email, self.settings.jira_api_token),
                headers={"Accept": "application/json", "Content-Type": "application/json"},
                timeout=15,
            )
            resp.raise_for_status()
            return resp.json()
        except Exception as exc:
            logger.error(f"HERALD Jira error: {exc}")
            return None

    # ── Email ─────────────────────────────────────────────────────────────────

    def _send_email_alert(
        self, signal: Signal, recipient: str, subject_prefix: str = ""
    ) -> bool:
        """Send an email alert to the designated safety contact."""
        if (not self.settings.smtp_user
                or not self.settings.safety_officer_email
                or "<" in self.settings.smtp_user
                or "<" in self.settings.smtp_password):
            logger.info(
                f"HERALD Email (simulated): To={recipient}, Signal={signal.signal_id}, "
                f"Drug={signal.drug_name}, Severity={signal.severity.value.upper()}"
            )
            return True  # Treat as success for demo when not configured

        subject = (
            f"{subject_prefix}[PHAROS ALERT] {signal.severity.value.upper()} Safety Signal: "
            f"{signal.drug_name} — {signal.event_type}"
        )

        body = f"""
PHAROS Pharmacovigilance Alert — {datetime.utcnow().strftime("%Y-%m-%d %H:%M UTC")}

Signal ID  : {signal.signal_id}
Drug       : {signal.drug_name}
Reaction   : {signal.event_type}
Severity   : {signal.severity.value.upper()}
PRR Score  : {signal.prr_score:.4f}
Case Count : {signal.case_count} (90-day window)

Analyst Reasoning:
{signal.analyst_reasoning}

{"Geographic Cluster: " + ", ".join(signal.geo_cluster.countries[:5]) if signal.geo_cluster else "No geographic cluster."}

Action required within 15 days per FDA 21 CFR 314.81.
This alert was generated by the PHAROS autonomous pharmacovigilance system.
        """.strip()

        try:
            msg = MIMEMultipart()
            msg["From"] = self.settings.smtp_user
            msg["To"] = recipient
            msg["Subject"] = subject
            msg.attach(MIMEText(body, "plain"))

            ctx = ssl.create_default_context()
            with smtplib.SMTP(self.settings.smtp_host, self.settings.smtp_port) as server:
                server.ehlo()
                server.starttls(context=ctx)
                server.login(self.settings.smtp_user, self.settings.smtp_password)
                server.sendmail(self.settings.smtp_user, recipient, msg.as_string())
            return True

        except Exception as exc:
            logger.error(f"HERALD Email error: {exc}")
            return False

    # ── Audit Log ─────────────────────────────────────────────────────────────

    async def _log_action(
        self,
        action_type: ActionType,
        signal: Signal,
        destination: str,
        success: bool,
        escalated: bool = False,
    ) -> None:
        log = ActionAuditLog(
            event_id=f"HERALD-{uuid4().hex[:10].upper()}",
            agent=self.AGENT_NAME,
            action_type=action_type,
            signal_id=signal.signal_id,
            drug_name=signal.drug_name,
            severity=signal.severity,
            destination=destination,
            payload_summary=(
                f"{action_type.value} for signal {signal.signal_id} "
                f"({signal.severity.value}) to {destination}"
            ),
            success=success,
            escalated=escalated,
        )
        doc = json.loads(log.model_dump_json())
        doc["_id"] = log.event_id
        await bulk_index(INDEX_AUDIT_LOG, [doc])

    # ── Update Signal After Dispatch ──────────────────────────────────────────

    async def _mark_signal_notified(self, signal: Signal, action_summary: str) -> None:
        client = get_client()
        try:
            await client.update(
                index=INDEX_SIGNALS,
                id=signal.signal_id,
                body={
                    "doc": {
                        "status": SignalStatus.ESCALATED.value,
                        "action_taken": action_summary,
                    }
                },
            )
        except Exception as exc:
            logger.warning(f"HERALD: Could not update signal status: {exc}")

    # ── Dispatch by Severity ──────────────────────────────────────────────────

    async def dispatch_critical(self, signal: Signal) -> Dict[str, Any]:
        """CRITICAL path: Slack + Jira P1 + Email to safety officer + VP."""
        results: Dict[str, Any] = {}

        # 1. Slack
        payload = _build_slack_payload(signal, signal.report_id)
        slack_ok = await self._send_slack(
            self.settings.slack_webhook_critical, payload, signal
        )
        results["slack"] = slack_ok
        await self._log_action(ActionType.SLACK_ALERT, signal, "slack-critical", slack_ok, escalated=True)

        # 2. Jira
        jira_result = self._create_jira_ticket(signal)
        results["jira"] = jira_result
        await self._log_action(ActionType.JIRA_TICKET, signal, "jira-P1", jira_result is not None, escalated=True)

        # 3. Safety officer email
        email_ok = self._send_email_alert(
            signal, self.settings.safety_officer_email, subject_prefix="[CRITICAL] "
        )
        results["email_safety_officer"] = email_ok
        await self._log_action(ActionType.EMAIL_ALERT, signal, self.settings.safety_officer_email, email_ok)

        # 4. VP escalation
        vp_ok = self._send_email_alert(
            signal, self.settings.vp_safety_email, subject_prefix="[EXECUTIVE ESCALATION] "
        )
        results["email_vp"] = vp_ok
        await self._log_action(ActionType.ESCALATION, signal, self.settings.vp_safety_email, vp_ok, escalated=True)

        await self._mark_signal_notified(signal, "CRITICAL escalation dispatched via Slack + Jira P1 + email")
        return results

    async def dispatch_high(self, signal: Signal) -> Dict[str, Any]:
        """HIGH path: Slack + Jira P2 + Email to safety officer."""
        results: Dict[str, Any] = {}

        payload = _build_slack_payload(signal, signal.report_id)
        slack_ok = await self._send_slack(
            self.settings.slack_webhook_high, payload, signal
        )
        results["slack"] = slack_ok
        await self._log_action(ActionType.SLACK_ALERT, signal, "slack-high", slack_ok)

        jira_result = self._create_jira_ticket(signal)
        results["jira"] = jira_result
        await self._log_action(ActionType.JIRA_TICKET, signal, "jira-P2", jira_result is not None)

        email_ok = self._send_email_alert(signal, self.settings.safety_officer_email)
        results["email_safety_officer"] = email_ok
        await self._log_action(ActionType.EMAIL_ALERT, signal, self.settings.safety_officer_email, email_ok)

        await self._mark_signal_notified(signal, "HIGH priority: Slack + Jira P2 + safety officer email")
        return results

    async def dispatch_monitoring(self, signal: Signal) -> Dict[str, Any]:
        """MONITORING path: Slack digest only."""
        payload = _build_slack_payload(signal)
        slack_ok = await self._send_slack(
            self.settings.slack_webhook_monitoring, payload, signal
        )
        await self._log_action(ActionType.SLACK_ALERT, signal, "slack-monitoring", slack_ok)
        await self._mark_signal_notified(signal, "MONITORING: Slack digest only")
        return {"slack": slack_ok}

    # ── Full Agent Run ────────────────────────────────────────────────────────

    async def run(self, signals: List[Signal]) -> Dict[str, Any]:
        """
        Full HERALD agent execution cycle.
        Routes each signal through the appropriate escalation path.
        """
        logger.info(f"HERALD agent starting: processing {len(signals)} signals.")

        dispatch_results: List[Dict[str, Any]] = []

        for signal in signals:
            logger.info(
                f"HERALD dispatching: {signal.signal_id} — {signal.severity.value.upper()}"
            )
            try:
                if signal.severity == Severity.CRITICAL:
                    result = await self.dispatch_critical(signal)
                elif signal.severity == Severity.HIGH:
                    result = await self.dispatch_high(signal)
                elif signal.severity == Severity.MONITORING:
                    result = await self.dispatch_monitoring(signal)
                else:
                    result = {"skipped": True, "reason": "severity is NONE"}

                dispatch_results.append(
                    {"signal_id": signal.signal_id, "severity": signal.severity.value, **result}
                )

            except Exception as exc:
                logger.error(f"HERALD dispatch failed for {signal.signal_id}: {exc}")
                dispatch_results.append(
                    {"signal_id": signal.signal_id, "error": str(exc)}
                )

        logger.info(f"HERALD complete: {len(dispatch_results)} signals dispatched.")
        return {
            "agent": self.AGENT_NAME,
            "dispatched": len(dispatch_results),
            "results": dispatch_results,
        }
