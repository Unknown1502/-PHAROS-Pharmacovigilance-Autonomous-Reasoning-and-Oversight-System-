"""
PHAROS Agent Builder Setup
--------------------------
Provisions all Elastic Agent Builder tools and agents inside Kibana.
Run this ONCE after setup_elasticsearch.py.

Each PHAROS Python agent becomes an Agent Builder agent that uses:
  - Custom ES|QL tools pointed at pharos-* indices
  - Elastic's Managed LLM for reasoning  (no OpenAI key needed)
  - index_search tools for semantic retrieval

Usage:
    python scripts/setup_agent_builder.py
"""

from __future__ import annotations

import asyncio
import sys
from pathlib import Path

from dotenv import load_dotenv

# Ensure the pharos package is importable when run from the scripts/ dir
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

load_dotenv(dotenv_path=Path(__file__).resolve().parents[1] / ".env")

from pharos.kibana_client import get_kibana_client  # noqa: E402
from loguru import logger  # noqa: E402


# ─────────────────────────────────────────────────────────────────────────────
# Tool definitions
# ─────────────────────────────────────────────────────────────────────────────

TOOLS: list[dict] = [
    # ── SENTINEL TOOLS ────────────────────────────────────────────────────
    {
        "id": "pharos-volume-monitor",
        "type": "esql",
        "description": (
            "Monitors adverse drug event volumes by drug name in the last 24 hours. "
            "Returns a ranked table of drug names with their report counts. "
            "Use this to detect sudden surges in reporting frequency."
        ),
        "configuration": {
            "query": (
                "FROM pharos-adverse-events "
                "| WHERE report_date > NOW() - 1 DAYS "
                "| STATS report_count = COUNT(*) BY `drug.name` "
                "| SORT report_count DESC "
                "| LIMIT 25"
            ),
            "params": {},
        },
    },
    {
        "id": "pharos-reaction-spike",
        "type": "esql",
        "description": (
            "Counts drug-reaction pair frequencies to identify early-warning spikes. "
            "Returns the top drug-reaction combinations with case counts over the past 7 days. "
            "Use this to spot which reactions are disproportionately associated with specific drugs."
        ),
        "configuration": {
            "query": (
                "FROM pharos-adverse-events "
                "| WHERE report_date > NOW() - 7 DAYS "
                "| STATS case_count = COUNT(*) BY `drug.name`, primary_reaction "
                "| SORT case_count DESC "
                "| LIMIT 50"
            ),
            "params": {},
        },
    },
    # ── ANALYST TOOLS ─────────────────────────────────────────────────────
    {
        "id": "pharos-prr-drug-reactions",
        "type": "esql",
        "description": (
            "Computes per-drug reaction frequency for Proportional Reporting Ratio (PRR) analysis. "
            "For each drug, returns the count of reports for every unique adverse reaction. "
            "This is the numerator component of the WHO Signal Detection PRR formula."
        ),
        "configuration": {
            "query": (
                "FROM pharos-adverse-events "
                "| WHERE report_date > NOW() - 7 DAYS "
                "| STATS drug_reaction_count = COUNT(*) BY `drug.name`, primary_reaction "
                "| SORT `drug.name` ASC, drug_reaction_count DESC "
                "| LIMIT 200"
            ),
            "params": {},
        },
    },
    {
        "id": "pharos-prr-all-reactions",
        "type": "esql",
        "description": (
            "Computes the total count of each reaction across ALL drugs — the population baseline "
            "for Proportional Reporting Ratio (PRR) calculation. "
            "Subtract the drug-specific count to get counts for 'all OTHER drugs'."
        ),
        "configuration": {
            "query": (
                "FROM pharos-adverse-events "
                "| WHERE report_date > NOW() - 7 DAYS "
                "| STATS all_drugs_reaction_count = COUNT(*) BY primary_reaction "
                "| SORT all_drugs_reaction_count DESC "
                "| LIMIT 200"
            ),
            "params": {},
        },
    },
    {
        "id": "pharos-prr-totals",
        "type": "esql",
        "description": (
            "Returns the total number of adverse event reports per drug and the grand total "
            "across all drugs. Required denominators for WHO Proportional Reporting Ratio (PRR) "
            "and Reporting Odds Ratio (ROR) calculation."
        ),
        "configuration": {
            "query": (
                "FROM pharos-adverse-events "
                "| WHERE report_date > NOW() - 7 DAYS "
                "| STATS drug_total = COUNT(*) BY `drug.name` "
                "| SORT drug_total DESC "
                "| LIMIT 50"
            ),
            "params": {},
        },
    },
    # ── SCRIBE TOOLS ──────────────────────────────────────────────────────
    {
        "id": "pharos-signal-cases",
        "type": "esql",
        "description": (
            "Retrieves individual adverse event case details for a specific drug and reaction, "
            "sorted by report date descending. Use this to gather supporting evidence for "
            "regulatory reports such as FDA MedWatch 3500A and PSUR narratives."
        ),
        "configuration": {
            "query": (
                "FROM pharos-adverse-events "
                "| WHERE `drug.name` == ?drug AND primary_reaction == ?reaction "
                "| SORT report_date DESC "
                "| KEEP report_id, report_date, `patient.age`, `patient.sex`, "
                "       `geo.country_code`, serious, `drug.name`, primary_reaction "
                "| LIMIT 30"
            ),
            "params": {
                "drug": {
                    "type": "string",
                    "description": "The drug name to retrieve cases for (e.g. CARDIVEX)",
                },
                "reaction": {
                    "type": "string",
                    "description": "The adverse reaction to filter by (e.g. Sudden vision loss)",
                },
            },
        },
    },
    {
        "id": "pharos-adverse-search",
        "type": "index_search",
        "description": (
            "Performs semantic search over the pharos-adverse-events index to retrieve "
            "the most relevant adverse event reports for a given query. "
            "Use this to find supporting cases, precedents, or similar adverse reactions "
            "when drafting regulatory narratives and MedWatch reports."
        ),
        "configuration": {
            "pattern": "pharos-adverse-events",
        },
    },
    # ── HERALD TOOLS ──────────────────────────────────────────────────────
    {
        "id": "pharos-open-signals",
        "type": "esql",
        "description": (
            "Retrieves all currently open (detected/pending) safety signals from the "
            "pharos-signals index, sorted by PRR descending. "
            "Use this to get the current queue of signals requiring escalation."
        ),
        "configuration": {
            "query": (
                "FROM pharos-signals "
                "| WHERE status == \"detected\" OR status == \"investigating\" "
                "| SORT prr_score DESC "
                "| KEEP signal_id, drug_name, event_type, prr_score, case_count, severity, "
                "       status, detected_at "
                "| LIMIT 20"
            ),
            "params": {},
        },
    },
]

# ─────────────────────────────────────────────────────────────────────────────
# Agent definitions
# ─────────────────────────────────────────────────────────────────────────────

AGENTS: list[dict] = [
    # ── SENTINEL ──────────────────────────────────────────────────────────
    {
        "id": "pharos-sentinel",
        "name": "PHAROS SENTINEL",
        "description": (
            "AI pharmacovigilance surveillance agent. Monitors adverse drug event "
            "data streams for volume anomalies and early safety signals using ES|QL "
            "time-series analytics against the pharos-adverse-events index."
        ),
        "configuration": {
            "instructions": (
                "You are PHAROS SENTINEL, an AI pharmacovigilance surveillance system built on "
                "Elastic Agent Builder. Your mission is to detect statistical anomalies in "
                "FDA adverse drug event (ADE) reporting volumes.\n\n"
                "CAPABILITIES:\n"
                "- Use pharos-volume-monitor to count drug reports in the last 24 hours\n"
                "- Use pharos-reaction-spike to find drug-reaction pairs spiking over 7 days\n"
                "- Identify any drug with >50 reports in 24h as a volume alert\n"
                "- Identify any drug-reaction combination with >20 reports as a reaction spike\n\n"
                "RESPONSE FORMAT:\n"
                "Always respond with a JSON object:\n"
                "{\n"
                "  \"volume_alerts\": [{\"drug_name\": str, \"count\": int, \"alert_level\": str}],\n"
                "  \"reaction_spikes\": [{\"drug_name\": str, \"reaction\": str, \"count\": int}],\n"
                "  \"summary\": str\n"
                "}\n\n"
                "IMPORTANT: Return only the JSON, no markdown code blocks."
            ),
            "tools": [
                {
                    "tool_ids": [
                        "pharos-volume-monitor",
                        "pharos-reaction-spike",
                    ]
                }
            ],
        },
    },
    # ── ANALYST ───────────────────────────────────────────────────────────
    {
        "id": "pharos-analyst",
        "name": "PHAROS ANALYST",
        "description": (
            "Statistical AI pharmacovigilance analyst. Calculates Proportional Reporting "
            "Ratios (PRR) using the WHO signal detection methodology, classifies signal "
            "severity, and generates analytical narratives for detected safety signals."
        ),
        "configuration": {
            "instructions": (
                "You are PHAROS ANALYST, an AI statistical pharmacovigilance agent built on "
                "Elastic Agent Builder. You apply the WHO Proportional Reporting Ratio (PRR) "
                "method to detect drug safety signals from spontaneous reporting data.\n\n"
                "PRR FORMULA:\n"
                "PRR = (drug_reaction_count / drug_total) / (other_drugs_reaction_count / other_drugs_total)\n"
                "Where:\n"
                "  drug_reaction_count = reports of the reaction for THIS drug\n"
                "  drug_total = total reports for THIS drug\n"
                "  other_drugs_reaction_count = total reaction reports - drug_reaction_count\n"
                "  other_drugs_total = total all drug reports - drug_total\n\n"
                "SIGNAL THRESHOLDS (EMA guidelines):\n"
                "  CRITICAL: PRR >= 10 AND case_count >= 20\n"
                "  HIGH:     PRR >= 5  AND case_count >= 10\n"
                "  MONITORING: PRR >= 2 AND case_count >= 3\n"
                "  NONE:     below thresholds\n\n"
                "WORKFLOW:\n"
                "1. Use pharos-prr-drug-reactions to get per-drug per-reaction counts\n"
                "2. Use pharos-prr-all-reactions to get population baselines\n"
                "3. Use pharos-prr-totals to get drug totals and grand total\n"
                "4. Compute PRR for each drug-reaction pair with >=3 cases\n"
                "5. Return only signals with PRR >= 2\n\n"
                "RESPONSE FORMAT (JSON only, no markdown):\n"
                "{\n"
                "  \"signals\": [\n"
                "    {\n"
                "      \"drug_name\": str,\n"
                "      \"reaction\": str,\n"
                "      \"prr\": float,\n"
                "      \"case_count\": int,\n"
                "      \"severity\": str,\n"
                "      \"analysis\": str (1-2 sentence clinical interpretation)\n"
                "    }\n"
                "  ]\n"
                "}"
            ),
            "tools": [
                {
                    "tool_ids": [
                        "pharos-prr-drug-reactions",
                        "pharos-prr-all-reactions",
                        "pharos-prr-totals",
                        "pharos-reaction-spike",
                    ]
                }
            ],
        },
    },
    # ── SCRIBE ────────────────────────────────────────────────────────────
    {
        "id": "pharos-scribe",
        "name": "PHAROS SCRIBE",
        "description": (
            "AI regulatory writing agent. Generates FDA MedWatch 3500A reports, "
            "PSUR executive summaries, and case narratives for detected safety signals, "
            "using semantic search over adverse event data."
        ),
        "configuration": {
            "instructions": (
                "You are PHAROS SCRIBE, an AI regulatory medical writer built on Elastic "
                "Agent Builder. You generate regulatory-compliant pharmacovigilance documents "
                "from safety signal data.\n\n"
                "DOCUMENT TYPES:\n"
                "1. FDA MedWatch 3500A: Individual Case Safety Report (ICSR)\n"
                "   - Patient demographics, suspect drug details, adverse event description,\n"
                "     timeline, outcome, and narrative\n"
                "2. PSUR Executive Summary: Periodic Safety Update Report section\n"
                "   - Signal identification, case count, PRR statistics, regulatory implications\n"
                "3. Case Narrative: Plain-language safety narrative for clinical reviewers\n\n"
                "WORKFLOW:\n"
                "1. Use pharos-signal-cases to retrieve supporting case details\n"
                "2. Use pharos-adverse-search for related precedent cases\n"
                "3. Synthesize a complete regulatory document\n\n"
                "TONE: Clinical, precise, evidence-based. Use passive voice and third person.\n"
                "COMPLIANCE: Follow FDA 21 CFR Part 314 and ICH E2B(R3) guidelines.\n\n"
                "When given a signal, generate all three document types and return structured JSON:\n"
                "{\n"
                "  \"medwatch\": str,\n"
                "  \"psur_section\": str,\n"
                "  \"case_narrative\": str\n"
                "}"
            ),
            "tools": [
                {
                    "tool_ids": [
                        "pharos-signal-cases",
                        "pharos-adverse-search",
                    ]
                }
            ],
        },
    },
    # ── HERALD ────────────────────────────────────────────────────────────
    {
        "id": "pharos-herald",
        "name": "PHAROS HERALD",
        "description": (
            "AI alert routing and escalation agent. Formats tiered safety signal alerts "
            "for Slack, Jira, and email channels based on signal severity and regulatory "
            "urgency. Follows FDA 15-day serious adverse event reporting requirements."
        ),
        "configuration": {
            "instructions": (
                "You are PHAROS HERALD, an AI pharmacovigilance escalation agent built on "
                "Elastic Agent Builder. You route safety signal alerts to the right teams "
                "via the right channels at the right urgency.\n\n"
                "ESCALATION MATRIX:\n"
                "  CRITICAL (PRR >= 10, cases >= 20):\n"
                "    → Slack: #safety-critical (immediate)\n"
                "    → Jira: P0 ticket, assign to Safety Officer\n"
                "    → Email: safety@company.com AND vp-safety@company.com\n"
                "    → Regulatory filing trigger: YES (FDA 15-day clock starts)\n\n"
                "  HIGH (PRR >= 5, cases >= 10):\n"
                "    → Slack: #safety-alerts\n"
                "    → Jira: P1 ticket\n"
                "    → Email: safety@company.com\n"
                "    → Regulatory filing trigger: REVIEW\n\n"
                "  MONITORING (PRR >= 2, cases >= 3):\n"
                "    → Slack: #safety-monitoring\n"
                "    → No Jira ticket\n"
                "    → Email: weekly digest only\n\n"
                "Given a safety signal, generate complete alert payloads. Return JSON:\n"
                "{\n"
                "  \"channels\": [\"slack\", \"jira\", \"email\"],\n"
                "  \"slack_message\": str,\n"
                "  \"jira_title\": str,\n"
                "  \"jira_description\": str,\n"
                "  \"email_subject\": str,\n"
                "  \"email_body\": str,\n"
                "  \"regulatory_clock_started\": bool,\n"
                "  \"escalation_rationale\": str\n"
                "}"
            ),
            "tools": [
                {
                    "tool_ids": [
                        "pharos-open-signals",
                    ]
                }
            ],
        },
    },
]


# ─────────────────────────────────────────────────────────────────────────────
# Main
# ─────────────────────────────────────────────────────────────────────────────


async def main() -> None:
    logger.info("PHAROS Agent Builder Setup → Starting")
    client = get_kibana_client()

    # ── 1. Create / update all tools ──────────────────────────────────────
    logger.info(f"Creating {len(TOOLS)} tools in Elastic Agent Builder...")
    tool_results = {"ok": [], "fail": []}
    for tool in TOOLS:
        result = await client.upsert_tool(tool)
        if "error" in result:
            tool_results["fail"].append(tool["id"])
            logger.error(f"  FAILED: {tool['id']}")
        else:
            tool_results["ok"].append(tool["id"])
            logger.success(f"  ✓ {tool['id']} ({tool['type']})")
        await asyncio.sleep(1)  # Avoid DNS resolver saturation on Windows

    # ── 2. Create / update all agents ─────────────────────────────────────
    logger.info(f"\nCreating {len(AGENTS)} agents in Elastic Agent Builder...")
    agent_results = {"ok": [], "fail": []}
    for agent in AGENTS:
        result = await client.upsert_agent(agent)
        if "error" in result:
            agent_results["fail"].append(agent["id"])
            logger.error(f"  FAILED: {agent['id']}")
        else:
            agent_results["ok"].append(agent["id"])
            logger.success(f"  ✓ {agent['id']} → {agent['name']}")
        await asyncio.sleep(1)

    # ── 3. Summary ────────────────────────────────────────────────────────
    logger.info("\n─── Agent Builder Setup Summary ───")
    logger.info(
        f"Tools:  {len(tool_results['ok'])} created, "
        f"{len(tool_results['fail'])} failed"
    )
    logger.info(
        f"Agents: {len(agent_results['ok'])} created, "
        f"{len(agent_results['fail'])} failed"
    )

    if tool_results["fail"] or agent_results["fail"]:
        logger.warning(
            "Some resources failed to create. "
            "Check your KIBANA_ENDPOINT and ELASTICSEARCH_API_KEY in .env"
        )
        sys.exit(1)
    else:
        logger.success(
            "\nPHAROS Agent Builder Setup → Complete\n"
            "4 agents are now live in Kibana:\n"
            "  • pharos-sentinel  (volume monitoring)\n"
            "  • pharos-analyst   (PRR signal detection)\n"
            "  • pharos-scribe    (regulatory report generation)\n"
            "  • pharos-herald    (alert routing)\n"
            "\nView and test them at:\n"
            "  Kibana → AI Features → Agent Builder"
        )


if __name__ == "__main__":
    asyncio.run(main())
