"""
PHAROS — Elastic Agent Builder Demo
=====================================
Runs the PHAROS pipeline using Elastic Agent Builder as the intelligence layer.

Each stage calls a Kibana Agent Builder agent via the /converse REST API:
  • SENTINEL → pharos-sentinel agent (ES|QL volume monitoring)
  • ANALYST  → pharos-analyst agent  (ES|QL PRR calculation)
  • SCRIBE   → pharos-scribe agent   (semantic search + report generation)
  • HERALD   → pharos-herald agent   (alert routing)

Prerequisites:
  1. Run: python scripts/setup_elasticsearch.py
  2. Run: python scripts/setup_agent_builder.py
  3. Run: python demo/run_demo_agent_builder.py --drug CARDIVEX

Usage:
    python demo/run_demo_agent_builder.py
    python demo/run_demo_agent_builder.py --drug CARDIVEX --reaction "Sudden vision loss" --count 30
"""

from __future__ import annotations

import asyncio
import sys
from pathlib import Path
from typing import Optional

import typer
from dotenv import load_dotenv
from loguru import logger
from rich.console import Console
from rich.panel import Panel
from rich.progress import Progress, SpinnerColumn, TextColumn
from rich.table import Table

sys.path.insert(0, str(Path(__file__).parent.parent))

# Load .env from the project root (one level up from demo/)
load_dotenv(dotenv_path=Path(__file__).parent.parent / ".env")

# ── DNS override ──────────────────────────────────────────────────────────────
# The local corporate DNS refuses to resolve *.elastic.cloud hostnames.
# Monkey-patch socket.getaddrinfo to use pre-resolved IPs for Elastic endpoints
# so both elasticsearch-py AND aiohttp route correctly without system changes.
import socket as _socket

_ORIG_GETADDRINFO = _socket.getaddrinfo
_DNS_MAP: dict[str, str] = {}

# Resolve at import time using a quick subprocess nslookup via Google DNS
import subprocess as _sub

for _host in [
    "my-elasticsearch-project-f54de3.es.us-central1.gcp.elastic.cloud",
    "my-elasticsearch-project-f54de3.kb.us-central1.gcp.elastic.cloud",
]:
    try:
        # Use subprocess.run (not check_output) so nslookup exit code != 0 is tolerated
        _result = _sub.run(
            ["nslookup", _host, "8.8.8.8"],
            capture_output=True, text=True, timeout=10
        )
        _out = _result.stdout + _result.stderr  # nslookup sometimes writes to stderr
        for _line in _out.splitlines():
            _line = _line.strip()
            if _line.startswith("Address:") and not _line.endswith("8.8.8.8"):
                _ip = _line.split(":", 1)[1].strip()
                if _ip:
                    _DNS_MAP[_host] = _ip
                    break
    except Exception:
        pass


def _patched_getaddrinfo(host: str, port, *args, **kwargs):  # type: ignore[override]
    return _ORIG_GETADDRINFO(_DNS_MAP.get(host, host), port, *args, **kwargs)


if _DNS_MAP:
    _socket.getaddrinfo = _patched_getaddrinfo
# ─────────────────────────────────────────────────────────────────────────────

from pharos.es_client import ensure_indices_exist
from pharos.ingestion.synthetic_generator import inject_background_noise, inject_demo_burst
from pharos.agents.ab_pipeline import run_analyst, run_herald, run_scribe, run_sentinel

console = Console()
app = typer.Typer(help="PHAROS Agent Builder Demo")


def _banner() -> None:
    console.print(
        Panel.fit(
            "[bold white]PHAROS[/bold white]\n"
            "[dim]Pharmacovigilance Autonomous Reasoning and Oversight System[/dim]\n"
            "[yellow]Powered by Elastic Agent Builder[/yellow]",
            border_style="blue",
        )
    )


def _stage(n: int, name: str, desc: str) -> None:
    console.rule(f"[bold cyan]Stage {n}/4: {name}[/bold cyan]")
    console.print(f"[dim]{desc}[/dim]\n")


@app.command()
def main(
    drug: str = typer.Option("CARDIVEX", help="Drug name to inject signal for"),
    reaction: str = typer.Option("Sudden vision loss", help="Adverse reaction to signal"),
    count: int = typer.Option(30, help="Number of signal reports to inject"),
    skip_injection: bool = typer.Option(False, help="Skip data injection (reuse existing data)"),
) -> None:
    asyncio.run(_run(drug, reaction, count, skip_injection))


async def _run(drug: str, reaction: str, count: int, skip_injection: bool) -> None:
    _banner()
    logger.remove()  # Suppress loguru to let Rich control the output

    # ── Initialise ────────────────────────────────────────────────────────────
    with Progress(SpinnerColumn(), TextColumn("{task.description}"), console=console) as p:
        t = p.add_task("Initialising Elasticsearch indices...")
        try:
            await ensure_indices_exist()
            p.update(t, description="Elasticsearch indices ready.")
        except Exception as exc:
            p.update(t, description=f"[yellow]Index check skipped (indices exist): {exc!s:.80}[/yellow]")

    console.print()

    # ── Data Injection ────────────────────────────────────────────────────────
    if not skip_injection:
        console.rule("[bold cyan]Injecting Synthetic Adverse Event Reports[/bold cyan]")
        console.print(f"[dim]Injecting {count} reports for [bold]{drug}[/bold] / {reaction}[/dim]\n")

        with Progress(SpinnerColumn(), TextColumn("{task.description}"), console=console) as p:
            t = p.add_task("Injecting background baseline...")
            try:
                noise = await inject_background_noise(signal_reaction=reaction)
                p.update(t, description=f"Background baseline: {noise.get('indexed', noise.get('injected', 0))} docs indexed.")
            except Exception as exc:
                p.update(t, description=f"[yellow]Background injection skipped: {exc!s:.80}[/yellow]")

        with Progress(SpinnerColumn(), TextColumn("{task.description}"), console=console) as p:
            t = p.add_task(f"Injecting {count} signal reports...")
            try:
                burst = await inject_demo_burst(drug_name=drug, reaction=reaction, count=count)
                p.update(t, description=f"Injection complete: {burst.get('indexed', burst.get('injected', 0))} reports indexed.")
            except Exception as exc:
                p.update(t, description=f"[yellow]Burst injection skipped: {exc!s:.80}[/yellow]")

        console.print()

    # ── Stage 1: SENTINEL ─────────────────────────────────────────────────────
    _stage(1, "SENTINEL", "pharos-sentinel (Agent Builder) — ES|QL volume monitoring")

    with Progress(SpinnerColumn(), TextColumn("{task.description}"), console=console) as p:
        t = p.add_task("[cyan]SENTINEL scanning via Agent Builder...[/cyan]")
        sentinel_result = await run_sentinel(drug_name=drug, reaction=reaction)
        p.update(t, description="SENTINEL complete.")

    console.print(
        Panel(
            f"[green]{sentinel_result.get('summary', 'Scan complete.')}[/green]\n"
            f"Volume alerts: [bold]{len(sentinel_result.get('volume_alerts', []))}[/bold]  |  "
            f"Reaction spikes: [bold]{len(sentinel_result.get('reaction_spikes', []))}[/bold]",
            title="SENTINEL Result (via Agent Builder)",
            border_style="green",
        )
    )
    console.print()

    # ── Stage 2: ANALYST ──────────────────────────────────────────────────────
    _stage(2, "ANALYST", "pharos-analyst (Agent Builder) — ES|QL PRR calculation + signal classification")

    with Progress(SpinnerColumn(), TextColumn("{task.description}"), console=console) as p:
        t = p.add_task("[cyan]ANALYST computing PRR via Agent Builder...[/cyan]")
        signals = await run_analyst(drug_name=drug, reaction=reaction)
        p.update(t, description=f"ANALYST complete: {len(signals)} signals detected.")

    if signals:
        table = Table(title="Detected Safety Signals (via Agent Builder)", border_style="red")
        table.add_column("Signal ID", style="cyan", no_wrap=True)
        table.add_column("Drug", style="bold white")
        table.add_column("Reaction")
        table.add_column("PRR", justify="right", style="yellow")
        table.add_column("Cases", justify="right")
        table.add_column("Severity", style="bold red")

        for s in signals:
            sev = s.severity.value.upper()
            sev_color = "bold red" if sev == "CRITICAL" else "bold orange3" if sev == "HIGH" else "yellow"
            table.add_row(
                s.signal_id,
                s.drug_name,
                s.event_type,
                f"{s.prr_score:.2f}",
                str(s.case_count),
                f"[{sev_color}]{sev}[/{sev_color}]",
            )
        console.print(table)
    else:
        console.print("[yellow]No signals above threshold detected by Agent Builder.[/yellow]")
    console.print()

    if not signals:
        console.print("[dim]Pipeline complete (no signals to process).[/dim]")
        return

    # ── Stage 3: SCRIBE ───────────────────────────────────────────────────────
    _stage(3, "SCRIBE", "pharos-scribe (Agent Builder) — AI-generated regulatory reports")

    with Progress(SpinnerColumn(), TextColumn("{task.description}"), console=console) as p:
        t = p.add_task("[cyan]SCRIBE generating reports via Agent Builder...[/cyan]")
        reports = await run_scribe(signals)
        p.update(t, description=f"SCRIBE complete: {len(reports)} reports generated.")

    console.print(f"Reports generated: [bold green]{len(reports)}[/bold green]")
    for r in reports[:6]:
        console.print(f"  • {r.report_id}")
    if len(reports) > 6:
        console.print(f"  [dim]... and {len(reports) - 6} more[/dim]")
    console.print()

    # ── Stage 4: HERALD ───────────────────────────────────────────────────────
    _stage(4, "HERALD", "pharos-herald (Agent Builder) — AI-formatted escalation alerts")

    with Progress(SpinnerColumn(), TextColumn("{task.description}"), console=console) as p:
        t = p.add_task("[cyan]HERALD routing alerts via Agent Builder...[/cyan]")
        dispatches = await run_herald(signals)
        p.update(t, description=f"HERALD complete: {len(dispatches)} alerts formatted.")

    for d in dispatches:
        sig_id = d.get("signal_id", "")
        severity = d.get("severity", "")
        channels = d.get("channels", [])
        clock = d.get("regulatory_clock_started", False)
        rationale = d.get("escalation_rationale", "")[:120]

        sev_color = "bold red" if severity == "CRITICAL" else "bold orange3"
        console.print(
            f"[{sev_color}]{sig_id}[/{sev_color}]  [{severity}]  "
            f"Channels: {channels}  |  Regulatory clock: {clock}\n"
            f"  [dim]{rationale}[/dim]"
        )
    console.print()

    # ── Summary ───────────────────────────────────────────────────────────────
    console.print(
        Panel.fit(
            "[bold green]Pipeline Complete[/bold green]\n\n"
            f"Signals detected:    [bold]{len(signals)}[/bold]\n"
            f"Reports generated:   [bold]{len(reports)}[/bold]\n"
            f"Alerts dispatched:   [bold]{len(dispatches)}[/bold]\n\n"
            "[dim]All stages powered by Elastic Agent Builder.[/dim]\n"
            "[dim]View agents at: Kibana → AI Features → Agent Builder[/dim]",
            border_style="green",
        )
    )


if __name__ == "__main__":
    app()
