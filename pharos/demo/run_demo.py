"""
PHAROS — Demo CLI
Run the live demo from the command line.
This script drives the demo video sequence.

Usage:
    python demo/run_demo.py
    python demo/run_demo.py --drug CARDIVEX --reaction "Sudden vision loss" --count 50
"""

from __future__ import annotations

import asyncio
import json
import sys
from pathlib import Path
from typing import Optional

import typer
from loguru import logger
from rich.console import Console
from rich.json import JSON
from rich.panel import Panel
from rich.progress import Progress, SpinnerColumn, TextColumn
from rich.table import Table

# Add parent directory to path
sys.path.insert(0, str(Path(__file__).parent.parent))

from pharos.es_client import ensure_indices_exist
from pharos.orchestrator import PharosOrchestrator

console = Console()
app = typer.Typer(help="PHAROS Demo CLI")


def _print_banner() -> None:
    console.print(
        Panel.fit(
            "[bold white]PHAROS[/bold white]\n"
            "[dim]Pharmacovigilance Autonomous Reasoning and Oversight System[/dim]\n"
            "[dim]Elasticsearch Agent Builder Hackathon 2026[/dim]",
            border_style="blue",
        )
    )


def _print_stage(stage: int, name: str, description: str) -> None:
    console.rule(f"[bold cyan]Stage {stage}/4: {name}[/bold cyan]")
    console.print(f"[dim]{description}[/dim]\n")


def _print_signals(signals: list) -> None:
    if not signals:
        console.print("[yellow]No signals detected above threshold.[/yellow]")
        return

    table = Table(title="Detected Safety Signals", border_style="red")
    table.add_column("Signal ID", style="cyan", no_wrap=True)
    table.add_column("Drug", style="bold white")
    table.add_column("Reaction", style="white")
    table.add_column("PRR", style="yellow", justify="right")
    table.add_column("Cases", justify="right")
    table.add_column("Severity", style="bold")
    table.add_column("Geo Cluster", style="green")

    severity_colors = {
        "critical": "bold red",
        "high": "bold orange3",
        "monitoring": "yellow",
    }

    for s in signals:
        severity = s.get("severity", "none")
        color = severity_colors.get(severity, "white")
        geo = ", ".join(s.get("geo_countries", [])[:3]) or "None"
        table.add_row(
            s.get("signal_id", "N/A"),
            s.get("drug_name", "N/A"),
            s.get("event_type", "N/A"),
            f"{s.get('prr_score', 0):.4f}",
            str(s.get("case_count", 0)),
            f"[{color}]{severity.upper()}[/{color}]",
            geo,
        )

    console.print(table)


@app.command()
def run(
    drug: str = typer.Option("CARDIVEX", "--drug", "-d", help="Drug name to analyse"),
    reaction: str = typer.Option(
        "Sudden vision loss", "--reaction", "-r", help="Adverse reaction type"
    ),
    count: int = typer.Option(50, "--count", "-n", help="Number of synthetic reports to inject"),
    countries: str = typer.Option(
        "JP,KR,IN", "--countries", "-c", help="Comma-separated cluster countries"
    ),
    skip_inject: bool = typer.Option(False, "--skip-inject", help="Skip injection step"),
) -> None:
    """
    Run the full PHAROS demo pipeline.

    Injects synthetic adverse event reports, detects the signal,
    generates regulatory reports, and dispatches escalation alerts.
    """
    _print_banner()

    cluster_countries = [c.strip() for c in countries.split(",")]

    asyncio.run(
        _run_async(
            drug_name=drug,
            reaction=reaction,
            inject_count=count,
            cluster_countries=cluster_countries,
            skip_inject=skip_inject,
        )
    )


async def _run_async(
    drug_name: str,
    reaction: str,
    inject_count: int,
    cluster_countries: list,
    skip_inject: bool,
) -> None:
    orchestrator = PharosOrchestrator()

    # Ensure indices exist
    with Progress(
        SpinnerColumn(), TextColumn("[progress.description]{task.description}"), transient=True
    ) as progress:
        progress.add_task("Initialising Elasticsearch indices...", total=None)
        await ensure_indices_exist()

    console.print("[green]Elasticsearch indices ready.[/green]\n")

    if not skip_inject:
        # ── Inject Synthetic Data ──────────────────────────────────────────
        console.rule("[bold blue]Injecting Synthetic Adverse Event Reports[/bold blue]")
        console.print(
            f"Injecting [bold]{inject_count}[/bold] reports for "
            f"[bold]{drug_name}[/bold] / [bold]{reaction}[/bold]\n"
            f"Geographic cluster: [bold]{', '.join(cluster_countries)}[/bold]\n"
        )

        from pharos.ingestion.synthetic_generator import inject_background_noise, inject_demo_burst

        # Step 1: inject realistic background (other drugs + other reactions)
        with Progress(
            SpinnerColumn(), TextColumn("[progress.description]{task.description}"), transient=True
        ) as progress:
            progress.add_task("Injecting background baseline (245 reports)...", total=None)
            await inject_background_noise(signal_reaction=reaction)

        # Step 2: inject the signal burst
        with Progress(
            SpinnerColumn(), TextColumn("[progress.description]{task.description}"), transient=True
        ) as progress:
            task = progress.add_task(f"Indexing {inject_count} signal reports...", total=None)
            injection = await inject_demo_burst(
                drug_name=drug_name,
                reaction=reaction,
                count=inject_count,
                cluster_countries=cluster_countries,
            )

        console.print(
            f"[green]Injection complete:[/green] {injection['injected']} reports indexed.\n"
        )
        await asyncio.sleep(1)

    # ── Stage 1: SENTINEL ──────────────────────────────────────────────────
    _print_stage(1, "SENTINEL", "Monitoring ingestion volumes and detecting anomalies")
    with Progress(
        SpinnerColumn(), TextColumn("[progress.description]{task.description}"), transient=True
    ) as progress:
        progress.add_task("SENTINEL scanning...", total=None)
        sentinel_output = await orchestrator.sentinel.run(
            drug_name=drug_name, ingest_fresh=False
        )

    anomalies = sentinel_output.get("anomalies", [])
    if anomalies:
        for anomaly in anomalies:
            console.print(
                f"[red]ANOMALY DETECTED:[/red] "
                f"{anomaly.get('drug_name')} — "
                f"{anomaly.get('fold_change', 1):.1f}x baseline volume"
            )
    else:
        console.print("[dim]No automatic anomaly detected — proceeding to analysis.[/dim]")
    console.print()

    # ── Stage 2: ANALYST ──────────────────────────────────────────────────
    _print_stage(2, "ANALYST", "Running PRR calculation, temporal + geo cluster analysis")
    with Progress(
        SpinnerColumn(), TextColumn("[progress.description]{task.description}"), transient=True
    ) as progress:
        progress.add_task("ANALYST computing signals...", total=None)
        signals = await orchestrator.analyst.run(
            drug_name=drug_name, event_type=reaction, window_days=90
        )

    console.print(f"[bold]Signals detected:[/bold] {len(signals)}\n")
    _print_signals(
        [
            {
                "signal_id": s.signal_id,
                "drug_name": s.drug_name,
                "event_type": s.event_type,
                "prr_score": s.prr_score,
                "case_count": s.case_count,
                "severity": s.severity.value,
                "geo_countries": s.geo_cluster.countries if s.geo_cluster else [],
            }
            for s in signals
        ]
    )
    console.print()

    if not signals:
        console.print(
            "[yellow]No actionable signals detected. "
            "Try increasing --count or adjusting --reaction.[/yellow]"
        )
        return

    # ── Stage 3: SCRIBE ────────────────────────────────────────────────────
    _print_stage(
        3, "SCRIBE", "Generating FDA MedWatch 3500A, PSUR, and Case Narrative reports"
    )
    with Progress(
        SpinnerColumn(), TextColumn("[progress.description]{task.description}"), transient=True
    ) as progress:
        progress.add_task("SCRIBE generating regulatory reports...", total=None)
        scribe_output = await orchestrator.scribe.run(signals)

    console.print(
        f"[green]Reports generated:[/green] {scribe_output['reports_generated']}"
    )
    for report_id in scribe_output.get("report_ids", [])[:6]:
        console.print(f"  [dim]- {report_id}[/dim]")
    console.print()

    # ── Stage 4: HERALD ────────────────────────────────────────────────────
    _print_stage(
        4, "HERALD", "Dispatching escalation alerts via Slack, Jira, and email"
    )
    with Progress(
        SpinnerColumn(), TextColumn("[progress.description]{task.description}"), transient=True
    ) as progress:
        progress.add_task("HERALD dispatching alerts...", total=None)
        herald_output = await orchestrator.herald.run(signals)

    for r in herald_output.get("results", []):
        severity = next(
            (s.severity.value for s in signals if s.signal_id == r.get("signal_id")), "unknown"
        )
        console.print(
            f"[bold]{r.get('signal_id')}[/bold] [{severity.upper()}] — "
            f"Slack: {'OK' if r.get('slack') else 'skipped'} | "
            f"Jira: {'OK' if r.get('jira') else 'skipped'} | "
            f"Email: {'OK' if r.get('email_safety_officer') else 'skipped'}"
        )

    # ── Summary ────────────────────────────────────────────────────────────
    console.rule("[bold green]PHAROS Pipeline Complete[/bold green]")
    console.print(
        Panel.fit(
            f"[bold green]Success[/bold green]\n\n"
            f"Signals detected:       [bold]{len(signals)}[/bold]\n"
            f"Reports generated:      [bold]{scribe_output['reports_generated']}[/bold]\n"
            f"Alerts dispatched:      [bold]{herald_output['dispatched']}[/bold]\n\n"
            f"All data persisted to Elasticsearch. "
            f"View in Kibana for geo heatmap and time-series dashboard.",
            border_style="green",
        )
    )


if __name__ == "__main__":
    app()
