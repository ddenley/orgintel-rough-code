"""
orgintel.db.setup.setup_bigquery_patent_index
---------------------------------------------
Creates three flat index tables in the user's BigQuery project from the
Google Patents Public Dataset. These indexes reduce the cost of
per-organisation patent queries to minimize allowance usage.

Indexes created:
    patents.patent_assignee_index  — publication_number -> assignee_name
    patents.patent_cpc_index       — publication_number -> cpc_code
    patents.patent_family_index    — publication_number -> family_id
"""

from typing import Optional
from google.cloud import bigquery

from ..bigquery import (
    ensure_dataset,
    ensure_metadata_table,
    estimate_query,
    execute_query,
    upsert_metadata,
    get_metadata,
    _get_row_count,
    QueryCostError,
)
from ..bigquery_schema import (
    DATASET_ID,
    TABLE_PATENT_ASSIGNEE_INDEX,
    TABLE_PATENT_CPC_INDEX,
    TABLE_PATENT_FAMILY_INDEX,
    PATENT_INDEX_TABLE_CREATORS,
)

def estimate_all_indexes(client: bigquery.Client) -> list[dict]:
    """
    Dry-run all three index queries and return estimated costs.
    Returns PATENT_INDEX_TABLE_CREATORS enriched with estimated_gb per entry.
    Does not bill any quota.
    """
    enriched = []
    for index in PATENT_INDEX_TABLE_CREATORS:
        gb = estimate_query(client, index["sql"])
        enriched.append({**index, "estimated_gb": gb})
    return enriched

def index_exists(client: bigquery.Client, index_name: str) -> bool:
    """Return True if an index table exists in the project."""
    try:
        client.get_table(f"{client.project}.{DATASET_ID}.{index_name}")
        return True
    except Exception:
        return False


def get_index_age_days(
        client: bigquery.Client,
        index_name: str,
) -> Optional[int]:
    """
    Return age of an index in days using metadata as source of truth.
    Falls back to table modification time if metadata is missing.
    Returns None if the index does not exist.
    """
    from datetime import datetime, timezone

    metadata = get_metadata(client)
    if index_name in metadata:
        last_updated = metadata[index_name].get("last_updated")
        if last_updated:
            if isinstance(last_updated, str):
                last_updated = datetime.fromisoformat(last_updated)
            if last_updated.tzinfo is None:
                last_updated = last_updated.replace(tzinfo=timezone.utc)
            return (datetime.now(timezone.utc) - last_updated).days

    try:
        table = client.get_table(
            f"{client.project}.{DATASET_ID}.{index_name}"
        )
        if table.modified:
            from datetime import datetime, timezone
            return (datetime.now(timezone.utc) - table.modified).days
    except Exception:
        pass

    return None


def check_index_status(client: bigquery.Client) -> list[dict]:
    """
    Check the status of all indexes.
    Returns a list of dicts with name, exists, age_days, needs_refresh,
    and metadata fields for each index.
    """
    from ..bigquery import _get_stale_days
    metadata = get_metadata(client)
    status = []

    for index in PATENT_INDEX_TABLE_CREATORS:
        name = index["name"]
        exists = index_exists(client, name)
        meta = metadata.get(name)
        age_days = get_index_age_days(client, name) if exists else None

        status.append({
            "name": name,
            "description": index["description"],
            "exists": exists,
            "age_days": age_days,
            "needs_refresh": (
                    age_days is not None and age_days > _get_stale_days()
            ),
            "rows_written": meta.get("rows_written") if meta else None,
            "gb_billed": meta.get("gb_billed") if meta else None,
            "built_by": meta.get("built_by") if meta else None,
            "last_updated": meta.get("last_updated") if meta else None,
        })

    return status


def create_index(
        client: bigquery.Client,
        index: dict,
        overwrite: bool = True,
) -> bigquery.table.RowIterator:
    """
    Create a single index table and upsert its metadata record.
    Routes through execute_query — cost is checked before execution.
    Returns the completed RowIterator.
    """
    destination = f"{client.project}.{index['full']}"
    disposition = "WRITE_TRUNCATE" if overwrite else "WRITE_EMPTY"

    result = execute_query(
        client,
        index["sql"],
        max_gb=250.0,
        destination=destination,
        write_disposition=disposition,
        use_cache=False,
    )

    rows_written = _get_row_count(
        client, f"{client.project}.{index['full']}"
    )

    upsert_metadata(client, index["name"], rows_written, gb_billed=None)
    return result


def create_all_indexes(
        client: bigquery.Client,
        overwrite: bool = True,
        progress_callback=None,
) -> dict[str, bigquery.table.RowIterator]:
    """
    Create all three index tables in sequence.

    Args:
        client:            Authenticated BigQuery client.
        overwrite:         Overwrite existing indexes if True.
        progress_callback: Optional callable(index_name, status) called
                           with 'started' and 'done' for each index.

    Returns:
        Dict mapping index name to completed RowIterator.
    """
    ensure_dataset(client)
    ensure_metadata_table(client)
    results = {}

    for index in PATENT_INDEX_TABLE_CREATORS:
        name = index["name"]
        if progress_callback:
            progress_callback(name, "started")
        results[name] = create_index(client, index, overwrite=overwrite)
        if progress_callback:
            progress_callback(name, "done")

    return results


if __name__ == "__main__":
    import typer
    from rich.console import Console
    from rich.panel import Panel
    from rich.table import Table
    from rich.progress import Progress, SpinnerColumn, TextColumn, TimeElapsedColumn
    from rich import box
    from ..bigquery import get_client, get_monthly_usage_gb, _get_usage_monthly_limit_gb

    console = Console()
    app = typer.Typer(add_completion=False)


    def _header():
        console.print()
        console.print(Panel.fit(
            "[bold cyan]OrgIntel[/bold cyan] — BigQuery Patent Index Setup",
            border_style="cyan",
            padding=(0, 2),
        ))
        console.print()


    def _render_usage(usage: dict) -> str:
        """Format a usage dict into a single display line."""
        bar_filled = int(usage["pct_used"] / 5)
        bar_empty = 20 - bar_filled
        colour = (
            "red" if usage["pct_used"] > 80
            else "yellow" if usage["pct_used"] > 50
            else "green"
        )
        bar = f"[{colour}]{'█' * bar_filled}[/{colour}][dim]{'░' * bar_empty}[/dim]"
        return (
            f"{bar}  "
            f"[bold]{usage['gb_used']:.1f} GB[/bold] used of "
            f"{usage['monthly_limit_gb']:.0f} GB  "
            f"[dim]({usage['gb_remaining']:.1f} GB remaining)[/dim]"
        )


    def _show_usage(client, label: str = "Current month usage"):
        try:
            usage = get_monthly_usage_gb(client)
            console.print(f"[dim]{label}:[/dim] {_render_usage(usage)}\n")
            return usage
        except Exception:
            console.print(
                "[dim]Could not retrieve usage data — "
                "check service account permissions.[/dim]\n"
            )
            return None


    @app.command()
    def main(
            force: bool = typer.Option(
                False, "--force", "-f",
                help="Skip confirmation prompt.",
            ),
            dry_run: bool = typer.Option(
                False, "--dry-run", "-d",
                help="Estimate costs only — no tables created.",
            ),
            overwrite: bool = typer.Option(
                True, "--overwrite/--no-overwrite",
                help="Overwrite existing index tables.",
            ),
    ):
        """
        Creates three flat index tables in your BigQuery project from the
        Google Patents Public Dataset. Run once before using OrgIntel's
        patent collection features.
        """
        _header()

        # Connect
        try:
            with console.status("[cyan]Connecting to BigQuery...[/cyan]"):
                client = get_client()
            console.print(
                f"[green]✓[/green] Connected: [bold]{client.project}[/bold]\n"
            )
        except ValueError as e:
            console.print(f"[red]✗ Configuration error:[/red] {e}")
            raise typer.Exit(1)
        except Exception as e:
            console.print(f"[red]✗ Connection failed:[/red] {e}")
            raise typer.Exit(1)

        # Check existing status
        console.print("[dim]Checking existing indexes...[/dim]")
        status = check_index_status(client)
        if any(s["needs_refresh"] for s in status):
            console.print(
                "[yellow]⚠ Some indexes are stale and may need refreshing.[/yellow]\n"
            )

        # Show current month usage
        usage_before = _show_usage(client)

        # Estimate costs
        console.print("[dim]Estimating query costs...[/dim]\n")
        try:
            enriched = estimate_all_indexes(client)
        except Exception as e:
            console.print(f"[red]✗ Cost estimation failed:[/red] {e}")
            raise typer.Exit(1)

        total_gb = sum(i["estimated_gb"] for i in enriched)
        pct = (total_gb / _get_usage_monthly_limit_gb()) * 100

        # Summary table
        table = Table(
            box=box.ROUNDED,
            border_style="dim",
            header_style="bold",
            padding=(0, 1),
        )
        table.add_column("Index", style="cyan", min_width=28)
        table.add_column("Description", style="dim", min_width=38)
        table.add_column("Est. cost", justify="right", min_width=10)
        table.add_column("Status", justify="center", min_width=14)
        table.add_column("Last built by", style="dim", min_width=18)
        table.add_column("Rows", justify="right", style="dim", min_width=14)

        for i, s in zip(enriched, status):
            if s["exists"]:
                status_str = (
                    f"[yellow]stale ({s['age_days']}d)[/yellow]"
                    if s["needs_refresh"]
                    else f"[green]exists ({s['age_days']}d)[/green]"
                )
            else:
                status_str = "[dim]not found[/dim]"

            table.add_row(
                i["name"],
                i["description"],
                f"{i['estimated_gb']:.2f} GB",
                status_str,
                s.get("built_by") or "[dim]—[/dim]",
                f"{s['rows_written']:,}" if s.get("rows_written") else "[dim]—[/dim]",
            )

        table.add_section()
        table.add_row(
            "[bold]Total[/bold]", "",
            f"[bold]{total_gb:.2f} GB[/bold]",
            f"[dim]{pct:.1f}% of free tier[/dim]",
            "", "",
        )
        console.print(table)
        console.print()

        if dry_run:
            console.print(
                "[cyan]Dry run complete.[/cyan] "
                "No tables created. Remove --dry-run to proceed.\n"
            )
            raise typer.Exit(0)

        # Confirmation
        if not force:
            projected_remaining = (
                f" (~{usage_before['gb_remaining'] - total_gb:.1f} GB remaining after)"
                if usage_before else ""
            )
            confirm = typer.confirm(
                f"  Proceed? This will use ~{total_gb:.1f} GB "
                f"of your monthly free tier{projected_remaining}",
                default=False,
            )
            if not confirm:
                console.print("\n[dim]Aborted.[/dim]\n")
                raise typer.Exit(0)

        console.print()

        # Build indexes
        completed = {}
        failed = {}

        with Progress(
                SpinnerColumn(),
                TextColumn("[progress.description]{task.description}"),
                TimeElapsedColumn(),
                console=console,
        ) as progress:
            tasks = {
                i["name"]: progress.add_task(
                    f"[cyan]Creating [bold]{i['name']}[/bold]...[/cyan]",
                    total=None,
                )
                for i in enriched
            }

            for index in PATENT_INDEX_TABLE_CREATORS:
                name = index["name"]
                try:
                    create_index(client, index, overwrite=overwrite)
                    completed[name] = True
                    progress.update(
                        tasks[name],
                        description=f"[green]✓[/green] [bold]{name}[/bold]",
                        completed=1, total=1,
                    )
                except QueryCostError as e:
                    failed[name] = str(e)
                    progress.update(
                        tasks[name],
                        description=f"[red]✗[/red] [bold]{name}[/bold] — cost exceeded",
                        completed=1, total=1,
                    )
                except Exception as e:
                    failed[name] = str(e)
                    progress.update(
                        tasks[name],
                        description=f"[red]✗[/red] [bold]{name}[/bold] — {e}",
                        completed=1, total=1,
                    )

        # Final summary
        console.print()
        if failed:
            console.print(Panel(
                "\n".join(f"[red]✗[/red] {n}: {e}" for n, e in failed.items()),
                title="[red]Some indexes failed[/red]",
                border_style="red",
            ))
        else:
            usage_line = ""
            usage_after = _show_usage(client)
            if usage_after:
                usage_line = (
                    f"\n[dim]Month-to-date: {usage_after['gb_used']:.1f} GB / "
                    f"{usage_after['monthly_limit_gb']:.0f} GB "
                    f"({usage_after['pct_used']}%)[/dim]"
                )
            console.print(Panel(
                f"[green]All {len(completed)} indexes created successfully.[/green]\n\n"
                f"[dim]Tables are in: {client.project}.{DATASET_ID}[/dim]\n"
                f"[dim]Re-run monthly to keep indexes current.[/dim]"
                f"{usage_line}",
                title="[green]Setup complete[/green]",
                border_style="green",
                padding=(1, 2),
            ))
        console.print()


    app()