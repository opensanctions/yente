import asyncio
import csv
import sys

import click
from rich.console import Console
from rich.table import Table
from uvicorn import Config, Server

from yente import settings
from yente.app import create_app
from yente.logs import configure_logging, get_logger
from yente.provider import with_provider
from yente.provider.exc import SearchProviderError
from yente.search.audit_log import (
    get_all_audit_log_messages,
)
from yente.search.indexer import (
    RollbackError,
    list_rollback_candidates,
    rollback_index,
    update_index,
)

log = get_logger("yente")


@click.group(help="yente API server")
def cli() -> None:
    pass


@cli.command("serve", help="Run uvicorn and serve requests")
def serve() -> None:
    app = create_app()
    server = Server(
        Config(
            app,
            host=settings.HOST,
            port=settings.PORT,
            proxy_headers=True,
            reload=settings.DEBUG,
            # reload_dirs=[code_dir],
            # debug=settings.DEBUG,
            log_level=settings.LOG_LEVEL,
            server_header=False,
        ),
    )
    configure_logging()
    server.run()


@cli.command("reindex", help="Re-index the data if newer data is available")
@click.option("-f", "--force", is_flag=True, default=False)
def reindex(force: bool) -> None:
    configure_logging()
    asyncio.run(update_index(force=force))


async def _clear_index() -> None:
    async with with_provider() as provider:
        for index in await provider.get_all_indices():
            if index.startswith(settings.INDEX_NAME):
                log.info("Delete index", index=index)
                await provider.delete_index(index=index)


@cli.command("clear-index", help="Delete everything in ElasticSearch")
def clear_index() -> None:
    configure_logging()
    asyncio.run(_clear_index())


@cli.command(
    "rollback",
    help="Roll back a dataset alias to a previously retained index",
)
@click.argument("dataset")
@click.option(
    "--version",
    "version",
    default=None,
    help="Target dataset version to activate (default: previous retained version)",
)
@click.option(
    "--list",
    "list_only",
    is_flag=True,
    default=False,
    help="List the active index and eligible retained indices without modifying aliases",
)
def rollback(dataset: str, version: str | None, list_only: bool) -> None:
    if list_only and version is not None:
        raise click.UsageError("--list and --version cannot be used together.")
    configure_logging()

    async def _rollback() -> None:
        async with with_provider() as provider:
            if list_only:
                candidates = await list_rollback_candidates(provider, dataset)
                if not candidates:
                    click.echo(f"No eligible indices found for dataset '{dataset}'.")
                    return
                console = Console()
                table = Table(show_lines=True)
                table.add_column("Index", style="green")
                table.add_column("Version", style="cyan")
                table.add_column("Indexed At", style="magenta")
                table.add_column("Status", style="white")
                for entry in candidates:
                    table.add_row(
                        entry.index,
                        entry.info.dataset_version,
                        entry.indexed_at or "-",
                        "active" if entry.is_active else "retained",
                    )
                console.print(table)
                return

            result = await rollback_index(provider, dataset, target_version=version)
            if not result.changed:
                click.echo(
                    f"Dataset '{result.dataset}' is already active on version "
                    f"'{result.target_version}' ({result.target_index})."
                )
                return
            click.echo(
                f"Rolled back dataset '{result.dataset}' to version "
                f"'{result.target_version}' ({result.target_index})."
            )
            click.echo(
                "Warning: pause automatic reindexing (YENTE_AUTO_REINDEX / cron) "
                "or pin the manifest dataset version before the next reindex, "
                "otherwise yente will re-index the newer version."
            )

    try:
        asyncio.run(_rollback())
    except (RollbackError, SearchProviderError) as exc:
        click.echo(f"Error: {exc}", err=True)
        sys.exit(1)


@cli.command(
    "audit-log",
    help="Print all audit logs in a formatted table (default) or CSV format",
)
@click.option(
    "--output-format",
    "output_format",
    type=click.Choice(["rich", "csv"]),
    default="rich",
    help="Output format (default: rich)",
)
def audit_log(output_format: str) -> None:
    configure_logging()

    async def _audit_log() -> None:
        async with with_provider() as provider:
            logs = await get_all_audit_log_messages(provider)

            match output_format:
                case "csv":
                    writer = csv.writer(sys.stdout)
                    writer.writerow(["Timestamp", "Event Type", "Index", "Message"])
                    for log_entry in logs:
                        writer.writerow(
                            [
                                log_entry.timestamp.isoformat(),
                                log_entry.event_type.name,
                                log_entry.index,
                                log_entry.message,
                            ]
                        )
                case "rich":
                    console = Console()
                    table = Table(show_lines=True)

                    table.add_column("Timestamp", style="cyan", no_wrap=True)
                    table.add_column("Event Type", style="magenta")
                    table.add_column("Index", style="green")
                    table.add_column("Message", style="white")

                    for log_entry in logs:
                        timestamp_str = log_entry.timestamp.strftime(
                            "%Y-%m-%d %H:%M:%S.%f %Z"
                        )
                        table.add_row(
                            timestamp_str,
                            log_entry.event_type.name,
                            log_entry.index,
                            log_entry.message,
                        )

                    console.print(table)

    asyncio.run(_audit_log())


if __name__ == "__main__":
    cli()
