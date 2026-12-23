"""CLI (Typer + Rich) para el gestor de descargas por lotes.

Comandos:
- ``enqueue --input urls.txt``
- ``status``
- ``retry-failed``
- ``run --concurrency 2 --delay 3``
"""

from __future__ import annotations

import os
from pathlib import Path

import typer
from rich.console import Console
from rich.table import Table

from src.queue_store import VALID_STATUSES, QueueStore
from src.downloader import StubDownloader
from src.runner import run_batch

app = typer.Typer()
console = Console()


def get_store() -> QueueStore:
    return QueueStore()


def get_output_dir() -> Path:
    return Path(os.environ.get("OUTPUT_DIR", "."))


@app.command()
def enqueue(
    input: str = typer.Option(..., help="Archivo urls.txt"),
) -> None:
    """Encola URLs desde un archivo (p. ej. urls.txt). Idempotente."""
    store = get_store()
    added = store.enqueue_file(input)
    console.print(
        f"[green]Encoladas {len(added)} lección(es) nueva(s) (idempotente).[/green]"
    )


@app.command()
def status() -> None:
    """Resumen de lecciones por estado y conteo de reintentos."""
    store = get_store()
    rows = store.list_lessons()
    counts = {st: 0 for st in VALID_STATUSES}
    total_retries = 0
    for row in rows:
        counts[row["status"]] += 1
        total_retries += int(row["retries"])

    table = Table(title="Lecciones")
    table.add_column("ID")
    table.add_column("URL")
    table.add_column("Status")
    table.add_column("Retries")
    table.add_column("Last error")
    for row in rows:
        table.add_row(
            str(row["id"]),
            row["url"],
            row["status"],
            str(row["retries"]),
            row["last_error"] or "-",
        )
    console.print(table)
    summary = " | ".join(f"{st}: {counts[st]}" for st in VALID_STATUSES)
    console.print(f"[bold]{summary}[/bold] | Reintentos totales: {total_retries}")


@app.command(name="retry-failed")
def retry_failed() -> None:
    """Reencola las lecciones en estado failed (reset de reintentos)."""
    store = get_store()
    n = store.requeue_failed()
    console.print(f"[yellow]Reencoladas {n} lección(es) fallida(s).[/yellow]")


@app.command()
def run(
    concurrency: int = typer.Option(2, "--concurrency", min=1),
    delay: float = typer.Option(3.0, "--delay"),
    output: Path = typer.Option(None),
) -> None:
    """Ejecuta el runner por lotes sobre el store.

    Usa el StubDownloader (sin red) en esta iteración; el descargador real
    se inyectará en iteraciones posteriores.
    """
    store = get_store()
    out = output if output is not None else get_output_dir()
    downloader = StubDownloader()
    result = run_batch(
        store,
        downloader,
        output_dir=out,
        concurrency=concurrency,
        delay=delay,
    )
    ok = sum(1 for o in result.outcomes if o.status == "ok")
    failed = len(result.outcomes) - ok
    console.print(f"[green]OK: {ok}[/green] [red]Fallidas: {failed}[/red]")


if __name__ == "__main__":
    app()
