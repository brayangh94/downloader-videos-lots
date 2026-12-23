"""Runner por lotes: reclama ítems pendientes y los procesa.

Desacoplado de ``src/downloader.py``: recibe un ``DownloaderProtocol``
inyectable, aplica backoff exponencial con jitter ante errores
transitorios (429/503) y respeta el límite de reintentos del store
(``store.max_retries``).
"""

from __future__ import annotations

import random
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass
from pathlib import Path
from typing import Callable, List, Optional

from src.downloader import (
    TransientDownloadError,
    build_destination,
    is_transient_error,
)
from src.queue_store import STATUS_FAILED, QueueStore

SleepFn = Callable[[float], None]


def compute_backoff(attempt: int, base: float) -> float:
    """Backoff exponencial con jitter: base * 2^(attempt-1) + jitter."""
    return base * (2 ** (attempt - 1)) + random.uniform(0, base)


@dataclass
class LessonOutcome:
    lesson_id: int
    status: str  # "ok" | "failed"
    path: Optional[Path] = None
    error: Optional[str] = None


@dataclass
class BatchResult:
    outcomes: List[LessonOutcome]


def _lesson_destination(
    store: QueueStore, lesson, output_dir: Path
) -> Path:
    course_id = lesson["course_id"]
    course_name = None
    if course_id is not None:
        row = store.conn.execute(
            "SELECT name FROM courses WHERE id = ?", (course_id,)
        ).fetchone()
        if row is not None:
            course_name = row["name"]
    title = lesson["title"] if lesson["title"] else lesson["url"]
    return build_destination(output_dir, course_name, title)


def process_lesson(
    store: QueueStore,
    downloader,
    lesson_id: int,
    output_dir: Path,
    backoff_base: float = 1.0,
    sleep: SleepFn = time.sleep,
) -> LessonOutcome:
    """Procesa una lección: descarga con reintentos/backoff.

    El límite de reintentos lo define el store (``store.max_retries``).
    - Errores transitorios (429/503) se reintentan con backoff hasta el
      límite; al superarlo, la lección pasa a ``failed``.
    - Errores no transitorios fallan de inmediato.
    - En éxito se marca la lección como ``done``.
    """
    lesson = store.get_lesson(lesson_id)
    destination = _lesson_destination(store, lesson, output_dir)

    attempt = 0
    while True:
        attempt += 1
        transient = False
        error: Optional[str] = None
        try:
            result = downloader.download(lesson["url"], destination)
        except TransientDownloadError as exc:
            transient = True
            error = str(exc)
        else:
            if result.status == "ok":
                store.mark_success(lesson_id)
                path = result.path if result.path is not None else destination
                return LessonOutcome(lesson_id, "ok", path, None)
            error = result.error or f"download failed: {lesson['url']}"
            transient = is_transient_error(error)

        # El intento falló: registrar el fallo en el store.
        store.mark_failed(lesson_id, error)
        row = store.get_lesson(lesson_id)
        if row["status"] == STATUS_FAILED or not transient:
            return LessonOutcome(lesson_id, "failed", None, error)
        if attempt >= store.max_retries:
            return LessonOutcome(lesson_id, "failed", None, error)
        sleep(compute_backoff(attempt, backoff_base))


def run_batch(
    store: QueueStore,
    downloader,
    *,
    output_dir: Path,
    concurrency: int = 1,
    delay: float = 0.0,
    backoff_base: float = 1.0,
    sleep: SleepFn = time.sleep,
) -> BatchResult:
    """Reclama todas las pendientes (claim) y las procesa en lote.

    ``delay`` se aplica entre envíos de tareas; ``concurrency`` limita el
    número de tareas simultáneas.
    """
    lesson_ids: List[int] = []
    while True:
        lid = store.claim_next_pending()
        if lid is None:
            break
        lesson_ids.append(lid)

    outcomes: List[LessonOutcome] = []
    if not lesson_ids:
        return BatchResult([])

    with ThreadPoolExecutor(max_workers=max(1, concurrency)) as ex:
        futures = {}
        for i, lid in enumerate(lesson_ids):
            if i > 0 and delay > 0:
                sleep(delay)
            futures[ex.submit(
                process_lesson,
                store,
                downloader,
                lid,
                output_dir,
                backoff_base,
                sleep,
            )] = lid
        for fut in as_completed(futures):
            outcome = fut.result()
            outcomes.append(outcome)

    outcomes.sort(key=lambda o: o.lesson_id)
    return BatchResult(outcomes)
