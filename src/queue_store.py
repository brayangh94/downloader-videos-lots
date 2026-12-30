"""Almacenamiento de cola (SQLite) para descargas por lotes de cursos.

Este módulo implementa la capa de persistencia:

- Tablas ``courses`` y ``lessons``.
- Estados de lección: ``pending``, ``downloading``, ``done`` y ``failed``.
- Contador de reintentos (``retries``), ``last_error`` y ``updated_at``.
- Encolado idempotente desde ``urls.txt`` (INSERT OR IGNORE sobre URL única).
- Reclamación atómica del siguiente ítem pendiente (claim) con concurrencia
  controlada mediante transacciones ``BEGIN IMMEDIATE``.
- Marcado de éxito / fallo, con límite de reintentos configurable.
"""

from __future__ import annotations

import os
import sqlite3
import threading
from datetime import datetime, timezone
from pathlib import Path
from typing import Iterable, List, Optional

DEFAULT_MAX_RETRIES = 3

STATUS_PENDING = "pending"
STATUS_DOWNLOADING = "downloading"
STATUS_DONE = "done"
STATUS_FAILED = "failed"

VALID_STATUSES = (STATUS_PENDING, STATUS_DOWNLOADING, STATUS_DONE, STATUS_FAILED)

_SCHEMA = """
CREATE TABLE IF NOT EXISTS courses (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    name TEXT NOT NULL UNIQUE,
    created_at TEXT NOT NULL DEFAULT (CURRENT_TIMESTAMP)
);

CREATE TABLE IF NOT EXISTS lessons (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    course_id INTEGER REFERENCES courses(id) ON DELETE SET NULL,
    url TEXT NOT NULL UNIQUE,
    title TEXT,
    status TEXT NOT NULL DEFAULT 'pending'
        CHECK (status IN ('pending', 'downloading', 'done', 'failed')),
    retries INTEGER NOT NULL DEFAULT 0,
    last_error TEXT,
    created_at TEXT NOT NULL DEFAULT (CURRENT_TIMESTAMP),
    updated_at TEXT NOT NULL DEFAULT (CURRENT_TIMESTAMP)
);
"""


def _now() -> str:
    """Timestamp UTC actual en formato legible."""
    return datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")


def _env_int(name: str, default: int) -> int:
    """Lee una variable de entorno entera; devuelve ``default`` si no es válida."""
    raw = os.environ.get(name)
    if raw is None or not raw.strip():
        return default
    try:
        return int(raw.strip())
    except ValueError:
        return default


def _clean_url(raw: str) -> str:
    """Normaliza una línea de URL (espacios, comillas superiores)."""
    url = raw.strip()
    if len(url) >= 2 and url[0] == url[-1] and url[0] in ("'", '"'):
        url = url[1:-1].strip()
    return url


class QueueStore:
    """SQLite-backed store for the batch download queue."""

    def __init__(
        self,
        db_path: Optional[str] = None,
        *,
        max_retries: Optional[int] = None,
    ) -> None:
        if db_path is None:
            db_path = os.environ.get("QUEUE_DB_PATH", ":memory:")
        if max_retries is None:
            max_retries = _env_int("QUEUE_MAX_RETRIES", DEFAULT_MAX_RETRIES)
        self.db_path = str(db_path)
        self.max_retries = int(max_retries)
        self._lock = threading.Lock()
        # isolation_level=None (autocommit) + transacciones explícitas
        # para poder controlar con BEGIN IMMEDIATE/COMMIT en el claim.
        self.conn = sqlite3.connect(
            self.db_path, check_same_thread=False, isolation_level=None,
            timeout=5.0,
        )
        self.conn.row_factory = sqlite3.Row
        self.conn.execute("PRAGMA journal_mode=WAL")
        self.conn.execute("PRAGMA foreign_keys=ON")
        self.conn.execute("PRAGMA busy_timeout = 5000")
        self._create_schema()
        # Recuperación de lecciones huérfanas en 'downloading' (el
        # proceso pudo morir antes de marcar éxito/fallo).
        self.recover_interrupted()

    # ------------------------------------------------------------------ #
    # Schema / ciclo de vida
    # ------------------------------------------------------------------ #
    def _create_schema(self) -> None:
        self.conn.executescript(_SCHEMA)

    def close(self) -> None:
        self.conn.close()

    def __enter__(self) -> "QueueStore":
        return self

    def __exit__(self, *args: object) -> None:
        self.close()

    # ------------------------------------------------------------------ #
    # Cursos
    # ------------------------------------------------------------------ #
    def add_course(self, name: str) -> int:
        """Crea (o recupera) un curso por nombre; devuelve su id."""
        cur = self.conn.execute(
            "INSERT INTO courses (name) VALUES (?) "
            "ON CONFLICT(name) DO NOTHING",
            (name,),
        )
        if cur.rowcount == 0:
            row = self.conn.execute(
                "SELECT id FROM courses WHERE name = ?", (name,)
            ).fetchone()
            if row is None:
                raise RuntimeError(f"curso no encontrado: {name}")
            return int(row["id"])
        return int(cur.lastrowid)

    # ------------------------------------------------------------------ #
    # Encolado (idempotente)
    # ------------------------------------------------------------------ #
    def enqueue_urls(
        self, urls: Iterable[str], course_id: Optional[int] = None
    ) -> List[int]:
        """Encola URLs. Es idempotente: cada URL única se encola una sola vez.

        Devuelve los ids de las lecciones recién creadas.
        """
        added: List[int] = []
        for raw in urls:
            url = _clean_url(raw)
            if not url:
                continue
            cur = self.conn.execute(
                "INSERT OR IGNORE INTO lessons (url, course_id, status) "
                "VALUES (?, ?, ?)",
                (url, course_id, STATUS_PENDING),
            )
            if cur.rowcount == 1:
                row = self.conn.execute(
                    "SELECT id FROM lessons WHERE url = ?", (url,)
                ).fetchone()
                if row is not None:
                    added.append(int(row["id"]))
        return added

    def enqueue_file(
        self, path: "str | Path", course_id: Optional[int] = None
    ) -> List[int]:
        """Lee un archivo (p. ej. ``urls.txt``) y encola sus URLs.

        Ignora líneas vacías y comentarios (empiezan con ``#``).
        El encolado es idempotente.
        """
        p = Path(path)
        text = p.read_text(encoding="utf-8")
        urls: List[str] = []
        for line in text.splitlines():
            s = line.strip()
            if not s or s.startswith("#"):
                continue
            urls.append(s)
        return self.enqueue_urls(urls, course_id=course_id)

    # ------------------------------------------------------------------ #
    # Reclamación (claim)
    # ------------------------------------------------------------------ #
    def claim_next_pending(self) -> Optional[int]:
        """Reclama el siguiente ítem en estado ``pending``.

        El claim es atómico (``BEGIN IMMEDIATE``) y devuelve el id de la
        lección reclamada, o ``None`` si no hay ítems pendientes.
        """
        with self._lock:
            self.conn.execute("BEGIN IMMEDIATE")
            try:
                row = self.conn.execute(
                    "SELECT id FROM lessons WHERE status = ? "
                    "ORDER BY id LIMIT 1",
                    (STATUS_PENDING,),
                ).fetchone()
                if row is None:
                    self.conn.execute("COMMIT")
                    return None
                self.conn.execute(
                    "UPDATE lessons SET status = ?, updated_at = ? "
                    "WHERE id = ? AND status = ?",
                    (STATUS_DOWNLOADING, _now(), row["id"], STATUS_PENDING),
                )
                self.conn.execute("COMMIT")
                return int(row["id"])
            except Exception:
                try:
                    self.conn.execute("ROLLBACK")
                except sqlite3.Error:
                    pass
                raise

    # ------------------------------------------------------------------ #
    # Consultas
    # ------------------------------------------------------------------ #
    def get_lesson(self, lesson_id: int) -> sqlite3.Row:
        row = self.conn.execute(
            "SELECT * FROM lessons WHERE id = ?", (lesson_id,)
        ).fetchone()
        if row is None:
            raise LookupError(f"Lección {lesson_id} no encontrada")
        return row

    def list_lessons(
        self, status: Optional[str] = None
    ) -> List[sqlite3.Row]:
        if status is not None and status not in VALID_STATUSES:
            raise ValueError(f"Estado inválido: {status}")
        sql = "SELECT * FROM lessons"
        params: tuple = ()
        if status is not None:
            sql += " WHERE status = ?"
            params = (status,)
        sql += " ORDER BY id"
        return list(self.conn.execute(sql, params))

    # ------------------------------------------------------------------ #
    # Transiciones de estado
    # ------------------------------------------------------------------ #
    def mark_success(self, lesson_id: int) -> None:
        """Marca la lección como ``done`` y limpia ``last_error``."""
        self.conn.execute(
            "UPDATE lessons SET status = ?, last_error = NULL, "
            "updated_at = ? WHERE id = ?",
            (STATUS_DONE, _now(), lesson_id),
        )

    def mark_failed(self, lesson_id: int, error: Optional[str] = None) -> None:
        """Registra un fallo en la lección.

        Incrementa ``retries``. Si ``retries >= max_retries`` la lección pasa
        a estado terminal ``failed``; en caso contrario vuelve a
        ``pending`` para poder reanudarse.
        """
        row = self.get_lesson(lesson_id)
        retries = int(row["retries"]) + 1
        if retries >= self.max_retries:
            status = STATUS_FAILED
        else:
            status = STATUS_PENDING
        self.conn.execute(
            "UPDATE lessons SET status = ?, retries = ?, last_error = ?, "
            "updated_at = ? WHERE id = ?",
            (status, retries, error, _now(), lesson_id),
        )

    def requeue_failed(self) -> int:
        """Reencola las lecciones en estado terminal ``failed``.

        Las convierte en ``pending`` y resetea ``retries`` y ``last_error``
        para darles una nueva ventana dentro del límite.
        """
        cur = self.conn.execute(
            "UPDATE lessons SET status = ?, retries = 0, last_error = NULL, "
            "updated_at = ? WHERE status = ?",
            (STATUS_PENDING, _now(), STATUS_FAILED),
        )
        return int(cur.rowcount)

    def recover_interrupted(self) -> int:
        """Reencola las lecciones huérfanas en estado ``downloading``.

        Si un proceso murió o se cortó mientras una lección estaba en
        ``downloading``, vuelve a ``pending`` para que pueda reanudarse.
        """
        cur = self.conn.execute(
            "UPDATE lessons SET status = ?, updated_at = ? "
            "WHERE status = ?",
            (STATUS_PENDING, _now(), STATUS_DOWNLOADING),
        )
        return int(cur.rowcount)
