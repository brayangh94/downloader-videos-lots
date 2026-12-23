"""Downloaders y utilidades de sanitización de rutas.

Este módulo define la abstracción del descargador (``DownloaderProtocol``),
resultados estructurados, sanitización de nombres de carpeta/archivo
(compatible con Windows y Linux, sin crear subcarpetas a partir de un
nombre), escritura en archivo temporal ``.part`` con renombrado atómico,
y un gancho de validación de integridad (por defecto básico; ffprobe como
alternativa).
"""

from __future__ import annotations

import re
import subprocess
from pathlib import Path
from typing import Callable, Optional, Protocol

from pydantic import BaseModel

# ------------------------------------------------------------------ #
# Errores
# ------------------------------------------------------------------ #
class DownloadError(Exception):
    """Error de descarga no transitorio."""


class TransientDownloadError(DownloadError):
    """Error transitorio (HTTP 429/503, timeout, etc.)."""


# ------------------------------------------------------------------ #
# Resultado estructurado
# ------------------------------------------------------------------ #
class DownloadResult(BaseModel):
    url: str
    status: str  # "ok" | "error"
    path: Optional[Path] = None
    error: Optional[str] = None


# ------------------------------------------------------------------ #
# Protocolo
# ------------------------------------------------------------------ #
class DownloaderProtocol(Protocol):
    def download(self, url: str, destination: Path) -> DownloadResult:
        ...


# ------------------------------------------------------------------ #
# Sanitización de nombres (una sola segmento de ruta, válido en Windows y Linux)
# ------------------------------------------------------------------ #
_INVALID_PATH_RE = re.compile(r'[<>:"/\\|?*\x00-\x1f]')
_WINDOWS_RESERVED = {
    "CON", "PRN", "AUX", "NUL",
    *(f"COM{i}" for i in range(1, 10)),
    *(f"LPT{i}" for i in range(1, 10)),
}


def sanitize_name(name: str) -> str:
    """Devuelve un segmento de ruta seguro para Windows y Linux.

    Reemplaza caracteres inválidos (`< > : " / \\ | ? *` y controles),
    colapsa separadores para que nunca se creen subcarpetas, y evita
    nombres reservados de Windows. Nunca devuelve ``..`` o ``.``.
    """
    cleaned = _INVALID_PATH_RE.sub("_", name).strip().strip('"').strip()
    if cleaned in ("", ".", ".."):
        return "untitled"
    stem = cleaned.split(".")[0].upper()
    if stem in _WINDOWS_RESERVED:
        cleaned = "_" + cleaned
    return cleaned[:200]


def build_destination(
    output_dir: Path, course_name: Optional[str], title: Optional[str]
) -> Path:
    """Construye la ruta destino para una lección.

    Se usan segmentos sanitizados (un solo nivel de carpeta: el nombre del
    curso), por lo que un título como ``a/b`` no crea subcarpetas.
    """
    course_seg = sanitize_name(course_name) if course_name else "course"
    title_seg = sanitize_name(title) if title else "lesson"
    return output_dir / course_seg / f"{title_seg}.mp4"


# ------------------------------------------------------------------ #
# Validación de integridad (gancho)
# ------------------------------------------------------------------ #
def default_integrity_check(path: Path) -> bool:
    """Validación básica: el archivo existe y no está vacío."""
    try:
        return path.is_file() and path.stat().st_size > 0
    except OSError:
        return False


def ffprobe_integrity_check(path: Path) -> bool:
    """Valida integridad con ffprobe (si está disponible)."""
    import subprocess

    cmd = [
        "ffprobe", "-v", "error",
        "-show_entries", "format=duration",
        "-of", "default=noprint_wrappers=1:nokey=1",
        str(path),
    ]
    try:
        proc = subprocess.run(cmd, capture_output=True, timeout=10, check=False)
        return proc.returncode == 0
    except (OSError, subprocess.TimeoutExpired):
        return False


def is_transient_error(error: Optional[str]) -> bool:
    """Detecta errores transitorios (429/503) en mensajes de error."""
    if not error:
        return False
    lowered = error.lower()
    return any(
        token in lowered
        for token in ("429", "503", "too many requests", "service unavailable")
    )


# ------------------------------------------------------------------ #
# Downloader base
# ------------------------------------------------------------------ #
class BaseDownloader:
    integrity_validator: Callable[[Path], bool] = staticmethod(default_integrity_check)

    def download(self, url: str, destination: Path) -> DownloadResult:
        """Descarga a ``destination`` escribiendo primero en ``<destination>.part``.

        - La escritura real vive en ``_fetch`` (implementación concreta).
        - La validación de integridad se hace sobre el archivo temporal.
        - El renombrado ``temp.replace(destination)`` es atómico (misma
          carpeta), por lo que ``destination`` solo aparece completo.
        - Los errores no transitorios se devuelven como ``DownloadResult``
          con ``status="error"``; los transitorios se propagan.
        """
        tmp = destination.with_name(destination.name + ".part")
        try:
            self._fetch(url, tmp)
            if not self.integrity_validator(tmp):
                raise DownloadError(f"integrity check failed: {tmp}")
            tmp.replace(destination)
            return DownloadResult(url=url, status="ok", path=destination)
        except TransientDownloadError:
            raise
        except Exception as exc:
            tmp.unlink(missing_ok=True)
            return DownloadResult(url=url, status="error", path=None, error=str(exc))

    def _fetch(self, url: str, tmp: Path) -> None:
        raise NotImplementedError("Subclase debe implementar _fetch")


# ------------------------------------------------------------------ #
# Implementaciones para pruebas locales (sin red)
# ------------------------------------------------------------------ #
class StubDownloader(BaseDownloader):
    """Stub local: escribe un payload fijo y no hace red."""

    def _fetch(self, url: str, tmp: Path) -> None:
        tmp.parent.mkdir(parents=True, exist_ok=True)
        tmp.write_bytes(f"stub:{url}".encode("utf-8"))


class DryRunDownloader:
    """Dry run: no escribe archivos, solo reporta éxito."""

    def download(self, url: str, destination: Path) -> DownloadResult:
        return DownloadResult(url=url, status="ok", path=None)
