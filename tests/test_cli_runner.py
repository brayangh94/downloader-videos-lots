"""Tests para CLI y runner (enqueue, status, retry-failed, run, .part, sanitización)."""

from pathlib import Path

import pytest
from typer.testing import CliRunner

from src.cli import app
from src.downloader import (
    DryRunDownloader,
    StubDownloader,
    TransientDownloadError,
    build_destination,
    sanitize_name,
)
from src.queue_store import QueueStore
from src.runner import run_batch


@pytest.fixture
def db_env(tmp_path, monkeypatch):
    db = tmp_path / "queue.db"
    monkeypatch.setenv("QUEUE_DB_PATH", str(db))
    monkeypatch.setenv("QUEUE_MAX_RETRIES", "3")
    return db


class FlakyStubDownloader:
    """Falla las primeras N llamadas con un error transitorio, luego delega en StubDownloader."""

    def __init__(self, failures=1):
        self.inner = StubDownloader()
        self.failures = failures
        self.calls = 0

    def download(self, url, destination):
        self.calls += 1
        if self.calls <= self.failures:
            raise TransientDownloadError("HTTP 429 Too Many Requests")
        return self.inner.download(url, destination)


class AlwaysFailDownloader:
    def download(self, url, destination):
        raise TransientDownloadError("HTTP 503 Service Unavailable")


# ------------------------------------------------------------------ #
# Sanitización de nombres
# ------------------------------------------------------------------ #
def test_sanitize_name_removes_invalid_chars():
    nasty = 'bad<>:"/\\|?*name'
    clean = sanitize_name(nasty)
    for ch in '<>:"/\\|?*':
        assert ch not in clean
    assert "/" not in clean
    assert Path(clean).name == clean


def test_sanitize_name_fallbacks():
    assert sanitize_name("") == "untitled"
    assert sanitize_name("..") == "untitled"


def test_build_destination_sanitizes_segments(tmp_path):
    course = 'Curso "Python" <2024>'
    title = "Video: <test>?.mp4"
    dest = build_destination(tmp_path, course, title)
    assert dest.parent == tmp_path / sanitize_name(course)
    assert dest.suffix == ".mp4"
    assert dest.parent.name == sanitize_name(course)


# ------------------------------------------------------------------ #
# StubDownloader / DryRunDownloader
# ------------------------------------------------------------------ #
def test_stub_downloader_writes_part_then_final(tmp_path):
    downloader = StubDownloader()
    dest = tmp_path / "videos" / "video.mp4"
    result = downloader.download("https://example.com/v/1", dest)
    assert result.status == "ok"
    assert dest.exists()
    assert dest.read_text(encoding="utf-8") == "stub:https://example.com/v/1"
    leftovers = [p for p in tmp_path.rglob("*.part")]
    assert leftovers == []


def test_dry_run_downloader_does_not_write(tmp_path):
    downloader = DryRunDownloader()
    dest = tmp_path / "video.mp4"
    result = downloader.download("https://example.com/v/1", dest)
    assert result.status == "ok"
    assert not dest.exists()


# ------------------------------------------------------------------ #
# Runner: backoff y límite de reintentos
# ------------------------------------------------------------------ #
def test_runner_retries_transient_errors_with_backoff(tmp_path, db_env):
    store = QueueStore()
    store.enqueue_urls(["https://example.com/v/1"])
    downloader = FlakyStubDownloader(failures=2)
    sleeps = []

    def fake_sleep(delay):
        sleeps.append(delay)

    result = run_batch(
        store,
        downloader,
        output_dir=tmp_path,
        concurrency=1,
        delay=0,
        backoff_base=1.0,
        sleep=fake_sleep,
    )
    assert len(result.outcomes) == 1
    outcome = result.outcomes[0]
    assert outcome.status == "ok"
    assert outcome.path is not None and outcome.path.exists()
    # 2 reintentos -> 2 backoffs: base*2^(k-1) + jitter(0..base)
    assert len(sleeps) == 2
    assert 1.0 <= sleeps[0] < 2.0
    assert 2.0 <= sleeps[1] < 3.0
    row = store.get_lesson(outcome.lesson_id)
    assert row["status"] == "done"


def test_runner_gives_up_after_max_retries(tmp_path, db_env):
    store = QueueStore(max_retries=2)
    store.enqueue_urls(["https://example.com/v/1"])
    sleeps = []

    def fake_sleep(delay):
        sleeps.append(delay)

    result = run_batch(
        store,
        AlwaysFailDownloader(),
        output_dir=tmp_path,
        concurrency=1,
        delay=0,
        backoff_base=1.0,
        sleep=fake_sleep,
    )
    outcome = result.outcomes[0]
    assert outcome.status == "failed"
    assert outcome.path is None
    # con max_retries=2 solo 1 backoff antes del fallo terminal
    assert len(sleeps) == 1
    row = store.get_lesson(outcome.lesson_id)
    assert row["status"] == "failed"
    assert row["retries"] == 2


def test_requeue_failed_resets_retries(tmp_path, monkeypatch):
    db = tmp_path / "queue.db"
    monkeypatch.setenv("QUEUE_DB_PATH", str(db))
    monkeypatch.setenv("QUEUE_MAX_RETRIES", "1")
    store = QueueStore()
    store.enqueue_urls(["https://example.com/a"])
    lid = store.claim_next_pending()
    store.mark_failed(lid, "boom")
    assert store.get_lesson(lid)["status"] == "failed"
    n = store.requeue_failed()
    assert n == 1
    row = store.get_lesson(lid)
    assert row["status"] == "pending"
    assert row["retries"] == 0


# ------------------------------------------------------------------ #
# CLI
# ------------------------------------------------------------------ #
def test_cli_enqueue_is_idempotent(tmp_path, monkeypatch):
    db = tmp_path / "queue.db"
    monkeypatch.setenv("QUEUE_DB_PATH", str(db))
    f = tmp_path / "urls.txt"
    f.write_text("https://example.com/a\nhttps://example.com/b\n", encoding="utf-8")
    runner = CliRunner()
    r1 = runner.invoke(app, ["enqueue", "--input", str(f)])
    assert r1.exit_code == 0
    r2 = runner.invoke(app, ["enqueue", "--input", str(f)])
    assert r2.exit_code == 0
    store = QueueStore()
    rows = store.list_lessons()
    assert len(rows) == 2


def test_cli_status_shows_lessons(tmp_path, monkeypatch):
    db = tmp_path / "queue.db"
    monkeypatch.setenv("QUEUE_DB_PATH", str(db))
    f = tmp_path / "urls.txt"
    f.write_text("https://example.com/a\n", encoding="utf-8")
    runner = CliRunner()
    assert runner.invoke(app, ["enqueue", "--input", str(f)]).exit_code == 0
    r = runner.invoke(app, ["status"])
    assert r.exit_code == 0
    assert "https://example.com/a" in r.output


def test_cli_retry_failed(tmp_path, monkeypatch):
    db = tmp_path / "queue.db"
    monkeypatch.setenv("QUEUE_DB_PATH", str(db))
    monkeypatch.setenv("QUEUE_MAX_RETRIES", "1")
    store = QueueStore()
    store.enqueue_urls(["https://example.com/a"])
    lid = store.claim_next_pending()
    store.mark_failed(lid, "boom")
    runner = CliRunner()
    r = runner.invoke(app, ["retry-failed"])
    assert r.exit_code == 0
    r2 = runner.invoke(app, ["status"])
    assert r2.exit_code == 0
    assert "pending" in r2.output


def test_cli_run(tmp_path, monkeypatch):
    db = tmp_path / "queue.db"
    monkeypatch.setenv("QUEUE_DB_PATH", str(db))
    f = tmp_path / "urls.txt"
    f.write_text("https://example.com/a\n", encoding="utf-8")
    out = tmp_path / "out"
    runner = CliRunner()
    assert runner.invoke(app, ["enqueue", "--input", str(f)]).exit_code == 0
    r = runner.invoke(app, ["run", "--concurrency", "2", "--delay", "0", "--output", str(out)])
    assert r.exit_code == 0
    mp4 = list(out.rglob("*.mp4"))
    assert len(mp4) == 1


# ------------------------------------------------------------------ #
# Seguridad: path traversal y logs (sin cookies)
# ------------------------------------------------------------------ #
def test_build_destination_with_malicious_names_stays_inside(tmp_path):
    dest = build_destination(tmp_path, "../../evil", "../escape")
    # Ningún segmento es ".." ni contiene separadores
    assert ".." not in dest.parts
    assert tmp_path in dest.parents
    assert dest.parent == tmp_path / sanitize_name("../../evil")
    assert "/" not in dest.parent.name


def test_sanitize_name_never_returns_dot_segments():
    for nasty in ("..", "../..", "a/../b"):
        clean = sanitize_name(nasty)
        assert clean not in (".", "..")
        assert Path(clean).name == clean


def test_cli_status_does_not_print_cookies(tmp_path, monkeypatch):
    cookie_file = tmp_path / "cookies.txt"
    cookie_file.write_text("SESSION_SECRET=abc123", encoding="utf-8")
    monkeypatch.setenv("SESSION_COOKIE_FILE", str(cookie_file))
    monkeypatch.setenv("QUEUE_DB_PATH", str(tmp_path / "q.db"))
    store = QueueStore()
    store.enqueue_urls(["https://example.com/a"])
    runner = CliRunner()
    r = runner.invoke(app, ["status"])
    assert r.exit_code == 0
    assert "abc123" not in r.output


def test_run_writes_only_inside_output_dir(tmp_path, monkeypatch):
    db = tmp_path / "queue.db"
    monkeypatch.setenv("QUEUE_DB_PATH", str(db))
    store = QueueStore()
    # Título malicioso: la ruta destino debe quedar sanitizada bajo output_dir
    store.enqueue_urls(["https://example.com/a"])
    row = store.list_lessons()[0]
    store.conn.execute(
        "UPDATE lessons SET title = ? WHERE id = ?",
        ("../../evil", row["id"]),
    )
    out = tmp_path / "out"
    result = run_batch(
        store,
        StubDownloader(),
        output_dir=out,
        concurrency=1,
        delay=0,
    )
    assert len(result.outcomes) == 1
    assert result.outcomes[0].status == "ok"
    written = [p for p in out.rglob("*") if p.is_file()]
    assert len(written) == 1
    assert out in written[0].parents  # el archivo está dentro de output_dir
    assert ".." not in written[0].parts


def test_cli_help_lists_commands():
    """`--help` debe devolver exit_code 0 e incluir los comandos reales."""
    runner = CliRunner()
    result = runner.invoke(app, ["--help"])
    assert result.exit_code == 0
    for cmd in ("enqueue", "status", "retry-failed", "run"):
        assert cmd in result.output
