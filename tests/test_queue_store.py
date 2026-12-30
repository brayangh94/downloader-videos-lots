"""Tests para src.queue_store (SQLite: idempotencia, reanudación, límite)."""

from src.queue_store import (
    QueueStore,
    STATUS_PENDING,
    STATUS_DOWNLOADING,
    STATUS_DONE,
    STATUS_FAILED,
)


def make_store(tmp_path, max_retries=3):
    return QueueStore(tmp_path / "queue.db", max_retries=max_retries)


def test_wal_mode(tmp_path):
    store = make_store(tmp_path)
    mode = store.conn.execute("PRAGMA journal_mode").fetchone()[0]
    assert str(mode).lower() == "wal"
    store.close()


def test_enqueue_is_idempotent(tmp_path):
    store = make_store(tmp_path)
    urls = ["https://example.com/a", "https://example.com/b"]
    store.enqueue_urls(urls)
    # mismo lote encolado de nuevo
    store.enqueue_urls(urls)
    # duplicadas mezcladas con una nueva
    store.enqueue_urls(["https://example.com/b", "https://example.com/c"])
    rows = store.list_lessons()
    assert [r["url"] for r in rows] == urls + ["https://example.com/c"]
    assert all(r["status"] == STATUS_PENDING for r in rows)
    store.close()


def test_enqueue_file_is_idempotent(tmp_path):
    store = make_store(tmp_path)
    f = tmp_path / "urls.txt"
    f.write_text(
        "https://example.com/a\n"
        "# comentario\n"
        "\n"
        "https://example.com/b\n",
        encoding="utf-8",
    )
    store.enqueue_file(f)
    store.enqueue_file(f)
    rows = store.list_lessons()
    assert len(rows) == 2
    assert [r["url"] for r in rows] == [
        "https://example.com/a",
        "https://example.com/b",
    ]
    store.close()


def test_claim_and_resume_after_failure(tmp_path):
    store = make_store(tmp_path, max_retries=3)
    store.enqueue_urls(["https://example.com/a", "https://example.com/b"])

    lid = store.claim_next_pending()
    assert lid is not None
    assert store.get_lesson(lid)["status"] == STATUS_DOWNLOADING

    # fallo transitorio: la lección vuelve a pending (reasignable)
    store.mark_failed(lid, "error temporal")
    row = store.get_lesson(lid)
    assert row["status"] == STATUS_PENDING
    assert row["retries"] == 1
    assert row["last_error"] == "error temporal"

    # el ítem reclamado de nuevo (reasignación tras fallo)
    lid2 = store.claim_next_pending()
    assert lid2 == lid

    # éxito: pasa a done y limpia last_error
    store.mark_success(lid2)
    row = store.get_lesson(lid2)
    assert row["status"] == STATUS_DONE
    assert row["last_error"] is None

    # el otro ítem sigue pendiente
    lid3 = store.claim_next_pending()
    assert lid3 is not None and lid3 != lid2
    store.close()


def test_retry_limit(tmp_path):
    store = make_store(tmp_path, max_retries=2)
    store.enqueue_urls(["https://example.com/a"])

    statuses = []
    while True:
        lid = store.claim_next_pending()
        if lid is None:
            break
        store.mark_failed(lid, "error")
        statuses.append(store.get_lesson(lid)["status"])

    # max_retries=2: 1er fallo -> pending (reintento), 2do -> failed (terminal)
    assert statuses == [STATUS_PENDING, STATUS_FAILED]
    # ya no queda ningún ítem pendiente para reclamar
    assert store.claim_next_pending() is None
    store.close()


def test_claims_are_exclusive(tmp_path):
    path = tmp_path / "queue.db"
    s1 = QueueStore(path)
    s2 = QueueStore(path)
    urls = [f"https://example.com/v/{i}" for i in range(3)]
    s1.enqueue_urls(urls)

    ids = [s1.claim_next_pending(), s2.claim_next_pending(), s1.claim_next_pending()]
    assert ids[0] is not None
    assert ids[1] is not None and ids[1] != ids[0]
    assert ids[2] is not None and ids[2] not in (ids[0], ids[1])
    s1.close()
    s2.close()


def test_courses_and_course_id(tmp_path):
    store = make_store(tmp_path)
    cid = store.add_course("Curso Python")
    assert store.add_course("Curso Python") == cid  # idempotente por nombre

    ids = store.enqueue_urls(["https://example.com/a"], course_id=cid)
    row = store.get_lesson(ids[0])
    assert row["course_id"] == cid
    assert row["status"] == STATUS_PENDING
    store.close()


def test_recover_interrupted_resets_downloading(tmp_path):
    store = make_store(tmp_path)
    store.enqueue_urls(["https://example.com/a"])
    lid = store.claim_next_pending()
    assert store.get_lesson(lid)["status"] == STATUS_DOWNLOADING

    # Simula la muerte del proceso: se abre una nueva instancia sobre la
    # misma BD; la lección en 'downloading' vuelve a 'pending'.
    store.close()
    store2 = make_store(tmp_path)
    row = store2.get_lesson(lid)
    assert row["status"] == STATUS_PENDING
    store2.close()


def test_concurrent_claims_across_instances(tmp_path):
    """Dos instancias sobre la misma BD reclaman en paralelo sin 'database is locked'."""
    from concurrent.futures import ThreadPoolExecutor

    path = tmp_path / "queue.db"
    s1 = QueueStore(path)
    s2 = QueueStore(path)
    urls = [f"https://example.com/v/{i}" for i in range(4)]
    s1.enqueue_urls(urls)

    with ThreadPoolExecutor(max_workers=2) as ex:
        f1 = ex.submit(s1.claim_next_pending)
        f2 = ex.submit(s2.claim_next_pending)
        ids = [f1.result(), f2.result()]

    assert ids[0] is not None and ids[1] is not None
    assert ids[0] != ids[1]
    s1.close()
    s2.close()
