# SPEC — downloader-videos-lots

## Alcance

CLI local para la gestión de descargas por lotes de cursos de la cuenta del
usuario. El sistema:

- encola ítems (URLs de lecciones/videos) desde un archivo `urls.txt`;
- mantiene una cola SQLite con estados de ítem y control de concurrencia;
- reanudable: un ítem que falla vuelve a `pending` y puede reclamarse;
- aplica un límite de reintentos por ítem;
- descarga los videos y valida la integridad del archivo con `ffprobe`.

**Fuera de alcance (fases posteriores):** extracción de cursos desde la
cuenta y descargador de video. Esta iteración crea solo la estructura
inicial y el almacén de cola (`src/queue_store.py`).

## Comandos CLI (Typer + Rich)

```
dvl enqueue --input urls.txt
dvl status
dvl retry-failed
dvl run --concurrency 2 --delay 3 [--output <carpeta>]
```

- `enqueue --input <file>`: encola URLs desde el archivo (idempotente).
- `status`: resumen por estado y conteo de reintentos.
- `retry-failed`: reencola las lecciones en estado `failed` (reset de reintentos).
- `run --concurrency N --delay S`: reclama con `claim_next_pending()`,
  procesa en lote con concurrencia `N` y aplica backoff exponencial con
  jitter ante errores transitorios (429/503). En esta iteración usa el
  `StubDownloader` (sin red); el descargador real se inyectará después.

## Estructura de carpetas

Estructura destino del proyecto:

```
01 - Modulo/
└── 01 - Clase/
    ├── pyproject.toml
    ├── .env.example
    ├── SPEC.md
    ├── src/
    │   └── queue_store.py
    └── tests/
        └── test_queue_store.py
```

Estructura inicial creada en esta iteración (archivos en la raíz del
repositorio):

```
.
├── pyproject.toml
├── .env.example
├── SPEC.md
├── src/
│   ├── queue_store.py
│   ├── downloader.py
│   ├── runner.py
│   └── cli.py
└── tests/
    ├── test_queue_store.py
    └── test_cli_runner.py
```

## Límite de reintentos

- Variable de entorno: `QUEUE_MAX_RETRIES` (default: `3`).
- Al fallar una lección (`mark_failed`), se incrementa `retries`.
- Si `retries >= max_retries`, la lección pasa a estado terminal `failed`
  y deja de reclamarse.
- En caso contrario, la lección vuelve a `pending` (reasignable) manteniendo
  `retries`, `last_error` y `updated_at`.

## Manejo de errores 429/503

- Los errores `429` (Too Many Requests) y `503` (Service Unavailable) en las
  llamadas HTTP de descarga se manejan con reintentos: se respeta la
  cabecera `Retry-After` cuando existe y, en su defecto, se aplica backoff
  exponencial con jitter.
- Estos errores no deben marcar la lección como `failed` definitivo; se
  vuelve a encolar en `pending` para reintentar según el límite de
  reintentos.

## Validación de integridad con ffprobe

- Tras descargar cada video, se valida el archivo con `ffprobe`.
- Si el archivo no es un video válido (o falta el codec esperado), la
  lección se marca como `failed` con `last_error` describiendo el problema.

## Base de datos (SQLite)

- Modo WAL (`PRAGMA journal_mode=WAL`) y `busy_timeout = 5000`
  (`timeout=5.0` en `sqlite3.connect`) para evitar `database is locked`
  bajo concurrencia; el claim usa transacciones explícitas
  (`BEGIN IMMEDIATE` / `COMMIT`).
- Tablas: `courses` y `lessons`.
- Estados: `pending`, `downloading`, `done`, `failed`.
- Columnas por lección: `retries`, `last_error`, `updated_at`.
- Al crear la store se recupera automáticamente: las lecciones en
  `downloading` (proceso muerto) vuelven a `pending`
  (`recover_interrupted()`).
- Encolado idempotente desde `urls.txt` (URL única).
- Métodos de la store (`src/queue_store.py`): `enqueue_urls`,
  `enqueue_file`, `claim_next_pending`, `mark_success`, `mark_failed`,
  `requeue_failed`, `recover_interrupted`, `get_lesson`, `list_lessons`,
  `add_course`.
