import asyncio
import json
import logging
import os
import select
import socket
import threading
import time
from contextlib import asynccontextmanager, contextmanager
from pathlib import Path
from typing import Any

import jwt
import psycopg2
import psycopg2.errors
import psycopg2.extensions
import redis
from celery import Celery
from fastapi import Depends, FastAPI, Header, HTTPException
from fastapi.staticfiles import StaticFiles
from kombu import Exchange, Queue
from psycopg2.extras import Json
from psycopg2.pool import ThreadedConnectionPool
from pydantic import BaseModel

logger = logging.getLogger("cbt.api")

SECRET = os.environ["JWT_SECRET"]
DEMO_PASSWORD = os.environ["DEMO_PASSWORD"]
NODE_NAME = os.environ.get("NODE_NAME", "api-unknown")

PG_HOST = os.environ["PG_HOST"]
PG_PORT = int(os.environ.get("PG_PORT", "5432"))
PG_DB = os.environ.get("PG_DB", "cbt")
PG_USER = os.environ.get("PG_USER", "role_api")
PG_PASSWORD = os.environ.get("PG_API_PASSWORD") or os.environ["PG_PASSWORD"]
PG_DIRECT_HOST = os.environ.get("PG_DIRECT_HOST", "postgres")
PG_DIRECT_PORT = int(os.environ.get("PG_DIRECT_PORT", "5432"))
DB_TX_TIMEOUT_MS = int(os.environ.get("DB_TX_TIMEOUT_MS", "5000"))

REDIS_HOST = os.environ.get("REDIS_HOST", "redis")
REDIS_PORT = int(os.environ.get("REDIS_PORT", "6379"))
REDIS_PASSWORD = os.environ.get("REDIS_PASSWORD") or None
REDIS_TTL_SECONDS = int(os.environ.get("REDIS_TTL_SECONDS", "300"))

# Topologi Quorum Queue + Dead Letter Queue (harus identik dengan worker/tasks.py)
main_exchange = Exchange("celery", type="direct", durable=True)
dlx_exchange = Exchange("cbt_dlx", type="direct", durable=True)

MAIN_QUEUE = Queue(
    "celery",
    exchange=main_exchange,
    routing_key="celery",
    durable=True,
    queue_arguments={
        "x-queue-type": "quorum",
        "x-delivery-limit": 3,
        "x-dead-letter-exchange": "cbt_dlx",
        "x-dead-letter-routing-key": "cbt_dlq",
    },
)

DLQ_QUEUE = Queue(
    "cbt_dlq",
    exchange=dlx_exchange,
    routing_key="cbt_dlq",
    durable=True,
    queue_arguments={
        "x-queue-type": "quorum",
    },
)

celery_app = Celery("tasks", broker=os.environ["CELERY_BROKER_URL"])
celery_app.conf.update(
    broker_transport_options={"confirm_publish": True},
    broker_pool_limit=50,
    task_default_queue="celery",
    task_default_exchange="celery",
    task_default_routing_key="celery",
    task_queues=(MAIN_QUEUE,),
    broker_connection_retry_on_startup=True,
)

redis_client = redis.Redis(
    host=REDIS_HOST,
    port=REDIS_PORT,
    password=REDIS_PASSWORD,
    decode_responses=True,
    socket_connect_timeout=1.0,
    socket_timeout=1.0,
)

pool: ThreadedConnectionPool | None = None


def declare_dlq() -> None:
    """Deklarasikan DLQ & antrean utama Quorum Queue secara idempoten saat startup."""
    for attempt in range(1, 6):
        try:
            with celery_app.connection_or_acquire() as conn:
                DLQ_QUEUE.maybe_bind(conn).declare()
                MAIN_QUEUE.maybe_bind(conn).declare()
            return
        except Exception as exc:
            logger.warning("Gagal deklarasi antrean RabbitMQ (percobaan %d/5): %s", attempt, exc)
            time.sleep(2)


def init_db_pool() -> None:
    """Inisialisasi connection pool ke PgBouncer dengan retry saat startup serentak."""
    global pool
    for _ in range(15):
        try:
            pool = ThreadedConnectionPool(
                1,
                15,
                host=PG_HOST,
                port=PG_PORT,
                dbname=PG_DB,
                user=PG_USER,
                password=PG_PASSWORD,
                connect_timeout=5,
            )
            return
        except Exception:
            time.sleep(1)
    raise RuntimeError("Gagal terhubung ke PgBouncer setelah 15 percobaan.")


@contextmanager
def db_transaction():
    """Jalankan transaksi DB dengan batas waktu statement/lock per transaksi (mode PgBouncer transaction)."""
    if pool is None:
        raise HTTPException(status_code=503, detail="pool database belum siap")
    conn = pool.getconn()
    close_conn = False
    try:
        with conn, conn.cursor() as cur:
            timeout_val = f"{DB_TX_TIMEOUT_MS}ms"
            cur.execute(
                "SELECT set_config('statement_timeout', %s, true), set_config('lock_timeout', %s, true)",
                (timeout_val, timeout_val),
            )
            yield cur
    except (psycopg2.errors.QueryCanceled, psycopg2.errors.LockNotAvailable):
        raise HTTPException(
            status_code=408,
            detail="transaksi database melewati batas waktu (timeout)",
        )
    except psycopg2.Error as exc:
        close_conn = True
        logger.error("Kesalahan PostgreSQL pada %s: %s", NODE_NAME, exc)
        raise HTTPException(status_code=503, detail="database tidak tersedia")
    finally:
        pool.putconn(conn, close=close_conn or bool(conn.closed))


def _handle_invalidation_payload(payload: str) -> None:
    if not payload:
        return
    if ":" in payload:
        table_name, exam_id = payload.split(":", 1)
    else:
        table_name, exam_id = "", payload

    keys: list[str] = []
    if table_name == "questions":
        keys = [f"cbt:soal:{exam_id}"]
    elif table_name == "answer_keys":
        keys = [f"cbt:answer_keys:{exam_id}"]
    else:
        keys = [f"cbt:soal:{exam_id}", f"cbt:answer_keys:{exam_id}"]

    try:
        redis_client.delete(*keys)
        logger.info("Cache invalidated (%s): %s", payload, keys)
    except redis.RedisError as exc:
        logger.warning("Gagal invalidasi cache Redis untuk %s: %s", payload, exc)


def cache_invalidation_listener(stop_event: threading.Event) -> None:
    """Listener PostgreSQL NOTIFY langsung ke node DB untuk Event-Driven Cache Invalidation."""
    while not stop_event.is_set():
        conn = None
        try:
            conn = psycopg2.connect(
                host=PG_DIRECT_HOST,
                port=PG_DIRECT_PORT,
                dbname=PG_DB,
                user=PG_USER,
                password=PG_PASSWORD,
                connect_timeout=5,
            )
            conn.set_isolation_level(psycopg2.extensions.ISOLATION_LEVEL_AUTOCOMMIT)
            with conn.cursor() as cur:
                cur.execute("LISTEN cache_invalidate;")
            logger.info("Terhubung ke PostgreSQL LISTEN cache_invalidate pada %s", PG_DIRECT_HOST)

            while not stop_event.is_set():
                ready, _, _ = select.select([conn], [], [], 1.0)
                if not ready:
                    continue
                conn.poll()
                while conn.notifies:
                    notify = conn.notifies.pop(0)
                    _handle_invalidation_payload(notify.payload)
        except Exception as exc:
            logger.debug("Listener cache_invalidate terputus: %s", exc)
            stop_event.wait(2.0)
        finally:
            if conn is not None:
                try:
                    conn.close()
                except Exception:
                    pass


@asynccontextmanager
async def lifespan(app: FastAPI):
    init_db_pool()
    declare_dlq()
    stop_event = threading.Event()
    listener_thread: threading.Thread | None = None
    if PG_DIRECT_HOST:
        listener_thread = threading.Thread(
            target=cache_invalidation_listener,
            args=(stop_event,),
            name="pg-cache-invalidate-listener",
            daemon=True,
        )
        listener_thread.start()
    try:
        yield
    finally:
        stop_event.set()
        if listener_thread is not None:
            listener_thread.join(timeout=2.0)
        if pool:
            pool.closeall()


app = FastAPI(title="CBT Queue Ingestion API", lifespan=lifespan)

@app.middleware("http")
async def handled_by_header(request, call_next):
    response = await call_next(request)
    response.headers["X-Handled-By"] = socket.gethostname()
    return response

STATIC_DIR = Path(__file__).resolve().parent / "static"
if STATIC_DIR.is_dir():
    app.mount("/static", StaticFiles(directory=str(STATIC_DIR)), name="static")


class LoginRequest(BaseModel):
    student_id: str
    password: str


class AnswerPayload(BaseModel):
    exam_id: str = "UJIAN-01"
    answers: dict[str, Any]


def auth(authorization: str = Header(...)) -> str:
    try:
        token = authorization.replace("Bearer ", "").strip()
        return jwt.decode(token, SECRET, algorithms=["HS256"])["sub"]
    except Exception:
        raise HTTPException(status_code=401, detail="token tidak valid")


@app.get("/")
async def health():
    return {"status": "ok", "node": NODE_NAME}


@app.get("/health")
async def health_check():
    return {"status": "ok", "node": NODE_NAME}


@app.post("/login")
async def login(body: LoginRequest):
    if body.password != DEMO_PASSWORD:
        raise HTTPException(status_code=401, detail="login gagal")
    exp = int(time.time()) + 7200
    token = jwt.encode({"sub": body.student_id, "exp": exp}, SECRET, algorithm="HS256")
    return {"token": token, "access_token": token, "node": NODE_NAME}


@app.get("/soal")
def get_soal(exam_id: str = "UJIAN-01", student_id: str = Depends(auth)):
    """Baca daftar soal dari Redis HA Cache (< 5 ms), fallback ke PostgreSQL + TTL."""
    cache_key = f"cbt:soal:{exam_id}"
    try:
        cached = redis_client.get(cache_key)
        if cached is not None:
            return {
                "exam_id": exam_id,
                "questions": json.loads(cached),
                "cache": "HIT",
                "node": NODE_NAME,
            }
    except (redis.RedisError, json.JSONDecodeError) as exc:
        logger.warning("Redis cache read miss/error untuk %s: %s", cache_key, exc)

    with db_transaction() as cur:
        cur.execute(
            "SELECT soal_no, pertanyaan, opsi FROM questions WHERE exam_id = %s ORDER BY soal_no",
            (exam_id,),
        )
        rows = cur.fetchall()

    questions = [
        {"soal_no": row[0], "pertanyaan": row[1], "opsi": row[2]}
        for row in rows
    ]

    if questions:
        try:
            redis_client.setex(cache_key, REDIS_TTL_SECONDS, json.dumps(questions))
        except redis.RedisError as exc:
            logger.warning("Gagal menulis cache Redis %s: %s", cache_key, exc)

    return {
        "exam_id": exam_id,
        "questions": questions,
        "cache": "MISS",
        "node": NODE_NAME,
    }


@app.post("/cache/invalidate")
def invalidate_cache(exam_id: str = "UJIAN-01", student_id: str = Depends(auth)):
    """Invalidasi cache soal dan kunci jawaban di Redis secara manual/event-driven."""
    keys = [f"cbt:soal:{exam_id}", f"cbt:answer_keys:{exam_id}"]
    try:
        deleted = redis_client.delete(*keys)
    except redis.RedisError:
        raise HTTPException(status_code=503, detail="cache redis tidak tersedia")
    return {
        "status": "invalidated",
        "exam_id": exam_id,
        "deleted": deleted,
        "node": NODE_NAME,
    }


@app.post("/answer")
def save_answer(data: AnswerPayload, student_id: str = Depends(auth)):
    """Simpan progres/draft jawaban persisten di PostgreSQL (tabel progress) via PgBouncer."""
    with db_transaction() as cur:
        cur.execute(
            "INSERT INTO progress (student_id, exam_id, answers, status, updated_at) "
            "VALUES (%s, %s, %s, 'draft', now()) "
            "ON CONFLICT (student_id, exam_id) "
            "DO UPDATE SET answers = EXCLUDED.answers, status = 'draft', updated_at = now()",
            (student_id, data.exam_id, Json(data.answers)),
        )
    return {"status": "tersimpan", "exam_id": data.exam_id, "node": NODE_NAME}


@app.get("/progress")
def get_progress(exam_id: str = "UJIAN-01", student_id: str = Depends(auth)):
    """Ambil progres draft, status submission, & nilai siswa dari PostgreSQL via PgBouncer."""
    with db_transaction() as cur:
        cur.execute(
            "SELECT "
            "  COALESCE(s.status, p.status) AS status, "
            "  COALESCE(s.answers, p.answers) AS answers, "
            "  r.score "
            "FROM (SELECT %s::text AS student_id, %s::text AS exam_id) q "
            "LEFT JOIN progress p ON p.student_id = q.student_id AND p.exam_id = q.exam_id "
            "LEFT JOIN submissions s ON s.student_id = q.student_id AND s.exam_id = q.exam_id "
            "LEFT JOIN results r ON r.student_id = q.student_id AND r.exam_id = q.exam_id",
            (student_id, exam_id),
        )
        row = cur.fetchone()
        if row is None or (row[0] is None and row[1] is None and row[2] is None):
            return {"status": "belum_ada_data", "node": NODE_NAME}
        return {
            "student_id": student_id,
            "exam_id": exam_id,
            "status": row[0],
            "answers": row[1],
            "score": float(row[2]) if row[2] is not None else None,
            "node": NODE_NAME,
        }


@app.post("/submit", status_code=202)
async def submit(data: AnswerPayload, student_id: str = Depends(auth)):
    """Pure Async: langsung kirim ke RabbitMQ Quorum Queue tanpa menyentuh PostgreSQL."""
    payload = {"student_id": student_id, "exam_id": data.exam_id, "answers": data.answers}
    try:
        await asyncio.to_thread(
            celery_app.send_task,
            "tasks.nilai_jawaban",
            args=[payload],
            queue="celery",
            routing_key="celery",
        )
    except Exception:
        raise HTTPException(status_code=503, detail="antrean tidak tersedia, coba lagi")

    return {"status": "diterima", "node": NODE_NAME}
