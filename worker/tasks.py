import json
import logging
import os

import psycopg2
import redis
from celery import Celery
from celery.exceptions import Reject
from celery.signals import worker_ready
from kombu import Exchange, Queue
from psycopg2.extras import Json

logger = logging.getLogger("cbt.worker")

PG_HOST = os.environ["PG_HOST"]
PG_PORT = int(os.environ.get("PG_PORT", "5432"))
PG_DB = os.environ.get("PG_DB", "cbt")
PG_USER = os.environ.get("PG_USER", "role_worker")
PG_PASSWORD = os.environ.get("PG_WORKER_PASSWORD") or os.environ["PG_PASSWORD"]
DB_TX_TIMEOUT_MS = int(os.environ.get("DB_TX_TIMEOUT_MS", "5000"))

REDIS_HOST = os.environ.get("REDIS_HOST", "redis")
REDIS_PORT = int(os.environ.get("REDIS_PORT", "6379"))
REDIS_PASSWORD = os.environ.get("REDIS_PASSWORD") or None
REDIS_TTL_SECONDS = int(os.environ.get("REDIS_TTL_SECONDS", "300"))

# Topologi Quorum Queue + Dead Letter Queue (harus identik dengan api/main.py)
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

app = Celery("tasks", broker=os.environ["CELERY_BROKER_URL"])
app.conf.update(
    task_acks_late=True,
    task_reject_on_worker_lost=True,
    task_acks_on_failure_or_timeout=False,
    worker_prefetch_multiplier=1,
    broker_connection_retry_on_startup=True,
    task_default_queue="celery",
    task_default_exchange="celery",
    task_default_routing_key="celery",
    # Hanya dengarkan MAIN_QUEUE agar worker tidak mengonsumsi pesan karantina dari cbt_dlq
    task_queues=(MAIN_QUEUE,),
)

redis_client = redis.Redis(
    host=REDIS_HOST,
    port=REDIS_PORT,
    password=REDIS_PASSWORD,
    decode_responses=True,
    socket_connect_timeout=1.0,
    socket_timeout=1.0,
)


@worker_ready.connect
def setup_dlq(**kwargs) -> None:
    """Pastikan exchange & Quorum DLQ (cbt_dlx -> cbt_dlq) terdeklarasi di broker."""
    try:
        with app.connection_or_acquire() as conn:
            DLQ_QUEUE.maybe_bind(conn).declare()
    except Exception as exc:
        logger.warning("Gagal deklarasi DLQ saat worker startup: %s", exc)


_db_conn = None


def _reset_conn() -> None:
    """Tutup dan bersihkan koneksi DB persisten worker saat terjadi error."""
    global _db_conn
    if _db_conn is not None:
        try:
            _db_conn.close()
        except Exception:
            pass
        _db_conn = None


def get_conn():
    """Gunakan ulang satu koneksi persisten per worker (--concurrency=1) ke PgBouncer."""
    global _db_conn
    if _db_conn is not None and getattr(_db_conn, "closed", 1) == 0:
        return _db_conn
    _db_conn = psycopg2.connect(
        host=PG_HOST,
        port=PG_PORT,
        dbname=PG_DB,
        user=PG_USER,
        password=PG_PASSWORD,
        connect_timeout=5,
    )
    return _db_conn


def get_answer_keys(exam_id: str, cur) -> dict[int, str]:
    """Ambil kunci jawaban dari Redis (Langkah 8b), fallback ke PostgreSQL + TTL."""
    cache_key = f"cbt:answer_keys:{exam_id}"
    try:
        cached = redis_client.get(cache_key)
        if cached is not None:
            parsed = json.loads(cached)
            return {int(k): v for k, v in parsed.items()}
    except (redis.RedisError, json.JSONDecodeError, ValueError) as exc:
        logger.warning("Redis read miss/error untuk %s: %s", cache_key, exc)

    cur.execute(
        "SELECT soal_no, jawaban FROM answer_keys WHERE exam_id = %s",
        (exam_id,),
    )
    kunci = {int(row[0]): row[1] for row in cur.fetchall()}

    if kunci:
        try:
            redis_client.setex(
                cache_key,
                REDIS_TTL_SECONDS,
                json.dumps({str(k): v for k, v in kunci.items()}),
            )
        except redis.RedisError as exc:
            logger.warning("Gagal menulis cache kunci jawaban %s: %s", cache_key, exc)

    return kunci


@app.task(name="tasks.nilai_jawaban", acks_late=True)
def nilai_jawaban(data: dict):
    try:
        if not isinstance(data, dict):
            raise ValueError("Payload tugas harus berupa dictionary")
        sid = data.get("student_id")
        eid = data.get("exam_id")
        answers = data.get("answers")
        if not isinstance(sid, str) or not sid.strip():
            raise ValueError("student_id tidak valid")
        if not isinstance(eid, str) or not eid.strip():
            raise ValueError("exam_id tidak valid")
        if not isinstance(answers, dict):
            raise ValueError("answers harus berupa dictionary")

        conn = get_conn()
        try:
            with conn, conn.cursor() as cur:
                timeout_val = f"{DB_TX_TIMEOUT_MS}ms"
                cur.execute(
                    "SELECT set_config('statement_timeout', %s, true), set_config('lock_timeout', %s, true)",
                    (timeout_val, timeout_val),
                )

                # 1. Simpan/perbarui jawaban final di tabel submissions (idempoten)
                cur.execute(
                    "INSERT INTO submissions (student_id, exam_id, answers, status) "
                    "VALUES (%s, %s, %s, %s) "
                    "ON CONFLICT (student_id, exam_id) "
                    "DO UPDATE SET answers = EXCLUDED.answers, status = %s, received_at = now()",
                    (sid, eid, Json(answers), "diterima", "diterima"),
                )

                # 2. Baca kunci jawaban dari Redis / fallback PostgreSQL & hitung skor
                kunci = get_answer_keys(eid, cur)
                benar = sum(1 for no, j in kunci.items() if answers.get(f"soal_{no}") == j)
                skor = round(100.0 * benar / max(len(kunci), 1), 2)

                # 3. Simpan hasil nilai (UPSERT) & tandai submission + progress selesai
                cur.execute(
                    "INSERT INTO results (student_id, exam_id, score) "
                    "VALUES (%s, %s, %s) "
                    "ON CONFLICT (student_id, exam_id) "
                    "DO UPDATE SET score = EXCLUDED.score, graded_at = now()",
                    (sid, eid, skor),
                )
                cur.execute(
                    "UPDATE submissions SET status = %s WHERE student_id = %s AND exam_id = %s",
                    ("selesai", sid, eid),
                )
                cur.execute(
                    "UPDATE progress SET status = %s, updated_at = now() "
                    "WHERE student_id = %s AND exam_id = %s",
                    ("selesai", sid, eid),
                )
        except Exception:
            _reset_conn()
            raise

        return {"student_id": sid, "exam_id": eid, "score": skor}
    except Exception as exc:
        logger.error("Tugas nilai_jawaban gagal, reject & requeue ke Quorum DLQ limit: %s", exc)
        raise Reject(exc, requeue=True)
