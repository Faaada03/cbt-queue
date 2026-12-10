import os
import time
import uuid
from pathlib import Path

import docker
import psycopg2
import requests
import boto3
from botocore.exceptions import ClientError
from fastapi import FastAPI, HTTPException
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel

PROJECT = os.getenv("COMPOSE_PROJECT_NAME", "cbt-queue")
client = docker.from_env()
app = FastAPI(title="CBT Queue UAS Test Dashboard")
STATIC = Path(__file__).parent / "static"
dr_sessions = {}


def service_containers(service):
    found = {}
    for labels in ({"label": f"com.docker.compose.project={PROJECT}"},
                   {"label": f"com.cbt.autoscaler.project={PROJECT}"}):
        for c in client.containers.list(all=True, filters=labels):
            cl = c.labels or {}
            if cl.get("com.docker.compose.service") == service or cl.get("com.cbt.autoscaler.service") == service:
                found[c.id] = c
    return list(found.values())


def scale(service, desired):
    current = service_containers(service)
    if desired < 1 or desired > 8:
        raise HTTPException(400, "Jumlah replika harus 1 sampai 8")
    while len(current) > desired:
        clones = [c for c in current if (c.labels or {}).get("com.cbt.autoscaler.service") == service]
        victim = clones[0] if clones else current[-1]
        victim.remove(force=True)
        current.remove(victim)
    while len(current) < desired:
        source = next((c for c in current if (c.labels or {}).get("com.docker.compose.service") == service), None)
        if source is None:
            raise HTTPException(409, f"Tidak ada container asal {service} untuk membuat replika")
        source.reload()
        cfg, host = source.attrs["Config"], source.attrs["HostConfig"]
        networks = source.attrs["NetworkSettings"]["Networks"]
        network_name, network = next(((n, v) for n, v in networks.items() if n not in ("bridge", "host", "none")), (None, None))
        if not network:
            raise HTTPException(409, f"Container {service} tidak terhubung ke jaringan project")
        name = f"{PROJECT}-{service}-dashboard-{uuid.uuid4().hex[:8]}"
        hc = client.api.create_host_config(cpu_quota=host.get("CpuQuota") or None,
            cpu_period=host.get("CpuPeriod") or None, mem_limit=host.get("Memory") or None,
            restart_policy={"Name": "unless-stopped"})
        labels = {k: v for k, v in (cfg.get("Labels") or {}).items() if not k.startswith("com.docker.compose.")}
        labels.update({"com.cbt.autoscaler.project": PROJECT, "com.cbt.autoscaler.service": service})
        created = client.api.create_container(cfg["Image"], name=name, command=cfg.get("Cmd"),
            entrypoint=cfg.get("Entrypoint"), environment=cfg.get("Env"), labels=labels, host_config=hc)
        try:
            aliases = [service] if service == "api" else None
            client.networks.get(network["NetworkID"]).connect(created["Id"], aliases=aliases)
            client.api.start(created["Id"])
            current.append(client.containers.get(created["Id"]))
        except Exception:
            client.api.remove_container(created["Id"], force=True)
            raise
    return len(current)


def db_connection():
    try:
        return psycopg2.connect(host="citus_coordinator", dbname="cbt", user="cbt",
            password=os.environ["PG_PASSWORD"], connect_timeout=5)
    except Exception as exc:
        raise HTTPException(503, f"Koneksi Citus gagal: {exc}")


@app.get("/api/status")
def status():
    result = {}
    for svc in ("gateway1", "gateway2", "api", "celery_worker", "citus_coordinator", "pg_shard_1", "pg_shard_2", "pg_shard_3", "cdn", "minio"):
        cs = service_containers(svc)
        result[svc] = {"count": len(cs), "running": sum(c.status == "running" for c in cs),
                       "items": [{"name": c.name, "status": c.status} for c in cs]}
    try:
        with db_connection() as conn, conn.cursor() as cur:
            cur.execute("SELECT nodename, nodeport, isactive FROM pg_dist_node WHERE groupid > 0 ORDER BY nodename")
            result["shards"] = [{"name": r[0], "port": r[1], "active": r[2]} for r in cur.fetchall()]
            cur.execute("SELECT count(*) FROM submissions")
            result["submissions"] = cur.fetchone()[0]
    except HTTPException:
        result["shards"] = []
    return result


@app.post("/api/scale/{service}/{count}")
def scale_route(service: str, count: int):
    if service not in ("api", "celery_worker"):
        raise HTTPException(400, "Layanan tidak didukung")
    return {"service": service, "running": scale(service, count)}


class StatelessInput(BaseModel):
    student_id: str = "MHS-001"


@app.post("/api/tests/stateless")
def stateless(body: StatelessInput):
    scale("api", 2)
    url = os.getenv("TEST_GATEWAY", "http://gateway1")
    try:
        login = requests.post(url + "/login", json={"student_id": body.student_id,
            "password": os.environ["DEMO_PASSWORD"]}, timeout=15)
        login.raise_for_status()
        token = login.json().get("token") or login.json().get("access_token")
        scale("api", 5)
        stopped = service_containers("api")[:2]
        if len(stopped) < 2:
            raise HTTPException(409, "Dua replika API aktif tidak ditemukan")
        for c in stopped:
            c.stop(timeout=5)
        time.sleep(6)
        checks = []
        for _ in range(8):
            r = requests.get(url + "/progress", headers={"Authorization": f"Bearer {token}"}, timeout=10)
            checks.append({"http": r.status_code, "handler": r.headers.get("X-Handled-By")})
        for c in stopped:
            c.start()
        ok = all(c["http"] == 200 for c in checks)
        return {"ok": ok, "checks": checks, "message": "JWT tetap berlaku setelah dua API dihentikan" if ok else "Sebagian permintaan gagal; periksa hasil"}
    except Exception as exc:
        for c in locals().get("stopped", []):
            try: c.start()
            except Exception: pass
        raise HTTPException(502, f"Uji stateless gagal: {exc}")


@app.post("/api/tests/cdn")
def cdn_test():
    url = os.getenv("TEST_GATEWAY", "http://gateway1") + "/cdn/asset-test.txt"
    try:
        # Buat aset sintetis idempoten supaya CDN bisa diuji meski minio-init gagal.
        s3 = boto3.client("s3", endpoint_url="http://minio:9000", region_name="us-east-1",
            aws_access_key_id=os.environ["MINIO_ROOT_USER"],
            aws_secret_access_key=os.environ["MINIO_ROOT_PASSWORD"])
        try:
            s3.head_bucket(Bucket="cbt-assets")
        except ClientError:
            s3.create_bucket(Bucket="cbt-assets")
        s3.put_bucket_policy(Bucket="cbt-assets", Policy='{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":["*"]},"Action":["s3:GetObject"],"Resource":["arn:aws:s3:::cbt-assets/*"]}]}')
        s3.put_object(Bucket="cbt-assets", Key="asset-test.txt", Body=b"CBT CDN synthetic test asset\\n", ContentType="text/plain")
        first = requests.get(url, timeout=15)
        second = requests.get(url, timeout=15)
        return {"ok": first.status_code == 200 and second.status_code == 200,
            "first": {"status": first.status_code, "cache": first.headers.get("X-CDN-Cache") or first.headers.get("X-Edge-Cache")},
            "second": {"status": second.status_code, "cache": second.headers.get("X-CDN-Cache") or second.headers.get("X-Edge-Cache")}}
    except requests.RequestException as exc:
        raise HTTPException(502, f"CDN tidak dapat dijangkau: {exc}")


class BurstInput(BaseModel):
    count: int = 40


@app.post("/api/tests/autoscaling")
def autoscaling(body: BurstInput):
    if body.count < 1 or body.count > 1000:
        raise HTTPException(400, "Burst dibatasi 1–1000 submission")
    before = scale("celery_worker", 2)
    url = os.getenv("TEST_GATEWAY", "http://gateway1")
    sent = 0
    try:
        from concurrent.futures import ThreadPoolExecutor
        def send(i):
            sid = f"UAS-{uuid.uuid4().hex[:12]}-{i}"
            lr = requests.post(url + "/login", json={"student_id": sid, "password": os.environ["DEMO_PASSWORD"]}, timeout=20)
            lr.raise_for_status()
            token = lr.json().get("token") or lr.json().get("access_token")
            return requests.post(url + "/submit", json={"exam_id": "UJIAN-01", "answers": {"1": "A"}},
                headers={"Authorization": f"Bearer {token}"}, timeout=20).status_code
        with ThreadPoolExecutor(max_workers=min(body.count, 40)) as pool:
            codes = list(pool.map(send, range(body.count)))
        sent = sum(200 <= c < 300 for c in codes)
        peak = before
        for _ in range(15):
            peak = max(peak, len([c for c in service_containers("celery_worker") if c.status == "running"]))
            if peak > before:
                break
            time.sleep(2)
        time.sleep(32)
        after = len([c for c in service_containers("celery_worker") if c.status == "running"])
        return {"ok": sent == body.count and peak > before and after == 2,
            "baseline": before, "peak": peak, "after_cooldown": after, "accepted": sent, "requested": body.count}
    except Exception as exc:
        raise HTTPException(502, f"Uji autoscaling gagal setelah {sent} request diterima: {exc}")


@app.post("/api/tests/shards/{direction}")
def shard_test(direction: str):
    if direction not in ("up", "down"):
        raise HTTPException(400, "Pilih up atau down")
    try:
        with db_connection() as conn, conn.cursor() as cur:
            if direction == "up":
                if not any(c.status == "running" for c in service_containers("pg_shard_3")):
                    raise HTTPException(409, "Container pg_shard_3 belum berjalan")
                cur.execute("SELECT EXISTS (SELECT 1 FROM pg_dist_node WHERE nodename='pg_shard_3' AND nodeport=5432 AND isactive)")
                if cur.fetchone()[0]:
                    action = "Node pg_shard_3 sudah aktif"
                else:
                    cur.execute("SELECT citus_add_node('pg_shard_3', 5432)")
                    action = "Node pg_shard_3 ditambahkan"
            else:
                cur.execute("SELECT EXISTS (SELECT 1 FROM pg_dist_node WHERE nodename='pg_shard_3' AND nodeport=5432 AND isactive)")
                if cur.fetchone()[0]:
                    cur.execute("SELECT citus_drain_node('pg_shard_3', 5432)")
                    cur.execute("SELECT citus_remove_node('pg_shard_3', 5432)")
                    action = "Node pg_shard_3 dikosongkan dan dilepas"
                else:
                    action = "Node pg_shard_3 sudah tidak aktif"
        return {"ok": True, "action": action}
    except HTTPException: raise
    except Exception as exc: raise HTTPException(502, f"Operasi shard gagal: {exc}")


class DrStart(BaseModel):
    primary: str
    standby: str


@app.post("/api/tests/dr/start")
def dr_start(body: DrStart):
    primary, standby = body.primary.rstrip("/"), body.standby.rstrip("/")
    try:
        requests.get(primary + "/health", timeout=5).raise_for_status()
        requests.get(standby + "/health", timeout=5).raise_for_status()
        sid = "DR-" + uuid.uuid4().hex[:12]
        lr = requests.post(primary + "/login", json={"student_id": sid, "password": os.environ["DEMO_PASSWORD"]}, timeout=10)
        lr.raise_for_status()
        token = lr.json().get("token") or lr.json().get("access_token")
        save = requests.post(primary + "/answer", json={"exam_id": "UJIAN-01", "answers": {"DR_CHECK": sid}},
            headers={"Authorization": f"Bearer {token}"}, timeout=10)
        save.raise_for_status()
        dr_sessions[sid] = {"primary": primary, "standby": standby, "token": token, "created": time.time()}
        return {"id": sid, "ready_at": dr_sessions[sid]["created"] + 60, "message": "Data ditulis di PC1; tunggu replikasi 60 detik, matikan PC1, lalu verifikasi di PC2."}
    except Exception as exc: raise HTTPException(502, f"Tahap entri DR gagal: {exc}")


@app.post("/api/tests/dr/{session_id}/verify")
def dr_verify(session_id: str):
    s = dr_sessions.get(session_id)
    if not s: raise HTTPException(404, "Sesi DR tidak ditemukan pada dashboard ini")
    if time.time() - s["created"] < 60: raise HTTPException(409, "Tunggu sampai 60 detik selesai")
    try:
        try:
            primary_health = requests.get(s["primary"] + "/health", timeout=3)
        except requests.RequestException:
            primary_health = None
        if primary_health is not None:
            raise HTTPException(409, "PC1 masih merespons; matikan PC1 sebelum verifikasi failover")
        r = requests.get(s["standby"] + "/progress?exam_id=UJIAN-01", headers={"Authorization": f"Bearer {s['token']}"}, timeout=15)
        r.raise_for_status()
        data = r.json()
        ok = data.get("answers", {}).get("DR_CHECK") == session_id
        return {"ok": ok, "data": data, "message": "Data ditemukan di PC2" if ok else "Data belum ditemukan di PC2"}
    except HTTPException: raise
    except Exception as exc: raise HTTPException(502, f"Verifikasi PC2 gagal: {exc}")


@app.get("/")
def index():
    return FileResponse(STATIC / "index.html")


@app.get("/styles.css")
def styles():
    return FileResponse(STATIC / "styles.css", media_type="text/css")


@app.get("/app.js")
def javascript():
    return FileResponse(STATIC / "app.js", media_type="application/javascript")


app.mount("/static", StaticFiles(directory=STATIC), name="static")
