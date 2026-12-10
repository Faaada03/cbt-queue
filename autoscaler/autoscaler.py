import logging
import os
import threading
import time

import docker
import requests
import psycopg2

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
log = logging.getLogger("autoscaler")
client = docker.from_env()
PROJECT = os.getenv("COMPOSE_PROJECT_NAME", "cbt-queue")
RMQ_AUTH = (os.getenv("RMQ_USER", "cbt"), os.getenv("RMQ_PASS", ""))
PG_PASSWORD = os.getenv("PG_PASSWORD", "")


def service_containers(service):
    by_id = {}
    filters = (
        {"label": f"com.docker.compose.project={PROJECT}"},
        {"label": f"com.cbt.autoscaler.project={PROJECT}"},
    )
    for container_filter in filters:
        for container in client.containers.list(filters=container_filter):
            labels = container.labels or {}
            if labels.get("com.docker.compose.service") == service or labels.get("com.cbt.autoscaler.service") == service:
                by_id[container.id] = container
    return list(by_id.values())


def scale(service, desired):
    current = service_containers(service)
    while len(current) > desired:
        # Remove autoscaler clones before the Compose-managed base replicas.
        current.sort(key=lambda c: ("com.cbt.autoscaler.service" not in (c.labels or {}), c.attrs.get("Created", "")), reverse=False)
        container = current.pop(0)
        log.info("[SCALE-DOWN] %s %s -> %s", service, container.name, desired)
        container.remove(force=True)
    while len(current) < desired:
        templates = [c for c in current if (c.labels or {}).get("com.docker.compose.service") == service]
        if not templates:
            templates = current
        source = next((c for c in templates if any(n not in ("bridge", "host", "none") for n in c.attrs["NetworkSettings"]["Networks"])), None)
        if source is None:
            raise RuntimeError(f"Tidak ada container template {service} pada jaringan Compose")
        source.reload()
        cfg = source.attrs["Config"]
        host = source.attrs["HostConfig"]
        networks = source.attrs["NetworkSettings"]["Networks"]
        project_network = next((n for name, n in networks.items() if name not in ("bridge", "host", "none")), None)
        if project_network is None:
            raise RuntimeError(f"Jaringan Compose untuk {service} tidak ditemukan")
        name = f"{PROJECT}-{service}-auto-{int(time.time())}-{len(current)}"
        hc = client.api.create_host_config(
            cpu_quota=host.get("CpuQuota") or None,
            cpu_period=host.get("CpuPeriod") or None,
            mem_limit=host.get("Memory") or None,
            restart_policy={"Name": "unless-stopped"},
        )
        labels = {k: v for k, v in (cfg.get("Labels") or {}).items() if not k.startswith("com.docker.compose.")}
        labels.update({"com.cbt.autoscaler.project": PROJECT, "com.cbt.autoscaler.service": service})
        created = client.api.create_container(
            cfg["Image"], name=name, command=cfg.get("Cmd"), entrypoint=cfg.get("Entrypoint"),
            environment=cfg.get("Env"), labels=labels, host_config=hc,
        )
        try:
            aliases = [service] if service == "api" else None
            client.networks.get(project_network["NetworkID"]).connect(created["Id"], aliases=aliases)
            client.api.start(created["Id"])
        except Exception:
            client.api.remove_container(created["Id"], force=True)
            raise
        log.info("[SCALE-UP] %s -> %s replicas", service, len(current) + 1)
        current.append(client.containers.get(created["Id"]))


def safe_scale(service, desired):
    try:
        scale(service, desired)
    except Exception as exc:
        log.error("[SCALE-ERROR] %s to %s replicas: %s", service, desired, exc)


def cpu_percent(container):
    stats = container.stats(stream=False)
    cpu = stats["cpu_stats"]["cpu_usage"]["total_usage"] - stats["precpu_stats"]["cpu_usage"]["total_usage"]
    system = stats["cpu_stats"].get("system_cpu_usage", 0) - stats["precpu_stats"].get("system_cpu_usage", 0)
    online_cpus = stats["cpu_stats"].get("online_cpus", 1)
    cores = online_cpus if isinstance(online_cpus, int) else (len(online_cpus) or 1)
    host = container.attrs.get("HostConfig", {})
    quota = host.get("CpuQuota") or 0
    period = host.get("CpuPeriod") or 100000
    allowed_cores = quota / period if quota > 0 else cores
    return cpu / system * cores / allowed_cores * 100 if system > 0 else 0


def run():
    worker_idle_since = api_idle_since = None
    while True:
        now = time.monotonic()
        workers = service_containers("celery_worker")
        apis = service_containers("api")
        try:
            queue = requests.get("http://rmq1:15672/api/queues/%2F/celery", auth=RMQ_AUTH, timeout=3)
            ready = int(queue.json().get("messages_ready", 0)) if queue.ok else 0
        except (requests.RequestException, ValueError):
            ready = 0
        if ready > 50 and len(workers) < 6:
            safe_scale("celery_worker", min(6, len(workers) + 2)); worker_idle_since = None
        elif ready == 0 and len(workers) > 2:
            worker_idle_since = worker_idle_since or now
            if now - worker_idle_since >= 30:
                safe_scale("celery_worker", max(2, len(workers) - 1)); worker_idle_since = now
        else:
            worker_idle_since = None
        try:
            avg_cpu = sum(cpu_percent(c) for c in apis) / len(apis) if apis else 0
        except (docker.errors.DockerException, KeyError, ZeroDivisionError):
            avg_cpu = 0
        if avg_cpu > 65 and len(apis) < 5:
            safe_scale("api", len(apis) + 1); api_idle_since = None
        elif avg_cpu < 20 and len(apis) > 2:
            api_idle_since = api_idle_since or now
            if now - api_idle_since >= 30:
                safe_scale("api", len(apis) - 1); api_idle_since = now
        else:
            api_idle_since = None
        time.sleep(10)


if __name__ == "__main__":
    threading.Thread(target=lambda: __import__("shard_manager").run(), daemon=True).start()
    run()
