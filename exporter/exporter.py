import logging
import os
import time
from concurrent.futures import ThreadPoolExecutor

import docker
from prometheus_client import Gauge, start_http_server

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger("cbt.docker_exporter")

EXPORTER_PORT = int(os.environ.get("EXPORTER_PORT", "9104"))
POLL_INTERVAL_SECONDS = float(os.environ.get("POLL_INTERVAL_SECONDS", "5"))

LABELS = ["container", "service"]

CPU_PERCENT = Gauge(
    "docker_container_cpu_percent",
    "CPU usage percentage per Docker container",
    LABELS,
)
MEM_USAGE_BYTES = Gauge(
    "docker_container_memory_usage_bytes",
    "Memory usage (excluding page cache) in bytes per Docker container",
    LABELS,
)
MEM_LIMIT_BYTES = Gauge(
    "docker_container_memory_limit_bytes",
    "Memory limit in bytes per Docker container",
    LABELS,
)
MEM_PERCENT = Gauge(
    "docker_container_memory_percent",
    "Memory usage percentage relative to container limit",
    LABELS,
)
NET_RX_BYTES = Gauge(
    "docker_container_network_rx_bytes",
    "Total network bytes received per Docker container",
    LABELS,
)
NET_TX_BYTES = Gauge(
    "docker_container_network_tx_bytes",
    "Total network bytes transmitted per Docker container",
    LABELS,
)
CONTAINER_RUNNING = Gauge(
    "docker_container_running",
    "1 if container is running, 0 otherwise",
    LABELS,
)

ALL_GAUGES = (
    CPU_PERCENT,
    MEM_USAGE_BYTES,
    MEM_LIMIT_BYTES,
    MEM_PERCENT,
    NET_RX_BYTES,
    NET_TX_BYTES,
    CONTAINER_RUNNING,
)


def calc_cpu_percent(stats: dict) -> float:
    """Hitung persentase pemakaian CPU dari statistik cgroup Docker."""
    cpu_stats = stats.get("cpu_stats") or {}
    precpu_stats = stats.get("precpu_stats") or {}

    cpu_usage = cpu_stats.get("cpu_usage") or {}
    precpu_usage = precpu_stats.get("cpu_usage") or {}

    cpu_delta = (cpu_usage.get("total_usage") or 0) - (precpu_usage.get("total_usage") or 0)
    system_delta = (cpu_stats.get("system_cpu_usage") or 0) - (
        precpu_stats.get("system_cpu_usage") or 0
    )

    online_cpus = (
        cpu_stats.get("online_cpus")
        or len(cpu_usage.get("percpu_usage") or [])
        or 1
    )

    if system_delta > 0 and cpu_delta > 0:
        return round((cpu_delta / system_delta) * online_cpus * 100.0, 4)
    return 0.0


def calc_memory_usage(stats: dict) -> tuple[int, int, float]:
    """Hitung pemakaian memori aktual (cgroup v2 inactive_file / v1 cache), limit, dan persen."""
    mem_stats = stats.get("memory_stats") or {}
    raw_usage = int(mem_stats.get("usage") or 0)
    limit = int(mem_stats.get("limit") or 0)

    inner = mem_stats.get("stats") or {}
    if "inactive_file" in inner:
        cache = int(inner.get("inactive_file") or 0)
    elif "cache" in inner:
        cache = int(inner.get("cache") or 0)
    else:
        cache = int(inner.get("total_inactive_file") or 0)

    usage = max(raw_usage - cache, 0)
    mem_pct = round((usage / limit) * 100.0, 4) if limit > 0 else 0.0
    return usage, limit, mem_pct


def calc_network_bytes(stats: dict) -> tuple[int, int]:
    """Jumlahkan byte RX & TX pada seluruh antarmuka jaringan kontainer."""
    networks = stats.get("networks") or {}
    rx_total = sum(int(iface.get("rx_bytes") or 0) for iface in networks.values())
    tx_total = sum(int(iface.get("tx_bytes") or 0) for iface in networks.values())
    return rx_total, tx_total


def _fetch_container_metrics(container) -> tuple[str, str, dict] | None:
    try:
        name = container.name
        service = (container.labels or {}).get("com.docker.compose.service") or name
        stats = container.stats(stream=False)
        return name, service, stats
    except Exception as exc:
        logger.debug("Gagal membaca stats kontainer %s: %s", getattr(container, "name", "?"), exc)
        return None


def collect_once(
    client: docker.DockerClient,
    executor: ThreadPoolExecutor,
    previous_labels: set[tuple[str, str]],
) -> set[tuple[str, str]]:
    """Kumpulkan metrik seluruh kontainer aktif secara paralel dan bersihkan label usang."""
    containers = client.containers.list()
    current_labels: set[tuple[str, str]] = set()

    for result in executor.map(_fetch_container_metrics, containers):
        if result is None:
            continue
        name, service, stats = result
        label_key = (name, service)
        current_labels.add(label_key)

        cpu_pct = calc_cpu_percent(stats)
        mem_usage, mem_limit, mem_pct = calc_memory_usage(stats)
        rx_bytes, tx_bytes = calc_network_bytes(stats)

        CPU_PERCENT.labels(name, service).set(cpu_pct)
        MEM_USAGE_BYTES.labels(name, service).set(mem_usage)
        MEM_LIMIT_BYTES.labels(name, service).set(mem_limit)
        MEM_PERCENT.labels(name, service).set(mem_pct)
        NET_RX_BYTES.labels(name, service).set(rx_bytes)
        NET_TX_BYTES.labels(name, service).set(tx_bytes)
        CONTAINER_RUNNING.labels(name, service).set(1)

    for stale in previous_labels - current_labels:
        for gauge in ALL_GAUGES:
            try:
                gauge.remove(*stale)
            except KeyError:
                pass

    return current_labels


def main() -> None:
    start_http_server(EXPORTER_PORT)
    logger.info("Docker Exporter berjalan pada port %d", EXPORTER_PORT)

    client: docker.DockerClient | None = None
    previous_labels: set[tuple[str, str]] = set()

    with ThreadPoolExecutor(max_workers=16) as executor:
        while True:
            t0 = time.monotonic()
            try:
                if client is None:
                    client = docker.from_env(timeout=10)
                previous_labels = collect_once(client, executor, previous_labels)
            except Exception as exc:
                logger.warning("Gagal polling Docker socket: %s", exc)
                if client is not None:
                    try:
                        client.close()
                    except Exception:
                        pass
                    client = None

            elapsed = time.monotonic() - t0
            sleep_for = max(0.5, POLL_INTERVAL_SECONDS - elapsed)
            time.sleep(sleep_for)


if __name__ == "__main__":
    main()
