# CBT-Queue: Arsitektur Sistem Ujian Berbasis Komputer (CBT) High-Availability & Scalable

Repositori ini berisi implementasi prototipe dan blueprint produksi untuk sistem **Computer-Based Test (CBT)** yang dirancang menangani hingga **5.000 pengguna bersamaan (*Concurrent Users / VU*)** dengan jaminan **Zero Data Loss**, latensi respons rendah, serta ketahanan terhadap kegagalan node (*High Availability*).

---

## 1. Ringkasan Arsitektur (Target Produksi vs Prototipe Lokal)

Arsitektur ini memisahkan antara **Arsitektur Target Produksi** (disebar di beberapa VM/host fisik dengan isolasi penuh) dan **Prototipe Inti Lokal** (`docker-compose.yml`) yang dijalankan di laptop (16 GB RAM) untuk memvalidasi jalur kritis antrean, *connection pooling*, *load balancing*, dan *disaster recovery*.

### Poin Revisi & Peningkatan Arsitektur
1. **Satu Pintu Melalui Nginx (Edge Gateway):** Seluruh trafik siswa—termasuk tampilan HTML dan aset statis—wajib melalui `Edge-1`/`Edge-2` (**Nginx + ModSecurity WAF + Keepalived VRRP Floating VIP**), tidak boleh langsung ke CDN. Nginx dilengkapi **Proxy Cache + kompresi Brotli/Gzip** agar tidak menjadi *bottleneck*.
2. **Persistensi `/progress` di PostgreSQL:** Endpoint `/answer` dan `/progress` dipindahkan dari Redis ke PostgreSQL agar progres ujian siswa tetap persisten (*durable*) meskipun RAM/Redis mengalami *restart*.
3. **Pemisahan `DB Router` dan `PgBouncer` (Zero SPOF):**
   * **DB Router Pool (2-Node HAProxy + Patroni-aware):** Menangani *Shard Routing* (User 1–2.500 ke Shard 1, User 2.501–5.000 ke Shard 2), *Read/Write Split*, *auto-failover*, serta **Read-Your-Own-Writes (RYOW)**.
   * **PgBouncer Pool (2-Node HA, mode `transaction`):** Memadatkan hingga 5.000 koneksi klien menjadi maksimal **$\le 40$ koneksi per node** (gabungan maksimal **$\le 80$ koneksi per shard**), menjaga agar batas `max_connections = 100` di PostgreSQL tidak pernah terlampaui.
4. **PostgreSQL 2 Shard (4 Node DB) + 3-Node Witness (`Patroni + etcd`):** Sharding adalah partisi data (boleh genap), sedangkan kebutuhan kuorum ganjil untuk mencegah *split-brain* dipenuhi oleh klaster ringan **3-node etcd witness**.
5. **Efisiensi Memori Berbasis Profil Beban:**
   * **RabbitMQ (512 MB/node, 3 Node Quorum):** Bersifat *stateful* di atas Erlang VM (BEAM) yang membutuhkan RAM untuk *buffer* pesan dan konsensus Raft.
   * **Celery Worker (256 MB/node, Scale 2 $\rightarrow$ 6):** Bersifat *stateless* (`concurrency=1`, `prefetch=1`), pemakaian aktual hanya ~50 MB/node.
6. **Karantina *Poison Pill* dengan DLQ:** Quorum Queue menggunakan `x-delivery-limit = 3` dan mengarahkan pesan korup ke **DLQ (Dead Letter Queue)** agar tidak memicu *infinite loop*.
7. **Isolasi Fisik Keamanan & Backup:** **Honeypot** ditempatkan di DMZ/VLAN terpisah, dan **Backup Server (Off-site DR)** menerima *continuous WAL archiving* (`pgBackRest`/`WAL-G`) serta *snapshot* media MinIO secara *push-only/immutable*.

---

## 2. Alokasi Resource Target Produksi (Aman & Efisien)

> **Catatan:** Angka di bawah adalah plafon maksimal (*Docker `limits`*), bukan memori yang langsung dikunci (*reserved*). Pada pengujian lokal, pemakaian RAM aktual seluruh klaster inti berkisar di **2,5–3,5 GB**.

| Komponen / Pool | Jumlah Node | Spesifikasi per Node | Total CPU | Total Memory |
| :--- | :---: | :---: | :---: | :---: |
| **Edge Gateway (Nginx + WAF + VIP + Proxy Cache)** | 2 | 0.35 CPU / 256 MB | 0.70 CPU | 512 MB |
| **Honeypot (DMZ Host/VLAN Terpisah)** | 1 | 0.10 CPU / 128 MB | 0.10 CPU | 128 MB |
| **CDN Edge Cache (HA)** | 2 | 0.15 CPU / 128 MB | 0.30 CPU | 256 MB |
| **Object Storage MinIO / S3 (Mirror HA)** | 2 | 0.20 CPU / 256 MB | 0.40 CPU | 512 MB |
| **API Pool (FastAPI Stateless)** | 3 | 0.25 CPU / 256 MB | 0.75 CPU | 768 MB |
| **Redis HA (Master + Replica)** | 2 | 0.15 CPU / 256 MB | 0.30 CPU | 512 MB |
| **DB Router Pool (HAProxy + Patroni)** | 2 | 0.10 CPU / 64 MB | 0.20 CPU | 128 MB |
| **PgBouncer Pool (Transaction Pooler)** | 2 | 0.10 CPU / 64 MB | 0.20 CPU | 128 MB |
| **PostgreSQL Sharded Cluster (2 Shard)** | 4 | 0.25 CPU / 512 MB | 1.00 CPU | 2.048 MB (2 GB) |
| **Patroni + etcd Quorum (Witness)** | 3 | 0.05 CPU / 64 MB | 0.15 CPU | 192 MB |
| **RabbitMQ Cluster (Quorum + DLQ)** | 3 | 0.25 CPU / 512 MB | 0.75 CPU | 1.536 MB (1,5 GB) |
| **Celery Worker Pool (Scale 2 $\rightarrow$ 6)** | 2 – 6 | 0.25 CPU / 256 MB | 0.50 – 1.50 CPU | 512 – 1.536 MB |
| **Backup Server (Off-site DR Host Terpisah)** | 1 | 0.20 CPU / 256 MB | 0.20 CPU | 256 MB |
| **Total Keseluruhan** | **29 – 33** | — | **5,55 – 6,55 CPU** | **7,31 – 8,31 GB** |

---

## 3. Alur Kerja Sistem (End-to-End)

1. **Langkah 1 (Masuk & Keamanan):** Siswa mengirim request HTTPS (`/login`, `/soal`, `/answer`, `/progress`, `/submit` + JWT) ke Floating VIP (`Edge-1`/`Edge-2`). Nginx melakukan *SSL Termination*, *rate limiting*, dan inspeksi WAF ModSecurity. Trafik anomali dibelokkan ke **Honeypot**.
2. **Langkah 0 (Aset Statis):** Permintaan HTML/JS/CSS/gambar soal dilayani dari **Nginx Proxy Cache**. Jika *cache miss*, Nginx menarik dari **CDN (2-Node HA) $\rightarrow$ MinIO (2-Node HA)**.
3. **Langkah 2 & 3 (L7 Load Balancing):** Request dinamis diteruskan oleh Nginx ke `API-1`, `API-2`, atau `API-3` memakai algoritma `least_conn` dan *passive health check*.
4. **Langkah 4a (Read-Only Cache):** `/login` dan `/soal` dibaca dari **Redis HA** (< 5 ms). Jika *cache miss*, baca dari Read Replica PostgreSQL. Perubahan soal/kunci di DB memicu *Event-Driven Cache Invalidation* + TTL.
5. **Langkah 4b (Transaksi Persisten):** `/answer` dan `/progress` dikirim ke **DB Router $\rightarrow$ PgBouncer $\rightarrow$ PostgreSQL** dengan *transaction timeout* (HTTP `408` jika lewat batas).
6. **Langkah 4c (Pure Async Submit):** `/submit` langsung diterbitkan ke **RabbitMQ Quorum Queue** (*publisher confirm*) dan API segera membalas **`202 Accepted`** (Langkah 6).
7. **Langkah 7 & 8a–8b (Penilaian Latar Belakang):** **Celery Worker** menarik pesan (`prefetch=1`, `acks_late=True`), membaca kunci jawaban dari Redis (`8b`), lalu melakukan `INSERT submissions` dan `UPSERT results` secara idempoten melalui DB Router $\rightarrow$ PgBouncer dengan `role_worker` (`8a`). Pesan gagal $> 3\times$ otomatis masuk ke **DLQ**.
8. **Langkah 9a & 9b (Backup Off-site):** PostgreSQL mengirim *continuous WAL archiving* (`9a`) dan MinIO mereplikasi *snapshot* media (`9b`) ke **Backup Server** di host fisik terpisah.

---

## 4. Mitigasi Kerentanan (*Failure Modes*)

| Kerentanan | Mitigasi pada Arsitektur |
| :--- | :--- |
| **Single Point of Failure (SPOF)** | Konsolidasi Edge (2-Node Nginx+WAF+VIP), 2-Node CDN, 2-Node MinIO, 2-Node DB Router, 2-Node PgBouncer, 3-Node RabbitMQ, 4-Node PostgreSQL + 3-Node etcd. |
| **Bottleneck Aset Statis di Nginx** | Mengaktifkan `proxy_cache` + kompresi Brotli/Gzip di Nginx sehingga aset statis dilayani dari memori lokal setelah permintaan pertama. |
| **Replication Lag (*Stale Read*)** | Mengaktifkan *Read-Your-Own-Writes (RYOW)* di DB Router + `synchronous_commit = on` untuk data progres kritis. |
| **Cache Staleness di Redis** | Penerapan TTL ketat dan *Event-Driven Cache Invalidation* saat kunci jawaban atau soal diperbarui. |
| **Poison Pill & Co-location** | Pembatasan `x-delivery-limit = 3` menuju **DLQ** pada RabbitMQ, serta isolasi fisik (DMZ terpisah untuk Honeypot & host terpisah untuk Backup Server). |

---

## 5. Struktur Repositori

```text
cbt-queue/
├── api/                         # Layanan FastAPI stateless (JWT, Redis cache, DB, RabbitMQ)
├── worker/                      # Celery Worker (Quorum Queue, DLQ, idempotent UPSERT)
├── nginx/                       # Konfigurasi Nginx (L7 LB least_conn, rate limit, proxy cache)
├── db/                          # Skema PostgreSQL (init.sql + least-privilege roles)
├── rabbitmq/                    # Konfigurasi klaster RabbitMQ + prometheus per-object metrics
├── exporter/                    # Custom Docker Exporter (CPU & RAM per kontainer untuk WSL2)
├── prometheus/                  # Konfigurasi scrape Prometheus (cadvisor, docker_exporter, rmq)
├── grafana/provisioning/        # Auto-provisioning Data Source & Dashboard CBT-Queue
├── deploy/production/           # Blueprint produksi (HAProxy, Patroni, Keepalived, WAL backup)
├── docs/                        # Hasil CSV load testing (100–5.000 VU, DR) & diagram arsitektur
├── loadtest/                    # Skrip pendukung pengujian beban & plotting grafik
├── docker-compose.yml           # Orkestrasi prototipe lokal
├── locustfile.py                # Skenario load test Locust (FastHttpUser)
└── rto_monitor.py               # Skrip pengujian Recovery Time Objective (RTO) / Disaster Recovery
```

---

## 6. Panduan Menjalankan Proyek Lokal

### Prasyarat
* Docker Desktop (Linux Containers / WSL2 aktif)
* Python 3.11+ dengan `locust` terpasang

### 1. Menyalakan Seluruh Layanan (dengan 6 Celery Worker)
```powershell
docker compose up -d --build --scale celery_worker=6
```
Pastikan seluruh kontainer berstatus `Up` / `healthy`:
```powershell
docker compose ps
```

### 2. Mengaktifkan Plugin Metrik RabbitMQ (jika belum aktif)
```powershell
docker compose exec rmq1 rabbitmq-plugins enable rabbitmq_prometheus
docker compose exec rmq2 rabbitmq-plugins enable rabbitmq_prometheus
docker compose exec rmq3 rabbitmq-plugins enable rabbitmq_prometheus
```

### 3. Akses Dashboard Monitoring & Layanan
* **Gateway 1 / 2 (Nginx):** `http://localhost:8000` dan `http://localhost:8001`
* **Grafana Dashboard:** `http://localhost:3000` *(default: `admin` / `admin`)*
* **Prometheus:** `http://localhost:9090`
* **RabbitMQ Management UI:** `http://localhost:15672`
* **Dashboard Uji UAS:** `http://localhost:8090` (dibangun otomatis bersama Compose)

Dashboard Uji UAS menyediakan tombol untuk lima skenario di atas. Uji CDN membuat aset sintetisnya sendiri. Uji stateless menghentikan dua replika API untuk sementara, uji autoscaling mengirim submission nyata ke antrean, dan uji shard mengubah konfigurasi Citus; jalankan pada stack uji. Untuk DR, buka dashboard dari PC2, masukkan alamat IP LAN gateway PC1 dan PC2, mulai entri di PC1, tunggu 60 detik, matikan PC1 secara manual, lalu verifikasi di PC2. Jangan tutup atau mulai ulang dashboard sebelum verifikasi karena sesi sementara disimpan di memorinya. Pada PC1, override DR memublikasikan Citus melalui port host `15432` (port container tetap `5432`) agar tidak bentrok dengan PostgreSQL lokal. Skrip sinkronisasi PC2 memerlukan PostgreSQL client tools (`pg_dump`) dan memakai port `15432` secara default.

---

## 7. Pengujian Beban (Locust) & Verifikasi Zero Data Loss

### Menjalankan Uji 5.000 VU di Windows (Mode Distributed 4 Worker)
Di Windows, satu proses Python dibatasi ~2.048 soket TCP. Gunakan mode *distributed* (1 Master + 4 Worker):

```powershell
# Mode Headless (simpan hasil ke CSV)
$locustPath = (Get-Command locust).Source
1..4 | ForEach-Object { Start-Process -FilePath $locustPath -ArgumentList "-f locustfile.py --worker" -WindowStyle Minimized }
locust -f locustfile.py --master --expect-workers 4 --headless -u 5000 -r 50 -t 3m --host http://localhost:8000 --csv docs/hasil_5000vu_6w
```

Untuk membuka **Locust Web UI** (`http://localhost:8089`), hapus flag `--headless` dan `--expect-workers 4`:
```powershell
$locustPath = (Get-Command locust).Source
1..4 | ForEach-Object { Start-Process -FilePath $locustPath -ArgumentList "-f locustfile.py --worker" -WindowStyle Minimized }
locust -f locustfile.py --master --host http://localhost:8000
```

Membersihkan worker Locust setelah selesai:
```powershell
Stop-Process -Name locust -Force -ErrorAction SilentlyContinue
```

### Verifikasi Antrean & Zero Data Loss
1. Pastikan sisa antrean RabbitMQ sudah habis dikuras ke `0`:
   ```powershell
   docker compose exec rmq1 rabbitmqctl list_queues name messages_ready messages_unacknowledged
   ```
2. Verifikasi jumlah jawaban diterima sama dengan jumlah dinilai di PostgreSQL:
   ```powershell
   docker compose exec postgres psql -U cbt -d cbt -c "SELECT (SELECT count(*) FROM submissions) AS diterima, (SELECT count(*) FROM results) AS dinilai;"
   ```

### Ringkasan Hasil Uji 5.000 VU (`docs/hasil_5000vu_6w_stats.csv`)
* **Total Request:** 25.387 request dalam 3 menit (throughput puncak **175,6 req/s**)
* **`POST /login`:** 5.000 request, **0 gagal (0,00% error)**, median **120 ms**
* **`POST /submit`:** 20.387 request, **91 gagal (0,45% error)**
* **Aggregate Error Rate:** **0,36%** (lolos batas SLA **< 1%**)

---

## 8. Daftar Checklist Revisi Kode (Panduan Implementasi)

- [x] Tambahkan folder `exporter/` (`Dockerfile`, `exporter.py`) dan daftarkan `docker_exporter:9104` di `docker-compose.yml` & `prometheus/prometheus.yml`.
- [x] Tambahkan auto-provisioning dashboard Grafana di `grafana/provisioning/dashboards/`.
- [x] Tambahkan `prometheus.return_per_object_metrics = true` di `rabbitmq/rabbitmq.conf`.
- [x] Tambahkan service `redis:7-alpine` (`0.15 CPU / 256M`) di `docker-compose.yml` dan sesuaikan `limits` semua kontainer.
- [x] Perbarui `nginx/nginx.conf`: tambahkan `limit_req_zone` (rate limit), `proxy_cache_path` + `gzip on`, `keepalive_timeout 5s`, dan `least_conn` + *passive health check*.
- [x] Perbarui `api/main.py` & `api/requirements.txt`: integrasi Redis untuk `/soal` (dengan TTL & *invalidation*), pindahkan `/answer` & `/progress` ke PostgreSQL dengan *transaction timeout* (`408`).
- [x] Perbarui `worker/tasks.py` & `worker/requirements.txt`: baca kunci dari Redis, konfigurasi Quorum Queue dengan `x-delivery-limit: 3` menuju `cbt_dlq`.
- [x] Perbarui `db/init.sql`: tambah tabel `progress`/`questions`/`answer_keys` dan pisahkan `role_api` vs `role_worker` (*least-privilege*).
- [x] Buat folder `deploy/production/` berisi templat konfigurasi produksi (`docker-compose.prod.yml`, `haproxy.cfg`, `patroni.yml`, `keepalived.conf`, `backup_wal.sh`).
