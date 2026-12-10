CREATE EXTENSION IF NOT EXISTS citus;

-- Skema Database CBT-Queue (Pertanyaan, Kunci Jawaban, Progres, Submissions, Results)
-- Serta trigger NOTIFY untuk Event-Driven Cache Invalidation dan Least-Privilege Roles.

CREATE TABLE IF NOT EXISTS questions (
  exam_id TEXT NOT NULL,
  soal_no INT NOT NULL,
  pertanyaan TEXT NOT NULL,
  opsi JSONB NOT NULL,
  updated_at TIMESTAMPTZ DEFAULT now(),
  PRIMARY KEY (exam_id, soal_no)
);

CREATE TABLE IF NOT EXISTS answer_keys (
  exam_id TEXT NOT NULL,
  soal_no INT NOT NULL,
  jawaban TEXT NOT NULL,
  updated_at TIMESTAMPTZ DEFAULT now(),
  PRIMARY KEY (exam_id, soal_no)
);

CREATE TABLE IF NOT EXISTS progress (
  student_id TEXT NOT NULL,
  exam_id TEXT NOT NULL,
  answers JSONB NOT NULL,
  status TEXT NOT NULL DEFAULT 'draft',
  updated_at TIMESTAMPTZ DEFAULT now(),
  PRIMARY KEY (student_id, exam_id)
);

CREATE TABLE IF NOT EXISTS submissions (
  student_id TEXT NOT NULL,
  exam_id TEXT NOT NULL,
  answers JSONB NOT NULL,
  status TEXT NOT NULL DEFAULT 'diterima',
  received_at TIMESTAMPTZ DEFAULT now(),
  PRIMARY KEY (student_id, exam_id)
);

CREATE TABLE IF NOT EXISTS results (
  student_id TEXT NOT NULL,
  exam_id TEXT NOT NULL,
  score NUMERIC(5,2),
  graded_at TIMESTAMPTZ DEFAULT now(),
  PRIMARY KEY (student_id, exam_id)
);

-- Indeks bantu untuk pemantauan status per ujian
CREATE INDEX IF NOT EXISTS idx_progress_exam_status ON progress (exam_id, status);
CREATE INDEX IF NOT EXISTS idx_submissions_exam_status ON submissions (exam_id, status);

-- Seed data soal & kunci jawaban untuk UJIAN-01
INSERT INTO questions (exam_id, soal_no, pertanyaan, opsi) VALUES
  ('UJIAN-01', 1, 'Protokol apa yang digunakan RabbitMQ untuk menjamin konsensus antar node pada Quorum Queue?', '{"A": "Raft", "B": "Paxos", "C": "Gossip", "D": "Two-Phase Commit"}'::jsonb),
  ('UJIAN-01', 2, 'Mode PgBouncer manakah yang paling optimal untuk memadatkan ribuan koneksi stateless HTTP API?', '{"A": "Session", "B": "Transaction", "C": "Statement", "D": "Direct"}'::jsonb),
  ('UJIAN-01', 3, 'Kode status HTTP apa yang dikembalikan endpoint /submit pada arsitektur Pure Async CBT-Queue?', '{"A": "200 OK", "B": "201 Created", "C": "202 Accepted", "D": "204 No Content"}'::jsonb),
  ('UJIAN-01', 4, 'Konfigurasi Celery manakah yang memastikan pesan hanya di-acknowledge setelah penilaian selesai ditulis ke DB?', '{"A": "acks_early", "B": "auto_ack", "C": "prefetch_all", "D": "task_acks_late"}'::jsonb),
  ('UJIAN-01', 5, 'Mekanisme apa yang mengarantina pesan poison pill setelah melewati x-delivery-limit di RabbitMQ?', '{"A": "Dead Letter Queue (DLQ)", "B": "Round-Robin DNS", "C": "Write-Ahead Log", "D": "VRRP Floating VIP"}'::jsonb)
ON CONFLICT (exam_id, soal_no) DO NOTHING;

INSERT INTO answer_keys (exam_id, soal_no, jawaban) VALUES
  ('UJIAN-01', 1, 'A'),
  ('UJIAN-01', 2, 'B'),
  ('UJIAN-01', 3, 'C'),
  ('UJIAN-01', 4, 'D'),
  ('UJIAN-01', 5, 'A')
ON CONFLICT (exam_id, soal_no) DO NOTHING;

-- Trigger NOTIFY untuk Event-Driven Cache Invalidation di Redis
CREATE OR REPLACE FUNCTION notify_cache_invalidation()
RETURNS TRIGGER AS $$
BEGIN
  PERFORM pg_notify(
    'cache_invalidate',
    TG_TABLE_NAME || ':' || COALESCE(NEW.exam_id, OLD.exam_id)
  );
  RETURN COALESCE(NEW, OLD);
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS trg_questions_cache_invalidate ON questions;
CREATE TRIGGER trg_questions_cache_invalidate
AFTER INSERT OR UPDATE OR DELETE ON questions
FOR EACH ROW EXECUTE FUNCTION notify_cache_invalidation();

DROP TRIGGER IF EXISTS trg_answer_keys_cache_invalidate ON answer_keys;
CREATE TRIGGER trg_answer_keys_cache_invalidate
AFTER INSERT OR UPDATE OR DELETE ON answer_keys
FOR EACH ROW EXECUTE FUNCTION notify_cache_invalidation();

-- Least-Privilege Roles: pisahkan hak akses API (role_api) vs Worker (role_worker)
DO $$
BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'role_api') THEN
    CREATE ROLE role_api LOGIN PASSWORD 'cbt_api_changeme';
  END IF;
  IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'role_worker') THEN
    CREATE ROLE role_worker LOGIN PASSWORD 'cbt_worker_changeme';
  END IF;
END
$$;

REVOKE ALL ON ALL TABLES IN SCHEMA public FROM PUBLIC;

GRANT CONNECT ON DATABASE cbt TO role_api, role_worker;
GRANT USAGE ON SCHEMA public TO role_api, role_worker;

-- role_api: baca soal & status, simpan draft progress; TIDAK boleh baca answer_keys atau menulis submissions/results
GRANT SELECT ON questions TO role_api;
GRANT SELECT, INSERT, UPDATE ON progress TO role_api;
GRANT SELECT ON submissions, results TO role_api;

-- role_worker: baca answer_keys, upsert submissions & results, perbarui status progress; TIDAK boleh DELETE/TRUNCATE
GRANT SELECT ON answer_keys TO role_worker;
GRANT SELECT, INSERT, UPDATE ON submissions, results TO role_worker;
GRANT SELECT, UPDATE ON progress TO role_worker;

-- Citus memakai student_id sebagai kunci pengguna (user_id) yang ada di aplikasi.
SELECT citus_set_coordinator_host('citus_coordinator', 5432);
SELECT citus_add_node('pg_shard_1', 5432);
SELECT citus_add_node('pg_shard_2', 5432);
SELECT create_distributed_table('progress', 'student_id', if_not_exists => true);
SELECT create_distributed_table('submissions', 'student_id', if_not_exists => true);
SELECT create_distributed_table('results', 'student_id', if_not_exists => true);
