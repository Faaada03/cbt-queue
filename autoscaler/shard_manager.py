import logging
import os
import time

import psycopg2

log = logging.getLogger("shard_manager")


def run():
    while True:
        conn = None
        try:
            conn = psycopg2.connect(host="citus_coordinator", dbname="cbt", user="cbt", password=os.getenv("PG_PASSWORD", ""), connect_timeout=5)
            with conn, conn.cursor() as cur:
                cur.execute("SELECT count(*) FROM submissions")
                rows = cur.fetchone()[0]
                cur.execute("SELECT node_name FROM citus_get_active_worker_nodes()")
                active = {r[0] for r in cur.fetchall()}
                if rows > 1000 and "pg_shard_3" not in active:
                    cur.execute("SELECT citus_add_node('pg_shard_3', 5432)")
                    cur.execute("SELECT citus_rebalance_start()")
                    log.info("[SHARD-SCALE-UP] added pg_shard_3 at %s rows", rows)
                elif rows < 200 and "pg_shard_3" in active:
                    cur.execute("SELECT citus_drain_node('pg_shard_3', 5432)")
                    cur.execute("SELECT citus_remove_node('pg_shard_3', 5432)")
                    log.info("[SHARD-SCALE-DOWN] drained pg_shard_3 at %s rows", rows)
        except Exception as exc:
            log.warning("Shard manager retry: %s", exc)
        finally:
            if conn:
                conn.close()
        time.sleep(15)
