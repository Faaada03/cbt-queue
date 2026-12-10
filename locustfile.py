import os
import random
from locust import FastHttpUser, between, task

GATEWAYS = ["http://localhost:8000", "http://localhost:8001"]
PASSWORD = os.environ.get("DEMO_PASSWORD", "cbt123")
FULL_FLOW = os.environ.get("CBT_FULL_FLOW", "0") == "1"


class SiswaCBT(FastHttpUser):
    wait_time = between(25, 40)  # ~100-200 RPS pada 1.000 VU
    connection_timeout = 10.0
    network_timeout = 15.0

    def on_start(self):
        self.gw = random.choice(GATEWAYS)
        self.sid = f"MHS-{random.randint(1, 10**8)}"
        self.headers = {}
        with self.client.post(
            f"{self.gw}/login",
            json={"student_id": self.sid, "password": PASSWORD},
            name="/login",
            catch_response=True,
        ) as resp:
            if resp.status_code == 200:
                self.headers = {"Authorization": "Bearer " + resp.json()["token"]}
                resp.success()
            else:
                resp.failure(f"Login gagal: HTTP {resp.status_code}")

    @task
    def submit_jawaban(self):
        if not self.headers:
            return

        answers = {
            "soal_1": "A",
            "soal_2": "B",
            "soal_3": "C",
            "soal_4": "D",
            "soal_5": "A",
        }

        if FULL_FLOW:
            with self.client.get(
                f"{self.gw}/soal?exam_id=UJIAN-01",
                headers=self.headers,
                name="/soal",
                catch_response=True,
            ) as resp:
                if resp.status_code == 200:
                    resp.success()
                else:
                    resp.failure(f"Soal gagal: HTTP {resp.status_code}")

            with self.client.post(
                f"{self.gw}/answer",
                headers=self.headers,
                json={"exam_id": "UJIAN-01", "answers": answers},
                name="/answer",
                catch_response=True,
            ) as resp:
                if resp.status_code == 200:
                    resp.success()
                else:
                    resp.failure(f"Answer gagal: HTTP {resp.status_code}")

            with self.client.get(
                f"{self.gw}/progress?exam_id=UJIAN-01",
                headers=self.headers,
                name="/progress",
                catch_response=True,
            ) as resp:
                if resp.status_code == 200:
                    resp.success()
                else:
                    resp.failure(f"Progress gagal: HTTP {resp.status_code}")

        with self.client.post(
            f"{self.gw}/submit",
            headers=self.headers,
            json={"exam_id": "UJIAN-01", "answers": answers},
            name="/submit",
            catch_response=True,
        ) as resp:
            if resp.status_code == 202:
                resp.success()
            else:
                resp.failure(f"Submit gagal: HTTP {resp.status_code}")
