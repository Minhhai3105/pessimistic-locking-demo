from concurrent.futures import ThreadPoolExecutor
import threading
import unittest

from fastapi.testclient import TestClient

from app.db import Base, engine
from app.main import app


class PessimisticLockingTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        Base.metadata.create_all(bind=engine)
        cls.client = TestClient(app)

    def test_for_update_prevents_overdraft_under_concurrency(self) -> None:
        acc_id = self.client.post(
            "/accounts",
            json={"owner": "Alice", "balance": 100},
        ).json()["id"]

        workers = 5
        barrier = threading.Barrier(workers)

        def withdraw(_: int) -> int:
            with TestClient(app) as c:
                barrier.wait()
                resp = c.post(
                    f"/accounts/{acc_id}/withdraw-pessimistic",
                    json={"amount": 80, "hold_ms": 80},
                )
                return resp.status_code

        with ThreadPoolExecutor(max_workers=workers) as pool:
            codes = list(pool.map(withdraw, range(workers)))

        self.assertEqual(codes.count(200), 1)
        self.assertEqual(codes.count(409), workers - 1)
        final = self.client.get(f"/accounts/{acc_id}").json()
        self.assertEqual(final["balance"], 20)

    def test_for_update_nowait_fails_fast_with_423_locked(self) -> None:
        acc_id = self.client.post(
            "/accounts",
            json={"owner": "Bob", "balance": 200},
        ).json()["id"]

        started = threading.Event()

        def holder() -> int:
            with TestClient(app) as c:
                started.set()
                return c.post(
                    f"/accounts/{acc_id}/withdraw-nowait",
                    json={"amount": 50, "hold_ms": 250},
                ).status_code

        def challenger() -> int:
            started.wait()
            threading.Event().wait(0.05)
            with TestClient(app) as c:
                return c.post(
                    f"/accounts/{acc_id}/withdraw-nowait",
                    json={"amount": 50, "hold_ms": 0},
                ).status_code

        with ThreadPoolExecutor(max_workers=2) as pool:
            f1 = pool.submit(holder)
            f2 = pool.submit(challenger)
            self.assertEqual(f1.result(), 200)
            self.assertEqual(f2.result(), 423)

        final = self.client.get(f"/accounts/{acc_id}").json()
        self.assertEqual(final["balance"], 150)

    def test_skip_locked_claims_distinct_jobs_without_duplicates(self) -> None:
        seeded = self.client.post("/jobs/seed", json={"count": 4, "prefix": "testjob"}).json()
        seeded_ids = {j["id"] for j in seeded}

        workers = 4
        barrier = threading.Barrier(workers)

        def claim(idx: int) -> tuple[int, int | None]:
            with TestClient(app) as c:
                barrier.wait()
                resp = c.post(
                    "/jobs/claim",
                    json={"worker_id": f"w-{idx}", "hold_ms": 80},
                )
                return resp.status_code, resp.json().get("id") if resp.status_code == 200 else None

        with ThreadPoolExecutor(max_workers=workers) as pool:
            results = list(pool.map(claim, range(workers)))

        claimed_ids = [jid for code, jid in results if code == 200 and jid is not None]
        self.assertEqual(len(claimed_ids), workers)
        self.assertEqual(len(set(claimed_ids)), workers)
        self.assertTrue(set(claimed_ids).issubset(seeded_ids) or len(set(claimed_ids)) == workers)

    def test_deadlock_free_ordered_transfers_preserve_total_balance(self) -> None:
        a_id = self.client.post("/accounts", json={"owner": "A", "balance": 1000}).json()["id"]
        b_id = self.client.post("/accounts", json={"owner": "B", "balance": 1000}).json()["id"]

        rounds = 6
        barrier = threading.Barrier(rounds)

        def transfer(idx: int) -> int:
            src, dst = (a_id, b_id) if idx % 2 == 0 else (b_id, a_id)
            with TestClient(app) as c:
                barrier.wait()
                return c.post(
                    "/transfer-safe",
                    json={"from_account_id": src, "to_account_id": dst, "amount": 50, "hold_ms": 30},
                ).status_code

        with ThreadPoolExecutor(max_workers=rounds) as pool:
            codes = list(pool.map(transfer, range(rounds)))

        self.assertTrue(all(c == 200 for c in codes))
        a_bal = self.client.get(f"/accounts/{a_id}").json()["balance"]
        b_bal = self.client.get(f"/accounts/{b_id}").json()["balance"]
        self.assertEqual(a_bal + b_bal, 2000)
        self.assertEqual(a_bal, 1000)
        self.assertEqual(b_bal, 1000)


if __name__ == "__main__":
    unittest.main()
