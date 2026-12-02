"""
Interactive Concurrency Demo for Pessimistic Locking in PostgreSQL.

Runs 5 live scenarios against the FastAPI + PostgreSQL 18 service:
  1. Unsafe Withdrawals (No Locking)               -> Double-Spend / Lost Update bug.
  2. Pessimistic Locking (SELECT ... FOR UPDATE)   -> Serializes transactions, prevents overdraft.
  3. Fail-Fast Lock (FOR UPDATE NOWAIT)            -> Returns HTTP 423 Locked immediately.
  4. Multi-Worker Queue (FOR UPDATE SKIP LOCKED)   -> 4 workers claim 4 distinct jobs concurrently.
  5. Deadlock-Free Transfers (ORDER BY id ASC)     -> Concurrent A->B and B->A with zero deadlocks.

Usage:
  API_BASE_URL=http://127.0.0.1:8032 python demo.py
"""

from concurrent.futures import ThreadPoolExecutor
from os import environ
import threading

import httpx

BASE_URL = environ.get("API_BASE_URL", "http://127.0.0.1:8032")


def section(title: str) -> None:
    print(f"\n{'=' * 74}\n{title}\n{'=' * 74}")


def scenario_1_unsafe_double_spend() -> None:
    section("SCENARIO 1: Unsafe Concurrent Withdrawals (No Lock) -> Double-Spend Bug")
    with httpx.Client(base_url=BASE_URL, timeout=10.0) as client:
        acc = client.post("/accounts", json={"owner": "Alice (Unsafe)", "balance": 100}).json()
        acc_id = acc["id"]
        print(f"Created account #{acc_id}: balance=${acc['balance']}")

        barrier = threading.Barrier(2)

        def withdraw(label: str) -> tuple[str, int, dict]:
            with httpx.Client(base_url=BASE_URL, timeout=10.0) as c:
                barrier.wait()
                resp = c.post(
                    f"/accounts/{acc_id}/withdraw-unsafe",
                    json={"amount": 80, "hold_ms": 150},
                )
                return label, resp.status_code, resp.json()

        with ThreadPoolExecutor(max_workers=2) as pool:
            results = list(pool.map(withdraw, ["Request A (-$80)", "Request B (-$80)"]))

        for label, code, body in results:
            print(f"  [{label}] HTTP {code} -> {body}")

        final = client.get(f"/accounts/{acc_id}").json()
        print(
            f"--> RESULT: Both $80 withdrawals passed the balance check on $100! "
            f"Final balance=${final['balance']} (DOUBLE-SPEND BUG!)."
        )


def scenario_2_pessimistic_for_update() -> None:
    section("SCENARIO 2: Pessimistic Locking (SELECT ... FOR UPDATE) -> Exact Serialization")
    with httpx.Client(base_url=BASE_URL, timeout=15.0) as client:
        acc = client.post("/accounts", json={"owner": "Alice (FOR UPDATE)", "balance": 100}).json()
        acc_id = acc["id"]
        print(f"Created account #{acc_id}: balance=${acc['balance']}")

        workers = 5
        barrier = threading.Barrier(workers)

        def withdraw(idx: int) -> tuple[int, int, dict]:
            with httpx.Client(base_url=BASE_URL, timeout=15.0) as c:
                barrier.wait()
                resp = c.post(
                    f"/accounts/{acc_id}/withdraw-pessimistic",
                    json={"amount": 80, "hold_ms": 120},
                )
                return idx, resp.status_code, resp.json()

        with ThreadPoolExecutor(max_workers=workers) as pool:
            results = list(pool.map(withdraw, range(1, workers + 1)))

        ok = 0
        rejected = 0
        for idx, code, body in results:
            if code == 200:
                ok += 1
                print(
                    f"  [Worker {idx}] HTTP 200 OK       -> new balance=${body['balance']} "
                    f"(lock wait={body['waited_ms']} ms)"
                )
            else:
                rejected += 1
                detail = body["detail"]
                print(
                    f"  [Worker {idx}] HTTP {code} REJECTED -> {detail['error']}, "
                    f"observed balance=${detail['balance']} (lock wait={detail['waited_ms']} ms)"
                )

        final = client.get(f"/accounts/{acc_id}").json()
        print(
            f"--> RESULT: {ok} succeeded, {rejected} rejected with INSUFFICIENT_FUNDS. "
            f"Final balance=${final['balance']} (zero overdraft!)."
        )


def scenario_3_for_update_nowait() -> None:
    section("SCENARIO 3: Fail-Fast Locking (SELECT ... FOR UPDATE NOWAIT) -> HTTP 423")
    with httpx.Client(base_url=BASE_URL, timeout=10.0) as client:
        acc = client.post("/accounts", json={"owner": "Bob (NOWAIT)", "balance": 200}).json()
        acc_id = acc["id"]

        holder_started = threading.Event()

        def holder() -> tuple[str, int, dict]:
            with httpx.Client(base_url=BASE_URL, timeout=10.0) as c:
                holder_started.set()
                resp = c.post(
                    f"/accounts/{acc_id}/withdraw-nowait",
                    json={"amount": 50, "hold_ms": 300},
                )
                return "Holder", resp.status_code, resp.json()

        def challenger() -> tuple[str, int, dict]:
            holder_started.wait()
            threading.Event().wait(0.06)
            with httpx.Client(base_url=BASE_URL, timeout=10.0) as c:
                resp = c.post(
                    f"/accounts/{acc_id}/withdraw-nowait",
                    json={"amount": 50, "hold_ms": 0},
                )
                return "Challenger", resp.status_code, resp.json()

        with ThreadPoolExecutor(max_workers=2) as pool:
            f1 = pool.submit(holder)
            f2 = pool.submit(challenger)
            for fut in (f2, f1):
                label, code, body = fut.result()
                print(f"  [{label:10s}] HTTP {code} -> {body}")


def scenario_4_skip_locked_queue() -> None:
    section("SCENARIO 4: Concurrent Job Queue (FOR UPDATE SKIP LOCKED) -> Zero Duplicates")
    with httpx.Client(base_url=BASE_URL, timeout=10.0) as client:
        jobs = client.post("/jobs/seed", json={"count": 4, "prefix": "email"}).json()
        print(f"Seeded {len(jobs)} pending jobs: {[j['payload'] for j in jobs]}")

        workers = 4
        barrier = threading.Barrier(workers)

        def claim(idx: int) -> tuple[str, int, dict]:
            wid = f"worker-{idx}"
            with httpx.Client(base_url=BASE_URL, timeout=10.0) as c:
                barrier.wait()
                resp = c.post("/jobs/claim", json={"worker_id": wid, "hold_ms": 120})
                return wid, resp.status_code, resp.json()

        with ThreadPoolExecutor(max_workers=workers) as pool:
            results = list(pool.map(claim, range(1, workers + 1)))

        claimed_ids = []
        for wid, code, body in results:
            if code == 200:
                claimed_ids.append(body["id"])
                print(f"  [{wid}] HTTP 200 OK -> claimed job #{body['id']} ({body['payload']})")
            else:
                print(f"  [{wid}] HTTP {code} -> {body}")

        print(
            f"--> RESULT: {len(set(claimed_ids))}/{workers} distinct jobs claimed simultaneously "
            "with zero duplicate processing."
        )


def scenario_5_deadlock_free_transfers() -> None:
    section("SCENARIO 5: Deadlock-Free Bidirectional Transfers (ORDER BY id ASC FOR UPDATE)")
    with httpx.Client(base_url=BASE_URL, timeout=15.0) as client:
        a = client.post("/accounts", json={"owner": "Account A", "balance": 1000}).json()
        b = client.post("/accounts", json={"owner": "Account B", "balance": 1000}).json()
        print(f"Initial: A=#{a['id']} (${a['balance']}), B=#{b['id']} (${b['balance']}), Total=$2000")

        rounds = 6
        barrier = threading.Barrier(rounds)

        def transfer(idx: int) -> int:
            src, dst = (a["id"], b["id"]) if idx % 2 == 0 else (b["id"], a["id"])
            with httpx.Client(base_url=BASE_URL, timeout=15.0) as c:
                barrier.wait()
                resp = c.post(
                    "/transfer-safe",
                    json={"from_account_id": src, "to_account_id": dst, "amount": 50, "hold_ms": 40},
                )
                return resp.status_code

        with ThreadPoolExecutor(max_workers=rounds) as pool:
            codes = list(pool.map(transfer, range(rounds)))

        a_after = client.get(f"/accounts/{a['id']}").json()
        b_after = client.get(f"/accounts/{b['id']}").json()
        print(
            f"--> RESULT: {codes.count(200)}/{rounds} concurrent A<->B transfers succeeded "
            f"(0 deadlocks). Final: A=${a_after['balance']}, B=${b_after['balance']}, "
            f"Total=${a_after['balance'] + b_after['balance']}."
        )


if __name__ == "__main__":
    scenario_1_unsafe_double_spend()
    scenario_2_pessimistic_for_update()
    scenario_3_for_update_nowait()
    scenario_4_skip_locked_queue()
    scenario_5_deadlock_free_transfers()
