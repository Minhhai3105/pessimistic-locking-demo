# Pessimistic Locking Demo (FastAPI + PostgreSQL 18)

A hands-on, runnable concurrency demonstration of **Pessimistic Locking (PostgreSQL Row-Level Locks)** using **Python**, **FastAPI**, **SQLAlchemy 2**, and **PostgreSQL 18**.

Covers all four production patterns:
1. **`SELECT ... FOR UPDATE`** — strict serialization to prevent double-spend / overdrafts
2. **`SELECT ... FOR UPDATE NOWAIT`** — fail fast (`HTTP 423 Locked`) instead of waiting
3. **`SELECT ... FOR UPDATE SKIP LOCKED`** — concurrent multi-worker job queue with zero duplicate claims
4. **Deadlock-Free Multi-Row Locking** — deterministic `ORDER BY id ASC FOR UPDATE` for bidirectional transfers

> Looking for the companion repository? See [optimistic-locking-demo](https://github.com/Minhhai3105/optimistic-locking-demo) for version-based Compare-and-Swap locking and `409 Conflict` handling.

---

## 1. What Is Pessimistic Locking?

**Pessimistic Locking** assumes that write conflicts are **likely or costly to retry** (such as financial balances, inventory deduction, or ticket booking). Instead of checking for conflicts at commit time, a transaction **acquires an exclusive database row lock right when it reads the row**:

```sql
BEGIN;
SELECT id, owner, balance
FROM wallet_accounts
WHERE id = :account_id
FOR UPDATE;
-- Other transactions attempting FOR UPDATE / UPDATE on this row now WAIT here
-- until this transaction executes COMMIT or ROLLBACK.
UPDATE wallet_accounts SET balance = balance - :amount WHERE id = :account_id;
COMMIT;
```

Once the first transaction commits, waiting transactions wake up and **automatically see the newly committed balance** before running their own balance check.

---

## 2. Visual Illustrations

### A. The Problem: Double-Spend Race Condition (No Locking)

With a `$100` balance, two concurrent `$80` withdrawal requests both read `balance = 100`, both pass `100 >= 80`, and both succeed.

```mermaid
sequenceDiagram
    autonumber
    participant TxA as Request A (-$80)
    participant TxB as Request B (-$80)
    participant DB as PostgreSQL (balance=$100)

    TxA->>DB: SELECT balance FROM wallet_accounts WHERE id=1
    DB-->>TxA: balance = $100 (check $100 >= $80 passes)

    TxB->>DB: SELECT balance FROM wallet_accounts WHERE id=1
    DB-->>TxB: balance = $100 (check $100 >= $80 passes!)

    TxA->>DB: UPDATE wallet_accounts SET balance = $20; COMMIT
    DB-->>TxA: 200 OK ($80 dispensed)

    TxB->>DB: UPDATE wallet_accounts SET balance = $20; COMMIT
    DB-->>TxB: 200 OK ($80 dispensed AGAIN!)

    Note over DB: DOUBLE-SPEND BUG! $160 withdrawn from a $100 account.
```

### B. The Solution: `SELECT ... FOR UPDATE` (Blocking Row Lock)

Request A acquires the exclusive row lock first. Request B **blocks at the database lock** until Request A commits, then immediately reads the updated `$20` balance and rejects the overdraft with `409 Conflict`.

```mermaid
sequenceDiagram
    autonumber
    participant TxA as Worker A (-$80)
    participant TxB as Worker B (-$80)
    participant DB as PostgreSQL (balance=$100)

    TxA->>DB: BEGIN; SELECT ... WHERE id=1 FOR UPDATE
    DB-->>TxA: Row lock ACQUIRED (balance=$100)

    TxB->>DB: BEGIN; SELECT ... WHERE id=1 FOR UPDATE
    Note over TxB,DB: Worker B BLOCKS waiting for Worker A's row lock

    TxA->>DB: UPDATE balance = $20; COMMIT (releases lock)
    DB-->>TxA: 200 OK (new balance=$20)

    DB-->>TxB: Row lock ACQUIRED (fresh committed balance=$20)
    TxB->>DB: $20 < $80 -> ROLLBACK
    DB-->>TxB: 409 Conflict (INSUFFICIENT_FUNDS)
```

### C. `FOR UPDATE` vs. `NOWAIT` vs. `SKIP LOCKED`

```mermaid
flowchart LR
    Req["Incoming Transaction wants Row #1 (currently locked)"] --> Mode{"Lock Clause"}
    Mode -- "FOR UPDATE" --> Wait["Block until lock holder commits/rolls back"]
    Mode -- "FOR UPDATE NOWAIT" --> FailFast["Raise SQLSTATE 55P03 immediately -> HTTP 423 Locked"]
    Mode -- "FOR UPDATE SKIP LOCKED" --> Skip["Skip locked Row #1 and lock next unlocked Row #2"]
```

### D. Deadlock Prevention via Deterministic Lock Ordering

Locking rows in inconsistent order causes a circular wait (`DeadlockDetected`). Sorting primary keys (`ORDER BY id ASC FOR UPDATE`) guarantees every transaction acquires locks in the exact same global order:

```mermaid
flowchart LR
    subgraph Unsafe ["Deadlock Risk (Unsorted Locks)"]
      direction TB
      U1["Tx1 (A -> B): Locks A, waits for B"]
      U2["Tx2 (B -> A): Locks B, waits for A"]
      U1 -. "circular wait" .-> U2
      U2 -. "deadlock!" .-> U1
    end

    subgraph Safe ["Deadlock-Free (ORDER BY id ASC FOR UPDATE)"]
      direction TB
      S1["Tx1 (A -> B): Locks min(A,B)=A, then B -> COMMIT"]
      S2["Tx2 (B -> A): Waits for min(A,B)=A -> Locks A, then B -> COMMIT"]
      S1 --> S2
    end
```

---

## 3. Core Implementation (`app/main.py`)

```python
# 1. Blocking row lock (prevents double-spend)
stmt = select(WalletAccount).where(WalletAccount.id == account_id).with_for_update()

# 2. Fail-fast lock (raises OperationalError / SQLSTATE 55P03 -> HTTP 423 Locked)
stmt = select(WalletAccount).where(WalletAccount.id == account_id).with_for_update(nowait=True)

# 3. Multi-worker job queue (each worker claims a distinct unlocked row)
stmt = (
    select(BackgroundJob)
    .where(BackgroundJob.status == "pending")
    .order_by(BackgroundJob.id.asc())
    .limit(1)
    .with_for_update(skip_locked=True)
)

# 4. Deadlock-free multi-row lock (always lock in ascending primary-key order)
ordered_ids = sorted([body.from_account_id, body.to_account_id])
stmt = (
    select(WalletAccount)
    .where(WalletAccount.id.in_(ordered_ids))
    .order_by(WalletAccount.id.asc())
    .with_for_update()
)
```

> **Production rule of thumb:** Keep transactions holding `FOR UPDATE` locks as **short as possible**. Never make external HTTP calls, send SMTP emails, or wait for user input while holding a database row lock.

---

## 4. Pessimistic vs. Optimistic Locking

| Dimension | Pessimistic Locking (this repo) | Optimistic Locking ([companion repo](https://github.com/Minhhai3105/optimistic-locking-demo)) |
| --- | --- | --- |
| Core mechanism | `SELECT ... FOR UPDATE` (`NOWAIT` / `SKIP LOCKED`) | `version` column + `UPDATE ... WHERE version = :v` |
| Concurrency style | Blocks conflicting writers until commit | Allows parallel reads; rejects stale writes (`409`) |
| Best suited for | Money transfers, wallet withdrawals, inventory deduction, job queues | Collaborative editing, web forms, read-heavy CRUD |
| Contention behavior | Predictable serialization; no wasted retry storms | High contention causes repeated rollbacks/retries |
| Key risk | Lock contention, long-held locks, or deadlocks if lock order varies | Silent overwrites if a code path forgets the version check |

---

## 5. Project Structure & API Endpoints

```text
pessimistic-locking-demo/
├── app/
│   ├── db.py                            # SQLAlchemy engine & PostgreSQL session
│   ├── models.py                        # WalletAccount & BackgroundJob models
│   └── main.py                          # FastAPI endpoints (unsafe, FOR UPDATE, NOWAIT, SKIP LOCKED, safe transfer)
├── tests/
│   └── test_pessimistic_locking.py      # Real PostgreSQL concurrency test suite
├── demo.py                              # Live 5-scenario concurrency simulation script
├── compose.yaml                         # PostgreSQL 18 + FastAPI Docker Compose stack
├── Dockerfile
└── requirements.txt
```

| Endpoint | Locking Strategy |
| --- | --- |
| `POST /accounts`, `GET /accounts/{id}` | Create and inspect wallet accounts |
| `POST /accounts/{id}/withdraw-unsafe` | No locking (reproduces Double-Spend bug) |
| `POST /accounts/{id}/withdraw-pessimistic` | `SELECT ... FOR UPDATE` (serializes concurrent withdrawals) |
| `POST /accounts/{id}/withdraw-nowait` | `SELECT ... FOR UPDATE NOWAIT` (`HTTP 423 Locked` if busy) |
| `POST /transfer-safe` | `ORDER BY id ASC FOR UPDATE` (deadlock-free bidirectional transfers) |
| `POST /jobs/seed`, `POST /jobs/claim` | `SELECT ... FOR UPDATE SKIP LOCKED LIMIT 1` (parallel job queue) |

Interactive Swagger UI is available at `http://127.0.0.1:8032/docs` when running via Docker Compose.

---

## 6. Quick Start

### 1. Start PostgreSQL 18 + FastAPI

```sh
docker compose up -d --build --wait
```

### 2. Run the Automated Concurrency Test Suite

```sh
docker compose exec api python -m unittest discover -s tests -v
```

### 3. Run the Live 5-Scenario Concurrency Demo

```sh
docker compose exec -e API_BASE_URL=http://127.0.0.1:8000 api python demo.py
```

### 4. Stop and Clean Up

```sh
docker compose down -v
```

---

## 7. Verified Sample Output

Running `unittest` against PostgreSQL 18:

```text
test_deadlock_free_ordered_transfers_preserve_total_balance ... ok
test_for_update_nowait_fails_fast_with_423_locked ... ok
test_for_update_prevents_overdraft_under_concurrency ... ok
test_skip_locked_claims_distinct_jobs_without_duplicates ... ok
----------------------------------------------------------------------
Ran 4 tests in 0.740s

OK
```

Running `demo.py`:

```text
==========================================================================
SCENARIO 1: Unsafe Concurrent Withdrawals (No Lock) -> Double-Spend Bug
==========================================================================
Created account #5: balance=$100
  [Request A (-$80)] HTTP 200 -> {'id': 5, 'owner': 'Alice (Unsafe)', 'balance': 20, ...}
  [Request B (-$80)] HTTP 200 -> {'id': 5, 'owner': 'Alice (Unsafe)', 'balance': 20, ...}
--> RESULT: Both $80 withdrawals passed the balance check on $100! Final balance=$20 (DOUBLE-SPEND BUG!).

==========================================================================
SCENARIO 2: Pessimistic Locking (SELECT ... FOR UPDATE) -> Exact Serialization
==========================================================================
Created account #6: balance=$100
  [Worker 1] HTTP 409 REJECTED -> INSUFFICIENT_FUNDS, observed balance=$20 (lock wait=128.9 ms)
  [Worker 2] HTTP 200 OK       -> new balance=$20 (lock wait=2.1 ms)
  [Worker 3] HTTP 409 REJECTED -> INSUFFICIENT_FUNDS, observed balance=$20 (lock wait=126.3 ms)
  [Worker 4] HTTP 409 REJECTED -> INSUFFICIENT_FUNDS, observed balance=$20 (lock wait=127.4 ms)
  [Worker 5] HTTP 409 REJECTED -> INSUFFICIENT_FUNDS, observed balance=$20 (lock wait=125.4 ms)
--> RESULT: 1 succeeded, 4 rejected with INSUFFICIENT_FUNDS. Final balance=$20 (zero overdraft!).

==========================================================================
SCENARIO 3: Fail-Fast Locking (SELECT ... FOR UPDATE NOWAIT) -> HTTP 423
==========================================================================
  [Challenger] HTTP 423 -> {'detail': {'error': 'ROW_LOCKED_NOWAIT', 'message': 'Account row is currently locked by another transaction (NOWAIT).'}}
  [Holder    ] HTTP 200 -> {'id': 7, 'owner': 'Bob (NOWAIT)', 'balance': 150, ...}

==========================================================================
SCENARIO 4: Concurrent Job Queue (FOR UPDATE SKIP LOCKED) -> Zero Duplicates
==========================================================================
Seeded 4 pending jobs: ['email-01', 'email-02', 'email-03', 'email-04']
  [worker-1] HTTP 200 OK -> claimed job #6 (email-02)
  [worker-2] HTTP 200 OK -> claimed job #8 (email-04)
  [worker-3] HTTP 200 OK -> claimed job #7 (email-03)
  [worker-4] HTTP 200 OK -> claimed job #5 (email-01)
--> RESULT: 4/4 distinct jobs claimed simultaneously with zero duplicate processing.

==========================================================================
SCENARIO 5: Deadlock-Free Bidirectional Transfers (ORDER BY id ASC FOR UPDATE)
==========================================================================
Initial: A=#8 ($1000), B=#9 ($1000), Total=$2000
--> RESULT: 6/6 concurrent A<->B transfers succeeded (0 deadlocks). Final: A=$1000, B=$1000, Total=$2000.
```
