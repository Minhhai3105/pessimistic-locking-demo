from contextlib import asynccontextmanager
import time

from fastapi import Depends, FastAPI, HTTPException, status
from pydantic import BaseModel, Field
from sqlalchemy import select
from sqlalchemy.exc import OperationalError
from sqlalchemy.orm import Session

from app.db import Base, engine, get_db
from app.models import BackgroundJob, WalletAccount, utc_now


@asynccontextmanager
async def lifespan(_: FastAPI):
    Base.metadata.create_all(bind=engine)
    yield


app = FastAPI(
    title="Pessimistic Locking Demo API",
    description=(
        "Demonstrates Double-Spend race conditions vs. PostgreSQL Pessimistic Row Locking "
        "(FOR UPDATE, FOR UPDATE NOWAIT, FOR UPDATE SKIP LOCKED, and Deadlock-Free Ordering)."
    ),
    version="1.0.0",
    lifespan=lifespan,
)


class CreateAccountRequest(BaseModel):
    owner: str = Field(..., min_length=1, max_length=120)
    balance: int = Field(..., ge=0)


class WithdrawRequest(BaseModel):
    amount: int = Field(..., gt=0)
    hold_ms: int = Field(0, ge=0, le=3000)


class TransferRequest(BaseModel):
    from_account_id: int
    to_account_id: int
    amount: int = Field(..., gt=0)
    hold_ms: int = Field(0, ge=0, le=2000)


class SeedJobsRequest(BaseModel):
    count: int = Field(4, ge=1, le=50)
    prefix: str = Field("invoice", min_length=1, max_length=60)


class ClaimJobRequest(BaseModel):
    worker_id: str = Field(..., min_length=1, max_length=80)
    hold_ms: int = Field(0, ge=0, le=2000)


def _serialize_account(acc: WalletAccount) -> dict:
    return {
        "id": acc.id,
        "owner": acc.owner,
        "balance": acc.balance,
        "updated_at": acc.updated_at.isoformat(),
    }


def _serialize_job(job: BackgroundJob) -> dict:
    return {
        "id": job.id,
        "payload": job.payload,
        "status": job.status,
        "claimed_by": job.claimed_by,
        "updated_at": job.updated_at.isoformat(),
    }


@app.get("/health")
def health() -> dict[str, str]:
    return {"status": "ok"}


@app.post("/accounts", status_code=status.HTTP_201_CREATED)
def create_account(body: CreateAccountRequest, db: Session = Depends(get_db)) -> dict:
    acc = WalletAccount(owner=body.owner, balance=body.balance)
    db.add(acc)
    db.commit()
    db.refresh(acc)
    return _serialize_account(acc)


@app.get("/accounts/{account_id}")
def get_account(account_id: int, db: Session = Depends(get_db)) -> dict:
    acc = db.get(WalletAccount, account_id)
    if acc is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Account not found")
    return _serialize_account(acc)


@app.post("/accounts/{account_id}/withdraw-unsafe")
def withdraw_unsafe(
    account_id: int,
    body: WithdrawRequest,
    db: Session = Depends(get_db),
) -> dict:
    """Naive read-check-write without row locking — vulnerable to Double-Spend / Lost Updates."""
    acc = db.get(WalletAccount, account_id)
    if acc is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Account not found")

    if acc.balance < body.amount:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail={"error": "INSUFFICIENT_FUNDS", "balance": acc.balance},
        )

    # Simulate external check or processing latency while holding NO database lock.
    if body.hold_ms > 0:
        time.sleep(body.hold_ms / 1000.0)

    acc.balance = acc.balance - body.amount
    acc.updated_at = utc_now()
    db.commit()
    db.refresh(acc)
    return _serialize_account(acc)


@app.post("/accounts/{account_id}/withdraw-pessimistic")
def withdraw_pessimistic(
    account_id: int,
    body: WithdrawRequest,
    db: Session = Depends(get_db),
) -> dict:
    """
    Pessimistic Locking (SELECT ... FOR UPDATE):
    Acquires an exclusive row lock before checking balance. Concurrent transactions
    block until this transaction commits or rolls back, then observe the fresh balance.
    """
    t0 = time.perf_counter()
    stmt = select(WalletAccount).where(WalletAccount.id == account_id).with_for_update()
    acc = db.scalars(stmt).first()
    waited_ms = round((time.perf_counter() - t0) * 1000, 1)

    if acc is None:
        db.rollback()
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Account not found")

    if acc.balance < body.amount:
        db.rollback()
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail={
                "error": "INSUFFICIENT_FUNDS",
                "balance": acc.balance,
                "waited_ms": waited_ms,
            },
        )

    if body.hold_ms > 0:
        time.sleep(body.hold_ms / 1000.0)

    acc.balance = acc.balance - body.amount
    acc.updated_at = utc_now()
    db.commit()
    db.refresh(acc)
    return {**_serialize_account(acc), "waited_ms": waited_ms}


@app.post("/accounts/{account_id}/withdraw-nowait")
def withdraw_nowait(
    account_id: int,
    body: WithdrawRequest,
    db: Session = Depends(get_db),
) -> dict:
    """
    Fail-Fast Pessimistic Locking (SELECT ... FOR UPDATE NOWAIT):
    Instead of waiting for an active row lock, PostgreSQL immediately raises SQLSTATE 55P03
    (lock_not_available), which we map to HTTP 423 Locked.
    """
    try:
        stmt = (
            select(WalletAccount)
            .where(WalletAccount.id == account_id)
            .with_for_update(nowait=True)
        )
        acc = db.scalars(stmt).first()
    except OperationalError as exc:
        db.rollback()
        raise HTTPException(
            status_code=status.HTTP_423_LOCKED,
            detail={
                "error": "ROW_LOCKED_NOWAIT",
                "message": "Account row is currently locked by another transaction (NOWAIT).",
            },
        ) from exc

    if acc is None:
        db.rollback()
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Account not found")

    if acc.balance < body.amount:
        db.rollback()
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail={"error": "INSUFFICIENT_FUNDS", "balance": acc.balance},
        )

    if body.hold_ms > 0:
        time.sleep(body.hold_ms / 1000.0)

    acc.balance = acc.balance - body.amount
    acc.updated_at = utc_now()
    db.commit()
    db.refresh(acc)
    return _serialize_account(acc)


@app.post("/transfer-safe")
def transfer_deadlock_free(
    body: TransferRequest,
    db: Session = Depends(get_db),
) -> dict:
    """
    Deadlock-Free Transfer:
    Always locks both rows in ascending primary-key order (ORDER BY id ASC FOR UPDATE)
    so concurrent A -> B and B -> A transfers never form a circular lock wait.
    """
    if body.from_account_id == body.to_account_id:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Source and destination accounts must differ",
        )

    ordered_ids = sorted([body.from_account_id, body.to_account_id])
    stmt = (
        select(WalletAccount)
        .where(WalletAccount.id.in_(ordered_ids))
        .order_by(WalletAccount.id.asc())
        .with_for_update()
    )
    rows = {acc.id: acc for acc in db.scalars(stmt).all()}
    src = rows.get(body.from_account_id)
    dst = rows.get(body.to_account_id)

    if src is None or dst is None:
        db.rollback()
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Account not found")

    if src.balance < body.amount:
        db.rollback()
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail={"error": "INSUFFICIENT_FUNDS", "balance": src.balance},
        )

    if body.hold_ms > 0:
        time.sleep(body.hold_ms / 1000.0)

    src.balance -= body.amount
    dst.balance += body.amount
    now = utc_now()
    src.updated_at = now
    dst.updated_at = now
    db.commit()
    db.refresh(src)
    db.refresh(dst)
    return {
        "from_account": _serialize_account(src),
        "to_account": _serialize_account(dst),
        "transferred": body.amount,
    }


@app.post("/jobs/seed", status_code=status.HTTP_201_CREATED)
def seed_jobs(body: SeedJobsRequest, db: Session = Depends(get_db)) -> list[dict]:
    jobs = [
        BackgroundJob(payload=f"{body.prefix}-{i:02d}", status="pending")
        for i in range(1, body.count + 1)
    ]
    db.add_all(jobs)
    db.commit()
    for job in jobs:
        db.refresh(job)
    return [_serialize_job(j) for j in jobs]


@app.post("/jobs/claim")
def claim_next_job(body: ClaimJobRequest, db: Session = Depends(get_db)) -> dict:
    """
    Job Queue Pattern (SELECT ... FOR UPDATE SKIP LOCKED LIMIT 1):
    Concurrent workers skip rows already locked by peers, claiming distinct jobs
    without blocking or duplicate processing.
    """
    stmt = (
        select(BackgroundJob)
        .where(BackgroundJob.status == "pending")
        .order_by(BackgroundJob.id.asc())
        .limit(1)
        .with_for_update(skip_locked=True)
    )
    job = db.scalars(stmt).first()
    if job is None:
        db.rollback()
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail={"error": "NO_AVAILABLE_JOBS"},
        )

    if body.hold_ms > 0:
        time.sleep(body.hold_ms / 1000.0)

    job.status = "processing"
    job.claimed_by = body.worker_id
    job.updated_at = utc_now()
    db.commit()
    db.refresh(job)
    return _serialize_job(job)
