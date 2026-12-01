"""Durable handoff queue. Each acquisition and acknowledgement is a single transaction."""

from contextlib import contextmanager
import os
from pathlib import Path
import sqlite3
import time
from uuid import uuid4

from fastapi import APIRouter, HTTPException
from pydantic import BaseModel, Field

from app import reconciliation

router = APIRouter(prefix="/api/dispatch", tags=["投递"])


class Delivery(BaseModel):
    reference: str = Field(min_length=1, max_length=100, pattern=r"\S")
    message: str = Field(min_length=1, max_length=2000, pattern=r"\S")


class Lease(BaseModel):
    worker: str = Field(min_length=1, max_length=100, pattern=r"\S")


class Receipt(BaseModel):
    token: str = Field(min_length=1, max_length=100)


class CloseRequest(BaseModel):
    token: str = Field(min_length=1, max_length=100)
    conclusion: str = Field(min_length=1, max_length=500, pattern=r"\S")


@contextmanager
def database():
    path = Path(os.environ.get("DISPATCH_DB", "runtime/dispatch.sqlite3"))
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(path, timeout=10)
    conn.row_factory = sqlite3.Row
    try:
        with conn:
            conn.execute(
                "CREATE TABLE IF NOT EXISTS deliveries (id INTEGER PRIMARY KEY, reference TEXT UNIQUE NOT NULL, message TEXT NOT NULL, worker TEXT, token TEXT, expires REAL, done INTEGER NOT NULL DEFAULT 0)"
            )
            conn.execute("BEGIN IMMEDIATE")
            yield conn
    finally:
        conn.close()


def public(row):
    state = (
        "已完成"
        if row["done"]
        else "执行中"
        if (row["expires"] or 0) > time.time()
        else "待领取"
    )
    return dict(
        id=row["id"],
        reference=row["reference"],
        message=row["message"],
        state=state,
        worker=row["worker"],
    )


def delivery_snapshot(row) -> dict:
    """核对派单所需的投递快照，确认内容始终与原投递保持关联。"""
    return {
        "id": row["id"],
        "reference": row["reference"],
        "message": row["message"],
        "worker": row["worker"],
    }


@router.post("/jobs")
def enqueue(item: Delivery):
    with database() as conn:
        conn.execute(
            "INSERT INTO deliveries(reference,message) VALUES (?,?) ON CONFLICT(reference) DO NOTHING",
            (item.reference, item.message),
        )
        row = conn.execute(
            "SELECT * FROM deliveries WHERE reference=?", (item.reference,)
        ).fetchone()
        if row["message"] != item.message:
            raise HTTPException(409, "该业务编号已用于另一条消息")
        return public(row)


@router.get("/jobs")
def jobs():
    with database() as conn:
        return [
            public(row)
            for row in conn.execute(
                "SELECT * FROM deliveries ORDER BY id DESC LIMIT 100"
            )
        ]


@router.post("/claim")
def claim(item: Lease):
    with database() as conn:
        now = time.time()
        row = conn.execute(
            "SELECT id FROM deliveries WHERE done=0 AND COALESCE(expires,0)<=? ORDER BY id LIMIT 1",
            (now,),
        ).fetchone()
        if row is None:
            raise HTTPException(409, "暂时没有可领取的投递")
        token = uuid4().hex
        conn.execute(
            "UPDATE deliveries SET worker=?,token=?,expires=? WHERE id=?",
            (item.worker, token, now + 60, row["id"]),
        )
        return dict(id=row["id"], token=token, expires=now + 60)


@router.post("/jobs/{job_id}/ack")
def acknowledge(job_id: int, receipt: Receipt):
    with database() as conn:
        row = conn.execute("SELECT * FROM deliveries WHERE id=?", (job_id,)).fetchone()
        if row is None:
            raise HTTPException(404, "投递不存在")
        if row["token"] != receipt.token or (
            not row["done"] and row["expires"] <= time.time()
        ):
            raise HTTPException(409, "租约已失效，重新领取后确认")
        conn.execute("UPDATE deliveries SET done=1 WHERE id=?", (job_id,))
        delivery = delivery_snapshot(row)
        token = receipt.token
    # 投递已在独立事务中办结，核对库写入失败不会回滚投递：
    # 调用方凭同一确认令牌走重试接口即可拿回同一受理号。
    try:
        case = reconciliation.dispatch_case(
            delivery=delivery, token=token, source="ack"
        )
    except reconciliation.ReconciliationUnavailable as exc:
        raise HTTPException(503, str(exc))
    return dict(
        id=job_id,
        state="已完成",
        case_no=case["case_no"],
        reconciliation_status=case["status"],
    )


@router.post("/jobs/{job_id}/retry")
def retry_acknowledgement(job_id: int, receipt: Receipt):
    """原节点在应答丢失或核对库中断后重试：同一确认只派一项核对工作。"""
    with database() as conn:
        row = conn.execute("SELECT * FROM deliveries WHERE id=?", (job_id,)).fetchone()
        if row is None:
            raise HTTPException(404, "投递不存在")
        if row["token"] != receipt.token:
            # 晚到的无效令牌：拒绝并留痕，绝不生成另一项核对工作。
            reconciliation.record_rejected_attempt(
                delivery_id=job_id, token=receipt.token, source="retry"
            )
            raise HTTPException(409, "令牌与原接收确认不一致，不能发起核对重试")
        if not row["done"]:
            raise HTTPException(409, "投递尚未办结，暂无回执可核对")
        delivery = delivery_snapshot(row)
        token = receipt.token
    try:
        return reconciliation.dispatch_case(
            delivery=delivery, token=token, source="retry"
        )
    except reconciliation.ReconciliationUnavailable as exc:
        raise HTTPException(503, str(exc))


@router.get("/reconciliation/jobs/{job_id}")
def query_by_job(job_id: int):
    """核对岗按投递查询受理号；与节点重试收敛到同一个受理号。"""
    with database() as conn:
        row = conn.execute("SELECT * FROM deliveries WHERE id=?", (job_id,)).fetchone()
        if row is None:
            raise HTTPException(404, "投递不存在")
        if not row["done"]:
            raise HTTPException(409, "投递尚未办结，暂无回执核对受理号")
        delivery = delivery_snapshot(row)
        token = row["token"]
    try:
        return reconciliation.dispatch_case(
            delivery=delivery, token=token, source="query"
        )
    except reconciliation.ReconciliationUnavailable as exc:
        raise HTTPException(503, str(exc))


@router.get("/reconciliation/cases")
def list_cases():
    try:
        return reconciliation.list_cases()
    except reconciliation.ReconciliationUnavailable as exc:
        raise HTTPException(503, str(exc))


@router.get("/reconciliation/cases/{case_no}")
def get_case(case_no: str):
    try:
        return reconciliation.get_case(case_no)
    except reconciliation.CaseNotFound:
        raise HTTPException(404, f"核对受理号 {case_no} 不存在")
    except reconciliation.ReconciliationUnavailable as exc:
        raise HTTPException(503, str(exc))


@router.get("/reconciliation/cases/{case_no}/events")
def get_case_events(case_no: str):
    try:
        return reconciliation.list_events(case_no)
    except reconciliation.CaseNotFound:
        raise HTTPException(404, f"核对受理号 {case_no} 不存在")
    except reconciliation.ReconciliationUnavailable as exc:
        raise HTTPException(503, str(exc))


@router.post("/reconciliation/cases/{case_no}/close")
def close_case(case_no: str, payload: CloseRequest):
    """核对岗凭受理号与原确认令牌提交结案；无效令牌不得改动结论。"""
    try:
        return reconciliation.close_case(case_no, payload.token, payload.conclusion)
    except reconciliation.CaseNotFound:
        raise HTTPException(404, f"核对受理号 {case_no} 不存在")
    except reconciliation.TokenMismatch:
        raise HTTPException(409, "令牌与原接收确认不一致，结案被拒绝")
    except reconciliation.ReconciliationUnavailable as exc:
        raise HTTPException(503, str(exc))
