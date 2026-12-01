"""回执核对受理：一次接收确认对应唯一核对受理号。

投递库与核对库相互独立：核对库短暂写入失败时，已办结投递不受影响，
调用方可凭原确认令牌稍后重试。执行回执、原节点重试、核对岗查询三条
路径共用 :meth:`dispatch_case` 幂等派单，``reconciliations.delivery_id``
上的唯一约束保证同一笔投递只会派出一项核对工作。

令牌只保存 SHA-256 指纹：晚到的无效令牌无法通过校验，也不会生成新的
受理号；每次尝试都会写入事件表，便于追溯到原接收确认。
"""
from __future__ import annotations

import hashlib
import os
import sqlite3
import threading
import time
from contextlib import contextmanager
from pathlib import Path
from typing import Any

_outage = threading.Event()


class ReconciliationUnavailable(RuntimeError):
    """核对库写入失败（模拟数据库中断），调用方应凭原令牌稍后重试。"""


class CaseNotFound(LookupError):
    """核对受理号不存在。"""


class TokenMismatch(PermissionError):
    """令牌与原接收确认不一致，不得派单或变更核对结论。"""


def simulate_outage() -> None:
    """打开故障注入：核对库所有业务写入立即失败。"""
    _outage.set()


def restore() -> None:
    """关闭故障注入，核对库恢复写入。"""
    _outage.clear()


def _db_path() -> Path:
    return Path(os.environ.get("RECONCILIATION_DB", "runtime/reconciliation.sqlite3"))


def token_fingerprint(token: str | None) -> str:
    if not token:
        return ""
    return hashlib.sha256(token.encode("utf-8")).hexdigest()


@contextmanager
def connect():
    path = _db_path()
    path.parent.mkdir(parents=True, exist_ok=True)
    try:
        conn = sqlite3.connect(path, timeout=10)
    except Exception as exc:
        fault = _as_storage_fault(exc)
        if fault is not None:
            raise fault
        raise
    conn.row_factory = sqlite3.Row
    try:
        try:
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS reconciliations (
                    id INTEGER PRIMARY KEY,
                    case_no TEXT UNIQUE NOT NULL,
                    delivery_id INTEGER UNIQUE NOT NULL,
                    reference TEXT NOT NULL,
                    message TEXT NOT NULL,
                    worker TEXT,
                    token_fingerprint TEXT NOT NULL,
                    status TEXT NOT NULL,
                    conclusion TEXT,
                    created_at REAL NOT NULL,
                    closed_at REAL
                )
                """
            )
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS reconciliation_events (
                    id INTEGER PRIMARY KEY,
                    case_id INTEGER NOT NULL,
                    delivery_id INTEGER NOT NULL,
                    token_fingerprint TEXT NOT NULL,
                    source TEXT NOT NULL,
                    accepted INTEGER NOT NULL,
                    created_at REAL NOT NULL
                )
                """
            )
        except Exception as exc:
            fault = _as_storage_fault(exc)
            if fault is not None:
                raise fault
            raise
        yield conn
    finally:
        conn.close()


def _guarded_execute(conn: sqlite3.Connection, sql: str, params: tuple = ()):
    """故障注入点：中断期间核对库的业务写入一律失败。"""
    if _outage.is_set():
        raise ReconciliationUnavailable("核对库写入失败，请凭原确认令牌稍后重试")
    return conn.execute(sql, params)


_STORAGE_FAULT_MARKERS = (
    "readonly",
    "unable to open database file",
    "disk i/o error",
    "is locked",
    "database is locked",
    "not a database",
)


def _as_storage_fault(exc: Exception) -> ReconciliationUnavailable | None:
    """把真实核对库写入故障归一化，调用方按同一中断语义重试。"""
    if isinstance(exc, sqlite3.OperationalError):
        message = str(exc).lower()
        if any(marker in message for marker in _STORAGE_FAULT_MARKERS):
            return ReconciliationUnavailable(
                "核对库写入失败，请凭原确认令牌稍后重试"
            )
    return None


def _record_event(
    conn: sqlite3.Connection,
    *,
    case_id: int,
    delivery_id: int,
    fingerprint: str,
    source: str,
    accepted: bool,
) -> None:
    _guarded_execute(
        conn,
        """
        INSERT INTO reconciliation_events
            (case_id, delivery_id, token_fingerprint, source, accepted, created_at)
        VALUES (?,?,?,?,?,?)
        """,
        (case_id, delivery_id, fingerprint, source, int(accepted), time.time()),
    )


def _public(row: sqlite3.Row) -> dict[str, Any]:
    return {
        "case_no": row["case_no"],
        "delivery_id": row["delivery_id"],
        "reference": row["reference"],
        "message": row["message"],
        "worker": row["worker"],
        "status": row["status"],
        "conclusion": row["conclusion"],
        "created_at": row["created_at"],
        "closed_at": row["closed_at"],
    }


def dispatch_case(*, delivery: dict[str, Any], token: str | None, source: str) -> dict[str, Any]:
    """按投递幂等派出核对工作，返回唯一受理号。

    无论调用来自执行回执、节点重试还是核对岗查询，同一笔投递都只会
    命中同一行 ``reconciliations``；重复请求只追加事件、不新建受理号。
    """
    delivery_id = int(delivery["id"])
    fingerprint = token_fingerprint(token)
    with connect() as conn:
        conn.execute("BEGIN IMMEDIATE")
        try:
            existing = conn.execute(
                "SELECT * FROM reconciliations WHERE delivery_id=?", (delivery_id,)
            ).fetchone()
            if existing is not None:
                _record_event(
                    conn,
                    case_id=existing["id"],
                    delivery_id=delivery_id,
                    fingerprint=fingerprint,
                    source=source,
                    accepted=True,
                )
                conn.commit()
                return _public(existing)

            next_id = conn.execute(
                "SELECT COALESCE(MAX(id), 0) + 1 FROM reconciliations"
            ).fetchone()[0]
            case_no = f"RC-{next_id:06d}"
            now = time.time()
            _guarded_execute(
                conn,
                """
                INSERT INTO reconciliations
                    (id, case_no, delivery_id, reference, message, worker,
                     token_fingerprint, status, conclusion, created_at, closed_at)
                VALUES (?,?,?,?,?,?,?,?,?,?,?)
                """,
                (
                    next_id,
                    case_no,
                    delivery_id,
                    delivery["reference"],
                    delivery["message"],
                    delivery.get("worker"),
                    fingerprint,
                    "待核对",
                    None,
                    now,
                    None,
                ),
            )
            _record_event(
                conn,
                case_id=next_id,
                delivery_id=delivery_id,
                fingerprint=fingerprint,
                source=source,
                accepted=True,
            )
            conn.commit()
            row = conn.execute(
                "SELECT * FROM reconciliations WHERE id=?", (next_id,)
            ).fetchone()
            return _public(row)
        except Exception as exc:
            conn.rollback()
            fault = _as_storage_fault(exc)
            raise fault if fault is not None else exc


def record_rejected_attempt(
    *, delivery_id: int, token: str | None, source: str
) -> None:
    """无效令牌尝试尽力留痕到既有受理号；核对库不可用时静默跳过。"""
    try:
        with connect() as conn:
            conn.execute("BEGIN IMMEDIATE")
            try:
                case = conn.execute(
                    "SELECT * FROM reconciliations WHERE delivery_id=?", (delivery_id,)
                ).fetchone()
                if case is None:
                    conn.commit()
                    return
                _record_event(
                    conn,
                    case_id=case["id"],
                    delivery_id=delivery_id,
                    fingerprint=token_fingerprint(token),
                    source=source,
                    accepted=False,
                )
                conn.commit()
            except Exception:
                conn.rollback()
                raise
    except ReconciliationUnavailable:
        return


def get_case(case_no: str) -> dict[str, Any]:
    with connect() as conn:
        row = conn.execute(
            "SELECT * FROM reconciliations WHERE case_no=?", (case_no,)
        ).fetchone()
    if row is None:
        raise CaseNotFound(case_no)
    return _public(row)


def get_case_by_delivery(delivery_id: int) -> dict[str, Any] | None:
    with connect() as conn:
        row = conn.execute(
            "SELECT * FROM reconciliations WHERE delivery_id=?", (delivery_id,)
        ).fetchone()
    return _public(row) if row is not None else None


def list_cases() -> list[dict[str, Any]]:
    with connect() as conn:
        rows = conn.execute(
            "SELECT * FROM reconciliations ORDER BY id"
        ).fetchall()
    return [_public(row) for row in rows]


def list_events(case_no: str) -> list[dict[str, Any]]:
    with connect() as conn:
        case = conn.execute(
            "SELECT id FROM reconciliations WHERE case_no=?", (case_no,)
        ).fetchone()
        if case is None:
            raise CaseNotFound(case_no)
        rows = conn.execute(
            """
            SELECT e.*, r.case_no
            FROM reconciliation_events e
            JOIN reconciliations r ON r.id = e.case_id
            WHERE e.case_id=?
            ORDER BY e.id
            """,
            (case["id"],),
        ).fetchall()
    return [
        {
            "case_no": row["case_no"],
            "delivery_id": row["delivery_id"],
            "source": row["source"],
            "accepted": bool(row["accepted"]),
            "token_fingerprint": row["token_fingerprint"],
            "created_at": row["created_at"],
        }
        for row in rows
    ]


def close_case(case_no: str, token: str, conclusion: str) -> dict[str, Any]:
    """核对岗按受理号提交结案；令牌必须与原接收确认一致。

    已结案的受理号重复提交时保持原结论不变，确保核对只有一个合法结论。
    """
    fingerprint = token_fingerprint(token)
    with connect() as conn:
        conn.execute("BEGIN IMMEDIATE")
        try:
            row = conn.execute(
                "SELECT * FROM reconciliations WHERE case_no=?", (case_no,)
            ).fetchone()
            if row is None:
                raise CaseNotFound(case_no)
            if fingerprint != row["token_fingerprint"]:
                # 晚到的无效令牌：留痕并拒绝，不改动任何结论。
                _record_event(
                    conn,
                    case_id=row["id"],
                    delivery_id=row["delivery_id"],
                    fingerprint=fingerprint,
                    source="close",
                    accepted=False,
                )
                conn.commit()
                raise TokenMismatch(case_no)
            if row["status"] == "已结案":
                _record_event(
                    conn,
                    case_id=row["id"],
                    delivery_id=row["delivery_id"],
                    fingerprint=fingerprint,
                    source="close-repeat",
                    accepted=True,
                )
                conn.commit()
                return _public(row)
            now = time.time()
            _guarded_execute(
                conn,
                """
                UPDATE reconciliations
                SET status='已结案', conclusion=?, closed_at=?
                WHERE id=?
                """,
                (conclusion, now, row["id"]),
            )
            _record_event(
                conn,
                case_id=row["id"],
                delivery_id=row["delivery_id"],
                fingerprint=fingerprint,
                source="close",
                accepted=True,
            )
            conn.commit()
            updated = conn.execute(
                "SELECT * FROM reconciliations WHERE id=?", (row["id"],)
            ).fetchone()
            return _public(updated)
        except (CaseNotFound, TokenMismatch):
            # 领域异常：提交动作已完成（含拒绝留痕），不参与存储故障回滚。
            raise
        except Exception as exc:
            conn.rollback()
            fault = _as_storage_fault(exc)
            raise fault if fault is not None else exc
