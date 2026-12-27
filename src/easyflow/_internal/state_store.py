from __future__ import annotations

import errno
import hashlib
import json
import os
import sqlite3
import time
import traceback
from collections.abc import Callable, Iterator
from contextlib import closing, contextmanager
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

from easyflow._internal.timestamp_migration import migrate_timestamps
from easyflow._time import now_us as _utc_now
from easyflow._time import timestamp_us, utc_datetime

try:
    import fcntl
except ImportError:  # pragma: no cover - Windows
    fcntl = None
    import msvcrt

from easyflow.sdk.exceptions import (
    StateConflictError,
    XComValueTooLargeError,
)
from easyflow.sdk.states import DagRunState, TaskInstanceState
from easyflow.sdk.xcom import encode_xcom

MAX_XCOM_BYTES = 1_048_576
_SCHEMA_VERSION = 5
WORKER_SLOT_SECONDS = 30


class DagRunCapacityError(StateConflictError):
    pass


class ScheduledRunExists(StateConflictError):
    pass


class SchedulerLeaseLost(RuntimeError):
    pass


class TaskCapacityFull(RuntimeError):
    pass


class DagPaused(RuntimeError):
    pass


class BackfillRunNotEligible(StateConflictError):
    pass


@dataclass(frozen=True)
class SchedulerFence:
    owner: str
    started_at: int
    started_monotonic: float


SCHEMA = """
CREATE TABLE IF NOT EXISTS dag_definition (
    dag_id TEXT PRIMARY KEY,
    definition_hash TEXT NOT NULL,
    file_path TEXT,
    parsed_at INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS runtime_config (
    key TEXT PRIMARY KEY,
    value INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS dag_control (
    dag_id TEXT PRIMARY KEY,
    is_paused INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS dag_run (
    dag_id TEXT NOT NULL,
    run_id TEXT NOT NULL,
    run_type TEXT NOT NULL,
    logical_date INTEGER NOT NULL,
    data_interval_start INTEGER NOT NULL,
    data_interval_end INTEGER NOT NULL,
    state TEXT NOT NULL,
    definition_hash TEXT,
    backfill_id TEXT,
    backfill_max_active_runs INTEGER,
    queued_at INTEGER NOT NULL,
    start_date INTEGER,
    end_date INTEGER,
    conf_json TEXT,
    PRIMARY KEY (dag_id, run_id)
);

CREATE UNIQUE INDEX IF NOT EXISTS uq_scheduled_dag_run
ON dag_run(dag_id, logical_date)
WHERE run_type = 'scheduled';

CREATE UNIQUE INDEX IF NOT EXISTS uq_backfill_dag_run
ON dag_run(dag_id, backfill_id, logical_date)
WHERE run_type = 'backfill';

CREATE INDEX IF NOT EXISTS ix_dag_run_history
ON dag_run(queued_at DESC, dag_id DESC, run_id DESC);

CREATE INDEX IF NOT EXISTS ix_dag_run_dag_queued
ON dag_run(dag_id, queued_at DESC);

CREATE INDEX IF NOT EXISTS ix_dag_run_dag_state
ON dag_run(dag_id, state);

CREATE INDEX IF NOT EXISTS ix_dag_run_active
ON dag_run(dag_id, run_id, definition_hash) WHERE state IN ('queued', 'running');

CREATE INDEX IF NOT EXISTS ix_dag_run_dag_logical_date
ON dag_run(dag_id, logical_date);

CREATE TABLE IF NOT EXISTS schedule_cursor (
    dag_id TEXT PRIMARY KEY,
    logical_date INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS task_instance (
    dag_id TEXT NOT NULL,
    run_id TEXT NOT NULL,
    task_id TEXT NOT NULL,
    map_index INTEGER NOT NULL DEFAULT -1,
    state TEXT,
    try_number INTEGER NOT NULL DEFAULT 0,
    queued_at INTEGER,
    started_at INTEGER,
    ended_at INTEGER,
    next_retry_at INTEGER,
    executor_id TEXT,
    worker_pid INTEGER,
    lease_expires_at INTEGER,
    last_heartbeat_at INTEGER,
    PRIMARY KEY (dag_id, run_id, task_id, map_index),
    FOREIGN KEY (dag_id, run_id) REFERENCES dag_run(dag_id, run_id)
);

CREATE INDEX IF NOT EXISTS ix_running_task_expiration
ON task_instance(lease_expires_at) WHERE state = 'running';

CREATE TABLE IF NOT EXISTS worker_slot (
    token TEXT PRIMARY KEY,
    dag_id TEXT NOT NULL,
    run_id TEXT NOT NULL,
    task_id TEXT NOT NULL,
    expires_at INTEGER NOT NULL,
    UNIQUE(dag_id, run_id, task_id)
);

CREATE TABLE IF NOT EXISTS task_try (
    dag_id TEXT NOT NULL,
    run_id TEXT NOT NULL,
    task_id TEXT NOT NULL,
    map_index INTEGER NOT NULL DEFAULT -1,
    try_number INTEGER NOT NULL,
    state TEXT NOT NULL,
    started_at INTEGER,
    ended_at INTEGER,
    log_path TEXT,
    error_code TEXT,
    error_message TEXT,
    traceback TEXT,
    executor_info_json TEXT,
    PRIMARY KEY (dag_id, run_id, task_id, map_index, try_number),
    FOREIGN KEY (dag_id, run_id, task_id, map_index)
        REFERENCES task_instance(dag_id, run_id, task_id, map_index)
);

-- 尚未结束的运行也参与窗口查询。
CREATE INDEX IF NOT EXISTS ix_task_try_uptime_end
ON task_try(dag_id, COALESCE(ended_at, 1e100));

CREATE INDEX IF NOT EXISTS ix_dag_run_uptime_end
ON dag_run(dag_id, COALESCE(end_date, 1e100));

CREATE TABLE IF NOT EXISTS xcom (
    dag_id TEXT NOT NULL,
    run_id TEXT NOT NULL,
    task_id TEXT NOT NULL,
    map_index INTEGER NOT NULL DEFAULT -1,
    key TEXT NOT NULL,
    value_json TEXT NOT NULL,
    created_at INTEGER NOT NULL,
    PRIMARY KEY (dag_id, run_id, task_id, map_index, key),
    FOREIGN KEY (dag_id, run_id, task_id, map_index)
        REFERENCES task_instance(dag_id, run_id, task_id, map_index)
);

CREATE TABLE IF NOT EXISTS scheduler_lease (
    lease_id TEXT PRIMARY KEY CHECK (lease_id = 'singleton'),
    owner TEXT NOT NULL,
    lease_expires_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS task_heartbeat (
    dag_id TEXT NOT NULL,
    run_id TEXT NOT NULL,
    task_id TEXT NOT NULL,
    map_index INTEGER NOT NULL DEFAULT -1,
    try_number INTEGER NOT NULL,
    heartbeat_at INTEGER NOT NULL,
    worker_pid INTEGER,
    PRIMARY KEY (dag_id, run_id, task_id, map_index, try_number)
);

CREATE TABLE IF NOT EXISTS backfill (
    backfill_id TEXT PRIMARY KEY,
    dag_id TEXT NOT NULL,
    start_logical_date INTEGER NOT NULL,
    end_logical_date INTEGER NOT NULL,
    reprocessing_behavior TEXT NOT NULL,
    max_active_runs INTEGER,
    created_at INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS audit_log (
    audit_id INTEGER PRIMARY KEY AUTOINCREMENT,
    action TEXT NOT NULL,
    dag_id TEXT,
    run_id TEXT,
    task_id TEXT,
    payload_json TEXT,
    created_at INTEGER NOT NULL
);

CREATE INDEX IF NOT EXISTS ix_audit_run_failure_time
ON audit_log(dag_id, COALESCE(created_at, 1e100))
WHERE action IN ('dag_definition_changed', 'dag_run_failed');

CREATE INDEX IF NOT EXISTS ix_audit_run_failure_identity
ON audit_log(dag_id, run_id, created_at)
WHERE action IN ('dag_definition_changed', 'dag_run_failed');

CREATE INDEX IF NOT EXISTS ix_audit_run_failure_cycle
ON audit_log(dag_id, run_id, audit_id)
WHERE action IN ('dag_definition_changed', 'tasks_clear');
"""


def path_from_database_url(database_url: str) -> Path:
    if database_url.startswith("sqlite:///"):
        return Path(database_url.removeprefix("sqlite:///"))
    if database_url.startswith("sqlite://"):
        raise ValueError("sqlite URL 必须指向本地文件。")
    if "://" in database_url:
        raise ValueError("v0.1 只支持 sqlite 数据库 URL。")
    return Path(database_url)


def _is_dag_paused(connection: sqlite3.Connection, dag_id: str) -> bool:
    row = connection.execute(
        "SELECT is_paused FROM dag_control WHERE dag_id = ?", (dag_id,)
    ).fetchone()
    return bool(row and row[0])


def validate_concurrency_limit(value: int, name: str = "parallelism") -> None:
    if type(value) is not int or not 1 <= value <= 2**63 - 1:
        raise ValueError(f"{name} 必须是 1 至 {2**63 - 1} 之间的整数。")


def _configure_parallelism(connection: sqlite3.Connection, value: int, *, override: bool) -> int:
    if override:
        connection.execute(
            "INSERT INTO runtime_config(key, value) VALUES ('parallelism', ?) "
            "ON CONFLICT(key) DO UPDATE SET value = excluded.value",
            (value,),
        )
        return value
    connection.execute(
        "INSERT OR IGNORE INTO runtime_config(key, value) VALUES ('parallelism', ?)",
        (value,),
    )
    return int(connection.execute(
        "SELECT value FROM runtime_config WHERE key = 'parallelism'"
    ).fetchone()[0])


class SQLiteStateStore:
    def __init__(self, database_url: str = "sqlite:///./.easyflow/easyflow.db") -> None:
        self.path = path_from_database_url(database_url).resolve()
        self.database_url = f"sqlite:///{self.path}"

    def init_db(self, *, repair: bool = True) -> Path:
        with self._connect(repair=repair):
            pass
        return self.path

    @contextmanager
    def run_lock(self, dag_id: str, run_id: str) -> Iterator[bool]:
        lock_root = self.path.parent / ".easyflow-run-locks"
        lock_root.mkdir(parents=True, exist_ok=True)
        digest = hashlib.sha256(f"{self.path}\0{dag_id}\0{run_id}".encode()).hexdigest()
        with (lock_root / digest).open("a+b") as handle:
            if fcntl is None:  # pragma: no cover - Windows
                handle.seek(0, os.SEEK_END)
                if handle.tell() == 0:
                    handle.write(b"\0")
                    handle.flush()
                handle.seek(0)
            try:
                if fcntl is None:  # pragma: no cover - Windows
                    msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)
                else:
                    fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            except OSError as exc:
                if exc.errno not in {
                    errno.EACCES,
                    errno.EAGAIN,
                    errno.EDEADLK,
                } and getattr(exc, "winerror", None) not in {33, 36}:
                    raise
                yield False
                return
            try:
                yield True
            finally:
                if fcntl is None:  # pragma: no cover - Windows
                    handle.seek(0)
                    msvcrt.locking(handle.fileno(), msvcrt.LK_UNLCK, 1)
                else:
                    fcntl.flock(handle.fileno(), fcntl.LOCK_UN)

    def list_tables(self) -> list[str]:
        with self._connect() as connection:
            rows = connection.execute(
                "SELECT name FROM sqlite_master WHERE type='table' ORDER BY name"
            ).fetchall()
        return [row[0] for row in rows]

    def configure_parallelism(self, value: int, *, override: bool = False,
                              scheduler_fence: SchedulerFence | None = None) -> int:
        validate_concurrency_limit(value)
        with self._connect() as connection:
            if scheduler_fence is not None:
                connection.execute("BEGIN IMMEDIATE")
                _assert_scheduler_lease(connection, scheduler_fence)
            return _configure_parallelism(connection, value, override=override)

    def set_dag_paused(self, dag_id: str, paused: bool) -> None:
        with self._connect() as connection:
            connection.execute(
                "INSERT INTO dag_control(dag_id, is_paused) VALUES (?, ?) "
                "ON CONFLICT(dag_id) DO UPDATE SET is_paused = excluded.is_paused",
                (dag_id, int(paused)),
            )

    def is_dag_paused(self, dag_id: str) -> bool:
        with self._connect() as connection:
            return _is_dag_paused(connection, dag_id)

    def create_dag_run(
        self,
        *,
        dag: Any,
        run_id: str,
        run_type: str,
        logical_date: int | datetime,
        data_interval_start: int | datetime,
        data_interval_end: int | datetime,
        definition_hash: str,
        file_path: str | None,
        conf: dict[str, Any] | None = None,
        backfill_id: str | None = None,
        max_active_runs: int | None = None,
        only_once: bool = False,
        scheduler_fence: SchedulerFence | None = None,
        reprocessing_behavior: str | None = None,
        check_definition: Callable[[], None] | None = None,
        parallelism: int | None = None,
    ) -> str:
        if parallelism is not None:
            validate_concurrency_limit(parallelism)
        if dag.max_active_runs is not None:
            validate_concurrency_limit(dag.max_active_runs, "max_active_runs")
        if max_active_runs is not None:
            validate_concurrency_limit(max_active_runs, "max_active_runs")
        now = _utc_now()
        with self._connect() as connection:
            connection.execute("BEGIN IMMEDIATE")
            _assert_scheduler_lease(connection, scheduler_fence)
            if run_type == "scheduled" and _is_dag_paused(connection, dag.dag_id):
                raise DagPaused(f"DAG {dag.dag_id!r} 已暂停。")
            if run_type == "manual" and run_id.startswith(("scheduled__", "backfill__")):
                raise ValueError("手动运行 ID 不能使用 scheduled__ 或 backfill__ 前缀。")
            if run_type in {"scheduled", "backfill"}:
                # 旧版本允许手动占用自动 ID，保留历史行及其所有外键。
                base_id = run_id
                suffix = 0
                while connection.execute(
                    "SELECT 1 FROM dag_run WHERE dag_id = ? AND run_id = ? AND run_type = 'manual'",
                    (dag.dag_id, run_id),
                ).fetchone():
                    suffix += 1
                    run_id = f"{base_id}__{suffix}"
            if run_type == "scheduled":
                query = "SELECT 1 FROM dag_run WHERE dag_id = ? "
                params: list[Any] = [dag.dag_id]
                if only_once:
                    query += (
                        "AND (run_type = 'scheduled' OR "
                        "(run_type = 'backfill' AND logical_date <= ?))"
                    )
                    params.append(timestamp_us(logical_date))
                else:
                    query += (
                        "AND run_type IN ('scheduled', 'backfill') AND logical_date = ?"
                    )
                    params.append(timestamp_us(logical_date))
                if connection.execute(query + " LIMIT 1", params).fetchone():
                    raise ScheduledRunExists(
                        f"scheduled DagRun 已存在: {dag.dag_id}/{logical_date}"
                    )
            if run_type == "backfill" and reprocessing_behavior is not None:
                latest = connection.execute(
                    "SELECT state FROM dag_run WHERE dag_id = ? AND logical_date = ? ORDER BY queued_at DESC, rowid DESC LIMIT 1",
                    (dag.dag_id, timestamp_us(logical_date)),
                ).fetchone()
                eligible = (
                    latest is None
                    or (reprocessing_behavior == "failed" and latest[0] == "failed")
                    or (
                        reprocessing_behavior == "completed"
                        and latest[0] in ("success", "failed")
                    )
                )
                if not eligible:
                    raise BackfillRunNotEligible(
                        f"backfill 区间已有运行: {dag.dag_id}/{logical_date}"
                    )
            if run_type != "backfill":
                limit = dag.max_active_runs or 1
                active = connection.execute(
                    "SELECT COUNT(*) FROM dag_run WHERE dag_id = ? AND run_type != 'backfill' "
                    "AND state IN ('queued', 'running')",
                    (dag.dag_id,),
                ).fetchone()[0]
                if active >= limit:
                    raise DagRunCapacityError(
                        f"DAG {dag.dag_id!r} 已达到 max_active_runs={limit}。"
                    )
            if run_type == "backfill" and max_active_runs is not None:
                backfill_active = connection.execute(
                    "SELECT COUNT(*) FROM dag_run WHERE dag_id = ? AND backfill_id = ? "
                    "AND state IN ('queued', 'running')",
                    (dag.dag_id, backfill_id),
                ).fetchone()[0]
                if backfill_active >= max_active_runs:
                    raise DagRunCapacityError(
                        f"backfill {backfill_id!r} 已达到 max_active_runs={max_active_runs}。"
                    )
            if check_definition is not None:
                check_definition()
            connection.execute(
                """
                INSERT INTO dag_definition(dag_id, definition_hash, file_path, parsed_at, max_active_runs)
                VALUES (?, ?, ?, ?, ?)
                ON CONFLICT(dag_id) DO UPDATE SET
                    definition_hash = excluded.definition_hash,
                    file_path = excluded.file_path,
                    parsed_at = excluded.parsed_at,
                    max_active_runs = excluded.max_active_runs
                """,
                (dag.dag_id, definition_hash, file_path, now, dag.max_active_runs or 1),
            )
            connection.execute(
                """
                INSERT INTO dag_run(
                    dag_id, run_id, run_type, logical_date, data_interval_start,
                    data_interval_end, state, definition_hash, backfill_id, queued_at,
                    conf_json, backfill_max_active_runs
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    dag.dag_id,
                    run_id,
                    run_type,
                    timestamp_us(logical_date),
                    timestamp_us(data_interval_start),
                    timestamp_us(data_interval_end),
                    DagRunState.QUEUED.value,
                    definition_hash,
                    backfill_id,
                    now,
                    json.dumps(conf or {}, ensure_ascii=False),
                    (max_active_runs if max_active_runs is not None else -1)
                    if run_type == "backfill"
                    else None,
                ),
            )
            for task in dag.tasks:
                connection.execute(
                    """
                    INSERT INTO task_instance(dag_id, run_id, task_id, map_index, state)
                    VALUES (?, ?, ?, -1, NULL)
                    """,
                    (dag.dag_id, run_id, task.task_id),
                )
            if parallelism is not None:
                # 其他调度器看见排队记录时，显式指定的实例上限必须已经生效。
                _configure_parallelism(connection, parallelism, override=True)

        return run_id

    def create_backfill(
        self,
        *,
        backfill_id: str,
        dag_id: str,
        start_logical_date: int | datetime,
        end_logical_date: int | datetime,
        reprocessing_behavior: str,
        max_active_runs: int | None,
        parallelism: int | None = None,
    ) -> None:
        if parallelism is not None:
            validate_concurrency_limit(parallelism)
        if max_active_runs is not None:
            validate_concurrency_limit(max_active_runs, "max_active_runs")
        now = _utc_now()
        with self._connect() as connection:
            connection.execute(
                """
                INSERT INTO backfill(
                    backfill_id, dag_id, start_logical_date, end_logical_date,
                    reprocessing_behavior, max_active_runs, created_at
                )
                VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    backfill_id,
                    dag_id,
                    timestamp_us(start_logical_date),
                    timestamp_us(end_logical_date),
                    reprocessing_behavior,
                    max_active_runs,
                    now,
                ),
            )
            if parallelism is not None:
                _configure_parallelism(connection, parallelism, override=True)

    def dag_run_exists_for_logical_date(
        self,
        *,
        dag_id: str,
        logical_date: int | datetime,
        run_type: str | None = None,
    ) -> bool:
        query = "SELECT 1 FROM dag_run WHERE dag_id = ? AND logical_date = ?"
        params: list[Any] = [dag_id, timestamp_us(logical_date)]
        if run_type is not None:
            query += " AND run_type = ?"
            params.append(run_type)
        query += " LIMIT 1"
        with self._connect() as connection:
            row = connection.execute(query, params).fetchone()
        return row is not None

    def latest_automated_logical_date(self, dag_id: str) -> datetime | None:
        with self._connect() as connection:
            row = connection.execute(
                "SELECT MAX(logical_date) FROM ("
                "SELECT MAX(logical_date) AS logical_date FROM dag_run "
                "WHERE dag_id = ? AND run_type = 'scheduled' "
                "UNION ALL SELECT logical_date FROM schedule_cursor WHERE dag_id = ?)",
                (dag_id, dag_id),
            ).fetchone()
        return None if row is None or row[0] is None else utc_datetime(row[0])

    def advance_schedule_cursor(
        self,
        dag_id: str,
        logical_date: int | datetime,
        *,
        scheduler_fence: SchedulerFence | None = None,
    ) -> None:
        with self._connect() as connection:
            connection.execute("BEGIN IMMEDIATE")
            _assert_scheduler_lease(connection, scheduler_fence)
            connection.execute(
                "INSERT INTO schedule_cursor(dag_id, logical_date) VALUES (?, ?) "
                "ON CONFLICT(dag_id) DO UPDATE SET "
                "logical_date = MAX(logical_date, excluded.logical_date)",
                (dag_id, timestamp_us(logical_date)),
            )

    def backfilled_logical_dates(
        self, dag_id: str, start: datetime, end: datetime, *, limit: int = -1
    ) -> set[int]:
        with self._connect() as connection:
            rows = connection.execute(
                "SELECT DISTINCT logical_date FROM dag_run WHERE dag_id = ? "
                "AND run_type = 'backfill' AND logical_date BETWEEN ? AND ? ORDER BY logical_date LIMIT ?",
                (dag_id, timestamp_us(start), timestamp_us(end), limit),
            ).fetchall()
        return {row[0] for row in rows}

    def latest_dag_run_states_for_range(
        self, *, dag_id: str, start: datetime, end: datetime
    ) -> dict[int, DagRunState]:
        with self._connect() as connection:
            rows = connection.execute(
                "SELECT logical_date, state FROM dag_run WHERE dag_id = ? "
                "AND logical_date BETWEEN ? AND ? "
                "ORDER BY queued_at DESC, rowid DESC",
                (dag_id, timestamp_us(start), timestamp_us(end)),
            ).fetchall()
        latest: dict[int, DagRunState] = {}
        for logical_date, state in rows:
            latest.setdefault(logical_date, DagRunState(state))
        return latest

    def latest_dag_run_state_for_logical_date(
        self,
        *,
        dag_id: str,
        logical_date: int | datetime,
    ) -> DagRunState | None:
        with self._connect() as connection:
            row = connection.execute(
                """
                SELECT state
                FROM dag_run
                WHERE dag_id = ? AND logical_date = ?
                ORDER BY queued_at DESC, rowid DESC
                LIMIT 1
                """,
                (dag_id, timestamp_us(logical_date)),
            ).fetchone()
        return None if row is None else DagRunState(row[0])

    def previous_scheduled_or_backfill_task_state(
        self,
        *,
        dag_id: str,
        run_id: str,
        task_id: str,
        logical_date: int | datetime,
    ) -> PreviousTaskRecord:
        with self._connect() as connection:
            row = connection.execute(
                """
                SELECT dr.run_id, ti.state, dr.state
                FROM dag_run dr
                JOIN task_instance ti
                  ON ti.dag_id = dr.dag_id AND ti.run_id = dr.run_id
                WHERE dr.dag_id = ?
                  AND dr.run_id != ?
                  AND dr.run_type IN ('scheduled', 'backfill')
                  AND dr.logical_date < ?
                  AND ti.task_id = ?
                  AND ti.map_index = -1
                ORDER BY dr.logical_date DESC, dr.queued_at DESC
                LIMIT 1
                """,
                (dag_id, run_id, timestamp_us(logical_date), task_id),
            ).fetchone()
        if row is None:
            return PreviousTaskRecord(exists=False, run_id=None, state=None)
        return PreviousTaskRecord(
            exists=True,
            run_id=row[0],
            state=TaskInstanceState(row[1]) if row[1] is not None else None,
            run_state=DagRunState(row[2]),
        )

    def count_dag_runs(self, *, dag_id: str, run_type: str | None = None) -> int:
        query = "SELECT COUNT(*) FROM dag_run WHERE dag_id = ?"
        params: list[Any] = [dag_id]
        if run_type is not None:
            query += " AND run_type = ?"
            params.append(run_type)
        with self._connect() as connection:
            row = connection.execute(query, params).fetchone()
        return int(row[0])

    def count_active_dag_runs(self, *, dag_id: str, include_backfill: bool = True) -> int:
        query = "SELECT COUNT(*) FROM dag_run WHERE dag_id = ? AND state IN ('queued', 'running')"
        if not include_backfill:
            query += " AND run_type != 'backfill'"
        with self._connect() as connection:
            row = connection.execute(query, (dag_id,)).fetchone()
        return int(row[0])

    def list_active_dag_runs(self, dag_id: str) -> list[str]:
        with self._connect() as connection:
            rows = connection.execute(
                "SELECT run_id FROM dag_run WHERE dag_id = ? AND state IN ('queued', 'running') "
                "ORDER BY logical_date, queued_at, run_id",
                (dag_id,),
            ).fetchall()
        return [row[0] for row in rows]

    def get_dag_definition_path(self, dag_id: str) -> Path | None:
        with self._connect() as connection:
            row = connection.execute(
                "SELECT file_path FROM dag_definition WHERE dag_id = ?", (dag_id,)
            ).fetchone()
        return Path(row[0]) if row and row[0] is not None else None

    def get_dag_run(self, dag_id: str, run_id: str) -> DagRunRecord | None:
        with self._connect() as connection:
            row = connection.execute(
                """
                SELECT dag_id, run_id, run_type, logical_date, data_interval_start,
                       data_interval_end, state, definition_hash, conf_json
                FROM dag_run
                WHERE dag_id = ? AND run_id = ?
                """,
                (dag_id, run_id),
            ).fetchone()
        if row is None:
            return None
        return DagRunRecord(*row)

    def set_dag_run_state(self, dag_id: str, run_id: str, state: DagRunState) -> None:
        now = _utc_now()
        start_date = now if state == DagRunState.RUNNING else None
        end_date = now if state in {DagRunState.SUCCESS, DagRunState.FAILED} else None
        with self._connect() as connection:
            connection.execute(
                """
                UPDATE dag_run
                SET state = ?,
                    start_date = COALESCE(start_date, ?),
                    end_date = COALESCE(?, end_date)
                WHERE dag_id = ? AND run_id = ?
                """,
                (state.value, start_date, end_date, dag_id, run_id),
            )

    def finish_dag_run(self, dag: Any, run_id: str) -> DagRunState:
        with self._connect() as connection:
            connection.execute("BEGIN IMMEDIATE")
            row = connection.execute(
                "SELECT state FROM dag_run WHERE dag_id = ? AND run_id = ?",
                (dag.dag_id, run_id),
            ).fetchone()
            if row is None:
                raise StateConflictError(f"DagRun 不存在: {dag.dag_id}/{run_id}")
            if row[0] in ("success", "failed"):
                return DagRunState(row[0])
            states = dict(
                connection.execute(
                    "SELECT task_id, state FROM task_instance WHERE dag_id = ? AND run_id = ? AND map_index = -1",
                    (dag.dag_id, run_id),
                ).fetchall()
            )
            if any(
                state not in ("success", "failed", "upstream_failed", "skipped")
                for state in states.values()
            ):
                return DagRunState(row[0])
            failed = any(
                states.get(task.task_id) in ("failed", "upstream_failed")
                for task in dag.tasks
                if not task.downstream_task_ids
            )
            result = DagRunState.FAILED if failed else DagRunState.SUCCESS
            connection.execute(
                "UPDATE dag_run SET state = ?, end_date = ? WHERE dag_id = ? AND run_id = ?",
                (result.value, _utc_now(), dag.dag_id, run_id),
            )
            return result

    def list_task_states(
        self, dag_id: str, run_id: str
    ) -> dict[str, TaskInstanceState | None]:
        with self._connect() as connection:
            rows = connection.execute(
                """
                SELECT task_id, state
                FROM task_instance
                WHERE dag_id = ? AND run_id = ?
                ORDER BY task_id
                """,
                (dag_id, run_id),
            ).fetchall()
        return {
            task_id: (TaskInstanceState(state) if state is not None else None)
            for task_id, state in rows
        }

    def get_task_state(
        self,
        dag_id: str,
        run_id: str,
        task_id: str,
    ) -> TaskInstanceState | None:
        with self._connect() as connection:
            row = connection.execute(
                """
                SELECT state FROM task_instance
                WHERE dag_id = ? AND run_id = ? AND task_id = ? AND map_index = -1
                """,
                (dag_id, run_id, task_id),
            ).fetchone()
        if row is None or row[0] is None:
            return None
        return TaskInstanceState(row[0])

    def queue_task(
        self,
        dag_id: str,
        run_id: str,
        task_id: str,
        *,
        now: int | datetime | None = None,
        scheduler_fence: SchedulerFence | None = None,
    ) -> bool:
        """记录最近一次尝试进入执行队列的时间；重复扫描不覆盖排队起点。"""
        with self._connect() as connection:
            connection.execute("BEGIN IMMEDIATE")
            current = timestamp_us(now) if now is not None else _utc_now()
            _assert_scheduler_lease(connection, scheduler_fence)
            if _is_dag_paused(connection, dag_id):
                raise DagPaused(f"DAG {dag_id!r} 已暂停。")
            run = connection.execute(
                "SELECT state FROM dag_run WHERE dag_id = ? AND run_id = ?",
                (dag_id, run_id),
            ).fetchone()
            if run is None or run[0] not in ("queued", "running"):
                return False
            row = connection.execute(
                "SELECT state, next_retry_at FROM task_instance "
                "WHERE dag_id = ? AND run_id = ? AND task_id = ? AND map_index = -1",
                (dag_id, run_id, task_id),
            ).fetchone()
            if row is None:
                raise StateConflictError(
                    f"TaskInstance 不存在: {dag_id}/{run_id}/{task_id}"
                )
            state, retry_at = row
            if state not in (None, "scheduled", "queued", "up_for_retry"):
                return False
            if state == "up_for_retry" and retry_at is not None and retry_at > current:
                return False
            connection.execute(
                "UPDATE task_instance SET state = 'queued', "
                "queued_at = CASE WHEN state = 'queued' THEN COALESCE(queued_at, ?) "
                "ELSE ? END, started_at = NULL, ended_at = NULL, next_retry_at = NULL "
                "WHERE dag_id = ? AND run_id = ? AND task_id = ? AND map_index = -1",
                (current, current, dag_id, run_id, task_id),
            )
        return True

    def reserve_worker_slot(
        self, dag_id: str, run_id: str, task_id: str, token: str,
        *, scheduler_fence: SchedulerFence | None = None,
    ) -> bool:
        """父进程在启动前预留，回收进程后释放。父进程丢失时由租期兜底。"""
        with self._connect() as connection:
            # 满载轮询只读。取得写锁后必须再次核对容量。
            if not _has_task_capacity(connection, _utc_now()):
                return False
            connection.execute("BEGIN IMMEDIATE")
            _assert_scheduler_lease(connection, scheduler_fence)
            if _is_dag_paused(connection, dag_id):
                raise DagPaused(f"DAG {dag_id!r} 已暂停。")
            now = _utc_now()
            if not _has_task_capacity(connection, now):
                return False
            connection.execute("DELETE FROM worker_slot WHERE expires_at <= ?", (now,))
            return connection.execute(
                "INSERT INTO worker_slot(token, dag_id, run_id, task_id, expires_at) "
                "SELECT ?, dag_id, run_id, task_id, ? FROM task_instance t "
                "JOIN dag_run r USING(dag_id, run_id) "
                "WHERE dag_id=? AND run_id=? AND task_id=? AND map_index=-1 "
                "AND t.state='queued' AND r.state IN ('queued','running') "
                "ON CONFLICT(dag_id,run_id,task_id) DO NOTHING",
                (token, now + WORKER_SLOT_SECONDS * 1_000_000, dag_id, run_id, task_id),
            ).rowcount == 1

    def renew_worker_slots(self, tokens: list[str]) -> None:
        with self._connect() as connection:
            connection.execute("BEGIN IMMEDIATE")
            now = _utc_now()
            connection.executemany(
                "UPDATE worker_slot SET expires_at=? WHERE token=? AND expires_at>?",
                [(now + WORKER_SLOT_SECONDS * 1_000_000, token, now) for token in tokens],
            )

    def release_worker_slot(self, token: str) -> None:
        with self._connect() as connection:
            connection.execute("DELETE FROM worker_slot WHERE token=?", (token,))

    def start_task_try(
        self,
        dag_id: str,
        run_id: str,
        task_id: str,
        *,
        owner: str | None = None,
        lease_seconds: int = 30,
        now: int | datetime | None = None,
        scheduler_fence: SchedulerFence | None = None,
        max_active_tasks: int | None = None,
        worker_token: str | None = None,
        check_definition: Callable[[], None] | None = None,
    ) -> int | None:
        if max_active_tasks is not None and max_active_tasks < 1:
            raise ValueError("max_active_tasks 必须大于 0。")
        owner = owner or f"runner-{os.getpid()}"
        with self._connect() as connection:
            connection.execute("BEGIN IMMEDIATE")
            now_us = timestamp_us(now) if now is not None else _utc_now()
            lease_until = now_us + round(lease_seconds * 1_000_000)
            _assert_scheduler_lease(connection, scheduler_fence)
            if _is_dag_paused(connection, dag_id):
                raise DagPaused(f"DAG {dag_id!r} 已暂停。")
            dag_run = connection.execute(
                "SELECT state FROM dag_run WHERE dag_id = ? AND run_id = ?",
                (dag_id, run_id),
            ).fetchone()
            if dag_run is None or dag_run[0] not in ("queued", "running"):
                return None
            row = connection.execute(
                """
                SELECT state, try_number, next_retry_at
                FROM task_instance
                WHERE dag_id = ? AND run_id = ? AND task_id = ? AND map_index = -1
                """,
                (dag_id, run_id, task_id),
            ).fetchone()
            if row is None:
                raise StateConflictError(
                    f"TaskInstance 不存在: {dag_id}/{run_id}/{task_id}"
                )
            state, try_number, next_retry_at = row
            if (
                state == TaskInstanceState.UP_FOR_RETRY.value
                and next_retry_at is not None
                and next_retry_at > now_us
            ):
                return None
            if state == TaskInstanceState.SUCCESS.value:
                return None
            if state in {
                TaskInstanceState.FAILED.value,
                TaskInstanceState.UPSTREAM_FAILED.value,
                TaskInstanceState.SKIPPED.value,
                TaskInstanceState.RUNNING.value,
            }:
                raise StateConflictError(
                    f"TaskInstance {task_id} 当前状态 {state!r} 不能开始新 try。"
                )
            reserved = connection.execute(
                "SELECT token FROM worker_slot WHERE dag_id=? AND run_id=? AND task_id=? "
                "AND expires_at>?", (dag_id, run_id, task_id, now_us),
            ).fetchone()
            if (reserved[0] if reserved else None) != worker_token:
                raise TaskCapacityFull("任务启动槽位已变更。")
            if not _has_task_capacity(connection, now_us, reserved=reserved is not None):
                raise TaskCapacityFull("实例任务并发已达到上限。")
            if max_active_tasks is not None:
                run_running = connection.execute(
                    "SELECT COUNT(*) FROM task_instance WHERE dag_id = ? AND run_id = ? "
                    "AND state = 'running' "
                    "AND (lease_expires_at IS NULL OR lease_expires_at > ?)",
                    (dag_id, run_id, now_us),
                ).fetchone()[0]
                if run_running >= max_active_tasks:
                    raise TaskCapacityFull(
                        "当前运行的任务并发已达到 max_active_tasks 上限。"
                    )
            if check_definition is not None:
                check_definition()
            next_try = int(try_number) + 1
            updated = connection.execute(
                """
                UPDATE task_instance
                SET state = ?,
                    try_number = ?,
                    queued_at = CASE WHEN state = 'queued' THEN COALESCE(queued_at, ?)
                                ELSE ? END,
                    started_at = ?,
                    ended_at = NULL,
                    next_retry_at = NULL,
                    executor_id = ?,
                    worker_pid = ?,
                    lease_expires_at = ?,
                    last_heartbeat_at = ?
                WHERE dag_id = ? AND run_id = ? AND task_id = ? AND map_index = -1
                  AND (state IS NULL OR state IN (?, ?, ?))
                """,
                (
                    TaskInstanceState.RUNNING.value,
                    next_try,
                    now_us,
                    now_us,
                    now_us,
                    owner,
                    os.getpid(),
                    lease_until,
                    now_us,
                    dag_id,
                    run_id,
                    task_id,
                    TaskInstanceState.SCHEDULED.value,
                    TaskInstanceState.QUEUED.value,
                    TaskInstanceState.UP_FOR_RETRY.value,
                ),
            ).rowcount
            if updated != 1:
                raise StateConflictError(f"TaskInstance {task_id} 状态发生并发变化。")
            connection.execute(
                """
                INSERT INTO task_try(
                    dag_id, run_id, task_id, map_index, try_number, state, started_at
                )
                VALUES (?, ?, ?, -1, ?, ?, ?)
                """,
                (
                    dag_id,
                    run_id,
                    task_id,
                    next_try,
                    TaskInstanceState.RUNNING.value,
                    now_us,
                ),
            )
            connection.execute(
                """
                INSERT INTO task_heartbeat(
                    dag_id, run_id, task_id, map_index, try_number, heartbeat_at, worker_pid
                )
                VALUES (?, ?, ?, -1, ?, ?, ?)
                ON CONFLICT(dag_id, run_id, task_id, map_index, try_number)
                DO UPDATE SET heartbeat_at = excluded.heartbeat_at,
                              worker_pid = excluded.worker_pid
                """,
                (dag_id, run_id, task_id, next_try, now_us, os.getpid()),
            )
        return next_try

    def task_retry_at(self, dag_id: str, run_id: str, task_id: str) -> int | None:
        with self._connect() as connection:
            row = connection.execute(
                "SELECT next_retry_at FROM task_instance WHERE dag_id = ? AND run_id = ? AND task_id = ?",
                (dag_id, run_id, task_id),
            ).fetchone()
        return row[0] if row else None

    def task_try_number(self, dag_id: str, run_id: str, task_id: str) -> int:
        with self._connect() as connection:
            row = connection.execute(
                "SELECT try_number FROM task_instance "
                "WHERE dag_id = ? AND run_id = ? AND task_id = ? AND map_index = -1",
                (dag_id, run_id, task_id),
            ).fetchone()
        if row is None:
            raise StateConflictError(f"TaskInstance 不存在: {dag_id}/{run_id}/{task_id}")
        return row[0]

    def renew_task_lease(
        self,
        *,
        dag_id: str,
        run_id: str,
        task_id: str,
        try_number: int,
        owner: str | None = None,
        worker_pid: int | None = None,
        lease_seconds: int = 30,
        now: int | datetime | None = None,
    ) -> bool:
        owner = owner or f"runner-{os.getpid()}"
        worker_pid = os.getpid() if worker_pid is None else worker_pid
        with self._connect() as connection:
            connection.execute("BEGIN IMMEDIATE")
            now_us = timestamp_us(now) if now is not None else _utc_now()
            lease_until = now_us + round(lease_seconds * 1_000_000)
            updated = connection.execute(
                """
                UPDATE task_instance
                SET lease_expires_at = ?, last_heartbeat_at = ?
                WHERE dag_id = ? AND run_id = ? AND task_id = ? AND map_index = -1
                  AND state = ? AND try_number = ?
                  AND executor_id = ? AND worker_pid = ?
                  AND (lease_expires_at IS NULL OR lease_expires_at > ?)
                """,
                (
                    lease_until,
                    now_us,
                    dag_id,
                    run_id,
                    task_id,
                    TaskInstanceState.RUNNING.value,
                    try_number,
                    owner,
                    worker_pid,
                    now_us,
                ),
            ).rowcount
            if updated != 1:
                return False
            connection.execute(
                """
                INSERT INTO task_heartbeat(
                    dag_id, run_id, task_id, map_index, try_number, heartbeat_at, worker_pid
                )
                VALUES (?, ?, ?, -1, ?, ?, ?)
                ON CONFLICT(dag_id, run_id, task_id, map_index, try_number)
                DO UPDATE SET heartbeat_at = excluded.heartbeat_at,
                              worker_pid = excluded.worker_pid
                """,
                (dag_id, run_id, task_id, try_number, now_us, worker_pid),
            )
        return True

    def set_task_try_log_path(
        self,
        dag_id: str,
        run_id: str,
        task_id: str,
        try_number: int,
        log_path: str,
    ) -> None:
        with self._connect() as connection:
            connection.execute(
                """
                UPDATE task_try
                SET log_path = ?
                WHERE dag_id = ? AND run_id = ? AND task_id = ?
                  AND map_index = -1 AND try_number = ?
                """,
                (log_path, dag_id, run_id, task_id, try_number),
            )

    def commit_task_terminal(
        self,
        *,
        dag_id: str,
        run_id: str,
        task_id: str,
        try_number: int,
        xcom_values: dict[str, Any],
        state: TaskInstanceState = TaskInstanceState.SUCCESS,
    ) -> None:
        if state not in {TaskInstanceState.SUCCESS, TaskInstanceState.SKIPPED}:
            raise ValueError("任务终态提交只支持 success 或 skipped。")
        now = _utc_now()
        encoded_xcom = {
            key: _json_dumps_xcom(value) for key, value in xcom_values.items()
        }
        with self._connect() as connection:
            connection.execute("BEGIN")
            updated = connection.execute(
                """
                UPDATE task_instance
                SET state = ?,
                    ended_at = ?,
                    lease_expires_at = NULL,
                    last_heartbeat_at = NULL,
                    executor_id = NULL,
                    worker_pid = NULL
                WHERE dag_id = ? AND run_id = ? AND task_id = ? AND map_index = -1
                  AND state = ? AND try_number = ?
                """,
                (
                    state.value,
                    now,
                    dag_id,
                    run_id,
                    task_id,
                    TaskInstanceState.RUNNING.value,
                    try_number,
                ),
            ).rowcount
            if updated != 1:
                raise StateConflictError(
                    f"TaskInstance {task_id} {state.value} 提交冲突。"
                )
            connection.execute(
                """
                UPDATE task_try
                SET state = ?, ended_at = ?
                WHERE dag_id = ? AND run_id = ? AND task_id = ?
                  AND map_index = -1 AND try_number = ?
                """,
                (
                    state.value,
                    now,
                    dag_id,
                    run_id,
                    task_id,
                    try_number,
                ),
            )
            for key, value_json in encoded_xcom.items():
                connection.execute(
                    """
                    INSERT INTO xcom(dag_id, run_id, task_id, map_index, key, value_json, created_at)
                    VALUES (?, ?, ?, -1, ?, ?, ?)
                    ON CONFLICT(dag_id, run_id, task_id, map_index, key)
                    DO UPDATE SET value_json = excluded.value_json, created_at = excluded.created_at
                    """,
                    (dag_id, run_id, task_id, key, value_json, now),
                )

    def commit_failure(
        self,
        *,
        dag_id: str,
        run_id: str,
        task_id: str,
        try_number: int,
        error: BaseException,
        retries: int,
        retry_delay: timedelta = timedelta(0),
        retry_factor: float = 1.0,
        max_retry_delay: timedelta | None = None,
    ) -> TaskInstanceState:
        now = _utc_now()
        with self._connect() as connection:
            connection.execute("BEGIN IMMEDIATE")
            row = connection.execute(
                "SELECT retry_base FROM task_instance WHERE dag_id = ? AND run_id = ? AND task_id = ? AND map_index = -1",
                (dag_id, run_id, task_id),
            ).fetchone()
            if row is None:
                raise StateConflictError(
                    f"TaskInstance 不存在: {dag_id}/{run_id}/{task_id}"
                )
            attempt = try_number - row[0]
            next_state = (
                TaskInstanceState.UP_FOR_RETRY
                if attempt <= retries
                else TaskInstanceState.FAILED
            )
            next_retry = (
                _retry_at(now, attempt, retry_delay, retry_factor, max_retry_delay)
                if next_state == TaskInstanceState.UP_FOR_RETRY
                else None
            )
            updated = connection.execute(
                """
                UPDATE task_instance
                SET state = ?,
                    ended_at = ?,
                    next_retry_at = ?,
                    lease_expires_at = NULL,
                    last_heartbeat_at = NULL,
                    executor_id = NULL,
                    worker_pid = NULL
                WHERE dag_id = ? AND run_id = ? AND task_id = ? AND map_index = -1
                  AND state = ? AND try_number = ?
                """,
                (
                    next_state.value,
                    now,
                    next_retry,
                    dag_id,
                    run_id,
                    task_id,
                    TaskInstanceState.RUNNING.value,
                    try_number,
                ),
            ).rowcount
            if updated != 1:
                raise StateConflictError(f"TaskInstance {task_id} failure 提交冲突。")
            connection.execute(
                """
                UPDATE task_try
                SET state = ?, ended_at = ?, error_code = ?, error_message = ?, traceback = ?
                WHERE dag_id = ? AND run_id = ? AND task_id = ?
                  AND map_index = -1 AND try_number = ?
                """,
                (
                    TaskInstanceState.FAILED.value,
                    now,
                    getattr(error, "error_code", type(error).__name__),
                    str(error),
                    "".join(traceback.format_exception(error)),
                    dag_id,
                    run_id,
                    task_id,
                    try_number,
                ),
            )
        return next_state

    def recover_orphaned_task(
        self,
        *,
        dag_id: str,
        run_id: str,
        task_id: str,
        retries: int,
        now: int | datetime | None = None,
        retry_delay: timedelta = timedelta(0),
        retry_factor: float = 1.0,
        max_retry_delay: timedelta | None = None,
        worker_exit: tuple[int, int] | None = None,
        expected_try_number: int | None = None,
    ) -> TaskInstanceState | None:
        current = timestamp_us(now) if now is not None else _utc_now()
        with self._connect() as connection:
            connection.execute("BEGIN IMMEDIATE")
            row = connection.execute(
                """
                SELECT state, try_number, lease_expires_at, retry_base, worker_pid
                FROM task_instance
                WHERE dag_id = ? AND run_id = ? AND task_id = ? AND map_index = -1
                """,
                (dag_id, run_id, task_id),
            ).fetchone()
            if row is None:
                raise StateConflictError(
                    f"TaskInstance 不存在: {dag_id}/{run_id}/{task_id}"
                )
            state, try_number, lease_expires_at, retry_base, worker_pid = row
            if state != TaskInstanceState.RUNNING.value:
                return None
            if expected_try_number is not None and try_number != expected_try_number:
                return None
            if worker_exit is not None:
                exited_pid, exitcode = worker_exit
                if worker_pid != exited_pid:
                    return None
                message = f"Worker 在提交任务结果前退出，exitcode={exitcode}。"
            else:
                if (
                    lease_expires_at is None
                    or lease_expires_at > current
                ):
                    return None
                message = "Task lease expired before success/failure commit."
            next_state = (
                TaskInstanceState.UP_FOR_RETRY
                if int(try_number) - retry_base <= retries
                else TaskInstanceState.FAILED
            )
            next_retry = (
                _retry_at(
                    current,
                    int(try_number) - retry_base,
                    retry_delay,
                    retry_factor,
                    max_retry_delay,
                )
                if next_state == TaskInstanceState.UP_FOR_RETRY
                else None
            )
            updated = connection.execute(
                """
                UPDATE task_instance
                SET state = ?,
                    ended_at = ?,
                    next_retry_at = ?,
                    lease_expires_at = NULL,
                    last_heartbeat_at = NULL,
                    executor_id = NULL,
                    worker_pid = NULL
                WHERE dag_id = ? AND run_id = ? AND task_id = ? AND map_index = -1
                  AND state = ? AND try_number = ? AND lease_expires_at IS ?
                """,
                (
                    next_state.value,
                    current,
                    next_retry,
                    dag_id,
                    run_id,
                    task_id,
                    TaskInstanceState.RUNNING.value,
                    try_number,
                    lease_expires_at,
                ),
            ).rowcount
            if updated != 1:
                raise StateConflictError(f"TaskInstance {task_id} orphan 恢复冲突。")
            connection.execute(
                """
                UPDATE task_try
                SET state = ?, ended_at = ?, error_code = ?, error_message = ?
                WHERE dag_id = ? AND run_id = ? AND task_id = ?
                  AND map_index = -1 AND try_number = ?
                """,
                (
                    TaskInstanceState.FAILED.value,
                    current,
                    "TASK_PROCESS_LOST",
                    message,
                    dag_id,
                    run_id,
                    task_id,
                    try_number,
                ),
            )
            connection.execute(
                """
                INSERT INTO audit_log(action, dag_id, run_id, task_id, payload_json, created_at)
                VALUES (?, ?, ?, ?, ?, ?)
                """,
                (
                    "task_process_lost",
                    dag_id,
                    run_id,
                    task_id,
                    json.dumps(
                        {
                            "try_number": try_number,
                            "lease_expires_at": lease_expires_at,
                            "next_state": next_state.value,
                        },
                        ensure_ascii=False,
                    ),
                    current,
                ),
            )
        return next_state

    def recover_orphaned_tasks_for_run(
        self,
        *,
        dag: Any,
        run_id: str,
        now: int | datetime | None = None,
    ) -> dict[str, RecoveredTask]:
        current = timestamp_us(now) if now is not None else _utc_now()
        with self._connect() as connection:
            expired = connection.execute(
                "SELECT task_id, try_number, worker_pid FROM task_instance "
                "WHERE dag_id = ? AND run_id = ? AND map_index = -1 AND state = 'running' "
                "AND lease_expires_at <= ?",
                (dag.dag_id, run_id, current),
            ).fetchall()
        recovered = {}
        for task_id, try_number, worker_pid in expired:
            if task_id not in dag.task_dict:
                continue
            task = dag.get_task(task_id)
            delay, factor, maximum = task_retry_settings(dag, task)
            state = self.recover_orphaned_task(
                dag_id=dag.dag_id,
                run_id=run_id,
                task_id=task_id,
                retries=_task_retries(dag, task),
                now=current,
                retry_delay=delay,
                retry_factor=factor,
                max_retry_delay=maximum,
                expected_try_number=try_number,
            )
            if state is not None:
                recovered[task_id] = RecoveredTask(try_number, worker_pid, state)
        return recovered

    def mark_task_terminal(
        self,
        dag_id: str,
        run_id: str,
        task_id: str,
        state: TaskInstanceState,
    ) -> None:
        if state not in {
            TaskInstanceState.UPSTREAM_FAILED,
            TaskInstanceState.SKIPPED,
        }:
            raise ValueError("mark_task_terminal 只用于 upstream_failed/skipped。")
        now = _utc_now()
        with self._connect() as connection:
            connection.execute(
                """
                UPDATE task_instance
                SET state = ?, ended_at = ?, next_retry_at = NULL
                WHERE dag_id = ? AND run_id = ? AND task_id = ? AND map_index = -1
                  AND (state IS NULL OR state IN ('scheduled', 'queued', 'up_for_retry'))
                """,
                (state.value, now, dag_id, run_id, task_id),
            )

    def fail_worker_startup(
        self,
        dag_id: str,
        run_id: str,
        task_id: str,
        *,
        message: str,
        log_path: str | None,
        previous_try_number: int,
    ) -> None:
        now = _utc_now()
        with self._connect() as connection:
            connection.execute("BEGIN IMMEDIATE")
            row = connection.execute(
                "SELECT t.state, t.try_number FROM task_instance t "
                "JOIN dag_run r USING (dag_id, run_id) "
                "WHERE t.dag_id = ? AND t.run_id = ? AND t.task_id = ? AND t.map_index = -1 "
                "AND r.state IN ('queued', 'running')",
                (dag_id, run_id, task_id),
            ).fetchone()
            if row is None or row[1] != previous_try_number or row[0] not in (
                None,
                "queued",
                "scheduled",
                "up_for_retry",
            ):
                return
            attempt = row[1] + 1
            connection.execute(
                "UPDATE task_instance SET state = 'failed', try_number = ?, ended_at = ?, next_retry_at = NULL "
                "WHERE dag_id = ? AND run_id = ? AND task_id = ? AND map_index = -1",
                (attempt, now, dag_id, run_id, task_id),
            )
            connection.execute(
                "INSERT INTO task_try(dag_id, run_id, task_id, map_index, try_number, state, started_at, ended_at, log_path, error_code, error_message) "
                "VALUES (?, ?, ?, -1, ?, 'failed', ?, ?, ?, 'WORKER_STARTUP_FAILED', ?)",
                (dag_id, run_id, task_id, attempt, now, now, log_path, message),
            )

    def pull_xcom(
        self,
        dag_id: str,
        run_id: str,
        task_id: str,
        key: str,
    ) -> Any:
        with self._connect() as connection:
            row = connection.execute(
                """
                SELECT value_json FROM xcom
                WHERE dag_id = ? AND run_id = ? AND task_id = ? AND map_index = -1 AND key = ?
                """,
                (dag_id, run_id, task_id, key),
            ).fetchone()
        if row is None:
            raise KeyError(f"XCom 不存在: {dag_id}/{run_id}/{task_id}/{key}")
        return json.loads(row[0])

    def latest_task_log_path(
        self, dag_id: str, run_id: str, task_id: str
    ) -> str | None:
        with self._connect() as connection:
            row = connection.execute(
                """
                SELECT log_path FROM task_try
                WHERE dag_id = ? AND run_id = ? AND task_id = ? AND map_index = -1
                ORDER BY try_number DESC
                LIMIT 1
                """,
                (dag_id, run_id, task_id),
            ).fetchone()
        return None if row is None else row[0]

    def acquire_scheduler_lease(
        self,
        *,
        owner: str,
        lease_seconds: int = 30,
        now: int | datetime | None = None,
    ) -> SchedulerLeaseResult:
        with self._connect() as connection:
            connection.execute("BEGIN IMMEDIATE")
            current = timestamp_us(now) if now is not None else _utc_now()
            expires_us = current + round(lease_seconds * 1_000_000)
            row = connection.execute(
                """
                SELECT owner, lease_expires_at
                FROM scheduler_lease
                WHERE lease_id = 'singleton'
                """
            ).fetchone()
            if row is None:
                connection.execute(
                    """
                    INSERT INTO scheduler_lease(lease_id, owner, lease_expires_at, updated_at)
                    VALUES ('singleton', ?, ?, ?)
                    """,
                    (owner, expires_us, current),
                )
                return SchedulerLeaseResult(True, owner, expires_us)
            existing_owner, existing_expires = row
            if (
                existing_owner != owner
                and existing_expires > current
            ):
                return SchedulerLeaseResult(False, existing_owner, existing_expires)
            connection.execute(
                """
                UPDATE scheduler_lease
                SET owner = ?, lease_expires_at = ?, updated_at = ?
                WHERE lease_id = 'singleton'
                """,
                (owner, expires_us, current),
            )
            return SchedulerLeaseResult(True, owner, expires_us)

    def renew_scheduler_lease(
        self, *, owner: str, lease_seconds: int, now: int | datetime | None = None
    ) -> bool:
        with self._connect() as connection:
            connection.execute("BEGIN IMMEDIATE")
            current = timestamp_us(now) if now is not None else _utc_now()
            updated = connection.execute(
                "UPDATE scheduler_lease SET lease_expires_at = ?, updated_at = ? "
                "WHERE lease_id = 'singleton' AND owner = ? AND lease_expires_at > ?",
                (
                    current + round(lease_seconds * 1_000_000),
                    current,
                    owner,
                    current,
                ),
            ).rowcount
        return updated == 1

    def release_scheduler_lease(self, *, owner: str) -> None:
        with self._connect() as connection:
            connection.execute(
                "DELETE FROM scheduler_lease WHERE lease_id = 'singleton' AND owner = ?",
                (owner,),
            )

    def reconcile_removed_sources(
        self, root: Path, present: set[str], scheduler_fence: SchedulerFence,
        dag_id: str | None = None,
    ) -> None:
        from easyflow._internal.dag_parser import (
            DagSourceChanged,
            inspect_remaining_definitions,
        )

        root = root.resolve()
        with self._connect() as connection:
            rows = connection.execute(
                "SELECT r.dag_id, r.run_id, r.definition_hash, d.file_path FROM dag_run r "
                "JOIN dag_definition d ON r.dag_id=d.dag_id "
                "WHERE r.state IN ('queued','running') AND d.file_path IS NOT NULL"
            ).fetchall()
        checks: dict[Path, Callable[[str], bool] | None] = {}
        for name, run_id, digest, file_path in rows:
            if name in present or (dag_id is not None and name != dag_id):
                continue
            path = Path(file_path)
            if not path.is_relative_to(root) or any(
                part.startswith(".") or part == "__pycache__" for part in path.relative_to(root).parts
            ):
                continue
            with self.run_lock(name, run_id) as acquired:
                if not acquired:
                    continue
                if path not in checks:
                    try:
                        checks[path] = inspect_remaining_definitions(path)
                    except (OSError, RuntimeError, DagSourceChanged):
                        checks[path] = None
                check = checks[path]
                if check is None:
                    continue
                self.fail_dag_run_definition_changed(
                    dag_id=name, run_id=run_id, expected_hash=digest,
                    actual_hash="<missing>", scheduler_fence=scheduler_fence,
                    missing_source=(path, check),
                )

    def fail_dag_run_definition_changed(
        self,
        *,
        dag_id: str,
        run_id: str,
        expected_hash: str | None,
        actual_hash: str,
        scheduler_fence: SchedulerFence | None = None,
        missing_source: tuple[Path, Callable[[str], bool]] | None = None,
    ) -> bool:
        """结束定义失配运行；仍有运行中任务持有租约时返回 False，等待再次扫描。"""
        payload = {
            "expected_hash": expected_hash,
            "actual_hash": actual_hash,
            "error_code": "DAG_DEFINITION_CHANGED",
        }
        with self._connect() as connection:
            connection.execute("BEGIN IMMEDIATE")
            _assert_scheduler_lease(connection, scheduler_fence)
            if missing_source is not None:
                path, confirmed_missing = missing_source
                current_path = connection.execute(
                    "SELECT file_path FROM dag_definition WHERE dag_id=?", (dag_id,)
                ).fetchone()
                if current_path != (str(path),):
                    return False
                try:
                    if not confirmed_missing(dag_id):
                        return False
                except (OSError, RuntimeError):
                    return False
            now = _utc_now()
            # 使用持久化任务列表，覆盖新定义中已删除的任务；只终止失效租约。
            expired = connection.execute(
                "SELECT task_id, map_index, try_number FROM task_instance "
                "WHERE dag_id = ? AND run_id = ? AND state = 'running' "
                "AND lease_expires_at <= ?",
                (dag_id, run_id, now),
            ).fetchall()
            for task_id, map_index, try_number in expired:
                connection.execute(
                    "UPDATE task_try SET state = 'failed', ended_at = ?, "
                    "error_code = 'DAG_DEFINITION_CHANGED', error_message = ? "
                    "WHERE dag_id = ? AND run_id = ? AND task_id = ? "
                    "AND map_index = ? AND try_number = ?",
                    (
                        now,
                        "任务租约已过期且 DAG 定义已改变。",
                        dag_id,
                        run_id,
                        task_id,
                        map_index,
                        try_number,
                    ),
                )
                connection.execute(
                    "UPDATE task_instance SET state = 'failed', ended_at = ?, "
                    "next_retry_at = NULL, lease_expires_at = NULL, "
                    "last_heartbeat_at = NULL, executor_id = NULL, worker_pid = NULL "
                    "WHERE dag_id = ? AND run_id = ? AND task_id = ? AND map_index = ?",
                    (now, dag_id, run_id, task_id, map_index),
                )
            # 活跃任务仍可提交结果；保持运行可扫描，待任务结束或租约失效后再失败。
            if connection.execute(
                "SELECT 1 FROM task_instance WHERE dag_id = ? AND run_id = ? "
                "AND state = 'running' LIMIT 1",
                (dag_id, run_id),
            ).fetchone():
                return False
            updated = connection.execute(
                """
                UPDATE dag_run
                SET state = ?, end_date = ?
                WHERE dag_id = ? AND run_id = ? AND state NOT IN (?, ?)
                """,
                (
                    DagRunState.FAILED.value,
                    now,
                    dag_id,
                    run_id,
                    DagRunState.SUCCESS.value,
                    DagRunState.FAILED.value,
                ),
            ).rowcount
            if not updated:
                return False
            connection.execute(
                """
                INSERT INTO audit_log(action, dag_id, run_id, payload_json, created_at)
                VALUES (?, ?, ?, ?, ?)
                """,
                (
                    "dag_definition_changed",
                    dag_id,
                    run_id,
                    json.dumps(payload, ensure_ascii=False),
                    now,
                ),
            )
        return True

    def preview_clear_task_instances(
        self,
        *,
        dag_id: str,
        run_id: str,
        task_ids: list[str] | None = None,
    ) -> ClearTaskResult:
        with self._connect() as connection:
            connection.execute("BEGIN")
            return self._check_clear(connection, dag_id, run_id, task_ids, dry_run=True)

    def clear_task_instances(
        self,
        *,
        dag_id: str,
        run_id: str,
        task_ids: list[str] | None = None,
        actor: str = "cli",
        reason: str = "",
        check_definition: Callable[[], object] | None = None,
    ) -> ClearTaskResult:
        # 执行器在读取任务状态并派发时持有同一把锁，避免依据旧状态派发。
        with self.run_lock(dag_id, run_id) as acquired, self._connect() as connection:
            connection.execute("BEGIN IMMEDIATE")
            plan = self._check_clear(
                connection,
                dag_id,
                run_id,
                task_ids,
                dry_run=False,
                run_lock_busy=not acquired,
            )
            to_clear = plan.to_clear
            if plan.blocked or not to_clear:
                return plan
            if check_definition is not None:
                check_definition()
            # 保留本次清理即将覆盖的失败时刻，定义失配已有独立审计记录。
            connection.execute(
                """
                INSERT INTO audit_log(action, dag_id, run_id, created_at)
                SELECT 'dag_run_failed', r.dag_id, r.run_id, r.end_date
                FROM dag_run r
                WHERE r.dag_id = ? AND r.run_id = ? AND r.state = 'failed'
                  AND r.end_date IS NOT NULL AND NOT EXISTS (
                    SELECT 1 FROM audit_log e
                    WHERE e.dag_id = r.dag_id AND e.run_id = r.run_id
                      AND e.created_at = r.end_date
                      AND e.action IN ('dag_definition_changed', 'dag_run_failed')
                  )
                """,
                (dag_id, run_id),
            )
            now = _utc_now()
            payload = {"actor": actor, "reason": reason, "task_ids": to_clear}
            placeholders = ",".join("?" for _ in to_clear)
            params = [dag_id, run_id, *to_clear]
            connection.execute(
                f"""
                DELETE FROM xcom
                WHERE dag_id = ? AND run_id = ? AND task_id IN ({placeholders})
                """,
                params,
            )
            connection.execute(
                f"""
                UPDATE task_instance
                SET state = NULL,
                    retry_base = try_number,
                    queued_at = NULL,
                    started_at = NULL,
                    ended_at = NULL,
                    next_retry_at = NULL,
                    executor_id = NULL,
                    worker_pid = NULL,
                    lease_expires_at = NULL,
                    last_heartbeat_at = NULL
                WHERE dag_id = ? AND run_id = ? AND task_id IN ({placeholders})
                """,
                params,
            )
            connection.execute(
                """
                UPDATE dag_run
                SET state = ?, end_date = NULL
                WHERE dag_id = ? AND run_id = ? AND state IN (?, ?)
                """,
                (
                    DagRunState.QUEUED.value,
                    dag_id,
                    run_id,
                    DagRunState.SUCCESS.value,
                    DagRunState.FAILED.value,
                ),
            )
            connection.execute(
                """
                INSERT INTO audit_log(action, dag_id, run_id, payload_json, created_at)
                VALUES (?, ?, ?, ?, ?)
                """,
                (
                    "tasks_clear",
                    dag_id,
                    run_id,
                    json.dumps(payload, ensure_ascii=False),
                    now,
                ),
            )
        return plan

    def list_audit_actions(self) -> list[tuple[str, str | None, str | None]]:
        with self._connect() as connection:
            rows = connection.execute(
                """
                SELECT action, dag_id, run_id
                FROM audit_log
                ORDER BY audit_id
                """
            ).fetchall()
        return [(row[0], row[1], row[2]) for row in rows]

    def _check_clear(
        self,
        connection: sqlite3.Connection,
        dag_id: str,
        run_id: str,
        task_ids: list[str] | None,
        *,
        dry_run: bool,
        run_lock_busy: bool = False,
    ) -> ClearTaskResult:
        run = connection.execute(
            "SELECT state FROM dag_run WHERE dag_id = ? AND run_id = ?", (dag_id, run_id)
        ).fetchone()
        if run is None:
            raise ValueError(f"DagRun 不存在: {dag_id}/{run_id}")
        if task_ids == []:
            return ClearTaskResult([], [], dry_run)
        query = """
            SELECT task_id, state
            FROM task_instance
            WHERE dag_id = ? AND run_id = ?
        """
        params: list[Any] = [dag_id, run_id]
        if task_ids is not None:
            placeholders = ",".join("?" for _ in task_ids)
            query += f" AND task_id IN ({placeholders})"
            params.extend(task_ids)
        query += " ORDER BY task_id"
        rows = connection.execute(query, params).fetchall()
        if task_ids is not None:
            missing = set(task_ids) - {task_id for task_id, _ in rows}
            if missing:
                return ClearTaskResult(
                    [],
                    [
                        ClearBlockedTask(task_id, None, "任务不存在。")
                        for task_id in sorted(missing)
                    ],
                    dry_run,
                )
        allowed = {"success", "failed", "upstream_failed", "skipped", "up_for_retry"}
        to_clear = [task_id for task_id, state in rows if state in allowed]
        blocked = [
            ClearBlockedTask(task_id, state, "只允许 clear 终态或 up_for_retry 任务。")
            for task_id, state in rows
            if state not in allowed
        ]
        if to_clear and not blocked:
            dispatched = connection.execute(
                "SELECT task_id FROM task_instance WHERE dag_id = ? AND run_id = ? "
                "AND (state = 'running' OR (state = 'queued' AND ? IN ('queued', 'running'))) "
                "ORDER BY task_id LIMIT 1",
                (dag_id, run_id, run[0]),
            ).fetchone()
            if dispatched:
                reason = (
                    f"任务 {dispatched[0]!r} 已入队或正在运行，清理可能移除其输入。"
                )
            else:
                reason = self._clear_capacity_reason(connection, dag_id, run_id)
                if reason is None and run_lock_busy:
                    reason = "该运行正在调度任务，请稍后重新预览。"
            if reason:
                blocked = [
                    ClearBlockedTask(task_id, state, reason) for task_id, state in rows
                ]
        return ClearTaskResult(to_clear, blocked, dry_run)

    def _clear_capacity_reason(
        self, connection: sqlite3.Connection, dag_id: str, run_id: str
    ) -> str | None:
        run = connection.execute(
            "SELECT state, run_type, backfill_id, backfill_max_active_runs "
            "FROM dag_run WHERE dag_id = ? AND run_id = ?",
            (dag_id, run_id),
        ).fetchone()
        if run is None or run[0] not in ("success", "failed"):
            return None
        _, run_type, backfill_id, limit = run
        if run_type == "backfill":
            if limit is None:
                # 旧运行没有该列的值，沿用 backfill 元数据中的上限。
                limit_row = connection.execute(
                    "SELECT max_active_runs FROM backfill WHERE dag_id = ? AND backfill_id = ?",
                    (dag_id, backfill_id),
                ).fetchone()
                limit = limit_row[0] if limit_row else None
            elif limit < 1:
                return None
            if limit is None:
                return None
            active = connection.execute(
                "SELECT COUNT(*) FROM dag_run WHERE dag_id = ? "
                "AND run_type = 'backfill' AND backfill_id = ? "
                "AND state IN ('queued', 'running')",
                (dag_id, backfill_id),
            ).fetchone()[0]
            group = f"backfill {backfill_id!r}"
        else:
            limit_row = connection.execute(
                "SELECT max_active_runs FROM dag_definition WHERE dag_id = ?",
                (dag_id,),
            ).fetchone()
            limit = limit_row[0] if limit_row else 1
            active = connection.execute(
                "SELECT COUNT(*) FROM dag_run WHERE dag_id = ? AND run_type != 'backfill' "
                "AND state IN ('queued', 'running')",
                (dag_id,),
            ).fetchone()[0]
            group = "DAG"
        return f"{group} 已达到 max_active_runs={limit}。" if active >= limit else None

    @contextmanager
    def _connect(self, *, repair: bool = False) -> Iterator[sqlite3.Connection]:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with closing(sqlite3.connect(self.path)) as connection, connection:
            connection.execute("PRAGMA foreign_keys=ON")
            version = connection.execute("PRAGMA user_version").fetchone()[0]
            # 显式建库命令也可恢复缺失的表或索引。
            if version < _SCHEMA_VERSION or (repair and version == _SCHEMA_VERSION):
                connection.execute("PRAGMA foreign_keys=OFF")
                _migrate_schema(connection)
                connection.commit()
                connection.execute("PRAGMA foreign_keys=ON")
            yield connection


def _migrate_schema(connection: sqlite3.Connection) -> None:
    # 新库的 WAL 切换与并发打开连接可能冲突，等待其他连接完成初始化。
    deadline = time.monotonic() + 5
    while connection.execute("PRAGMA journal_mode").fetchone()[0] != "wal":
        try:
            connection.execute("PRAGMA journal_mode=WAL").fetchone()
        except sqlite3.OperationalError as exc:
            if (
                exc.sqlite_errorcode != sqlite3.SQLITE_BUSY
                or time.monotonic() >= deadline
            ):
                raise
            time.sleep(0.02)
        else:
            break

    # 建表、兼容列及版本标记在同一写事务内完成。
    connection.executescript("BEGIN IMMEDIATE;\n" + SCHEMA)
    columns = {row[1] for row in connection.execute("PRAGMA table_info(dag_run)")}
    if "backfill_max_active_runs" not in columns:
        connection.execute(
            "ALTER TABLE dag_run ADD COLUMN backfill_max_active_runs INTEGER"
        )
    columns = {
        row[1] for row in connection.execute("PRAGMA table_info(dag_definition)")
    }
    if "max_active_runs" not in columns:
        connection.execute(
            "ALTER TABLE dag_definition ADD COLUMN max_active_runs INTEGER NOT NULL DEFAULT 1"
        )
    columns = {row[1] for row in connection.execute("PRAGMA table_info(task_instance)")}
    restore_retry_baselines = "retry_base" not in columns
    if restore_retry_baselines:
        connection.execute(
            "ALTER TABLE task_instance ADD COLUMN retry_base INTEGER NOT NULL DEFAULT 0"
        )
    if connection.execute("PRAGMA user_version").fetchone()[0] < 4:
        migrate_timestamps(connection)
        # 旧 CLI 批次元数据的 NULL 表示默认串行，独立创建且未登记批次的运行保留原策略。
        connection.execute(
            "UPDATE dag_run SET backfill_max_active_runs=1 WHERE run_type='backfill' "
            "AND (backfill_max_active_runs IS NULL OR backfill_max_active_runs=-1) "
            "AND EXISTS (SELECT 1 FROM backfill b WHERE b.backfill_id=dag_run.backfill_id "
            "AND b.dag_id=dag_run.dag_id AND b.max_active_runs IS NULL)"
        )
        connection.execute("UPDATE backfill SET max_active_runs=1 WHERE max_active_runs IS NULL")
        if connection.execute("SELECT 1 FROM sqlite_master WHERE name='web_session' AND type='table'").fetchone():
            connection.execute("UPDATE web_session SET expires_at=expires_at * 1000000")
    if restore_retry_baselines:
        _restore_retry_baselines(connection)
    connection.execute(f"PRAGMA user_version = {_SCHEMA_VERSION}")


@dataclass(frozen=True)
class DagRunRecord:
    dag_id: str
    run_id: str
    run_type: str
    logical_date: int
    data_interval_start: int
    data_interval_end: int
    state: str
    definition_hash: str | None
    conf_json: str | None


@dataclass(frozen=True)
class PreviousTaskRecord:
    exists: bool
    run_id: str | None
    state: TaskInstanceState | None
    run_state: DagRunState | None = None


@dataclass(frozen=True)
class RecoveredTask:
    try_number: int
    worker_pid: int | None
    state: TaskInstanceState


@dataclass(frozen=True)
class SchedulerLeaseResult:
    acquired: bool
    owner: str
    lease_expires_at: int


@dataclass(frozen=True)
class ClearBlockedTask:
    task_id: str
    state: str | None
    reason: str


@dataclass(frozen=True)
class ClearTaskResult:
    to_clear: list[str]
    blocked: list[ClearBlockedTask]
    dry_run: bool


def _has_task_capacity(
    connection: sqlite3.Connection, now: int, *, reserved: bool = False
) -> bool:
    # 启动、运行和退出中的同一个 Worker 只占一份容量。已预留者领取时
    # 只与实际运行任务比较，降低上限后仍能逐一领取，不会相互等待。
    occupied = (
        "SELECT dag_id, run_id, task_id FROM task_instance WHERE state='running' "
        "AND (lease_expires_at IS NULL OR lease_expires_at > :now)"
    )
    if not reserved:
        occupied += " UNION SELECT dag_id, run_id, task_id FROM worker_slot WHERE expires_at > :now"
    return bool(connection.execute(
        "SELECT COUNT(*) < COALESCE((SELECT value FROM runtime_config "
        f"WHERE key='parallelism'), 1) FROM ({occupied})", {"now": now},
    ).fetchone()[0])


def _assert_scheduler_lease(
    connection: sqlite3.Connection, fence: SchedulerFence | None
) -> None:
    if fence is None:
        return
    current = max(
        _utc_now(),
        fence.started_at + round((time.monotonic() - fence.started_monotonic) * 1_000_000),
    )
    row = connection.execute(
        "SELECT 1 FROM scheduler_lease WHERE lease_id = 'singleton' AND owner = ? AND lease_expires_at > ?",
        (fence.owner, current),
    ).fetchone()
    if row is None:
        raise SchedulerLeaseLost("scheduler lease 已丢失，停止调度。")


def _restore_retry_baselines(connection: sqlite3.Connection) -> None:
    rows = connection.execute(
        "SELECT dag_id, run_id, payload_json, created_at FROM audit_log "
        "WHERE action = 'tasks_clear' ORDER BY audit_id"
    ).fetchall()
    for dag_id, run_id, payload_json, cleared_at in rows:
        try:
            payload = json.loads(payload_json)
        except (TypeError, ValueError):
            continue
        if not isinstance(payload, dict) or not isinstance(
            payload.get("task_ids"), list
        ):
            continue
        for task_id in payload["task_ids"]:
            if not isinstance(task_id, str):
                continue
            row = connection.execute(
                "SELECT COALESCE(MAX(try_number), 0) FROM task_try "
                "WHERE dag_id = ? AND run_id = ? AND task_id = ? AND map_index = -1 "
                "AND COALESCE(started_at, ended_at) <= ?",
                (dag_id, run_id, task_id, cleared_at),
            ).fetchone()
            connection.execute(
                "UPDATE task_instance SET retry_base = ? "
                "WHERE dag_id = ? AND run_id = ? AND task_id = ? AND map_index = -1",
                (row[0], dag_id, run_id, task_id),
            )
    connection.execute(
        "UPDATE task_instance SET retry_base = try_number "
        "WHERE state IS NULL AND try_number > 0 AND retry_base = 0"
    )


def task_retry_settings(
    dag: Any, task: Any
) -> tuple[timedelta, float, timedelta | None]:
    delay = (
        task.retry_delay
        if task.retry_delay is not None
        else dag.default_args.get("retry_delay", timedelta(0))
    )
    maximum = (
        task.max_retry_delay
        if task.max_retry_delay is not None
        else dag.default_args.get("max_retry_delay")
    )
    backoff = task.retry_exponential_backoff
    factor = 2.0 if backoff is True else max(1.0, float(backoff or 1))
    return delay or timedelta(0), factor, maximum


def _retry_at(
    current: int,
    attempt: int,
    delay: timedelta,
    factor: float,
    maximum: timedelta | None,
) -> int:
    microsecond = timedelta(microseconds=1)
    limit = timestamp_us(datetime.max.replace(tzinfo=UTC)) - current
    if maximum is not None:
        limit = min(limit, maximum // microsecond)
    base = delay // microsecond
    try:
        elapsed = base if factor == 1 else base * factor ** max(0, attempt - 1)
    except OverflowError:
        elapsed = limit
    return current + round(max(0, min(elapsed, limit)))


def _json_dumps_xcom(value: Any) -> str:
    encoded = encode_xcom(value)
    byte_count = len(encoded)
    if byte_count > MAX_XCOM_BYTES:
        raise XComValueTooLargeError(f"XCom value exceeds {MAX_XCOM_BYTES} bytes.")
    return encoded.decode("utf-8")


def _task_retries(dag: Any, task: Any) -> int:
    value = task.retries
    if value is None:
        value = dag.default_args.get("retries", 0)
    return int(value or 0)
