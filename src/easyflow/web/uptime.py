from __future__ import annotations

import sqlite3
from bisect import bisect_left, bisect_right
from datetime import UTC, datetime
from itertools import pairwise
from pathlib import Path

from easyflow._time import timestamp_us

SLOT_US = 30 * 60 * 1_000_000
DAY_US = 24 * 60 * 60 * 1_000_000

# 两个查询使用同一运行级失败来源。旧版可能在一次清理前重复记定义失配审计。
_RUN_FAILURES = """
    run_failures AS (
        SELECT a.dag_id, a.run_id, a.created_at AS ended_at, r.state AS run_state,
            CASE WHEN r.start_date <= a.created_at
                THEN r.start_date END AS started_at,
            CASE WHEN a.action = 'dag_definition_changed'
                THEN 'DAG_DEFINITION_CHANGED' END AS error_code,
            CASE WHEN a.action = 'dag_definition_changed'
                THEN '运行未能继续，DAG 源码或本地依赖已改变。' END AS error_message
        FROM failure_dags d CROSS JOIN audit_log a ON a.dag_id = d.dag_id
        CROSS JOIN dag_run r ON r.dag_id = a.dag_id AND r.run_id = a.run_id
        WHERE a.action IN ('dag_definition_changed', 'dag_run_failed')
            AND COALESCE(a.created_at, 1e100) >= :start
            AND a.created_at < :end
            AND (a.action = 'dag_run_failed' OR COALESCE((
                SELECT p.action FROM audit_log p
                WHERE p.dag_id = a.dag_id AND p.run_id = a.run_id AND p.audit_id < a.audit_id
                    AND p.action IN ('dag_definition_changed', 'tasks_clear')
                ORDER BY p.audit_id DESC LIMIT 1
            ), 'tasks_clear') = 'tasks_clear')
        UNION ALL
        SELECT r.dag_id, r.run_id, r.end_date, r.state, r.start_date, NULL, NULL
        FROM failure_dags d CROSS JOIN dag_run r ON r.dag_id = d.dag_id
        WHERE r.state = 'failed' AND r.end_date IS NOT NULL
            AND COALESCE(r.end_date, 1e100) >= :start
            AND r.end_date < :end
            AND NOT EXISTS (
                SELECT 1 FROM audit_log e
                WHERE e.dag_id = r.dag_id AND e.run_id = r.run_id
                    AND e.created_at = r.end_date
                    AND e.action IN ('dag_definition_changed', 'dag_run_failed')
            )
    )
"""


def workflow_uptime(
    database: Path,
    *,
    dag_ids: list[str],
    start_at: int | str | datetime | None = None,
    end_at: int | str | datetime | None = None,
    lookback_hours: int | None = None,
    granularity: str = "half_hour",
    day_boundaries: list[int] | None = None,
    now: datetime | None = None,
) -> dict:
    """按实际执行区间和失败事件聚合；返回规模仅与工作流数和格子数有关。"""
    if not dag_ids or len(dag_ids) > 100 or any(not item for item in dag_ids):
        raise ValueError("请选择 1 到 100 个工作流。")
    as_of = timestamp_us(now if now is not None else datetime.now(UTC))
    if lookback_hours is not None:
        if type(lookback_hours) is not int or not 1 <= lookback_hours <= 168:
            raise ValueError("最近小时数必须为 1 到 168 的整数。")
        if start_at is not None or end_at is not None or granularity != "half_hour":
            raise ValueError("最近小时不能与固定起止时间或按天汇总混用。")
        end_at = as_of
        start_at = as_of - lookback_hours * 3_600_000_000
    if start_at is None or end_at is None:
        raise ValueError("请选择最近小时数，或同时提供起止时间。")
    start, end = timestamp_us(start_at), timestamp_us(end_at)
    if day_boundaries is not None and granularity != "day":
        raise ValueError("只有按天汇总支持传入日期边界。")
    if lookback_hours is not None:
        first = (start // SLOT_US + 1) * SLOT_US
        boundaries = [start, *range(first, end, SLOT_US), end]
    elif granularity == "half_hour":
        if not 0 < end - start <= 50 * SLOT_US or (end - start) % SLOT_US:
            raise ValueError("uptime 范围必须是正的半小时倍数，且不超过 25 小时。")
        boundaries = list(range(start, end + 1, SLOT_US))
    elif granularity == "day":
        if day_boundaries is None:
            if not 0 < end - start <= 31 * DAY_US or (end - start) % DAY_US:
                raise ValueError("请传入 1 至 31 天各自的时间戳边界。")
            boundaries = list(range(start, end + 1, DAY_US))
        else:
            boundaries = day_boundaries
            if (not 2 <= len(boundaries) <= 32 or boundaries[0] != start or boundaries[-1] != end
                    or any(type(stamp) is not int for stamp in boundaries)
                    or any(not 0 < right-left <= 2*DAY_US for left, right in pairwise(boundaries))):
                raise ValueError("日期边界必须递增，覆盖指定范围，且最多 31 天。")
    else:
        raise ValueError("uptime 粒度必须为 half_hour 或 day。")
    current_position = None
    if start <= as_of < end or lookback_hours is not None:
        current_position = min(len(boundaries) - 2, bisect_right(boundaries, as_of) - 1)
    ids = list(dict.fromkeys(dag_ids))
    with sqlite3.connect(database) as connection:
        connection.row_factory = sqlite3.Row
        connection.create_function(
            "uptime_slot",
            1,
            lambda stamp: bisect_right(boundaries, stamp) - 1,
            deterministic=True,
        )
        connection.create_function(
            "uptime_stop",
            1,
            lambda stamp: bisect_left(boundaries, stamp),
            deterministic=True,
        )
        connection.execute("BEGIN")
        connection.execute("CREATE TEMP TABLE uptime_ids (dag_id TEXT PRIMARY KEY)")
        connection.executemany(
            "INSERT INTO uptime_ids VALUES (?)", ((item,) for item in ids)
        )
        connection.execute("CREATE TEMP TABLE uptime_slots (position INTEGER PRIMARY KEY)")
        connection.executemany(
            "INSERT INTO uptime_slots VALUES (?)", ((i,) for i in range(len(boundaries) - 1)),
        )
        # 各项聚合共享读取快照；不把任务数量和运行数量混为一谈。
        # CROSS JOIN 固定由少量工作流 ID 驱动范围索引，避免优化器先扫描全部历史。
        activity = connection.execute(
            """
            WITH intervals AS (
                SELECT t.dag_id, t.run_id, t.started_at AS started,
                    MIN(COALESCE(t.ended_at, r.end_date,
                        CASE WHEN t.state = 'running' AND r.state = 'running'
                             THEN :now ELSE t.started_at END), :now) AS ended,
                    (t.state = 'running' AND t.ended_at IS NULL AND r.state = 'running') AS running
                FROM uptime_ids i CROSS JOIN task_try t ON t.dag_id = i.dag_id
                CROSS JOIN dag_run r ON r.dag_id = t.dag_id AND r.run_id = t.run_id
                WHERE COALESCE(t.ended_at, 1e100) >= :start
                    AND t.started_at IS NOT NULL AND t.started_at <= :end
                UNION ALL
                SELECT r.dag_id, r.run_id, r.start_date,
                    MIN(COALESCE(r.end_date, :now), :now),
                    (r.state = 'running' AND r.end_date IS NULL)
                FROM uptime_ids i CROSS JOIN dag_run r ON r.dag_id = i.dag_id
                WHERE r.start_date IS NOT NULL AND r.state != 'queued'
                    AND COALESCE(r.end_date, 1e100) >= :start
                    AND r.start_date <= :end
                    AND NOT EXISTS (
                        SELECT 1 FROM task_try t
                        WHERE t.dag_id = r.dag_id AND t.run_id = r.run_id
                    )
                    AND NOT EXISTS (
                        SELECT 1 FROM task_instance t
                        WHERE t.dag_id = r.dag_id AND t.run_id = r.run_id
                    )
            ), matched AS (
                SELECT s.position, a.dag_id, a.run_id, 0 AS running
                FROM intervals a CROSS JOIN uptime_slots s
                WHERE a.started <= :now AND s.position >= uptime_slot(a.started)
                    AND s.position < CASE WHEN a.started = a.ended
                        THEN uptime_slot(a.started) + 1 ELSE uptime_stop(a.ended) END
                UNION ALL
                SELECT :current_position, a.dag_id, a.run_id, 1
                FROM intervals a
                WHERE :current_position IS NOT NULL AND a.running AND a.started <= :now
            )
            SELECT position, dag_id, COUNT(DISTINCT run_id) AS run_count,
                COUNT(DISTINCT CASE WHEN running THEN run_id END) AS running_count,
                MIN(run_id) AS sample_run_id
            FROM matched GROUP BY position, dag_id
            """,
            {
                "start": start,
                "end": end,
                "now": as_of,
                "current_position": current_position,
            },
        ).fetchall()
        failures = connection.execute(
            f"""
            WITH failure_dags AS (SELECT dag_id FROM uptime_ids), {_RUN_FAILURES}, errors AS (
                SELECT t.dag_id, t.run_id, t.ended_at AS failed_at,
                    t.task_id, t.try_number
                FROM uptime_ids i CROSS JOIN task_try t ON t.dag_id = i.dag_id
                WHERE t.state = 'failed' AND t.ended_at IS NOT NULL
                    AND COALESCE(t.ended_at, 1e100) >= :start
                    AND t.ended_at < :end
                UNION ALL
                SELECT dag_id, run_id, ended_at, NULL, NULL
                FROM run_failures
            ), bucketed AS (
                SELECT uptime_slot(failed_at) AS position, * FROM errors
                WHERE failed_at >= :start AND failed_at < :end AND failed_at <= :now
            ), matched AS (
                SELECT e.*, ROW_NUMBER() OVER (
                    PARTITION BY e.position, e.dag_id
                    ORDER BY e.run_id, e.task_id IS NULL, e.failed_at, e.task_id, e.try_number
                ) AS priority
                FROM bucketed e
            )
            SELECT position, dag_id, COUNT(DISTINCT run_id) AS failed_run_count,
                MAX(CASE WHEN priority = 1 THEN run_id END) AS sample_run_id,
                MAX(CASE WHEN priority = 1 THEN task_id END) AS sample_task_id,
                MAX(CASE WHEN priority = 1 THEN try_number END) AS sample_try_number
            FROM matched GROUP BY position, dag_id
            """,
            {
                "start": start,
                "end": end,
                "now": as_of,
            },
        ).fetchall()
        waiting = connection.execute(
            "SELECT r.dag_id, COUNT(DISTINCT r.run_id) AS waiting_run_count, "
            "MIN(r.run_id) AS sample_run_id FROM uptime_ids i "
            "CROSS JOIN dag_run r ON r.dag_id = i.dag_id "
            "WHERE r.state IN ('queued', 'running') AND r.queued_at <= ? "
            "AND (r.state = 'queued' OR EXISTS (SELECT 1 FROM task_instance t "
            "WHERE t.dag_id = r.dag_id AND t.run_id = r.run_id "
            "AND (t.state IS NULL OR t.state IN ('queued', 'scheduled', 'up_for_retry')))) "
            "GROUP BY r.dag_id",
            (as_of,),
        ).fetchall()

    workflows = {
        dag_id: [
            {
                "start_at": boundaries[index],
                "end_at": boundaries[index + 1],
                "state": "future" if boundaries[index] > as_of else "idle",
                "run_count": 0,
                "failed_run_count": 0,
                "waiting_run_count": 0,
                "sample_run_id": None,
                "sample_task_id": None,
                "sample_try_number": None,
            }
            for index in range(len(boundaries) - 1)
        ]
        for dag_id in ids
    }
    for row in activity:
        slot = workflows[row["dag_id"]][row["position"]]
        slot.update(
            state="running" if row["running_count"] else "active",
            run_count=row["run_count"],
            sample_run_id=row["sample_run_id"],
        )
    if current_position is not None:
        for row in waiting:
            slot = workflows[row["dag_id"]][current_position]
            slot["waiting_run_count"] = row["waiting_run_count"]
            if slot["state"] != "running":
                slot.update(state="waiting", sample_run_id=row["sample_run_id"])
    for row in failures:
        slot = workflows[row["dag_id"]][row["position"]]
        slot.update(
            state="failed",
            failed_run_count=row["failed_run_count"],
            sample_run_id=row["sample_run_id"],
            sample_task_id=row["sample_task_id"],
            sample_try_number=row["sample_try_number"],
        )
    return {
        "start_at": start,
        "end_at": end,
        **({"lookback_hours": lookback_hours} if lookback_hours is not None else {}),
        "as_of": as_of,
        "granularity": granularity,
        "slot_minutes": 30 if granularity == "half_hour" else None,
        "workflows": workflows,
    }


def workflow_failures(
    database: Path,
    *,
    dag_id: str,
    start_at: int | str | datetime,
    end_at: int | str | datetime,
    limit: int = 25,
    offset: int = 0,
    now: datetime | None = None,
) -> dict:
    """按发生时间分页读取任务失败及运行级失败。"""
    if not dag_id:
        raise ValueError("请选择一个工作流。")
    start, end = timestamp_us(start_at), timestamp_us(end_at)
    if not 0 < end - start <= 50 * SLOT_US:
        raise ValueError("失败记录的范围必须大于零且不超过 25 小时。")
    if not 1 <= limit <= 100 or not 0 <= offset <= 2**63 - 1:
        raise ValueError("失败记录每页为 1 到 100 条，偏移量必须为非负的 64 位整数。")
    as_of = timestamp_us(now if now is not None else datetime.now(UTC))
    params = {
        "dag_id": dag_id,
        "start": start,
        "end": end,
        "now": as_of,
        "limit": limit,
        "offset": offset,
    }
    failures = f"""
        WITH failure_dags(dag_id) AS (VALUES (:dag_id)), {_RUN_FAILURES}, failed_tasks AS (
            SELECT t.run_id, t.task_id, t.try_number, t.started_at, t.ended_at,
                t.ended_at AS failed_at,
                SUBSTR(t.error_code, 1, 200) AS error_code,
                SUBSTR(t.error_message, 1, 2000) AS error_message,
                LENGTH(COALESCE(t.error_message, '')) > 2000 AS error_message_truncated,
                r.state AS run_state
            FROM task_try t JOIN dag_run r ON r.dag_id = t.dag_id AND r.run_id = t.run_id
            WHERE t.dag_id = :dag_id AND t.state = 'failed'
                AND COALESCE(t.ended_at, 1e100) >= :start
                AND t.ended_at < :end
                AND t.ended_at <= :now
        ), failures AS (
            SELECT * FROM failed_tasks
            UNION ALL
            SELECT r.run_id, NULL, NULL, r.started_at, r.ended_at,
                r.ended_at, r.error_code, r.error_message, 0, r.run_state
            FROM run_failures r
            WHERE r.ended_at >= :start AND r.ended_at < :end
                AND r.ended_at <= :now
                AND NOT EXISTS (
                    SELECT 1 FROM failed_tasks t WHERE t.run_id = r.run_id
                        AND (r.error_code IS NULL OR (
                            t.error_code = r.error_code AND t.ended_at = r.ended_at
                        ))
                )
        )
    """
    with sqlite3.connect(database) as connection:
        connection.row_factory = sqlite3.Row
        # 计数与当前页共享快照，分页之间允许读取最新状态。
        connection.execute("BEGIN")
        counts = connection.execute(
            failures
            + "SELECT COUNT(*) AS total, COUNT(DISTINCT run_id) AS runs FROM failures",
            params,
        ).fetchone()
        rows = connection.execute(
            failures
            + "SELECT run_id, task_id, try_number, started_at, ended_at, error_code, "
            "error_message, error_message_truncated, run_state FROM failures "
            "ORDER BY failed_at DESC, run_id, task_id, try_number DESC LIMIT :limit OFFSET :offset",
            params,
        ).fetchall()
    items = [dict(row) for row in rows]
    for item in items:
        item["error_message_truncated"] = bool(item["error_message_truncated"])
    return {
        "start_at": start,
        "end_at": end,
        "as_of": as_of,
        "items": items,
        "total": counts["total"],
        "failed_run_count": counts["runs"],
        "next_offset": offset + limit if offset + limit < counts["total"] else None,
    }
