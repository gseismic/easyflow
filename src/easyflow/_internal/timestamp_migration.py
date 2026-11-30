"""在状态库升级事务内更换旧时间列的 SQLite 类型。"""

import re
import sqlite3

from easyflow._time import timestamp_us

TIME_COLUMNS = {
    "dag_definition": ("parsed_at",),
    "dag_run": (
        "logical_date",
        "data_interval_start",
        "data_interval_end",
        "queued_at",
        "start_date",
        "end_date",
    ),
    "schedule_cursor": ("logical_date",),
    "task_instance": (
        "queued_at",
        "started_at",
        "ended_at",
        "next_retry_at",
        "lease_expires_at",
        "last_heartbeat_at",
    ),
    "task_try": ("started_at", "ended_at"),
    "xcom": ("created_at",),
    "scheduler_lease": ("lease_expires_at", "updated_at"),
    "task_heartbeat": ("heartbeat_at",),
    "backfill": ("start_logical_date", "end_logical_date", "created_at"),
    "audit_log": ("created_at",),
}


def migrate_timestamps(connection: sqlite3.Connection) -> None:
    connection.create_function(
        "to_microseconds",
        1,
        lambda value: None if value is None else timestamp_us(value),
    )
    for table, fields in TIME_COLUMNS.items():
        info = connection.execute(f'PRAGMA table_info("{table}")').fetchall()
        old = {
            col
            for _, col, dtype, *_ in info
            if col in fields and dtype.upper() != "INTEGER"
        }
        if not old:
            continue
        sql = connection.execute(
            "SELECT sql FROM sqlite_master WHERE type='table' AND name=?", (table,)
        ).fetchone()[0]
        columns_sql = re.sub(
            r"\b(" + "|".join(old) + r")\s+TEXT\b",
            r"\1 INTEGER",
            sql[sql.index("(") :],
            flags=re.IGNORECASE,
        )
        indexes = connection.execute(
            "SELECT name, sql FROM sqlite_master WHERE tbl_name=? AND type IN ('index','trigger') AND sql IS NOT NULL",
            (table,),
        ).fetchall()
        sequence = None
        if "AUTOINCREMENT" in sql.upper():
            sequence = connection.execute(
                "SELECT seq FROM sqlite_sequence WHERE name=?", (table,)
            ).fetchone()
        connection.execute(f'CREATE TABLE "_easyflow_new_{table}" {columns_sql}')
        columns = [row[1] for row in info]
        names = ", ".join('"' + col.replace('"', '""') + '"' for col in columns)
        values = ", ".join(
            f'to_microseconds("{col}")'
            if col in old
            else '"' + col.replace('"', '""') + '"'
            for col in columns
        )
        # 历史分页会用到 rowid；保留原值和所有附加列。
        connection.execute(
            f'INSERT INTO "_easyflow_new_{table}"(rowid, {names}) SELECT rowid, {values} FROM "{table}"'
        )
        connection.execute(f'DROP TABLE "{table}"')
        connection.execute(f'ALTER TABLE "_easyflow_new_{table}" RENAME TO "{table}"')
        if sequence is not None:
            connection.execute(
                "UPDATE sqlite_sequence SET seq=max(seq, ?) WHERE name=?",
                (sequence[0], table),
            )
        for name, definition in indexes:
            if name in {
                "ix_task_try_uptime_end",
                "ix_dag_run_uptime_end",
                "ix_audit_run_failure_time",
            }:
                definition = re.sub(r"julianday\((\w+)\)", r"\1", definition)
            connection.execute(definition)
