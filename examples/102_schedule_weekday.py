"""每个工作日 01:00 UTC 运行，对应北京时间 09:00。"""

import os
from datetime import UTC, datetime

if os.environ.get("EASYFLOW_EXAMPLE_ENGINE") == "airflow":
    from airflow.sdk import DAG, task
else:
    from easyflow.sdk import DAG, task


with DAG(
    "example_weekday_schedule",
    schedule="0 1 * * 1-5",
    start_date=datetime(2025, 12, 31, 16, tzinfo=UTC),
    catchup=False,
    tags=["example", "schedule"],
) as dag:

    @task
    def prepare_report() -> str:
        message = "生成工作日报表"
        print(message)
        return message

    prepare_report()
