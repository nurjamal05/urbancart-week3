"""
UrbanCart daily sales pipeline (Week 3).

Every day at 06:00 Tashkent time, load yesterday's POS files into the warehouse, check the data
quality, publish the mart and write the daily report. Requirements: TASKS.md, T8-T10.

Tasks:   [wait_for_sales, create_tables] >> load_sales >> check_quality >> build_daily_summary >> write_report
"""
from __future__ import annotations

import datetime as dt

import pendulum
from airflow.exceptions import AirflowFailException
from airflow.providers.standard.sensors.python import PythonSensor
from airflow.sdk import DAG, Variable, task
from airflow.timetables.trigger import CronTriggerTimetable

TIMEZONE = "Asia/Tashkent"


# ---------------------------------------------------------------- helpers (called only inside tasks)
def _business_date(context) -> dt.date:
    """The run of 6 December 06:00 loads 5 December. Never depends on the current time."""
    # a manual run can have no logical date; run_after is then the moment it was asked for
    moment = context.get("logical_date") or context["dag_run"].run_after
    return pendulum.instance(moment).in_timezone(TIMEZONE).date() - dt.timedelta(days=1)


def _landing_dir() -> str:
    return Variable.get("urbancart_landing_dir", default="/opt/airflow/data/landing")


def _connect():
    """A warehouse connection that is closed at the end of the `with` block."""
    from contextlib import closing

    from airflow.providers.postgres.hooks.postgres import PostgresHook

    return closing(PostgresHook(postgres_conn_id="urbancart_dw").get_conn())


# ---------------------------------------------------------------- task functions
def _sales_ready(**context) -> bool:
    from urbancart import files

    min_share = float(Variable.get("urbancart_min_store_share", default="0.8"))
    return files.sales_ready(_landing_dir(), _business_date(context), min_share)


with DAG(
    dag_id="urbancart_daily",
    schedule=CronTriggerTimetable("0 6 * * *", timezone=TIMEZONE),
    start_date=pendulum.datetime(2026, 12, 2, tz=TIMEZONE),
    end_date=pendulum.datetime(2026, 12, 15, 6, 0, tz=TIMEZONE),  # pilot period: 1-14 December
    catchup=True,
    max_active_runs=1,
    default_args={"owner": "data-team", "retries": 2, "retry_delay": dt.timedelta(minutes=5)},
    tags=["urbancart"],
) as dag:

    wait_for_sales = PythonSensor(
        task_id="wait_for_sales",
        python_callable=_sales_ready,
        mode="reschedule",
        poke_interval=10 * 60,
        timeout=3 * 60 * 60,
    )

    @task(task_id="create_tables")
    def create_tables_task():
        from urbancart import warehouse

        with _connect() as conn:
            warehouse.create_tables(conn)

    @task(task_id="load_sales")
    def load_sales_task(**context):
        from urbancart import files, transform, warehouse

        business_date = _business_date(context)
        landing_dir = _landing_dir()
        expected = set(files.expected_stores(landing_dir, business_date))
        catalog = transform.load_catalog(landing_dir)
        batches = {
            store: transform.read_sales_file(path, business_date, catalog)
            for store, path in sorted(files.list_sales_files(landing_dir, business_date).items())
            if store in expected
        }
        with _connect() as conn:
            warehouse.load_sales(conn, business_date, batches)
        # only a small summary goes to XCom
        return {
            "business_date": business_date.isoformat(),
            "stores": len(batches),
            "rows_loaded": sum(len(batch.rows) for batch in batches.values()),
        }

    @task(task_id="check_quality")
    def check_quality_task(**context):
        from urbancart import warehouse

        business_date = _business_date(context)
        max_reject_rate = float(Variable.get("urbancart_max_reject_rate", default="0.05"))
        with _connect() as conn:
            problems = warehouse.check_quality(conn, business_date, max_reject_rate)
        if problems:
            # bad data is not fixed by retrying: fail at once
            raise AirflowFailException(f"Quality check failed for {business_date}: {', '.join(problems)}")

    @task(task_id="build_daily_summary")
    def build_daily_summary_task(**context):
        from urbancart import warehouse

        with _connect() as conn:
            warehouse.build_daily_summary(conn, _business_date(context))

    @task(task_id="write_report")
    def write_report_task(**context):
        import json
        from pathlib import Path

        from urbancart import files, report

        business_date = _business_date(context)
        landing_dir = _landing_dir()
        with _connect() as conn:
            content = report.build_report(
                conn,
                business_date,
                files.expected_stores(landing_dir, business_date),
                files.list_sales_files(landing_dir, business_date),
            )
        reports_dir = Path(Variable.get("urbancart_reports_dir", default="/opt/airflow/reports"))
        reports_dir.mkdir(parents=True, exist_ok=True)
        path = reports_dir / f"{business_date.isoformat()}.json"
        path.write_text(json.dumps(content, indent=2), encoding="utf-8")

    loaded = load_sales_task()
    [wait_for_sales, create_tables_task()] >> loaded
    loaded >> check_quality_task() >> build_daily_summary_task() >> write_report_task()
