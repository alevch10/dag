"""
DAG ежедневной загрузки тикетов Zammad и пересчёта отчёта.

1. load_daily_tickets — вызывает zammad-service (FastAPI), который выгружает
   тикеты, обновлённые вчера, в zammad.tickets_updates (идемпотентно).
2. refresh_report — пересчитывает отчётные метрики и материализует их
   в таблицу reps.zammad_tickets_dashboard (полное обновление одной транзакцией).

Требуются подключения Airflow:
  zammad_service (http)   — например http://localhost:8001
  dwh_pg (postgres)       — база VS-BI-DWH (тот же коннект, что у kpi-DAG'ов)
"""

from datetime import datetime, timedelta
from pathlib import Path

from airflow import DAG
from airflow.providers.postgres.hooks.postgres import PostgresHook

try:
    # apache-airflow-providers-http >= 4.0 (в т.ч. для Airflow 3)
    from airflow.providers.http.operators.http import HttpOperator
except ImportError:
    # старые версии провайдера
    from airflow.providers.http.operators.http import SimpleHttpOperator as HttpOperator

try:
    # Airflow 3 (providers-standard)
    from airflow.providers.standard.operators.python import PythonOperator
except ImportError:
    # Airflow 2
    from airflow.operators.python import PythonOperator

DWH_CONN_ID = "dwh_pg"

REPORT_SQL = (Path(__file__).parent / "zammad_report.sql").read_text(encoding="utf-8")

REFRESH_REPORT_SQL = f"""
CREATE SCHEMA IF NOT EXISTS reps;
DROP TABLE IF EXISTS reps.zammad_tickets_dashboard;
CREATE TABLE reps.zammad_tickets_dashboard AS
{REPORT_SQL}
"""


def refresh_report() -> None:
    """Полный пересчёт reps.zammad_tickets_dashboard: DROP + CREATE AS одной транзакцией."""
    hook = PostgresHook(postgres_conn_id=DWH_CONN_ID)
    hook.run(REFRESH_REPORT_SQL)


with DAG(
    dag_id="zammad_metrics",
    description="Выгрузка тикетов Zammad за вчера + пересчёт reps.zammad_tickets_dashboard",
    schedule="30 6 * * *",
    start_date=datetime(2025, 1, 1),
    catchup=False,
    default_args={
        "owner": "levchenko-an",
        "retries": 2,
        "retry_delay": timedelta(minutes=10),
    },
    tags=["zammad", "dwh", "reps"],
) as dag:

    load_daily_tickets = HttpOperator(
        task_id="load_daily_tickets",
        http_conn_id="zammad_service",
        endpoint="api/v1/etl/daily",
        method="POST",
        response_check=lambda response: response.ok,
    )

    refresh_report_task = PythonOperator(
        task_id="refresh_report",
        python_callable=refresh_report,
    )

    load_daily_tickets >> refresh_report_task
