import sys
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator

sys.path.insert(0, "/opt/airflow")
from app.ingest import run

with DAG(
    "weather_pipeline",
    start_date=datetime(2026, 1, 1),
    schedule="0 */6 * * *",
    catchup=False,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=2)},
    tags=["weather", "dbt"],
) as dag:
    ingest = PythonOperator(task_id="ingest_open_meteo", python_callable=run)
    transform = BashOperator(
        task_id="dbt_build", bash_command="cd /opt/airflow/dbt && dbt build --profiles-dir ."
    )
    ingest >> transform
