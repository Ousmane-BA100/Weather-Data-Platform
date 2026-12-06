from datetime import timedelta

import pytest
from airflow.models import DagBag
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator

from app.ingest import run


@pytest.fixture(scope="module")
def dagbag():
    """Load project DAGs."""

    return DagBag(
        dag_folder="/opt/airflow/dags",
        include_examples=False,
    )


@pytest.fixture(scope="module")
def weather_dag(dagbag):
    """Return the weather pipeline DAG."""

    assert "weather_pipeline" in dagbag.dags

    return dagbag.dags["weather_pipeline"]


def test_dag_import_errors(dagbag):
    assert dagbag.import_errors == {}, dagbag.import_errors


def test_dag_exists(dagbag):
    assert "weather_pipeline" in dagbag.dags


def test_dag_id(weather_dag):
    assert weather_dag.dag_id == "weather_pipeline"


def test_dag_task_count(weather_dag):
    assert len(weather_dag.tasks) == 2


def test_dag_task_ids(weather_dag):
    assert set(weather_dag.task_ids) == {
        "ingest_open_meteo",
        "dbt_build",
    }


def test_dag_schedule(weather_dag):
    assert weather_dag.schedule_interval == "0 */6 * * *"


def test_dag_catchup(weather_dag):
    assert weather_dag.catchup is False


def test_dag_start_date(weather_dag):
    assert weather_dag.start_date.year == 2026
    assert weather_dag.start_date.month == 1
    assert weather_dag.start_date.day == 1


def test_dag_tags(weather_dag):
    assert set(weather_dag.tags) == {
        "weather",
        "dbt",
    }


def test_dag_dependencies(weather_dag):
    ingest_task = weather_dag.get_task("ingest_open_meteo")

    dbt_task = weather_dag.get_task("dbt_build")

    assert ingest_task.upstream_task_ids == set()

    assert ingest_task.downstream_task_ids == {"dbt_build"}

    assert dbt_task.upstream_task_ids == {"ingest_open_meteo"}

    assert dbt_task.downstream_task_ids == set()


def test_ingestion_operator(weather_dag):
    task = weather_dag.get_task("ingest_open_meteo")

    assert isinstance(task, PythonOperator)


def test_dbt_operator(weather_dag):
    task = weather_dag.get_task("dbt_build")

    assert isinstance(task, BashOperator)


def test_ingestion_callable(weather_dag):
    task = weather_dag.get_task("ingest_open_meteo")

    assert task.python_callable is run


def test_dbt_bash_command(weather_dag):
    task = weather_dag.get_task("dbt_build")

    command = " ".join(task.bash_command.split())

    assert command == ("cd /opt/airflow/dbt && dbt build --profiles-dir .")


@pytest.mark.parametrize(
    "task_id",
    ["ingest_open_meteo", "dbt_build"],
)
def test_task_retries(weather_dag, task_id):
    task = weather_dag.get_task(task_id)

    assert task.retries == 2


@pytest.mark.parametrize(
    "task_id",
    ["ingest_open_meteo", "dbt_build"],
)
def test_task_retry_delay(weather_dag, task_id):
    task = weather_dag.get_task(task_id)

    assert task.retry_delay == timedelta(minutes=2)


def test_dbt_trigger_rule(weather_dag):
    task = weather_dag.get_task("dbt_build")

    assert task.trigger_rule == "all_success"
