import json
import subprocess
import sys
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path

import pytest
from psycopg2 import sql

from app.ingest import upsert_weather

pytestmark = pytest.mark.integration

ROOT_DIR = Path(__file__).resolve().parents[2]

DBT_DIR = ROOT_DIR / "dbt"

PROFILES_DIR = ROOT_DIR / "tests" / "dbt_profiles"

DBT_EXECUTABLE = Path(sys.executable).with_name("dbt.exe" if sys.platform == "win32" else "dbt")


@pytest.fixture
def weather_rows():
    """Return deterministic weather observations."""

    return [
        (
            "Paris",
            datetime(2026, 12, 5, 8, tzinfo=timezone.utc),
            5.2,
            85,
            0.2,
            12.5,
        ),
        (
            "Paris",
            datetime(2026, 12, 5, 9, tzinfo=timezone.utc),
            6.1,
            80,
            0.0,
            14.2,
        ),
        (
            "Paris",
            datetime(2026, 12, 5, 10, tzinfo=timezone.utc),
            8.5,
            75,
            0.4,
            15.0,
        ),
        (
            "Lille",
            datetime(2026, 12, 5, 8, tzinfo=timezone.utc),
            4.0,
            90,
            1.0,
            10.0,
        ),
        (
            "Lille",
            datetime(2026, 12, 5, 9, tzinfo=timezone.utc),
            6.0,
            80,
            0.5,
            12.0,
        ),
        (
            "Paris",
            datetime(2026, 12, 6, 8, tzinfo=timezone.utc),
            10.0,
            70,
            0.0,
            8.0,
        ),
    ]


def run_dbt(command, target_path, *extra_args):
    """Execute a dbt command in the test environment."""

    args = [
        str(DBT_EXECUTABLE),
        command,
        "--project-dir",
        str(DBT_DIR),
        "--profiles-dir",
        str(PROFILES_DIR),
        "--profile",
        "weather_test_profile",
        "--target",
        "test",
    ]

    if command != "debug":
        args.extend(
            [
                "--target-path",
                str(target_path),
            ]
        )

    args.extend(extra_args)

    return subprocess.run(
        args,
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        timeout=180,
        check=False,
    )


def assert_dbt_success(result):
    """Display dbt logs when a command fails."""

    assert result.returncode == 0, f"{result.stdout}\n{result.stderr}"


def get_model_relation(target_path, model_name):
    """Find a model's actual schema and relation name."""

    manifest_path = target_path / "manifest.json"

    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))

    for node in manifest["nodes"].values():
        if node["resource_type"] == "model" and node["name"] == model_name:
            assert node["database"] == "weather_test"

            return node["schema"], node["alias"]

    pytest.fail(f"Model not found: {model_name}")


def read_model(conn, target_path, model_name, columns, order_by):
    """Read data from a materialized dbt model."""

    schema, relation = get_model_relation(
        target_path,
        model_name,
    )

    query = sql.SQL("SELECT {} FROM {}.{} ORDER BY {}").format(
        sql.SQL(", ").join(sql.Identifier(column) for column in columns),
        sql.Identifier(schema),
        sql.Identifier(relation),
        sql.SQL(", ").join(sql.Identifier(column) for column in order_by),
    )

    with conn.cursor() as cur:
        cur.execute(query)

        return cur.fetchall()


@pytest.fixture
def built_models(test_db_env, weather_rows, tmp_path):
    """Load test data and build the dbt models."""

    upsert_weather(weather_rows)

    target_path = tmp_path / "dbt_target"

    result = run_dbt("build", target_path)

    assert_dbt_success(result)

    return test_db_env, target_path


def test_dbt_debug(test_db_env, tmp_path):
    result = run_dbt("debug", tmp_path)

    assert_dbt_success(result)


def test_dbt_build_success(built_models):
    conn, target_path = built_models

    assert conn is not None

    assert (target_path / "manifest.json").exists()
    assert (target_path / "run_results.json").exists()


def test_staging_model(built_models, weather_rows):
    conn, target_path = built_models

    stored_rows = read_model(
        conn,
        target_path,
        "stg_weather",
        columns=[
            "city",
            "observed_at",
            "temperature_c",
            "humidity_pct",
            "precipitation_mm",
            "wind_speed_kmh",
        ],
        order_by=["city", "observed_at"],
    )

    expected_rows = sorted(
        weather_rows,
        key=lambda row: (row[0], row[1]),
    )

    assert stored_rows == expected_rows


def test_daily_weather_aggregations(built_models):
    conn, target_path = built_models

    stored_rows = read_model(
        conn,
        target_path,
        "daily_weather",
        columns=[
            "city",
            "weather_date",
            "avg_temperature_c",
            "total_precipitation_mm",
            "avg_humidity_pct",
            "hourly_records",
        ],
        order_by=["city", "weather_date"],
    )

    expected_rows = [
        (
            "Lille",
            datetime(2026, 12, 5).date(),
            Decimal("5.00"),
            Decimal("1.50"),
            Decimal("85.00"),
            2,
        ),
        (
            "Paris",
            datetime(2026, 12, 5).date(),
            Decimal("6.60"),
            Decimal("0.60"),
            Decimal("80.00"),
            3,
        ),
        (
            "Paris",
            datetime(2026, 12, 6).date(),
            Decimal("10.00"),
            Decimal("0.00"),
            Decimal("70.00"),
            1,
        ),
    ]

    assert stored_rows == expected_rows


def test_dbt_detects_invalid_weather(
    test_db_env,
    weather_rows,
    tmp_path,
):
    invalid_row = list(weather_rows[0])

    invalid_row[3] = 150

    upsert_weather([tuple(invalid_row)])

    result = run_dbt(
        "run",
        tmp_path,
        "--select",
        "stg_weather",
    )

    assert_dbt_success(result)

    result = run_dbt(
        "test",
        tmp_path,
        "--select",
        "assert_weather_valid_values",
    )

    assert result.returncode == 1, f"{result.stdout}\n{result.stderr}"

    run_results = json.loads((tmp_path / "run_results.json").read_text(encoding="utf-8"))

    results = run_results["results"]

    assert len(results) == 1
    assert results[0]["status"] == "fail"
    assert results[0]["failures"] == 1
