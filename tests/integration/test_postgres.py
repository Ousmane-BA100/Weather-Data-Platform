from datetime import datetime, timezone

import pytest

from app.ingest import upsert_weather

pytestmark = pytest.mark.integration


@pytest.fixture
def sample_rows():
    """Return weather observations for integration tests."""

    return [
        (
            "Paris",
            datetime(
                2026,
                12,
                5,
                8,
                0,
                tzinfo=timezone.utc,
            ),
            5.2,
            85,
            0.2,
            12.5,
        ),
        (
            "Paris",
            datetime(
                2026,
                12,
                5,
                9,
                0,
                tzinfo=timezone.utc,
            ),
            6.1,
            80,
            0.0,
            14.2,
        ),
    ]


def test_postgres_connection(db_connection):
    with db_connection.cursor() as cur:
        cur.execute("SELECT 1")

        result = cur.fetchone()

    assert result == (1,)


def test_postgres_database_name(db_connection):
    with db_connection.cursor() as cur:
        cur.execute("SELECT current_database()")

        result = cur.fetchone()

    assert result[0] == "weather_test"


def test_postgres_table_exists(db_connection):
    with db_connection.cursor() as cur:
        cur.execute(
            """
            SELECT to_regclass(
                'raw.weather_observations'
            )
            """
        )

        result = cur.fetchone()

    assert result[0] == "raw.weather_observations"


def test_upsert_real_insert(test_db_env, sample_rows):
    result = upsert_weather(sample_rows)

    assert result == 2

    with test_db_env.cursor() as cur:
        cur.execute(
            """
            SELECT
                city,
                observed_at,
                temperature_c,
                humidity_pct,
                precipitation_mm,
                wind_speed_kmh
            FROM raw.weather_observations
            ORDER BY observed_at
            """
        )

        stored_rows = cur.fetchall()

    assert stored_rows == sample_rows
