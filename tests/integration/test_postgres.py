from datetime import datetime, timedelta, timezone

import psycopg2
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


def test_upsert_real_update(test_db_env, sample_rows):
    # First ingestion
    upsert_weather(sample_rows)

    # Updated observations
    updated_rows = [
        (
            "Paris",
            sample_rows[0][1],
            7.5,
            90,
            0.5,
            15.0,
        ),
        (
            "Paris",
            sample_rows[1][1],
            8.2,
            75,
            0.1,
            16.0,
        ),
    ]

    # Second ingestion
    result = upsert_weather(updated_rows)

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

    assert stored_rows == updated_rows


def test_postgres_primary_key_constraint(
    test_db_env,
    sample_rows,
):
    upsert_weather(sample_rows)

    city = sample_rows[0][0]
    observed_at = sample_rows[0][1]

    with pytest.raises(psycopg2.errors.UniqueViolation):
        with test_db_env:
            with test_db_env.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO raw.weather_observations (
                        city,
                        observed_at
                    )
                    VALUES (%s, %s)
                    """,
                    (city, observed_at),
                )

    with test_db_env.cursor() as cur:
        cur.execute(
            """
            SELECT COUNT(*)
            FROM raw.weather_observations
            """
        )

        count = cur.fetchone()[0]

    assert count == 2


def test_upsert_rollback_across_batches(
    test_db_env,
    sample_rows,
):
    start_time = sample_rows[0][1]

    valid_rows = [
        (
            "Paris",
            start_time + timedelta(hours=index),
            5.2,
            85,
            0.2,
            12.5,
        )
        for index in range(100)
    ]

    invalid_row = (
        None,
        start_time + timedelta(hours=100),
        6.1,
        80,
        0.0,
        14.2,
    )

    rows = valid_rows + [invalid_row]

    assert len(rows) == 101

    with pytest.raises(psycopg2.errors.NotNullViolation):
        upsert_weather(rows)

    with test_db_env.cursor() as cur:
        cur.execute(
            """
            SELECT COUNT(*)
            FROM raw.weather_observations
            """
        )

        count = cur.fetchone()[0]

    assert count == 0


def test_upsert_idempotence(test_db_env, sample_rows):
    for _ in range(3):
        result = upsert_weather(sample_rows)

        assert result == len(sample_rows)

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

    assert len(stored_rows) == 2
    assert stored_rows == sample_rows


def test_upsert_mixed_insert_update(test_db_env, sample_rows):
    upsert_weather(sample_rows)

    updated_row = (
        "Paris",
        sample_rows[0][1],
        9.0,
        85,
        0.2,
        12.5,
    )

    new_row = (
        "Lille",
        sample_rows[0][1],
        4.5,
        92,
        0.8,
        10.0,
    )

    result = upsert_weather([updated_row, new_row])

    assert result == 2

    with test_db_env.cursor() as cur:
        cur.execute(
            """
            SELECT city, observed_at, temperature_c
            FROM raw.weather_observations
            ORDER BY city, observed_at
            """
        )

        stored_rows = cur.fetchall()

    assert stored_rows == [
        ("Lille", sample_rows[0][1], 4.5),
        ("Paris", sample_rows[0][1], 9.0),
        ("Paris", sample_rows[1][1], 6.1),
    ]


@pytest.mark.parametrize(
    "invalid_column",
    ["city", "observed_at"],
)
def test_postgres_not_null_constraint(
    test_db_env,
    sample_rows,
    invalid_column,
):
    invalid_row = list(sample_rows[0])

    if invalid_column == "city":
        invalid_row[0] = None
    else:
        invalid_row[1] = None

    with pytest.raises(psycopg2.errors.NotNullViolation):
        upsert_weather([tuple(invalid_row)])

    with test_db_env.cursor() as cur:
        cur.execute("SELECT COUNT(*) FROM raw.weather_observations")

        count = cur.fetchone()[0]

    assert count == 0


def test_upsert_rollback_on_invalid_row(
    test_db_env,
    sample_rows,
):
    valid_row = sample_rows[0]

    invalid_row = (
        None,
        sample_rows[1][1],
        6.1,
        80,
        0.0,
        14.2,
    )

    with pytest.raises(psycopg2.errors.NotNullViolation):
        upsert_weather([valid_row, invalid_row])

    with test_db_env.cursor() as cur:
        cur.execute("SELECT COUNT(*) FROM raw.weather_observations")

        count = cur.fetchone()[0]

    assert count == 0


def test_rollback_preserves_committed_data(
    test_db_env,
    sample_rows,
):
    upsert_weather(sample_rows)

    updated_row = (
        "Paris",
        sample_rows[0][1],
        99.0,
        85,
        0.2,
        12.5,
    )

    invalid_row = (
        None,
        sample_rows[1][1],
        6.1,
        80,
        0.0,
        14.2,
    )

    with pytest.raises(psycopg2.errors.NotNullViolation):
        upsert_weather([updated_row, invalid_row])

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


def test_upsert_empty_rows_preserves_data(
    test_db_env,
    sample_rows,
):
    upsert_weather(sample_rows)

    result = upsert_weather([])

    assert result == 0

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
