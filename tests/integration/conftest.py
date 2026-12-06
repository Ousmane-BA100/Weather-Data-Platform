from contextlib import closing

import psycopg2
import pytest

TEST_DB_CONFIG = {
    "host": "127.0.0.1",
    "port": "5433",
    "dbname": "weather_test",
    "user": "weather_test",
    "password": "weather_test_password",
}


@pytest.fixture
def db_connection():
    """Open a real connection to the test database."""

    with closing(
        psycopg2.connect(
            **TEST_DB_CONFIG,
            connect_timeout=5,
        )
    ) as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT current_database()")
            database_name = cur.fetchone()[0]

        if database_name != "weather_test":
            pytest.fail("Integration tests must use weather_test")

        conn.rollback()

        yield conn


@pytest.fixture
def clean_database(db_connection):
    """Clean the weather table before and after each test."""

    with db_connection:
        with db_connection.cursor() as cur:
            cur.execute("TRUNCATE TABLE raw.weather_observations")

    try:
        yield db_connection

    finally:
        db_connection.rollback()

        with db_connection:
            with db_connection.cursor() as cur:
                cur.execute("TRUNCATE TABLE raw.weather_observations")


@pytest.fixture
def test_db_env(monkeypatch, clean_database):
    """Configure the application to use the test database."""

    monkeypatch.setenv("WEATHER_DB_HOST", TEST_DB_CONFIG["host"])

    monkeypatch.setenv("WEATHER_DB_PORT", TEST_DB_CONFIG["port"])

    monkeypatch.setenv("WEATHER_DB_NAME", TEST_DB_CONFIG["dbname"])

    monkeypatch.setenv("WEATHER_DB_USER", TEST_DB_CONFIG["user"])

    monkeypatch.setenv("WEATHER_DB_PASSWORD", TEST_DB_CONFIG["password"])

    return clean_database
