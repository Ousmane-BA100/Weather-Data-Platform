from datetime import datetime, timezone
from unittest.mock import MagicMock, patch

import psycopg2
import pytest

from app.ingest import upsert_weather


@pytest.fixture
def sample_rows():
    """Return sample transformed weather rows."""

    return [
        (
            "Paris",
            datetime(2026, 12, 5, 8, 0, tzinfo=timezone.utc),
            5.2,
            85,
            0.2,
            12.5,
        ),
        (
            "Paris",
            datetime(2026, 12, 5, 9, 0, tzinfo=timezone.utc),
            6.1,
            80,
            0.0,
            14.2,
        ),
    ]


@pytest.fixture
def mock_database():
    """Mock PostgreSQL connection and SQL execution."""

    mock_conn = MagicMock()
    mock_cursor = MagicMock()

    mock_conn.__enter__.return_value = mock_conn
    mock_conn.__exit__.return_value = False

    mock_conn.cursor.return_value.__enter__.return_value = mock_cursor

    mock_conn.cursor.return_value.__exit__.return_value = False

    with (
        patch(
            "app.ingest.psycopg2.connect",
            return_value=mock_conn,
        ) as mock_connect,
        patch("app.ingest.execute_values") as mock_execute_values,
    ):
        yield {
            "connect": mock_connect,
            "connection": mock_conn,
            "cursor": mock_cursor,
            "execute_values": mock_execute_values,
        }


def test_upsert_weather_success(sample_rows, mock_database):
    result = upsert_weather(sample_rows)

    assert result == 2

    mock_database["connect"].assert_called_once()

    mock_database["connection"].cursor.assert_called_once()

    mock_database["execute_values"].assert_called_once()

    mock_database["connection"].close.assert_called_once()

    args = mock_database["execute_values"].call_args.args

    assert args[0] is mock_database["cursor"]
    assert args[2] == sample_rows


def test_upsert_weather_empty_rows(mock_database):
    result = upsert_weather([])

    assert result == 0

    mock_database["connect"].assert_not_called()
    mock_database["execute_values"].assert_not_called()


def test_upsert_weather_connection_parameters(sample_rows, mock_database, monkeypatch):
    monkeypatch.setenv("WEATHER_DB_HOST", "test-postgres")
    monkeypatch.setenv("WEATHER_DB_PORT", "5433")
    monkeypatch.setenv("WEATHER_DB_NAME", "weather_test")
    monkeypatch.setenv("WEATHER_DB_USER", "test_user")
    monkeypatch.setenv("WEATHER_DB_PASSWORD", "test_password")

    upsert_weather(sample_rows)

    mock_database["connect"].assert_called_once_with(
        host="test-postgres",
        port="5433",
        dbname="weather_test",
        user="test_user",
        password="test_password",
    )


def test_upsert_weather_sql_query(sample_rows, mock_database):
    upsert_weather(sample_rows)

    args = mock_database["execute_values"].call_args.args

    query = " ".join(args[1].lower().split())

    assert "insert into raw.weather_observations" in query
    assert "on conflict (city, observed_at)" in query
    assert "do update set" in query
    assert "temperature_c = excluded.temperature_c" in query
    assert "humidity_pct = excluded.humidity_pct" in query
    assert "precipitation_mm = excluded.precipitation_mm" in query
    assert "wind_speed_kmh = excluded.wind_speed_kmh" in query
    assert "ingested_at = now()" in query


def test_upsert_weather_connection_error(sample_rows, mock_database):
    mock_database["connect"].side_effect = psycopg2.OperationalError("Database unavailable")

    with pytest.raises(psycopg2.OperationalError):
        upsert_weather(sample_rows)

    mock_database["execute_values"].assert_not_called()
    mock_database["connection"].close.assert_not_called()


def test_upsert_weather_sql_error(sample_rows, mock_database):
    mock_database["execute_values"].side_effect = psycopg2.DatabaseError("SQL execution failed")

    with pytest.raises(psycopg2.DatabaseError):
        upsert_weather(sample_rows)

    mock_database["connection"].close.assert_called_once()


def test_upsert_weather_transaction_success(sample_rows, mock_database):
    upsert_weather(sample_rows)

    mock_conn = mock_database["connection"]

    mock_conn.__enter__.assert_called_once()

    mock_conn.__exit__.assert_called_once_with(None, None, None)


def test_upsert_weather_transaction_error(sample_rows, mock_database):
    error = psycopg2.DatabaseError("Transaction failed")

    mock_database["execute_values"].side_effect = error

    with pytest.raises(psycopg2.DatabaseError):
        upsert_weather(sample_rows)

    mock_conn = mock_database["connection"]

    mock_conn.__exit__.assert_called_once()

    exception_type, exception_value, traceback = mock_conn.__exit__.call_args.args

    assert exception_type is psycopg2.DatabaseError
    assert exception_value is error
    assert traceback is not None

    mock_conn.close.assert_called_once()
