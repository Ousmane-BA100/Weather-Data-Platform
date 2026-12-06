from datetime import datetime, timezone
from unittest.mock import Mock, patch

import psycopg2
import pytest
import requests

from app.ingest import CITIES, run

pytestmark = pytest.mark.integration


@pytest.fixture
def api_payload():
    """Return a simulated Open-Meteo API response."""

    return {
        "latitude": 48.8566,
        "longitude": 2.3522,
        "timezone": "GMT",
        "hourly": {
            "time": [
                "2026-12-05T08:00",
                "2026-12-05T09:00",
            ],
            "temperature_2m": [5.2, 6.1],
            "relative_humidity_2m": [85, 80],
            "precipitation": [0.2, 0.0],
            "wind_speed_10m": [12.5, 14.2],
        },
    }


@pytest.fixture
def mock_api(api_payload):
    """Mock only the external HTTP request."""

    mock_response = Mock()

    mock_response.json.return_value = api_payload
    mock_response.raise_for_status.return_value = None

    with patch(
        "app.ingest.requests.get",
        return_value=mock_response,
    ) as mock_get:
        yield mock_get


def read_weather_rows(conn):
    """Read weather observations from PostgreSQL."""

    with conn.cursor() as cur:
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
            ORDER BY city, observed_at
            """
        )

        return cur.fetchall()


def test_pipeline_success(test_db_env, mock_api):
    result = run()

    expected_rows = []

    for city in sorted(CITIES):
        expected_rows.extend(
            [
                (
                    city,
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
                    city,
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
        )

    stored_rows = read_weather_rows(test_db_env)

    assert result == len(CITIES) * 2
    assert mock_api.call_count == len(CITIES)
    assert stored_rows == expected_rows


def test_pipeline_idempotence(test_db_env, mock_api):
    first_result = run()

    first_rows = read_weather_rows(test_db_env)

    second_result = run()

    second_rows = read_weather_rows(test_db_env)

    assert first_result == second_result
    assert len(second_rows) == len(CITIES) * 2
    assert first_rows == second_rows
    assert mock_api.call_count == len(CITIES) * 2


def test_pipeline_updates_existing_data(
    test_db_env,
    mock_api,
    api_payload,
):
    run()

    api_payload["hourly"]["temperature_2m"] = [
        7.5,
        8.2,
    ]

    result = run()

    stored_rows = read_weather_rows(test_db_env)

    assert result == len(CITIES) * 2
    assert len(stored_rows) == len(CITIES) * 2

    expected_temperatures = [7.5, 8.2] * len(CITIES)

    actual_temperatures = [row[2] for row in stored_rows]

    assert actual_temperatures == expected_temperatures


def test_pipeline_http_error(
    test_db_env,
    mock_api,
):
    successful_response = mock_api.return_value

    mock_api.side_effect = [
        successful_response,
        requests.exceptions.Timeout("Open-Meteo unavailable"),
    ]

    with pytest.raises(requests.exceptions.Timeout):
        run()

    assert mock_api.call_count == 2

    assert read_weather_rows(test_db_env) == []


def test_pipeline_invalid_api_data(
    test_db_env,
    mock_api,
    api_payload,
):
    api_payload["hourly"]["relative_humidity_2m"] = [85]

    with pytest.raises(ValueError):
        run()

    assert read_weather_rows(test_db_env) == []


def test_pipeline_database_error(
    test_db_env,
    mock_api,
    api_payload,
):
    api_payload["hourly"]["relative_humidity_2m"] = [
        85,
        "invalid",
    ]

    with pytest.raises(psycopg2.errors.InvalidTextRepresentation):
        run()

    assert mock_api.call_count == len(CITIES)

    assert read_weather_rows(test_db_env) == []


def test_pipeline_failure_preserves_existing_data(
    test_db_env,
    mock_api,
    api_payload,
):
    run()

    initial_rows = read_weather_rows(test_db_env)

    api_payload["hourly"]["temperature_2m"] = [
        10.0,
        11.0,
    ]

    api_payload["hourly"]["relative_humidity_2m"] = [
        85,
        "invalid",
    ]

    with pytest.raises(psycopg2.errors.InvalidTextRepresentation):
        run()

    final_rows = read_weather_rows(test_db_env)

    assert len(final_rows) == len(CITIES) * 2
    assert final_rows == initial_rows
