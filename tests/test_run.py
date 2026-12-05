from datetime import datetime, timezone
from unittest.mock import Mock, call, patch

import psycopg2
import pytest
import requests

from app.ingest import CITIES, run


@pytest.fixture
def pipeline_data():
    """Prepare simulated data for each city."""

    hourly_data = []
    transformed_rows = []

    for index, city in enumerate(CITIES):
        temperature = 5.0 + index

        hourly_data.append(
            {
                "time": ["2026-12-05T08:00"],
                "temperature_2m": [temperature],
                "relative_humidity_2m": [85],
                "precipitation": [0.2],
                "wind_speed_10m": [12.5],
            }
        )

        transformed_rows.append(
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
                    temperature,
                    85,
                    0.2,
                    12.5,
                )
            ]
        )

    all_rows = [row for city_rows in transformed_rows for row in city_rows]

    return {
        "hourly": hourly_data,
        "transformed": transformed_rows,
        "all_rows": all_rows,
    }


@pytest.fixture
def mock_pipeline(pipeline_data):
    """Mock the three ETL functions."""

    with (
        patch("app.ingest.fetch_weather") as mock_fetch,
        patch("app.ingest.transform_weather") as mock_transform,
        patch("app.ingest.upsert_weather") as mock_upsert,
    ):
        mock_fetch.side_effect = pipeline_data["hourly"]

        mock_transform.side_effect = pipeline_data["transformed"]

        mock_upsert.side_effect = len

        yield {
            "fetch": mock_fetch,
            "transform": mock_transform,
            "upsert": mock_upsert,
        }


def test_run_success(mock_pipeline, pipeline_data):
    result = run()

    assert result == len(pipeline_data["all_rows"])


def test_run_fetch_calls(mock_pipeline):
    run()

    expected_calls = [call(lat, lon) for lat, lon in CITIES.values()]

    assert mock_pipeline["fetch"].call_count == len(CITIES)

    assert mock_pipeline["fetch"].call_args_list == expected_calls


def test_run_transform_calls(mock_pipeline, pipeline_data):
    run()

    expected_calls = [
        call(city, hourly)
        for city, hourly in zip(
            CITIES,
            pipeline_data["hourly"],
            strict=True,
        )
    ]

    assert mock_pipeline["transform"].call_args_list == expected_calls


def test_run_upsert_all_rows(mock_pipeline, pipeline_data):
    run()

    mock_pipeline["upsert"].assert_called_once_with(pipeline_data["all_rows"])


def test_run_execution_order(mock_pipeline, pipeline_data):
    manager = Mock()

    manager.attach_mock(mock_pipeline["fetch"], "fetch")
    manager.attach_mock(mock_pipeline["transform"], "transform")
    manager.attach_mock(mock_pipeline["upsert"], "upsert")

    run()

    expected_calls = []

    for index, (city, (lat, lon)) in enumerate(CITIES.items()):
        expected_calls.append(call.fetch(lat, lon))

        expected_calls.append(
            call.transform(
                city,
                pipeline_data["hourly"][index],
            )
        )

    expected_calls.append(call.upsert(pipeline_data["all_rows"]))

    assert manager.mock_calls == expected_calls


def test_run_api_error(mock_pipeline, pipeline_data):
    mock_pipeline["fetch"].side_effect = [
        pipeline_data["hourly"][0],
        requests.exceptions.Timeout("API unavailable"),
    ]

    with pytest.raises(requests.exceptions.Timeout):
        run()

    assert mock_pipeline["fetch"].call_count == 2

    assert mock_pipeline["transform"].call_count == 1

    mock_pipeline["upsert"].assert_not_called()


def test_run_transformation_error(mock_pipeline):
    mock_pipeline["transform"].side_effect = ValueError("Invalid weather data")

    with pytest.raises(ValueError):
        run()

    mock_pipeline["fetch"].assert_called_once()
    mock_pipeline["transform"].assert_called_once()
    mock_pipeline["upsert"].assert_not_called()


def test_run_database_error(mock_pipeline):
    mock_pipeline["upsert"].side_effect = psycopg2.OperationalError("Database unavailable")

    with pytest.raises(psycopg2.OperationalError):
        run()

    assert mock_pipeline["fetch"].call_count == len(CITIES)

    assert mock_pipeline["transform"].call_count == len(CITIES)

    mock_pipeline["upsert"].assert_called_once()


def test_run_no_cities(mock_pipeline):
    with patch("app.ingest.CITIES", {}):
        result = run()

    assert result == 0

    mock_pipeline["fetch"].assert_not_called()
    mock_pipeline["transform"].assert_not_called()
    mock_pipeline["upsert"].assert_called_once_with([])


def test_run_output(mock_pipeline, pipeline_data, capsys):
    run()

    captured = capsys.readouterr()

    expected_count = len(pipeline_data["all_rows"])

    assert captured.out == (f"Upserted {expected_count} rows\n")
