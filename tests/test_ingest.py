from datetime import datetime, timezone

import pytest

from app.ingest import transform_weather


@pytest.fixture
def sample_hourly():
    """Return sample hourly weather data."""

    return {
        "time": [
            "2026-12-05T08:00",
            "2026-12-05T09:00",
        ],
        "temperature_2m": [5.2, 6.1],
        "relative_humidity_2m": [85, 80],
        "precipitation": [0.2, 0.0],
        "wind_speed_10m": [12.5, 14.2],
    }


def test_transform_weather_row_count(sample_hourly):
    rows = transform_weather("Paris", sample_hourly)

    assert len(rows) == 2


def test_transform_weather_values(sample_hourly):
    rows = transform_weather("Paris", sample_hourly)

    expected = (
        "Paris",
        datetime(2026, 12, 5, 8, 0, tzinfo=timezone.utc),
        5.2,
        85,
        0.2,
        12.5,
    )

    assert rows[0] == expected


def test_transform_weather_timezone(sample_hourly):
    rows = transform_weather("Paris", sample_hourly)

    assert rows[0][1].tzinfo == timezone.utc


def test_transform_weather_empty_data():
    hourly = {
        "time": [],
        "temperature_2m": [],
        "relative_humidity_2m": [],
        "precipitation": [],
        "wind_speed_10m": [],
    }

    rows = transform_weather("Paris", hourly)

    assert rows == []


def test_transform_weather_invalid_lengths(sample_hourly):
    sample_hourly["relative_humidity_2m"] = [85]

    with pytest.raises(ValueError):
        transform_weather("Paris", sample_hourly)


def test_transform_weather_missing_field(sample_hourly):
    del sample_hourly["temperature_2m"]

    with pytest.raises(KeyError):
        transform_weather("Paris", sample_hourly)


def test_transform_weather_invalid_timestamp(sample_hourly):
    sample_hourly["time"][0] = "invalid-date"

    with pytest.raises(ValueError):
        transform_weather("Paris", sample_hourly)


def test_transform_weather_timezone_offset(sample_hourly):
    sample_hourly["time"][0] = "2026-12-05T09:00:00+01:00"

    rows = transform_weather("Paris", sample_hourly)

    assert rows[0][1] == datetime(
        2026,
        12,
        5,
        8,
        0,
        tzinfo=timezone.utc,
    )

    assert rows[0][1].tzinfo == timezone.utc
