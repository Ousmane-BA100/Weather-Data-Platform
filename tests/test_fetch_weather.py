from unittest.mock import Mock, patch

import pytest
import requests

from app.ingest import URL, fetch_weather


@pytest.fixture
def sample_api_response():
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


def test_fetch_weather_success(sample_api_response):
    mock_response = Mock()

    mock_response.json.return_value = sample_api_response
    mock_response.raise_for_status.return_value = None

    with patch("app.ingest.requests.get") as mock_get:
        mock_get.return_value = mock_response

        result = fetch_weather(48.8566, 2.3522)

        assert result == sample_api_response["hourly"]

        mock_get.assert_called_once()
        mock_response.raise_for_status.assert_called_once()
        mock_response.json.assert_called_once()


def test_fetch_weather_request_parameters(sample_api_response):
    mock_response = Mock()

    mock_response.json.return_value = sample_api_response
    mock_response.raise_for_status.return_value = None

    with patch("app.ingest.requests.get") as mock_get:
        mock_get.return_value = mock_response

        fetch_weather(48.8566, 2.3522)

        mock_get.assert_called_once_with(
            URL,
            params={
                "latitude": 48.8566,
                "longitude": 2.3522,
                "hourly": ("temperature_2m,relative_humidity_2m,precipitation,wind_speed_10m"),
                "past_days": 2,
                "forecast_days": 1,
                "timezone": "GMT",
            },
            timeout=30,
        )


def test_fetch_weather_http_error():
    mock_response = Mock()

    mock_response.raise_for_status.side_effect = requests.exceptions.HTTPError("500 Server Error")

    with patch("app.ingest.requests.get") as mock_get:
        mock_get.return_value = mock_response

        with pytest.raises(requests.exceptions.HTTPError):
            fetch_weather(48.8566, 2.3522)

        mock_response.json.assert_not_called()


def test_fetch_weather_timeout():
    with patch("app.ingest.requests.get") as mock_get:
        mock_get.side_effect = requests.exceptions.Timeout("Request timed out")

        with pytest.raises(requests.exceptions.Timeout):
            fetch_weather(48.8566, 2.3522)


def test_fetch_weather_connection_error():
    with patch("app.ingest.requests.get") as mock_get:
        mock_get.side_effect = requests.exceptions.ConnectionError("Connection unavailable")

        with pytest.raises(requests.exceptions.ConnectionError):
            fetch_weather(48.8566, 2.3522)


def test_fetch_weather_missing_hourly():
    mock_response = Mock()

    mock_response.json.return_value = {
        "latitude": 48.8566,
        "longitude": 2.3522,
    }

    mock_response.raise_for_status.return_value = None

    with patch("app.ingest.requests.get") as mock_get:
        mock_get.return_value = mock_response

        with pytest.raises(KeyError):
            fetch_weather(48.8566, 2.3522)


def test_fetch_weather_invalid_json():
    mock_response = Mock()

    mock_response.raise_for_status.return_value = None

    mock_response.json.side_effect = requests.exceptions.JSONDecodeError("Invalid JSON", "", 0)

    with patch("app.ingest.requests.get") as mock_get:
        mock_get.return_value = mock_response

        with pytest.raises(requests.exceptions.JSONDecodeError):
            fetch_weather(48.8566, 2.3522)
