import os
from contextlib import closing
from datetime import datetime, timezone

import psycopg2
import requests
from psycopg2.extras import execute_values

CITIES = {
    "Paris": (48.8566, 2.3522),
    "Lille": (50.6292, 3.0573),
    "Lyon": (45.7640, 4.8357),
    "Bordeaux": (44.8378, -0.5792),
    "Marseille": (43.2965, 5.3698),
}

URL = "https://api.open-meteo.com/v1/forecast"


def fetch_weather(lat, lon):
    """Fetch hourly weather data from Open-Meteo."""

    response = requests.get(
        URL,
        params={
            "latitude": lat,
            "longitude": lon,
            "hourly": ("temperature_2m,relative_humidity_2m,precipitation,wind_speed_10m"),
            "past_days": 2,
            "forecast_days": 1,
            "timezone": "GMT",
        },
        timeout=30,
    )

    response.raise_for_status()

    return response.json()["hourly"]


def transform_weather(city, hourly):
    """Transform hourly weather data into database rows."""

    rows = []

    for timestamp, temperature, humidity, precipitation, wind_speed in zip(
        hourly["time"],
        hourly["temperature_2m"],
        hourly["relative_humidity_2m"],
        hourly["precipitation"],
        hourly["wind_speed_10m"],
        strict=True,
    ):
        observed_at = datetime.fromisoformat(timestamp)

        if observed_at.tzinfo is None:
            observed_at = observed_at.replace(tzinfo=timezone.utc)
        else:
            observed_at = observed_at.astimezone(timezone.utc)

        rows.append(
            (
                city,
                observed_at,
                temperature,
                humidity,
                precipitation,
                wind_speed,
            )
        )

    return rows


def upsert_weather(rows):
    """Insert or update weather observations in PostgreSQL."""

    if not rows:
        return 0

    with closing(
        psycopg2.connect(
            host=os.getenv("WEATHER_DB_HOST", "postgres"),
            port=os.getenv("WEATHER_DB_PORT", "5432"),
            dbname=os.getenv("WEATHER_DB_NAME", "weather"),
            user=os.getenv("WEATHER_DB_USER", "weather"),
            password=os.getenv("WEATHER_DB_PASSWORD", "weather_local_only"),
        )
    ) as conn:
        with conn:
            with conn.cursor() as cur:
                execute_values(
                    cur,
                    """
                    INSERT INTO raw.weather_observations
                    (
                        city,
                        observed_at,
                        temperature_c,
                        humidity_pct,
                        precipitation_mm,
                        wind_speed_kmh
                    )
                    VALUES %s
                    ON CONFLICT (city, observed_at)
                    DO UPDATE SET
                        temperature_c = EXCLUDED.temperature_c,
                        humidity_pct = EXCLUDED.humidity_pct,
                        precipitation_mm = EXCLUDED.precipitation_mm,
                        wind_speed_kmh = EXCLUDED.wind_speed_kmh,
                        ingested_at = NOW()
                    """,
                    rows,
                )

    return len(rows)


def run():
    """Execute the complete weather ingestion pipeline."""

    rows = []

    for city, (lat, lon) in CITIES.items():
        hourly = fetch_weather(lat, lon)
        city_rows = transform_weather(city, hourly)
        rows.extend(city_rows)

    total_rows = upsert_weather(rows)

    print(f"Upserted {total_rows} rows")

    return total_rows


if __name__ == "__main__":
    run()
