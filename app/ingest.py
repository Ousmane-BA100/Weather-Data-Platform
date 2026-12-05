import os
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


def run():
    rows = []
    for city, (lat, lon) in CITIES.items():
        response = requests.get(
            URL,
            params={
                "latitude": lat,
                "longitude": lon,
                "hourly": "temperature_2m,relative_humidity_2m,precipitation,wind_speed_10m",
                "past_days": 2,
                "forecast_days": 1,
                "timezone": "GMT",
            },
            timeout=30,
        )
        response.raise_for_status()
        hourly = response.json()["hourly"]
        for i, t in enumerate(hourly["time"]):
            rows.append(
                (
                    city,
                    datetime.fromisoformat(t).replace(tzinfo=timezone.utc),
                    hourly["temperature_2m"][i],
                    hourly["relative_humidity_2m"][i],
                    hourly["precipitation"][i],
                    hourly["wind_speed_10m"][i],
                )
            )
    with psycopg2.connect(
        host=os.getenv("WEATHER_DB_HOST", "postgres"),
        port=os.getenv("WEATHER_DB_PORT", "5432"),
        dbname=os.getenv("WEATHER_DB_NAME", "weather"),
        user=os.getenv("WEATHER_DB_USER", "weather"),
        password=os.getenv("WEATHER_DB_PASSWORD", "weather_local_only"),
    ) as conn:
        with conn.cursor() as cur:
            execute_values(
                cur,
                """INSERT INTO raw.weather_observations
                (city,observed_at,temperature_c,humidity_pct,precipitation_mm,wind_speed_kmh)
                VALUES %s ON CONFLICT(city,observed_at) DO UPDATE SET
                temperature_c=EXCLUDED.temperature_c, humidity_pct=EXCLUDED.humidity_pct,
                precipitation_mm=EXCLUDED.precipitation_mm, wind_speed_kmh=EXCLUDED.wind_speed_kmh,
                ingested_at=NOW()""",
                rows,
            )
    print(f"Upserted {len(rows)} rows")
    return len(rows)


if __name__ == "__main__":
    run()
