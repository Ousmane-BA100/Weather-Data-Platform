CREATE SCHEMA IF NOT EXISTS raw;
CREATE SCHEMA IF NOT EXISTS staging;
CREATE SCHEMA IF NOT EXISTS marts;
CREATE TABLE IF NOT EXISTS raw.weather_observations (
 city TEXT NOT NULL, observed_at TIMESTAMPTZ NOT NULL,
 temperature_c DOUBLE PRECISION, humidity_pct INTEGER,
 precipitation_mm DOUBLE PRECISION, wind_speed_kmh DOUBLE PRECISION,
 ingested_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
 PRIMARY KEY(city, observed_at)
);
