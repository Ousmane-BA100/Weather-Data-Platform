import os, time
from prometheus_client import start_http_server, Gauge
import psycopg2

count = Gauge('weather_rows_total', 'Number of weather rows in raw table')
age = Gauge('weather_last_ingestion_age_seconds', 'Seconds since last ingestion')
healthy = Gauge('weather_postgres_up', 'Whether PostgreSQL can be queried')
start_http_server(8000)
while True:
    try:
        with psycopg2.connect(host=os.getenv('WEATHER_DB_HOST', 'postgres'), dbname=os.getenv('POSTGRES_DB', 'weather'), user=os.getenv('POSTGRES_USER', 'weather'), password=os.getenv('POSTGRES_PASSWORD', 'weather_local_only')) as conn:
            with conn.cursor() as cur:
                cur.execute('SELECT count(*), EXTRACT(EPOCH FROM (NOW()-MAX(ingested_at))) FROM raw.weather_observations')
                n, seconds = cur.fetchone()
                count.set(n)
                age.set(seconds if seconds is not None else -1)
                healthy.set(1)
    except Exception as e:
        print(e, flush=True)
        healthy.set(0)
    time.sleep(15)
