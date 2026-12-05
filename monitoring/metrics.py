import os
import time

from prometheus_client import start_http_server, Gauge
import psycopg2


# ==========================================
# 1. BUSINESS & INFRASTRUCTURE METRICS
# ==========================================

count = Gauge(
    'weather_rows_total',
    'Number of weather rows in raw table'
)

age = Gauge(
    'weather_last_ingestion_age_seconds',
    'Seconds since last ingestion'
)

healthy = Gauge(
    'weather_postgres_up',
    'Whether PostgreSQL can be queried'
)


# ==========================================
# 2. DATA QUALITY METRICS
# ==========================================

null_values = Gauge(
    'weather_null_values',
    'Number of rows with missing weather values'
)

duplicate_rows = Gauge(
    'weather_duplicate_rows',
    'Number of excess duplicate weather rows'
)

invalid_values = Gauge(
    'weather_invalid_values',
    'Number of rows with invalid weather values'
)

quality_status = Gauge(
    'weather_data_quality_status',
    'Data quality status: 1=PASS, 0=FAIL, -1=UNKNOWN'
)


# Initial state: quality not yet evaluated
null_values.set(float('nan'))
duplicate_rows.set(float('nan'))
invalid_values.set(float('nan'))
quality_status.set(-1)
healthy.set(0)


# ==========================================
# 3. START PROMETHEUS HTTP SERVER
# ==========================================

start_http_server(8000)


# ==========================================
# 4. COLLECT METRICS
# ==========================================

while True:

    conn = None

    try:

        conn = psycopg2.connect(
            host=os.getenv('WEATHER_DB_HOST', 'postgres'),
            dbname=os.getenv('POSTGRES_DB', 'weather'),
            user=os.getenv('POSTGRES_USER', 'weather'),
            password=os.getenv(
                'POSTGRES_PASSWORD',
                'weather_local_only'
            ),
            connect_timeout=5
        )

        with conn.cursor() as cur:

            # ----------------------------------
            # Business metrics and data quality
            # ----------------------------------

            cur.execute("""
                SELECT
                    COUNT(*),

                    EXTRACT(
                        EPOCH FROM (NOW() - MAX(ingested_at))
                    ),

                    COUNT(*) FILTER (
                        WHERE temperature_c IS NULL
                           OR humidity_pct IS NULL
                           OR precipitation_mm IS NULL
                           OR wind_speed_kmh IS NULL
                    ),

                    COUNT(*) FILTER (
                        WHERE temperature_c NOT BETWEEN -90 AND 60
                           OR humidity_pct NOT BETWEEN 0 AND 100
                           OR precipitation_mm < 0
                           OR wind_speed_kmh < 0
                    )

                FROM raw.weather_observations
            """)

            n, seconds, nb_nulls, nb_invalid = cur.fetchone()

            # ----------------------------------
            # Duplicate rows
            # ----------------------------------

            cur.execute("""
                SELECT COALESCE(SUM(nb_rows - 1), 0)
                FROM (
                    SELECT
                        city,
                        observed_at,
                        COUNT(*) AS nb_rows
                    FROM raw.weather_observations
                    GROUP BY city, observed_at
                    HAVING COUNT(*) > 1
                ) AS duplicates
            """)

            nb_duplicates = cur.fetchone()[0]

            # ----------------------------------
            # Global quality status
            # ----------------------------------

            if n == 0:
                status = -1

            elif (
                nb_nulls == 0
                and nb_duplicates == 0
                and nb_invalid == 0
            ):
                status = 1

            else:
                status = 0

            # ----------------------------------
            # Update Prometheus metrics
            # ----------------------------------

            count.set(n)

            age.set(
                seconds if seconds is not None else -1
            )

            null_values.set(nb_nulls)
            duplicate_rows.set(nb_duplicates)
            invalid_values.set(nb_invalid)
            quality_status.set(status)

            healthy.set(1)

    except Exception as e:

        print(e, flush=True)

        healthy.set(0)

        count.set(float('nan'))
        age.set(-1)

        null_values.set(float('nan'))
        duplicate_rows.set(float('nan'))
        invalid_values.set(float('nan'))

        quality_status.set(-1)

    finally:

        if conn is not None:
            conn.close()

    time.sleep(15)