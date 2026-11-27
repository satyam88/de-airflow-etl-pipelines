# ETL Pipelines with Apache Airflow 3 (Astro CLI)

Three Airflow 3 DAGs that pull data from public APIs and load it into PostgreSQL and Snowflake, running locally with the Astronomer Astro CLI.

![NASA APOD pipeline](include/nasa_architecture.png)

| DAG | Schedule | What it does |
|---|---|---|
| `weather_etl_pipeline` | daily | Current weather from the Open-Meteo API into PostgreSQL (`weather_data` table) |
| `nasa_apod_snowflake` | daily | NASA Astronomy Picture of the Day into Snowflake (`AIRFLOW_DB.PUBLIC.apod_data`) |
| `ml_pipeline` | weekly | A 3-step demo of an ML workflow (preprocess, train, evaluate) |

## Project layout

```
dags/                         DAG files
tests/dags/                   Tests: every DAG must load, have tags and retries >= 2
requirements.txt              Provider packages (http, postgres, snowflake)
docker-compose.override.yml   Extra PostgreSQL container "weather-db" for the weather data
include/                      Architecture diagram
airflow_settings.yaml         Local connections (weather_db, open_meteo_api, nasa_api, my_snowflake_connection)
Dockerfile                    Astro Runtime 3.1 (Airflow 3.1)
```

## Run it

1. Install Docker Desktop and the [Astro CLI](https://www.astronomer.io/docs/astro/cli/install-cli) (`brew install astro` on Mac, `winget install -e --id Astronomer.Astro` on Windows).
2. For the Snowflake DAG only: put your Snowflake user, password and account in `airflow_settings.yaml`, and run the setup SQL below in Snowflake.
3. Start Airflow and open http://localhost:8080:

```bash
astro dev start
```

4. Switch a DAG ON and click **Trigger**.
5. Check the weather data:

```bash
docker exec -it $(docker ps -qf name=weather-db) psql -U airflow -d airflow_db -c "SELECT * FROM weather_data ORDER BY timestamp DESC LIMIT 10;"
```

6. Run the tests:

```bash
astro dev pytest
```

If port 5432 is already used on your laptop, run `astro config set postgres.port 5435` first.

## Snowflake setup (run once in a Snowflake worksheet)

```sql
USE ROLE SYSADMIN;

-- 1. Create a warehouse for compute
CREATE WAREHOUSE IF NOT EXISTS COMPUTE_WH
  WAREHOUSE_SIZE = 'XSMALL'
  AUTO_SUSPEND = 60
  AUTO_RESUME = TRUE;

-- 2. Create the database and schema used by the DAG
CREATE DATABASE IF NOT EXISTS AIRFLOW_DB;
USE DATABASE AIRFLOW_DB;
CREATE SCHEMA IF NOT EXISTS PUBLIC;

-- 3. Find the values for the Airflow connection
SELECT
  CURRENT_ORGANIZATION_NAME()  AS org_name,
  CURRENT_ACCOUNT_NAME()       AS account_name,   -- account = <org_name>-<account_name>
  CURRENT_REGION()             AS region;
```

Check the loaded data after a DAG run:

```sql
SELECT * FROM AIRFLOW_DB.PUBLIC.apod_data ORDER BY created_at DESC;
```

## Security

- Never commit real passwords or API keys. Keep the placeholders in `airflow_settings.yaml` in Git.
- `.env` and `airflow_settings.yaml` are excluded from the Docker image by `.dockerignore`.
