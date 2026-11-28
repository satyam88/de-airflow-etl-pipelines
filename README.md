# ETL Pipelines with Apache Airflow 3 (Astro CLI)

Three Airflow 3 DAGs that pull data from public APIs and load it into PostgreSQL and Snowflake, running locally with the Astronomer Astro CLI.

![NASA EPIC pipeline](include/nasa_architecture.png)

| DAG | Schedule | What it does |
|---|---|---|
| `weather_etl_pipeline` | daily | Current weather from the Open-Meteo API into PostgreSQL (`weather_data` table) |
| `nasa_epic_snowflake` | daily | NASA EPIC photos of the whole Earth into Snowflake (`AIRFLOW_DB.PUBLIC.epic_data`), one row per photo, MERGE so re-runs add no duplicates |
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

## Snowflake setup (run once in Snowflake)

In Snowsight open **Workspaces → + Add new → SQL File**, paste the SQL and use **▼ → Run All** (▶ alone runs only the statement the cursor is on).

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
  CURRENT_USER()               AS user_name;
```

Check the loaded data after a DAG run:

```sql
USE ROLE SYSADMIN;
USE WAREHOUSE COMPUTE_WH;
USE DATABASE AIRFLOW_DB;
USE SCHEMA PUBLIC;

-- 1. Which tables exist?
SHOW TABLES;

-- 2. Columns of the table
DESCRIBE TABLE EPIC_DATA;

-- 3. All photos, newest first (open an image_url in a browser to see the photo)
SELECT * FROM EPIC_DATA ORDER BY image_date DESC;

-- 4. How many photos per day?
SELECT DATE(image_date) AS photo_day, COUNT(*) AS photos
FROM EPIC_DATA
GROUP BY photo_day
ORDER BY photo_day;

-- 5. Duplicate check (should return no rows)
SELECT identifier, COUNT(*) AS cnt
FROM EPIC_DATA
GROUP BY identifier
HAVING COUNT(*) > 1;
```

EPIC photos are published 2-4 days after they are taken. When a run sees a day that is already loaded, it adds no rows: that is the MERGE working.

## Security

- Never commit real passwords or API keys. Keep the placeholders in `airflow_settings.yaml` in Git.
- `.env` and `airflow_settings.yaml` are excluded from the Docker image by `.dockerignore`.
