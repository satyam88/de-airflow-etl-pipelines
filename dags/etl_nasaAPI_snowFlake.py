# Import DAG and the @task decorator from the Airflow 3 Task SDK
from airflow.sdk import DAG, task

# HttpOperator calls a REST API using an Airflow Connection
from airflow.providers.http.operators.http import HttpOperator

# SnowflakeHook connects to Snowflake using an Airflow Connection
from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook

# datetime is used for the DAG start date
from datetime import datetime, timedelta


# -----------------------------
# Step 1: Configuration
# -----------------------------
SNOWFLAKE_CONN_ID = "my_snowflake_connection"   # Snowflake account (airflow_settings.yaml)
NASA_CONN_ID = "nasa_api"                        # https://api.nasa.gov with the API key
TABLE = "AIRFLOW_DB.PUBLIC.apod_data"            # database.schema.table in Snowflake


# -----------------------------
# Step 2: Define the DAG
# -----------------------------
# Every day: get NASA's Astronomy Picture of the Day (APOD) and store it in Snowflake
# -----------------------------
with DAG(
    dag_id="nasa_apod_snowflake",
    start_date=datetime(2025, 1, 1),
    schedule="@daily",
    catchup=False,
    default_args={"owner": "airflow", "retries": 2, "retry_delay": timedelta(minutes=2)},
    tags=["nasa", "snowflake", "etl"],
) as dag:

    # -----------------------------
    # Step 3: Create the table if it doesn't exist in Snowflake
    # -----------------------------
    @task()
    def create_table():
        snowflake_hook = SnowflakeHook(snowflake_conn_id=SNOWFLAKE_CONN_ID)
        snowflake_hook.run(f"""
            CREATE TABLE IF NOT EXISTS {TABLE} (
                id          INT AUTOINCREMENT PRIMARY KEY,
                title       VARCHAR(255),
                explanation STRING,
                url         STRING,
                date        DATE,
                media_type  VARCHAR(50),
                created_at  TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
            );
        """)

    # -----------------------------
    # Step 4: Extract the NASA API data (APOD)
    # -----------------------------
    # The API key is read from the connection's "extra" field with a Jinja template,
    # so the key never appears in the DAG code.
    extract_apod = HttpOperator(
        task_id="extract_apod",
        http_conn_id=NASA_CONN_ID,
        endpoint="planetary/apod?api_key={{ conn.nasa_api.extra_dejson.api_key }}",
        method="GET",
        response_filter=lambda response: response.json(),   # pass the JSON to the next task
    )

    # -----------------------------
    # Step 5: Transform the data
    # -----------------------------
    @task()
    def transform_apod_data(response):
        # Keep only the fields we store. A missing date would break the DATE column,
        # so we fail clearly instead of inserting an empty string.
        if not response.get("date"):
            raise ValueError(f"APOD response has no date: {response}")

        return {
            "title": response.get("title", ""),
            "explanation": response.get("explanation", ""),
            "url": response.get("url", ""),
            "date": response["date"],
            "media_type": response.get("media_type", ""),
        }

    # -----------------------------
    # Step 6: Load the data into Snowflake
    # -----------------------------
    @task()
    def load_data_to_snowflake(apod_data):
        snowflake_hook = SnowflakeHook(snowflake_conn_id=SNOWFLAKE_CONN_ID)

        # %(name)s placeholders pass the values safely (no SQL injection)
        snowflake_hook.run(
            f"""
            INSERT INTO {TABLE} (title, explanation, url, date, media_type)
            VALUES (%(title)s, %(explanation)s, %(url)s, %(date)s, %(media_type)s);
            """,
            parameters=apod_data,
        )

    # -----------------------------
    # Step 7: Task dependencies
    # -----------------------------
    # create_table -> extract_apod -> transform -> load
    transformed = transform_apod_data(extract_apod.output)
    create_table() >> extract_apod
    load_data_to_snowflake(transformed)
