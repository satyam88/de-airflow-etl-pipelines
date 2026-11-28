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
TABLE = "AIRFLOW_DB.PUBLIC.epic_data"            # database.schema.table in Snowflake


# -----------------------------
# Step 2: Define the DAG
# -----------------------------
# Every day: get the newest photo of the whole Earth from NASA EPIC
# (a camera on the DSCOVR satellite) and store it in Snowflake
# -----------------------------
with DAG(
    dag_id="nasa_epic_snowflake",
    start_date=datetime(2026, 1, 1),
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
                identifier  VARCHAR(50),
                caption     STRING,
                image_date  TIMESTAMP_NTZ,
                image_url   STRING,
                lat         FLOAT,
                lon         FLOAT,
                created_at  TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
            );
        """)

    # -----------------------------
    # Step 4: Extract the NASA API data (EPIC)
    # -----------------------------
    # The API key is read from the connection's "extra" field with a Jinja template,
    # so the key never appears in the DAG code.
    # EPIC/api/natural returns all photos of the newest day NASA has published.
    # We send no date: new photos usually appear 2-4 days late, so "yesterday"
    # would often return an empty list.
    extract_epic = HttpOperator(
        task_id="extract_epic",
        http_conn_id=NASA_CONN_ID,
        endpoint="EPIC/api/natural?api_key={{ conn.nasa_api.extra_dejson.api_key }}",
        method="GET",
        response_filter=lambda response: response.json(),   # pass the JSON to the next task
    )

    # -----------------------------
    # Step 5: Transform the data
    # -----------------------------
    @task()
    def transform_epic_data(response):
        # The API returns a list of photos (about 10-20 per day).
        # An empty list means there is nothing to load, so we fail clearly.
        if not response:
            raise ValueError(f"EPIC returned no images: {response}")

        rows = []
        for img in response:                    # every photo of the newest day
            day = img["date"][:10]              # "2026-11-25 00:13:03" -> "2026-11-25"
            year, month, dd = day.split("-")

            # The JSON has only the file name, so we build the full image link
            image_url = (
                f"https://epic.gsfc.nasa.gov/archive/natural/"
                f"{year}/{month}/{dd}/jpg/{img['image']}.jpg"
            )

            rows.append({
                "identifier": img["identifier"],
                "caption": img.get("caption", ""),
                "image_date": img["date"],
                "image_url": image_url,
                "lat": img["centroid_coordinates"]["lat"],   # point of Earth in the centre
                "lon": img["centroid_coordinates"]["lon"],
            })
        return rows

    # -----------------------------
    # Step 6: Load the data into Snowflake
    # -----------------------------
    @task()
    def load_data_to_snowflake(epic_rows):
        snowflake_hook = SnowflakeHook(snowflake_conn_id=SNOWFLAKE_CONN_ID)

        # MERGE adds a photo only if its identifier is not in the table yet,
        # so running the DAG again never creates duplicate rows.
        # %(name)s placeholders pass the values safely (no SQL injection)
        merge_sql = f"""
            MERGE INTO {TABLE} AS t
            USING (
                SELECT %(identifier)s AS identifier,
                       %(caption)s    AS caption,
                       %(image_date)s::TIMESTAMP_NTZ AS image_date,
                       %(image_url)s  AS image_url,
                       %(lat)s::FLOAT AS lat,
                       %(lon)s::FLOAT AS lon
            ) AS s
            ON t.identifier = s.identifier
            WHEN NOT MATCHED THEN
                INSERT (identifier, caption, image_date, image_url, lat, lon)
                VALUES (s.identifier, s.caption, s.image_date, s.image_url, s.lat, s.lon);
        """

        # One connection for all photos; count how many were really new
        conn = snowflake_hook.get_conn()
        try:
            cursor = conn.cursor()
            new_rows = 0
            for row in epic_rows:
                cursor.execute(merge_sql, row)
                new_rows += cursor.rowcount
            conn.commit()
        finally:
            conn.close()

        print(f"Photos received: {len(epic_rows)}, new rows added: {new_rows}")

    # -----------------------------
    # Step 7: Task dependencies
    # -----------------------------
    # create_table -> extract_epic -> transform -> load
    transformed = transform_epic_data(extract_epic.output)
    create_table() >> extract_epic
    load_data_to_snowflake(transformed)
