# Import DAG and the @task decorator from the Airflow 3 Task SDK
# @task turns a normal Python function into an Airflow task (TaskFlow API)
from airflow.sdk import DAG, task

# HttpHook is used to call REST APIs using an Airflow Connection
from airflow.providers.http.hooks.http import HttpHook

# PostgresHook is used to connect to PostgreSQL using an Airflow Connection
from airflow.providers.postgres.hooks.postgres import PostgresHook

# datetime is used for the DAG start date
from datetime import datetime


# -----------------------------
# Step 1: Define configuration variables
# -----------------------------

# Latitude and longitude of the location we want weather for (Manali, India)
LATITUDE = 32.2396
LONGITUDE = 77.1887

# Airflow Connection IDs (created from airflow_settings.yaml or Admin -> Connections)
POSTGRES_CONN_ID = "weather_db"      # PostgreSQL database that stores the results
API_CONN_ID = "open_meteo_api"       # Open-Meteo weather API


# -----------------------------
# Step 2: Define the DAG (Workflow)
# -----------------------------
# dag_id: Unique name of the DAG in the Airflow UI
# schedule: How often the DAG runs (@daily = once per day)
# catchup=False: Do not run missed historical jobs
# retries: Retry a failed task 2 times (useful when an API is briefly down)
# -----------------------------

with DAG(
    dag_id="weather_etl_pipeline",
    start_date=datetime(2024, 1, 1),
    schedule="@daily",
    catchup=False,
    default_args={"owner": "airflow", "retries": 2},
    tags=["weather", "etl"],
) as dag:

    # -----------------------------
    # Step 3: Extract Task
    # -----------------------------
    @task()
    def extract_weather_data():
        """
        Extract current weather from the Open-Meteo API using the HTTP Connection.
        This is the 'E' (Extract) step of ETL.
        """

        # Create an HTTP Hook using the connection defined in Airflow
        http_hook = HttpHook(http_conn_id=API_CONN_ID, method="GET")

        # Build the API endpoint (the host comes from the connection)
        # Full URL example:
        # https://api.open-meteo.com/v1/forecast?latitude=32.2396&longitude=77.1887
        #                                        &current_weather=true
        endpoint = (
            f"/v1/forecast?latitude={LATITUDE}&longitude={LONGITUDE}"
            "&current_weather=true"
        )

        # Call the API. HttpHook raises an error automatically if the status is not 2xx,
        # so Airflow marks the task as failed and retries it.
        response = http_hook.run(endpoint)

        # Return the JSON response (Airflow passes it to the next task through XCom)
        return response.json()


    # -----------------------------
    # Step 4: Transform Task
    # -----------------------------
    @task()
    def transform_weather_data(weather_data):
        """
        Keep only the fields we need and give them clean names.
        This is the 'T' (Transform) step of ETL.
        """

        # The API puts the current reading under the "current_weather" key
        current_weather = weather_data["current_weather"]

        # Build a small, clean dictionary (one row for the table)
        transformed_data = {
            "latitude": LATITUDE,
            "longitude": LONGITUDE,
            "temperature": current_weather["temperature"],
            "windspeed": current_weather["windspeed"],
            "winddirection": current_weather["winddirection"],
            "weathercode": current_weather["weathercode"],
        }

        # Return the row to the Load task
        return transformed_data


    # -----------------------------
    # Step 5: Load Task
    # -----------------------------
    @task()
    def load_weather_data(transformed_data):
        """
        Insert the row into PostgreSQL.
        This is the 'L' (Load) step of ETL.
        """

        # Create a Postgres Hook using the Airflow connection
        pg_hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)

        # Create the table if it does not exist yet
        pg_hook.run("""
            CREATE TABLE IF NOT EXISTS weather_data (
                latitude      FLOAT,
                longitude     FLOAT,
                temperature   FLOAT,
                windspeed     FLOAT,
                winddirection FLOAT,
                weathercode   INT,
                timestamp     TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            );
        """)

        # Insert one row; %s placeholders keep the query safe from SQL injection
        pg_hook.run(
            """
            INSERT INTO weather_data
                (latitude, longitude, temperature, windspeed, winddirection, weathercode)
            VALUES (%s, %s, %s, %s, %s, %s);
            """,
            parameters=(
                transformed_data["latitude"],
                transformed_data["longitude"],
                transformed_data["temperature"],
                transformed_data["windspeed"],
                transformed_data["winddirection"],
                transformed_data["weathercode"],
            ),
        )


    # -----------------------------
    # Step 6: Define the ETL Workflow (Task Dependencies)
    # -----------------------------
    # Passing one task's output into the next creates the order:
    # Extract -> Transform -> Load
    # -----------------------------
    weather_data = extract_weather_data()
    transformed_data = transform_weather_data(weather_data)
    load_weather_data(transformed_data)
