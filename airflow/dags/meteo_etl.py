from datetime import datetime, timedelta
from pathlib import Path

from airflow.sdk import dag, task, Variable

DATA_DIR = Path("/opt/airflow/data")


@dag(
    dag_id="meteo_etl",
    schedule="0 6 * * *",
    start_date=datetime(2026, 1, 1),
    catchup=False,        
    max_active_runs=1,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=10)},
    tags=["meteo", "aemet"],
)
def meteo_etl():

    @task(execution_timeout=timedelta(hours=6))
    def extract(ds=None) -> str:
        from meteo.extract import extract_measurements

        output = DATA_DIR / "raw" / f"meteo_{ds}.csv"
        output.parent.mkdir(parents=True, exist_ok=True)

        n = extract_measurements(
            api_key=Variable.get("aemet_api_key"),
            stations_csv=DATA_DIR / "stations.csv",
            state_path=DATA_DIR / "extraction_state.json",
            output_path=output,
        )
        print(f"{n} rows extracted")
        return str(output)

    @task
    def transform(raw_path: str) -> str:
        ...                               #TODO

    @task
    def load(clean_path: str):
        ...                               #TODO

    load(transform(extract()))


meteo_etl()