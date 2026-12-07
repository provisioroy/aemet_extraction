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

    @task
    def sync_stations() -> int:
        from meteo.aemet_stations_extractor import extract_stations

        provinces = Variable.get(
            "meteo_provinces",
            default=["CACERES"],
            deserialize_json=True,
        )

        return extract_stations(
            api_key=Variable.get("aemet_api_key"),
            provinces=provinces,
            output_path=DATA_DIR / "stations.csv",
        )

    @task(execution_timeout=timedelta(hours=6))
    def extract(ds=None) -> str:
        from meteo.aemet_data_extractor import extract_measurements #import inside the task allowing faster parsing

        output = DATA_DIR / "meteo_data.csv"

        n = extract_measurements(
            api_key=Variable.get("aemet_api_key"),
            stations_csv=DATA_DIR / "stations.csv",
            state_path=DATA_DIR / "extraction_state.json",
            output_path=output,
            incidents_path=DATA_DIR / "incidents.jsonl",
            years=int(Variable.get("years", default="10"))
        )
        print(f"{n} rows extracted")
        return str(output)

    @task(execution_timeout=timedelta(minutes=30))
    def transform(raw_path: str) -> str:
        from meteo.aemet_transformer import transform_measurements  #import inside the task allowing faster parsing

        output = DATA_DIR / "meteo_data_clean.parquet"

        n = transform_measurements(
            raw_path=Path(raw_path),
            output_path=output,
        )
        print(f"{n} clean rows -> {output}")
        return str(output)

    @task(execution_timeout=timedelta(minutes=30))
    def load(clean_path: str) -> int:
        from meteo.aemet_loader import load_measurements  # import inside the task allowing faster parsing

        n = load_measurements(Path(clean_path))
        print(f"{n} rows loaded into PostgreSQL")
        return n

    stations = sync_stations()
    raw = extract()
    clean = transform(raw)
    load(clean)


meteo_etl()