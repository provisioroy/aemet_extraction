"""DAG on demand. It generates the data/stations.csv with the selected regions.
This DAG its not scheduled, it runs manually from the interface and retrieves all stations in those regions
This was made so the data retrieved could be extended if hardware improves
"""
import os
from datetime import datetime, timedelta
from pathlib import Path

from airflow.sdk import Param, Variable, dag, task

DATA_DIR = Path(os.getenv("METEO_DATA_DIR", "/opt/airflow/data"))

PROVINCES = [
    "A CORUÑA",
    "ALBACETE",
    "ALICANTE",
    "ALMERIA",
    "ARABA/ALAVA",
    "ASTURIAS",
    "AVILA",
    "BADAJOZ",
    "BALEARES",
    "BARCELONA",
    "BIZKAIA",
    "BURGOS",
    "CACERES",
    "CADIZ",
    "CANTABRIA",
    "CASTELLON",
    "CEUTA",
    "CIUDAD REAL",
    "CORDOBA",
    "CUENCA",
    "GIPUZKOA",
    "GIRONA",
    "GRANADA",
    "GUADALAJARA",
    "HUELVA",
    "HUESCA",
    "ILLES BALEARS",
    "JAEN",
    "LA RIOJA",
    "LAS PALMAS",
    "LEON",
    "LLEIDA",
    "LUGO",
    "MADRID",
    "MALAGA",
    "MELILLA",
    "MURCIA",
    "NAVARRA",
    "OURENSE",
    "PALENCIA",
    "PONTEVEDRA",
    "SALAMANCA",
    "SANTA CRUZ DE TENERIFE",
    "SEGOVIA",
    "SEVILLA",
    "SORIA",
    "STA. CRUZ DE TENERIFE",
    "TARRAGONA",
    "TERUEL",
    "TOLEDO",
    "VALENCIA",
    "VALLADOLID",
    "ZAMORA",
    "ZARAGOZA",
]


@dag(
    dag_id="meteo_stations",
    schedule=None,  # manual execution only
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    params={
        "regions": Param(
            ["CACERES"],
            type="array",
            items={"type": "string", "enum": PROVINCES},
            title="Provincias",
        )
    },
    default_args={"retries": 0, "retry_delay": timedelta(minutes=0)},
    tags=["meteo", "aemet"],
)
def meteo_stations():

    @task
    def extract_stations_task(params=None) -> int:
        from meteo.aemet_stations_extractor import extract_stations  # including the import inside the tasks allowing faster parsing.

        provinces = [p.strip() for p in params["regions"] if p.strip()]

        n = extract_stations(
            api_key=Variable.get("aemet_api_key"),
            provinces=provinces,
            output_path=DATA_DIR / "stations.csv",
        )

        Variable.set("meteo_provinces", provinces, serialize_json=True)

    extract_stations_task()


meteo_stations()