from __future__ import annotations

import logging
import os
from pathlib import Path

import pandas as pd
import psycopg2
from psycopg2 import sql
from psycopg2.extras import execute_values

from meteo.aemet_transformer import OUTPUT_COLUMNS

log = logging.getLogger(__name__)

TABLE = "measurements"
VIEW = "v_measurements"
INDEX = "ix_measurements_indicativo_fecha"


CREATE_TABLE = """
CREATE TABLE IF NOT EXISTS "measurements" (
    "fecha"               DATE NOT NULL,
    "indicativo"          TEXT NOT NULL,
    "nombre"              TEXT NOT NULL,
    "provincia"           TEXT NOT NULL,
    "altitud"             INTEGER,
    "tmed"                DOUBLE PRECISION,
    "prec"                DOUBLE PRECISION,
    "precQualifier"       TEXT NOT NULL DEFAULT '',
    "tmin"                DOUBLE PRECISION,
    "horatmin"            TEXT NOT NULL DEFAULT '',
    "horatminVarias"      BOOLEAN NOT NULL DEFAULT FALSE,
    "horatminInvalid"     BOOLEAN NOT NULL DEFAULT FALSE,
    "tmax"                DOUBLE PRECISION,
    "horatmax"            TEXT NOT NULL DEFAULT '',
    "horatmaxVarias"      BOOLEAN NOT NULL DEFAULT FALSE,
    "horatmaxInvalid"     BOOLEAN NOT NULL DEFAULT FALSE,
    "dir"                 DOUBLE PRECISION,
    "dirQualifier"        TEXT NOT NULL DEFAULT '',
    "velmedia"            DOUBLE PRECISION,
    "racha"               DOUBLE PRECISION,
    "horaracha"           TEXT NOT NULL DEFAULT '',
    "horarachaVarias"     BOOLEAN NOT NULL DEFAULT FALSE,
    "horarachaInvalid"    BOOLEAN NOT NULL DEFAULT FALSE,
    "sol"                 DOUBLE PRECISION,
    "presMax"             DOUBLE PRECISION,
    "horaPresMax"         TEXT NOT NULL DEFAULT '',
    "horaPresMaxVarias"   BOOLEAN NOT NULL DEFAULT FALSE,
    "horaPresMaxInvalid"  BOOLEAN NOT NULL DEFAULT FALSE,
    "presMin"             DOUBLE PRECISION,
    "horaPresMin"         TEXT NOT NULL DEFAULT '',
    "horaPresMinVarias"   BOOLEAN NOT NULL DEFAULT FALSE,
    "horaPresMinInvalid"  BOOLEAN NOT NULL DEFAULT FALSE,
    PRIMARY KEY ("fecha", "indicativo")
)
"""

CREATE_INDEX = f"""
CREATE INDEX IF NOT EXISTS "{INDEX}"
ON "{TABLE}" ("indicativo", "fecha")
"""

CREATE_VIEW = """
CREATE OR REPLACE VIEW "v_measurements" AS
SELECT
    m.*,
    CASE m."precQualifier"
        WHEN 'IP' THEN 'Precipitación < 0.1 mm'
        WHEN 'ACUM' THEN 'Precipitación acumulada sin cantidad'
        ELSE ''
    END AS "precDescripcion",
    CASE m."dirQualifier"
        WHEN 'VARIABLE' THEN 'Dirección variable'
        WHEN 'SIN_DATO' THEN 'Sin dato'
        ELSE ''
    END AS "dirDescripcion",
    CASE
        WHEN m."horatmin" ~ '^[0-9]{2}$' THEN (m."horatmin" || ':00')::time
        WHEN m."horatmin" ~ '^[0-9]{2}:[0-9]{2}$' THEN m."horatmin"::time
    END AS "horatminTime",
    CASE
        WHEN m."horatmax" ~ '^[0-9]{2}$' THEN (m."horatmax" || ':00')::time
        WHEN m."horatmax" ~ '^[0-9]{2}:[0-9]{2}$' THEN m."horatmax"::time
    END AS "horatmaxTime",
    CASE
        WHEN m."horaracha" ~ '^[0-9]{2}$' THEN (m."horaracha" || ':00')::time
        WHEN m."horaracha" ~ '^[0-9]{2}:[0-9]{2}$' THEN m."horaracha"::time
    END AS "horarachaTime",
    CASE
        WHEN m."horaPresMax" ~ '^[0-9]{2}$' THEN (m."horaPresMax" || ':00')::time
        WHEN m."horaPresMax" ~ '^[0-9]{2}:[0-9]{2}$' THEN m."horaPresMax"::time
    END AS "horaPresMaxTime",
    CASE
        WHEN m."horaPresMin" ~ '^[0-9]{2}$' THEN (m."horaPresMin" || ':00')::time
        WHEN m."horaPresMin" ~ '^[0-9]{2}:[0-9]{2}$' THEN m."horaPresMin"::time
    END AS "horaPresMinTime"
FROM "measurements" AS m
"""

_COLUMNS_SQL = ", ".join(f'"{column}"' for column in OUTPUT_COLUMNS)
_UPDATES_SQL = ", ".join(
    f'"{column}" = EXCLUDED."{column}"'
    for column in OUTPUT_COLUMNS
    if column not in ("fecha", "indicativo")
)

INSERT_SQL = f"""
    INSERT INTO "{TABLE}" ({_COLUMNS_SQL})
    VALUES %s
    ON CONFLICT ("fecha", "indicativo")
    DO UPDATE SET {_UPDATES_SQL}
"""


def _connect(dbname: str):
    password = os.getenv("METEO_DB_PASSWORD") or os.getenv("POSTGRES_PASSWORD")
    if not password:
        raise RuntimeError("Falta METEO_DB_PASSWORD o POSTGRES_PASSWORD")

    return psycopg2.connect(
        host=os.getenv("METEO_DB_HOST", "postgres"),
        port=int(os.getenv("METEO_DB_PORT", "5432")),
        dbname=dbname,
        user=os.getenv("METEO_DB_USER", "airflow"),
        password=password,
        connect_timeout=10,
        application_name="airflow-meteo-load",
    )


def _ensure_database() -> None:
    db_name = os.getenv("METEO_DB_NAME", "meteo")

    # CREATE DATABASE cannot run inside a transaction
    conn = _connect("postgres")
    conn.autocommit = True
    try:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT 1 FROM pg_database WHERE datname = %s",
                (db_name,),
            )
            if cur.fetchone() is None:
                cur.execute(
                    sql.SQL("CREATE DATABASE {}").format(
                        sql.Identifier(db_name)
                    )
                )
                log.info("database %s created", db_name)
    finally:
        conn.close()


def _read_clean(clean_path: Path) -> pd.DataFrame:
    if not clean_path.exists():
        raise FileNotFoundError(f"Parquet no encontrado: {clean_path}")

    df = pd.read_parquet(clean_path)

    missing = [column for column in OUTPUT_COLUMNS if column not in df.columns]
    if missing:
        raise ValueError(
            "Parquet file don't have the expected schema"
            f"Execute Transform. Missing: {missing}"
        )

    df = df[OUTPUT_COLUMNS].copy()
    df["fecha"] = pd.to_datetime(df["fecha"], errors="coerce").dt.date

    invalid_dates = int(df["fecha"].isna().sum())
    if invalid_dates:
        log.warning("dropping %d rows with invalid fecha", invalid_dates)
        df = df[df["fecha"].notna()].copy()

    before = len(df)
    df = df.drop_duplicates(subset=["fecha", "indicativo"], keep="last")
    if len(df) != before:
        log.info("dedup in load: removed %d rows", before - len(df))

    return df


def _to_python(value):
    if value is None or pd.isna(value):
        return None
    if isinstance(value, pd.Timestamp):
        return value.date()
    if hasattr(value, "item"):
        return value.item()
    return value


def load_measurements(clean_path: Path) -> int:
    """Load the clean Parquet into meteo.public.measurements with upsert."""
    path = Path(clean_path)

    df = _read_clean(path)
    _ensure_database()

    rows = [
        tuple(_to_python(value) for value in row)
        for row in df.itertuples(index=False, name=None)
    ]

    db_name = os.getenv("METEO_DB_NAME", "meteo")
    conn = _connect(db_name)
    try:
        with conn:
            with conn.cursor() as cur:
                cur.execute(CREATE_TABLE)
                cur.execute(CREATE_INDEX)
                cur.execute(CREATE_VIEW)

                if rows:
                    execute_values(
                        cur,
                        INSERT_SQL,
                        rows,
                        page_size=5000,
                    )
    finally:
        conn.close()

    log.info("%d rows upserted into %s.public.%s", len(rows), db_name, TABLE)
    return len(rows)