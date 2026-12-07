from __future__ import annotations

import logging
from pathlib import Path

import pandas as pd

log = logging.getLogger(__name__)

#Key used to identify one measure per station and day
KEY = ["fecha", "indicativo"]

#Numeric columns, AEMET uses decimal comma
NUMERIC = ["tmed", "tmin", "tmax", "velmedia", "racha", "sol", "presMax", "presMin"]

HOURS = ["horatmin", "horatmax", "horaracha", "horaPresMax", "horaPresMin"]

IP, ACUM, VARIABLE, NO_DATA = "Ip", "Acum", "99", "88"  #AEMET codes

OUTPUT_COLUMNS = [
    "fecha", "indicativo", "nombre", "provincia", "altitud",
    "tmed", "prec", "precQualifier", "tmin",
    "horatmin", "horatminVarias", "horatminInvalid",
    "tmax", "horatmax", "horatmaxVarias", "horatmaxInvalid",
    "dir", "dirQualifier", "velmedia", "racha",
    "horaracha", "horarachaVarias", "horarachaInvalid",
    "sol", "presMax", "horaPresMax", "horaPresMaxVarias", "horaPresMaxInvalid",
    "presMin", "horaPresMin", "horaPresMinVarias", "horaPresMinInvalid",
]


def _to_number(s: pd.Series, name: str) -> pd.Series:
    """Converts decimal comma strings to Float64, logging unexpected values"""
    clean = s.astype(str).str.strip().str.replace(",", ".", regex=False)
    values = pd.to_numeric(clean, errors="coerce")
    unexpected = clean[values.isna() & clean.ne("")]
    if len(unexpected):
        log.warning("%s: %d unexpected values %s", name, len(unexpected), unexpected.value_counts().head(5).to_dict())
    return values.astype("Float64")


def _to_hour(s: pd.Series, name: str) -> tuple[pd.Series, pd.Series, pd.Series]:
    """Keeps the original shape (HH or HH:MM), normalizes midnight, blanks impossible values"""
    raw = s.astype(str).str.strip()
    varias = raw.eq("Varias")

    values = raw.mask(raw.eq("24"), "00")        #24 and 00 are the same hour
    values = values.mask(raw.eq("24:00"), "00:00")
    values = values.mask(varias, "")

    hh = values.str.extract(r"^(\d{2})$")[0]
    hhmm = values.str.extract(r"^(\d{2}):(\d{2})$")
    hour = pd.to_numeric(hh.fillna(hhmm[0]), errors="coerce")
    minute = pd.to_numeric(hhmm[1], errors="coerce")
    impossible = values.ne("") & (
        hh.isna() & hhmm[0].isna() | hour.gt(23) | minute.gt(59)
    )
    if impossible.any():
        log.warning("%s: %d impossible hours %s", name, int(impossible.sum()), values[impossible].value_counts().head(5).to_dict())
    values = values.mask(impossible, "")

    return values, varias, impossible


def transform_measurements(raw_path: Path, output_path: Path) -> int:
    """Cleans the raw CSV and returns the number of clean rows written"""
    raw = pd.read_csv(raw_path, sep=";", dtype=str, keep_default_na=False)
    log.info("raw rows=%d cols=%d", len(raw), len(raw.columns))

    df = raw.drop_duplicates(subset=KEY, keep="last").reset_index(drop=True)  #last extraction wins
    log.info("dedup keep=last: rows=%d removed=%d", len(df), len(raw) - len(df))

    df["fecha"] = pd.to_datetime(df["fecha"], format="%Y-%m-%d", errors="coerce")
    if df["fecha"].isna().any():
        log.warning("fecha: %d invalid dates", int(df["fecha"].isna().sum()))

    df["altitud"] = _to_number(df["altitud"], "altitud").astype("Int64")

    #Ip means < 0.1 mm -> 0.0 with qualifier, Acum has no amount -> null with qualifier
    prec = df["prec"].astype(str).str.strip()
    ip, acum = prec.eq(IP), prec.eq(ACUM)
    values = pd.to_numeric(prec.str.replace(",", ".", regex=False).mask(ip | acum), errors="coerce")
    unexpected = values[values.isna() & prec.ne("") & ~ip & ~acum]
    if len(unexpected):
        log.warning("prec: %d unexpected values %s", len(unexpected), unexpected.to_dict())
    df["prec"] = values.mask(ip, 0.0).astype("Float64")
    df["precQualifier"] = ""
    df.loc[ip, "precQualifier"] = "IP"
    df.loc[acum, "precQualifier"] = "ACUM"
    log.info("prec: Ip=%d -> 0.0, Acum=%d -> null", int(ip.sum()), int(acum.sum()))

    for name in NUMERIC:
        df[name] = _to_number(df[name], name)

    #99 = variable direction, 88 = no data, neither is a direction in degrees
    direction = df["dir"].astype(str).str.strip()
    df["dir"] = _to_number(df["dir"], "dir").mask(direction.isin([VARIABLE, NO_DATA]))
    df["dirQualifier"] = ""
    df.loc[direction.eq(VARIABLE), "dirQualifier"] = "VARIABLE"
    df.loc[direction.eq(NO_DATA) | direction.eq(""), "dirQualifier"] = "SIN_DATO"

    for name in HOURS:
        clean, varias, invalid = _to_hour(df[name], name)
        df[name], df[f"{name}Varias"], df[f"{name}Invalid"] = clean, varias, invalid

    clean = df[OUTPUT_COLUMNS]
    clean.to_parquet(output_path, index=False)
    clean.to_csv(output_path.with_suffix(".csv"), sep=";", index=False,
                 date_format="%Y-%m-%d", na_rep="")
    log.info("written %s (%d rows)", output_path, len(clean))
    return len(clean)