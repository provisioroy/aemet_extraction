from __future__ import annotations

import json
import logging
import time
from collections import deque
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import pandas as pd
import requests

log = logging.getLogger(__name__)

DAILY_URL = ("https://opendata.aemet.es/opendata/api/valores/climatologicos/diarios/"
             "datos/fechaini/{ini}/fechafin/{fin}/estacion/{idema}")

# Fixed cols, AEMET serves data in json format because cols may be missing, can't do that in dataframes
COLUMNS = ["fecha", "indicativo", "nombre", "provincia", "altitud",
           "tmed", "prec", "tmin", "horatmin", "tmax", "horatmax",
           "dir", "velmedia", "racha", "horaracha", "sol",
           "presMax", "horaPresMax", "presMin", "horaPresMin"]

MAX_CHUNK_DAYS = 180  # Can't fetch data in a range greater than 6 months


class ExtractionError(RuntimeError):
    """One or more stations couldn't be fully extracted"""


class RateLimiter:
    """Sliding time window, never makes more than 'max_calls' requests in 'window' seconds"""

    def __init__(self, max_calls: int, window: float = 60.0):
        self.max_calls, self.window = max_calls, window
        self._marks: deque[float] = deque()

    def wait(self) -> None:
        while True:
            now = time.monotonic()
            while self._marks and now - self._marks[0] >= self.window:
                self._marks.popleft()
            if len(self._marks) < self.max_calls:
                self._marks.append(now)
                return
            time.sleep(self.window - (now - self._marks[0]) + 0.1)

#This class handles requests to the AEMET OpenData.
#It handles error codes, empty data responses, encoding
class AemetClient:
    def __init__(self, api_key: str, requests_per_minute: int = 35, retries: int = 3):
        if not api_key:
            raise ValueError("empty api_key")
        self.api_key = api_key
        self.retries = retries
        self.limiter = RateLimiter(requests_per_minute)
        self.session = requests.Session()

    def _get(self, url: str, headers: dict | None = None) -> tuple[int, dict | list]:
        """Returns (status, json). Retries on network errors, 429, 5xx and non-JSON response bodies"""
        for attempt in range(1, self.retries + 1):
            self.limiter.wait()
            try:
                r = self.session.get(url, headers=headers, timeout=60)
            except requests.RequestException as e:
                log.warning("Network error (%s); attempt %d", e, attempt)
                time.sleep(5 * attempt)
                continue

            if r.status_code == 429 or r.status_code >= 500:    #This code is returned when API request limit per 60s is met or on server failure
                log.warning("HTTP %d; waiting 60 s (attempt %d)", r.status_code, attempt)
                time.sleep(60)
                continue

            for enc in ("utf-8", "iso-8859-15"):
                try:
                    return r.status_code, json.loads(r.content.decode(enc))
                except (UnicodeDecodeError, json.JSONDecodeError):
                    continue
            log.warning("Body not valid %r; attempt %d", r.content[:100], attempt)
            time.sleep(5 * attempt)
        raise RuntimeError(f"No valid response after {self.retries} attempts: {url}")

    def fetch_daily(self, idema: str, start: date, end: date) -> list[dict]:
        """Daily measures of a station ('idema') between 'start' and 'end' dates (both included)"""
        url = DAILY_URL.format(ini=f"{start.isoformat()}T00:00:00UTC",
                               fin=f"{end.isoformat()}T23:59:59UTC", idema=idema)  #Mandatory date format of the API GET method
        status, meta = self._get(url, headers={"api_key": self.api_key})

        #No data for that date range or station, not an actual error.
        #Usually, status is 200 and 'estado' is 404 in those cases.
        #If 'datos' is missing then the response is not valid
        if status == 404 or meta.get("estado") == 404:
            return []
        if status != 200 or "datos" not in meta:
            raise RuntimeError(f"Unexpected response {status}: {meta}")

        status, data = self._get(meta["datos"])   #This second request (data request) does not need an API key
        if status == 404 or not isinstance(data, list):
            return []
        return data

#Load extraction state from JSON (to be changed later)
def load_state(path: Path) -> dict[str, str]:
    return json.loads(path.read_text(encoding="utf-8")) if path.exists() else {}

#Save extraction state to JSON format (to be changed later)
def save_state(path: Path, state: dict[str, str]) -> None:
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(state, indent=2, sort_keys=True), encoding="utf-8")
    tmp.replace(path)

#Divide the starting date and the end date into batches which n days as its max length
def date_batches(start: date, end: date, days: int):
    """Divide [start, end] dates in consecutive batches. The batches length are maximum 'days' days"""
    current = start
    while current <= end:
        batch_end = min(current + timedelta(days=days - 1), end)
        yield current, batch_end
        current = batch_end + timedelta(days=1)


def append_rows(rows: list[dict], output_path: Path) -> int:
    """Append rows to CSV file"""
    if not rows:
        return 0
    df = pd.DataFrame(rows).reindex(columns=COLUMNS)
    write_header = not output_path.exists() or output_path.stat().st_size == 0 #Check if the CSV already exist so is not necesary to write header
    df.to_csv(output_path, mode="a", header=write_header,
              index=False, encoding="utf-8", sep=";")
    return len(df)

#We find the consecutive days data was not served. This may change later as I define a new data extraction policy. Stays this way for now
def find_missing_ranges(rows: list[dict], start: date, end: date) -> list[tuple[date, date]]:
    """Consecutive range of days in which AEMET didn't return any data. Good for re-attempting in the future if necesary"""
    present = {r.get("fecha") for r in rows}
    ranges: list[tuple[date, date]] = []
    run_start = prev = None
    day = start
    while day <= end:
        if day.isoformat() not in present:
            run_start = run_start or day
            prev = day
        elif run_start is not None:
            ranges.append((run_start, prev))
            run_start = None
        day += timedelta(days=1)
    if run_start is not None:
        ranges.append((run_start, prev))
    return ranges

#This method stores incidences in a jsonl file. As stated above it also stores gaps between data and as also stated above this may change later.
def log_incident(path: Path | None, kind: str, idema: str,
                 start: date, end: date, detail: str = "") -> None:
    """Dumps every incidence in a JSON Lines file. It can be an 'error' or a 'gap' between data"""
    if path is None:
        return
    record = {
        "timestamp": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "type": kind,
        "indicativo": idema,
        "start": start.isoformat(),
        "end": end.isoformat(),
        "detail": detail,
    }
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a", encoding="utf-8") as f:
        f.write(json.dumps(record, ensure_ascii=False) + "\n")


def extract_measurements(
    api_key: str,
    stations_csv: Path,
    state_path: Path,
    output_path: Path,
    years: int = 5,
    delay_days: int = 4,
    overlap_days: int = 5,
    chunk_days: int = MAX_CHUNK_DAYS,
    requests_per_minute: int = 35,
    retries: int = 3,
    today: date | None = None,
    incidents_path: Path | None = None,
) -> int:
    
    """Extract every new data from all stations and return the written rows.

    -Station without state: get the last 'years' years
    -Station with state: continues fetching data from the covered date, backwards 'overlap_days' so it can fetch delayed published data.
    -Triggers ExtractionError if some station fails then continues with the rest of them
    """
    stations_csv, state_path, output_path = Path(stations_csv), Path(state_path), Path(output_path)
    if not stations_csv.exists():
        raise FileNotFoundError(f"{stations_csv} does not exists: station DAG execution needed")
    if not 1 <= chunk_days <= MAX_CHUNK_DAYS:
        raise ValueError(f"chunk_days must be a value from 1 to {MAX_CHUNK_DAYS}")

    stations = pd.read_csv(stations_csv, sep=";", encoding="utf-8-sig",
                           dtype={"indicativo": str})["indicativo"].tolist()
    client = AemetClient(api_key, requests_per_minute, retries)
    state = load_state(state_path)

    end_date = (today or date.today()) - timedelta(days=delay_days)
    history_start = end_date - timedelta(days=round(365.25 * years))
    output_path.parent.mkdir(parents=True, exist_ok=True)

    incidents_path = Path(incidents_path) if incidents_path else None
    #Data gaps that are more recent than this limit can still be filled (publish delay), they will be fetched again using overlap_days
    confirm_limit = end_date - timedelta(days=overlap_days)

    total_rows, failed = 0, {}
    for n, idema in enumerate(stations, 1):
        if idema in state:
            start = date.fromisoformat(state[idema]) + timedelta(days=1 - overlap_days)
        else:
            start = history_start

        if start > end_date:
            log.info("[%d/%d] %s: up to date", n, len(stations), idema)
            continue

        b_start = b_end = None  #Ongoing batch, registered in case of failiure
        try:
            for b_start, b_end in date_batches(start, end_date, chunk_days):
                rows = client.fetch_daily(idema, b_start, b_end)
                total_rows += append_rows(rows, output_path)
                for g_start, g_end in find_missing_ranges(rows, b_start, min(b_end, confirm_limit)):
                    log_incident(incidents_path, "gap", idema, g_start, g_end,
                                 "Data not found for these days")
                #The state goes forward only after saving. In case of failiure the batch is re-attempted so data is not lost. Duplicates will be cleaned in the next stage anyway.
                state[idema] = b_end.isoformat()
                save_state(state_path, state)
            log.info("[%d/%d] %s: covered until %s", n, len(stations), idema, state[idema])
        except Exception as e:  #a failed station will not stop the next to be fetch
            log.error("[%d/%d] %s: ERROR in %s → %s: %s",
                      n, len(stations), idema, b_start, b_end, e)
            failed[idema] = (b_start, b_end, str(e))
            if b_start is not None:
                log_incident(incidents_path, "error", idema, b_start, b_end, str(e))

    log.info("%d added rows", total_rows)
    if failed:
        detail = "; ".join(f"{i} ({s} → {f}): {err}" for i, (s, f, err) in failed.items())
        raise ExtractionError(f"{len(failed)} stations failed: {detail}")
    return total_rows


#Manual execution mode outside Airflow (used for testing)
if __name__ == "__main__":
    import os

    from dotenv import load_dotenv

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    load_dotenv()
    base = Path(__file__).parent
    extract_measurements(
        api_key=os.getenv("AEMET_API_KEY", ""),
        stations_csv=base / "stations.csv",
        state_path=base / "extraction_state.json",
        output_path=base / "meteo_data.csv",
        incidents_path=base / "incidents.jsonl",
    )