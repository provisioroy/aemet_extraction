import requests
import json
import pandas as pd
import unicodedata

from pathlib import Path

URL = 'https://opendata.aemet.es/opendata/api/valores/climatologicos/inventarioestaciones/todasestaciones/'

def _normalize(text: str) -> str:
    text = unicodedata.normalize("NFKD", str(text))
    return "".join(c for c in text if not unicodedata.combining(c)).strip().upper()


def _get_json(url: str, **kwargs):
    r = requests.get(url, timeout=60, **kwargs)
    r.raise_for_status()
    for enc in ("utf-8", "iso-8859-15"):
        try:
            return json.loads(r.content.decode(enc))
        except (UnicodeDecodeError, json.JSONDecodeError):
            continue
    raise RuntimeError(f"Not valid response: {r.content[:150]!r}")

def extract_stations(api_key: str, provinces: list[str], output_path: Path) -> int:
    meta = _get_json(URL, headers={"api_key": api_key})
    if "datos" not in meta:
        raise RuntimeError(f"Unexpected response: {meta}")

    df = pd.DataFrame(_get_json(meta["datos"]))

    wanted = {_normalize(p) for p in provinces}
    df = df[df["provincia"].map(_normalize).isin(wanted)]
    if df.empty:
        raise RuntimeError(f"No station for {sorted(wanted)}")

    tmp = output_path.with_suffix(".tmp")
    df[["indicativo", "nombre", "provincia"]].to_csv(tmp, index=False, sep=";", encoding="utf-8-sig")
    tmp.replace(output_path)
    return len(df)
