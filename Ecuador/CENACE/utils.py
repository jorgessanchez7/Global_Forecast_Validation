"""
utils.py
--------
Utilidades compartidas del sistema CENACE: cliente HTTP (GET con reintentos),
parser del mapa de centrales, parser de la serie horaria embebida en el grafico,
logger y conexion SQLite.
"""
import base64
import json
import logging
import re
import sqlite3
import time
import warnings
from datetime import datetime
from pathlib import Path

import requests
import urllib3

import config

urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)
warnings.filterwarnings("ignore", category=urllib3.exceptions.InsecureRequestWarning)


# ---------------------------------------------------------------------------
# Logging
# ---------------------------------------------------------------------------
def setup_logger(name: str = "cenace") -> logging.Logger:
    logger = logging.getLogger(name)
    if logger.handlers:
        return logger
    logger.setLevel(logging.INFO)
    fmt = logging.Formatter("%(asctime)s [%(levelname)s] %(message)s",
                            datefmt="%Y-%m-%d %H:%M:%S")
    fh = logging.FileHandler(config.LOGS_DIR / f"cenace_{datetime.now():%Y%m%d}.log",
                             encoding="utf-8")
    fh.setFormatter(fmt)
    logger.addHandler(fh)
    ch = logging.StreamHandler()
    ch.setFormatter(fmt)
    logger.addHandler(ch)
    return logger


# ---------------------------------------------------------------------------
# SQLite
# ---------------------------------------------------------------------------
def get_connection(db_path: Path = None) -> sqlite3.Connection:
    db_path = db_path or config.DB_PATH
    conn = sqlite3.connect(db_path)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode = WAL;")
    conn.execute("PRAGMA synchronous = NORMAL;")
    conn.execute("PRAGMA foreign_keys = ON;")
    return conn


# ---------------------------------------------------------------------------
# Cliente HTTP
# ---------------------------------------------------------------------------
_session = None


def _get_session() -> requests.Session:
    global _session
    if _session is None:
        s = requests.Session()
        s.headers.update({
            "User-Agent": config.HTTP_USER_AGENT,
            "Accept": "text/html,application/xhtml+xml,*/*",
            "Accept-Language": "es-ES,es;q=0.9,en;q=0.8",
        })
        _session = s
    return _session


def http_get_text(url: str, fatal: bool = False):
    """GET con reintentos. Devuelve el HTML como texto, o None si falla."""
    log = logging.getLogger("cenace")
    s = _get_session()
    last = None
    for k in range(1, config.HTTP_MAX_RETRIES + 1):
        try:
            r = s.get(url, timeout=config.HTTP_TIMEOUT, verify=config.HTTP_VERIFY_SSL)
            if r.status_code == 200 and r.text:
                return r.text
            last = f"status={r.status_code}"
        except requests.RequestException as e:
            last = str(e)
        log.debug("GET fallo (%d/%d) %s: %s", k, config.HTTP_MAX_RETRIES, url, last)
        time.sleep(config.HTTP_RETRY_BACKOFF * k)
    if fatal:
        raise RuntimeError(f"GET fallo tras {config.HTTP_MAX_RETRIES} intentos: {last}")
    log.warning("GET agoto reintentos: %s (%s)", url, last)
    return None


# ---------------------------------------------------------------------------
# Parser del MAPA (catalogo de centrales)
# ---------------------------------------------------------------------------
def parse_map_centrales(html) -> list[dict]:
    """Del mapa folium, extrae una fila por central: nombre, lat, lon, url_grafico.
    Cada marcador es 'L.marker([lat, lon], ...)' seguido del popup con el enlace
    'TAB_3/grafico_<Central>.html'."""
    if not isinstance(html, str):
        return []
    filas = {}
    for bloque in html.split("L.marker(")[1:]:
        mcoord = re.search(r"\[\s*(-?\d+\.\d+)\s*,\s*(-?\d+\.\d+)\s*\]", bloque)
        mhref = re.search(r'href="(TAB_3/grafico_([^"]+?)\.html)"', bloque)
        if not (mcoord and mhref):
            continue
        central = mhref.group(2)
        filas[central] = {
            "central": central,
            "lat": float(mcoord.group(1)),
            "lon": float(mcoord.group(2)),
            "url_grafico": config.BASE_URL + mhref.group(1),
        }
    return list(filas.values())


# ---------------------------------------------------------------------------
# Helpers de extraccion
# ---------------------------------------------------------------------------
def _extraer_array(s: str, start: int):
    """Devuelve el substring del arreglo JSON que empieza en s[start] == '['
    (respeta comillas/escapes)."""
    depth, in_str, esc, q = 0, False, False, None
    for i in range(start, len(s)):
        c = s[i]
        if in_str:
            if esc:
                esc = False
            elif c == "\\":
                esc = True
            elif c == q:
                in_str = False
        else:
            if c in "\"'":
                in_str, q = True, c
            elif c == "[":
                depth += 1
            elif c == "]":
                depth -= 1
                if depth == 0:
                    return s[start:i + 1]
    return None


def norm_ts(v) -> str | None:
    """Normaliza el timestamp a 'YYYY-MM-DDTHH:MM:SS' (sin convertir zona).
    Acepta '2015-09-04T12:30:00.000', '2026-07-10 17:00:00' o ISO con 'Z'."""
    if v is None:
        return None
    s = str(v).strip()
    if not s:
        return None
    if s.endswith("Z"):
        s = s[:-1]
    s = s.replace(" ", "T")
    if "+" in s:
        s = s.split("+")[0]
    return s[:19]


# ---------------------------------------------------------------------------
# Parser del GRAFICO - formato REAL: variable JS `const registros = [...]`
# ---------------------------------------------------------------------------
def parse_registros(html) -> list[dict]:
    """Formato real del grafico: una variable JS `registros = [ {...}, ... ]`
    donde cada registro es
        {nombre_estacion, latitud, longitud, FechaHora, valor_1h}
    Devuelve [{'timestamp', 'valor'}, ...] usando FechaHora y valor_1h (caudal)."""
    if not isinstance(html, str):
        return []
    m = re.search(r"registros\s*=\s*\[", html)
    if not m:
        return []
    j = html.index("[", m.start())
    arr = _extraer_array(html, j)
    if not arr:
        return []
    try:
        data = json.loads(arr)
    except json.JSONDecodeError:
        return []
    recs = []
    for d in data:
        if not isinstance(d, dict):
            continue
        ts = norm_ts(d.get("FechaHora"))
        v = d.get("valor_1h")
        if ts is None or v is None:
            continue
        try:
            recs.append({"timestamp": ts, "valor": float(v)})
        except (TypeError, ValueError):
            continue
    return recs


# ---------------------------------------------------------------------------
# Fallback: serie embebida como traza Plotly (por si cambia el dashboard)
# ---------------------------------------------------------------------------
def _decode(a):
    """Un eje Plotly puede venir como lista plana, o como typed-array codificado
    en base64: {'dtype': 'f8', 'bdata': '...'}. Devuelve una lista Python."""
    if isinstance(a, list):
        return a
    if isinstance(a, dict) and "bdata" in a:
        import numpy as np
        dt = {"f8": "<f8", "f4": "<f4", "i1": "<i1", "i2": "<i2",
              "i4": "<i4", "i8": "<i8", "u1": "<u1", "u4": "<u4"}.get(a.get("dtype"), "<f8")
        return np.frombuffer(base64.b64decode(a["bdata"]), dtype=dt).tolist()
    return None


def parse_plotly(html) -> list[dict]:
    """HTML del grafico -> lista de trazas [{'name', 'x', 'y'}, ...]."""
    if not isinstance(html, str):
        return []
    data = []
    i = html.find("Plotly.newPlot(")
    if i >= 0:
        j = html.find("[", i)
        arr = _extraer_array(html, j) if j >= 0 else None
        if arr:
            try:
                data = json.loads(arr)
            except json.JSONDecodeError:
                data = []
    if not data:
        m = re.search(r'<script[^>]*type="application/json"[^>]*>(\{.*?\})</script>',
                      html, re.DOTALL)
        if m:
            try:
                data = json.loads(m.group(1)).get("data", [])
            except json.JSONDecodeError:
                data = []
    trazas = []
    for t in data:
        if not isinstance(t, dict):
            continue
        x, y = _decode(t.get("x")), _decode(t.get("y"))
        if x and y and len(x) == len(y):
            trazas.append({"name": t.get("name"), "x": x, "y": y})
    return trazas


def elegir_traza(trazas: list[dict]):
    if not trazas:
        return None
    if config.PREFERIR_NOMBRE:
        for t in trazas:
            if t["name"] and config.PREFERIR_NOMBRE.lower() in t["name"].lower():
                return t
    return max(trazas, key=lambda t: len(t["x"]))


# ---------------------------------------------------------------------------
# Serie final (registros primero; Plotly como respaldo)
# ---------------------------------------------------------------------------
def series_de_grafico(html) -> list[dict]:
    """HTML del grafico -> [{'timestamp', 'valor'}, ...].
    Formato real: variable JS `registros=[...]` (campos FechaHora, valor_1h).
    Fallback: traza Plotly embebida."""
    recs = parse_registros(html)
    if recs:
        return recs
    t = elegir_traza(parse_plotly(html))
    if not t:
        return []
    out = []
    for x, y in zip(t["x"], t["y"]):
        if y is None:
            continue
        ts = norm_ts(x)
        if ts is None:
            continue
        try:
            out.append({"timestamp": ts, "valor": float(y)})
        except (TypeError, ValueError):
            continue
    return out