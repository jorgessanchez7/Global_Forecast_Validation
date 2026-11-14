"""
utils.py
--------
Utilidades compartidas del sistema INAMHI: cliente HTTP (GET/POST con
reintentos), parsers del catalogo, de parametros y de la serie horaria,
logger y conexion SQLite.
"""
import json
import logging
import sqlite3
import time
import unicodedata
import warnings
from datetime import datetime, timezone
from pathlib import Path

import requests
import urllib3

import config

urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)
warnings.filterwarnings("ignore", category=urllib3.exceptions.InsecureRequestWarning)


# ---------------------------------------------------------------------------
# Logging
# ---------------------------------------------------------------------------
def setup_logger(name: str = "inamhi") -> logging.Logger:
    logger = logging.getLogger(name)
    if logger.handlers:
        return logger
    logger.setLevel(logging.INFO)
    fmt = logging.Formatter("%(asctime)s [%(levelname)s] %(message)s",
                            datefmt="%Y-%m-%d %H:%M:%S")
    fh = logging.FileHandler(config.LOGS_DIR / f"inamhi_{datetime.now():%Y%m%d}.log",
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
    #conn.execute("PRAGMA journal_mode = WAL;")
    conn.execute("PRAGMA journal_mode = DELETE;")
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
            "Accept": "application/json, text/plain, */*",
            "Accept-Language": "es-ES,es;q=0.9,en;q=0.8",
        })
        _session = s
    return _session


def _looks_json(text: str) -> bool:
    return bool(text) and text.lstrip()[:1] in ("[", "{")


def http_get_json(url: str, params: dict = None, fatal: bool = True):
    """GET con reintentos. Devuelve objeto JSON, o None si fatal=False y falla."""
    log = logging.getLogger("inamhi")
    s = _get_session()
    last = None
    for k in range(1, config.HTTP_MAX_RETRIES + 1):
        try:
            r = s.get(url, params=params, timeout=config.HTTP_TIMEOUT,
                      verify=config.HTTP_VERIFY_SSL)
            if r.status_code == 200 and _looks_json(r.text):
                return json.loads(r.text)
            last = f"status={r.status_code}, body={r.text[:120]!r}"
        except requests.RequestException as e:
            last = str(e)
        log.debug("GET fallo (%d/%d) %s: %s", k, config.HTTP_MAX_RETRIES, url, last)
        time.sleep(config.HTTP_RETRY_BACKOFF * k)
    if fatal:
        raise RuntimeError(f"GET fallo tras {config.HTTP_MAX_RETRIES} intentos: {last}")
    log.warning("GET agoto reintentos: %s", last)
    return None


def http_post_json(url: str, body: dict):
    """POST con reintentos. Devuelve objeto JSON o None (no lanza: el colector
    debe poder seguir y registrar el fallo ante el throttling de INAMHI)."""
    log = logging.getLogger("inamhi")
    s = _get_session()
    last = None
    for k in range(1, config.HTTP_MAX_RETRIES + 1):
        try:
            r = s.post(url, json=body, timeout=config.HTTP_TIMEOUT,
                       verify=config.HTTP_VERIFY_SSL)
            if r.status_code == 200 and _looks_json(r.text):
                return json.loads(r.text)
            last = f"status={r.status_code}, body={r.text[:120]!r}"
        except requests.RequestException as e:
            last = str(e)
        log.debug("POST fallo (%d/%d) %s: %s", k, config.HTTP_MAX_RETRIES, url, last)
        time.sleep(config.HTTP_RETRY_BACKOFF * k)
    log.warning("POST agoto reintentos: %s", last)
    return None


# ---------------------------------------------------------------------------
# Normalizacion
# ---------------------------------------------------------------------------
def to_ascii(s):
    if not isinstance(s, str):
        return s
    return unicodedata.normalize("NFKD", s).encode("ascii", "ignore").decode("ascii")


def normalize_ts(s) -> str | None:
    """'2026-03-25T07:00:00Z' -> '2026-03-25T07:00:00' (UTC, sin convertir)."""
    if not isinstance(s, str) or not s:
        return None
    s = s.strip()
    if s.endswith("Z"):
        s = s[:-1]
    if "+" in s:                       # corta offset si viniera
        s = s.split("+")[0]
    return s[:19]


def to_utc_naive(s) -> str | None:
    """Timestamp ISO con zona -> 'YYYY-MM-DDTHH:MM:SS' en UTC, sin zona (formato
    de la BD). '2026-11-06T11:00:00-05:00' -> '2026-11-06T16:00:00'.
    Si llegara sin zona, se asume hora de Ecuador (config.SOURCE_TZ)."""
    if not isinstance(s, str) or not s.strip():
        return None
    try:
        dt = datetime.fromisoformat(s.strip().replace("Z", "+00:00"))
    except ValueError:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=config.SOURCE_TZ)
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")


# ---------------------------------------------------------------------------
# Parsers
# ---------------------------------------------------------------------------
def parse_catalog(data) -> list[dict]:
    """Catalogo crudo -> lista de dicts de estacion (los campos de la API)."""
    return data if isinstance(data, list) else []


def prom_nemonico(par, var_substr: str) -> str | None:
    """De la respuesta de parametros, devuelve el nemonico del estadistico
    preferido (PROM, luego MAX, luego MIN) para la variable cuyo name_param
    contiene `var_substr` ('NIVEL' o 'CAUDAL'). None si la estacion no la mide."""
    if not isinstance(par, list):
        return None
    cands = [p for g in par if isinstance(g, dict)
             and var_substr in (g.get("name_param") or "")
             for p in (g.get("params") or [])]
    if not cands:
        return None
    for stat in config.STAT_FALLBACK:
        for p in cands:
            if p.get("simbolo_estadistico") == stat:
                return p.get("nemonico")
    return cands[0].get("nemonico")


def all_nemonicos(par, var_substr: str) -> list[str]:
    """TODOS los nemonicos (cualquier estadistico) de una variable. El API exige
    que se pidan todos juntos; pedir un subconjunto provoca HTTP 500."""
    if not isinstance(par, list):
        return []
    return [p.get("nemonico") for g in par if isinstance(g, dict)
            and var_substr in (g.get("name_param") or "")
            for p in (g.get("params") or []) if p.get("nemonico")]


def parse_param_names(par) -> list[str]:
    """Nombres de variables (name_param) que tiene una estacion."""
    if not isinstance(par, list):
        return []
    return sorted({g.get("name_param") for g in par if isinstance(g, dict)})


def series_records(resp) -> list[dict]:
    """Respuesta de get_data_hour -> [{'timestamp': ISO UTC, 'valor': float}, ...].
    Junta todas las series de la respuesta (normalmente una por nemonico pedido)."""
    recs = []
    if not isinstance(resp, dict):
        return recs
    for s in resp.get("series", []):
        for d in (s.get("data") or []):
            val = d.get("value")
            if val is None:
                continue
            ts = normalize_ts(d.get("date"))
            if ts is None:
                continue
            try:
                recs.append({"timestamp": ts, "valor": float(val)})
            except (TypeError, ValueError):
                continue
    return recs


def series_by_code(resp) -> dict[str, list[dict]]:
    """Respuesta de get_data_hour -> {code(nemonico): [{'timestamp','valor'}, ...]}.
    Permite pedir varias variables (nivel+caudal) en un solo POST y separar
    cada serie por su nemonico para guardarla bajo la variable correcta."""
    out = {}
    if not isinstance(resp, dict):
        return out
    for s in resp.get("series", []):
        code = s.get("code")
        recs = []
        for d in (s.get("data") or []):
            val = d.get("value")
            if val is None:
                continue
            ts = normalize_ts(d.get("date"))
            if ts is None:
                continue
            try:
                recs.append({"timestamp": ts, "valor": float(val)})
            except (TypeError, ValueError):
                continue
        if code is not None:
            out[code] = recs
    return out


# ---------------------------------------------------------------------------
# Helpers de alto nivel
# ---------------------------------------------------------------------------
def fetch_parametros(id_estacion):
    """GET de parametros de una estacion (no fatal)."""
    return http_get_json(config.PARAMS_URL, params={"id_estacion": id_estacion},
                         fatal=False)


def resolve_nemonico(id_estacion, var_substr):
    """Resuelve al vuelo el nemonico PROM de una variable (fallback del colector)."""
    par = fetch_parametros(id_estacion)
    return prom_nemonico(par, var_substr)


def fetch_hourly(id_estacion, nemonico):
    """GET a la API nueva (/datos/horarios/). Devuelve el JSON o None si falla.
    Solo trae las ultimas 12 horas de UN nemonico."""
    try:
        id_val = int(id_estacion)
    except (TypeError, ValueError):
        id_val = id_estacion
    return http_get_json(config.HOURLY_URL,
                         params={"id_estacion": id_val, "nemonico": nemonico},
                         fatal=False)


def hourly_records(resp) -> list[dict]:
    """Respuesta de /datos/horarios/ -> [{'timestamp': ISO UTC, 'valor': float}].
    Descarta horas con valor_1h = null (la hora en curso suele venir asi)."""
    recs = []
    if not isinstance(resp, dict) or resp.get("status") != "success":
        return recs
    for d in (resp.get("datos") or []):
        val = d.get("valor_1h")
        if val is None:
            continue
        ts = to_utc_naive(d.get("fecha_toma_dato"))
        if ts is None:
            continue
        try:
            recs.append({"timestamp": ts, "valor": float(val)})
        except (TypeError, ValueError):
            continue
    return recs


def fetch_data_hour(id_estacion, table_names, fecha_desde=None, fecha_hasta=None):
    """[API ANTIGUA, bloqueada desde 27-oct-2026; ya no la usa update_data.py.]
    POST get_data_hour. Sin fechas, INAMHI devuelve la ventana retenida (~3 meses).
    OJO: la API espera id_estacion como ENTERO; en la BD se guarda como texto,
    asi que se castea aqui (mandarlo como string provoca HTTP 500)."""
    try:
        id_val = int(id_estacion)
    except (TypeError, ValueError):
        id_val = id_estacion
    body = {"id_estacion": id_val, "table_names": table_names}
    if fecha_desde:
        body["fecha_desde"] = fecha_desde
    if fecha_hasta:
        body["fecha_hasta"] = fecha_hasta
    return http_post_json(config.DATA_URL, body)