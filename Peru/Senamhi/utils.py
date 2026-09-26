"""
utils.py
--------
Utilidades compartidas del sistema SENAMHI: cliente HTTP (verify=False),
parsers del catalogo WFS y de la serie del visor, scan de fecha inicial,
logger y conexion SQLite.
"""
import json
import time
import config
import urllib3
import logging
import sqlite3
import requests
import warnings
import unicodedata
from pathlib import Path
from datetime import datetime, date, timedelta, timezone


# Silenciar advertencias de SSL (certs auto/incompletos en SENAMHI / idesep)
urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)
warnings.filterwarnings("ignore", category=urllib3.exceptions.InsecureRequestWarning)

# ---------------------------------------------------------------------------
# Logging
# ---------------------------------------------------------------------------
def setup_logger(name: str = "senamhi") -> logging.Logger:
    logger = logging.getLogger(name)
    if logger.handlers:
        return logger

    logger.setLevel(logging.INFO)
    fmt = logging.Formatter(
        "%(asctime)s [%(levelname)s] %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )

    log_file = config.LOGS_DIR / f"senamhi_{datetime.now():%Y%m%d}.log"
    fh = logging.FileHandler(log_file, encoding="utf-8")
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
            "Accept": "application/json, text/html, text/plain, */*",
            "Accept-Language": "es-ES,es;q=0.9,en;q=0.8",
        })
        _session = s
    return _session


def http_get(url: str, params: dict = None) -> tuple[int, str | None]:
    """
    GET con reintentos. Devuelve (status_code, texto_crudo).
    Lanza RuntimeError si agota los reintentos sin una respuesta utilizable.
    """
    log = logging.getLogger("senamhi")
    s = _get_session()

    last_err = None
    for intento in range(1, config.HTTP_MAX_RETRIES + 1):
        try:
            r = s.get(
                url,
                params=params,
                timeout=config.HTTP_TIMEOUT,
                verify=config.HTTP_VERIFY_SSL,
            )
            if r.status_code == 200:
                return 200, r.text
            # 4xx/5xx: reintentar (algunos 5xx son transitorios del upstream)
            last_err = requests.HTTPError(
                f"HTTP {r.status_code} en {r.url}: {r.text[:160]!r}"
            )
        except requests.RequestException as e:
            last_err = e

        log.debug("HTTP fallo (intento %d/%d): %s",
                  intento, config.HTTP_MAX_RETRIES, last_err)
        time.sleep(config.HTTP_RETRY_BACKOFF * intento)

    raise RuntimeError(f"GET fallo tras {config.HTTP_MAX_RETRIES} intentos: {last_err}")


def http_get_json(url: str, params: dict = None):
    """GET que espera JSON. Devuelve el objeto parseado (o lanza)."""
    status, text = http_get(url, params=params)
    if status != 200 or not text:
        raise RuntimeError(f"Respuesta vacia/erronea (status={status}) en {url}")
    return json.loads(text)


# ---------------------------------------------------------------------------
# Normalizacion de texto
# ---------------------------------------------------------------------------
def to_ascii(s):
    """
    Normaliza un string a ASCII puro: quita tildes y caracteres no-ASCII.
      'RIO CHIRA'   <- 'RÍO CHIRA'
      'Region ...'  <- 'Región ...'
      'NACARA'      <- 'ÑACARA'
    Cualquier valor no-string se devuelve sin tocar.
    """
    if not isinstance(s, str):
        return s
    return unicodedata.normalize("NFKD", s).encode("ascii", "ignore").decode("ascii")


# ---------------------------------------------------------------------------
# Parser del catalogo WFS
# ---------------------------------------------------------------------------
def station_code(feature_id: str) -> str:
    """Quita el prefijo de capa del feature.id -> codigo de estacion.
    'estaciones_monitoreo.47E09732' -> '47E09732'."""
    fid = str(feature_id or "")
    if fid.startswith(config.WFS_LAYER_PREFIX):
        return fid[len(config.WFS_LAYER_PREFIX):]
    return fid.split(".")[-1] if "." in fid else fid


def parse_wfs_catalog(geojson) -> dict[str, dict]:
    """
    De un FeatureCollection GeoJSON del WFS, devuelve {codigo: row_dict} con
    las columnas del catalogo que SI estan en el WFS (nombre, lng, lat,
    region_hidrografica, cuenca, departamento, provincia, distrito,
    direccion_zonal). Los strings se normalizan a ASCII.

    NO incluye corriente / fecha_inicio / umbrales / NIVEL / CAUDAL: esos se
    completan despues con el endpoint de valores (build_stations_csv.py).
    """
    out: dict[str, dict] = {}
    if not isinstance(geojson, dict):
        return out
    for f in geojson.get("features", []):
        if not isinstance(f, dict):
            continue
        code = station_code(f.get("id"))
        if not code:
            continue
        props = f.get("properties") or {}
        row = {"id": code}
        for wfs_key, col in config.WFS_PROPERTY_MAP.items():
            v = props.get(wfs_key)
            if col in ("lng", "lat"):
                try:
                    row[col] = float(v) if v is not None else None
                except (TypeError, ValueError):
                    row[col] = None
            else:
                row[col] = to_ascii(v)
        out[code] = row
    return out


# ---------------------------------------------------------------------------
# Parser de la serie del visor (mnt-grafica-new.php)
# ---------------------------------------------------------------------------
def parse_series_html(text: str) -> dict | None:
    """
    Extrae el objeto `var data = {...}` embebido en el HTML del visor.
    Devuelve el dict (con dato, nomRio, unidad, variable, rojo/naranja/amarillo)
    o None si no se encuentra / no parsea.
    """
    if not text:
        return None
    for line in text.splitlines():
        s = line.strip()
        if s.startswith("var data ="):
            raw = s[len("var data ="):].strip().rstrip(";").strip()
            try:
                return json.loads(raw)
            except ValueError:
                return None
    return None


def epoch_ms_to_iso(ms) -> str | None:
    """
    Convierte epoch en milisegundos al instante reportado por la fuente,
    renderizado en GMT/UTC como 'YYYY-MM-DDTHH:MM:SS'. NO aplica corrimiento
    horario: es la hora tal como la reporta SENAMHI (la conversion a hora
    local Peru, UTC-5, la hace el sistema que consume la BD).
    """
    try:
        return datetime.fromtimestamp(int(ms) / 1000, tz=timezone.utc).strftime(
            "%Y-%m-%dT%H:%M:%S"
        )
    except (TypeError, ValueError, OSError):
        return None


def series_records(data: dict) -> list[dict]:
    """
    De un objeto `data` del visor, devuelve [{'timestamp': ISO, 'valor': float}, ...]
    a partir del array `dato` ([[epoch_ms, valor], ...]). Filtra valores nulos.
    """
    recs = []
    if not isinstance(data, dict):
        return recs
    for pair in (data.get("dato") or []):
        try:
            ms, val = pair[0], pair[1]
        except (TypeError, IndexError):
            continue
        if val is None:
            continue
        ts = epoch_ms_to_iso(ms)
        if ts is None:
            continue
        try:
            val = float(val)
        except (TypeError, ValueError):
            continue
        recs.append({"timestamp": ts, "valor": val})
    return recs


def extract_thresholds(data: dict) -> dict:
    """Devuelve {'uroja','unaranja','uamarilla'} desde rojo/naranja/amarillo
    (cada uno es una linea horizontal [[ts, valor], ...]). None si falta."""
    out = {"uroja": None, "unaranja": None, "uamarilla": None}
    if not isinstance(data, dict):
        return out
    for key, col in (("rojo", "uroja"), ("naranja", "unaranja"), ("amarillo", "uamarilla")):
        arr = data.get(key)
        try:
            out[col] = round(float(arr[0][1]), 4)
        except (TypeError, ValueError, IndexError):
            out[col] = None
    return out


def fetch_series_window(code: str, variable: str, d: date) -> dict | None:
    """
    Pide la ventana de serie que TERMINA en la fecha `d` para (estacion, variable).
    Devuelve el objeto `data` del visor o None.
    """
    params = {
        "id": code,
        "fecha_hora": f"{d:%Y-%m-%d} {config.SERIES_QUERY_HOUR}",
        "variable": variable,
        "variable_opcion": "A",
    }
    status, text = http_get(config.SERIES_BASE, params=params)
    if status != 200 or not text:
        return None
    return parse_series_html(text)


def has_window(code: str, variable: str, d: date) -> bool:
    data = fetch_series_window(code, variable, d)
    return bool(data and data.get("dato"))


# ---------------------------------------------------------------------------
# Scan de fecha inicial (primer dato disponible)
# ---------------------------------------------------------------------------
def earliest_date(code: str, variable: str, floor: date,
                  today: date = None) -> tuple[bool, date | None]:
    """
    Rastrea el primer dia con datos de (estacion, variable) entre `floor` y hoy.

    Metodo: barrido grueso anual (15-jul de cada anio) + biseccion por dia en
    el tramo (ultimo anio vacio, primer anio con datos]. Asume que, una vez
    que la estacion empieza a reportar, sigue de forma mas o menos continua;
    en estaciones de arranque muy disperso la fecha es aproximada en el borde.

    Devuelve (presente, fecha_inicio). Si toca el piso `floor`, los datos
    pueden ser anteriores a el.
    """
    if today is None:
        today = datetime.now(timezone.utc).date()

    coarse = [date(y, 7, 15) for y in range(floor.year, today.year + 1)]
    coarse = [c for c in coarse if floor <= c <= today] + [today]

    hit_idx = None
    for i, c in enumerate(coarse):
        if has_window(code, variable, c):
            hit_idx = i
            break
    if hit_idx is None:
        return False, None

    upper = coarse[hit_idx]
    lower = floor if hit_idx == 0 else coarse[hit_idx - 1]

    # Si el propio piso tiene datos, la serie arranca en (o antes de) el piso.
    if hit_idx == 0 and has_window(code, variable, floor):
        return True, floor

    lo, hi = lower, upper
    while (hi - lo).days > 1:
        mid = lo + timedelta(days=(hi - lo).days // 2)
        if has_window(code, variable, mid):
            hi = mid
        else:
            lo = mid
    return True, hi