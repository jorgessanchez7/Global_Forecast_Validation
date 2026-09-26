"""
config.py
---------
Configuracion del sistema de almacenamiento SENAMHI (Peru).

Analogo al config.py del proyecto FEWS IDEAM, pero adaptado a como SENAMHI
expone sus datos:

  - El CATALOGO de estaciones sale de un GeoServer (WFS), no de varios
    endpoints JSON. Una sola llamada devuelve las ~144 estaciones en
    GeoJSON. El codigo de estacion es el `id` del feature SIN el prefijo
    de capa "estaciones_monitoreo.".

  - Las SERIES de tiempo salen del endpoint del visor de monitoreo
    (mnt-grafica-new.php). Cada llamada devuelve una ventana que TERMINA
    en la fecha pedida y se extiende algunos dias hacia atras. La cadencia
    y profundidad varian por estacion.

  - A diferencia del IDEAM (Hobs/Hsen/Qobs/Qsen), SENAMHI expone una sola
    serie por variable: NIVEL (m) y CAUDAL (m3/s).

  - El endpoint reporta los instantes como epoch en milisegundos. Se guardan
    tal cual los reporta la fuente, renderizados en GMT/UTC, SIN aplicar
    ningun corrimiento horario. Cualquier conversion a hora local de Peru
    (UTC-5) la hace el sistema que consume la BD, no la ingesta.

Editar BASE_DIR (o exportar la variable de entorno SENAMHI_BASE_DIR) segun
tu entorno.
"""
import os
from pathlib import Path

# === Rutas ===
# Carpeta de trabajo. Todo lo demas (data/, logs/, exports/, CSV) cuelga de
# aqui. Se puede sobreescribir sin editar el archivo exportando la variable
# de entorno SENAMHI_BASE_DIR (util para correr en otra maquina / pruebas).
_ENV_BASE = os.environ.get("SENAMHI_BASE_DIR")
#BASE_DIR = Path(_ENV_BASE) if _ENV_BASE else Path(r"C:\Users\jsanchez\Downloads\senamhi_db")
BASE_DIR = Path(_ENV_BASE) if _ENV_BASE else Path(r"G:\My Drive\GEOGLOWS\databases\senamhi_db")

DATA_DIR = BASE_DIR / "data"
LOGS_DIR = BASE_DIR / "logs"
EXPORT_DIR = BASE_DIR / "exports"

for d in (DATA_DIR, LOGS_DIR, EXPORT_DIR):
    d.mkdir(parents=True, exist_ok=True)

DB_PATH = DATA_DIR / "senamhi.db"

# CSV maestro de estaciones (lo produce build_stations_csv.py y lo lee
# init_db.py). Si lo quieres en otra carpeta, ponlo absoluto.
STATIONS_CSV = BASE_DIR / "SENAMHI_estaciones.csv"

# === API ===
# Catalogo: GeoServer WFS (GeoJSON, sin autenticacion).
WFS_URL = (
    "https://idesep.senamhi.gob.pe/geoserver/g_dbphisis/wfs"
    "?service=WFS&version=2.0.0&request=GetFeature"
    "&typeName=g_dbphisis:estaciones_monitoreo&outputFormat=application/json"
)
# Prefijo de capa que se quita del feature.id para obtener el codigo de estacion.
WFS_LAYER_PREFIX = "estaciones_monitoreo."

# Series de tiempo: endpoint del visor de monitoreo hidrologico.
# Se consulta con params: id, fecha_hora ('YYYY-MM-DD HH:MM:SS'), variable, variable_opcion.
# OJO: variable_opcion es decorativo (A/B/C dan el mismo resultado); se fija en 'A'.
SERIES_BASE = (
    "https://www.senamhi.gob.pe/mapas/mapa-monitoreohidro/include/mnt-grafica-new.php"
)
# Hora fija que se manda en fecha_hora (no afecta la ventana, ancla por fecha).
SERIES_QUERY_HOUR = "11:00:00"

# Variables que expone el endpoint. La columna `variable` de la tabla
# `mediciones` toma uno de estos valores.
VARIABLES = ["NIVEL", "CAUDAL"]

# === Cliente HTTP ===
HTTP_VERIFY_SSL = False      # idesep / senamhi usan certs que fallan en algunas maquinas
HTTP_TIMEOUT = 30
HTTP_MAX_RETRIES = 3
HTTP_RETRY_BACKOFF = 4       # segundos base entre reintentos (se multiplica por intento)
HTTP_SLEEP_BETWEEN_CALLS = 0.2
HTTP_USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120 Safari/537.36"
)

# === Logica de estado ===
# Una estacion se considera ACTIVA si su dato mas reciente es de los ultimos
# N dias. Las estaciones automaticas de SENAMHI reportan sub-diariamente, asi
# que 30 dias es un umbral holgado.
INACTIVITY_THRESHOLD_DAYS = 30

# === Backfill historico ===
# Piso por defecto cuando una estacion no tiene `fecha_inicio` en el catalogo.
HISTORY_FLOOR = "2010-01-01"
# Al retroceder, cuando una ventana viene vacia se salta este numero de dias
# para brincar huecos. Tambien es el paso de retroceso de respaldo.
BACKFILL_GAP_STEP_DAYS = 4
# Cuantas ventanas vacias consecutivas se toleran antes de cortar el backfill
# de una serie (guarda por si `fecha_inicio` falta o esta mal). 20 * 4 = ~80 dias.
BACKFILL_MAX_EMPTY = 20

# === Columnas estaticas del catalogo (mismo orden que SENAMHI_estaciones.csv) ===
# `corriente` (nombre del rio) NO viene del WFS: se obtiene del endpoint de
# valores (campo nomRio). `fecha_inicio` y los umbrales tampoco estan en el WFS.
STATIC_COLUMNS = [
    "id",                  # PK (codigo del feature sin prefijo)
    "nombre",              # nom_estacion
    "lng",                 # longitud
    "lat",                 # latitud
    "fecha_inicio",        # primer dato disponible (rastreado), 'YYYY-MM-DD'
    "corriente",           # nomRio (del endpoint de valores)
    "region_hidrografica", # nom_und_hidro
    "cuenca",              # nom_cuenca
    "departamento",        # nom_departamento
    "provincia",           # nom_provincia
    "distrito",            # nom_distrito
    "direccion_zonal",     # nom_zonal
    "uroja",               # umbral rojo de nivel
    "unaranja",            # umbral naranja de nivel
    "uamarilla",           # umbral amarillo de nivel
]

# Mapeo feature.properties (WFS) -> columna del catalogo.
WFS_PROPERTY_MAP = {
    "nom_estacion":    "nombre",
    "longitud":        "lng",
    "latitud":         "lat",
    "nom_und_hidro":   "region_hidrografica",
    "nom_cuenca":      "cuenca",
    "nom_departamento": "departamento",
    "nom_provincia":   "provincia",
    "nom_distrito":    "distrito",
    "nom_zonal":       "direccion_zonal",
}