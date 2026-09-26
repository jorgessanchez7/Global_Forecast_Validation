"""
config.py
---------
Configuracion del sistema de almacenamiento INAMHI (Ecuador).

Adaptado a como expone los datos el visor de INAMHI:

  - CATALOGO: una API REST devuelve TODAS las estaciones (~1858) en JSON.
    El subconjunto util para este colector son las que tienen NIVEL o CAUDAL
    (43 al momento de construirlo), que se detectan consultando los parametros
    de cada estacion.

  - PARAMETROS por estacion: lista las variables que mide cada una, cada una
    con un codigo `nemonico` (= table_name que pide el endpoint de datos), el
    estadistico (MAX/MIN/PROM) y la fecha del ultimo dato.

  - DATOS: endpoint POST que devuelve la serie horaria. Se le pasa id_estacion
    y la lista de table_names (nemonicos). IMPORTANTE: INAMHI solo retiene los
    ULTIMOS ~3 MESES (confirmado por su equipo). No hay archivo historico
    profundo por esta via: el colector acumula en NUESTRA BD lo que la API va
    exponiendo, y asi nuestra base se vuelve el historico que INAMHI no guarda.

  - Solo se almacena el estadistico PROM (promedio horario) de cada variable.

  - Los timestamps llegan en UTC (ISO con 'Z'). Se guardan tal cual los reporta
    la fuente (UTC), SIN convertir a hora local de Ecuador (UTC-5). Esa
    conversion la hace el sistema que consume la BD.

  - La API de datos hace THROTTLING agresivo: el colector va en serie, lento,
    con reintentos largos y enfriamiento adaptativo.

Editar BASE_DIR (o exportar INAMHI_BASE_DIR) segun tu entorno.
"""
import os
from pathlib import Path

# === Rutas ===
_ENV_BASE = os.environ.get("INAMHI_BASE_DIR")
#BASE_DIR = Path(_ENV_BASE) if _ENV_BASE else Path(r"C:\Users\jsanchez\Downloads\inamhi_db")
BASE_DIR = Path(_ENV_BASE) if _ENV_BASE else Path(r"G:\My Drive\GEOGLOWS\databases\inamhi_db")

DATA_DIR = BASE_DIR / "data"
LOGS_DIR = BASE_DIR / "logs"
EXPORT_DIR = BASE_DIR / "exports"

for d in (DATA_DIR, LOGS_DIR, EXPORT_DIR):
    d.mkdir(parents=True, exist_ok=True)

DB_PATH = DATA_DIR / "inamhi.db"
STATIONS_CSV = BASE_DIR / "INAMHI_estaciones.csv"

# === API ===
API_BASE = "https://inamhi.gob.ec/api_visor"

# Catalogo completo de estaciones (GET)
CATALOG_URL = f"{API_BASE}/station_information/estaciones/visores/?id_aplicacion=vs_1h_inh"

# Parametros por estacion (GET ?id_estacion=)
PARAMS_URL = f"{API_BASE}/station_information/estaciones/parametros/"

# Datos horarios (POST). Cuerpo: {id_estacion, table_names:[...], fecha_desde?, fecha_hasta?}
DATA_URL = f"{API_BASE}/station_data_automaticas/get_data_hour/"
# Variante para estaciones convencionales (no usada por defecto; las 43 son automaticas)
DATA_URL_CONV = f"{API_BASE}/station_data_convencionales/get_data_hour/"

# Variables hidrologicas que nos interesan (substring que aparece en name_param).
VARIABLES = ["NIVEL", "CAUDAL"]
# Estadistico que se almacena.
STATISTIC = "PROM"           # preferido; si una estacion no tiene PROM, cae a MAX, luego MIN
STAT_FALLBACK = ["PROM", "MAX", "MIN"]

# === Cliente HTTP ===
HTTP_VERIFY_SSL = False
HTTP_TIMEOUT = 45
HTTP_MAX_RETRIES = 4
HTTP_RETRY_BACKOFF = 8        # segundos base; el reintento k espera BACKOFF*k
HTTP_USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120 Safari/537.36"
)

# Limite de tasa del API (confirmado por el equipo de INAMHI): COMO MAXIMO
# un request HTTP cada 5 minutos. El colector hace UNA corrida al dia que
# recorre las estaciones en orden, durmiendo esta cantidad de segundos entre
# una y otra (un POST por estacion, que trae nivel y/o caudal juntos).
#   43 estaciones x 300 s = ~3 h 35 min  (si arranca 6:00, termina ~9:35)
DATA_SLEEP_BETWEEN_CALLS = 60   # 5 minutos entre estaciones

# Si las primeras estaciones fallan seguidas (p.ej. el API responde 500 en
# bloque), abortar la corrida para no desperdiciar ~3.6 h reintentando.
MAX_CONSECUTIVE_FAILURES = 5

# Ritmo del barrido de PARAMETROS (endpoint liviano) en build_stations_csv.
PARAMS_SWEEP_WORKERS = 6

# === Logica de estado ===
INACTIVITY_THRESHOLD_DAYS = 30

# === Retencion de la fuente ===
# INAMHI solo guarda ~3 meses. La corrida diaria, sin fechas, baja toda la
# ventana retenida; el INSERT OR IGNORE acumula. No existe backfill profundo.
SOURCE_RETENTION_DAYS = 92

# === Columnas del catalogo (CSV / tabla estaciones) ===
STATIC_COLUMNS = [
    "id_estacion",          # PK (id interno de la API)
    "codigo",               # H0146, HM001, ...
    "nombre",               # punto_obs
    "lng",                  # longitud
    "lat",                  # latitud
    "altitud",
    "categoria",            # HIDROLOGICA | HIDRO - METEOROLOGICA | ...
    "estado_transmision",   # TRANSMITIENDO | NO TRANSMITIENDO
    "captor",               # tipo de sensor
    "propietario",
    "provincia",
    "canton",
    "nemonicos_nivel",      # TODOS los nemonicos de NIVEL (se piden juntos al API)
    "nemonico_nivel",       # el nemonico PROM de NIVEL (el unico que se guarda)
    "nemonicos_caudal",     # TODOS los nemonicos de CAUDAL
    "nemonico_caudal",      # el nemonico PROM de CAUDAL (el unico que se guarda)
]

# NOTA SOBRE EL API: get_data_hour devuelve HTTP 500 si pides un SUBCONJUNTO de
# los estadisticos de una variable. Hay que pedir el GRUPO COMPLETO (MAX, MIN,
# PROM) -> por eso se guardan todos los nemonicos por variable (nemonicos_*) y
# se piden juntos; del resultado se conserva solo la serie PROM (nemonico_*).