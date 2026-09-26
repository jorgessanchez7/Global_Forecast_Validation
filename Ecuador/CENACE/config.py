"""
config.py
---------
Configuracion del sistema de almacenamiento CENACE (hidroelectricas de Ecuador).

Fuente: dashboard publico de caudales horarios (GitHub Pages) mantenido por
Adriana Rodriguez. Cada central tiene un grafico Plotly con la serie horaria
embebida en el HTML:

  - MAPA: mapa_horario_hidro.html -> marcadores de cada central (nombre, lat, lon)
    y el enlace a su grafico TAB_3/grafico_<Central>.html.

  - GRAFICO por central: HTML con un Plotly.newPlot(...) cuyo arreglo de datos
    contiene la serie de CAUDAL horario (x = timestamps, y = caudal).

  - RETENCION: cada grafico embebe el HISTORICO COMPLETO de la central (verificado:
    Mazar desde 2012, Agoyan desde 2015, Coca Codo Sinclair desde 2016). O sea, una
    sola corrida ya trae todo; correrlo de nuevo mantiene la BD al dia. INSERT OR
    IGNORE evita duplicados en cada corrida.

  - Solo se almacena la variable CAUDAL (horaria) de TAB_3.

  - Los timestamps se guardan tal como los reporta el grafico (SIN convertir).
    PENDIENTE: verificar si el dashboard publica en UTC o en hora local (UTC-5)
    y ajustar en utils.norm_ts si hace falta, para quedar consistente con INAMHI.

Editar BASE_DIR (o exportar CENACE_BASE_DIR) segun tu entorno.
"""
import os
from pathlib import Path

# === Rutas ===
_ENV_BASE = os.environ.get("CENACE_BASE_DIR")
#BASE_DIR = Path(_ENV_BASE) if _ENV_BASE else Path(r"C:\Users\jsanchez\Downloads\cenace_db")
BASE_DIR = Path(_ENV_BASE) if _ENV_BASE else Path(r"G:\My Drive\GEOGLOWS\databases\cenace_db")

DATA_DIR = BASE_DIR / "data"
LOGS_DIR = BASE_DIR / "logs"
EXPORT_DIR = BASE_DIR / "exports"

for d in (DATA_DIR, LOGS_DIR, EXPORT_DIR):
    d.mkdir(parents=True, exist_ok=True)

DB_PATH = DATA_DIR / "cenace.db"
CENTRALES_CSV = BASE_DIR / "CENACE_centrales.csv"

# === Fuente (dashboard) ===
BASE_URL = "https://adrianarodriguezp.github.io/dashboard_hidroelectricas/"
# Mapa con el catalogo de centrales (GET)
MAP_URL = BASE_URL + "mapa_horario_hidro.html"
# Grafico horario por central (GET). Se completa con el nombre de la central.
GRAFICO_URL_FMT = BASE_URL + "TAB_3/grafico_{central}.html"

# Variable(s) que interesan. TAB_3 = caudal horario.
VARIABLES = ["CAUDAL"]

# Si un grafico tiene varias trazas y quieres forzar cual guardar, pon aqui un
# substring del nombre de la traza (p.ej. "caudal"). Si None -> la traza mas larga.
PREFERIR_NOMBRE = None

# === Cliente HTTP ===
HTTP_VERIFY_SSL = True
HTTP_TIMEOUT = 30
HTTP_MAX_RETRIES = 4
HTTP_RETRY_BACKOFF = 4        # segundos base; el reintento k espera BACKOFF*k
HTTP_USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120 Safari/537.36"
)

# Es GitHub Pages (estatico): una pausa corta entre centrales por cortesia.
SLEEP_BETWEEN_CALLS = 1        # segundos entre graficos

# Si fallan muchas centrales seguidas, abortar la corrida.
MAX_CONSECUTIVE_FAILURES = 5

# === Logica de estado ===
INACTIVITY_THRESHOLD_DAYS = 3   # el horario deberia refrescarse a diario

# === Columnas del catalogo (CSV / tabla centrales) ===
STATIC_COLUMNS = [
    "central",       # PK (nombre tal como aparece en el grafico: Agoyan, Mazar, ...)
    "lat",           # latitud
    "lon",           # longitud
    "url_grafico",   # URL del grafico Plotly de esa central
]