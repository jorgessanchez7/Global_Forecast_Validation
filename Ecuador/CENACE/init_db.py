"""
init_db.py
----------
Inicializa la base de datos CENACE a partir del CSV maestro producido por
build_centrales_csv.py.

No accede a la red. Crea las tablas (idempotente), lee CENACE_centrales.csv e
inserta/actualiza filas en `centrales` (UPSERT: refresca metadatos sin perder
estado ni mediciones acumuladas).

Ejecutar:
    python init_db.py
"""
import csv
import sys

import config
from utils import get_connection, setup_logger


SCHEMA = """
CREATE TABLE IF NOT EXISTS centrales (
    central              TEXT PRIMARY KEY,   -- nombre tal como aparece en el grafico
    lat                  REAL,
    lon                  REAL,
    url_grafico          TEXT,

    estado               TEXT DEFAULT 'DESCONOCIDO',
    ultima_actualizacion TEXT,
    ultima_observacion   TEXT
);

CREATE TABLE IF NOT EXISTS mediciones (
    id        INTEGER PRIMARY KEY AUTOINCREMENT,
    central   TEXT NOT NULL,
    variable  TEXT NOT NULL DEFAULT 'CAUDAL',   -- CAUDAL (horario)
    timestamp TEXT NOT NULL,                    -- instante reportado por el grafico
    valor     REAL NOT NULL,
    UNIQUE(central, variable, timestamp),
    FOREIGN KEY (central) REFERENCES centrales(central)
);

CREATE INDEX IF NOT EXISTS idx_med_cen_var_ts
    ON mediciones(central, variable, timestamp);
CREATE INDEX IF NOT EXISTS idx_med_ts ON mediciones(timestamp);

CREATE TABLE IF NOT EXISTS log_actualizaciones (
    id                 INTEGER PRIMARY KEY AUTOINCREMENT,
    fecha_ejecucion    TEXT NOT NULL,
    central            TEXT NOT NULL,
    variable           TEXT NOT NULL,
    status             TEXT NOT NULL,    -- success | error | no_data
    registros_nuevos   INTEGER DEFAULT 0,
    mensaje            TEXT
);

CREATE INDEX IF NOT EXISTS idx_log_fecha ON log_actualizaciones(fecha_ejecucion);
"""

NUMERIC_COLS = {"lat", "lon"}


def _cast(col, v):
    if col in NUMERIC_COLS:
        if v is None or v == "":
            return None
        try:
            return float(v)
        except (TypeError, ValueError):
            return None
    if v == "":
        return None
    return v


def main() -> int:
    log = setup_logger()
    if not config.CENTRALES_CSV.exists():
        log.error("No encuentro el CSV maestro en %s", config.CENTRALES_CSV)
        log.error("Corre primero: python build_centrales_csv.py")
        return 1

    conn = get_connection()
    try:
        conn.executescript(SCHEMA)
        log.info("Esquema creado / verificado en %s", config.DB_PATH)

        filas = None
        for enc in ("utf-8", "utf-8-sig", "latin-1", "cp1252"):
            try:
                with open(config.CENTRALES_CSV, newline="", encoding=enc) as f:
                    filas = list(csv.DictReader(f))
                log.info("CSV leido con encoding=%s (%d filas)", enc, len(filas))
                break
            except UnicodeDecodeError:
                continue
        if filas is None:
            log.error("No pude decodificar el CSV.")
            return 1

        cols = config.STATIC_COLUMNS
        placeholders = ", ".join("?" for _ in cols)
        col_names = ", ".join(cols)
        sql = (
            f"INSERT INTO centrales ({col_names}) VALUES ({placeholders}) "
            f"ON CONFLICT(central) DO UPDATE SET "
            + ", ".join(f"{c}=excluded.{c}" for c in cols if c != "central")
        )

        n = 0
        for row in filas:
            try:
                conn.execute(sql, [_cast(c, row.get(c)) for c in cols])
                n += 1
            except Exception as e:
                log.warning("Fila descartada (%s): %s", row.get("central"), e)

        conn.commit()
        log.info("Centrales cargadas/actualizadas: %d", n)
        return 0
    finally:
        conn.close()


if __name__ == "__main__":
    sys.exit(main())