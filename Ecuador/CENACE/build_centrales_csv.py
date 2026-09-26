"""
build_centrales_csv.py
----------------------
Construye (o refresca) el CSV maestro de centrales hidroelectricas leyendo el
mapa horario del dashboard.

Hace lo siguiente:
  1. Descarga el mapa (mapa_horario_hidro.html).
  2. Extrae cada marcador: nombre de la central, lat, lon y el enlace a su
     grafico Plotly (TAB_3/grafico_<Central>.html).
  3. Escribe CENACE_centrales.csv. Asi, refrescarlo detecta centrales nuevas
     que se agreguen al dashboard.

El endpoint pesado (los graficos con las series) NO se toca aqui (eso es
update_data.py).

Uso:
    python build_centrales_csv.py
    python build_centrales_csv.py --output otro.csv
"""
import argparse
import csv
import sys

import config
from utils import http_get_text, parse_map_centrales, setup_logger

CSV_COLUMNS = config.STATIC_COLUMNS


def parse_args():
    p = argparse.ArgumentParser()
    p.add_argument("--output", type=str, default=None,
                   help="Ruta de salida del CSV (por defecto config.CENTRALES_CSV).")
    return p.parse_args()


def write_csv(rows, output_path, log):
    rows = sorted(rows, key=lambda d: str(d.get("central") or ""))
    with open(output_path, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(CSV_COLUMNS)
        for row in rows:
            w.writerow(["" if row.get(c) is None else row.get(c) for c in CSV_COLUMNS])
    log.info("CSV escrito: %s (%d centrales)", output_path, len(rows))
    return len(rows)


def main() -> int:
    args = parse_args()
    log = setup_logger()
    output_path = args.output or config.CENTRALES_CSV

    log.info("Descargando mapa de centrales...")
    html = http_get_text(config.MAP_URL, fatal=True)
    rows = parse_map_centrales(html)
    log.info("Centrales encontradas en el mapa: %d", len(rows))
    if not rows:
        log.error("No se encontraron centrales en el mapa. Abortando.")
        return 1

    for r in rows:
        log.info("  %s  (%.4f, %.4f)", r["central"], r["lat"], r["lon"])
    write_csv(rows, output_path, log)
    return 0


if __name__ == "__main__":
    sys.exit(main())