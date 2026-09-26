"""
build_stations_csv.py
----------------------
Construye (o refresca) el CSV maestro de estaciones INAMHI con NIVEL o CAUDAL.

Hace lo siguiente:
  1. Descarga el catalogo completo (~1858 estaciones) de la API.
  2. Para cada estacion consulta sus parametros y detecta si mide NIVEL o
     CAUDAL, capturando el nemonico del estadistico PROM (table_name que
     necesita el endpoint de datos).
  3. Escribe INAMHI_estaciones.csv SOLO con las estaciones que tienen NIVEL o
     CAUDAL (al construirlo: 43), con su metadata, flags y nemonicos.
     Asi, refrescarlo detecta estaciones nuevas que empiecen a medir agua.

El barrido de parametros usa el endpoint liviano (concurrencia moderada). El
endpoint pesado de DATOS no se toca aqui (eso es update_data.py).

Uso:
    python build_stations_csv.py
    python build_stations_csv.py --max 100     # limita el barrido (pruebas)
    python build_stations_csv.py --output otro.csv
"""
import argparse
import csv
import sys
from concurrent.futures import ThreadPoolExecutor

import config
from utils import (
    all_nemonicos,
    fetch_parametros,
    http_get_json,
    parse_catalog,
    prom_nemonico,
    setup_logger,
    to_ascii,
)

CSV_COLUMNS = config.STATIC_COLUMNS + ["NIVEL", "CAUDAL"]


def parse_args():
    p = argparse.ArgumentParser()
    p.add_argument("--max", type=int, default=None,
                   help="Barrer a lo sumo N estaciones del catalogo (pruebas).")
    p.add_argument("--output", type=str, default=None,
                   help="Ruta de salida del CSV (por defecto config.STATIONS_CSV).")
    return p.parse_args()


def discover(est, log):
    """Para una estacion del catalogo, consulta parametros y arma su fila si
    tiene NIVEL o CAUDAL; si no, devuelve None. Guarda TODOS los nemonicos de
    cada variable (para pedirlos juntos) y el PROM (el que se conserva)."""
    idest = est.get("id_estacion")
    par = fetch_parametros(idest)
    prom_n = prom_nemonico(par, "NIVEL")
    prom_q = prom_nemonico(par, "CAUDAL")
    if not (prom_n or prom_q):
        return None
    return {
        "id_estacion": idest,
        "codigo": to_ascii(est.get("codigo")),
        "nombre": to_ascii(est.get("punto_obs")),
        "lng": est.get("longitud"),
        "lat": est.get("latitud"),
        "altitud": est.get("altitud"),
        "categoria": to_ascii(est.get("categoria")),
        "estado_transmision": to_ascii(est.get("estado_transmision")),
        "captor": to_ascii(est.get("captor")),
        "propietario": to_ascii(est.get("propietario")),
        "provincia": to_ascii(est.get("provincia")),
        "canton": to_ascii(est.get("canton")),
        "nemonicos_nivel": ",".join(all_nemonicos(par, "NIVEL")),
        "nemonico_nivel": prom_n or "",
        "nemonicos_caudal": ",".join(all_nemonicos(par, "CAUDAL")),
        "nemonico_caudal": prom_q or "",
        "NIVEL": 1 if prom_n else 0,
        "CAUDAL": 1 if prom_q else 0,
    }


def write_csv(rows, output_path, log):
    rows = sorted(rows, key=lambda d: str(d.get("codigo") or ""))
    with open(output_path, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(CSV_COLUMNS)
        for row in rows:
            out = []
            for col in CSV_COLUMNS:
                v = row.get(col)
                if col in ("NIVEL", "CAUDAL"):
                    out.append("TRUE" if v else "FALSE")
                elif v is None:
                    out.append("")
                else:
                    out.append(v)
            w.writerow(out)
    log.info("CSV escrito: %s (%d estaciones con NIVEL/CAUDAL)", output_path, len(rows))
    return len(rows)


def main() -> int:
    args = parse_args()
    log = setup_logger()
    output_path = args.output or config.STATIONS_CSV

    log.info("Descargando catalogo INAMHI...")
    cat = parse_catalog(http_get_json(config.CATALOG_URL))
    log.info("Estaciones en el catalogo: %d", len(cat))
    if not cat:
        log.error("El catalogo vino vacio. Abortando.")
        return 1
    if args.max:
        cat = cat[:args.max]
        log.info("Modo prueba: barriendo %d estaciones", len(cat))

    log.info("Barriendo parametros para detectar NIVEL/CAUDAL (%d workers)...",
             config.PARAMS_SWEEP_WORKERS)
    rows = []
    done = 0
    with ThreadPoolExecutor(max_workers=config.PARAMS_SWEEP_WORKERS) as ex:
        for res in ex.map(lambda e: discover(e, log), cat):
            done += 1
            if done % 200 == 0:
                log.info("  ...%d / %d", done, len(cat))
            if res:
                rows.append(res)

    n_n = sum(1 for r in rows if r["NIVEL"])
    n_q = sum(1 for r in rows if r["CAUDAL"])
    log.info("Con NIVEL=%d | con CAUDAL=%d | filas totales=%d", n_n, n_q, len(rows))
    write_csv(rows, output_path, log)
    return 0


if __name__ == "__main__":
    sys.exit(main())