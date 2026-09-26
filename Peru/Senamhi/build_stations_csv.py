"""
build_stations_csv.py
----------------------
Construye (o refresca) el CSV maestro de estaciones SENAMHI. Primer paso del
flujo; se corre una vez, o cuando sospechas que aparecieron estaciones nuevas.

Hace lo siguiente:
  1. Descarga el catalogo del GeoServer (WFS) -> ~144 estaciones georreferenciadas
     con region hidrografica, cuenca y division administrativa.
  2. Para cada estacion prueba el endpoint de valores en NIVEL y CAUDAL para
     determinar que variables publica (flags NIVEL/CAUDAL) y, de paso, captura
     el nombre del rio (corriente) y los umbrales de alerta (uroja/unaranja/uamarilla).
  3. Preserva el `fecha_inicio` ya conocido (si el CSV existe) y, opcionalmente
     (--earliest), lo rastrea para las estaciones que aun no lo tengan.
  4. Escribe SENAMHI_estaciones.csv (texto ASCII, flags como TRUE/FALSE).

Uso:
    python build_stations_csv.py
    python build_stations_csv.py --skip-discovery     # no probar NIVEL/CAUDAL
    python build_stations_csv.py --earliest            # rastrear fecha_inicio de las nuevas
    python build_stations_csv.py --earliest --recompute-earliest  # rastrear TODAS
    python build_stations_csv.py --floor 2000-01-01    # piso del rastreo de fecha_inicio
    python build_stations_csv.py --max 50              # solo primeras 50 (pruebas)
"""
import argparse
import csv
import sys
from datetime import date, datetime, timedelta, timezone

import config
from utils import (
    earliest_date,
    extract_thresholds,
    fetch_series_window,
    http_get_json,
    parse_wfs_catalog,
    series_records,
    setup_logger,
    to_ascii,
)

CSV_COLUMNS = config.STATIC_COLUMNS + ["NIVEL", "CAUDAL"]
NUMERIC_COLS = {"lng", "lat", "uroja", "unaranja", "uamarilla"}


def parse_args():
    p = argparse.ArgumentParser()
    p.add_argument("--skip-discovery", action="store_true",
                   help="Salta la verificacion NIVEL/CAUDAL (quedan FALSE).")
    p.add_argument("--earliest", action="store_true",
                   help="Rastrea fecha_inicio para estaciones que no la tengan.")
    p.add_argument("--recompute-earliest", action="store_true",
                   help="Con --earliest, rastrea fecha_inicio de TODAS (no solo nuevas).")
    p.add_argument("--floor", type=str, default=config.HISTORY_FLOOR,
                   help="Piso (YYYY-MM-DD) del rastreo de fecha_inicio.")
    p.add_argument("--max", type=int, default=None,
                   help="Procesar a lo sumo N estaciones (pruebas).")
    p.add_argument("--output", type=str, default=None,
                   help="Ruta de salida del CSV (por defecto config.STATIONS_CSV).")
    return p.parse_args()


def load_existing_fecha_inicio(path):
    """Lee fecha_inicio del CSV previo (si existe) -> {id: 'YYYY-MM-DD'}."""
    out = {}
    try:
        with open(path, newline="", encoding="utf-8") as f:
            for row in csv.DictReader(f):
                fi = (row.get("fecha_inicio") or "").strip()
                if fi:
                    out[str(row.get("id")).strip()] = fi
    except FileNotFoundError:
        pass
    return out


def discover_one(code, log):
    """Prueba NIVEL y CAUDAL en fechas recientes. Devuelve dict con flags,
    corriente y umbrales."""
    res = {"NIVEL": 0, "CAUDAL": 0, "corriente": None,
           "uroja": None, "unaranja": None, "uamarilla": None}
    today = datetime.now(timezone.utc).date()
    fallback = [today, today - timedelta(days=45), today - timedelta(days=365)]

    for variable, flag in (("NIVEL", "NIVEL"), ("CAUDAL", "CAUDAL")):
        for d in fallback:
            data = fetch_series_window(code, variable, d)
            if data and series_records(data):
                res[flag] = 1
                if res["corriente"] is None:
                    res["corriente"] = to_ascii(data.get("nomRio"))
                if variable == "NIVEL":  # umbrales de nivel (semantica IDEAM)
                    res.update(extract_thresholds(data))
                break
    return res


def write_csv(master, output_path, log):
    rows = sorted(master.values(), key=lambda d: d.get("id", ""))
    with open(output_path, "w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(CSV_COLUMNS)
        for row in rows:
            out = []
            for col in CSV_COLUMNS:
                v = row.get(col)
                if col in ("NIVEL", "CAUDAL"):
                    out.append("TRUE" if v else "FALSE")
                elif col in NUMERIC_COLS and v not in (None, ""):
                    try:
                        out.append(float(v))
                    except (TypeError, ValueError):
                        out.append("")
                elif v is None:
                    out.append("")
                else:
                    out.append(v)
            writer.writerow(out)
    log.info("CSV escrito: %s (%d filas)", output_path, len(rows))
    return len(rows)


def main() -> int:
    args = parse_args()
    log = setup_logger()
    output_path = args.output or config.STATIONS_CSV
    floor = date.fromisoformat(args.floor)

    # 1. Catalogo WFS
    log.info("Descargando catalogo WFS...")
    geojson = http_get_json(config.WFS_URL)
    master = parse_wfs_catalog(geojson)
    log.info("Estaciones en el WFS: %d", len(master))
    if not master:
        log.error("El WFS no devolvio estaciones. Abortando.")
        return 1

    # inicializar columnas que no vienen del WFS
    for row in master.values():
        row.setdefault("corriente", None)
        row.setdefault("fecha_inicio", None)
        for c in ("uroja", "unaranja", "uamarilla"):
            row.setdefault(c, None)
        row["NIVEL"] = 0
        row["CAUDAL"] = 0

    # preservar fecha_inicio ya conocido
    prev_fi = load_existing_fecha_inicio(output_path)
    for code, fi in prev_fi.items():
        if code in master:
            master[code]["fecha_inicio"] = fi
    log.info("fecha_inicio preservado de CSV previo: %d estaciones", len(prev_fi))

    if args.max:
        keep = sorted(master.keys())[:args.max]
        master = {k: master[k] for k in keep}
        log.info("Modo prueba: limitado a %d estaciones", len(master))

    # 2. Descubrimiento de NIVEL/CAUDAL + corriente + umbrales
    if not args.skip_discovery:
        total = len(master)
        log.info("Descubriendo NIVEL/CAUDAL en %d estaciones...", total)
        for i, (code, row) in enumerate(master.items(), 1):
            if i % 25 == 0 or i == 1:
                log.info("  descubrimiento %d / %d", i, total)
            row.update(discover_one(code, log))
        n_n = sum(1 for r in master.values() if r["NIVEL"])
        n_q = sum(1 for r in master.values() if r["CAUDAL"])
        log.info("Con NIVEL=TRUE: %d | Con CAUDAL=TRUE: %d", n_n, n_q)
    else:
        log.info("--skip-discovery: NIVEL/CAUDAL quedan FALSE.")

    # 3. Rastreo de fecha_inicio (opcional)
    if args.earliest:
        objetivo = [c for c, r in master.items()
                    if args.recompute_earliest or not r.get("fecha_inicio")]
        # solo tiene sentido rastrear estaciones con NIVEL (universal) o, si no,
        # la primera variable que tengan
        log.info("Rastreando fecha_inicio en %d estaciones (piso %s)...",
                 len(objetivo), floor)
        for j, code in enumerate(objetivo, 1):
            if j % 10 == 0 or j == 1:
                log.info("  fecha_inicio %d / %d", j, len(objetivo))
            row = master[code]
            var = "NIVEL" if row.get("NIVEL") else ("CAUDAL" if row.get("CAUDAL") else "NIVEL")
            _, e = earliest_date(code, var, floor=floor)
            if e:
                row["fecha_inicio"] = e.isoformat()

    # 4. Escribir
    write_csv(master, output_path, log)
    return 0


if __name__ == "__main__":
    sys.exit(main())