"""
update_data.py
--------------
Colector diario de la BD INAMHI, respetando el limite del API: como maximo
un request HTTP cada 5 minutos (confirmado por el equipo de INAMHI).

UNA corrida al dia recorre todas las estaciones con NIVEL o CAUDAL, en orden,
haciendo UN POST por estacion (que trae nivel y/o caudal juntos) y durmiendo
5 minutos entre una y otra:

    43 estaciones x 5 min = ~3 h 35 min   (si arranca 6:00 am, termina ~9:35 am)

Cada request (sin fechas) trae la ventana retenida por INAMHI (~3 meses) y el
INSERT OR IGNORE acumula solo lo nuevo. Asi nuestra BD se vuelve el historico
que INAMHI no conserva. Recalcula `estado` (ACTIVA/INACTIVA) por estacion.

Programar en Task Scheduler: UNA tarea diaria (p.ej. 6:00 am) que ejecute:
    python update_data.py

Otros usos:
    python update_data.py --estacion 65023   # solo esa estacion (1 request)
    python update_data.py --variable NIVEL   # restringe a una variable
    python update_data.py --no-sleep         # sin pausa entre estaciones (pruebas; NO en produccion)
"""
import argparse
import sys
import time
from datetime import datetime, timedelta, timezone

import config
from utils import (
    fetch_data_hour,
    get_connection,
    series_by_code,
    setup_logger,
)


def parse_args():
    p = argparse.ArgumentParser()
    p.add_argument("--estacion", type=str, default=None,
                   help="Procesar solo esta estacion (id_estacion).")
    p.add_argument("--variable", type=str, default=None, choices=config.VARIABLES,
                   help="Restringir a NIVEL o CAUDAL.")
    p.add_argument("--no-sleep", action="store_true",
                   help="No dormir entre estaciones (solo para pruebas).")
    return p.parse_args()


def eligible_filter(variables):
    return " OR ".join(f"{v}=1" for v in variables)


def get_stations(conn, variables, est_id):
    if est_id is not None:
        rows = conn.execute("SELECT * FROM estaciones WHERE id_estacion=?", (est_id,)).fetchall()
    else:
        rows = conn.execute(
            f"SELECT * FROM estaciones WHERE ({eligible_filter(variables)}) ORDER BY id_estacion"
        ).fetchall()
    return [dict(r) for r in rows]


def insert_records(conn, est_id, variable, records) -> int:
    if not records:
        return 0
    before = conn.execute(
        "SELECT COUNT(*) FROM mediciones WHERE id_estacion=? AND variable=?",
        (est_id, variable)).fetchone()[0]
    conn.executemany(
        "INSERT OR IGNORE INTO mediciones (id_estacion, variable, timestamp, valor) "
        "VALUES (?, ?, ?, ?)",
        [(est_id, variable, r["timestamp"], r["valor"]) for r in records])
    after = conn.execute(
        "SELECT COUNT(*) FROM mediciones WHERE id_estacion=? AND variable=?",
        (est_id, variable)).fetchone()[0]
    return after - before


def log_call(conn, est_id, variable, status, nuevos, mensaje, now_iso):
    conn.execute(
        "INSERT INTO log_actualizaciones "
        "(fecha_ejecucion, id_estacion, variable, status, registros_nuevos, mensaje) "
        "VALUES (?, ?, ?, ?, ?, ?)",
        (now_iso, est_id, variable, status, nuevos, mensaje))


def recompute_state(conn, est_id, now_iso):
    threshold = (datetime.now(timezone.utc)
                 - timedelta(days=config.INACTIVITY_THRESHOLD_DAYS)
                 ).strftime("%Y-%m-%dT%H:%M:%S")
    row = conn.execute(
        "SELECT MAX(timestamp) AS ult FROM mediciones WHERE id_estacion=?",
        (est_id,)).fetchone()
    ult = row["ult"] if row else None
    estado = "INACTIVA" if ult is None else ("ACTIVA" if ult >= threshold else "INACTIVA")
    conn.execute(
        "UPDATE estaciones SET estado=?, ultima_actualizacion=?, ultima_observacion=? "
        "WHERE id_estacion=?", (estado, now_iso, ult, est_id))
    return estado, ult


def collection_plan(est, variables):
    """Devuelve (request_codes, keep) donde request_codes son TODOS los nemonicos
    a pedir (el API exige el grupo completo) y keep={code_PROM: variable} indica
    cual serie conservar."""
    request_codes = []
    keep = {}
    if "NIVEL" in variables and est.get("NIVEL"):
        request_codes += [c for c in (est.get("nemonicos_nivel") or "").split(",") if c]
        k = (est.get("nemonico_nivel") or "").strip()
        if k:
            keep[k] = "NIVEL"
    if "CAUDAL" in variables and est.get("CAUDAL"):
        request_codes += [c for c in (est.get("nemonicos_caudal") or "").split(",") if c]
        k = (est.get("nemonico_caudal") or "").strip()
        if k:
            keep[k] = "CAUDAL"
    # de-dup conservando orden
    seen = set()
    request_codes = [c for c in request_codes if not (c in seen or seen.add(c))]
    return request_codes, keep


def process_station(conn, est, variables, now_iso, log):
    """Un POST pidiendo TODOS los nemonicos de la estacion (el API da 500 si se
    pide un subconjunto); del resultado se conserva solo la serie PROM de cada
    variable. Devuelve (nuevos, ok)."""
    est_id = est["id_estacion"]
    request_codes, keep = collection_plan(est, variables)
    if not request_codes or not keep:
        log.warning("[%s/%s] sin nemonicos -> saltada", est_id, est.get("codigo"))
        return 0, True   # no es fallo del API

    resp = fetch_data_hour(est_id, request_codes)   # el unico request de esta estacion
    total = 0
    ok = True
    if resp is None:
        ok = False
        for var in keep.values():
            log_call(conn, est_id, var, "error", 0, "sin respuesta", now_iso)
        log.warning("[%s/%s] sin respuesta del API", est_id, est.get("codigo"))
    else:
        by_code = series_by_code(resp)
        for code, var in keep.items():           # conservar solo PROM
            recs = by_code.get(code, [])
            nuevos = insert_records(conn, est_id, var, recs)
            total += nuevos
            log_call(conn, est_id, var, "success" if recs else "no_data", nuevos,
                     f"{len(recs)} recibidos, {nuevos} nuevos", now_iso)
            log.info("[%s/%s] %-6s %d recibidos, %d nuevos",
                     est_id, est.get("codigo"), var, len(recs), nuevos)

    recompute_state(conn, est_id, now_iso)
    conn.commit()
    return total, ok


def main() -> int:
    args = parse_args()
    log = setup_logger()
    conn = get_connection()
    now_iso = datetime.now(timezone.utc).isoformat(timespec="seconds")
    variables = [args.variable] if args.variable else config.VARIABLES

    estaciones = get_stations(conn, variables, args.estacion)
    if not estaciones:
        log.error("No hay estaciones elegibles. Corre build_stations_csv.py e init_db.py")
        conn.close()
        return 1

    pausa = 0 if args.no_sleep else config.DATA_SLEEP_BETWEEN_CALLS
    dur_h = len(estaciones) * pausa / 3600
    log.info("Colector INAMHI: %d estaciones, pausa %ds entre c/u (~%.1f h).",
             len(estaciones), pausa, dur_h)

    total_nuevos = 0
    consecutivos = 0
    for i, est in enumerate(estaciones, 1):
        log.info("(%d/%d)", i, len(estaciones))
        nuevos, ok = process_station(conn, est, variables, now_iso, log)
        total_nuevos += nuevos
        consecutivos = 0 if ok else consecutivos + 1
        if consecutivos >= config.MAX_CONSECUTIVE_FAILURES:
            log.error("API sin responder en %d estaciones seguidas (probable error 500 "
                      "del servidor). Abortando esta corrida; reintenta mas tarde.",
                      consecutivos)
            break
        if pausa and i < len(estaciones):
            time.sleep(pausa)

    activas = conn.execute("SELECT COUNT(*) FROM estaciones WHERE estado='ACTIVA'").fetchone()[0]
    log.info("Fin. Estaciones=%d, nuevos=%d, activas=%d", len(estaciones), total_nuevos, activas)
    conn.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())