"""
update_data.py
--------------
Colector de la BD INAMHI usando la API nueva (apis.inamhi.gob.ec, nov-2026).

Recorre las estaciones con NIVEL o CAUDAL y hace UN GET por (estacion, variable)
pidiendo solo el nemonico que se guarda (nemonico_nivel / nemonico_caudal),
con DATA_SLEEP_BETWEEN_CALLS segundos entre cada request.

IMPORTANTE: la API nueva solo devuelve las ULTIMAS 12 HORAS. Para no perder
datos hay que correr el colector al menos cada ~10-12 h (mejor cada 6 h).
Los timestamps llegan en hora de Ecuador (-05:00) y se guardan en UTC, igual
que los datos historicos de la BD. INSERT OR IGNORE evita duplicados.

Programar en Task Scheduler, p.ej. cada 6 horas:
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
    fetch_hourly,
    get_connection,
    hourly_records,
    setup_logger,
)


class Pacer:
    """Garantiza al menos `pausa` segundos entre el inicio de dos requests."""

    def __init__(self, pausa):
        self.pausa = pausa
        self.last = None

    def wait(self):
        if self.pausa and self.last is not None:
            resto = self.pausa - (time.monotonic() - self.last)
            if resto > 0:
                time.sleep(resto)
        self.last = time.monotonic()


def parse_args():
    p = argparse.ArgumentParser()
    p.add_argument("--estacion", type=str, default=None,
                   help="Procesar solo esta estacion (id_estacion).")
    p.add_argument("--variable", type=str, default=None, choices=config.VARIABLES,
                   help="Restringir a NIVEL o CAUDAL.")
    p.add_argument("--no-sleep", action="store_true",
                   help="No dormir entre requests (solo para pruebas).")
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
    """Devuelve [(nemonico, variable), ...]: el nemonico que se guarda de cada
    variable (nemonico_nivel / nemonico_caudal). La API nueva acepta un solo
    nemonico por request, asi que ya no se pide el grupo completo."""
    plan = []
    if "NIVEL" in variables and est.get("NIVEL"):
        k = (est.get("nemonico_nivel") or "").strip()
        if k:
            plan.append((k, "NIVEL"))
    if "CAUDAL" in variables and est.get("CAUDAL"):
        k = (est.get("nemonico_caudal") or "").strip()
        if k:
            plan.append((k, "CAUDAL"))
    return plan


def process_station(conn, est, variables, now_iso, log, pacer):
    """Un GET por variable de la estacion. Devuelve (nuevos, [ok por request])."""
    est_id = est["id_estacion"]
    plan = collection_plan(est, variables)
    if not plan:
        log.warning("[%s/%s] sin nemonicos -> saltada", est_id, est.get("codigo"))
        return 0, []   # no es fallo del API

    total = 0
    oks = []
    for code, var in plan:
        pacer.wait()
        resp = fetch_hourly(est_id, code)
        if resp is None:
            oks.append(False)
            log_call(conn, est_id, var, "error", 0, "sin respuesta", now_iso)
            log.warning("[%s/%s] %-6s sin respuesta del API", est_id, est.get("codigo"), var)
            continue
        oks.append(True)
        recs = hourly_records(resp)
        nuevos = insert_records(conn, est_id, var, recs)
        total += nuevos
        log_call(conn, est_id, var, "success" if recs else "no_data", nuevos,
                 f"{len(recs)} recibidos, {nuevos} nuevos", now_iso)
        log.info("[%s/%s] %-6s %s: %d recibidos, %d nuevos",
                 est_id, est.get("codigo"), var, code, len(recs), nuevos)

    recompute_state(conn, est_id, now_iso)
    conn.commit()
    return total, oks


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
    n_req = sum(len(collection_plan(e, variables)) for e in estaciones)
    log.info("Colector INAMHI (API nueva): %d estaciones, %d requests, pausa %ds "
             "entre c/u (~%.1f h).", len(estaciones), n_req, pausa, n_req * pausa / 3600)

    pacer = Pacer(pausa)
    total_nuevos = 0
    consecutivos = 0
    abortar = False
    for i, est in enumerate(estaciones, 1):
        log.info("(%d/%d)", i, len(estaciones))
        nuevos, oks = process_station(conn, est, variables, now_iso, log, pacer)
        total_nuevos += nuevos
        for ok in oks:
            consecutivos = 0 if ok else consecutivos + 1
            if consecutivos >= config.MAX_CONSECUTIVE_FAILURES:
                abortar = True
        if abortar:
            log.error("API sin responder en %d requests seguidos. Abortando esta "
                      "corrida; reintenta mas tarde.", consecutivos)
            break

    activas = conn.execute("SELECT COUNT(*) FROM estaciones WHERE estado='ACTIVA'").fetchone()[0]
    log.info("Fin. Estaciones=%d, nuevos=%d, activas=%d", len(estaciones), total_nuevos, activas)
    conn.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())