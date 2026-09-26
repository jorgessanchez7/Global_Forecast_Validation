"""
update_data.py
--------------
Actualizacion de la BD SENAMHI desde el endpoint de valores del visor de
monitoreo. Pensado para correr una vez al dia por cron / Task Scheduler.

Para cada estacion que el CSV maestro marco con NIVEL=TRUE o CAUDAL=TRUE:
  - Descarga la(s) serie(s) que correspondan (NIVEL y/o CAUDAL).
  - Inserta los registros nuevos (UNIQUE + INSERT OR IGNORE -> sin duplicar).
  - Recalcula `estado` (ACTIVA / INACTIVA) segun el dato mas reciente.

Dos modos:

  DIARIO (por defecto): pide UNA ventana que termina hoy. El endpoint
  devuelve los ultimos ~3-4 dias, asi que una corrida diaria con solape
  basta; si un dia falla la corrida, la ventana del dia siguiente rellena
  el hueco sola.

  BACKFILL (--backfill): retrocede en el tiempo pidiendo ventanas sucesivas
  hasta llegar al `fecha_inicio` de la estacion (o al piso configurado).
  El cursor avanza segun el timestamp MAS ANTIGUO que devuelve cada ventana
  (no por un paso fijo), porque la cadencia y el tamano de ventana varian
  por estacion. Es idempotente: re-ejecutarlo no duplica.

La hora se guarda tal como la reporta SENAMHI (GMT, epoch), SIN conversion.

Uso:
    python update_data.py                              # diario, todas
    python update_data.py --estacion 47E09732          # solo una
    python update_data.py --max 20                     # primeras 20 (pruebas)
    python update_data.py --variable NIVEL             # solo una variable
    python update_data.py --backfill                   # carga historica completa
    python update_data.py --estacion 212600 --backfill --floor 2005-01-01
"""
import argparse
import sys
import time
from datetime import datetime, date, timedelta, timezone

import config
from utils import (
    fetch_series_window,
    get_connection,
    series_records,
    setup_logger,
)


def parse_args():
    p = argparse.ArgumentParser()
    p.add_argument("--estacion", type=str, default=None,
                   help="Actualizar solo esta estacion (codigo).")
    p.add_argument("--max", type=int, default=None,
                   help="Procesar a lo sumo N estaciones (pruebas).")
    p.add_argument("--variable", type=str, default=None, choices=config.VARIABLES,
                   help="Procesar solo esta variable (NIVEL o CAUDAL).")
    p.add_argument("--backfill", action="store_true",
                   help="Carga historica: retrocede hasta fecha_inicio / piso.")
    p.add_argument("--floor", type=str, default=None,
                   help="Piso (YYYY-MM-DD) para el backfill. Anula fecha_inicio.")
    return p.parse_args()


def get_stations(conn, est_id):
    if est_id is not None:
        rows = conn.execute(
            "SELECT id, NIVEL, CAUDAL, fecha_inicio FROM estaciones WHERE id = ?",
            (est_id,),
        ).fetchall()
    else:
        rows = conn.execute(
            "SELECT id, NIVEL, CAUDAL, fecha_inicio FROM estaciones ORDER BY id"
        ).fetchall()
    return [dict(r) for r in rows]


def insert_records(conn, est_id, variable, records) -> int:
    if not records:
        return 0
    before = conn.execute(
        "SELECT COUNT(*) FROM mediciones WHERE id_estacion=? AND variable=?",
        (est_id, variable),
    ).fetchone()[0]
    conn.executemany(
        "INSERT OR IGNORE INTO mediciones (id_estacion, variable, timestamp, valor) "
        "VALUES (?, ?, ?, ?)",
        [(est_id, variable, r["timestamp"], r["valor"]) for r in records],
    )
    after = conn.execute(
        "SELECT COUNT(*) FROM mediciones WHERE id_estacion=? AND variable=?",
        (est_id, variable),
    ).fetchone()[0]
    return after - before


def log_call(conn, est_id, variable, status, nuevos, mensaje, now_iso):
    conn.execute(
        "INSERT INTO log_actualizaciones "
        "(fecha_ejecucion, id_estacion, variable, status, registros_nuevos, mensaje) "
        "VALUES (?, ?, ?, ?, ?, ?)",
        (now_iso, est_id, variable, status, nuevos, mensaje),
    )


def _oldest_date(records) -> date:
    """Fecha (UTC) del timestamp mas antiguo de un lote de registros."""
    return min(date.fromisoformat(r["timestamp"][:10]) for r in records)


def process_daily(conn, est_id, variable, today, now_iso, log) -> int:
    data = fetch_series_window(est_id, variable, today)
    records = series_records(data) if data else []
    nuevos = insert_records(conn, est_id, variable, records)
    status = "success" if records else "no_data"
    log_call(conn, est_id, variable, status, nuevos,
             f"{len(records)} recibidos, {nuevos} nuevos", now_iso)
    log.info("    %-6s %d recibidos, %d nuevos", variable, len(records), nuevos)
    return nuevos


def process_backfill(conn, est_id, variable, today, floor, now_iso, log) -> int:
    cursor = today
    total = 0
    recibidos = 0
    empty_streak = 0
    step = timedelta(days=config.BACKFILL_GAP_STEP_DAYS)

    while cursor >= floor:
        data = fetch_series_window(est_id, variable, cursor)
        records = series_records(data) if data else []
        if records:
            recibidos += len(records)
            total += insert_records(conn, est_id, variable, records)
            oldest = _oldest_date(records)
            next_cursor = oldest - timedelta(days=1)
            if next_cursor >= cursor:           # evita estancarse si no avanza
                next_cursor = cursor - step
            cursor = next_cursor
            empty_streak = 0
        else:
            empty_streak += 1
            cursor = cursor - step
            if empty_streak >= config.BACKFILL_MAX_EMPTY:
                log.info("    %-6s corte por %d ventanas vacias seguidas",
                         variable, empty_streak)
                break
        time.sleep(config.HTTP_SLEEP_BETWEEN_CALLS)
        conn.commit()

    log_call(conn, est_id, variable, "success" if total else "no_data", total,
             f"backfill: {recibidos} recibidos, {total} nuevos", now_iso)
    log.info("    %-6s backfill -> %d recibidos, %d nuevos", variable, recibidos, total)
    return total


def recompute_state(conn, est_id, now_iso):
    threshold_ts = (
        datetime.now(timezone.utc) - timedelta(days=config.INACTIVITY_THRESHOLD_DAYS)
    ).strftime("%Y-%m-%dT%H:%M:%S")
    row = conn.execute(
        "SELECT MAX(timestamp) AS ult FROM mediciones WHERE id_estacion=?",
        (est_id,),
    ).fetchone()
    ult = row["ult"] if row else None
    estado = "INACTIVA" if ult is None else ("ACTIVA" if ult >= threshold_ts else "INACTIVA")
    conn.execute(
        "UPDATE estaciones SET estado=?, ultima_actualizacion=?, ultima_observacion=? "
        "WHERE id=?",
        (estado, now_iso, ult, est_id),
    )
    return estado, ult


def main() -> int:
    args = parse_args()
    log = setup_logger()
    conn = get_connection()
    now_iso = datetime.now(timezone.utc).isoformat(timespec="seconds")
    today = datetime.now(timezone.utc).date()
    floor_global = date.fromisoformat(args.floor) if args.floor else None

    estaciones = get_stations(conn, args.estacion)
    if not estaciones:
        log.error("No hay estaciones en la BD. Corre build_stations_csv.py e init_db.py")
        return 1
    if args.max:
        estaciones = estaciones[:args.max]

    variables = [args.variable] if args.variable else config.VARIABLES
    elegibles = [e for e in estaciones if any(e.get(v) for v in variables)]
    modo = "BACKFILL" if args.backfill else "DIARIO"
    log.info("Modo %s. Estaciones: %d. Elegibles (%s): %d",
             modo, len(estaciones), "/".join(variables), len(elegibles))

    total_llamadas = total_nuevos = activas = 0

    for i, est in enumerate(elegibles, 1):
        est_id = est["id"]
        if i % 50 == 0 or i == 1:
            log.info("Progreso: %d / %d", i, len(elegibles))
        log.info("[%s] NIVEL=%s CAUDAL=%s",
                 est_id, bool(est["NIVEL"]), bool(est["CAUDAL"]))

        # piso para backfill: --floor global, si no fecha_inicio, si no HISTORY_FLOOR
        if floor_global is not None:
            floor = floor_global
        elif est.get("fecha_inicio"):
            try:
                floor = date.fromisoformat(str(est["fecha_inicio"])[:10])
            except ValueError:
                floor = date.fromisoformat(config.HISTORY_FLOOR)
        else:
            floor = date.fromisoformat(config.HISTORY_FLOOR)

        for variable in variables:
            if not est.get(variable):
                continue
            if args.backfill:
                total_nuevos += process_backfill(conn, est_id, variable, today,
                                                  floor, now_iso, log)
            else:
                total_nuevos += process_daily(conn, est_id, variable, today,
                                               now_iso, log)
                time.sleep(config.HTTP_SLEEP_BETWEEN_CALLS)
            total_llamadas += 1

        estado, ult = recompute_state(conn, est_id, now_iso)
        if estado == "ACTIVA":
            activas += 1
        log.info("  -> estado=%s (ultima obs: %s)", estado, ult)
        conn.commit()

    log.info("Fin (%s). Series procesadas=%d, nuevos=%d, activas=%d/%d",
             modo, total_llamadas, total_nuevos, activas, len(elegibles))
    conn.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())