"""
update_data.py
--------------
Colector de CAUDAL horario de hidroelectricas desde el dashboard publico.

UNA corrida recorre todas las centrales del catalogo, descarga el grafico de
cada una (un GET por central), parsea la serie Plotly embebida y acumula lo
nuevo con INSERT OR IGNORE. Como el dashboard solo publica una ventana reciente,
nuestra BD se vuelve el historico que la fuente no conserva. Recalcula `estado`
(ACTIVA/INACTIVA) por central.

Programar en Task Scheduler: una tarea (p.ej. cada hora o diaria) que ejecute:
    python update_data.py

Otros usos:
    python update_data.py --central Mazar    # solo esa central
    python update_data.py --test Agoyan      # diagnostico: reporta trazas (no escribe)
    python update_data.py --no-sleep         # sin pausa entre centrales (pruebas)
"""
import argparse
import sys
import time
from datetime import datetime, timedelta, timezone

import config
from utils import (
    elegir_traza,
    get_connection,
    http_get_text,
    parse_plotly,
    series_de_grafico,
    setup_logger,
)


def parse_args():
    p = argparse.ArgumentParser()
    p.add_argument("--central", type=str, default=None,
                   help="Procesar solo esta central.")
    p.add_argument("--test", type=str, default=None,
                   help="Diagnostico de una central: reporta trazas y no escribe.")
    p.add_argument("--no-sleep", action="store_true",
                   help="No dormir entre centrales (solo pruebas).")
    return p.parse_args()


def get_centrales(conn, central):
    if central is not None:
        rows = conn.execute("SELECT * FROM centrales WHERE central=?", (central,)).fetchall()
    else:
        rows = conn.execute("SELECT * FROM centrales ORDER BY central").fetchall()
    return [dict(r) for r in rows]


def insert_records(conn, central, variable, records) -> int:
    if not records:
        return 0
    before = conn.execute(
        "SELECT COUNT(*) FROM mediciones WHERE central=? AND variable=?",
        (central, variable)).fetchone()[0]
    conn.executemany(
        "INSERT OR IGNORE INTO mediciones (central, variable, timestamp, valor) "
        "VALUES (?, ?, ?, ?)",
        [(central, variable, r["timestamp"], r["valor"]) for r in records])
    after = conn.execute(
        "SELECT COUNT(*) FROM mediciones WHERE central=? AND variable=?",
        (central, variable)).fetchone()[0]
    return after - before


def log_call(conn, central, variable, status, nuevos, mensaje, now_iso):
    conn.execute(
        "INSERT INTO log_actualizaciones "
        "(fecha_ejecucion, central, variable, status, registros_nuevos, mensaje) "
        "VALUES (?, ?, ?, ?, ?, ?)",
        (now_iso, central, variable, status, nuevos, mensaje))


def recompute_state(conn, central, now_iso):
    threshold = (datetime.now(timezone.utc)
                 - timedelta(days=config.INACTIVITY_THRESHOLD_DAYS)
                 ).strftime("%Y-%m-%dT%H:%M:%S")
    row = conn.execute(
        "SELECT MAX(timestamp) AS ult FROM mediciones WHERE central=?",
        (central,)).fetchone()
    ult = row["ult"] if row else None
    estado = "INACTIVA" if ult is None else ("ACTIVA" if ult >= threshold else "INACTIVA")
    conn.execute(
        "UPDATE centrales SET estado=?, ultima_actualizacion=?, ultima_observacion=? "
        "WHERE central=?", (estado, now_iso, ult, central))
    return estado, ult


def url_de(cen):
    return cen.get("url_grafico") or config.GRAFICO_URL_FMT.format(central=cen["central"])


def process_central(conn, cen, now_iso, log):
    """Un GET del grafico de la central; conserva la serie CAUDAL. (nuevos, ok)."""
    central = cen["central"]
    variable = config.VARIABLES[0]   # CAUDAL
    html = http_get_text(url_de(cen))
    if html is None:
        log_call(conn, central, variable, "error", 0, "sin respuesta", now_iso)
        log.warning("[%s] sin respuesta", central)
        return 0, False

    recs = series_de_grafico(html)
    nuevos = insert_records(conn, central, variable, recs)
    log_call(conn, central, variable, "success" if recs else "no_data", nuevos,
             f"{len(recs)} recibidos, {nuevos} nuevos", now_iso)
    recompute_state(conn, central, now_iso)
    conn.commit()
    log.info("[%s] %-6s %d recibidos, %d nuevos", central, variable, len(recs), nuevos)
    return nuevos, True


def diagnostico(cen, log):
    """Reporta la serie del grafico sin escribir nada."""
    html = http_get_text(url_de(cen))
    if html is None:
        log.error("[%s] sin respuesta", cen["central"])
        return
    recs = series_de_grafico(html)
    log.info("[%s] registros parseados: %d", cen["central"], len(recs))
    if recs:
        log.info("   primero: %s -> %s", recs[0]["timestamp"], recs[0]["valor"])
        log.info("   ultimo:  %s -> %s", recs[-1]["timestamp"], recs[-1]["valor"])
    else:
        log.warning("   sin datos parseables (revisar formato del grafico)")


def main() -> int:
    args = parse_args()
    log = setup_logger()
    conn = get_connection()

    if args.test:
        rows = get_centrales(conn, args.test)
        cen = rows[0] if rows else {"central": args.test, "url_grafico": None}
        diagnostico(cen, log)
        conn.close()
        return 0

    now_iso = datetime.now(timezone.utc).isoformat(timespec="seconds")
    centrales = get_centrales(conn, args.central)
    if not centrales:
        log.error("No hay centrales. Corre build_centrales_csv.py e init_db.py")
        conn.close()
        return 1

    pausa = 0 if args.no_sleep else config.SLEEP_BETWEEN_CALLS
    log.info("Colector CENACE: %d centrales, pausa %ds entre c/u.", len(centrales), pausa)

    total_nuevos = 0
    consecutivos = 0
    for i, cen in enumerate(centrales, 1):
        log.info("(%d/%d)", i, len(centrales))
        nuevos, ok = process_central(conn, cen, now_iso, log)
        total_nuevos += nuevos
        consecutivos = 0 if ok else consecutivos + 1
        if consecutivos >= config.MAX_CONSECUTIVE_FAILURES:
            log.error("Fuente sin responder en %d centrales seguidas. Abortando corrida.",
                      consecutivos)
            break
        if pausa and i < len(centrales):
            time.sleep(pausa)

    activas = conn.execute("SELECT COUNT(*) FROM centrales WHERE estado='ACTIVA'").fetchone()[0]
    log.info("Fin. Centrales=%d, nuevos=%d, activas=%d", len(centrales), total_nuevos, activas)
    conn.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())