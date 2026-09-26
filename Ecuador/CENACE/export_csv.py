"""
export_csv.py
-------------
Exporta el contenido de la base de datos CENACE a CSV.

Genera en config.EXPORT_DIR:
  - centrales.csv                      (metadatos + estado actual)
  - mediciones/{central}_{variable}.csv  (una serie por archivo)

Uso:
    python export_csv.py                     # exporta todo
    python export_csv.py --central Mazar     # solo una central
"""
import argparse
import csv
import sys

import config
from utils import get_connection, setup_logger


def _safe(nombre):
    return "".join(c if c.isalnum() or c in "-_" else "_" for c in str(nombre))


def export_centrales(conn, out_dir):
    rows = conn.execute("SELECT * FROM centrales ORDER BY central").fetchall()
    if not rows:
        return 0
    with open(out_dir / "centrales.csv", "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(rows[0].keys())
        for r in rows:
            w.writerow(list(r))
    return len(rows)


def export_series(conn, out_dir, central=None):
    sub = out_dir / "mediciones"
    sub.mkdir(parents=True, exist_ok=True)
    sql = "SELECT central, variable, timestamp, valor FROM mediciones "
    params = ()
    if central is not None:
        sql += "WHERE central = ? "
        params = (central,)
    sql += "ORDER BY central, variable, timestamp"

    cur = conn.execute(sql, params)
    current_key = None
    f = writer = None
    total = 0
    for row in cur:
        key = (row["central"], row["variable"])
        if key != current_key:
            if f:
                f.close()
            current_key = key
            f = open(sub / f"{_safe(row['central'])}_{row['variable']}.csv",
                     "w", newline="", encoding="utf-8")
            writer = csv.writer(f)
            writer.writerow(["timestamp", "valor"])
        writer.writerow([row["timestamp"], row["valor"]])
        total += 1
    if f:
        f.close()
    return total


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--central", type=str, default=None)
    args = parser.parse_args()

    log = setup_logger()
    conn = get_connection()
    n_cen = export_centrales(conn, config.EXPORT_DIR)
    log.info("Exportadas %d centrales a %s", n_cen, config.EXPORT_DIR / "centrales.csv")
    n_med = export_series(conn, config.EXPORT_DIR, args.central)
    log.info("Exportadas %d mediciones a %s/mediciones/", n_med, config.EXPORT_DIR)
    conn.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())