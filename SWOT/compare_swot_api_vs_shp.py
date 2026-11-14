"""
compare_swot_api_vs_shp.py
--------------------------
Compara, tramo por tramo, las series de nivel de SWOT obtenidas de dos fuentes:

  API  (Hydrocron, swot_wse.py)          F:\\GEOGloWS\\04_Observed_Satellite_Water_Levels\\SWOT\\{reach_id}.csv
         columnas: Datetime (YYYY-MM-DD), Water Level (m)
  SHP  (shapefiles RiverSP, build_swot_timeseries.py --write-csv)
                                          F:\\GEOGloWS\\04_Observed_Satellite_Water_Levels\\SWOT_shp\\{reach_id}.csv
         columnas: Datetime (YYYY-MM-DDTHH:MM:SS), Water Level (m), ..., crid, good

Cómo se emparejan las observaciones
  La API solo trae la fecha (sin hora), así que se compara por (tramo, fecha). Si en una fecha hay
  varias observaciones (pasadas distintas el mismo día), se emparejan por orden de valor.
  Cada observación queda en una de estas clases:
    igual        en ambas, |diferencia| <= TOL_M
    distinta     en ambas, |diferencia| >  TOL_M
    solo_api     la fecha/observación está en la API y no en los shapefiles
    solo_shp     está en los shapefiles y no en la API (se reporta además por crid: PGD0, PID0, PIC2)

Salidas (en OUT_DIR)
  compare_por_tramo.csv        una fila por tramo: conteos por clase, diferencia máxima, última fecha de cada fuente
  compare_diferencias.csv      todas las observaciones "distinta", "solo_api" y "solo_shp" (hasta MAX_DETAIL filas)
  resumen en pantalla

Uso
  python compare_swot_api_vs_shp.py
  python compare_swot_api_vs_shp.py --workers 8 --limit 2000     # prueba rápida con 2 000 tramos
"""
from __future__ import annotations

import os
import argparse
from pathlib import Path
from multiprocessing import Pool

import numpy as np
import pandas as pd

API_DIR = Path(r"F:\GEOGloWS\04_Observed_Satellite_Water_Levels\SWOT")
SHP_DIR = Path(r"F:\GEOGloWS\04_Observed_Satellite_Water_Levels\SWOT_shp")
OUT_DIR = Path(r"F:\GEOGloWS\04_Observed_Satellite_Water_Levels\comparacion_api_vs_shp")

TOL_M = 0.001          # 1 mm
MAX_DETAIL = 2_000_000


def read_api(f: Path) -> pd.DataFrame:
    d = pd.read_csv(f)
    return pd.DataFrame({"date": d["Datetime"].astype(str).str[:10],
                         "wse": pd.to_numeric(d["Water Level (m)"], errors="coerce"),
                         "crid": ""}).dropna(subset=["wse"])


def read_shp(f: Path) -> pd.DataFrame:
    d = pd.read_csv(f)
    return pd.DataFrame({"date": d["Datetime"].astype(str).str[:10],
                         "wse": pd.to_numeric(d["Water Level (m)"], errors="coerce"),
                         "crid": d["crid"].astype(str) if "crid" in d else ""}).dropna(subset=["wse"])


def compare_one(rid: str):
    fa, fs = API_DIR / f"{rid}.csv", SHP_DIR / f"{rid}.csv"
    a = read_api(fa) if fa.exists() else pd.DataFrame(columns=["date", "wse", "crid"])
    s = read_shp(fs) if fs.exists() else pd.DataFrame(columns=["date", "wse", "crid"])
    # emparejar por fecha y orden de valor
    a = a.sort_values(["date", "wse"]).assign(k=lambda x: x.groupby("date").cumcount())
    s = s.sort_values(["date", "wse"]).assign(k=lambda x: x.groupby("date").cumcount())
    m = a.merge(s, on=["date", "k"], how="outer", suffixes=("_api", "_shp"), indicator=True)
    diff = (m["wse_shp"] - m["wse_api"]).abs()
    cls = np.select([m["_merge"] == "left_only", m["_merge"] == "right_only", diff <= TOL_M],
                    ["solo_api", "solo_shp", "igual"], "distinta")
    m["clase"] = cls
    row = {
        "reach_id": rid,
        "en_api": fa.exists(), "en_shp": fs.exists(),
        "n_api": len(a), "n_shp": len(s),
        "igual": int((cls == "igual").sum()), "distinta": int((cls == "distinta").sum()),
        "solo_api": int((cls == "solo_api").sum()), "solo_shp": int((cls == "solo_shp").sum()),
        "max_dif_m": float(diff[cls == "distinta"].max()) if (cls == "distinta").any() else 0.0,
        "ultima_api": a["date"].max() if len(a) else "", "ultima_shp": s["date"].max() if len(s) else "",
    }
    for c in ["PGD0", "PID0", "PIC2"]:
        row[f"solo_shp_{c}"] = int(((cls == "solo_shp") & (m["crid_shp"] == c)).sum())
    det = m.loc[cls != "igual", ["date", "wse_api", "wse_shp", "crid_shp", "clase"]].assign(reach_id=rid)
    return row, det


def main():
    global API_DIR, SHP_DIR
    ap = argparse.ArgumentParser()
    ap.add_argument("--workers", type=int, default=6)
    ap.add_argument("--limit", type=int, default=0, help="solo los primeros N tramos (prueba)")
    ap.add_argument("--api-dir", default=str(API_DIR))
    ap.add_argument("--shp-dir", default=str(SHP_DIR))
    ap.add_argument("--out-dir", default=str(OUT_DIR))
    a = ap.parse_args()
    API_DIR, SHP_DIR, out = Path(a.api_dir), Path(a.shp_dir), Path(a.out_dir)
    out.mkdir(parents=True, exist_ok=True)

    ids_api = {f[:-4] for f in os.listdir(API_DIR) if f.endswith(".csv")}
    ids_shp = {f[:-4] for f in os.listdir(SHP_DIR) if f.endswith(".csv")}
    ids = sorted(ids_api | ids_shp)
    if a.limit:
        ids = ids[: a.limit]
    print(f"Tramos: API {len(ids_api):,} | SHP {len(ids_shp):,} | ambos {len(ids_api & ids_shp):,} | "
          f"solo API {len(ids_api - ids_shp):,} | solo SHP {len(ids_shp - ids_api):,}", flush=True)

    rows, dets, n_det = [], [], 0
    with Pool(a.workers, initializer=_init, initargs=(str(API_DIR), str(SHP_DIR))) as pool:
        for i, (row, det) in enumerate(pool.imap_unordered(compare_one, ids, chunksize=200), 1):
            rows.append(row)
            if len(det) and n_det < MAX_DETAIL:
                dets.append(det); n_det += len(det)
            if i % 20000 == 0:
                print(f"  {i:,}/{len(ids):,}", flush=True)

    r = pd.DataFrame(rows).sort_values("reach_id")
    r.to_csv(out / "compare_por_tramo.csv", index=False)
    if dets:
        pd.concat(dets)[["reach_id", "date", "wse_api", "wse_shp", "crid_shp", "clase"]] \
          .to_csv(out / "compare_diferencias.csv", index=False)

    both = r[r["en_api"] & r["en_shp"]]
    tot = both[["igual", "distinta", "solo_api", "solo_shp"]].sum()
    n = tot.sum()
    print("\n=== Resumen (tramos presentes en ambas fuentes) ===")
    print(f"Tramos comparados: {len(both):,}")
    for k in ["igual", "distinta", "solo_api", "solo_shp"]:
        print(f"  {k:<9} {tot[k]:>12,}  ({tot[k] / n * 100:5.2f} %)" if n else f"  {k}: 0")
    print(f"  solo_shp por crid: PGD0 {both['solo_shp_PGD0'].sum():,} | PID0 {both['solo_shp_PID0'].sum():,} | "
          f"PIC2 {both['solo_shp_PIC2'].sum():,}")
    print(f"Tramos 100 % idénticos: {((both['distinta'] + both['solo_api'] + both['solo_shp']) == 0).sum():,}")
    print(f"Tramos con alguna diferencia de valor: {(both['distinta'] > 0).sum():,} | "
          f"diferencia máxima: {both['max_dif_m'].max():.3f} m")
    print(f"Última fecha — API: {r['ultima_api'].replace('', np.nan).max()} | "
          f"SHP: {r['ultima_shp'].replace('', np.nan).max()}")
    print(f"\nGuardado en {out}")


def _init(api_dir, shp_dir):
    global API_DIR, SHP_DIR
    API_DIR, SHP_DIR = Path(api_dir), Path(shp_dir)


if __name__ == "__main__":
    main()
