"""
build_swot_timeseries.py
------------------------
Construye series de tiempo de nivel de agua (WSE) por reach de SWOT a partir de los
archivos originales SWOT_L2_HR_RiverSP_Reach_*.zip (shapefiles, colección RiverSP_D)
descargados con get_SWOT_shp_earthdata.py.

Pasos
  1. Inventario de zips  -> elige UNA versión por granule (ciclo, pase, continente):
        mayor versión del producto (D > C), reprocesado (PG*) > forward (PI*),
        y mayor contador (_01, _02, ...).
  2. Lectura de la tabla .dbf dentro del zip (sin geometría, vía /vsizip/ de GDAL)
     y cache en Parquet por granule (incremental: solo lee zips nuevos o cambiados).
  3. Consolidación: todas las observaciones en un solo Parquet y (opcional) un CSV por reach.

Uso (Windows, entorno glofas):
  python build_swot_timeseries.py --workers 6
  python build_swot_timeseries.py --workers 6 --write-csv          # además CSV por reach
  python build_swot_timeseries.py --only-consolidate --write-csv   # sin volver a leer zips
  python build_swot_timeseries.py --workers 6 --quarantine-bad      # mueve zips dañados a _bad_zips

Requiere: pandas, pyarrow, pyogrio (viene con geopandas >= 0.14) y geopandas.
Los zips a medio descargar (.part) se ignoran, así que puede correr mientras
get_SWOT_shp_earthdata.py sigue descargando.
"""
from __future__ import annotations

import os
import re
import sys
import time
import argparse
from pathlib import Path
from concurrent.futures import ProcessPoolExecutor, as_completed

import numpy as np
import pandas as pd

# =======================
# RUTAS
# =======================
ZIP_ROOT   = Path(r"F:\SWOT\Water_Surface_Elevation")
CACHE_DIR  = Path(r"F:\SWOT\RiverSP_Reach_cache")          # parquet por granule
OUT_PARQ   = Path(r"F:\SWOT\swot_reach_observations.parquet")
OUT_CSVDIR = Path(r"F:\GEOGloWS\04_Observed_Satellite_Water_Levels\SWOT_shp")

# Columnas que se extraen del .dbf (el reach shapefile trae 126)
COLUMNS = [
    "reach_id", "time", "time_str", "wse", "wse_u", "wse_r_u", "width", "slope",
    "reach_q", "reach_q_b", "dark_frac", "ice_clim_f", "ice_dyn_f", "partial_f",
    "n_good_nod", "obs_frac_n", "xovr_cal_q", "xtrk_dist", "p_width",
]
FILL = -1.0e11   # fill value de SWOT: -999999999999

FNAME_RE = re.compile(
    r"SWOT_L2_HR_RiverSP_Reach_(?P<cycle>\d{3})_(?P<pass>\d{3})_(?P<cont>[A-Z]{2})_"
    r"(?P<t0>\d{8}T\d{6})_(?P<t1>\d{8}T\d{6})_(?P<crid>[A-Z0-9]{4})_(?P<counter>\d{2})\.zip$"
)


# -----------------------
# 1. Inventario
# -----------------------
def inventory(root: Path) -> pd.DataFrame:
    rows = []
    for dirpath, _, files in os.walk(root):
        for f in files:
            m = FNAME_RE.match(f)
            if not m:
                continue
            p = Path(dirpath) / f
            st = p.stat()
            d = m.groupdict()
            d.update(path=str(p), name=f, size=st.st_size, mtime=st.st_mtime)
            rows.append(d)
    inv = pd.DataFrame(rows)
    if inv.empty:
        return inv
    inv["counter"] = inv["counter"].astype(int)
    # ranking de versión: letra de versión (D > C), reprocesado 'G' > forward 'I', contador
    inv["ver"] = inv["crid"].str[2]
    inv["reproc"] = (inv["crid"].str[1] == "G").astype(int)
    inv["granule"] = inv["cycle"] + "_" + inv["pass"] + "_" + inv["cont"]
    inv = inv.sort_values(["granule", "ver", "reproc", "counter"])
    inv["selected"] = ~inv.duplicated("granule", keep="last")
    return inv


# -----------------------
# 2. Lectura de un zip
# -----------------------
def read_reach_zip(path: str) -> pd.DataFrame:
    import pyogrio
    name = Path(path).name
    shp = f"/vsizip/{Path(path).as_posix()}/{name[:-4]}.shp"
    df = pyogrio.read_dataframe(shp, read_geometry=False, columns=COLUMNS)
    df = df[df["time_str"] != "no_data"].copy()
    num = df.select_dtypes("number").columns
    df[num] = df[num].where(df[num] > FILL)          # fill -> NaN
    df = df[df["wse"].notna()]
    m = FNAME_RE.match(name).groupdict()
    df["reach_id"] = df["reach_id"].astype("int64")
    df["datetime"] = pd.to_datetime(df["time_str"], format="%Y-%m-%dT%H:%M:%SZ", utc=True).dt.tz_localize(None)
    df["cycle"] = int(m["cycle"]); df["pass"] = int(m["pass"]); df["cont"] = m["cont"]
    df["crid"] = m["crid"]; df["counter"] = int(m["counter"])
    return df.drop(columns=["time_str", "time"])


def check_zip(path: str) -> str | None:
    """Verifica que el zip se pueda leer completo (CRC). Devuelve None si está bien."""
    import zipfile
    try:
        with zipfile.ZipFile(path) as z:
            bad = z.testzip()
            names = z.namelist()
        if bad:
            return f"CRC incorrecto en {bad}"
        if not any(n.lower().endswith(".dbf") for n in names):
            return "zip sin .dbf"
        return None
    except Exception as e:
        return f"zip ilegible: {e}"


def cache_one(path: str, cache_dir: str) -> tuple[str, int, str]:
    out = Path(cache_dir) / (Path(path).stem + ".parquet")
    bad = check_zip(path)
    if bad:
        return path, 0, f"ERROR {bad}"
    try:
        df = read_reach_zip(path)
        tmp = out.with_suffix(".tmp")
        df.to_parquet(tmp, index=False)
        tmp.replace(out)
        return path, len(df), "ok"
    except Exception as e:  # zip corrupto / incompleto
        return path, 0, f"ERROR {e}"


def build_cache(inv: pd.DataFrame, cache_dir: Path, workers: int) -> list[str]:
    cache_dir.mkdir(parents=True, exist_ok=True)
    sel = inv[inv["selected"]]
    todo = []
    for p, mt in zip(sel["path"], sel["mtime"]):
        c = cache_dir / (Path(p).stem + ".parquet")
        if not c.exists() or c.stat().st_mtime < mt:
            todo.append(p)
    print(f"Granules seleccionados: {len(sel):,} | por leer: {len(todo):,}", flush=True)
    t0 = time.time()
    errors = []
    with ProcessPoolExecutor(max_workers=workers) as ex:
        futs = [ex.submit(cache_one, p, str(cache_dir)) for p in todo]
        for i, f in enumerate(as_completed(futs), 1):
            p, n, st = f.result()
            if st != "ok":
                errors.append((p, st))
            if st != "ok" or i % 200 == 0:
                print(f"[{i}/{len(todo)}] {Path(p).name}: {n} obs {st} ({time.time()-t0:.0f}s)", flush=True)
    err_csv = cache_dir.parent / "swot_zip_errors.csv"
    pd.DataFrame(errors, columns=["path", "error"]).to_csv(err_csv, index=False)
    print(f"Zips con error: {len(errors):,} -> {err_csv}", flush=True)
    return [p for p, _ in errors]


def quarantine(paths: list[str], root: Path) -> None:
    """Mueve los zips dañados a <root>/../_bad_zips para que get_SWOT_shp_earthdata.py
    los vuelva a descargar (ese script solo salta archivos que ya existen)."""
    qdir = root.parent / "_bad_zips"
    for p in paths:
        src = Path(p)
        dst = qdir / src.relative_to(root)
        dst.parent.mkdir(parents=True, exist_ok=True)
        try:
            src.replace(dst)
            print(f"  [MOVIDO] {src.name} -> {dst}", flush=True)
        except Exception as e:
            print(f"  [NO SE PUDO MOVER] {src.name}: {e}", flush=True)


# -----------------------
# 3. Consolidación
# -----------------------
def consolidate(inv: pd.DataFrame, cache_dir: Path) -> pd.DataFrame:
    # Solo versión D (SWORD v17b). Los pocos granules que solo existen en versión C (crid PIC*, SWORD v16,
    # p. ej. ciclo 032 del 3-5 may 2025) usan otros reach_id y NO se mezclan.
    sel = inv["selected"] & (inv["ver"] == "D")
    n_c = int((inv["selected"] & (inv["ver"] != "D")).sum())
    if n_c:
        print(f"Granules solo en versión C (SWORD v16) excluidos: {n_c}", flush=True)
    keep = {Path(p).stem + ".parquet" for p in inv.loc[sel, "path"]}
    files = [cache_dir / f for f in keep if (cache_dir / f).exists()]
    df = pd.concat((pd.read_parquet(f) for f in files), ignore_index=True)
    # un reach puede aparecer en dos granules del mismo pase (borde de continente)
    df = df.sort_values(["reach_id", "datetime", "counter"])
    df = df.drop_duplicates(["reach_id", "datetime"], keep="last").reset_index(drop=True)
    return df


def quality_mask(df: pd.DataFrame) -> pd.Series:
    """Filtro de calidad sugerido (ajustable). True = observación usable."""
    return (
        (df["reach_q"] <= 1)            # 0 = good, 1 = suspect; 2 = degraded, 3 = bad
        & (df["dark_frac"] <= 0.5)
        & (df["xovr_cal_q"] <= 1)       # 2 = sin corrección de crossover
        & (df["ice_clim_f"] == 0)
    )


def write_csvs(df: pd.DataFrame, out_dir: Path) -> None:
    out_dir.mkdir(parents=True, exist_ok=True)
    df = df.assign(good=quality_mask(df).astype(int))
    cols = ["datetime", "wse", "wse_u", "reach_q", "dark_frac", "xovr_cal_q",
            "ice_clim_f", "partial_f", "cycle", "pass", "crid", "good"]
    for rid, g in df.groupby("reach_id", sort=False):
        g[cols].rename(columns={"datetime": "Datetime", "wse": "Water Level (m)"}) \
               .to_csv(out_dir / f"{rid}.csv", index=False, date_format="%Y-%m-%dT%H:%M:%S")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--workers", type=int, default=4)
    ap.add_argument("--only-consolidate", action="store_true")
    ap.add_argument("--write-csv", action="store_true")
    ap.add_argument("--quarantine-bad", action="store_true",
                    help="Mueve los zips dañados a _bad_zips para volver a descargarlos")
    ap.add_argument("--zip-root", default=str(ZIP_ROOT))
    ap.add_argument("--cache-dir", default=str(CACHE_DIR))
    ap.add_argument("--out-parquet", default=str(OUT_PARQ))
    ap.add_argument("--out-csvdir", default=str(OUT_CSVDIR))
    a = ap.parse_args()

    Path(a.cache_dir).mkdir(parents=True, exist_ok=True)
    inv = inventory(Path(a.zip_root))
    print(f"Zips encontrados: {len(inv):,} | granules únicos: {inv['granule'].nunique():,} "
          f"| duplicados descartados: {(~inv['selected']).sum():,}", flush=True)
    inv.to_csv(Path(a.cache_dir).parent / "swot_zip_inventory.csv", index=False)

    if not a.only_consolidate:
        bad = build_cache(inv, Path(a.cache_dir), a.workers)
        if bad and a.quarantine_bad:
            quarantine(bad, Path(a.zip_root))

    df = consolidate(inv, Path(a.cache_dir))
    df.to_parquet(a.out_parquet, index=False)
    print(f"Observaciones: {len(df):,} | reaches: {df['reach_id'].nunique():,} | "
          f"{df['datetime'].min()} -> {df['datetime'].max()}", flush=True)
    if a.write_csv:
        write_csvs(df, Path(a.out_csvdir))
        print(f"CSVs escritos en {a.out_csvdir}", flush=True)


if __name__ == "__main__":
    main()
