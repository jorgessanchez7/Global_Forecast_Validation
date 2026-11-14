#!/usr/bin/env python
# -*- coding: utf-8 -*-
"""
extract_glofas_retrospective_sword.py
=====================================
Extrae las series del historico de GloFAS (dis24 o avg_dis, un NetCDF por ano en
F:\\GloFAS_Retrospective) en los puntos Lat_GloFAS / Lon_GloFAS de una o varias
tablas (p. ej. SWORD_v17b_GloFAS_match.csv y SWORD_v16_GloFAS_match.csv).

Mantiene las convenciones del script original de extraccion:
  - un CSV por punto, nombre  f"{lat:.3f}_{lon:.3f}.csv"  (p. ej. 2.875_-72.125.csv)
  - columnas  Datetime, Streamflow (m3/s)   con float_format "%.6f"
  - fechas YYYY-MM-DD (promedio si hubiera varias horas en un dia),
    negativos -> 0, orden por fecha, sin fechas duplicadas (se queda la ultima)
  - pixel mas cercano a (lat, lon), con longitud normalizada a [-180, 180]

Lo que cambia es la LECTURA:
  - el original abre cada NetCDF una vez por punto (puntos x anos aperturas y
    descompresiones del mismo bloque). Aqui cada ano se lee una sola vez por
    bloques de dias y se sacan todos los puntos a la vez con indexado de numpy;
    los anos se procesan en paralelo.
  - solo se leen archivos AAAA.nc. 2025a.nc y 2025b.nc (descargas viejas e
    incompletas) se ignoran: con el original, al ordenar por nombre, quedaban
    despues de 2025.nc y sus valores reemplazaban a los del archivo completo.
  - puntos repetidos (varios tramos en el mismo pixel) se extraen una sola vez.
  - si el CSV de un punto ya existe se salta (--overwrite para rehacerlo), asi
    que v16 se puede correr despues de v17b y solo extrae los puntos nuevos.

Fases
-----
1. Por ano -> <tmp>/<ano>.npy (puntos x dias) + <ano>_dates.npy  (reanudable)
2. Un CSV por punto en <out>.
3. Verificacion: para 30 puntos al azar y 3 fechas por ano compara el CSV contra
   una lectura directa del NetCDF. Si todo coincide se borran los temporales.

Uso
---
  python extract_glofas_retrospective_sword.py ^
      --points F:/GEOGloWS/SWOT_Intersection/SWORD_v17b_GloFAS_match.csv ^
               F:/GEOGloWS/SWOT_Intersection/SWORD_v16_GloFAS_match.csv

  (los demas argumentos tienen por defecto las rutas de abajo)

Requiere: numpy, pandas, netCDF4
"""
import argparse
import glob
import os
import re
import time
from multiprocessing import Pool

import numpy as np
import pandas as pd
import netCDF4

NC_DIR = r"F:\GloFAS_Retrospective"
OUT_DIR = r"F:\GEOGloWS\01_Simulated_Values\glofas"
TMP_DIR = r"F:\GloFAS_Retrospective\_tmp_extract"

# el nombre de la variable cambio en el CDS: descargas viejas traen "dis24",
# las nuevas (p. ej. 2025.nc re-descargado) traen "avg_dis". Es el mismo caudal.
VAR_NAMES = ("dis24", "avg_dis")
TIME_NAMES = ("valid_time", "time")
LAT_NAME = "latitude"
LON_NAME = "longitude"
COL_NAME = "Streamflow (m3/s)"


# ====== UTILIDADES ======
def latlon_to_filename(lat, lon):
    """Nombre de archivo lat_lon con 3 decimales (igual que el script original)."""
    return f"{lat:.3f}_{lon:.3f}.csv".replace("+", "")


def list_nc_files(nc_dir):
    files = sorted(f for f in glob.glob(os.path.join(nc_dir, "*.nc"))
                   if re.fullmatch(r"\d{4}\.nc", os.path.basename(f)))
    if not files:
        raise FileNotFoundError(f"No se encontraron AAAA.nc en {nc_dir}")
    return files


def read_layout(path):
    with netCDF4.Dataset(path) as nc:
        tn = next((n for n in TIME_NAMES if n in nc.variables), None)
        var = next((n for n in VAR_NAMES if n in nc.variables), None)
        if var is None:   # cualquier variable (tiempo, lat, lon)
            var = next((n for n, x in nc.variables.items() if x.ndim >= 3 and tn in x.dimensions
                        and LAT_NAME in x.dimensions and LON_NAME in x.dimensions), None)
        if tn is None or var is None:
            raise KeyError(f"{path}: no encontre el caudal ni el tiempo. Variables: {list(nc.variables)}")
        tv = nc.variables[tn]
        dates = netCDF4.num2date(tv[:], tv.units, getattr(tv, "calendar", "standard"),
                                 only_use_cftime_datetimes=False, only_use_python_datetimes=True)
        v = nc.variables[var]
        return dict(var=var, units=getattr(v, "units", "?"), tn=tn, dims=v.dimensions, chunk=v.chunking(),
                    dates=pd.DatetimeIndex(dates).normalize(),
                    lat=np.asarray(nc.variables[LAT_NAME][:], "float64"),
                    lon=np.asarray(nc.variables[LON_NAME][:], "float64"))


def nearest_index(grid, x):
    """Indice del valor de la grilla mas cercano a cada x (como sel(method='nearest'))."""
    asc = grid[-1] > grid[0]
    g = grid if asc else grid[::-1]
    i = np.clip(np.searchsorted(g, x), 1, len(g) - 1)
    i = np.where(np.abs(g[i - 1] - x) <= np.abs(g[i] - x), i - 1, i)
    return i if asc else len(grid) - 1 - i


# ====== FASE 1: un ano completo, todos los puntos ======
def extract_year(job):
    path, plat, plon, tmp, block_mb = job
    year = os.path.basename(path)[:4]
    f_val, f_dat = os.path.join(tmp, f"{year}.npy"), os.path.join(tmp, f"{year}_dates.npy")
    if os.path.exists(f_val) and os.path.exists(f_dat):
        # solo se reutiliza si corresponde a esta misma lista de puntos
        if np.load(f_val, mmap_mode="r").shape[0] == len(plat):
            return year, "ya existia", 0.0
        os.remove(f_val)
    t0 = time.time()
    lay = read_layout(path)
    nt, nlat, nlon = len(lay["dates"]), len(lay["lat"]), len(lay["lon"])
    # indices calculados con la grilla de ESTE archivo (no se asume que todos los
    # anos tengan la misma grilla, orden de latitudes o rango de longitudes)
    lon = ((plon + 180) % 360) - 180 if lay["lon"].min() < 0 else plon % 360
    rows = nearest_index(lay["lat"], plat)
    cols = nearest_index(lay["lon"], lon)
    dlat = np.abs(lay["lat"][rows] - plat).max()
    dlon = np.abs(lay["lon"][cols] - lon).max()
    grid = (f"grilla {nlat}x{nlon}, lat {lay['lat'][0]:.3f}..{lay['lat'][-1]:.3f}, "
            f"lon {lay['lon'][0]:.3f}..{lay['lon'][-1]:.3f}")
    if max(dlat, dlon) > 0.026:
        raise ValueError(f"{path}: puntos fuera de la grilla ({grid}; desfase max {max(dlat, dlon):.3f} deg)")
    ti = lay["dims"].index(lay["tn"])
    lat_first = lay["dims"].index(LAT_NAME) < lay["dims"].index(LON_NAME)
    ct = int(lay["chunk"][ti]) if isinstance(lay["chunk"], (list, tuple)) else 1
    nb = max(1, int(block_mb // (nlat * nlon * 8 / 1e6)))
    nb = max(ct, (nb // ct) * ct)
    out = np.full((nt, len(rows)), np.nan, dtype="float32")
    with netCDF4.Dataset(path) as nc:
        v = nc.variables[lay["var"]]
        for a in range(0, nt, nb):
            b = min(nt, a + nb)
            sl = [0] * v.ndim                      # dimensiones extra de tamano 1 -> 0
            sl[ti] = slice(a, b)
            sl[-2], sl[-1] = slice(None), slice(None)
            blk = v[tuple(sl)]
            blk = np.ma.filled(blk.astype("float32"), np.nan) if np.ma.isMaskedArray(blk) \
                else np.asarray(blk, "float32")
            blk = blk.reshape(b - a, nlat, nlon) if lat_first else \
                blk.reshape(b - a, nlon, nlat).transpose(0, 2, 1)
            out[a:b] = blk[:, rows, cols]
    # varias horas en un mismo dia -> promedio (como el groupby del original)
    d = lay["dates"].values.astype("datetime64[D]")
    ud, inv = np.unique(d, return_inverse=True)
    if len(ud) < len(d):
        s = np.zeros((len(ud), out.shape[1]), "float64")
        n = np.zeros((len(ud), out.shape[1]), "float64")
        ok = np.isfinite(out)
        np.add.at(s, inv, np.where(ok, out, 0))
        np.add.at(n, inv, ok)
        out = np.where(n > 0, s / np.maximum(n, 1), np.nan).astype("float32")
        d = ud
    np.save(f_val + ".part.npy", np.ascontiguousarray(out.T))   # puntos x dias
    np.save(f_dat, d)
    os.replace(f_val + ".part.npy", f_val)
    return year, f"{lay['var']} [{lay['units']}], {nt} pasos, {d[0]} -> {d[-1]}, {grid}", time.time() - t0


# ====== FASE 2: un CSV por punto ======
def write_block(job):
    tmp, years, p0, p1, names, out_dir = job
    vals = np.concatenate([np.load(os.path.join(tmp, f"{y}.npy"), mmap_mode="r")[p0:p1] for y in years], axis=1)
    sel = np.load(os.path.join(tmp, "_sel.npy"))       # ultima aparicion de cada fecha
    dstr = np.datetime_as_string(np.load(os.path.join(tmp, "_dates.npy")), unit="D")
    vals = vals[:, sel]
    vals[vals < 0] = 0
    for k, name in enumerate(names[p0:p1]):
        x = vals[k]
        with open(os.path.join(out_dir, name), "w", newline="\n") as fh:
            fh.write(f"Datetime,{COL_NAME}\n")
            fh.write("\n".join(f"{d},{v:.6f}" if np.isfinite(v) else f"{d}," for d, v in zip(dstr, x)))
            fh.write("\n")
    return p1 - p0


# ====== VERIFICACION ======
N_CHECK = 30


def verify(nc_files, names, plat, plon, out_dir, repeated):
    """Compara, para puntos al azar y 3 fechas por archivo (primera, del medio y ultima),
    el valor escrito en el CSV contra el valor leido directamente del NetCDF."""
    rng = np.random.default_rng(0)
    k = rng.choice(len(names), size=min(N_CHECK, len(names)), replace=False)
    csv = {i: pd.read_csv(os.path.join(out_dir, names[i]), index_col=0).iloc[:, 0] for i in k}
    rep = {str(x) for x in repeated}
    n_cmp, bad = 0, []
    t0 = time.time()
    print(f"\nVerificacion: {len(k)} puntos al azar x 3 fechas x {len(nc_files)} archivos")
    for f in nc_files:
        lay = read_layout(f)
        lon = ((plon[k] + 180) % 360) - 180 if lay["lon"].min() < 0 else plon[k] % 360
        r = nearest_index(lay["lat"], plat[k])
        c = nearest_index(lay["lon"], lon)
        lat_first = lay["dims"].index(LAT_NAME) < lay["dims"].index(LON_NAME)
        ti = lay["dims"].index(lay["tn"])
        nt = len(lay["dates"])
        with netCDF4.Dataset(f) as nc:
            v = nc.variables[lay["var"]]
            for t in sorted({0, nt // 2, nt - 1}):
                day = str(lay["dates"][t].date())
                if day in rep:          # fecha repetida entre archivos: el CSV tiene la del ultimo
                    continue
                sl = [0] * v.ndim
                sl[ti] = t
                sl[-2], sl[-1] = slice(None), slice(None)
                g = v[tuple(sl)]
                g = np.ma.filled(g.astype("float32"), np.nan) if np.ma.isMaskedArray(g) else np.asarray(g, "float32")
                g = g if lat_first else g.T
                for kk, i in enumerate(k):
                    ref = float(g[r[kk], c[kk]])
                    ref = 0.0 if ref < 0 else ref
                    got = csv[i].get(day, np.nan)
                    n_cmp += 1
                    if np.isnan(ref) and np.isnan(got):
                        continue
                    if not (abs(got - ref) <= 1e-5 + 1e-6 * abs(ref)):
                        bad.append((names[i], day, ref, got))
    print(f"  {n_cmp:,} comparaciones, {len(bad)} diferencias ({time.time()-t0:.0f}s)")
    for b in bad[:15]:
        print(f"    {b[0]}  {b[1]}  NetCDF={b[2]:.6f}  CSV={b[3]:.6f}")
    return not bad


# ====== MAIN ======
def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--points", required=True, nargs="+",
                    help="uno o varios CSV con Lat_GloFAS, Lon_GloFAS (si tienen 'flag' se usa flag == OK)")
    ap.add_argument("--nc_dir", default=NC_DIR)
    ap.add_argument("--out", default=OUT_DIR)
    ap.add_argument("--tmp", default=TMP_DIR)
    ap.add_argument("--workers", type=int, default=4)
    ap.add_argument("--block_mb", type=float, default=1500, help="memoria total para bloques de lectura")
    ap.add_argument("--overwrite", action="store_true")
    ap.add_argument("--no_check", action="store_true", help="omitir la verificacion final")
    ap.add_argument("--check_points", type=int, default=30, help="puntos al azar para la verificacion")
    a = ap.parse_args()
    global N_CHECK
    N_CHECK = a.check_points

    T0 = time.time()
    os.makedirs(a.out, exist_ok=True)
    os.makedirs(a.tmp, exist_ok=True)

    nc_files = list_nc_files(a.nc_dir)
    years = [os.path.basename(f)[:4] for f in nc_files]
    print(f"{len(nc_files)} archivos: {years[0]} ... {years[-1]}")
    lay = read_layout(nc_files[0])

    # ---- puntos
    pts = []
    for p in a.points:
        x = pd.read_csv(p)
        if not {"Lat_GloFAS", "Lon_GloFAS"}.issubset(x.columns):
            raise ValueError(f"{p} debe contener columnas 'Lat_GloFAS' y 'Lon_GloFAS'.")
        if "flag" in x.columns:
            x = x[x["flag"].eq("OK")]
        x = x[["Lat_GloFAS", "Lon_GloFAS"]].dropna()
        print(f"  {os.path.basename(p)}: {len(x):,} filas")
        pts.append(x)
    pts = pd.concat(pts, ignore_index=True)
    pts["file"] = [latlon_to_filename(la, lo) for la, lo in zip(pts["Lat_GloFAS"], pts["Lon_GloFAS"])]
    pts = pts.drop_duplicates("file").reset_index(drop=True)
    n_all = len(pts)
    if not a.overwrite:
        done = set(os.listdir(a.out))
        pts = pts[~pts["file"].isin(done)].reset_index(drop=True)
    print(f"  {n_all:,} puntos unicos; {n_all - len(pts):,} ya tienen CSV -> se extraen {len(pts):,}")
    if pts.empty:
        print("Nada que extraer.")
        return

    plat = pts["Lat_GloFAS"].to_numpy("float64")
    plon = pts["Lon_GloFAS"].to_numpy("float64")
    names = pts["file"].to_numpy()

    # temporales de otra lista de puntos -> se borran
    sig = os.path.join(a.tmp, "_files.npy")
    stale = [n for n in os.listdir(a.tmp) if n.endswith(".npy") and n != "_files.npy"]
    if stale and (not os.path.exists(sig) or
                  not np.array_equal(np.load(sig, allow_pickle=True), names)):
        print(f"  ({len(stale)} temporales de otra corrida u otra lista de puntos; se borran)")
        for n in os.listdir(a.tmp):
            if n.endswith(".npy"):
                os.remove(os.path.join(a.tmp, n))
    np.save(sig, names)

    # ---- fase 1
    print(f"\nFase 1: lectura por ano ({a.workers} procesos)")
    jobs = [(f, plat, plon, a.tmp, a.block_mb / a.workers) for f in nc_files]
    t1 = time.time()
    with Pool(a.workers) as pool:
        for y, msg, dt in pool.imap_unordered(extract_year, jobs):
            print(f"  {y}: {msg} ({dt:.0f}s)  [{(time.time()-t1)/60:.1f} min]", flush=True)

    # fechas: orden y sin duplicados entre archivos (se queda la ultima, como el original)
    d = np.concatenate([np.load(os.path.join(a.tmp, f"{y}_dates.npy")) for y in years])
    order = np.argsort(d, kind="stable")
    ds = d[order]
    last = np.r_[ds[1:] != ds[:-1], True]
    sel, dates = order[last], ds[last]
    print(f"  serie: {dates[0]} -> {dates[-1]}  ({len(dates):,} dias)")
    # control de continuidad entre anos (fechas repetidas o faltantes)
    rep = np.unique(ds[~last])
    if len(rep):
        print(f"  ** AVISO: {len(rep)} fechas repetidas entre archivos (se queda la ultima): "
              f"{', '.join(str(x) for x in rep[:10])}{' ...' if len(rep) > 10 else ''}")
    gaps = np.setdiff1d(np.arange(dates[0], dates[-1] + np.timedelta64(1, 'D')), dates)
    if len(gaps):
        print(f"  ** AVISO: faltan {len(gaps)} dias: "
              f"{', '.join(str(x) for x in gaps[:10])}{' ...' if len(gaps) > 10 else ''}")
    np.save(os.path.join(a.tmp, "_sel.npy"), sel)
    np.save(os.path.join(a.tmp, "_dates.npy"), dates)

    # ---- fase 2
    print(f"\nFase 2: CSV por punto -> {a.out}")
    bs = max(500, int(a.block_mb * 1e6 / a.workers / (len(d) * 4 * 3)))
    jobs = [(a.tmp, years, p0, min(len(names), p0 + bs), names, a.out) for p0 in range(0, len(names), bs)]
    t2, n = time.time(), 0
    with Pool(a.workers) as pool:
        for k in pool.imap_unordered(write_block, jobs):
            n += k
            print(f"  {n:,} / {len(names):,}  [{(time.time()-t2)/60:.1f} min]", flush=True)

    # ---- verificacion: valores de los CSV contra lectura directa de los NetCDF
    if not a.no_check:
        ok = verify(nc_files, names, plat, plon, a.out, rep)
        if not ok:
            print("\n** La verificacion encontro diferencias: NO uses estos CSV. Los temporales se "
                  f"dejan en {a.tmp} para revisar.")
            return

    for f in os.listdir(a.tmp):
        if f.endswith(".npy"):
            os.remove(os.path.join(a.tmp, f))
    try:
        os.rmdir(a.tmp)
    except OSError:
        pass
    print(f"\nListo. Tiempo total: {(time.time()-T0)/60:.1f} min")


if __name__ == "__main__":
    main()
