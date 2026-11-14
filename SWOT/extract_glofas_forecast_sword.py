#!/usr/bin/env python
# -*- coding: utf-8 -*-
"""
extract_glofas_forecast_sword.py
================================
Extrae los pronosticos por ensamble de GloFAS (F:\\GloFAS_Forecast\\AAAAMMDD\\dis_EE_AAAAMMDD00.nc,
EE = 00..50) en los pixeles GloFAS de las redes SWORD v17b y v16 (columnas Lat_GloFAS / Lon_GloFAS
de SWORD_v17b_GloFAS_match.csv y SWORD_v16_GloFAS_match.csv, flag == OK).

Por que es mas eficiente que el script original
-----------------------------------------------
El original abre los 51 archivos de un dia UNA VEZ POR PUNTO (puntos x 51 aperturas y
descompresiones del mismo archivo de ~665 MB). Aqui cada archivo se lee una sola vez, por bloques de
pasos de tiempo, y de cada bloque se sacan todos los puntos con indexado de numpy. Los 51 ensambles
de un dia se leen en paralelo (--workers).

Salida
------
--format netcdf (recomendado, por defecto):
    <out>/GloFAS_forecast_AAAAMMDD.nc, un archivo por fecha de pronostico con
      discharge(ensemble=51, time, point)  float32, comprimido (zlib + shuffle)
      lat(point), lon(point), name(point) = "lat_lon" con 3 decimales (mismo nombre que los CSV)
    ~150 000 puntos x 51 ensambles x 30 dias caben en unos cientos de MB por fecha, frente a
    ~34 GB por fecha de los archivos originales. La funcion read_point() (abajo) devuelve un
    DataFrame con el mismo formato que el script original (datetime x ensemble_01..ensemble_51).
--format csv:
    <out>/AAAA-MM-DD/<lat>_<lon>.csv, igual que el script original (datetime, ensemble_01..51).
    Ojo: son ~150 000 archivos por fecha (~10 millones para 65 fechas).
--format both: las dos cosas.

Convenciones que se mantienen del script original
-------------------------------------------------
  - pixel mas cercano a (lat, lon)
  - ensemble_01 = archivo dis_00, ..., ensemble_51 = dis_50
  - valores negativos -> 0
  - en CSV, la fecha como YYYY-MM-DD (la fecha de la coordenada de tiempo del archivo, sin cambios)

Seguridad para borrar los originales
------------------------------------
Despues de escribir cada fecha se verifica: se vuelven a leer directamente 2 ensambles (el primero
y uno al azar) en --verify_points puntos al azar y se comparan con lo escrito. Solo si coincide se
marca la fecha como verificada (atributo verified=1 y fila en _log_forecast.csv). Con
--delete_verified se borran los 51 archivos originales de esa fecha SOLO despues de verificarla.

Uso
---
  python extract_glofas_forecast_sword.py                     (todas las fechas, rutas por defecto)
  python extract_glofas_forecast_sword.py --dates 20260901-20260930 --workers 6
  python extract_glofas_forecast_sword.py --delete_verified   (borra cada fecha ya verificada)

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

FORECAST_DIR = r"F:\GloFAS_Forecast"
OUT_DIR = r"E:\SWOT_Forecast\GloFAS"
POINTS = [r"F:\GEOGloWS\SWOT_Intersection\SWORD_v17b_GloFAS_match.csv",
          r"F:\GEOGloWS\SWOT_Intersection\SWORD_v16_GloFAS_match.csv"]
N_ENS = 51

VAR_NAMES = ("dis", "dis24", "avg_dis")
TIME_NAMES = ("time", "valid_time", "step")
LAT_NAMES = ("lat", "latitude")
LON_NAMES = ("lon", "longitude")


# ====== utilidades ======
def latlon_to_name(lat, lon):
    return f"{lat:.3f}_{lon:.3f}".replace("+", "")


def nearest_index(grid, x):
    asc = grid[-1] > grid[0]
    g = grid if asc else grid[::-1]
    i = np.clip(np.searchsorted(g, x), 1, len(g) - 1)
    i = np.where(np.abs(g[i - 1] - x) <= np.abs(g[i] - x), i - 1, i)
    return i if asc else len(grid) - 1 - i


def pick(nc, names, what, path):
    for n in names:
        if n in nc.variables:
            return n
    raise KeyError(f"{path}: no encontre {what} ({names}); variables: {list(nc.variables)}")


def layout(nc, path):
    la, lo = pick(nc, LAT_NAMES, "latitud", path), pick(nc, LON_NAMES, "longitud", path)
    var = next((n for n in VAR_NAMES if n in nc.variables), None)
    if var is None:
        var = next((n for n, v in nc.variables.items() if v.ndim >= 3 and la in v.dimensions
                    and lo in v.dimensions), None)
    if var is None:
        raise KeyError(f"{path}: no encontre la variable de caudal; variables: {list(nc.variables)}")
    v = nc.variables[var]
    tn = next((d for d in v.dimensions if d in TIME_NAMES), None)
    if tn is None:
        raise KeyError(f"{path}: {var} no tiene dimension de tiempo; dims = {v.dimensions}")
    tv = nc.variables[tn]
    times = netCDF4.num2date(tv[:], tv.units, getattr(tv, "calendar", "standard"),
                             only_use_cftime_datetimes=False, only_use_python_datetimes=True)
    return dict(var=var, tn=tn, la=la, lo=lo, dims=v.dimensions, chunk=v.chunking(),
                times=pd.DatetimeIndex(times).values.astype("datetime64[s]"),
                lat=np.asarray(nc.variables[la][:], "float64"),
                lon=np.asarray(nc.variables[lo][:], "float64"))


def read_points(path, plat, plon, block_mb=600, t_index=None):
    """Lee un archivo de un ensamble y devuelve (times, valores[T, n_puntos]) en los puntos."""
    with netCDF4.Dataset(path) as nc:
        L = layout(nc, path)
        v = nc.variables[L["var"]]
        lon = ((plon + 180) % 360) - 180 if L["lon"].min() < 0 else plon % 360
        r, c = nearest_index(L["lat"], plat), nearest_index(L["lon"], lon)
        if max(np.abs(L["lat"][r] - plat).max(), np.abs(L["lon"][c] - lon).max()) > 0.026:
            raise ValueError(f"{path}: hay puntos fuera de la grilla del archivo")
        dims = list(L["dims"])
        ti, ia, io = dims.index(L["tn"]), dims.index(L["la"]), dims.index(L["lo"])
        nt = len(L["times"]) if t_index is None else len(t_index)
        tsel = np.arange(len(L["times"])) if t_index is None else np.asarray(t_index)
        ct = int(L["chunk"][ti]) if isinstance(L["chunk"], (list, tuple)) else 1
        grid_mb = len(L["lat"]) * len(L["lon"]) * 8 / 1e6
        nb = max(ct, (max(1, int(block_mb // grid_mb)) // ct) * ct)
        out = np.empty((nt, len(r)), "float32")
        for a in range(0, nt, nb):
            tt = tsel[a:a + nb]
            sl = [0] * v.ndim                          # dimensiones extra de tamano 1 -> 0
            sl[ti] = slice(int(tt[0]), int(tt[-1]) + 1)
            sl[ia], sl[io] = slice(None), slice(None)
            blk = v[tuple(sl)]
            blk = np.ma.filled(blk.astype("float32"), np.nan) if np.ma.isMaskedArray(blk) \
                else np.asarray(blk, "float32")
            kept = [d for i, d in enumerate(dims) if i in (ti, ia, io)]   # orden de dims que quedan
            blk = np.transpose(blk, (kept.index(L["tn"]), kept.index(L["la"]), kept.index(L["lo"])))
            blk = blk[tt - tt[0]]
            out[a:a + len(tt)] = blk[:, r, c]
        out[out < 0] = 0
        return L["times"][tsel], out


def _job(args):
    e, path, plat, plon, block_mb = args
    t0 = time.time()
    times, vals = read_points(path, plat, plon, block_mb)
    return e, times, vals, time.time() - t0


# ====== lectura de la salida (para usar despues) ======
def read_point(nc_file, lat, lon):
    """Devuelve el pronostico de un punto como en el script original:
    DataFrame index=datetime (fecha), columnas ensemble_01..ensemble_51."""
    with netCDF4.Dataset(nc_file) as nc:
        names = nc.variables["name"][:]
        k = int(np.flatnonzero(names == latlon_to_name(lat, lon))[0])
        q = nc.variables["discharge"][:, :, k]
        t = nc.variables["time"]
        dt = netCDF4.num2date(t[:], t.units, only_use_cftime_datetimes=False,
                              only_use_python_datetimes=True)
    df = pd.DataFrame(np.ma.filled(q, np.nan).T, index=pd.to_datetime(dt).normalize(),
                      columns=[f"ensemble_{i + 1:02d}" for i in range(q.shape[0])])
    df.index.name = "datetime"
    return df


# ====== escritura ======
def write_netcdf(path, date, times, Q, names, plat, plon, ens_ids, src_dir):
    tmp = path + ".part"
    with netCDF4.Dataset(tmp, "w", format="NETCDF4") as nc:
        nc.title = "GloFAS ensemble forecast at SWORD v17b/v16 GloFAS pixels"
        nc.forecast_date = date
        nc.source = src_dir
        nc.ensemble_note = "ensemble k (1..51) = archivo dis_{k-1:02d}"
        nc.negative_values = "set to 0"
        nc.verified = 0
        ne, nt, npnt = Q.shape
        nc.createDimension("ensemble", ne)
        nc.createDimension("time", nt)
        nc.createDimension("point", npnt)
        ve = nc.createVariable("ensemble", "i2", ("ensemble",))
        ve[:] = np.asarray(ens_ids) + 1
        vt = nc.createVariable("time", "i8", ("time",))
        vt.units = "seconds since 1970-01-01 00:00:00"
        vt.calendar = "standard"
        vt[:] = times.astype("datetime64[s]").astype("int64")
        for nm, arr in (("lat", plat), ("lon", plon)):
            x = nc.createVariable(nm, "f8", ("point",))
            x[:] = arr
        vn = nc.createVariable("name", str, ("point",))
        vn[:] = names.astype(object)
        q = nc.createVariable("discharge", "f4", ("ensemble", "time", "point"), zlib=True,
                              complevel=4, shuffle=True, chunksizes=(ne, nt, min(1024, npnt)),
                              fill_value=np.float32(np.nan))
        q.units = "m3 s-1"
        q[:] = Q
    os.replace(tmp, path)


def write_csvs(folder, times, Q, names):
    os.makedirs(folder, exist_ok=True)
    idx = pd.to_datetime(times).strftime("%Y-%m-%d")
    cols = [f"ensemble_{i + 1:02d}" for i in range(Q.shape[0])]
    for k, nm in enumerate(names):
        df = pd.DataFrame(Q[:, :, k].T, index=idx, columns=cols)
        df.index.name = "datetime"
        df.to_csv(os.path.join(folder, f"{nm}.csv"))


def verify(nc_path, files, plat, plon, n_points, rng):
    """Relee 2 ensambles directamente del original y los compara con lo escrito."""
    with netCDF4.Dataset(nc_path) as nc:
        Q = nc.variables["discharge"]
        k = np.sort(rng.choice(len(plat), size=min(n_points, len(plat)), replace=False))
        ens = sorted({0, int(rng.integers(0, len(files)))})
        for e in ens:
            _, ref = read_points(files[e], plat[k], plon[k])
            got = np.ma.filled(Q[e, :, :][:, k], np.nan)
            same = np.allclose(ref, got, rtol=0, atol=1e-6, equal_nan=True)
            if not same:
                return False, f"ensamble {e:02d}: max dif {np.nanmax(np.abs(ref - got)):.4g}"
    return True, f"{len(k)} puntos x ensambles {[f'{e:02d}' for e in ens]}"


# ====== main ======
def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--forecast_dir", default=FORECAST_DIR)
    ap.add_argument("--points", nargs="+", default=POINTS,
                    help="CSV con Lat_GloFAS, Lon_GloFAS (si tienen 'flag' se usa flag == OK)")
    ap.add_argument("--out", default=OUT_DIR)
    ap.add_argument("--dates", default=None, help="AAAAMMDD, lista separada por comas o rango AAAAMMDD-AAAAMMDD")
    ap.add_argument("--workers", type=int, default=6)
    ap.add_argument("--block_mb", type=float, default=600, help="memoria por bloque de lectura y proceso")
    ap.add_argument("--format", default="netcdf", choices=["netcdf", "csv", "both"])
    ap.add_argument("--n_ens", type=int, default=N_ENS)
    ap.add_argument("--allow_incomplete", action="store_true", help="procesar fechas con menos de n_ens archivos")
    ap.add_argument("--verify_points", type=int, default=50)
    ap.add_argument("--delete_verified", action="store_true",
                    help="borrar los archivos originales de cada fecha despues de verificarla")
    ap.add_argument("--overwrite", action="store_true")
    a = ap.parse_args()

    T0 = time.time()
    os.makedirs(a.out, exist_ok=True)
    log_path = os.path.join(a.out, "_log_forecast.csv")

    # ---- puntos (union de las redes, un pixel una sola vez)
    pts = []
    for p in a.points:
        x = pd.read_csv(p)
        if "flag" in x.columns:
            x = x[x["flag"].eq("OK")]
        x = x[["Lat_GloFAS", "Lon_GloFAS"]].dropna()
        print(f"{os.path.basename(p)}: {len(x):,} tramos")
        pts.append(x)
    pts = pd.concat(pts, ignore_index=True)
    pts["name"] = [latlon_to_name(la, lo) for la, lo in zip(pts.Lat_GloFAS, pts.Lon_GloFAS)]
    pts = pts.drop_duplicates("name").sort_values("name").reset_index(drop=True)
    plat = pts.Lat_GloFAS.to_numpy("float64")
    plon = pts.Lon_GloFAS.to_numpy("float64")
    names = pts.name.to_numpy()
    print(f"-> {len(pts):,} pixeles unicos\n")

    # ---- fechas
    dates = sorted(d for d in os.listdir(a.forecast_dir)
                   if re.fullmatch(r"\d{8}", d) and os.path.isdir(os.path.join(a.forecast_dir, d)))
    if a.dates:
        if "-" in a.dates:
            d0, d1 = a.dates.split("-")
            dates = [d for d in dates if d0 <= d <= d1]
        else:
            keep = set(a.dates.split(","))
            dates = [d for d in dates if d in keep]
    print(f"{len(dates)} fechas: {dates[0] if dates else '-'} ... {dates[-1] if dates else '-'}")

    rng = np.random.default_rng(0)
    for date in dates:
        src = os.path.join(a.forecast_dir, date)
        nc_out = os.path.join(a.out, f"GloFAS_forecast_{date}.nc")
        csv_dir = os.path.join(a.out, f"{date[:4]}-{date[4:6]}-{date[6:]}")
        files = {}
        for f in glob.glob(os.path.join(src, f"dis_*_{date}00.nc")):
            m = re.fullmatch(rf"dis_(\d{{2}})_{date}00\.nc", os.path.basename(f))
            if m:
                files[int(m.group(1))] = f
        ens_ids = sorted(files)
        if len(ens_ids) < a.n_ens and not a.allow_incomplete:
            print(f"\n{date}: solo {len(ens_ids)} de {a.n_ens} ensambles -> se omite (--allow_incomplete para procesarla)")
            continue
        done_nc = os.path.exists(nc_out) and a.format in ("netcdf", "both")
        if done_nc and not a.overwrite:
            with netCDF4.Dataset(nc_out) as nc:
                ok = int(getattr(nc, "verified", 0)) == 1
            print(f"\n{date}: ya existe ({'verificada' if ok else 'sin verificar'})", end="")
            if ok and a.delete_verified and ens_ids:
                for f in files.values():
                    os.remove(f)
                try:
                    os.rmdir(src)
                except OSError:
                    pass
                print(" -> originales borrados", end="")
            print()
            continue

        print(f"\n{date}: {len(ens_ids)} ensambles ({a.workers} procesos)")
        t0 = time.time()
        Q, times = None, None
        jobs = [(i, files[e], plat, plon, a.block_mb / a.workers) for i, e in enumerate(ens_ids)]
        with Pool(a.workers) as pool:
            for n, (i, t, vals, dt) in enumerate(pool.imap_unordered(_job, jobs), 1):
                if Q is None:
                    times = t
                    Q = np.full((len(ens_ids), len(t), len(names)), np.nan, "float32")
                if len(t) != len(times) or (t != times).any():
                    raise ValueError(f"{date}: el ensamble {ens_ids[i]:02d} tiene otros tiempos")
                Q[i] = vals
                if n % 10 == 0 or n == len(jobs):
                    print(f"  {n}/{len(jobs)} ensambles  [{(time.time() - t0) / 60:.1f} min]", flush=True)
        print(f"  tiempos: {str(times[0])[:10]} -> {str(times[-1])[:10]} ({len(times)} pasos)")

        if a.format in ("netcdf", "both"):
            write_netcdf(nc_out, date, times, Q, names, plat, plon, ens_ids, src)
            ok, msg = verify(nc_out, [files[e] for e in ens_ids], plat, plon, a.verify_points, rng)
            print(f"  verificacion: {'OK' if ok else 'FALLO'} ({msg})")
            if ok:
                with netCDF4.Dataset(nc_out, "a") as nc:
                    nc.verified = 1
            size = os.path.getsize(nc_out) / 1e9
        else:
            ok, size = True, 0.0
        if a.format in ("csv", "both"):
            write_csvs(csv_dir, times, Q, names)
            print(f"  CSV -> {csv_dir}")

        deleted = False
        if ok and a.delete_verified and a.format in ("netcdf", "both"):
            for f in files.values():
                os.remove(f)
            try:
                os.rmdir(src)
            except OSError:
                pass
            deleted = True
            print(f"  originales de {date} borrados")
        row = pd.DataFrame([dict(date=date, n_ens=len(ens_ids), n_time=len(times),
                                 t0=str(times[0])[:10], t1=str(times[-1])[:10], n_points=len(names),
                                 verified=ok, deleted=deleted, size_gb=round(size, 3),
                                 minutes=round((time.time() - t0) / 60, 1))])
        row.to_csv(log_path, mode="a", header=not os.path.exists(log_path), index=False)
        if not ok:
            print(f"  ** {date} NO paso la verificacion: revisa antes de borrar nada")
    print(f"\nListo. Tiempo total: {(time.time() - T0) / 60:.1f} min")


if __name__ == "__main__":
    main()
