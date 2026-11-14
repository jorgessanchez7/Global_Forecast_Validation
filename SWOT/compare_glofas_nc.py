#!/usr/bin/env python
# -*- coding: utf-8 -*-
"""
compare_glofas_nc.py
====================
Compara un archivo NetCDF de referencia de GloFAS (p. ej. el 2025.nc completo)
contra uno o varios archivos descargados antes (p. ej. 2025a.nc y 2025b.nc).

Para cada archivo reporta:
  - variable, dimensiones, rango de fechas, numero de pasos, fechas faltantes/duplicadas
Para cada fecha en comun con la referencia:
  - si la mascara de NaN es igual
  - numero de celdas distintas, diferencia maxima absoluta y relativa
  - si los valores son identicos (bit a bit) o iguales dentro de una tolerancia
Tambien verifica si las fechas de los archivos parciales cubren todo el archivo de referencia.

Lee un dia a la vez (~86 MB por dia a 0.05 deg), asi que no necesita mucha memoria.

Uso
---
  python compare_glofas_nc.py --ref D:/GloFAS_Retrospective/2025.nc \
                              --other D:/GloFAS_Retrospective/2025a.nc D:/GloFAS_Retrospective/2025b.nc \
                              --out D:/GloFAS_Retrospective/comparacion_2025.csv

Requiere: numpy, pandas, xarray, netCDF4 (o h5netcdf)
"""
import argparse
import time

import numpy as np
import pandas as pd
import xarray as xr

TIME_NAMES = ("valid_time", "time", "forecast_reference_time")
LAT_NAMES = ("latitude", "lat", "y")
LON_NAMES = ("longitude", "lon", "x")


def find(ds, names, what):
    for n in names:
        if n in ds.dims or n in ds.coords:
            return n
    raise KeyError(f"No encontre la dimension de {what} (busque {names}); dims = {list(ds.dims)}")


def open_nc(path, var=None):
    ds = xr.open_dataset(path, decode_timedelta=False)
    t = find(ds, TIME_NAMES, "tiempo")
    la = find(ds, LAT_NAMES, "latitud")
    lo = find(ds, LON_NAMES, "longitud")
    if var is None:
        cands = [v for v in ds.data_vars if {t, la, lo} <= set(ds[v].dims)]
        if not cands:
            raise KeyError(f"{path}: no hay variable con dims ({t},{la},{lo}); vars = {list(ds.data_vars)}")
        var = cands[0]
    da = ds[var]
    # quitar dimensiones extra de tamano 1 (p. ej. step / surface)
    for d in list(da.dims):
        if d not in (t, la, lo) and da.sizes[d] == 1:
            da = da.isel({d: 0})
    da = da.transpose(t, la, lo)
    times = pd.DatetimeIndex(da[t].values).normalize()
    return dict(path=path, ds=ds, da=da, var=var, t=t, la=la, lo=lo, times=times)


def describe(f):
    tm = f["times"]
    full = pd.date_range(tm.min(), tm.max(), freq="D")
    missing = full.difference(tm)
    dup = tm[tm.duplicated()]
    print(f"\n{f['path']}")
    print(f"  variable: {f['var']}  dims: {dict(f['da'].sizes)}  dtype: {f['da'].dtype}")
    u = f["da"].attrs.get("units", f["da"].attrs.get("GRIB_units", "?"))
    print(f"  unidades: {u}")
    print(f"  fechas: {tm.min().date()} -> {tm.max().date()}  ({len(tm)} pasos)")
    if len(missing):
        print(f"  ** faltan {len(missing)} dias dentro del rango: "
              f"{', '.join(str(d.date()) for d in missing[:10])}{' ...' if len(missing) > 10 else ''}")
    if len(dup):
        print(f"  ** {len(dup)} fechas duplicadas: {', '.join(str(d.date()) for d in dup[:10])}")


def check_grid(ref, oth):
    for a, b, name in ((ref["la"], oth["la"], "latitud"), (ref["lo"], oth["lo"], "longitud")):
        x = ref["da"][a].values
        y = oth["da"][b].values
        if x.shape != y.shape:
            raise ValueError(f"{oth['path']}: la {name} tiene distinto tamano ({y.shape} vs {x.shape})")
        if np.allclose(x, y, atol=1e-6):
            continue
        if np.allclose(x, y[::-1], atol=1e-6):
            print(f"  (nota: {name} en orden inverso en {oth['path']}; se invierte para comparar)")
            oth["da"] = oth["da"].isel({b: slice(None, None, -1)})
            continue
        raise ValueError(f"{oth['path']}: la grilla de {name} no coincide con la referencia")


def compare_day(a, b, rtol, atol):
    na, nb = np.isnan(a), np.isnan(b)
    mask_eq = bool(np.array_equal(na, nb))
    both = ~na & ~nb
    x, y = a[both].astype("float64"), b[both].astype("float64")
    diff = np.abs(x - y)
    n_diff = int((diff > 0).sum())
    n_tol = int((diff > atol + rtol * np.abs(x)).sum())
    with np.errstate(divide="ignore", invalid="ignore"):
        rel = np.where(np.abs(x) > 1e-6, diff / np.abs(x), 0.0)
    return dict(
        nan_mask_equal=mask_eq,
        n_nan_only_ref=int((na & ~nb).sum()),
        n_nan_only_other=int((~na & nb).sum()),
        n_cells=int(both.sum()),
        n_cells_diff=n_diff,
        n_cells_diff_tol=n_tol,
        max_abs_diff=float(diff.max()) if diff.size else 0.0,
        max_rel_diff=float(rel.max()) if rel.size else 0.0,
        mean_ref=float(np.nanmean(x)) if x.size else np.nan,
        mean_other=float(np.nanmean(y)) if y.size else np.nan,
        identical=mask_eq and n_diff == 0,
    )


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--ref", required=True, help="archivo de referencia (p. ej. 2025.nc nuevo)")
    ap.add_argument("--other", required=True, nargs="+", help="archivos a comparar (2025a.nc 2025b.nc)")
    ap.add_argument("--var", default=None, help="nombre de la variable (default: se detecta, p. ej. dis24)")
    ap.add_argument("--out", default=None, help="CSV con el detalle por dia")
    ap.add_argument("--rtol", type=float, default=1e-5)
    ap.add_argument("--atol", type=float, default=1e-3, help="m3/s")
    ap.add_argument("--max_days", type=int, default=0, help="limitar dias (0 = todos), para prueba rapida")
    a = ap.parse_args()

    T0 = time.time()
    ref = open_nc(a.ref, a.var)
    describe(ref)
    others = [open_nc(p, a.var) for p in a.other]   # cada archivo detecta su variable (dis24 o avg_dis)
    for o in others:
        describe(o)

    # cobertura
    union = pd.DatetimeIndex([])
    for o in others:
        union = union.union(o["times"])
    only_ref = ref["times"].difference(union)
    only_oth = union.difference(ref["times"])
    print("\nCobertura")
    print(f"  fechas en referencia: {len(ref['times'])}; en archivos parciales (union): {len(union)}")
    print(f"  solo en referencia: {len(only_ref)}"
          + (f"  ({only_ref.min().date()} -> {only_ref.max().date()})" if len(only_ref) else ""))
    print(f"  solo en parciales:  {len(only_oth)}"
          + (f"  ({only_oth.min().date()} -> {only_oth.max().date()})" if len(only_oth) else ""))
    if len(others) > 1:
        for i in range(len(others)):
            for j in range(i + 1, len(others)):
                ov = others[i]["times"].intersection(others[j]["times"])
                if len(ov):
                    print(f"  traslape entre {others[i]['path']} y {others[j]['path']}: {len(ov)} dias "
                          f"({ov.min().date()} -> {ov.max().date()})")

    # comparacion dia a dia
    rows = []
    ref_pos = pd.Series(np.arange(len(ref["times"])), index=ref["times"])
    ref_pos = ref_pos[~ref_pos.index.duplicated()]
    for o in others:
        check_grid(ref, o)
        common = o["times"].intersection(ref["times"])
        common = common[~common.duplicated()]
        if a.max_days:
            common = common[: a.max_days]
        print(f"\nComparando {o['path']} con la referencia: {len(common)} dias en comun")
        opos = pd.Series(np.arange(len(o["times"])), index=o["times"])
        opos = opos[~opos.index.duplicated()]
        t1 = time.time()
        for k, d in enumerate(common):
            x = ref["da"].isel({ref["t"]: int(ref_pos[d])}).values
            y = o["da"].isel({o["t"]: int(opos[d])}).values
            r = compare_day(x, y, a.rtol, a.atol)
            r.update(date=d.date(), file=o["path"])
            rows.append(r)
            if (k + 1) % 30 == 0:
                print(f"  {k+1}/{len(common)} dias ({time.time()-t1:.0f}s)")

    if not rows:
        print("\nNo hay fechas en comun para comparar.")
        return
    df = pd.DataFrame(rows)
    cols = ["file", "date", "identical", "nan_mask_equal", "n_cells", "n_cells_diff", "n_cells_diff_tol",
            "max_abs_diff", "max_rel_diff", "n_nan_only_ref", "n_nan_only_other", "mean_ref", "mean_other"]
    df = df[cols]
    if a.out:
        df.to_csv(a.out, index=False)
        print(f"\n  -> {a.out}")

    print("\nResumen por archivo")
    for f, g in df.groupby("file", sort=False):
        nid = int(g.identical.sum())
        ntol = int((g.n_cells_diff_tol.eq(0) & g.nan_mask_equal).sum())
        print(f"  {f}")
        print(f"    dias comparados: {len(g)}")
        print(f"    identicos (bit a bit):            {nid}")
        print(f"    iguales dentro de tolerancia:     {ntol}")
        print(f"    con mascara NaN distinta:         {int((~g.nan_mask_equal).sum())}")
        print(f"    max |diferencia| (m3/s):          {g.max_abs_diff.max():.6g}")
        print(f"    max diferencia relativa:          {g.max_rel_diff.max():.6g}")
        bad = g[~(g.n_cells_diff_tol.eq(0) & g.nan_mask_equal)]
        if len(bad):
            print(f"    dias con diferencias fuera de tolerancia: {len(bad)} "
                  f"({bad.date.min()} -> {bad.date.max()})")
    print(f"\nTiempo total: {(time.time()-T0)/60:.1f} min")


if __name__ == "__main__":
    main()
