#!/usr/bin/env python
# -*- coding: utf-8 -*-
"""
match_sword_glofas.py
=====================
Asigna a cada tramo SWORD (SWOT River Database, v16 o v17b) el pixel de la
red de GloFAS v4 (0.05 deg) con area de drenaje equivalente.

Metodo
------
1. Area de referencia SWOT: atributo `facc` del tramo (km2, maximo del tramo,
   es decir extremo aguas abajo; derivado de MERIT Hydro).
2. Red GloFAS: pixeles del raster `uparea_glofas_v4.tif` con area >= 500 km2
   (umbral de calibracion de GloFAS v4). El raster viene en m2 -> km2.
3. Candidatos: pixeles GloFAS cuyo centro esta a <= R km (default 20 km) de
   la POLILINEA completa del tramo (no de un punto), y con error relativo
   de area |A_g/A_s - 1| <= tol (default 0.25).
4. Seleccion: minimo de   C = |ln(A_g / A_s)| + w * (d / R)
   (error log de area + distancia normalizada; w default 0.5).
5. Banderas:
     OK              asignado sin observaciones
     BELOW_THRESHOLD facc SWORD < 500 km2 -> no se asigna
     NO_MATCH        ningun candidato cumple radio + tolerancia
     AMBIGUOUS       existe otro candidato con costo casi igual (dC <= 0.05),
                     a > 10 km del elegido y > 5 km mas lejos de la polilinea
                     (otro cauce posible; informativo)
     TOPO_AREA       el tramo aguas abajo (rch_id_dn) quedo asignado a un pixel
                     con area GloFAS menor (control de calidad, informativo)
   AMBIGUOUS / TOPO_AREA se reportan como columnas booleanas aparte para que
   la columna `flag` quede en OK / BELOW_THRESHOLD / NO_MATCH.

Salidas
-------
<out>.csv   : una fila por tramo con
              reach_id, facc, type, lakeflag, row_GloFAS, col_GloFAS,
              Lat_GloFAS, Lon_GloFAS (centro del pixel), uparea_GloFAS (km2),
              area_err_pct, dist_km, cost, n_cand, flag, ambiguous, topo_area
<out>.gpkg  : (opcional, --gpkg) capa de lineas SWORD con todas sus columnas
              originales + las columnas anteriores, y capa de puntos GloFAS
              asignados (para revisar en QGIS / ArcGIS).

Uso
---
  python match_sword_glofas.py --sword  F:/GEOGloWS/SWOT_Intersection/SWORD_v17b_final.shp \
                               --uparea D:/GEOGLOWS/Forecast_Comparison/GloFAS/upstram_Area/uparea_glofas_v4.tif \
                               --out    F:/GEOGloWS/SWOT_Intersection/SWORD_v17b_GloFAS_match \
                               --gpkg

Requiere: numpy, pandas, geopandas, pyogrio, rasterio, scipy, shapely>=2
"""
import argparse
import time

import numpy as np
import pandas as pd
import geopandas as gpd
import rasterio
import shapely
from scipy.spatial import cKDTree

R_EARTH_KM = 6371.0088


# ----------------------------------------------------------------------------
# utilidades
# ----------------------------------------------------------------------------
def lonlat_to_xyz(lon, lat):
    """Coordenadas en la esfera unitaria (para KD-tree con distancias reales)."""
    lon = np.radians(lon)
    lat = np.radians(lat)
    c = np.cos(lat)
    return np.column_stack((c * np.cos(lon), c * np.sin(lon), np.sin(lat)))


def km_to_chord(d_km):
    return 2.0 * np.sin(np.asarray(d_km) / (2.0 * R_EARTH_KM))


def chord_to_km(ch):
    return 2.0 * R_EARTH_KM * np.arcsin(np.clip(np.asarray(ch) / 2.0, 0, 1))


def parse_ids(val):
    """rch_id_dn puede venir como '123 456' (texto) o numero."""
    if val is None or (isinstance(val, float) and np.isnan(val)):
        return []
    out = []
    for tok in str(val).replace(",", " ").split():
        try:
            out.append(int(float(tok)))
        except ValueError:
            pass
    return out


# ----------------------------------------------------------------------------
# GloFAS
# ----------------------------------------------------------------------------
def load_glofas_network(path, min_area_km2, area_units):
    with rasterio.open(path) as src:
        a = src.read(1).astype("float64")
        nod = src.nodata
        T = src.transform
        if src.crs is not None and src.crs.to_epsg() != 4326:
            raise ValueError(f"El raster debe estar en EPSG:4326 (es {src.crs})")
    if nod is not None:
        a[a == nod] = np.nan
    a[~np.isfinite(a)] = np.nan
    a[a < -1e30] = np.nan
    if area_units == "auto":
        area_units = "m2" if np.nanmax(a) > 1e9 else "km2"
    if area_units == "m2":
        a = a / 1e6
    rows, cols = np.where(a >= min_area_km2)
    area = a[rows, cols]
    # centro del pixel
    lon = T.c + (cols + 0.5) * T.a
    lat = T.f + (rows + 0.5) * T.e
    print(f"  GloFAS: {len(area):,} pixeles de cauce con area >= {min_area_km2} km2 "
          f"(unidades raster: {area_units}; res {T.a:.4f} deg)")
    return dict(rows=rows, cols=cols, lon=lon, lat=lat, area=area,
                tree=cKDTree(lonlat_to_xyz(lon, lat)), res=abs(T.a))


# ----------------------------------------------------------------------------
# SWORD
# ----------------------------------------------------------------------------
def load_sword(path, layer=None):
    kw = dict(engine="pyogrio")
    if layer:
        kw["layer"] = layer
    g = gpd.read_file(path, **kw)
    if g.crs is not None and g.crs.to_epsg() != 4326:
        g = g.to_crs(4326)
    for c in ("reach_id", "facc"):
        if c not in g.columns:
            raise KeyError(f"No se encontro la columna '{c}' en {path}")
    g["reach_id"] = g["reach_id"].astype("int64")
    print(f"  SWORD: {len(g):,} tramos")
    return g


def sample_lines(geoms, step_deg):
    """Densifica cada polilinea (paso ~step_deg) y devuelve puntos + indice."""
    dens = shapely.segmentize(geoms, max_segment_length=step_deg)
    # simplificar quita vertices redundantes de SWORD (~30 m) sin perder forma
    dens = shapely.simplify(dens, tolerance=step_deg / 10.0, preserve_topology=False)
    dens = shapely.segmentize(dens, max_segment_length=step_deg)
    coords, idx = shapely.get_coordinates(dens, return_index=True)
    return coords, idx


# ----------------------------------------------------------------------------
# emparejamiento
# ----------------------------------------------------------------------------
def match(sword, gf, radius_km, tol, w, min_area, amb_dc, amb_km, step_km):
    n = len(sword)
    facc = sword["facc"].to_numpy(dtype="float64")
    eligible = np.isfinite(facc) & (facc >= min_area)

    res = dict(
        row_GloFAS=np.full(n, -1, "int32"), col_GloFAS=np.full(n, -1, "int32"),
        Lat_GloFAS=np.full(n, np.nan), Lon_GloFAS=np.full(n, np.nan),
        uparea_GloFAS=np.full(n, np.nan), area_err_pct=np.full(n, np.nan),
        dist_km=np.full(n, np.nan), cost=np.full(n, np.nan),
        n_cand=np.zeros(n, "int32"), ambiguous=np.zeros(n, bool),
    )
    flag = np.where(eligible, "NO_MATCH", "BELOW_THRESHOLD").astype(object)

    geoms = sword.geometry.values
    step_deg = step_km / 111.0
    t0 = time.time()
    el_idx = np.where(eligible)[0]
    pts, pidx = sample_lines(np.asarray(geoms)[el_idx], step_deg)
    pidx = el_idx[pidx]                                 # indice de tramo
    xyz = lonlat_to_xyz(pts[:, 0], pts[:, 1])
    print(f"  {len(el_idx):,} tramos elegibles, {len(pts):,} puntos de muestreo "
          f"({time.time()-t0:.1f}s)")

    # vecinos GloFAS de cada punto de muestreo (todos dentro del radio)
    chord_r = km_to_chord(radius_km)
    t0 = time.time()
    # agrupar por tramo
    order = np.argsort(pidx, kind="stable")
    pidx_s = pidx[order]
    xyz_s = xyz[order]
    bounds = np.flatnonzero(np.diff(np.r_[-1, pidx_s, n + 1]))
    lnA_g = np.log(gf["area"])
    amb_chord = km_to_chord(amb_km)
    gxyz = gf["tree"].data

    for b0, b1 in zip(bounds[:-1], bounds[1:]):
        i = pidx_s[b0]
        P = xyz_s[b0:b1]
        lists = gf["tree"].query_ball_point(P, chord_r)
        cand = np.unique(np.fromiter((j for L in lists for j in L), dtype=np.int64))
        if cand.size == 0:
            continue
        # filtro por area
        A_s = facc[i]
        err = gf["area"][cand] / A_s - 1.0
        ok = np.abs(err) <= tol
        cand, err = cand[ok], err[ok]
        res["n_cand"][i] = cand.size
        if cand.size == 0:
            continue
        # distancia de cada candidato a la polilinea (min a puntos muestreados)
        ch = np.sqrt(((gxyz[cand][:, None, :] - P[None, :, :]) ** 2).sum(-1)).min(1)
        d = chord_to_km(ch)
        C = np.abs(lnA_g[cand] - np.log(A_s)) + w * d / radius_km
        k = np.argmin(C)
        j = cand[k]
        res["row_GloFAS"][i] = gf["rows"][j]
        res["col_GloFAS"][i] = gf["cols"][j]
        res["Lat_GloFAS"][i] = gf["lat"][j]
        res["Lon_GloFAS"][i] = gf["lon"][j]
        res["uparea_GloFAS"][i] = gf["area"][j]
        res["area_err_pct"][i] = 100.0 * err[k]
        res["dist_km"][i] = d[k]
        res["cost"][i] = C[k]
        flag[i] = "OK"
        # ambiguedad: otro candidato casi igual de bueno y lejos del elegido
        #   (se ignoran pixeles sobre la misma polilinea: d_alt <= d_best + amb_km/2,
        #    que son el mismo rio en el otro extremo del tramo)
        close = (C - C[k] <= amb_dc) & (d > d[k] + amb_km / 2.0)
        close[k] = False
        if close.any():
            far = np.sqrt(((gxyz[cand[close]] - gxyz[j]) ** 2).sum(-1)) > amb_chord
            res["ambiguous"][i] = bool(far.any())
    print(f"  emparejamiento: {time.time()-t0:.1f}s")

    out = pd.DataFrame({"reach_id": sword["reach_id"].to_numpy(), "facc": facc})
    for c in ("type", "lakeflag"):
        if c in sword.columns:
            out[c] = sword[c].to_numpy()
    for k_, v in res.items():
        out[k_] = v
    out["flag"] = flag
    return out


def topo_check(sword, out, tol_down=0.05):
    """Marca tramos cuyo tramo aguas abajo quedo en un pixel con MENOR area GloFAS."""
    out["topo_area"] = False
    if "rch_id_dn" not in sword.columns:
        print("  (sin columna rch_id_dn: se omite control topologico)")
        return out
    A = pd.Series(out["uparea_GloFAS"].to_numpy(), index=out["reach_id"].to_numpy())
    A = A[~A.index.duplicated()]
    bad = np.zeros(len(out), bool)
    for i, (a_up, dn) in enumerate(zip(out["uparea_GloFAS"].to_numpy(), sword["rch_id_dn"].to_numpy())):
        if not np.isfinite(a_up):
            continue
        for r in parse_ids(dn):
            a_dn = A.get(r, np.nan)
            if np.isfinite(a_dn) and a_dn < a_up * (1.0 - tol_down):
                bad[i] = True
                break
    out["topo_area"] = bad
    return out


# ----------------------------------------------------------------------------
def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--sword", required=True, help="shapefile / gpkg de tramos SWORD")
    ap.add_argument("--layer", default=None, help="capa (si es gpkg con varias)")
    ap.add_argument("--uparea", required=True, help="raster uparea GloFAS v4 (GeoTIFF/NetCDF)")
    ap.add_argument("--out", required=True, help="ruta base de salida (sin extension)")
    ap.add_argument("--radius_km", type=float, default=20.0)
    ap.add_argument("--tol", type=float, default=0.25, help="error relativo de area maximo")
    ap.add_argument("--w", type=float, default=0.5, help="peso de la distancia en el costo")
    ap.add_argument("--min_area", type=float, default=500.0, help="km2")
    ap.add_argument("--area_units", default="auto", choices=["auto", "m2", "km2"])
    ap.add_argument("--amb_dc", type=float, default=0.05)
    ap.add_argument("--amb_km", type=float, default=10.0)
    ap.add_argument("--step_km", type=float, default=1.0, help="paso de muestreo de la polilinea")
    ap.add_argument("--gpkg", action="store_true", help="escribir tambien GeoPackage")
    a = ap.parse_args()

    T0 = time.time()
    print("Leyendo GloFAS ...")
    gf = load_glofas_network(a.uparea, a.min_area, a.area_units)
    print("Leyendo SWORD ...")
    sw = load_sword(a.sword, a.layer)
    print("Emparejando ...")
    out = match(sw, gf, a.radius_km, a.tol, a.w, a.min_area, a.amb_dc, a.amb_km, a.step_km)
    out = topo_check(sw, out)

    out.to_csv(a.out + ".csv", index=False, float_format="%.6f")
    print(f"  -> {a.out}.csv")

    if a.gpkg:
        add = out.drop(columns=["reach_id", "facc", "type", "lakeflag"], errors="ignore")
        lines = sw.reset_index(drop=True).join(add.reset_index(drop=True))
        lines.to_file(a.out + ".gpkg", layer="sword_reaches", driver="GPKG", engine="pyogrio")
        m = out["flag"].eq("OK")
        pts = gpd.GeoDataFrame(out[m].copy(),
                               geometry=gpd.points_from_xy(out.loc[m, "Lon_GloFAS"], out.loc[m, "Lat_GloFAS"]),
                               crs=4326)
        pts.to_file(a.out + ".gpkg", layer="glofas_points", driver="GPKG", engine="pyogrio")
        print(f"  -> {a.out}.gpkg (capas sword_reaches, glofas_points)")

    # resumen
    print("\nResumen")
    print(out["flag"].value_counts().to_string())
    ok = out["flag"].eq("OK")
    if ok.any():
        print(f"\n  asignados: {ok.sum():,} de {(out['flag'] != 'BELOW_THRESHOLD').sum():,} elegibles "
              f"({100*ok.mean()/max((out['flag']!='BELOW_THRESHOLD').mean(),1e-9):.1f}%)")
        print(f"  |error area| mediana: {out.loc[ok,'area_err_pct'].abs().median():.1f}%   "
              f"p90: {out.loc[ok,'area_err_pct'].abs().quantile(.9):.1f}%")
        print(f"  distancia mediana: {out.loc[ok,'dist_km'].median():.2f} km   "
              f"p90: {out.loc[ok,'dist_km'].quantile(.9):.2f} km")
        print(f"  ambiguos: {out.loc[ok,'ambiguous'].sum():,}   topo_area: {out.loc[ok,'topo_area'].sum():,}")
    print(f"\nTiempo total: {(time.time()-T0)/60:.1f} min")


if __name__ == "__main__":
    main()
