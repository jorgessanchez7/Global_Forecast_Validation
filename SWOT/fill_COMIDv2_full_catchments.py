"""
fill_COMIDv2_full_catchments.py
-------------------------------
Segunda pasada para COMID_v2 (y VPU) en SWORD_v17b_filled.shp.

Por qué hace falta:
  Las subcuencas de F:\\GEOGloWS\\SWOT_Intersection\\v2 son un RECORTE: solo las que intersectaban
  la red SWORD v16 (extract_watersheds_of_interest_v2.py). Los tramos nuevos de la v17b que caen
  fuera de ese recorte quedaron con COMID_v2 = 0 aunque estén dentro de GEOGLOWS.
  Esta pasada usa las subcuencas COMPLETAS (F:\\GEOGloWS\\GEOGloWS_v2.0\\Catchments).

Qué hace (solo con tramos que tienen COMID_v2 = 0; no toca los que ya tienen valor):
  1. VPU = 0 -> VPU del polígono de límites v2 más cercano, si está a <= VPU_MAX_KM
     (tramos costeros o de borde que no quedaron "completamente dentro" de un VPU).
  2. COMID_v2 -> subcuenca completa con mayor longitud de intersección (misma regla que v16).
  3. Si el tramo no toca ninguna subcuenca (p. ej. en el mar, frente a la costa):
     subcuenca más cercana a <= COMID_MAX_KM.

Campo de control:
  fill_src = 5 en los tramos que recibieron COMID_v2 (o VPU) en esta pasada.

Salida: SWORD_v17b_filled2.shp + CSV con los COMID_v2 que sigan en 0.
"""
from __future__ import annotations

import os
import glob
import time
import warnings

import numpy as np
import pandas as pd
import geopandas as gpd
import pyogrio

warnings.filterwarnings("ignore")

# =========================
# RUTAS / PARÁMETROS
# =========================
IN_SHP     = r"F:\GEOGloWS\SWOT_Intersection\SWORD_v17b_filled.shp"
OUT_SHP    = r"F:\GEOGloWS\SWOT_Intersection\SWORD_v17b_filled2.shp"
VPU_V2     = r"F:\GEOGloWS\v2\all_boundaries_simplified.shp"
CATCH_ROOT = r"F:\GEOGloWS\GEOGloWS_v2.0\Catchments"      # vpu_100_gpkg\catchments_101.gpkg, ...

VPU_MAX_KM   = 5.0     # paso 1
COMID_MAX_KM = 2.0     # paso 3
CELL_DEG     = 1.0     # lectura de subcuencas por celdas de 1° (evita cargar el VPU entero)
METRIC_CRS   = "EPSG:3857"
NEAR_CRS     = "EPSG:3395"


def catch_file(vpu: int) -> str | None:
    d = os.path.join(CATCH_ROOT, f"vpu_{(vpu // 100) * 100}_gpkg")
    f = os.path.join(d, f"catchments_{vpu}.gpkg")
    return f if os.path.exists(f) else None


def read_catch_bbox(f: str, bbox) -> gpd.GeoDataFrame:
    layer = pyogrio.list_layers(f)[0][0]
    c = gpd.read_file(f, layer=layer, bbox=bbox)
    col = next((x for x in c.columns if x.lower() == "linkno"), None)
    if col is None:
        raise KeyError(f"{f}: no tiene columna linkno")
    return c[[col, "geometry"]].rename(columns={col: "linkno"})


def assign_vpu(g: gpd.GeoDataFrame, idx) -> int:
    b = gpd.read_file(VPU_V2)[["vpu_code", "geometry"]]
    sub = g.loc[idx, ["geometry"]].copy()
    sub["geometry"] = sub.geometry.representative_point()
    nn = gpd.sjoin_nearest(sub.to_crs(NEAR_CRS), b.to_crs(NEAR_CRS), how="inner",
                           max_distance=VPU_MAX_KM * 1000, distance_col="d")
    nn = nn[~nn.index.duplicated()]
    g.loc[nn.index, "VPU"] = nn["vpu_code"].astype("int64").values
    g.loc[nn.index, "fill_src"] = np.maximum(g.loc[nn.index, "fill_src"], 5)
    return len(nn)


def assign_comid(g: gpd.GeoDataFrame, idx) -> tuple[int, int]:
    n_int = n_near = 0
    sub_all = g.loc[idx]
    for vpu, sub in sub_all.groupby("VPU"):
        f = catch_file(int(vpu))
        if f is None:
            print(f"    VPU {vpu}: sin archivo de subcuencas", flush=True)
            continue
        cx = np.floor(sub.geometry.representative_point().x / CELL_DEG)
        cy = np.floor(sub.geometry.representative_point().y / CELL_DEG)
        for (ix, iy), cell in sub.groupby([cx, cy]):
            minx, miny, maxx, maxy = cell.total_bounds
            pad = 0.05
            catch = read_catch_bbox(f, (minx - pad, miny - pad, maxx + pad, maxy + pad))
            if catch.empty:
                continue
            catch = catch.to_crs(cell.crs)
            pairs = gpd.sjoin(cell[["geometry"]], catch, how="inner", predicate="intersects")
            done = set()
            if len(pairs):
                rg = cell.to_crs(METRIC_CRS).geometry
                cg = catch.to_crs(METRIC_CRS).geometry
                L = [rg.loc[i].intersection(cg.loc[j]).length for i, j in zip(pairs.index, pairs["index_right"])]
                best = (pairs.assign(L=L).reset_index().rename(columns={"index": "rid"})
                        .sort_values(["rid", "L"], ascending=[True, False]).drop_duplicates("rid"))
                g.loc[best["rid"].values, "COMID_v2"] = best["linkno"].astype("int64").values
                done = set(best["rid"])
                n_int += len(best)
            rest = cell.index.difference(list(done))
            if len(rest):
                nn = gpd.sjoin_nearest(cell.loc[rest, ["geometry"]].to_crs(NEAR_CRS),
                                       catch.to_crs(NEAR_CRS), how="inner",
                                       max_distance=COMID_MAX_KM * 1000, distance_col="d")
                nn = nn[~nn.index.duplicated()]
                g.loc[nn.index, "COMID_v2"] = nn["linkno"].astype("int64").values
                done |= set(nn.index)
                n_near += len(nn)
            if done:
                g.loc[list(done), "fill_src"] = np.maximum(g.loc[list(done), "fill_src"], 5)
        print(f"    VPU {int(vpu)}: {len(sub):,} tramos", flush=True)
    return n_int, n_near


def main():
    t0 = time.time()
    g = gpd.read_file(IN_SHP)
    for c in ["VPU", "COMID_v2", "fill_src"]:
        g[c] = pd.to_numeric(g[c], errors="coerce").fillna(0).astype("int64")
    print(f"Tramos: {len(g):,} | COMID_v2 = 0: {(g.COMID_v2 == 0).sum():,} | VPU = 0: {(g.VPU == 0).sum():,}", flush=True)

    idx = g.index[(g.COMID_v2 == 0) & (g.VPU == 0)]
    print(f"Paso 1: VPU cercano (<= {VPU_MAX_KM} km) para {len(idx):,} tramos ...", flush=True)
    print(f"  asignados: {assign_vpu(g, idx):,}", flush=True)

    idx = g.index[(g.COMID_v2 == 0) & (g.VPU > 0)]
    print(f"Pasos 2-3: COMID_v2 con subcuencas completas para {len(idx):,} tramos ...", flush=True)
    n_int, n_near = assign_comid(g, idx)
    print(f"  por intersección: {n_int:,} | por cercanía (<= {COMID_MAX_KM} km): {n_near:,}", flush=True)

    print(f"Después: COMID_v2 = 0: {(g.COMID_v2 == 0).sum():,} | VPU = 0: {(g.VPU == 0).sum():,}")
    print("fill_src:", g["fill_src"].value_counts().sort_index().to_dict())
    g.to_file(OUT_SHP, driver="ESRI Shapefile", encoding="utf-8")
    pend = g.loc[(g.COMID_v2 == 0) & (g["type"] == 1), ["reach_id", "v16_id", "x", "y", "Country", "VPU"]]
    csv = OUT_SHP.replace(".shp", "_COMIDv2_pendientes_tipo1.csv")
    pend.to_csv(csv, index=False)
    print(f"Guardado: {OUT_SHP}\nTramos de río (type=1) con COMID_v2 = 0: {len(pend):,} -> {csv}")
    print(f"Tiempo: {(time.time()-t0)/60:.1f} min")


if __name__ == "__main__":
    main()
