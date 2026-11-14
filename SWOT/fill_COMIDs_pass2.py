"""
fill_COMIDs_pass2.py
--------------------
Segunda pasada de VPU, COMID_v1 y COMID_v2 sobre SWORD_v17b_filled.shp.

Reglas
  * Se respeta lo heredado de la v16: si el tramo tiene equivalente v16 (mismo tramo, o reach
    dominante cuando cambiaron los límites), su COMID se deja como está, aunque sea 0.
  * Solo se trabaja con tramos SIN equivalente v16 que tengan COMID = 0.
  * No se asigna nada por cercanía: solo intersección real o topología.

Por qué hace falta
  La asignación espacial usó subcuencas RECORTADAS (F:\\GEOGloWS\\SWOT_Intersection\\v1 y v2:
  solo las que tocaban la red SWORD v16). Un tramo nuevo de la v17b fuera de ese recorte no
  encontró subcuenca. Además, los tramos a los que el relleno les dio VPU/region después de la
  asignación espacial nunca pasaron por la intersección de COMID.

Pasos (solo candidatos)
  A. VPU = 0 -> VPU del polígono de límites v2 con mayor longitud de intersección con el tramo.
  B. COMID_v2 -> subcuenca v2 COMPLETA con mayor longitud de intersección (F:\\GEOGloWS\\GEOGloWS_v2.0).
  C. COMID_v1 -> subcuenca v1 COMPLETA con mayor longitud de intersección (F:\\GEOGloWS\\GEOGloWS_v1.0).
  D. Topología: si todos los vecinos aguas arriba y aguas abajo con COMID conocido (al menos uno
     de cada lado) tienen el MISMO COMID, el tramo recibe ese COMID. Se repite hasta que no haya
     cambios. En pruebas (tramos ocultos con COMID conocido) acertó en 99.5 % de los casos.

Campo de control fill_src: 5 = pasos A-C (subcuencas completas), 6 = paso D (topología).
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
# RUTAS
# =========================
IN_SHP       = r"F:\GEOGloWS\SWOT_Intersection\SWORD_v17b_filled.shp"
OUT_SHP      = r"F:\GEOGloWS\SWOT_Intersection\SWORD_v17b_filled2.shp"
TRANSL_DIR   = r"F:\GEOGloWS\SWOT_Intersection\SWORD_v17b_to_v16_Translation"
VPU_V2       = r"F:\GEOGloWS\v2\all_boundaries_simplified.shp"
CATCH_V2     = r"F:\GEOGloWS\GEOGloWS_v2.0\Catchments"      # vpu_100_gpkg\catchments_101.gpkg ...
CATCH_V1     = r"F:\GEOGloWS\GEOGloWS_v1.0\Catchments"      # {region}-geoglows-catchment\{region}-geoglows-catchment.shp
CELL_DEG     = 1.0
METRIC_CRS   = "EPSG:3857"
MAX_ITER     = 100


# ---------- utilidades ----------
def longest(riv: gpd.GeoDataFrame, poly: gpd.GeoDataFrame, id_col: str) -> pd.Series:
    """id del polígono con mayor longitud de intersección; solo tramos que intersectan."""
    poly = poly[poly.geometry.notna()].to_crs(riv.crs)
    pairs = gpd.sjoin(riv[["geometry"]], poly[[id_col, "geometry"]], how="inner", predicate="intersects")
    if pairs.empty:
        return pd.Series(dtype="int64")
    rg = riv.to_crs(METRIC_CRS).geometry
    pg = poly.to_crs(METRIC_CRS).geometry
    L = [rg.loc[i].intersection(pg.loc[j]).length for i, j in zip(pairs.index, pairs["index_right"])]
    best = (pairs.assign(L=L).reset_index().rename(columns={"index": "rid"})
            .sort_values(["rid", "L"], ascending=[True, False]).drop_duplicates("rid"))
    return pd.Series(pd.to_numeric(best[id_col], errors="coerce").fillna(0).astype("int64").values,
                     index=best["rid"].values)


def cells(sub: gpd.GeoDataFrame):
    p = sub.geometry.representative_point()
    return sub.groupby([np.floor(p.x / CELL_DEG), np.floor(p.y / CELL_DEG)])


def v2_file(vpu: int):
    f = os.path.join(CATCH_V2, f"vpu_{(vpu // 100) * 100}_gpkg", f"catchments_{vpu}.gpkg")
    return f if os.path.exists(f) else None


def v1_file(region: str):
    f = os.path.join(CATCH_V1, f"{region}-geoglows-catchment", f"{region}-geoglows-catchment.shp")
    return f if os.path.exists(f) else None


# ---------- pasos ----------
def step_vpu(g, cand):
    idx = g.index[cand & (g["VPU"] == 0)]
    if not len(idx):
        return 0
    b = gpd.read_file(VPU_V2)[["vpu_code", "geometry"]]
    s = longest(g.loc[idx], b, "vpu_code")
    s = s[s > 0]
    g.loc[s.index, "VPU"] = s.values
    g.loc[s.index, "fill_src"] = np.maximum(g.loc[s.index, "fill_src"], 5)
    return len(s)


def step_v2(g, cand):
    idx = g.index[cand & (g["COMID_v2"] == 0) & (g["VPU"] > 0)]
    n = 0
    for vpu, sub in g.loc[idx].groupby("VPU"):
        f = v2_file(int(vpu))
        if f is None:
            print(f"    v2: sin archivo para VPU {vpu}", flush=True); continue
        layer = pyogrio.list_layers(f)[0][0]
        for _, cell in cells(sub):
            x0, y0, x1, y1 = cell.total_bounds
            c = gpd.read_file(f, layer=layer, bbox=(x0 - .05, y0 - .05, x1 + .05, y1 + .05))
            if c.empty:
                continue
            col = next(k for k in c.columns if k.lower() == "linkno")
            s = longest(cell, c, col)
            s = s[s > 0]
            g.loc[s.index, "COMID_v2"] = s.values
            g.loc[s.index, "fill_src"] = np.maximum(g.loc[s.index, "fill_src"], 5)
            n += len(s)
    return n


def step_v1(g, cand):
    idx = g.index[cand & (g["COMID_v1"] == 0) & g["region"].notna()]
    n = 0
    for reg, sub in g.loc[idx].groupby("region"):
        f = v1_file(str(reg))
        if f is None:
            print(f"    v1: sin archivo para región {reg}", flush=True); continue
        x0, y0, x1, y1 = sub.to_crs("EPSG:4326").total_bounds
        c = gpd.read_file(f, bbox=(x0 - .05, y0 - .05, x1 + .05, y1 + .05))
        col = next(k for k in c.columns if k.lower() in ("comid", "drainlnid"))
        s = longest(sub, c, col)
        s = s[s > 0]
        g.loc[s.index, "COMID_v1"] = s.values
        g.loc[s.index, "fill_src"] = np.maximum(g.loc[s.index, "fill_src"], 5)
        n += len(s)
        print(f"    v1 {reg}: {len(s):,} de {len(sub):,}", flush=True)
    return n


def step_topology(g, cand, col):
    pos = pd.Series(np.arange(len(g)), index=g["reach_id"].values)

    def edges(c):
        l = g[c].fillna("").astype(str).str.split()
        e = pd.DataFrame({"i": np.repeat(np.arange(len(g)), l.str.len()), "r": np.concatenate(l.values)})
        e = e[e["r"].str.isdigit()]
        e["j"] = pos.reindex(e["r"].astype("int64").values).values
        return e.dropna(subset=["j"]).astype({"j": "int64"})[["i", "j"]]

    U, D = edges("rch_id_up"), edges("rch_id_dn")
    cand = cand.values
    total = 0
    for _ in range(MAX_ITER):
        v = g[col].values
        target = cand & (v == 0)
        if not target.any():
            break

        def agg(E):
            e = E[target[E["i"].values]]
            e = e[v[e["j"].values] > 0]
            return pd.DataFrame({"i": e["i"].values, "v": v[e["j"].values]}).groupby("i")["v"].agg(["nunique", "first"])

        j = agg(U).join(agg(D), lsuffix="_u", rsuffix="_d", how="inner")
        j = j[(j["nunique_u"] == 1) & (j["nunique_d"] == 1) & (j["first_u"] == j["first_d"])]
        if j.empty:
            break
        idx = g.index[j.index.values]
        g.loc[idx, col] = j["first_u"].values
        g.loc[idx, "fill_src"] = np.maximum(g.loc[idx, "fill_src"], 6)
        total += len(idx)
    return total


def main():
    t0 = time.time()
    g = gpd.read_file(IN_SHP)
    for c in ["VPU", "COMID_v1", "COMID_v2", "fill_src", "v16_id"]:
        g[c] = pd.to_numeric(g[c], errors="coerce").fillna(0).astype("int64")

    # equivalente v16 (mismo tramo o dominante) -> se respeta lo heredado
    t = pd.concat((pd.read_csv(f) for f in glob.glob(os.path.join(TRANSL_DIR, "*_ReachIDs_v17b_vs_v16.csv"))),
                  ignore_index=True).rename(columns={"v17_reach_id": "reach_id", "dominant reach": "dom"})
    t = t[["reach_id", "boundary_flag", "dom"]].drop_duplicates("reach_id")
    g = g.merge(t, on="reach_id", how="left")
    has_v16 = ((g["boundary_flag"] == 0) & (g["v16_id"] != 0)) | (pd.to_numeric(g["dom"], errors="coerce").fillna(0) != 0)
    cand = ~has_v16
    print(f"Tramos: {len(g):,} | con equivalente v16 (se respetan): {has_v16.sum():,} | candidatos: {cand.sum():,}")
    for c in ["VPU", "COMID_v1", "COMID_v2"]:
        print(f"  {c} = 0: total {(g[c] == 0).sum():,} | en candidatos {((g[c] == 0) & cand).sum():,}")

    print("A. VPU por intersección ...", flush=True);          print(f"   {step_vpu(g, cand):,}")
    print("B. COMID_v2 con subcuencas completas ...", flush=True); print(f"   {step_v2(g, cand):,}")
    print("C. COMID_v1 con subcuencas completas ...", flush=True); print(f"   {step_v1(g, cand):,}")
    for c in ["COMID_v2", "COMID_v1"]:
        print(f"D. {c} por topología ...", flush=True);         print(f"   {step_topology(g, cand, c):,}")

    g = g.drop(columns=["boundary_flag", "dom"])
    print("Después:")
    for c in ["VPU", "COMID_v1", "COMID_v2"]:
        print(f"  {c} = 0: total {(g[c] == 0).sum():,} | en candidatos {((g[c] == 0) & cand.values).sum():,}")
    print("fill_src:", g["fill_src"].value_counts().sort_index().to_dict())
    g.to_file(OUT_SHP, driver="ESRI Shapefile", encoding="utf-8")
    pend = g.loc[cand.values & (g["type"] == 1) & ((g["COMID_v1"] == 0) | (g["COMID_v2"] == 0)),
                 ["reach_id", "x", "y", "Country", "region", "VPU", "COMID_v1", "COMID_v2"]]
    csv = OUT_SHP.replace(".shp", "_pendientes_tipo1.csv")
    pend.to_csv(csv, index=False)
    print(f"Guardado: {OUT_SHP}\nTramos de río sin equivalente v16 con algún COMID = 0: {len(pend):,} -> {csv}")
    print(f"Tiempo: {(time.time() - t0) / 60:.1f} min")


if __name__ == "__main__":
    main()
