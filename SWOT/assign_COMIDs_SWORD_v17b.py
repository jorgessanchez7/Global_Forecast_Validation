"""
assign_COMIDs_SWORD_v17b.py   (PASO 2 de 3: después de assign_fields_SWORD_v17b.py)
---------------------------
Asigna COMID_v1 (GEOGLOWS v1) y COMID_v2 (GEOGLOWS v2) a la red SWORD v17b, en este orden:

  A. ESPACIAL (src = S)
     - region (v1) y VPU (v2): polígono que contiene la mayor parte del tramo (21 puntos sobre la línea)
       (antes se usaba "within": los tramos que cruzaban la costa o un límite quedaban sin región/VPU
       y por eso nunca se intersectaban con las subcuencas).
     - COMID: subcuenca con mayor longitud de intersección, igual que en la v16. Primero con las
       subcuencas recortadas (SWOT_Intersection, rápido) y lo que quede, con las subcuencas COMPLETAS
       (los tramos nuevos de la v17b pueden caer fuera del recorte hecho para la v16).
  B. HERENCIA v16 (src = H, o H0 si el valor heredado es 0)
     - Solo si A no encontró nada. Mismo tramo (boundary_flag = 0 -> v16_id) o reach dominante
       (límites cambiados). Un 0 heredado de la v16 se respeta (fue verificado manualmente).
     - La herencia NUNCA reemplaza un COMID encontrado en A (espacial siempre primero).
       Las diferencias entre A y la v16 solo se listan en el CSV de conflictos.
  C. TOPOLOGÍA "SÁNDWICH" (src = T)
     - Grupo conexo de tramos sin COMID cuyos vecinos asignados aguas arriba y aguas abajo tienen
       todos el MISMO COMID (y hay al menos uno de cada lado) -> ese COMID.
  D. SALIDA AL MAR (src = O)
     - Grupo sin COMID que no drena a ningún tramo asignado (llega a la costa), cuyos vecinos aguas
       arriba asignados tienen todos el mismo COMID X, y X es un tramo terminal del modelo
       (DSLINKNO = -1 en v2 / NextDownID = -1 en v1) -> X.
  No se asigna nada "por cercanía".

Salidas:
  SWORD_v17b_COMIDs.shp          todos los campos + src_c1, src_c2 (S, H, H0, T, O o vacío)
  ..._conflictos_v16.csv         tramos 1:1 donde A y la v16 dan COMID distinto (para revisar)
  ..._sin_COMID_tipo1.csv        tramos de río (type = 1) que siguen sin COMID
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
IN_SHP  = r"F:\GEOGloWS\SWOT_Intersection\SWORD_v17b.shp"            # salida de assign_fields_SWORD_v17b.py
OUT_SHP = r"F:\GEOGloWS\SWOT_Intersection\SWORD_v17b_COMIDs.shp"
V16_SHP = r"F:\GEOGloWS\SWOT_Intersection\world_SWORD_reaches_total.shp"
TRANSL_DIR = r"F:\GEOGloWS\SWOT_Intersection\SWORD_v17b_to_v16_Translation"

REGIONS_V1 = r"F:\GEOGloWS\v1\all_boundaries_simplified.shp"          # Region
VPU_V2     = r"F:\GEOGloWS\v2\all_boundaries_simplified.shp"          # vpu_code

V1_SUB  = r"F:\GEOGloWS\SWOT_Intersection\v1\{r}\{r}-geoglows-swot-catchments.shp"
V1_FULL = r"F:\GEOGloWS\GEOGloWS_v1.0\Catchments\{r}-geoglows-catchment\{r}-geoglows-catchment.shp"
V1_STREAMS_DIR = r"F:\GEOGloWS\GEOGloWS_v1.0\Streams"                 # {r}-geoglows-drainage*line\*.shp
V2_SUB  = r"F:\GEOGloWS\SWOT_Intersection\v2\{h}\catchments_vpu_{v}.shp"
V2_FULL = r"F:\GEOGloWS\GEOGloWS_v2.0\Catchments\vpu_{h}_gpkg\catchments_{v}.gpkg"
V2_STREAMS = r"F:\GEOGloWS\GEOGloWS_v2.0\Streams_v5\vpu_{h}_gpkg\streams_{v}.gpkg"

CELL_DEG = 1.0              # lectura de subcuencas completas v2 por celdas
METRIC_CRS = "EPSG:3857"


# =========================
# utilidades
# =========================
def log(msg):
    print(msg, flush=True)


def longest_overlap(lines: gpd.GeoDataFrame, polys: gpd.GeoDataFrame, id_col: str) -> pd.Series:
    """id del polígono con mayor longitud de intersección con cada línea (NaN si no toca ninguno)."""
    polys = polys[[id_col, "geometry"]].to_crs(lines.crs)
    bad = ~polys.geometry.is_valid
    if bad.any():
        polys.loc[bad, "geometry"] = polys.loc[bad, "geometry"].buffer(0)
    pairs = gpd.sjoin(lines[["geometry"]], polys, how="inner", predicate="intersects")
    out = pd.Series(np.nan, index=lines.index, dtype=object)
    if pairs.empty:
        return out
    n = pairs.groupby(level=0).size()
    one = pairs[pairs.index.isin(n[n == 1].index)]
    out.loc[one.index] = one[id_col].values
    multi = pairs[pairs.index.isin(n[n > 1].index)]
    if len(multi):
        lg = lines.geometry.to_crs(METRIC_CRS)
        pg = polys.geometry.to_crs(METRIC_CRS)
        L = [lg.loc[i].intersection(pg.loc[j]).length for i, j in zip(multi.index, multi["index_right"])]
        m = multi.assign(L=L).reset_index()
        rid = m.columns[0]
        best = m.sort_values([rid, "L"], ascending=[True, False]).drop_duplicates(rid).set_index(rid)
        out.loc[best.index] = best[id_col].values
    return out


def id_col_of(df: gpd.GeoDataFrame) -> str:
    """Columna con el ID del tramo GEOGLOWS en una capa de subcuencas.
    v2: linkno. v1: COMID, salvo africa y central_america, que usan DrainLnID
    (verificado: DrainLnID = COMID de la red de drenaje v1 y = COMID_v1 de la v16)."""
    cols = {c.lower(): c for c in df.columns}
    for k in ("linkno", "comid", "drainlnid"):
        if k in cols:
            return cols[k]
    raise KeyError(f"sin columna linkno/COMID/DrainLnID (columnas: {list(df.columns)})")


# =========================
# A. espacial
# =========================
def majority_polygon(lines: gpd.GeoDataFrame, polys: gpd.GeoDataFrame, id_col: str, n: int = 21) -> pd.Series:
    """Polígono que contiene la mayor parte del tramo, estimado con n puntos equiespaciados sobre la línea.
    Equivale a la mayor longitud de intersección, pero es mucho más rápido con polígonos enormes
    (límites de regiones/VPU): no calcula intersecciones geométricas, solo punto-en-polígono."""
    import shapely
    polys = polys[[id_col, "geometry"]].to_crs(lines.crs).reset_index(drop=True)
    bad = ~polys.geometry.is_valid
    if bad.any():
        polys.loc[bad, "geometry"] = polys.loc[bad, "geometry"].buffer(0)
    geoms = lines.geometry.values
    frac = np.linspace(0, 1, n)
    pts = shapely.line_interpolate_point(np.repeat(geoms, n), np.tile(frac, len(geoms)), normalized=True)
    owner = np.repeat(np.arange(len(geoms)), n)
    ok = ~shapely.is_empty(pts) & ~shapely.is_missing(pts)
    # el árbol va sobre los PUNTOS y se consulta con cada polígono: así shapely "prepara" el polígono
    # (rápido aunque tenga millones de vértices); al revés sería lentísimo.
    tree = shapely.STRtree(pts[ok])
    pj, pi = tree.query(polys.geometry.values, predicate="contains")
    hits = pd.DataFrame({"line": owner[ok][pi], "v": polys[id_col].values[pj]})
    out = pd.Series(np.nan, index=lines.index, dtype=object)
    if hits.empty:
        return out
    best = (hits.groupby(["line", "v"]).size().reset_index(name="k")
            .sort_values(["line", "k"], ascending=[True, False]).drop_duplicates("line"))
    out.iloc[best["line"].values] = best["v"].values
    return out


def spatial_region_vpu(g):
    t0 = time.time()
    r = majority_polygon(g, gpd.read_file(REGIONS_V1), "Region")
    log(f"  region: {r.notna().sum():,} por intersección ({time.time()-t0:.0f} s)")
    t0 = time.time()
    v = majority_polygon(g, gpd.read_file(VPU_V2), "vpu_code")
    log(f"  VPU: {v.notna().sum():,} por intersección ({time.time()-t0:.0f} s)")
    g["region"] = np.where(r.notna(), r, g["region"])
    vpu = pd.to_numeric(v, errors="coerce")
    g["VPU"] = np.where(vpu.notna(), vpu, pd.to_numeric(g["VPU"], errors="coerce")).astype(float)
    g["VPU"] = g["VPU"].fillna(0).astype("int64")
    log(f"  region total: {g['region'].notna().sum():,} | VPU > 0: {(g['VPU'] > 0).sum():,}")


def spatial_v1(g, res):
    for reg, sub in g[g["region"].notna()].groupby("region"):
        t0 = time.time()
        found = pd.Series(np.nan, index=sub.index)
        f = V1_SUB.format(r=reg)
        if os.path.exists(f):
            c = gpd.read_file(f)
            found = longest_overlap(sub, c, id_col_of(c)).astype(float)
        rest = sub.index[found.isna()]
        f = V1_FULL.format(r=reg)
        if len(rest) and os.path.exists(f):
            c = gpd.read_file(f, bbox=tuple(sub.loc[rest].total_bounds))
            found.loc[rest] = longest_overlap(sub.loc[rest], c, id_col_of(c)).astype(float)
        ok = found.dropna()
        res.loc[ok.index, "c1_S"] = ok.astype("int64")
        log(f"    v1 {reg}: {len(ok):,}/{len(sub):,} ({time.time()-t0:.0f} s)")


def spatial_v2(g, res):
    for vpu, sub in g[g["VPU"] > 0].groupby("VPU"):
        t0 = time.time()
        h = (int(vpu) // 100) * 100
        found = pd.Series(np.nan, index=sub.index)
        f = V2_SUB.format(h=h, v=int(vpu))
        if os.path.exists(f):
            c = gpd.read_file(f)
            found = longest_overlap(sub, c, id_col_of(c)).astype(float)
        rest = sub.index[found.isna()]
        f = V2_FULL.format(h=h, v=int(vpu))
        if len(rest) and os.path.exists(f):
            layer = pyogrio.list_layers(f)[0][0]
            s = sub.loc[rest]
            pts = s.geometry.representative_point()
            for _, cell in s.groupby([np.floor(pts.x / CELL_DEG), np.floor(pts.y / CELL_DEG)]):
                x0, y0, x1, y1 = cell.total_bounds
                c = gpd.read_file(f, layer=layer, bbox=(x0 - .05, y0 - .05, x1 + .05, y1 + .05))
                if len(c):
                    found.loc[cell.index] = longest_overlap(cell, c, id_col_of(c)).astype(float)
        ok = found.dropna()
        res.loc[ok.index, "c2_S"] = ok.astype("int64")
        log(f"    v2 {int(vpu)}: {len(ok):,}/{len(sub):,} ({time.time()-t0:.0f} s)")


# =========================
# C y D. topología
# =========================
def build_edges(g):
    pos = pd.Series(np.arange(len(g)), index=g["reach_id"].values)
    out = []
    for col, direction in [("rch_id_up", "up"), ("rch_id_dn", "dn")]:
        lst = g[col].fillna("").astype(str).str.split()
        e = pd.DataFrame({"i": np.repeat(np.arange(len(g)), lst.str.len()),
                          "r": np.concatenate(lst.values) if len(lst) else []})
        e = e[e["r"].str.isdigit()]
        e["j"] = pos.reindex(e["r"].astype("int64").values).values
        e = e.dropna(subset=["j"])
        e["dir"] = direction
        out.append(e[["i", "j", "dir"]])
    E = pd.concat(out)
    E["j"] = E["j"].astype("int64")
    return E        # i -> j, dir = j está aguas arriba ("up") o abajo ("dn") de i


def components(n, E, mask):
    """componentes conexas (no dirigidas) de los nodos con mask=True."""
    import scipy.sparse as sp
    from scipy.sparse.csgraph import connected_components
    e = E[mask[E["i"].values] & mask[E["j"].values]]
    A = sp.coo_matrix((np.ones(len(e)), (e["i"].values, e["j"].values)), shape=(n, n))
    _, lab = connected_components(A, directed=False)
    return lab


def topo_fill(g, col, src_col, E, terminals):
    n = len(g)
    val = g[col].values.astype("int64")
    resolved = g[src_col].astype(str).str.len().values > 0
    miss = ~resolved
    if not miss.any():
        return 0, 0
    lab = components(n, E, miss)
    b = E[miss[E["i"].values] & resolved[E["j"].values]].copy()      # borde: sin COMID -> asignado
    b["comp"] = lab[b["i"].values]
    b["v"] = val[b["j"].values]
    nT = nO = 0
    # ¿el grupo drena a algo? (algún miembro tiene vecino aguas abajo, asignado o no, fuera del grupo)
    for comp, bb in b.groupby("comp"):
        members = np.where((lab == comp) & miss)[0]
        up = bb[bb["dir"] == "up"]["v"].unique()
        dn = bb[bb["dir"] == "dn"]["v"].unique()
        if len(up) == 1 and len(dn) == 1 and up[0] == dn[0] and up[0] != 0:
            val[members] = up[0]; g.iloc[members, g.columns.get_loc(src_col)] = "T"; nT += len(members)
        elif len(dn) == 0 and len(up) == 1 and up[0] != 0 and int(up[0]) in terminals:
            val[members] = up[0]; g.iloc[members, g.columns.get_loc(src_col)] = "O"; nO += len(members)
    g[col] = val
    return nT, nO


def terminals_v2(vpus):
    t = set()
    for v in vpus:
        f = V2_STREAMS.format(h=(int(v) // 100) * 100, v=int(v))
        if os.path.exists(f):
            d = pyogrio.read_dataframe(f, read_geometry=False, columns=["LINKNO", "DSLINKNO"])
            t |= set(d.loc[d["DSLINKNO"] == -1, "LINKNO"].astype("int64"))
    return t


def terminals_v1():
    t = set()
    for f in glob.glob(os.path.join(V1_STREAMS_DIR, "*", "*.shp")):
        fields = {c.lower(): c for c in pyogrio.read_info(f)["fields"]}
        idc = fields.get("comid") or fields.get("hydroid")
        dnc = fields.get("nextdownid")
        if not idc or not dnc:
            log(f"    aviso: {os.path.basename(f)} sin COMID/NextDownID; se omite para salida al mar")
            continue
        d = pyogrio.read_dataframe(f, read_geometry=False, columns=[idc, dnc])
        t |= set(d.loc[d[dnc] == -1, idc].astype("int64"))
    return t


# =========================
# MAIN
# =========================
def main():
    T0 = time.time()
    log("Leyendo SWORD v17b ...")
    g = gpd.read_file(IN_SHP)
    g["reach_id"] = g["reach_id"].astype("int64")
    g["v16_id"] = pd.to_numeric(g["v16_id"], errors="coerce").fillna(0).astype("int64")
    res = pd.DataFrame(index=g.index, columns=["c1_S", "c2_S"], dtype="float")

    log("A. Asignación espacial")
    spatial_region_vpu(g)
    spatial_v1(g, res)
    spatial_v2(g, res)

    log("B. Herencia v16")
    v16 = pyogrio.read_dataframe(V16_SHP, read_geometry=False, columns=["reach_id", "COMID_v1", "COMID_v2"])
    v16 = v16.drop_duplicates("reach_id").set_index("reach_id")
    t = pd.concat((pd.read_csv(f) for f in glob.glob(os.path.join(TRANSL_DIR, "*_ReachIDs_v17b_vs_v16.csv"))))
    t = t.rename(columns={"v17_reach_id": "reach_id", "dominant reach": "dom"}).drop_duplicates("reach_id")
    t = t.set_index("reach_id").reindex(g["reach_id"].values)
    key = np.where(t["boundary_flag"].values == 0, t["v16_reach_id"].values,
                   pd.to_numeric(t["dom"], errors="coerce").fillna(0).values).astype("int64")
    has = pd.Series(key).isin(v16.index).values
    conflicts = []
    for c, sc, srccol in [("COMID_v1", "c1_S", "src_c1"), ("COMID_v2", "c2_S", "src_c2")]:
        h = np.full(len(g), np.nan)
        h[has] = v16.loc[key[has], c].values
        s = res[sc].values
        final = np.where(~np.isnan(s), s, h)
        src = np.where(~np.isnan(s), "S", np.where(~np.isnan(h), np.where(h == 0, "H0", "H"), ""))
        d = (~np.isnan(s)) & (~np.isnan(h)) & (s != h)
        conflicts.append(pd.DataFrame({"reach_id": g["reach_id"].values[d], "campo": c,
                                       "espacial": s[d], "v16": h[d], "v16_id": key[d]}))
        g[c] = np.nan_to_num(final, nan=0).astype("int64")
        g[srccol] = src
        log(f"  {c}: S {(src == 'S').sum():,} | H {(src == 'H').sum():,} | H0 {(src == 'H0').sum():,} | "
            f"sin asignar {(src == '').sum():,} | conflictos S≠v16 {d.sum():,}")

    log("C/D. Topología")
    E = build_edges(g)
    for c, srccol, term in [("COMID_v1", "src_c1", terminals_v1()),
                            ("COMID_v2", "src_c2", terminals_v2(sorted(g.loc[g["VPU"] > 0, "VPU"].unique())))]:
        nT, nO = topo_fill(g, c, srccol, E, term)
        log(f"  {c}: sándwich {nT:,} | salida al mar {nO:,} | sin asignar {(g[srccol] == '').sum():,}")

    g.to_file(OUT_SHP, driver="ESRI Shapefile", encoding="utf-8")
    base = OUT_SHP[:-4]
    pd.concat(conflicts).to_csv(base + "_conflictos_v16.csv", index=False)
    pend = g.loc[(g["type"] == 1) & ((g["src_c1"] == "") | (g["src_c2"] == "")),
                 ["reach_id", "v16_id", "x", "y", "Country", "region", "VPU", "src_c1", "src_c2"]]
    pend.to_csv(base + "_sin_COMID_tipo1.csv", index=False)
    log(f"\nGuardado: {OUT_SHP}")
    log(f"Tramos de río sin algún COMID: {len(pend):,} | tiempo {(time.time()-T0)/60:.1f} min")
    for s in ["src_c1", "src_c2"]:
        log(f"  {s}: {g[s].replace('', '—').value_counts().to_dict()}")


if __name__ == "__main__":
    main()
