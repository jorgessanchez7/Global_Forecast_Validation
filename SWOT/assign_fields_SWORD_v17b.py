"""
assign_fields_SWORD_v17b.py
---------------------------
Crea el shapefile de tramos SWORD v17b con los mismos campos que se asignaron a la v16:

    Country, State, region, VPU, COMID_v1, COMID_v2, SWOTRegion, KG_Class1, KG_Class2, KG_Class3

Todos los campos se asignan de nuevo con las capas espaciales (nada se hereda de la v16),
con la misma lógica de los scripts originales:
    SWOTRegion -> región del archivo SWORD v17b de origen (af, as, eu, na, oc, sa)
    Country    -> assign_country.py            (punto representativo dentro del país)
    State      -> assign_state.py              (within; si no, estado más cercano <= 10 km)
    region/VPU -> assign_region_and_VPU.py     (tramo completamente dentro del polígono)
    COMID_v1   -> assign_COMID_v1.py           (subcuenca v1 con mayor longitud de intersección)
    COMID_v2   -> assign_COMID_v2.py           (subcuenca v2 con mayor longitud de intersección)
    KG_*       -> assign_Climate_Classes.py + assign_Missing_Climate_Classes.py (1 km, luego 11 km)

Campo de control:
    v16_id     reach_id v16 equivalente según la tabla oficial de traducción (0 si no hay)

Entrada SWORD v17b: el shapefile oficial viene partido por cuenca HydroBASINS nivel 2
(shp/{REGION}/{reg}_sword_reaches_hbXX_v17b.shp). El script busca en todas las subcarpetas
de SWORD17_DIR y une los archivos. También acepta los GeoPackage por región.

Uso:
    python assign_fields_SWORD_v17b.py
"""
from __future__ import annotations

import os
import glob
import time
import warnings
from pathlib import Path

import numpy as np
import pandas as pd
import geopandas as gpd

warnings.filterwarnings("ignore")

# =========================
# RUTAS (ajusta si hace falta)
# =========================
SWORD17_DIR = r"F:\GEOGloWS\SWOT_Intersection\SWORD_v17b_shp"   # AF, AS, EU, NA, OC, SA (se buscan subcarpetas)
TRANSL_DIR  = r"F:\GEOGloWS\SWOT_Intersection\SWORD_v17b_to_v16_Translation"   # *_ReachIDs_v17b_vs_v16.csv

COUNTRIES_SHP = r"F:\Countries_SHP\mapamundi.shp"             # campo NAME
COUNTRIES_DIR = r"F:\Countries_SHP"                           # carpetas por país con *_1.shp (NAME_1)
REGIONS_V1    = r"F:\GEOGloWS\v1\all_boundaries_simplified.shp"   # campo Region
VPU_V2        = r"F:\GEOGloWS\v2\all_boundaries_simplified.shp"   # campo vpu_code
CATCH_V1_ROOT = r"F:\GEOGloWS\SWOT_Intersection\v1"           # {region}\{region}-geoglows-swot-catchments.shp
CATCH_V2_ROOT = r"F:\GEOGloWS\SWOT_Intersection\v2"           # {centena}\catchments_vpu_{vpu}.shp
KOPPEN_1KM    = r"F:\GEOGloWS\Koeppen-Geiger\koppen_geiger\1991_2020\1_km\Koppen_Geiger_Class3.shp"
KOPPEN_11KM   = r"F:\GEOGloWS\Koeppen-Geiger\koppen_geiger\1991_2020\11_km\Koppen_Geiger_Class3.shp"

OUT_SHP  = r"F:\GEOGloWS\SWOT_Intersection\SWORD_v17b.shp"

FIELDS = ["Country", "State", "region", "VPU", "COMID_v1", "COMID_v2",
          "SWOTRegion", "KG_Class1", "KG_Class2", "KG_Class3"]
METRIC_CRS = "EPSG:3857"      # como en assign_COMID_v1/v2.py
AREA_CRS   = "EPSG:6933"      # como en assign_Climate_Classes.py
NEAR_CRS   = "EPSG:3395"      # como en assign_state.py


# =========================
# 1. Lectura
# =========================
def read_sword17(folder: str) -> gpd.GeoDataFrame:
    files = sorted(glob.glob(os.path.join(folder, "**", "*_sword_reaches_*v17b.shp"), recursive=True))
    if not files:
        files = sorted(glob.glob(os.path.join(folder, "**", "*_sword_reaches_v17b.gpkg"), recursive=True))
    if not files:
        raise FileNotFoundError(f"No encontré *_sword_reaches_*v17b.shp ni .gpkg en {folder}")
    parts = []
    for f in files:
        g = gpd.read_file(f)
        g["SWOTRegion"] = Path(f).name[:2].lower()
        parts.append(g)
    g = pd.concat(parts, ignore_index=True)
    g = gpd.GeoDataFrame(g, geometry="geometry", crs=parts[0].crs)
    g["reach_id"] = g["reach_id"].astype("int64")
    dup = g["reach_id"].duplicated().sum()
    if dup:
        print(f"  Aviso: {dup} reach_id duplicados entre archivos; se conserva el primero", flush=True)
        g = g.drop_duplicates("reach_id").reset_index(drop=True)
    print(f"  {len(files)} archivos | {len(g):,} tramos | {g['SWOTRegion'].value_counts().to_dict()}", flush=True)
    return g


def read_translation(folder: str) -> pd.DataFrame:
    files = glob.glob(os.path.join(folder, "*_ReachIDs_v17b_vs_v16.csv"))
    if not files:
        raise FileNotFoundError(f"No encontré *_ReachIDs_v17b_vs_v16.csv en {folder}")
    t = pd.concat((pd.read_csv(f, usecols=["v17_reach_id", "v16_reach_id"]) for f in files), ignore_index=True)
    t = t.rename(columns={"v17_reach_id": "reach_id", "v16_reach_id": "v16_id"}).astype("int64")
    return t.drop_duplicates("reach_id")


# =========================
# 3. Asignación espacial (misma lógica que los scripts v16)
# =========================
def assign_country(p: gpd.GeoDataFrame) -> pd.Series:
    countries = gpd.read_file(COUNTRIES_SHP)[["NAME", "geometry"]]
    pts = p[["geometry"]].to_crs(countries.crs)
    pts["geometry"] = pts.geometry.representative_point()
    j = gpd.sjoin(pts, countries, how="left", predicate="within")
    return j[~j.index.duplicated()]["NAME"]


def _country_folder(name: str) -> str:
    specials = {"South Georgia and the South Sand": "South_Georgia_and_the_South_Sandwich_Islands",
                "United States Minor Outlying Isl": "United_States_Minor_Outlying_Islands"}
    if name in specials:
        return specials[name]
    return name.replace(" ", "_").replace(",", "-").replace(".", "-")


def assign_state(p: gpd.GeoDataFrame) -> pd.Series:
    from unidecode import unidecode
    out = pd.Series(np.nan, index=p.index, dtype=object)
    for country in sorted(p["Country"].dropna().unique()):
        shp = glob.glob(os.path.join(COUNTRIES_DIR, _country_folder(country), "*_1.shp"))
        if not shp:
            continue
        states = gpd.read_file(shp[0])
        if "NAME_1" not in states.columns:
            continue
        sub = p[p["Country"] == country][["geometry"]].to_crs(states.crs)
        sub["geometry"] = sub.geometry.representative_point()
        j = gpd.sjoin(sub, states[["NAME_1", "geometry"]], how="left", predicate="within")
        j = j[~j.index.duplicated()]["NAME_1"]
        pend = j[j.isna()].index
        if len(pend):
            nj = gpd.sjoin_nearest(sub.loc[pend].to_crs(NEAR_CRS), states[["NAME_1", "geometry"]].to_crs(NEAR_CRS),
                                   how="left", max_distance=10_000)
            nj = nj[~nj.index.duplicated()]["NAME_1"]
            j.loc[pend] = nj.reindex(pend)
        out.loc[j.index] = j.apply(lambda x: unidecode(x) if isinstance(x, str) else x)
    return out


def assign_within(p: gpd.GeoDataFrame, poly_path: str, field: str) -> pd.Series:
    poly = gpd.read_file(poly_path)[[field, "geometry"]]
    j = gpd.sjoin(p[["geometry"]].to_crs(poly.crs), poly, how="left", predicate="within")
    return j[~j.index.duplicated()][field]


def _longest_intersection(riv: gpd.GeoDataFrame, catch: gpd.GeoDataFrame, id_col: str) -> pd.Series:
    """0 si no intersecta; id si intersecta 1; id de mayor longitud si intersecta 2+ (como v16)."""
    out = pd.Series(0, index=riv.index, dtype="int64")
    catch = catch[catch.geometry.notna()].copy()
    bad = ~catch.geometry.is_valid
    if bad.any():
        catch.loc[bad, "geometry"] = catch.loc[bad, "geometry"].buffer(0)
    catch = catch.to_crs(riv.crs)
    pairs = gpd.sjoin(riv[["geometry"]], catch[[id_col, "geometry"]], how="inner", predicate="intersects")
    if pairs.empty:
        return out
    n = pairs.groupby(level=0).size()
    one = pairs[pairs.index.isin(n[n == 1].index)]
    out.loc[one.index] = pd.to_numeric(one[id_col], errors="coerce").fillna(0).astype("int64").values
    multi = pairs[pairs.index.isin(n[n >= 2].index)]
    if len(multi):
        rg = riv.to_crs(METRIC_CRS).geometry
        cg = catch.to_crs(METRIC_CRS).geometry
        lens = [rg.loc[i].intersection(cg.loc[c]).length for i, c in zip(multi.index, multi["index_right"])]
        m = multi.assign(L=lens).reset_index().rename(columns={"index": "rid"})
        rid_col = m.columns[0]
        best = m.sort_values([rid_col, "L"], ascending=[True, False]).drop_duplicates(rid_col).set_index(rid_col)
        out.loc[best.index] = pd.to_numeric(best[id_col], errors="coerce").fillna(0).astype("int64").values
    return out


def assign_comid_v1(p: gpd.GeoDataFrame) -> pd.Series:
    out = pd.Series(0, index=p.index, dtype="int64")
    for reg in sorted(p["region"].dropna().unique()):
        f = os.path.join(CATCH_V1_ROOT, str(reg), f"{reg}-geoglows-swot-catchments.shp")
        if not os.path.exists(f):
            print(f"    v1: no existe {f}", flush=True); continue
        catch = gpd.read_file(f)
        col = next(c for c in catch.columns if c.lower() in ("comid", "drainlnid"))
        sub = p[p["region"] == reg]
        out.loc[sub.index] = _longest_intersection(sub, catch, col)
    return out


def assign_comid_v2(p: gpd.GeoDataFrame) -> pd.Series:
    out = pd.Series(0, index=p.index, dtype="int64")
    vpus = pd.to_numeric(p["VPU"], errors="coerce").fillna(0).astype(int)
    for vpu in sorted(v for v in vpus.unique() if v > 0):
        f = os.path.join(CATCH_V2_ROOT, str((vpu // 100) * 100), f"catchments_vpu_{vpu}.shp")
        if not os.path.exists(f):
            print(f"    v2: no existe {f}", flush=True); continue
        catch = gpd.read_file(f)
        col = next(c for c in catch.columns if c.lower() == "linkno")
        sub = p[vpus == vpu]
        out.loc[sub.index] = _longest_intersection(sub, catch, col)
    return out


def _koppen_dominant(p: gpd.GeoDataFrame, path: str) -> pd.DataFrame:
    kg = gpd.read_file(path, bbox=tuple(p.to_crs("EPSG:4326").total_bounds))
    kg = kg[["Class_1", "Class_2", "Class_3", "geometry"]]
    r = p[["geometry"]].to_crs(AREA_CRS).assign(uid=p.index)
    inter = gpd.overlay(r, kg.to_crs(AREA_CRS), how="intersection")
    if inter.empty:
        return pd.DataFrame(columns=["KG_Class1", "KG_Class2", "KG_Class3"])
    inter["L"] = inter.geometry.length
    best = inter.loc[inter.groupby("uid")["L"].idxmax()].set_index("uid")
    return best.rename(columns={"Class_1": "KG_Class1", "Class_2": "KG_Class2",
                                "Class_3": "KG_Class3"})[["KG_Class1", "KG_Class2", "KG_Class3"]]


def assign_koppen(p: gpd.GeoDataFrame) -> pd.DataFrame:
    out = pd.DataFrame(index=p.index, columns=["KG_Class1", "KG_Class2", "KG_Class3"], dtype=object)
    k1 = _koppen_dominant(p, KOPPEN_1KM)
    out.loc[k1.index] = k1.values
    miss = out["KG_Class3"].isna()
    if miss.any():
        k11 = _koppen_dominant(p[miss], KOPPEN_11KM)
        out.loc[k11.index] = k11.values
    return out


def spatial_assign(p: gpd.GeoDataFrame) -> gpd.GeoDataFrame:
    steps = [
        ("Country", lambda: assign_country(p)),
        ("State", lambda: assign_state(p)),
        ("region", lambda: assign_within(p, REGIONS_V1, "Region")),
        ("VPU", lambda: assign_within(p, VPU_V2, "vpu_code")),
        ("COMID_v1", lambda: assign_comid_v1(p)),
        ("COMID_v2", lambda: assign_comid_v2(p)),
    ]
    for name, fn in steps:
        t0 = time.time()
        p[name] = fn().reindex(p.index)
        print(f"  {name}: {time.time()-t0:.0f} s", flush=True)
    t0 = time.time()
    kg = assign_koppen(p)
    p[kg.columns] = kg
    print(f"  Koppen: {time.time()-t0:.0f} s", flush=True)
    return p


# =========================
# MAIN
# =========================
def main():
    print("Leyendo SWORD v17b ...", flush=True)
    g = read_sword17(SWORD17_DIR)
    t = read_translation(TRANSL_DIR)
    g = g.merge(t, on="reach_id", how="left")
    g["v16_id"] = g["v16_id"].fillna(0).astype("int64")

    print("Asignación espacial ...", flush=True)
    g = spatial_assign(g)

    # tipos como en la v16
    g["VPU"] = pd.to_numeric(g["VPU"], errors="coerce").fillna(0).astype("int64")
    for c in ["COMID_v1", "COMID_v2"]:
        g[c] = pd.to_numeric(g[c], errors="coerce").fillna(0).astype("int64")
    for c in ["Country", "State", "region", "SWOTRegion", "KG_Class1", "KG_Class2", "KG_Class3"]:
        g[c] = g[c].astype(object)

    g.to_file(OUT_SHP, driver="ESRI Shapefile", encoding="utf-8")
    print(f"\nGuardado: {OUT_SHP}")
    print(f"Tramos: {len(g):,} | con v16_id: {(g['v16_id'] != 0).sum():,}")
    for c in FIELDS:
        v = g[c]
        n = (v.notna() & (v.astype(str) != "0") & (v.astype(str) != "")).sum()
        print(f"  {c:<10} con valor: {n:,}")


if __name__ == "__main__":
    main()
