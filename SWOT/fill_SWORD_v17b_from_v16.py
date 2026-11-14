"""
fill_SWORD_v17b_from_v16.py   (PASO 3 de 3: después de assign_COMIDs_SWORD_v17b.py)
Orden de corrida:
  1. assign_fields_SWORD_v17b.py   -> SWORD_v17b.shp          (todo espacial)
  2. assign_COMIDs_SWORD_v17b.py   -> SWORD_v17b_COMIDs.shp   (COMID: espacial -> herencia -> topología)
  3. fill_SWORD_v17b_from_v16.py   -> SWORD_v17b_final.shp    (solo campos de ubicación que sigan vacíos)
NOTA: este script ya NO toca COMID_v1 ni COMID_v2 (lo de abajo sobre COMID es histórico).
---------------------------
Completa los campos que quedaron vacíos en SWORD_v17b.shp (asignación espacial fallida,
sobre todo en costas) usando la información de la v16 (world_SWORD_reaches_total.shp).

Solo rellena valores FALTANTES; nunca reemplaza un valor que la asignación espacial sí encontró.
Faltante = vacío/NaN en campos de texto; 0 o vacío en VPU, COMID_v1 y COMID_v2.

Orden de relleno (se aplica el primero que tenga dato, campo por campo):
  1  v16 equivalente 1:1   -> v16_id (tabla oficial de traducción, mismo tramo)
  2  v16 dominante         -> tramos con límites cambiados: el reach v16 que más cubre al nuevo
                              (columna "dominant reach" de la tabla de traducción)
  3  v16 más cercano       -> tramos sin equivalente: el reach v16 con centroide más cercano
                              (x, y de ambos SWORD), a menos de MAX_DIST_KM
  4  vecino topológico     -> tramo v17b aguas arriba/abajo (rch_id_up / rch_id_dn) que ya tenga
                              el campo (valor más frecuente); se repite hasta que no haya cambios

Los pasos 3 y 4 solo rellenan campos de ubicación (Country, State, region, VPU, KG_*).
COMID_v1 y COMID_v2 solo se toman del MISMO tramo (pasos 1 y 2): el COMID de un tramo vecino
es distinto en la mayoría de los casos. Los COMID que sigan en 0 se listan en un CSV aparte.

Campo de control añadido:
  fill_src  por tramo, el paso de mayor número usado en cualquiera de sus campos
            (0 = todo vino de la asignación espacial; 1, 2, 3, 4 = ver arriba)

Uso:
  python fill_SWORD_v17b_from_v16.py
"""
from __future__ import annotations

import glob
import os

import numpy as np
import pandas as pd
import geopandas as gpd

# =========================
# RUTAS
# =========================
V17_SHP    = r"F:\GEOGloWS\SWOT_Intersection\SWORD_v17b_COMIDs.shp"   # salida de assign_COMIDs_SWORD_v17b.py
V16_SHP    = r"F:\GEOGloWS\SWOT_Intersection\world_SWORD_reaches_total.shp"
TRANSL_DIR = r"F:\GEOGloWS\SWOT_Intersection\SWORD_v17b_to_v16_Translation"
OUT_SHP    = r"F:\GEOGloWS\SWOT_Intersection\SWORD_v17b_final.shp"

MAX_DIST_KM = 10.0     # paso 3: distancia máxima entre centroides
MAX_ITER    = 50       # paso 4: pasadas máximas por la red

TEXT_FIELDS = ["Country", "State", "region", "KG_Class1", "KG_Class2", "KG_Class3"]
NUM_FIELDS  = ["VPU", "COMID_v1", "COMID_v2"]
FIELDS      = TEXT_FIELDS + NUM_FIELDS
# Campos de ubicación: se pueden tomar de un tramo vecino (pasos 3 y 4).
# Los COMID NO: un tramo vecino casi siempre cae en otra subcuenca de GEOGLOWS
# (en pruebas, el COMID del vecino coincide solo en 17-54 % de los casos).
LOC_FIELDS  = TEXT_FIELDS + ["VPU"]
# Este script SOLO completa campos de ubicación. Los COMID los asigna assign_COMIDs_SWORD_v17b.py
# (espacial -> herencia -> topología) y aquí no se tocan.
FIELDS      = LOC_FIELDS


def missing(s: pd.Series, numeric: bool) -> pd.Series:
    if numeric:
        v = pd.to_numeric(s, errors="coerce")
        return v.isna() | (v == 0)
    return s.isna() | (s.astype(str).str.strip().isin(["", "nan", "None"]))


def fill_from(g: pd.DataFrame, src: pd.DataFrame, key: str, step: int, fields=FIELDS) -> None:
    """Rellena g[campo] faltante con src[campo] (src indexado por v16 reach_id) vía g[key]."""
    for c in fields:
        num = c in NUM_FIELDS
        m = missing(g[c], num) & g[key].isin(src.index)
        if not m.any():
            continue
        vals = src.loc[g.loc[m, key], c].values
        ok = ~missing(pd.Series(vals), num).values
        idx = g.index[m][ok]
        g.loc[idx, c] = vals[ok]
        g.loc[idx, "fill_src"] = np.maximum(g.loc[idx, "fill_src"], step)
        if len(idx):
            print(f"    paso {step} {c:<9}: {len(idx):,}", flush=True)


def nearest_v16(g: pd.DataFrame, v16: pd.DataFrame, need: pd.Series) -> pd.Series:
    """reach v16 más cercano por centroide (km aprox. en esfera) para los tramos 'need'."""
    from scipy.spatial import cKDTree

    def xyz(lon, lat):
        lon, lat = np.radians(lon), np.radians(lat)
        return np.c_[np.cos(lat) * np.cos(lon), np.cos(lat) * np.sin(lon), np.sin(lat)]

    tree = cKDTree(xyz(v16["x"].values, v16["y"].values))
    d, i = tree.query(xyz(g.loc[need, "x"].values, g.loc[need, "y"].values))
    d_km = d * 6371.0
    out = pd.Series(0, index=g.index, dtype="int64")
    ok = d_km <= MAX_DIST_KM
    out.loc[g.index[need][ok]] = v16.index.values[i[ok]]
    return out


def fill_topology(g: pd.DataFrame) -> None:
    pos = pd.Series(np.arange(len(g)), index=g["reach_id"].values)
    rows = []
    for col in ["rch_id_up", "rch_id_dn"]:
        lst = g[col].fillna("").astype(str).str.split()
        e = pd.DataFrame({"i": np.repeat(np.arange(len(g)), lst.str.len()), "r": np.concatenate(lst.values)})
        e = e[e["r"].str.isdigit()]
        e["j"] = pos.reindex(e["r"].astype("int64").values).values
        rows.append(e.dropna(subset=["j"]))
    E = pd.concat(rows)[["i", "j"]].astype("int64")
    E = pd.concat([E, E.rename(columns={"i": "j", "j": "i"})]).drop_duplicates()   # red no dirigida
    for c in LOC_FIELDS:
        num = c in NUM_FIELDS
        total = 0
        for _ in range(MAX_ITER):
            miss = missing(g[c], num).values
            if not miss.any():
                break
            sel = E[miss[E["i"].values] & ~miss[E["j"].values]]
            if sel.empty:
                break
            vals = g[c].values[sel["j"].values]
            best = (pd.DataFrame({"i": sel["i"].values, "v": vals})
                    .groupby(["i", "v"]).size().reset_index(name="n")
                    .sort_values(["i", "n"], ascending=[True, False]).drop_duplicates("i"))
            idx = g.index[best["i"].values]
            g.loc[idx, c] = best["v"].values
            g.loc[idx, "fill_src"] = np.maximum(g.loc[idx, "fill_src"], 4)
            total += len(idx)
        if total:
            print(f"    paso 4 {c:<9}: {total:,}", flush=True)


def report(g: pd.DataFrame, title: str) -> None:
    print(title)
    for c in FIELDS:
        print(f"  {c:<9} faltantes: {missing(g[c], c in NUM_FIELDS).sum():,}")


def main():
    import pyogrio

    print("Leyendo SWORD v17b ...", flush=True)
    g = gpd.read_file(V17_SHP)
    g["reach_id"] = g["reach_id"].astype("int64")
    g["v16_id"] = pd.to_numeric(g.get("v16_id", 0), errors="coerce").fillna(0).astype("int64")
    g["fill_src"] = 0
    report(g, "Antes:")

    print("Leyendo v16 (solo atributos) y tabla de traducción ...", flush=True)
    v16 = pyogrio.read_dataframe(V16_SHP, read_geometry=False, columns=["reach_id", "x", "y"] + FIELDS)
    v16["reach_id"] = v16["reach_id"].astype("int64")
    v16 = v16.drop_duplicates("reach_id").set_index("reach_id")
    t = pd.concat((pd.read_csv(f) for f in glob.glob(os.path.join(TRANSL_DIR, "*_ReachIDs_v17b_vs_v16.csv"))),
                  ignore_index=True)
    t = t.rename(columns={"v17_reach_id": "reach_id", "dominant reach": "dom_id"})
    t = t[["reach_id", "boundary_flag", "dom_id"]].drop_duplicates("reach_id")
    g = g.merge(t, on="reach_id", how="left")
    g["dom_id"] = pd.to_numeric(g["dom_id"], errors="coerce").fillna(0).astype("int64")
    g["boundary_flag"] = g["boundary_flag"].fillna(1).astype(int)

    print("Paso 1: v16 equivalente 1:1", flush=True)
    g["_k1"] = np.where(g["boundary_flag"] == 0, g["v16_id"], 0)
    fill_from(g, v16, "_k1", 1)

    print("Paso 2: v16 dominante (límites cambiados)", flush=True)
    fill_from(g, v16, "dom_id", 2)

    print("Paso 3: v16 más cercano", flush=True)
    need = pd.concat([missing(g[c], c in NUM_FIELDS) for c in LOC_FIELDS], axis=1).any(axis=1)
    if need.any():
        g["_k3"] = nearest_v16(g, v16, need)
        fill_from(g, v16, "_k3", 3, LOC_FIELDS)

    print("Paso 4: vecinos topológicos", flush=True)
    fill_topology(g)

    g = g.drop(columns=[c for c in ["_k1", "_k3", "boundary_flag", "dom_id"] if c in g.columns])
    for c in NUM_FIELDS:
        g[c] = pd.to_numeric(g[c], errors="coerce").fillna(0).astype("int64")
    report(g, "Después:")
    print("fill_src:", g["fill_src"].value_counts().sort_index().to_dict())

    g.to_file(OUT_SHP, driver="ESRI Shapefile", encoding="utf-8")
    print(f"Guardado: {OUT_SHP}")
    pass


if __name__ == "__main__":
    main()
