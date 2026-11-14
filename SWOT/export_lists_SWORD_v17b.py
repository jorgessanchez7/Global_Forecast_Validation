"""
export_lists_SWORD_v17b.py
--------------------------
Exporta, a partir de SWORD_v17b_final.shp (solo atributos, sin geometría):

  F:\\GEOGloWS\\SWOT_Intersection\\SWORD_v17b_sin_equivalente_v16.csv
        tramos sin equivalente v16 (v16_id = 0): nunca verificados a mano -> revisar
  F:\\GEOGloWS\\SWOT_Intersection\\SWOT_Stations_v17b.csv
        tabla de asociación reach_id -> COMID_v1, COMID_v2 (reemplaza a SWOT_Stations.csv de la v16)
  C:\\...\\GEOGLOWS_Data_Analysis\\geoglows_v2_drainage_swot_v17b.txt
  C:\\...\\GEOGLOWS_Data_Analysis\\geoglows_v1_drainage_swot_v17b.txt
        COMIDs únicos (> 0) para descargar las simulaciones (columna "comid", como los archivos v16)
"""
import pandas as pd
import pyogrio

IN_SHP   = r"F:\GEOGloWS\SWOT_Intersection\SWORD_v17b_final.shp"
OUT_DIR  = r"F:\GEOGloWS\SWOT_Intersection"
LIST_DIR = r"C:\Users\jsanchez\Documents\github\GEOGLOWS_Data_Analysis"

cols = ["reach_id", "v16_id", "type", "lakeflag", "x", "y", "SWOTRegion", "Country", "State",
        "region", "VPU", "COMID_v1", "src_c1", "COMID_v2", "src_c2"]
d = pyogrio.read_dataframe(IN_SHP, read_geometry=False, columns=cols)
for c in ["reach_id", "v16_id", "VPU", "COMID_v1", "COMID_v2"]:
    d[c] = pd.to_numeric(d[c], errors="coerce").fillna(0).astype("int64")
d[["src_c1", "src_c2"]] = d[["src_c1", "src_c2"]].fillna("")

nov = d[d["v16_id"] == 0]
nov.to_csv(rf"{OUT_DIR}\SWORD_v17b_sin_equivalente_v16.csv", index=False)
print(f"Sin equivalente v16: {len(nov):,} tramos "
      f"(type 1: {(nov['type'] == 1).sum():,}) | src_c2: {nov['src_c2'].replace('', '—').value_counts().to_dict()}")

d[["reach_id", "COMID_v1", "COMID_v2", "type", "lakeflag", "SWOTRegion", "Country", "region", "VPU",
   "src_c1", "src_c2", "v16_id"]].to_csv(rf"{OUT_DIR}\SWOT_Stations_v17b.csv", index=False)
print(f"SWOT_Stations_v17b.csv: {len(d):,} tramos")

for c, name in [("COMID_v2", "geoglows_v2_drainage_swot_v17b.txt"), ("COMID_v1", "geoglows_v1_drainage_swot_v17b.txt")]:
    u = pd.DataFrame({"comid": sorted(d.loc[d[c] > 0, c].unique())})
    u.to_csv(rf"{LIST_DIR}\{name}", index=False)
    print(f"{name}: {len(u):,} COMIDs únicos")
