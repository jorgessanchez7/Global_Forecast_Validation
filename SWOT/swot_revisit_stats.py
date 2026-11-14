"""
swot_revisit_stats.py
---------------------
Frecuencia de observación SWOT por tramo (SWORD v17b) y muestra disponible para entrenar y
evaluar la asimilación en el pronóstico.

Entrada
  F:\\SWOT\\swot_reach_observations.parquet      (build_swot_timeseries.py)
  F:\\GEOGloWS\\SWOT_Intersection\\SWORD_v17b_final.shp   (opcional: x, y, type para el resumen)

Qué calcula por tramo
  Calendario nominal (geometría de la órbita científica, repetición P = 20.86455 d)
    n_pass            pases que observan el tramo (con >= MIN_PASS_OBS observaciones)
    passes            lista de pases
    gap_nom_max       mayor hueco del calendario dentro de un ciclo (días)
    next_obs_nominal  próxima pasada prevista después de --ref-date
  Observaciones válidas (filtro de calidad igual que build_swot_timeseries.py, órbita científica)
    n_obs_sci, n_valid_sci, frac_valid, valid_per_year
    gap_med, gap_p90, gap_max      huecos reales entre observaciones válidas (días)
  Muestra para la asimilación
    n_valid_train     obs válidas antes de FC_START (para entrenar con la retrospectiva)
    n_pairs_train     pares consecutivos con hueco <= MAX_LAG_D (estiman la persistencia del error)
    n_valid_eval      obs válidas en [FC_START, FC_END + 15 d] (verifican los pronósticos)
    n_valid_calval    obs válidas de la fase Cal/Val (órbita de 1 día, mar-jul 2023)
    age_med_eval      mediana, sobre los pronósticos diarios FC_START..FC_END, de la edad (días)
                      de la última obs disponible en t0 (solo obs con t <= t0 - LATENCY_D)
    frac_age_le7/14/21  fracción de pronósticos con esa edad <= 7, 14, 21 días

Salidas
  F:\\SWOT\\revisit\\swot_revisit_por_tramo.csv
  F:\\SWOT\\revisit\\swot_revisit_resumen.txt

Uso
  python swot_revisit_stats.py
  python swot_revisit_stats.py --latency 3 --fc-start 2025-06-01 --fc-end 2026-09-30
"""
from __future__ import annotations

import argparse
from pathlib import Path

import numpy as np
import pandas as pd

OBS_PARQ  = Path(r"F:\SWOT\swot_reach_observations.parquet")
SWORD_SHP = Path(r"F:\GEOGloWS\SWOT_Intersection\SWORD_v17b_final.shp")
OUT_DIR   = Path(r"F:\SWOT\revisit")

P_DAYS           = 20.86455                 # repetición de la órbita científica
T_REF            = pd.Timestamp("2023-07-21")
CALVAL_MIN_CYCLE = 400                      # ciclos >= 400 = fase Cal/Val (órbita de 1 día)
MAX_LAG_D        = 25.0
MIN_PASS_OBS     = 3
COLLAPSE_D       = 0.5                      # obs del mismo tramo a < 12 h se cuentan como una


def quality_mask(df: pd.DataFrame) -> pd.Series:
    return ((df["reach_q"] <= 1) & (df["dark_frac"] <= 0.5)
            & (df["xovr_cal_q"] <= 1) & (df["ice_clim_f"] == 0))


def days(t) -> np.ndarray:
    return ((pd.to_datetime(t) - T_REF) / pd.Timedelta(days=1)).to_numpy(dtype="float64")


def nominal_schedule(s: pd.DataFrame, ref_date: pd.Timestamp) -> pd.DataFrame:
    """Fase media de cada (tramo, pase) dentro del ciclo -> huecos nominales y próxima pasada."""
    ph = days(s["datetime"]) % P_DAYS
    ang = 2 * np.pi * ph / P_DAYS
    tmp = pd.DataFrame({"reach_id": s["reach_id"].to_numpy(), "pass": s["pass"].to_numpy(),
                        "c": np.cos(ang), "s": np.sin(ang)})
    rp = tmp.groupby(["reach_id", "pass"], sort=False).agg(
        c=("c", "mean"), s=("s", "mean"), n=("c", "size")).reset_index()
    rp = rp[rp["n"] >= MIN_PASS_OBS].copy()
    rp["phase"] = (np.arctan2(rp["s"], rp["c"]) % (2 * np.pi)) * P_DAYS / (2 * np.pi)
    rp = rp.sort_values(["reach_id", "phase"])
    g = rp.groupby("reach_id")["phase"]
    nxt, first = g.shift(-1), g.transform("first")
    rp["gap"] = np.where(nxt.isna(), first + P_DAYS - rp["phase"], nxt - rp["phase"])
    t_now = days([ref_date])[0]
    k = np.floor((t_now - rp["phase"]) / P_DAYS) + 1
    rp["next"] = T_REF + pd.to_timedelta(k * P_DAYS + rp["phase"], unit="D")
    rp["pass_s"] = rp["pass"].astype(str)
    out = rp.groupby("reach_id").agg(
        n_pass=("pass", "size"), passes=("pass_s", " ".join),
        gap_nom_max=("gap", "max"), next_obs_nominal=("next", "min"))
    return out


def age_stats(v: pd.DataFrame, fc_start, fc_end, latency) -> pd.DataFrame:
    """Edad de la última obs disponible en cada t0 diario (obs con t <= t0 - latencia)."""
    td = days(pd.date_range(fc_start, fc_end, freq="D"))
    usable = td - latency
    rid, tt = v["reach_id"].to_numpy(), v["t"].to_numpy()
    cut = np.flatnonzero(np.diff(rid)) + 1
    starts, ends = np.r_[0, cut], np.r_[cut, len(rid)]
    rows = np.empty((len(starts), 4))
    for i, (a, b) in enumerate(zip(starts, ends)):
        x = tt[a:b]
        j = np.searchsorted(x, usable, side="right") - 1
        age = np.where(j >= 0, td - x[np.clip(j, 0, None)], np.inf)
        rows[i] = [np.median(age), (age <= 7).mean(), (age <= 14).mean(), (age <= 21).mean()]
    out = pd.DataFrame(rows, columns=["age_med_eval", "frac_age_le7", "frac_age_le14", "frac_age_le21"],
                       index=pd.Index(rid[starts], name="reach_id"))
    out["age_med_eval"] = out["age_med_eval"].replace(np.inf, np.nan)
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--obs", default=str(OBS_PARQ))
    ap.add_argument("--sword", default=str(SWORD_SHP))
    ap.add_argument("--out-dir", default=str(OUT_DIR))
    ap.add_argument("--latency", type=float, default=4.0, help="días entre la pasada y su disponibilidad")
    ap.add_argument("--fc-start", default="2025-06-01")
    ap.add_argument("--fc-end", default="2026-09-30")
    ap.add_argument("--ref-date", default=str(pd.Timestamp.today().normalize().date()))
    a = ap.parse_args()
    fc_start, fc_end, ref_date = pd.Timestamp(a.fc_start), pd.Timestamp(a.fc_end), pd.Timestamp(a.ref_date)
    out = Path(a.out_dir); out.mkdir(parents=True, exist_ok=True)

    print("Leyendo observaciones ...", flush=True)
    d = pd.read_parquet(a.obs, columns=["reach_id", "datetime", "cycle", "pass", "reach_q",
                                        "dark_frac", "xovr_cal_q", "ice_clim_f"])
    d["valid"] = quality_mask(d)
    sci = d["cycle"] < CALVAL_MIN_CYCLE
    s = d[sci]
    print(f"  {len(d):,} obs | ciencia {len(s):,} | Cal/Val {(~sci).sum():,}", flush=True)

    print("Calendario nominal ...", flush=True)
    nom = nominal_schedule(s, ref_date)

    print("Huecos reales ...", flush=True)
    cnt = s.groupby("reach_id").agg(n_obs_sci=("valid", "size"), n_valid_sci=("valid", "sum"))
    cnt["frac_valid"] = cnt["n_valid_sci"] / cnt["n_obs_sci"]
    years = (s["datetime"].max() - s["datetime"].min()).days / 365.25
    v = s.loc[s["valid"], ["reach_id", "datetime"]].copy()
    v["t"] = days(v["datetime"])
    v = v.sort_values(["reach_id", "t"])
    dt = v.groupby("reach_id")["t"].diff()
    v = v[dt.isna() | (dt > COLLAPSE_D)].copy()
    v["gap"] = v.groupby("reach_id")["t"].diff()
    gg = v.groupby("reach_id")["gap"]
    emp = pd.DataFrame({"n_valid_days": v.groupby("reach_id").size(),
                        "gap_med": gg.median(), "gap_p90": gg.quantile(0.9), "gap_max": gg.max()})
    emp["valid_per_year"] = emp["n_valid_days"] / years
    tr = v["datetime"] < fc_start
    ev = (v["datetime"] >= fc_start) & (v["datetime"] <= fc_end + pd.Timedelta(days=15))
    emp["n_valid_train"] = tr.groupby(v["reach_id"]).sum()
    emp["n_pairs_train"] = (tr & (v["gap"] <= MAX_LAG_D)).groupby(v["reach_id"]).sum()
    emp["n_valid_eval"] = ev.groupby(v["reach_id"]).sum()
    cal = d[~sci & d["valid"]].groupby("reach_id").size().rename("n_valid_calval")

    print("Edad de la última observación en cada pronóstico ...", flush=True)
    age = age_stats(v, fc_start, fc_end, a.latency)

    r = nom.join([cnt, emp, cal, age], how="outer")
    for c in ["n_pass", "n_obs_sci", "n_valid_sci", "n_valid_days", "n_valid_train",
              "n_pairs_train", "n_valid_eval", "n_valid_calval"]:
        r[c] = r[c].fillna(0).astype(int)
    if Path(a.sword).exists():
        import pyogrio
        sw = pyogrio.read_dataframe(a.sword, read_geometry=False, columns=["reach_id", "x", "y", "type"])
        sw["reach_id"] = sw["reach_id"].astype("int64")
        r = sw.set_index("reach_id").join(r, how="right")
    r = r.reset_index()
    r.to_csv(out / "swot_revisit_por_tramo.csv", index=False, float_format="%.3f")

    # ---------- resumen ----------
    L = []
    q = lambda x: " | ".join(f"p{int(p*100)} {x.quantile(p):.1f}" for p in [0.1, 0.25, 0.5, 0.75, 0.9])
    rr = r[r["n_valid_sci"] > 0]
    if "type" in rr:
        rr = rr[rr["type"] == 1]
        L.append("Solo tramos de río (type 1) con al menos una obs válida")
    L.append(f"Tramos: {len(rr):,} | periodo ciencia: {years:.2f} años | latencia {a.latency} d | "
             f"pronósticos {fc_start.date()} a {fc_end.date()}")
    L.append("n_pass: " + ", ".join(f"{k}: {n:,}" for k, n in rr["n_pass"].value_counts().sort_index().items()))
    for c, lab in [("gap_nom_max", "hueco nominal máx (d)"), ("frac_valid", "fracción válida"),
                   ("valid_per_year", "obs válidas por año"), ("gap_med", "hueco real mediano (d)"),
                   ("gap_p90", "hueco real p90 (d)"), ("n_valid_train", f"obs válidas antes de {fc_start.date()}"),
                   ("n_pairs_train", f"pares con hueco <= {MAX_LAG_D:.0f} d (entrenamiento)"),
                   ("n_valid_eval", "obs válidas para verificar"), ("age_med_eval", "edad mediana en t0 (d)"),
                   ("frac_age_le14", "fracción de pronósticos con obs de <= 14 d")]:
        L.append(f"{lab:<45} {q(rr[c].dropna())}")
    for k in [10, 20, 30, 50]:
        L.append(f"tramos con n_pairs_train >= {k}: {(rr['n_pairs_train'] >= k).mean()*100:.1f} %")
    L.append(f"tramos con obs Cal/Val (órbita 1 día): {(rr['n_valid_calval'] > 0).sum():,}")
    if "y" in rr:
        band = (np.floor(rr["y"] / 10) * 10).astype(int)
        t = rr.groupby(band).agg(n=("reach_id", "size"), n_pass=("n_pass", "median"),
                                 obs_año=("valid_per_year", "median"), gap_med=("gap_med", "median"),
                                 pares=("n_pairs_train", "median"), edad=("age_med_eval", "median"))
        L.append("\nPor banda de latitud (medianas):\n" + t.round(1).to_string())
    txt = "\n".join(L)
    print("\n" + txt)
    (out / "swot_revisit_resumen.txt").write_text(txt, encoding="utf-8")
    print(f"\nGuardado en {out}")


if __name__ == "__main__":
    main()
