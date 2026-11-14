# Revisa grilla, variable y fechas de 2024.nc, 2025.nc y 2026.nc (tarda segundos)
import netCDF4, numpy as np, pandas as pd

LAT, LON = -0.175, 42.625      # punto de ejemplo (Jubba, Somalia)
for y in ("2024", "2025", "2026"):
    p = rf"F:\GloFAS_Retrospective\{y}.nc"
    with netCDF4.Dataset(p) as nc:
        tn = "valid_time" if "valid_time" in nc.variables else "time"
        var = next(n for n in ("dis24", "avg_dis") if n in nc.variables)
        v, t = nc.variables[var], nc.variables[tn]
        d = pd.DatetimeIndex(netCDF4.num2date(t[:], t.units, only_use_cftime_datetimes=False,
                                              only_use_python_datetimes=True))
        lat, lon = nc.variables["latitude"][:], nc.variables["longitude"][:]
        i, j = np.abs(lat - LAT).argmin(), np.abs(lon - LON).argmin()
        print(f"\n{y}: var={var} dims={v.dimensions} shape={v.shape} units={getattr(v, 'units', '?')}")
        print(f"  tiempo: {d[0]} -> {d[-1]} ({len(d)} pasos)")
        print(f"  lat {lat[0]:.3f}..{lat[-1]:.3f} ({len(lat)})  lon {lon[0]:.3f}..{lon[-1]:.3f} ({len(lon)})")
        print("  atributos:", {k: getattr(v, k) for k in v.ncattrs()})
        print(f"  primeros 3 dias en ({lat[i]:.3f}, {lon[j]:.3f}):", np.asarray(v[0:3, i, j]).ravel())
        print(f"  ultimos 3 dias:", np.asarray(v[-3:, i, j]).ravel())
