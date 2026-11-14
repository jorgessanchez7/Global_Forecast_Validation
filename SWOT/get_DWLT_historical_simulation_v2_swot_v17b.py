"""
get_DWLT_historical_simulation_v2_swot_v17b.py
----------------------------------------------
Igual que get_DWLT_historical_simulation_v2.py (geoglows.bias.correct_historical), pero para:
  Estaciones  F:\\GEOGloWS\\SWOT_Intersection\\SWOT_Stations_v17b.csv   (reach_id v17b, COMID_v2)
  Observados  F:\\GEOGloWS\\04_Observed_Satellite_Water_Levels\\SWOT_shp\\{reach_id}.csv
              -> solo observaciones good == 1, media diaria de "Water Level (m)"
  Simulados   F:\\GEOGloWS\\01_Simulated_Values\\swot_v2\\{COMID_v2}.csv
  Salida      F:\\GEOGloWS\\03_Transformed_Data\\swot_v2\\{reach_id}-{COMID_v2}_WL.csv

Además corre en paralelo y escribe un log por tramo (_log_DWLT.csv en la carpeta de salida)
con el estado y el error, para saber qué tramos fallaron y por qué.

Uso
  python get_DWLT_historical_simulation_v2_swot_v17b.py
"""
import os
import warnings
from multiprocessing import Pool

import geoglows
import pandas as pd

warnings.filterwarnings('ignore')

STATIONS = r'F:\GEOGloWS\SWOT_Intersection\SWOT_Stations_v17b.csv'
OBS_DIR  = r'F:\GEOGloWS\04_Observed_Satellite_Water_Levels\SWOT_shp'
SIM_DIR  = r'F:\GEOGloWS\01_Simulated_Values\swot_v2'
OUT_DIR  = r'F:\GEOGloWS\03_Transformed_Data\swot_v2'
WORKERS  = 8


def process(args):
	id, comid = args
	try:
		# Observed Data (solo observaciones de buena calidad)
		df = pd.read_csv(os.path.join(OBS_DIR, '{0}.csv'.format(id)), usecols=['Datetime', 'Water Level (m)', 'good'])
		df = df[df['good'] == 1].drop(columns='good')
		df.index = pd.to_datetime(df.pop('Datetime'))
		observed_df = df.groupby(df.index.strftime("%Y-%m-%d")).mean()
		observed_df.index = pd.to_datetime(observed_df.index)
		if observed_df.empty:
			return id, comid, 0, 'sin_obs_validas', ''

		min_value = observed_df[observed_df.columns[0]].min()
		if min_value >= 0:
			min_value = 0
		observed_adjusted = observed_df - min_value

		# Simulated Data
		simulated_df = pd.read_csv(os.path.join(SIM_DIR, '{}.csv'.format(comid)), index_col=0)
		simulated_df[simulated_df < 0] = 0
		simulated_df.index = pd.to_datetime(simulated_df.index)
		simulated_df = simulated_df.loc[simulated_df.index >= pd.to_datetime("1941-01-01")]

		# Bias Corrected Simulation (DWLT)
		corrected_df = geoglows.bias.correct_historical(simulated_df, observed_adjusted)
		corrected_df = corrected_df + min_value
		corrected_df.to_csv(os.path.join(OUT_DIR, '{0}-{1}_WL.csv'.format(id, comid)))
		return id, comid, len(observed_df), 'ok', ''

	except Exception as e:
		return id, comid, None, 'error', '{0}: {1}'.format(type(e).__name__, e)[:300]


if __name__ == '__main__':
	stations_pd = pd.read_csv(STATIONS)
	stations_pd = stations_pd[stations_pd['COMID_v2'] != 0]
	obs_ids = {int(f[:-4]) for f in os.listdir(OBS_DIR) if f.endswith('.csv') and f[:-4].isdigit()}
	stations_pd = stations_pd[stations_pd['reach_id'].isin(obs_ids)]
	pairs = list(zip(stations_pd['reach_id'], stations_pd['COMID_v2']))
	print('Tramos a procesar: {0:,}'.format(len(pairs)), flush=True)

	os.makedirs(OUT_DIR, exist_ok=True)
	log = []
	with Pool(WORKERS) as pool:
		for i, r in enumerate(pool.imap_unordered(process, pairs, chunksize=50), 1):
			log.append(r)
			if i % 5000 == 0:
				print('  {0:,} / {1:,}'.format(i, len(pairs)), flush=True)

	log = pd.DataFrame(log, columns=['reach_id', 'COMID_v2', 'n_obs', 'status', 'error'])
	log.to_csv(os.path.join(OUT_DIR, '_log_DWLT.csv'), index=False)
	print(log['status'].value_counts().to_string())
	print(log.loc[log['status'] == 'error', 'error'].value_counts().head(10).to_string())
