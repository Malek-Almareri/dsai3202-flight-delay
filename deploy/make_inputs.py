#!/usr/bin/env python3
"""Build the fixed request files from the Phase-1 feature table (July 2022, the deploy split, which never decided anything).

  deploy/sample-request.json      5 real rows: a ready example for anyone calling the endpoint
  evidence/lab10/fixed-inputs.json  500 rows picked by a hash of flight_key, so the same rows come out every time
Usage: python3 deploy/make_inputs.py --features work/features_ts/features_ts.parquet
"""
import argparse, hashlib, json, math
from pathlib import Path
import pandas as pd

CONTRACT = ["carrier", "origin", "dest", "route", "dep_hour", "arr_hour", "day_of_week", "origin_sched_flights_hour",
            "distance", "sched_elapsed_min", "is_weekend", "origin_delay_rate_7d", "carrier_delay_rate_7d", "route_delay_rate_7d"]
INTS = ["dep_hour", "arr_hour", "day_of_week", "origin_sched_flights_hour"]
STRS = ["carrier", "origin", "dest", "route"]

ap = argparse.ArgumentParser()
ap.add_argument("--features", required=True)
ap.add_argument("--n", type=int, default=500)
ap.add_argument("--sample-n", type=int, default=5)
ap.add_argument("--out-fixed", default="evidence/lab10/fixed-inputs.json")
ap.add_argument("--out-sample", default="deploy/sample-request.json")
a = ap.parse_args()

df = pd.read_parquet(a.features, columns=["flight_key", "data_split"] + CONTRACT)
df = df[df["data_split"] == "deploy"].copy()
df["h"] = df["flight_key"].map(lambda k: hashlib.sha1(k.encode()).hexdigest())
df = df.sort_values("h").head(a.n).reset_index(drop=True)

def conv(c, v):
    if v is None or (isinstance(v, float) and math.isnan(v)):
        return None
    if c in STRS: return str(v)
    if c in INTS: return int(v)
    if c == "is_weekend": return bool(v)
    return float(v)

rows = [dict({"id": r["flight_key"]}, **{c: conv(c, r[c]) for c in CONTRACT}) for _, r in df.iterrows()]
for path, chosen in ((a.out_fixed, rows), (a.out_sample, rows[: a.sample_n])):
    Path(path).parent.mkdir(parents=True, exist_ok=True)
    Path(path).write_text(json.dumps({"data": chosen}, indent=1))
    print("wrote", path, len(chosen), "rows")
