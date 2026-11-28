#!/usr/bin/env python3
"""Offline and deployed consistency: the same fixed rows through the saved registered model and through the endpoint, matched by id.

Tolerance: probabilities within 1e-6 (the endpoint rounds to 6 decimals, so rounding alone moves a value by at most 5e-7);
labels must be identical (both sides use the same decision threshold from the model's tag).
Usage: python3 deploy/consistency_check.py --endpoint $EP [--model-dir DIR] [--threshold T]
"""
import argparse, json, subprocess
from pathlib import Path
import numpy as np
import pandas as pd
from client import post, resolve

TOLERANCE = 1e-6
ap = argparse.ArgumentParser()
ap.add_argument("--endpoint", default="")
ap.add_argument("--url", default="")
ap.add_argument("--key", default="")
ap.add_argument("--inputs", default="evidence/lab10/fixed-inputs.json")
ap.add_argument("--model-name", default="flight-delay-gbt")
ap.add_argument("--model-version", default="1")
ap.add_argument("--model-dir", default="", help="folder of the saved model (downloaded from the registry if empty)")
ap.add_argument("--threshold", type=float, default=None, help="decision threshold (read from the model's val_threshold tag if empty)")
ap.add_argument("--out", default="evidence/lab10/consistency.json")
a = ap.parse_args()
url, key = resolve(a)

rows = json.load(open(a.inputs))["data"]
ids = [r["id"] for r in rows]

mdir = Path(a.model_dir) if a.model_dir else Path("work/model_dl")
if not a.model_dir:
    subprocess.run(["az", "ml", "model", "download", "-n", a.model_name, "-v", a.model_version, "--download-path", str(mdir)],
                   check=True, capture_output=True)
folder = next(mdir.rglob("MLmodel")).parent
thr = a.threshold
if thr is None:
    thr = float(subprocess.run(["az", "ml", "model", "show", "-n", a.model_name, "-v", a.model_version, "--query", "tags.val_threshold", "-o", "tsv"],
                               capture_output=True, text=True, check=True).stdout.strip())

import mlflow.sklearn
model = mlflow.sklearn.load_model(str(folder))
cols = list(model.named_steps["pre"].feature_names_in_)
X = pd.DataFrame([{c: r[c] for c in cols} for r in rows])
for c in ["carrier", "origin", "dest", "route"]:
    X[c] = X[c].astype(object)
for c in ["dep_hour", "arr_hour", "day_of_week", "origin_sched_flights_hour"]:
    X[c] = X[c].astype("int64")
for c in ["distance", "sched_elapsed_min", "origin_delay_rate_7d", "carrier_delay_rate_7d", "route_delay_rate_7d"]:
    X[c] = pd.to_numeric(X[c]).astype("float64")
X["is_weekend"] = X["is_weekend"].astype(int).astype("int8")
p_local = model.predict_proba(X)[:, 1]
mine = pd.DataFrame({"id": ids, "p_local": p_local, "y_local": (p_local >= thr).astype(int)})

status, body, secs = post(url, key, {"data": rows})
if status != 200 or not isinstance(body, dict):
    raise SystemExit(f"STOP: the endpoint answered HTTP {status}: {str(body)[:300]}")
got = pd.DataFrame({"id": body["ids"], "p_endpoint": body["probabilities"], "y_endpoint": body["predictions"]})
both = mine.merge(got, on="id", how="inner")
diff = (both["p_local"] - both["p_endpoint"]).abs()
agree = int((both["y_local"] == both["y_endpoint"]).sum())
expected_label = f"{a.model_name}:{a.model_version}"
ok = (len(both) == len(rows) and float(diff.max()) <= TOLERANCE and agree == len(both) and body["model"] == expected_label)

worst = both.assign(diff=diff).nlargest(3, "diff")[["id", "p_local", "p_endpoint", "diff"]]
print(f"rows sent            : {len(rows)} (fixed, July 2022, matched by id)")
print(f"matched by id        : {len(both)} of {len(rows)}")
print(f"model that answered  : {body['model']} (expected {expected_label})")
print(f"decision threshold   : {thr} on both sides")
print(f"largest |difference| : {float(diff.max()):.8f}   (tolerance {TOLERANCE})")
print(f"labels that agree    : {agree} of {len(both)}")
print(worst.to_string(index=False))
print("RESULT:", "SAME - the deployment answers as the saved registered model does" if ok else "DIFFERENT")
summary = {"rows": len(rows), "matched": len(both), "tolerance": TOLERANCE, "max_abs_diff": float(diff.max()),
           "labels_agree": agree, "model_answering": body["model"], "expected_model": expected_label, "threshold": thr,
           "saved_model_folder": str(folder), "result": "SAME" if ok else "DIFFERENT"}
Path(a.out).parent.mkdir(parents=True, exist_ok=True)
Path(a.out).write_text(json.dumps(summary, indent=1))
raise SystemExit(0 if ok else 1)
