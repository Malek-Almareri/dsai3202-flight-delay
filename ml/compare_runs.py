#!/usr/bin/env python3
"""Compare the Phase-2 training runs from the MLflow records in the Azure ML workspace (Lab-8 compare_runs.py, adapted).

Prints one table per question. Models are compared on VALIDATION metrics only; the test split is never scored here.
Usage: python3 ml/compare_runs.py   (needs az login; MLFLOW_TRACKING_URI overrides the workspace, for local tests)
"""
import argparse, os, subprocess, sys
import mlflow
import pandas as pd

ap = argparse.ArgumentParser()
ap.add_argument("--experiment", default="flights-phase2")
a = ap.parse_args()

uri = os.environ.get("MLFLOW_TRACKING_URI") or subprocess.run(
    ["az", "ml", "workspace", "show", "--query", "mlflow_tracking_uri", "-o", "tsv"],
    capture_output=True, text=True, check=True).stdout.strip()
mlflow.set_tracking_uri(uri)

runs = mlflow.search_runs(experiment_names=[a.experiment], output_format="pandas")
if runs.empty:
    sys.exit(f"STOP: no runs in experiment {a.experiment}")
runs = runs[runs["status"] == "FINISHED"].sort_values("start_time").drop_duplicates("tags.mlflow.runName", keep="last")
runs = runs.set_index("tags.mlflow.runName")

GROUPS = [
    ("Baseline and candidate (default settings)", ["baseline-logreg", "gbt-default"], ["model", "features"]),
    ("Changing C (logistic regression)", ["baseline-logreg", "C-0.1", "C-10"], ["C"]),
    ("Changing max_leaf_nodes (gradient-boosted trees)", ["leaves-15", "gbt-default", "leaves-63"], ["max_leaf_nodes"]),
    ("Changing min_samples_leaf (gradient-boosted trees)", ["gbt-default", "minleaf-200", "minleaf-1000"], ["min_samples_leaf"]),
]
METRICS = ["val_pr_auc", "val_roc_auc", "val_f1", "val_noskill_pr_auc", "val_pr_auc_over_noskill", "train_pr_auc", "fit_seconds"]

def cell(v):
    try:
        return f"{float(v):.4f}"
    except (TypeError, ValueError):
        return str(v)[:60]

shown = []
for title, names, params in GROUPS:
    have = [n for n in names if n in runs.index]
    print(f"\n{title}")
    if not have:
        print("  (no runs yet)")
        continue
    rows = {}
    for p in params:
        rows[p] = [cell(runs.loc[n, f"params.{p}"]) if p != "features" else str(len(str(runs.loc[n, "params.features"]).split(","))) + " features" for n in have]
    for m in METRICS:
        rows[m] = [cell(runs.loc[n, f"metrics.{m}"]) for n in have]
    print(pd.DataFrame(rows, index=have).T.to_string())
    missing = [n for n in names if n not in have]
    if missing:
        print("  not found yet:", ", ".join(missing))
    shown += have

best = runs.loc[sorted(set(shown))].sort_values("metrics.val_pr_auc", ascending=False)
print("\nValidation PR-AUC, best first (model choices use validation only):")
for n, r in best.iterrows():
    print(f"  {n:<14} {r['metrics.val_pr_auc']:.4f}   ({r['params.model']})")
print(f"\n{len(runs)} finished runs in {a.experiment}. The test split has not been scored.")
