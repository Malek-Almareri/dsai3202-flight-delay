#!/usr/bin/env python3
"""Write the Azure ML registration file for a trained model, with every fact taken from the run that produced it.

Adapted from the Lab-9 model_yml.py. The tags record: code commit, training run, data asset and its SHA-256, feature set and
the exact feature list, split rule, seed, hyperparameters, validation metrics, the decision threshold, and the limitations.
The model itself is the whole fitted pipeline (preprocessing + model) logged by train.py.

Usage: python3 ml/register_model.py --job <job name> --name flight-delay-gbt --version 1 --limitations "..." [--stage candidate]
Then:  az ml model create -f ml/model-<name>-v<version>.yml
"""
import argparse, json, os, subprocess, sys
import mlflow
from mlflow.tracking import MlflowClient

ap = argparse.ArgumentParser()
ap.add_argument("--job", required=True, help="Azure ML job name (= MLflow run id) of the training run")
ap.add_argument("--name", required=True)
ap.add_argument("--version", required=True)
ap.add_argument("--limitations", required=True)
ap.add_argument("--stage", default="candidate")
ap.add_argument("--data-sha", default="", help="SHA-256 of the retained data (read from the data asset if omitted)")
ap.add_argument("--out", default="")
a = ap.parse_args()

uri = os.environ.get("MLFLOW_TRACKING_URI") or subprocess.run(
    ["az", "ml", "workspace", "show", "--query", "mlflow_tracking_uri", "-o", "tsv"], capture_output=True, text=True, check=True).stdout.strip()
mlflow.set_tracking_uri(uri)
run = MlflowClient().get_run(a.job)
p, m = run.data.params, run.data.metrics
if run.info.status != "FINISHED":
    sys.exit(f"STOP: run {a.job} is {run.info.status}, not FINISHED")

sha = a.data_sha
if not sha:
    asset, ver = p["data_asset"].split(":")
    sha = subprocess.run(["az", "ml", "data", "show", "-n", asset, "-v", ver, "--query", "tags.sha256", "-o", "tsv"],
                         capture_output=True, text=True, check=True).stdout.strip()
if p["model"] == "gbt":
    hyper = (f"learning_rate={p['learning_rate']}, max_iter={p['max_iter']}, max_leaf_nodes={p['max_leaf_nodes']}, "
             f"l2={p['l2']}, min_samples_leaf={p['min_samples_leaf']}")
    family = "gradient-boosted trees (HistGradientBoostingClassifier)"
else:
    hyper = f"C={p['C']}, solver=lbfgs, max_iter=300"
    family = "logistic regression"

tags = {
    "project": "dsai3202-flight-delay", "stage": a.stage, "model_family": family,
    "trained_by_job": a.job, "git_commit": p.get("git_commit", "unknown"),
    "data_asset": p["data_asset"], "data_sha256": sha, "feature_set": p["feature_set"],
    "features": p["features"], "excluded_features": p.get("excluded_features", ""),
    "split_rule": p["split_rule"], "trained_on": "train split only (Jan-Apr 2022)", "train_rows": str(int(m["train_rows"])),
    "seed": p["seed"], "hyperparameters": hyper, "sklearn_version": p["sklearn"],
    "val_pr_auc": f"{m['val_pr_auc']:.4f}", "val_roc_auc": f"{m['val_roc_auc']:.4f}", "val_f1": f"{m['val_f1']:.4f}",
    "val_threshold": f"{m['val_threshold']:.6f}", "val_noskill_pr_auc": f"{m['val_noskill_pr_auc']:.4f}",
    "test_scored_at_registration": "no", "limitations": a.limitations,
}
for k, v in tags.items():
    if len(v) > 250:
        sys.exit(f"STOP: tag {k} is {len(v)} characters; shorten it")

q = json.dumps                                   # JSON strings are valid YAML strings
lines = ["$schema: https://azuremlschemas.azureedge.net/latest/model.schema.json",
         f"name: {a.name}", f"version: {a.version}", "type: mlflow_model",
         f"path: azureml://jobs/{a.job}/outputs/artifacts/paths/model/",
         f"description: {q('Flight arrival delay (ArrDel15) model, scored two hours before departure. Whole fitted pipeline: preprocessing + model.')}",
         "tags:"] + [f"  {k}: {q(v)}" for k, v in tags.items()] + ["properties:", f"  training_job: {q(a.job)}"]
out = a.out or f"ml/model-{a.name}-v{a.version}.yml"
open(out, "w").write("\n".join(lines) + "\n")
print("wrote", out)
for k, v in tags.items():
    print(f"  {k:<28} {v}")
print(f"next: az ml model create -f {out}")
