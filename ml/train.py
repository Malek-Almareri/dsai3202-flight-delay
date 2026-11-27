#!/usr/bin/env python3
"""Phase 2 / Lab 8: train the flight-delay baseline or candidate as an Azure ML command job.

Adapted from the Lab-8 train.py (sentiment model). What changed for the flight project:
  * target is `label` (1 = the flight arrived 15 or more minutes late);
  * the split is by date, not random: train Jan-Apr, validation May, test Jun, deploy Jul (column `data_split`,
    built in Phase 1 from Month and stored in the retained data asset);
  * two model families: `logreg` (the baseline of the hypothesis) and `gbt` (the candidate, gradient-boosted trees);
  * metrics are PR-AUC (main), ROC-AUC and F1; the F1 threshold is chosen on validation only;
  * the test and deploy splits are NOT scored here. They stay untouched until the final evaluation.

Everything learned from data (encoders, scalers, imputers, the model) lives inside one sklearn Pipeline that is fitted on
the train split only and saved whole, so the fitted preprocessing travels with the model.
"""
import argparse, hashlib, json, os, platform, sys, time
from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow.parquet as pq
import sklearn
from sklearn.compose import ColumnTransformer
from sklearn.ensemble import HistGradientBoostingClassifier
from sklearn.impute import SimpleImputer
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import average_precision_score, precision_recall_curve, roc_auc_score
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import OneHotEncoder, OrdinalEncoder, StandardScaler

TARGET = "label"
STRING_CATS = ["carrier", "origin", "dest", "route"]
SMALL_INT_CATS = ["dep_hour", "arr_hour", "day_of_week", "month"]      # one-hot for the linear model only
SLICE_COLS = ["carrier", "origin", "dest", "dep_hour", "day_of_week", "distance"]   # kept for error analysis
SPLITS = ["train", "validation", "test", "deploy"]
RULE = "utc-day-chronological: train Jan-Apr, validation May, test Jun, deploy Jul 2022 (column data_split)"


def parse_args(argv=None):
    p = argparse.ArgumentParser()
    p.add_argument("--data", required=True, help="folder holding the retained features_ts Parquet file")
    p.add_argument("--model", choices=["logreg", "gbt"], required=True)
    p.add_argument("--features", required=True, help="comma-separated feature names")
    p.add_argument("--excluded_features", default="", help="names in the feature set that are NOT used (recorded only)")
    p.add_argument("--feature_set", default="", help="e.g. flight_features:2 (recorded only)")
    p.add_argument("--data_asset", default="", help="e.g. flight-features:1 (recorded only)")
    p.add_argument("--seed", type=int, default=42)
    p.add_argument("--C", type=float, default=1.0)
    p.add_argument("--learning_rate", type=float, default=0.1)
    p.add_argument("--max_iter", type=int, default=200)
    p.add_argument("--max_leaf_nodes", type=int, default=31)
    p.add_argument("--l2", type=float, default=0.0)
    p.add_argument("--min_samples_leaf", type=int, default=20)
    p.add_argument("--git_commit", default="unknown")
    p.add_argument("--out", default="outputs")
    return p.parse_args(argv)


def load(data_dir, features):
    files = sorted(Path(data_dir).rglob("*.parquet"))
    if not files:
        sys.exit(f"STOP: no parquet files under {data_dir}")
    have = set(pq.read_schema(files[0]).names)
    want = ["flight_key", "flight_date", "data_split", TARGET] + features + [c for c in SLICE_COLS if c not in features]
    missing = [c for c in want if c not in have]
    if missing:
        sys.exit(f"STOP: columns missing from the data: {missing}")
    df = pd.concat([pd.read_parquet(f, columns=list(dict.fromkeys(want))) for f in files], ignore_index=True)
    print(f"loaded {len(df):,} rows from {len(files)} parquet file(s)")
    return df


def make_splits(df):
    """Split by the stored rule, check it, and describe it exactly (sizes, date ranges, hash of the row ids)."""
    unknown = sorted(set(df["data_split"].unique()) - set(SPLITS))
    if unknown:
        sys.exit(f"STOP: unknown split names {unknown}")
    if df["flight_key"].duplicated().any():
        sys.exit("STOP: flight_key is not unique, so split membership is ambiguous")
    info, parts = {}, {}
    prev_max = None
    for s in SPLITS:
        part = df[df["data_split"] == s]
        if part.empty:
            sys.exit(f"STOP: split {s} is empty")
        d0, d1 = pd.to_datetime(part["flight_date"]).min(), pd.to_datetime(part["flight_date"]).max()
        if prev_max is not None and not d0 > prev_max:
            sys.exit(f"STOP: split {s} starts {d0.date()} which is not after the previous split ({prev_max.date()})")
        prev_max = d1
        digest = hashlib.sha256("\n".join(sorted(part["flight_key"])).encode()).hexdigest()
        info[s] = {"rows": int(len(part)), "first_date": str(d0.date()), "last_date": str(d1.date()),
                   "delay_rate": round(float(part[TARGET].mean()), 5), "flight_key_sha256": digest}
        parts[s] = part
    if sum(v["rows"] for v in info.values()) != len(df):
        sys.exit("STOP: split sizes do not add up to the table")
    info["rule"] = RULE
    return parts, info


def prep(frame, features):
    X = frame[features].copy()
    for c in X.columns:
        if X[c].dtype == bool:
            X[c] = X[c].astype("int8")
        elif c in STRING_CATS:
            X[c] = X[c].astype(object)
    return X


def build_pipeline(a, features):
    if a.model == "logreg":
        onehot = [c for c in features if c in STRING_CATS + SMALL_INT_CATS]
        numeric = [c for c in features if c not in onehot]
        parts = []
        if onehot:
            parts.append(("cat", OneHotEncoder(handle_unknown="infrequent_if_exist", min_frequency=200), onehot))
        if numeric:
            parts.append(("num", Pipeline([("impute", SimpleImputer(strategy="median")), ("scale", StandardScaler())]), numeric))
        pre = ColumnTransformer(parts, verbose_feature_names_out=False)
        clf = LogisticRegression(C=a.C, max_iter=300, solver="lbfgs", random_state=a.seed)
    else:
        cats = [c for c in features if c in STRING_CATS]
        rest = [c for c in features if c not in cats]
        parts = []
        if cats:   # rare categories are grouped into one bucket; unseen ones become "missing"
            parts.append(("cat", OrdinalEncoder(handle_unknown="use_encoded_value", unknown_value=np.nan,
                                                min_frequency=200, max_categories=250), cats))
        parts.append(("rest", "passthrough", rest))
        pre = ColumnTransformer(parts, verbose_feature_names_out=False)
        clf = HistGradientBoostingClassifier(
            learning_rate=a.learning_rate, max_iter=a.max_iter, max_leaf_nodes=a.max_leaf_nodes,
            l2_regularization=a.l2, min_samples_leaf=a.min_samples_leaf, categorical_features=[True] * len(cats) + [False] * len(rest),
            early_stopping=False, random_state=a.seed)
    return Pipeline([("pre", pre), ("model", clf)])


def score(pipe, X, chunk=400_000):
    return np.concatenate([pipe.predict_proba(X.iloc[i:i + chunk])[:, 1] for i in range(0, len(X), chunk)])


def best_f1_threshold(y, s):
    prec, rec, thr = precision_recall_curve(y, s)
    f1 = 2 * prec * rec / np.clip(prec + rec, 1e-12, None)
    i = int(np.nanargmax(f1[:-1]))
    return float(thr[i]), float(f1[i]), float(prec[i]), float(rec[i])


def main(argv=None):
    a = parse_args(argv)
    features = [f.strip() for f in a.features.split(",") if f.strip()]
    print("model:", a.model, "| features:", features)
    t_all = time.time()

    df = load(a.data, features)
    parts, splits = make_splits(df)
    print("splits:", json.dumps({k: v["rows"] for k, v in splits.items() if k != "rule"}))

    tr, va = parts["train"], parts["validation"]
    Xtr, ytr = prep(tr, features), tr[TARGET].to_numpy()
    Xva, yva = prep(va, features), va[TARGET].to_numpy()

    pipe = build_pipeline(a, features)
    t0 = time.time()
    pipe.fit(Xtr, ytr)                      # every learned step is fitted on the train split only
    fit_seconds = time.time() - t0

    s_tr, s_va = score(pipe, Xtr), score(pipe, Xva)
    thr, f1_va, p_va, r_va = best_f1_threshold(yva, s_va)
    metrics = {
        "train_pr_auc": average_precision_score(ytr, s_tr), "train_roc_auc": roc_auc_score(ytr, s_tr),
        "val_pr_auc": average_precision_score(yva, s_va), "val_roc_auc": roc_auc_score(yva, s_va),
        "val_f1": f1_va, "val_precision": p_va, "val_recall": r_va, "val_threshold": thr,
        "val_noskill_pr_auc": float(yva.mean()),     # always predicting the average rate scores the delay rate
        "fit_seconds": fit_seconds, "train_rows": len(tr), "val_rows": len(va),
    }
    metrics["val_pr_auc_over_noskill"] = metrics["val_pr_auc"] - metrics["val_noskill_pr_auc"]
    metrics = {k: float(v) for k, v in metrics.items()}
    print("metrics:", json.dumps({k: round(v, 4) for k, v in metrics.items()}))
    print("test and deploy splits were not scored")

    out = Path(a.out)
    out.mkdir(parents=True, exist_ok=True)
    (out / "splits.json").write_text(json.dumps(splits, indent=2))
    preds = va[["flight_key"] + [c for c in SLICE_COLS if c in va.columns]].copy()
    preds["label"], preds["score"] = yva, s_va
    preds.to_parquet(out / "val_predictions.parquet", index=False)

    params = {
        "model": a.model, "features": ",".join(features), "excluded_features": a.excluded_features,
        "feature_set": a.feature_set, "data_asset": a.data_asset, "seed": a.seed, "git_commit": a.git_commit,
        "split_rule": RULE, "sklearn": sklearn.__version__, "python": platform.python_version(),
        "C": a.C, "learning_rate": a.learning_rate, "max_iter": a.max_iter, "max_leaf_nodes": a.max_leaf_nodes, "l2": a.l2,
        "min_samples_leaf": a.min_samples_leaf,
    }
    (out / "run_summary.json").write_text(json.dumps({"params": params, "metrics": metrics, "splits": splits}, indent=2))

    import mlflow, mlflow.sklearn
    from mlflow.models import infer_signature
    own_run = mlflow.active_run() is None
    if own_run:
        mlflow.start_run()
    mlflow.log_params(params)
    mlflow.log_metrics(metrics)
    mlflow.log_dict(splits, "splits.json")
    mlflow.log_artifact(str(out / "val_predictions.parquet"))
    sample = Xva.head(200)
    mlflow.sklearn.log_model(pipe, "model", signature=infer_signature(sample, pipe.predict_proba(sample)[:, 1]))
    if own_run:
        mlflow.end_run()
    print(f"done in {time.time() - t_all:.0f}s")


if __name__ == "__main__":
    main()
