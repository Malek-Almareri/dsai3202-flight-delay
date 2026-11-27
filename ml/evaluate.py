#!/usr/bin/env python3
"""Phase 2 / Lab 9: the one final evaluation of the baseline and the selected candidate on the untouched holdout.

Adapted from the Lab-9 evaluate_holdout.py. Differences for the flight project:
  * holdout = the `test` split (June 2022); `deploy` (July 2022) is reported separately as a later-period check;
  * both models are loaded BY NAME AND VERSION from the model registry (the job's model inputs), the same way an endpoint will;
  * the test split's membership is checked against the SHA-256 recorded when the models were trained;
  * thresholds come from validation (passed in), never from the test data;
  * the hypothesis is decided with the rule written in the project: gain >= 0.05 supports, gain < 0.02 refutes, between is partial;
    the gain also gets a 95% interval from a block bootstrap over days;
  * outputs: metrics, slices, representative errors, calibration, per-row predictions, single-row latency.

Nothing here is used to choose or tune a model.
"""
import argparse, hashlib, json, sys, time
from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow.parquet as pq
from sklearn.metrics import average_precision_score, roc_auc_score

from train import STRING_CATS, SLICE_COLS, TARGET, prep, score   # same preprocessing code as training

SUPPORT, REFUTE = 0.05, 0.02


def parse_args(argv=None):
    p = argparse.ArgumentParser()
    p.add_argument("--data", required=True)
    p.add_argument("--baseline", required=True, help="folder of the baseline MLflow model")
    p.add_argument("--candidate", required=True, help="folder of the candidate MLflow model")
    p.add_argument("--baseline_threshold", type=float, required=True)
    p.add_argument("--candidate_threshold", type=float, required=True)
    p.add_argument("--expected_test_sha", default="", help="SHA-256 of the test flight_keys recorded at training time")
    p.add_argument("--bootstrap", type=int, default=200)
    p.add_argument("--seed", type=int, default=42)
    p.add_argument("--out", default="outputs")
    return p.parse_args(argv)


def load_model(folder):
    import mlflow.sklearn
    return mlflow.sklearn.load_model(str(folder))


def metrics_at(y, s, thr):
    flagged = s >= thr
    tp = int((flagged & (y == 1)).sum())
    prec = tp / max(int(flagged.sum()), 1)
    rec = tp / max(int((y == 1).sum()), 1)
    return {"rows": int(len(y)), "delay_rate": float(y.mean()), "pr_auc": float(average_precision_score(y, s)),
            "roc_auc": float(roc_auc_score(y, s)), "threshold": float(thr), "precision": prec, "recall": rec,
            "f1": 2 * prec * rec / max(prec + rec, 1e-12), "flagged_share": float(flagged.mean()),
            "mean_score": float(s.mean())}


def block_bootstrap_gain(y, s_base, s_cand, days, n_boot, seed):
    """Resample whole days with replacement, so day-to-day dependence is kept; returns a 95% interval of the PR-AUC gain."""
    rng = np.random.default_rng(seed)
    codes, uniq = pd.factorize(days)
    order = np.argsort(codes, kind="stable")
    bounds = np.searchsorted(codes[order], np.arange(len(uniq) + 1))
    idx_by_day = [order[bounds[i]:bounds[i + 1]] for i in range(len(uniq))]
    gains = []
    for _ in range(n_boot):
        pick = rng.integers(0, len(uniq), len(uniq))
        idx = np.concatenate([idx_by_day[i] for i in pick])
        gains.append(average_precision_score(y[idx], s_cand[idx]) - average_precision_score(y[idx], s_base[idx]))
    lo, hi = np.percentile(gains, [2.5, 97.5])
    return float(lo), float(hi), len(uniq)


def slice_table(frame, y, s_base, s_cand, thr_b, thr_c):
    hour = frame["dep_hour"]
    top_carriers = frame["carrier"].value_counts().head(8).index
    defs = [("departure hour", {"00-05": hour <= 5, "06-11": (hour >= 6) & (hour <= 11),
                                "12-17": (hour >= 12) & (hour <= 17), "18-23": hour >= 18})]
    defs.append(("distance", {"<500 mi": frame["distance"] < 500, "500-1499 mi": (frame["distance"] >= 500) & (frame["distance"] < 1500),
                              "1500+ mi": frame["distance"] >= 1500}))
    defs.append(("weekday", {"Mon-Fri": frame["day_of_week"] <= 5, "Sat-Sun": frame["day_of_week"] >= 6}))
    defs.append(("carrier (8 largest)", {c: frame["carrier"] == c for c in top_carriers}))
    if "route_delay_rate_7d" in frame:
        defs.append(("route history", {"route history present": frame["route_delay_rate_7d"].notna(),
                                       "route history empty": frame["route_delay_rate_7d"].isna()}))
    rows = []
    for name, groups in defs:
        for g, mask in groups.items():
            m = mask.to_numpy()
            if m.sum() < 200 or len(np.unique(y[m])) < 2:
                continue
            b, c = metrics_at(y[m], s_base[m], thr_b), metrics_at(y[m], s_cand[m], thr_c)
            rows.append({"slice": name, "group": g, "rows": int(m.sum()), "delay_rate": round(b["delay_rate"], 4),
                         "baseline_pr_auc": round(b["pr_auc"], 4), "candidate_pr_auc": round(c["pr_auc"], 4),
                         "gain": round(c["pr_auc"] - b["pr_auc"], 4), "candidate_recall": round(c["recall"], 4),
                         "candidate_precision": round(c["precision"], 4), "candidate_mean_score": round(c["mean_score"], 4)})
    return pd.DataFrame(rows)


def main(argv=None):
    a = parse_args(argv)
    out = Path(a.out)
    out.mkdir(parents=True, exist_ok=True)
    base, cand = load_model(a.baseline), load_model(a.candidate)
    fb, fc = list(base.named_steps["pre"].feature_names_in_), list(cand.named_steps["pre"].feature_names_in_)
    print("baseline features :", fb)
    print("candidate features:", fc)

    files = sorted(Path(a.data).rglob("*.parquet"))
    have = set(pq.read_schema(files[0]).names)
    extra = [c for c in SLICE_COLS + ["route_delay_rate_7d"] if c in have]
    cols = list(dict.fromkeys(["flight_key", "flight_date", "data_split", TARGET] + fb + fc + extra))
    df = pd.concat([pd.read_parquet(f, columns=cols) for f in files], ignore_index=True)

    summary = {"models": {"baseline_features": fb, "candidate_features": fc}, "rows_in_table": int(len(df))}
    scored = {}
    for split in ("test", "deploy"):
        part = df[df["data_split"] == split].reset_index(drop=True)
        digest = hashlib.sha256("\n".join(sorted(part["flight_key"])).encode()).hexdigest()
        if split == "test" and a.expected_test_sha and digest != a.expected_test_sha:
            sys.exit(f"STOP: the test split is not the one recorded at training time ({digest[:12]} vs {a.expected_test_sha[:12]})")
        y = part[TARGET].to_numpy()
        sb, sc = score(base, prep(part, fb)), score(cand, prep(part, fc))
        scored[split] = (part, y, sb, sc)
        summary[split] = {"flight_key_sha256": digest, "baseline": metrics_at(y, sb, a.baseline_threshold),
                          "candidate": metrics_at(y, sc, a.candidate_threshold)}
        summary[split]["pr_auc_gain"] = summary[split]["candidate"]["pr_auc"] - summary[split]["baseline"]["pr_auc"]
        print(f"{split:<7} rows {len(part):>8,} | no-skill {y.mean():.4f} | baseline PR-AUC {summary[split]['baseline']['pr_auc']:.4f}"
              f" | candidate PR-AUC {summary[split]['candidate']['pr_auc']:.4f} | gain {summary[split]['pr_auc_gain']:+.4f}")

    part, y, sb, sc = scored["test"]
    lo, hi, n_days = block_bootstrap_gain(y, sb, sc, pd.to_datetime(part["flight_date"]).to_numpy(), a.bootstrap, a.seed)
    gain = summary["test"]["pr_auc_gain"]
    outcome = "supported" if gain >= SUPPORT else ("refuted" if gain < REFUTE else "partial support")
    summary["hypothesis"] = {"rule": f"gain >= {SUPPORT} supports; gain < {REFUTE} refutes; in between is partial support",
                             "holdout": "test (June 2022)", "pr_auc_gain": gain, "bootstrap_95_interval": [lo, hi],
                             "bootstrap_resamples": a.bootstrap, "blocks": n_days, "outcome": outcome}
    print(f"HYPOTHESIS ({outcome}): gain {gain:+.4f}, 95% interval [{lo:+.4f}, {hi:+.4f}] over {n_days} days")

    slices = slice_table(part, y, sb, sc, a.baseline_threshold, a.candidate_threshold)
    slices.to_csv(out / "slices.csv", index=False)
    cal = pd.DataFrame({"score": sc, "label": y})
    cal["bin"] = pd.qcut(cal["score"], 10, duplicates="drop")
    (cal.groupby("bin", observed=True).agg(rows=("label", "size"), mean_score=("score", "mean"), delay_rate=("label", "mean"))
        .round(4).reset_index(drop=True).to_csv(out / "calibration.csv", index=False))
    show = [c for c in ["flight_key", "carrier", "origin", "dest", "dep_hour", "day_of_week", "distance", "route_delay_rate_7d"] if c in part]
    fp = part.assign(score=sc, label=y)[(y == 0)].nlargest(15, "score")[show + ["score", "label"]]
    fn = part.assign(score=sc, label=y)[(y == 1)].nsmallest(15, "score")[show + ["score", "label"]]
    pd.concat([fp.assign(kind="false positive (highest score, on time)"), fn.assign(kind="false negative (lowest score, late)")]
              ).to_csv(out / "top_errors.csv", index=False)

    rng = np.random.default_rng(a.seed)
    pick = rng.choice(len(part), size=300, replace=False)
    lat = {}
    for name, model, feats in (("baseline", base, fb), ("candidate", cand, fc)):
        X = prep(part.iloc[pick], feats)
        model.predict_proba(X.iloc[[0]])                       # warm-up
        t = []
        for i in range(len(X)):
            t0 = time.perf_counter()
            model.predict_proba(X.iloc[[i]])
            t.append((time.perf_counter() - t0) * 1000)
        lat[name] = {"p50_ms": float(np.percentile(t, 50)), "p95_ms": float(np.percentile(t, 95)), "p99_ms": float(np.percentile(t, 99))}
    summary["single_row_latency_in_process"] = lat
    print("single-row latency (model only):", json.dumps({k: {a_: round(b_, 2) for a_, b_ in v.items()} for k, v in lat.items()}))

    keep = []
    for split in ("test", "deploy"):
        p, yy, b_, c_ = scored[split]
        keep.append(pd.DataFrame({"flight_key": p["flight_key"], "split": split, "label": yy, "baseline_score": b_, "candidate_score": c_}))
    pd.concat(keep).to_parquet(out / "predictions.parquet", index=False)
    (out / "evaluation.json").write_text(json.dumps(summary, indent=2))

    try:
        import mlflow
        flat = {f"{s}_{m}_{k}": v for s in ("test", "deploy") for m in ("baseline", "candidate")
                for k, v in summary[s][m].items() if isinstance(v, float)}
        flat.update({"test_pr_auc_gain": gain, "test_gain_lo": lo, "test_gain_hi": hi})
        own = mlflow.active_run() is None
        if own:
            mlflow.start_run()
        mlflow.log_metrics(flat)
        mlflow.log_param("hypothesis_outcome", outcome)
        mlflow.log_artifacts(str(out))
        if own:
            mlflow.end_run()
    except Exception as e:                                      # logging must never hide the evaluation itself
        print("note: MLflow logging skipped:", e)
    print("done; files in", out)


if __name__ == "__main__":
    main()
