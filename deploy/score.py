"""Phase 2 / Lab 10: scoring script for the managed online endpoint (flight-delay-gbt).

Adapted from the Lab-10 score.py. What changed for the flight project:
  * the contract is 14 COMPUTED FEATURES per flight, not raw flight records (see CONTRACT.md for how to compute them);
  * strings, integers, decimals, a boolean and three nullable rates, each with a range;
  * bad input gets HTTP 400 and a JSON body {"error": ..., "expected_columns": [...]}; it never crashes the container;
  * the decision threshold is chosen on validation and passed in as the environment variable FLAG_THRESHOLD;
  * the answer says which model version produced it.
"""
import json
import logging
import math
import os
from pathlib import Path

import numpy as np
import pandas as pd

try:
    from azureml_inference_server_http.api.aml_response import AMLResponse
except Exception:                       # local tests without the inference server
    AMLResponse = None

log = logging.getLogger("score")
logging.basicConfig(level=logging.INFO)

MAX_ROWS = 1000
STRINGS = ["carrier", "origin", "dest", "route"]
INTS = {"dep_hour": (0, 23), "arr_hour": (0, 23), "day_of_week": (1, 7), "origin_sched_flights_hour": (0, 500)}
FLOATS = {"distance": (1.0, 6000.0), "sched_elapsed_min": (1.0, 1000.0)}
BOOLS = ["is_weekend"]
RATES = ["origin_delay_rate_7d", "carrier_delay_rate_7d", "route_delay_rate_7d"]       # 0 to 1, or null when there is no history
CONTRACT = STRINGS + list(INTS) + list(FLOATS) + BOOLS + RATES

model = None
THRESHOLD = None
LABEL = "unknown"


def init():
    global model, THRESHOLD, LABEL
    import mlflow.sklearn
    root = Path(os.environ.get("AZUREML_MODEL_DIR", "."))
    found = next(root.rglob("MLmodel"), None)
    if found is None:
        raise RuntimeError(f"no MLmodel file under {root}: the registered model is not an MLflow model")
    folder = found.parent
    parts = folder.parts
    LABEL = os.environ.get("MODEL_LABEL", "")
    if not LABEL and "azureml-models" in parts:
        i = parts.index("azureml-models")
        LABEL = f"{parts[i + 1]}:{parts[i + 2]}"
    LABEL = LABEL or "local"
    model = mlflow.sklearn.load_model(str(folder))
    expected = list(model.named_steps["pre"].feature_names_in_)
    if sorted(expected) != sorted(CONTRACT):
        raise RuntimeError(f"the model expects {expected} but this script publishes {CONTRACT}")
    THRESHOLD = float(os.environ["FLAG_THRESHOLD"])
    log.info("init: loaded %s from %s; threshold %.6f; expects %s", LABEL, folder, THRESHOLD, expected)


def _error(message, extra=None):
    body = {"error": message, "expected_columns": CONTRACT}
    if extra:
        body.update(extra)
    log.info("rejected: %s", message)
    if AMLResponse is not None:
        return AMLResponse(json.dumps(body), 400, {"Content-Type": "application/json"})
    return body


def _is_number(v):
    return isinstance(v, (int, float)) and not isinstance(v, bool) and math.isfinite(v)


def _check_row(i, r):
    """Return a list of problems with one row (empty if it is valid)."""
    if not isinstance(r, dict):
        return [f"row {i}: must be an object with the fields in expected_columns"]
    out = []
    for c in CONTRACT:
        if c not in r:
            out.append(f"row {i}: missing field {c}")
    if out:
        return out
    for c in STRINGS:
        v = r[c]
        if not isinstance(v, str) or not v.strip() or len(v) > 12:
            out.append(f"row {i}: {c} must be a non-empty text of at most 12 characters, got {v!r}")
    for c, (lo, hi) in INTS.items():
        v = r[c]
        if not _is_number(v) or v != int(v) or not lo <= v <= hi:
            out.append(f"row {i}: {c} must be a whole number from {lo} to {hi}, got {v!r}")
    for c, (lo, hi) in FLOATS.items():
        v = r[c]
        if not _is_number(v) or not lo <= v <= hi:
            out.append(f"row {i}: {c} must be a number from {lo} to {hi}, got {v!r}")
    for c in BOOLS:
        v = r[c]
        if not (isinstance(v, bool) or (_is_number(v) and v in (0, 1))):
            out.append(f"row {i}: {c} must be true or false (or 1 or 0), got {v!r}")
    for c in RATES:
        v = r[c]
        if v is not None and (not _is_number(v) or not 0 <= v <= 1):
            out.append(f"row {i}: {c} must be a number from 0 to 1, or null when there is no history, got {v!r}")
    return out


def run(raw_data):
    # 1. Is there a body at all?
    if raw_data is None or not str(raw_data).strip():
        return _error('empty body: send {"data": [{...}, ...]}')
    # 2. Is it JSON?
    try:
        payload = json.loads(raw_data)
    except (ValueError, TypeError) as exc:
        return _error(f"body is not valid JSON: {exc}")
    # 3. Is it the shape we published, and not too long?
    if not isinstance(payload, dict) or not isinstance(payload.get("data"), list):
        return _error("send an object with a list under the key 'data'")
    rows = payload["data"]
    if not rows:
        return _error("'data' is empty: send at least one row")
    if len(rows) > MAX_ROWS:
        return _error(f"too many rows: {len(rows)} (max {MAX_ROWS} per request); split the request")
    # 4. Are all fields there, of the right type and in range?
    problems = []
    for i, r in enumerate(rows):
        problems += _check_row(i, r)
        if len(problems) >= 10:
            break
    if problems:
        return _error("; ".join(problems[:10]))
    # 5. Predict.
    df = pd.DataFrame([{c: r[c] for c in CONTRACT} for r in rows])
    for c in STRINGS:
        df[c] = df[c].astype(object)
    for c in INTS:
        df[c] = df[c].astype("int64")
    for c in list(FLOATS) + RATES:
        df[c] = pd.to_numeric(df[c]).astype("float64")        # null becomes NaN, which the model treats as missing
    df["is_weekend"] = df["is_weekend"].astype(int).astype("int8")
    p = model.predict_proba(df)[:, 1]
    flagged = (p >= THRESHOLD).astype(int)
    ids = [str(r["id"]) if "id" in r else str(i) for i, r in enumerate(rows)]
    log.info("scored n=%d flagged=%d model=%s", len(rows), int(flagged.sum()), LABEL)
    return {"model": LABEL, "threshold": THRESHOLD, "n": len(rows), "ids": ids,
            "probabilities": [round(float(x), 6) for x in p], "predictions": [int(x) for x in flagged]}
