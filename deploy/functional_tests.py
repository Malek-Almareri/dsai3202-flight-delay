#!/usr/bin/env python3
"""Functional checks: valid and invalid inputs. Saves every input (shortened), output, status and the model version.

Usage: python3 deploy/functional_tests.py --endpoint $EP
       python3 deploy/functional_tests.py --url http://127.0.0.1:5055/score        (a local test)
"""
import argparse, copy, json
from pathlib import Path
from client import post, resolve

ap = argparse.ArgumentParser()
ap.add_argument("--endpoint", default="")
ap.add_argument("--url", default="")
ap.add_argument("--key", default="")
ap.add_argument("--sample", default="deploy/sample-request.json")
ap.add_argument("--expect-model", default="flight-delay-gbt:1")
ap.add_argument("--out", default="evidence/lab10/functional.json")
a = ap.parse_args()
url, key = resolve(a)

good = json.load(open(a.sample))["data"]
row = good[0]

def one(**changes):
    r = copy.deepcopy(row); r.update(changes); return {"data": [r]}

def without(field):
    return {"data": [{k: v for k, v in row.items() if k != field}]}

cases = [  # name, body, raw?, expected status, text the error must contain
    ("valid, 1 row", {"data": [row]}, False, 200, None),
    ("valid, 5 rows", {"data": good}, False, 200, None),
    ("valid, 1000 rows (the maximum)", {"data": [row] * 1000}, False, 200, None),
    ("valid, empty history (null rates)", one(origin_delay_rate_7d=None, carrier_delay_rate_7d=None, route_delay_rate_7d=None), False, 200, None),
    ("valid, carrier never seen in training", one(carrier="ZZ"), False, 200, None),
    ("invalid, missing field", without("distance"), False, 400, "missing field distance"),
    ("invalid, text where a number belongs", one(distance="far"), False, 400, "distance must be a number"),
    ("invalid, hour out of range", one(dep_hour=27), False, 400, "dep_hour must be a whole number"),
    ("invalid, rate above 1", one(origin_delay_rate_7d=1.5), False, 400, "origin_delay_rate_7d must be a number"),
    ("invalid, weekend flag as text", one(is_weekend="yes"), False, 400, "is_weekend must be true or false"),
    ("invalid, no 'data' key", {"rows": []}, False, 400, "key 'data'"),
    ("invalid, empty list", {"data": []}, False, 400, "empty"),
    ("invalid, 1001 rows", {"data": [row] * 1001}, False, 400, "too many rows"),
    ("invalid, not JSON", b"{oops", True, 400, "not valid JSON"),
    ("invalid, empty body", b"", True, 400, "empty body"),
]
if key:
    cases.append(("invalid, wrong key", {"data": [row]}, False, 401, None))

results, model_seen = [], set()
for name, body, raw, want, needle in cases:
    k = "not-the-key" if name == "invalid, wrong key" else key
    status, resp, secs = post(url, k, body, raw=raw)
    ok = (status in (400, 424)) if want == 400 else (status == want)
    if want == 200 and isinstance(resp, dict):
        model_seen.add(resp.get("model"))
        ok = ok and len(resp.get("predictions", [])) == (len(body["data"]) if not raw else 0) and resp.get("model") == a.expect_model
    if want == 400:
        ok = ok and isinstance(resp, dict) and needle in resp.get("error", "") and "expected_columns" in resp
    shown = body if raw else {"data": body["data"][:2], "rows_sent": len(body["data"])} if "data" in body else body
    short = ({k_: (v if k_ not in ("probabilities", "predictions", "ids") else v[:3]) for k_, v in resp.items()}
             if isinstance(resp, dict) else str(resp)[:200])
    results.append({"case": name, "expected_status": want, "status": status, "passed": bool(ok), "seconds": round(secs, 3),
                    "input": shown if not raw else body.decode(errors="replace"), "output": short})
    print(f"{'PASS' if ok else 'FAIL'}  HTTP {status}  (wanted {want})  {name}")

summary = {"endpoint_url": url.split("?")[0], "expected_model": a.expect_model, "models_seen": sorted(m for m in model_seen if m),
           "passed": all(r["passed"] for r in results), "n_cases": len(results), "results": results}
Path(a.out).parent.mkdir(parents=True, exist_ok=True)
Path(a.out).write_text(json.dumps(summary, indent=1, default=str))
print(f"\n{sum(r['passed'] for r in results)} of {len(results)} cases passed | model answering: {summary['models_seen']} | saved {a.out}")
raise SystemExit(0 if summary["passed"] else 1)
