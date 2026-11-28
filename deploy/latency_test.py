#!/usr/bin/env python3
"""Client-observed latency: time from sending the request to reading the whole answer, measured on this VM.

Target (written before measuring): single-row request p95 <= 500 ms; 500-row request p95 <= 2000 ms; zero failed requests.
The first 3 single-row requests are warm-up and are reported but not counted.
Usage: python3 deploy/latency_test.py --endpoint $EP
"""
import argparse, json, time
from pathlib import Path
import numpy as np
from client import post, resolve

ap = argparse.ArgumentParser()
ap.add_argument("--endpoint", default="")
ap.add_argument("--url", default="")
ap.add_argument("--key", default="")
ap.add_argument("--inputs", default="evidence/lab10/fixed-inputs.json")
ap.add_argument("--single", type=int, default=200)
ap.add_argument("--batches", type=int, default=30)
ap.add_argument("--batch-size", type=int, default=500)
ap.add_argument("--target-single-ms", type=float, default=500)
ap.add_argument("--target-batch-ms", type=float, default=2000)
ap.add_argument("--out", default="evidence/lab10/latency.json")
a = ap.parse_args()
url, key = resolve(a)
rows = json.load(open(a.inputs))["data"]

def run(n_requests, size, label):
    times, failures = [], 0
    for i in range(n_requests):
        chunk = [rows[(i * size + j) % len(rows)] for j in range(size)]
        status, body, secs = post(url, key, {"data": chunk})
        if status != 200:
            failures += 1
        else:
            times.append(secs * 1000)
    return times, failures

t0 = time.time()
warm, f0 = run(3, 1, "warm-up")
single, f1 = run(a.single, 1, "single")
batch, f2 = run(a.batches, a.batch_size, "batch")
pct = lambda v, q: float(np.percentile(v, q)) if v else float("nan")
res = {"measured_from": "client VM, in the same region as the endpoint", "warm_up_ms": [round(x, 1) for x in warm],
       "single_row": {"requests": len(single), "failures": f1, "p50_ms": pct(single, 50), "p95_ms": pct(single, 95), "p99_ms": pct(single, 99),
                      "target_p95_ms": a.target_single_ms},
       "batch": {"rows_per_request": a.batch_size, "requests": len(batch), "failures": f2, "p50_ms": pct(batch, 50), "p95_ms": pct(batch, 95),
                 "p99_ms": pct(batch, 99), "target_p95_ms": a.target_batch_ms,
                 "rows_per_second": (a.batch_size * len(batch)) / (sum(batch) / 1000) if batch else 0.0},
       "total_seconds": round(time.time() - t0, 1)}
res["single_row"]["target_met"] = bool(single) and f1 == 0 and res["single_row"]["p95_ms"] <= a.target_single_ms
res["batch"]["target_met"] = bool(batch) and f2 == 0 and res["batch"]["p95_ms"] <= a.target_batch_ms
res["passed"] = res["single_row"]["target_met"] and res["batch"]["target_met"] and f0 == 0
print(f"single row : p50 {res['single_row']['p50_ms']:.0f} ms | p95 {res['single_row']['p95_ms']:.0f} ms (target {a.target_single_ms:.0f}) | failures {f1} | met {res['single_row']['target_met']}")
print(f"{a.batch_size}-row batch: p50 {res['batch']['p50_ms']:.0f} ms | p95 {res['batch']['p95_ms']:.0f} ms (target {a.target_batch_ms:.0f}) | {res['batch']['rows_per_second']:.0f} rows/s | failures {f2} | met {res['batch']['target_met']}")
print("warm-up (not counted):", res["warm_up_ms"])
Path(a.out).parent.mkdir(parents=True, exist_ok=True)
Path(a.out).write_text(json.dumps(res, indent=1))
raise SystemExit(0 if res["passed"] else 1)
