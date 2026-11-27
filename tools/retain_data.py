#!/usr/bin/env python3
"""Freeze the Phase-1 feature table for training, then write the Azure ML data-asset YAML (Lab-8 retain_data.py, adapted).

An asset name only stores a path, and the files at a path can be replaced later. So this copies features_ts.parquet to a
folder named after its own SHA-256 (curated/.../lab8_snapshots/<sha256>/features/), checks the copy byte for byte, writes a
manifest next to it, and writes ml/data-asset.yml pointing at that folder. Nothing is ever overwritten.

Usage: python3 tools/retain_data.py --lake $SA            (add --dry-run to print the plan without touching Azure)
"""
import argparse, datetime, hashlib, json, os, subprocess, sys, tempfile
from pathlib import Path

ap = argparse.ArgumentParser()
ap.add_argument("--lake", required=True, help="storage account name")
ap.add_argument("--manifest", default="evidence/lab7/features_ts_manifest.json")
ap.add_argument("--name", default="flight-features")
ap.add_argument("--version", default="1")
ap.add_argument("--out", default="ml/data-asset.yml")
ap.add_argument("--dry-run", action="store_true")
a = ap.parse_args()

m = json.load(open(a.manifest))
sha, size, rows = m["sha256"], m["bytes"], m["rows"]
base = "flights/combined_flights_2022/v1"
src = f"{base}/features_ts/features_ts.parquet"
snap = f"{base}/lab8_snapshots/{sha}"
dst = f"{snap}/features/features_ts.parquet"
man = f"{snap}/_manifest.json"
url = lambda blob: f"https://{a.lake}.blob.core.windows.net/curated/{blob}"
folder = f"abfss://curated@{a.lake}.dfs.core.windows.net/{snap}/features/"

print("source   :", src)
print("retained :", dst)
print("sha256   :", sha, "|", size, "bytes |", rows, "rows")

def az(*args):
    return subprocess.run(["az", *args, "--only-show-errors", "-o", "json"], capture_output=True, text=True)

def blob_size(blob):
    r = az("storage", "blob", "show", "--container-name", "curated", "--name", blob, "--account-name", a.lake, "--auth-mode", "login")
    return int(json.loads(r.stdout)["properties"]["contentLength"]) if r.returncode == 0 else None

def blob_sha(blob):
    with tempfile.TemporaryDirectory() as d:
        f = Path(d) / "x"
        r = az("storage", "blob", "download", "--container-name", "curated", "--name", blob, "--file", str(f),
               "--account-name", a.lake, "--auth-mode", "login")
        if r.returncode:
            sys.exit("STOP: download failed: " + r.stderr[:300])
        h = hashlib.sha256()
        with open(f, "rb") as fh:
            for chunk in iter(lambda: fh.read(8 * 1024 * 1024), b""):
                h.update(chunk)
        return h.hexdigest()

if not a.dry_run:
    os.environ["AZCOPY_AUTO_LOGIN_TYPE"] = "AZCLI"
    s = blob_size(src)
    if s != size:
        sys.exit(f"STOP: the source in the lake has {s} bytes but the manifest says {size}")
    if blob_size(dst) is None:
        print("copying inside the lake (server side, never overwrites) ...")
        r = subprocess.run(["azcopy", "copy", url(src), url(dst), "--overwrite=false"], capture_output=True, text=True)
        if r.returncode:
            sys.exit("STOP: azcopy failed: " + (r.stdout + r.stderr)[-500:])
    else:
        print("retained copy already exists; it will be verified, not replaced")
    got = blob_sha(dst)
    if got != sha:
        sys.exit(f"STOP: the retained copy hashes to {got}, not {sha}. Do not register it.")
    print("verified: retained copy is byte-identical to the Phase-1 output")
    if blob_size(man) is None:
        with tempfile.TemporaryDirectory() as d:
            f = Path(d) / "_manifest.json"
            f.write_text(json.dumps({
                "retained_utc": datetime.datetime.now(datetime.timezone.utc).isoformat(timespec="seconds"),
                "source": src, "sha256": sha, "bytes": size, "rows": rows, "lab6_run_id": m.get("lab6_run_id"),
                "phase1_manifest": a.manifest}, indent=2))
            r = az("storage", "blob", "upload", "--container-name", "curated", "--name", man, "--file", str(f),
                   "--account-name", a.lake, "--auth-mode", "login", "--overwrite", "false")
            if r.returncode:
                sys.exit("STOP: manifest upload failed: " + r.stderr[:300])

yaml = f"""$schema: https://azuremlschemas.azureedge.net/latest/data.schema.json
name: {a.name}
version: {a.version}
type: uri_folder
description: Phase-1 feature table (features_ts, 3.9 million completed flights), retained under its own SHA-256
path: {folder}
tags:
  sha256: "{sha}"
  rows: "{rows}"
  source: "{src}"
  feature_sets: "flight_features v1 and v2"
"""
Path(a.out).parent.mkdir(parents=True, exist_ok=True)
Path(a.out).write_text(yaml)
print("wrote", a.out)
print(f"next: az ml data create -f {a.out}")
