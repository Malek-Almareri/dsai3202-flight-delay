# DSAI 3202 Phase 1: US flight arrival delay data foundation

Malek Al-Mareri (60303551), Group 3 · Submitted commit: tag `phase1-submission` · Repository: this one

## Project and hypothesis

* **Task:** predict whether a scheduled US domestic flight arrives 15 or more minutes late (`ArrDel15 = 1`), two hours before departure. Users: airline operations teams, who act early on high-risk flights.
* **Baseline plan:** logistic regression on carrier, origin, destination, scheduled hour, day of week and distance, plus an always-predict-the-average-rate reference.
* **Hypothesis:** a gradient-boosted tree model with engineered features (origin traffic and recent delay rates by airport, carrier and route) beats the baseline by at least 0.05 PR-AUC on later, unseen flights. A gain under 0.02 refutes it; in between is partial support. F1 and ROC-AUC are also reported.
* **Split by date (2022):** train Jan–Apr, validation May, test Jun, deploy Jul.
* **Approved changes:** none. Two clarifications only: "recent" means the 7 days before the flight date, and cancelled and diverted flights are excluded because they have no arrival outcome.

## Dataset and architecture

* **Source:** Kaggle, [`Combined_Flights_2022.csv`](https://www.kaggle.com/datasets/robikscube/flight-delay-dataset-20182022?select=Combined_Flights_2022.csv) (version and download details in `evidence/source-manifest.json`). 1,415,293,445 bytes (1.42 GB), 61 columns, 4,078,318 rows, January to July 2022. Not a course-lab dataset. The full file is ingested and profiled; no sample is used.
* **Ingestion:** batch, manual, one static snapshot. A new snapshot would go to `v2/` with its own manifest. Raw is never overwritten (`--overwrite=false`). SHA-256 `b4cde15b…7824a3` identifies the file. The lake copy of `_manifest.json` was uploaded before the Kaggle version was added and is never overwritten; the repository copy is the complete one, with the same hash and size. The lake copy of _manifest.json was uploaded before the Kaggle version was added and is never overwritten; the repository copy is the complete one, with the same hash and size.
* **Schema, keys, assumptions and lineage:** [CATALOG.md](CATALOG.md) and [COLUMNS.md](COLUMNS.md). Tables are registered in Unity Catalog (`dsai3202_databricks.s_60303551.gold_flights`).

```mermaid
flowchart LR
  L["Laptop: Kaggle CSV"] -->|"scp, AzCopy"| VM["Azure VM: scripts and checks"]
  VM --> RAW[("ADLS Gen2: raw")]
  RAW -->|"Data Factory data flow"| BR[("processed: bronze by month")]
  BR -->|"Databricks job: clean, validate, publish"| GD[("curated: gold_flights, Unity Catalog")]
  GD --> FT[("curated: features_ts")]
  FT --> FS["Azure ML feature store"]
```

| Service | Role |
|---|---|
| ADLS Gen2 | Storage: `raw/`, `processed/`, `curated/` under `flights/combined_flights_2022/v1/` |
| Azure VM | Runs ingestion, checks and the feature build (Python, Azure CLI, AzCopy, DuckDB) |
| Data Factory | Converts raw CSV to typed Parquet in month folders (adds `data_split`) |
| Databricks + Unity Catalog | Job `clean → validate → publish`, Delta table `gold_flights`, catalog entry |
| Azure ML feature store | Versioned feature definitions (entity `Flight`, feature set `flight_features` v1 and v2) |

Layout: `raw/…/v1/` CSV + `_manifest.json` · `processed/…/v1/bronze/month=01…07/` · `curated/…/v1/runs/<run_id>/` (accepted, rejects, `features_v1`) · `curated/…/v1/gold_flights/` · `curated/…/v1/features_ts/` · `curated/…/v1/quality/` (run records).

## Run the pipeline

**Prerequisites:** an Azure subscription; an ADLS Gen2 account with `raw`, `processed`, `curated`; Data Factory whose managed identity has *Storage Blob Data Contributor* on it; a Databricks workspace with a Unity Catalog schema and a cluster; an Azure ML feature store; a VM with Python 3, Azure CLI and AzCopy. No credentials are stored in this repository; sign in with `az login`. The CSV is not in Git: download it from Kaggle and upload it as below.

```bash
python3 -m venv .venv && source .venv/bin/activate && pip install -r requirements.txt
source ~/.config/dsai3202/lab3.env; export SA RG LOC           # lake name and resource group
python3 tools/flights.py manifest <sha256-of-your-csv>         # source receipt; then: inspect
azcopy copy work/source/Combined_Flights_2022.csv "https://$SA.blob.core.windows.net/raw/flights/combined_flights_2022/v1/Combined_Flights_2022.csv" --overwrite=false
python3 tools/flights.py verify                                 # re-downloads and compares hashes
```
1. **Data Factory (portal-built):** recreate `adf/*.json` (linked service, 3 datasets, 2 pipelines, data flow, trigger) and run `pl_transform_flights` once with *Trigger now*. Re-running needs the `bronze/` folder deleted first. Check with `python3 tools/check_bronze.py`.
2. **Databricks:** import `databricks/lab6/*.py`; run `05_make_test_input` once; create the job from `databricks/lab6/job-export.json` (tasks `clean`, `validate`, `publish`; parameters lake, catalog, schema, version, `run_id={{job.run_id}}`, input_dir, expected_rows); *Run now*.
3. **Features:** `python3 tools/build_features.py --features "work/features_run/*.parquet" --bronze "work/bronze/*/*.parquet" --expected-rows <gold_rows> --run-id <job run id>`, upload `features_ts.parquet`, `python3 tools/check_spec.py spec/…/FeatureSetSpec.yaml "work/features_ts/*.parquet" <rows>`, then `az ml feature-set create --file spec/featureset_v2.yml …`.
4. **Documents:** `python3 tools/make_column_dictionary.py --bronze "work/bronze/*/*.parquet" --expected-accepted 3944916`.

## Results and features

**Row accounting (every row is explained):** 4,078,318 raw = 133,402 excluded (cancelled or diverted) + 0 invalid + 0 duplicates + 1 quarantined + **3,944,915 gold**.

| Check | Result | Evidence |
|---|---|---|
| Ingestion identity | Source, raw copy and manifest hashes match | `evidence/verify-1.txt` |
| Repeat ingestion | Second upload skipped, receipts unchanged | `evidence/retry-*.txt`, `evidence/receipts-*.tsv` |
| Parquet copy | 4,078,318 rows in and out, hashes match in Azure | `evidence/convert.txt`, `evidence/publish-check.txt` |
| Bronze vs raw | Row count equal to the raw CSV (asserted by every `clean` run); month by month in the Lab-5 notebook | `evidence/lab6/<run>/clean.json`, `databricks/lab5/` |
| Successful runs | Job runs `431312011309625` and `642041215727604` | `evidence/lab6/` |
| Safe rerun | The two runs hold identical gold and features (Delta versions 0 and 1) | `evidence/lab6/04_inspect_flights.html` |
| Controlled failure | Run `445882245804967` on a separate test input (81,473 rows, May labels all delayed): gate stopped it on `label_rate_by_month`; no publish, no features, gold unchanged | `gate.json`, same notebook |

**Quality gate (stops publication):** required columns and types, at least 1,000 rows, all 7 months present, delay rate 10–35% overall and 8–40% per month, no duplicate keys, at least 99% of non-excluded rows kept, quarantine under 2%. Rows with no scheduled elapsed time are quarantined; month imbalance and train/test rate shift only warn. Cleaning rules are listed in [CATALOG.md](CATALOG.md).

**EDA** (full table, no sample; [EDA.md](EDA.md)): 21.65% of flights are late. The rate climbs from 9.0% at 05:00 to 31.7% at 21:00. Post-departure `DepDel15` correlates 0.75 with the target, while every schedule feature stays under 0.16, so those columns are excluded and a modest gain from schedule features is expected. The test month has more late flights (23.9%) than training (20.7%). Cleaning keeps 92.8% to 99.1% of each carrier's flights.

**Features** ([FEATURES.md](FEATURES.md)): 15 features known two hours before departure: carrier, origin, destination, route, scheduled departure and arrival hour, day of week, month, distance, scheduled elapsed time, weekend flag, scheduled flights at the origin that hour, and delay rates over the previous 7 days for origin, carrier and route. Version 1 (16 candidates) was kept as a record; it held a constant (`year`) and three whole-period delay rates that use future flights. Version 2 replaces them. A build audit recomputed 1,016 sampled rows per rate from scratch with 0 mismatches. Versioned output: `features_ts.parquet` (3,944,915 rows, SHA-256 `10f304d8…caae217`, `evidence/lab7/`) and feature sets v1 and v2.

## Resource use and contributions

* **Resource choice:** processed data is stored as Parquet, not CSV: 103,608,121 bytes against 1,415,293,445 (13.7 times smaller), so storage and every later read cost less. The whole Databricks job from cleaning to publication took 168.6 seconds (`success.json`).
* **Cleanup steps:** keep trigger `tr_daily_flights` stopped, turn Data flow debug off, terminate the Databricks compute, stop (deallocate) the VM; keep the lake, factory and feature store; delete the GitHub token after submission.
* **Contributions:** Malek Al-Mareri: everything in this repository (ingestion, ETL, quality gate, features, documents). 
* **Reused code:** adapted from the course lab packages: Lab 3 `data.py` → `tools/flights.py`; Lab 4 ADF guide → `adf/`; Lab 5 `01_silver.py` → `databricks/lab5/`; Lab 6 job notebooks → `databricks/lab6/`; Lab 7 `add_event_ts.py` → `tools/build_features.py`. Changes: flight-specific cleaning rules, keys and gate thresholds, and point-in-time history features built with DuckDB.

* # Phase 2: Model, Evaluation and Deployment
 
## 1. Model and evaluation
 
**Hypothesis.** Gradient-boosted trees on 14 schedule and history features improve PR-AUC over a logistic-regression baseline on 6 features by at least 0.05 (supports), less than 0.02 (refutes), in between (partial support).
 
**Models**
 
| | Baseline | Candidate |
|---|---|---|
| Algorithm | Logistic regression (C=1.0) | Gradient-boosted trees (max_leaf_nodes=15, learning_rate=0.1, max_iter=200, min_samples_leaf=20) |
| Features | carrier, origin, dest, dep_hour, day_of_week, distance (6) | The 15 features of `flight_features` v2 minus `month` (14) |
| Registered as | `flight-delay-baseline:1` | `flight-delay-gbt:1` |
 
`month` is excluded because training covers only Jan-Apr, so later months would be unseen values. Encoders, scalers, imputers and the model are one pipeline fitted on the training split only.
 
**Split (time-based).** Train Jan-Apr 2022 (2,167,998 rows), validation May (589,376), test June (581,836), deploy July (605,705). The job records sizes, date ranges and a SHA-256 of the flight IDs for every split. The test split was never scored before the final evaluation.
 
**Validation comparison (Lab 8, 8 runs, all on validation only)**
 
| Run | Val PR-AUC | Train PR-AUC |
|---|---|---|
| No-skill reference (May delay rate) | 0.2103 | |
| Baseline (C=1) | 0.3441 | 0.3356 |
| Candidate, leaves-15 (selected) | 0.3708 | 0.4361 |
| Candidate, leaves-31 (default) | 0.3701 | 0.4692 |
| Candidate, leaves-63 | 0.3655 | 0.5025 |
 
- C (0.1, 1, 10) and min_samples_leaf (20, 200, 1000) had no measurable effect.
- More tree complexity widened the train-validation gap (0.065, 0.099, 0.137) without improving validation. The tree settings span 0.005, while baseline to candidate is 0.026.
- leaves-15 was selected on validation before the test month was scored: highest validation PR-AUC, smallest gap, fastest fit (`evidence/lab8/selection.md`).
**Final evaluation (Lab 9, run once; plan in `evidence/lab9/evaluation-plan.md`)**
 
| | June (test, decides) | July (later check) |
|---|---|---|
| No-skill PR-AUC | 0.2390 | 0.2346 |
| Baseline PR-AUC | 0.3675 | 0.3427 |
| Candidate PR-AUC | 0.4022 | 0.3809 |
| Gain | **+0.0347** | +0.0381 |
| F1 baseline -> candidate | 0.427 -> 0.443 | 0.417 -> 0.437 |
 
Thresholds come from validation (0.194 for the candidate). At that threshold the candidate catches 65% of late flights with 33.5% precision on June.
 
**Hypothesis outcome: partial support.** The gain of +0.035 is above the refutation line (0.02) and below the support line (0.05). The 95% day-block bootstrap interval is [+0.025, +0.043], which excludes both lines. The interval covers day-to-day sampling in June only, not training randomness or other months. July shows the same gain.
 
**Error slices.** Slice PR-AUCs are compared by relative improvement (candidate / baseline), because absolute values follow each slice's delay rate.
- Departure hour: the gain is about +8% to +12% in every band, so the larger evening gain is mostly a base-rate effect.
- Route history: the gain is +10.1% where the 7-day route history is present and +5.5% where it is empty (45,398 flights, 7.8%). This is a correlation: rare routes differ in other ways too.
- Carriers: the candidate does not help AA, YX or B6 (gains under +0.01) and is worse than the baseline for OO (0.2073 vs 0.2187).
**Calibration and examples of errors.** TODO: after running `cat evidence/lab9/calibration.csv` and viewing `top_errors.csv`, state whether the mean score tracks the delay rate in each bin, and describe two or three errors (what the model could not know, such as weather or same-day cascades).
 
**Limitations.** January-July 2022 only; no weather; completed flights only (cancelled and diverted excluded); no same-day delay history (it needs exact timestamps and time zones); clock times are local. The comparison changes both the algorithm and the feature set, so the gain cannot be attributed to one of them.
 
## 2. Traceability and deployment
 
- **Data:** asset `flight-features:1`, retained under a folder named by its SHA-256 (`10f304d8...`), verified byte-identical to the Phase 1 output.
- **Features:** feature set `flight_features:2`; the excluded features are recorded in each run.
- **Code:** training jobs ran at commit `22c8964`; seed 42.
- **Runs:** job names are in `evidence/lab8/jobs.txt` and `evidence/lab9/jobs.txt`; lineage is in `evidence/lab8/lineage.txt`.
- **Registered models:** both carry tags for the training job, commit, data hash, feature list, validation metrics, threshold, `test_scored_at_registration: no` and limitations (`evidence/lab9/model-gbt-v1.json`).
- **Deployed model:** `flight-delay-gbt:1`, chosen on validation before the test month was scored (`evidence/lab9/deployment-decision.md`).
- **Endpoint input:** computed features, not raw flights, because three inputs are 7-day history rates. The contract is in `deploy/CONTRACT.md`.
- **Repeatable setup:** `deploy/deploy.sh`, `endpoint.yml`, `deployment.yml`, `inference-env.yml`, `teardown.sh`. The decision threshold is read from the model's `val_threshold` tag.
- **Build problem and fix:** the first image build failed because the pin `azureml-inference-server-http==1.6.1` needs Python 3.11, while the image and the training environment use Python 3.10. I removed the pin and rebuilt as environment version 2, which kept the model on the Python it was trained on.
## 3. Verification and resource use
 
| Check | Result |
|---|---|
| Functional tests (valid input, null history, unseen carrier, 1,000-row maximum, invalid inputs, wrong key) | 16 of 16 passed. Invalid inputs return HTTP 424: Azure wraps the scoring script's 400 refusal. A wrong key returns 401 (`evidence/lab10/functional.json`). |
| Consistency: same 500 July rows through the saved model and the endpoint | 500 of 500 matched by id; largest difference 5.0e-07 (tolerance 1e-06); labels identical; threshold 0.193895 on both sides; RESULT: SAME (`evidence/lab10/consistency.txt`) |
| Latency vs plan (single row p95 <= 500 ms; 500 rows p95 <= 2000 ms; zero failures) | Single row p50 39 ms, p95 46 ms; 500-row batch p50 59 ms, p95 69 ms (about 8,365 rows/s); 0 failures; all targets met, measured from the client VM (`evidence/lab10/latency.txt`) |
| In-process model time (Lab 9, excludes network) | Baseline p50 4.9 ms, p95 5.2 ms; candidate p50 15.2 ms, p95 16.5 ms |
 
**Cost and cleanup.** One `Standard_DS2_v2` instance, no autoscaling, at about 0.137 USD an hour (about 3.29 USD a day). The endpoint is deleted after each session with `deploy/teardown.sh` and redeployed with `deploy/deploy.sh`; the model, data asset and environment stay registered. No compute is left running (`az ml compute list` prints nothing). TODO: add the exact cost from your own timings.
 
**Optional extension.** `deploy/webapp.py` is a small FastAPI page that calls the endpoint with the key held on the server. It has no password and uses plain HTTP, so port 8080 is opened only during demonstrations.
 
**Secrets.** The endpoint key is never committed or shown in slides.

## AI use

| Tool | What I asked | What it returned | What I changed |
|---|---|---|---|
| Claude | Support and refute statements for the hypothesis; models for H1 and baseline | Gains of 0.05 and 0.02; gradient-boosted trees and logistic regression | Added them to the hypothesis and report |
| Claude | Adapt Labs 3 to 7 to my flight data: ingestion, ADF, Databricks job, features, catalog and EDA documents | Step-by-step commands, scripts, notebooks, specs and drafts (`tools/`, `databricks/`, `spec/`, `CATALOG.md`, `EDA.md`, `FEATURES.md`) | Ran every step on my own Azure resources, reported errors and applied the fixes (DuckDB call, Spark save mode, cluster reference, folder paths), and checked results against raw counts and hashes |
| Claude | Draft this README | A draft built from my run outputs | Checked each number against the evidence files |
