# Final evaluation plan (written before the test month was scored)

Models: flight-delay-baseline:1 (logistic regression, 6 features) and flight-delay-gbt:1 (gradient-boosted trees, 14 features).
Both were trained on the train split only (Jan-Apr 2022). Model choices were made on the validation split (May 2022).
Holdout: the test split (June 2022). July 2022 (deploy split) is reported as a later-period check and decides nothing.
Metric for the hypothesis: PR-AUC gain of the candidate over the baseline on the same test rows.
Rule: gain >= 0.05 supports the hypothesis; gain < 0.02 refutes it; in between is partial support. A 95% day-block bootstrap interval is reported.
Thresholds for F1, precision and recall come from validation. Nothing is tuned on the test or deploy splits.
The model that will be deployed is flight-delay-gbt:1, chosen on validation before this evaluation, whatever the test result.
The result is reported as it comes out, including a refutation.
