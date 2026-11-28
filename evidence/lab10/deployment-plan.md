# Deployment plan (written before the endpoint was measured)

Model: flight-delay-gbt version 1, chosen on validation. Interface: computed features (see deploy/CONTRACT.md).
Performance target: single-row request p95 <= 500 ms; 500-row request p95 <= 2000 ms; zero failed requests; measured from the client VM.
Consistency: the same 500 fixed July rows through the saved model and the endpoint, matched by id; probabilities within 1e-6, labels identical.
Cost choice: one Standard_DS2_v2 instance, no autoscaling (0.137 USD an hour); the endpoint is deleted between sessions and redeployed with deploy/deploy.sh.
