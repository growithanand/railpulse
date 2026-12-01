# RailPulse project plan

## Objective

Build an end-to-end, reproducible platform that turns MetroPT-3 compressor telemetry into validated
Delta data products, point-in-time-correct health features, operational alert episodes, and
maintenance decision support.

## Delivery status

The original plan was intentionally broader than the final portfolio scope. This table now
distinguishes completed work from ideas that were deliberately deferred after the held-out result.

| Phase | Deliverable | Status | Outcome |
| --- | --- | --- | --- |
| 1 | Repository, package, tests, and local setup | Complete | Reproducible environments and automated quality checks |
| 2 | Official dataset verification and data contract | Complete | Source, licence, checksums, schema, units, intervals, and ambiguities documented |
| 3 | Bronze ingestion | Complete | Source-aligned Delta tables, traceable metadata, reconciliation, and zero-insert reruns |
| 4 | Silver validation and quarantine | Complete | Accepted/quarantine outputs, quality reasons, gap checks, and identifier reconciliation |
| 5 | Gold compressor cycles | Complete | 15,766 deterministic cycles with tested boundary and censoring semantics |
| 6 | Temporal features and failure horizons | Complete | Past-only features, two-hour labels, leakage tests, and immutable snapshots |
| 7 | SQL and operational evidence | Complete | Independent table audits and six validated read-only dashboard datasets |
| 8 | Engineering baselines | Complete | Interpretable rule-based baselines were measured and rejected where evidence was weak |
| 9 | Model comparison | Complete | Two fixed logistic-regression candidates compared; the simpler candidate retained for evaluation |
| 10 | Event-level evaluation | Complete | Lead time, event detection, and false alerts per operating day measured chronologically |
| 11 | MLflow tracking | Complete | One managed parent run and two nested candidate runs recorded |
| 12 | Alert episodes | Complete | Persistence, merging, cooldown, event matching, and policy selection tested |
| 13 | Dashboard | Review | Unpublished 13-widget AI/BI draft created; final manual visual review remains |
| 14 | Historical stream replay | Deferred | Batch reproducibility was prioritized; streaming is not needed for the final case-study claim |
| 15 | Maintenance-policy simulator | Deferred | Cost simulation would be misleading while the selected model is not production-ready |
| 16 | CI and Databricks deployment configuration | Complete | GitHub Actions checks and validated Databricks bundle resources are in place |
| 17 | Final documentation and review | Review | README, demonstration guide, limitations, and résumé evidence complete; dashboard sign-off remains |

Each phase was delivered in smaller logical units so implementation, tests, and documentation
remained easy to review. Modelling started only after provenance, failure events, labels,
chronological splits, and leakage controls were documented.

## Closeout decision

RailPulse does not need streaming, an additional anomaly model, or a hypothetical maintenance-cost
simulator to support its final portfolio claim. The governed batch platform and evaluation process
are complete, while the held-out evidence correctly rejects the current predictive model. Any new
model must be a separate versioned experiment with richer sensor features and a new future test
boundary; it must not reopen or retune the frozen July result.

The remaining closeout gate is deliberately small:

1. Manually review the unpublished dashboard at desktop width.
2. Confirm that the readiness warning is prominent and every widget renders correctly.
3. Stop the SQL warehouse after the review.
4. Decide separately whether the dashboard should be published and shared.

## Architectural sequence

1. `bronze.telemetry_raw` and `bronze.failure_reports_raw` preserve source records and ingestion
   metadata.
2. Silver validation produces accepted telemetry, quarantine records, normalized failure events,
   and data-quality metrics.
3. Gold transformations produce cycles, temporal features, horizons, scores, alerts, reliability
   summaries, and policy results.
4. MLflow records reproducibility metadata; Databricks SQL exposes decision-support views.

## Quality gates used in every phase

- Formatting, linting, import checks, and applicable unit/integration tests pass.
- Counts, schemas, and quality assertions reconcile where data is transformed.
- Temporal work has explicit leakage and chronological-split tests.
- Generated outputs are inspected and limitations are recorded.
- Changes remain focused, documented, and reviewable through the repository history.
