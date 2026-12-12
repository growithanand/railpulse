# RailPulse

**Metro air-compressor data engineering and model evaluation**

[![CI](https://github.com/growithanand/railpulse/actions/workflows/ci.yml/badge.svg)](https://github.com/growithanand/railpulse/actions/workflows/ci.yml)

Can sensor readings warn of an air-compressor failure before it begins? RailPulse tests that
question with the [UCI MetroPT-3 dataset](https://archive.ics.uci.edu/dataset/791/metropt%2B3%2B):
1,516,948 telemetry records and four published failure records. The project follows those inputs
through Databricks tables, point-in-time features, model experiments, and a dashboard.

The data pipeline reconciled the source records and produced repeatable tables. The selected model
and alert rule detected the one validation failure but missed the one held-out failure while
producing 73 false alert episodes. **It is not production-ready.**

## From source data to model evidence

```mermaid
flowchart LR
    A["Official telemetry and failure records"] --> B["Bronze<br/>Source and lineage"]
    B --> C["Silver<br/>Validation and quarantine"]
    C --> D["Gold<br/>Cycles, features, and labels"]
    D --> E["MLflow<br/>Model comparison"]
    E --> F["Held-out evaluation"]
    F --> G["AI/BI dashboard"]
```

- **Bronze** preserves the original source values, file identity, and record lineage.
- **Silver** validates telemetry and failure reports, keeping rejected records in quarantine with
  reasons. All 1,516,948 telemetry rows and four failure records were accepted. The quality summary
  still records 354 material gaps in the telemetry sequence.
- **Gold** identifies 15,766 loaded compressor cycles and builds two-hour failure labels and
  features available at each prediction time. The modelling view has 15,272 trainable rows,
  including 22 positive labels; 494 rows remain excluded with documented reasons.

Databricks Jobs run the layers in dependency order without a schedule. Unity Catalog holds the
tables, and Delta merges reconcile reruns: unchanged managed inputs inserted zero duplicate rows.
The transformations and job definitions are in `src/railpulse/` and `resources/`.

## What the model showed

A prediction is made when an observed loaded cycle ends: will a published failure start within the
next two hours? Training uses records before June 2020, June is validation, and records from July
onward form the held-out test. Features use information available by the prediction time.

Two logistic-regression candidates were tracked in MLflow. The motor-current-only candidate had
higher validation AUPRC than the candidate that also used cycle durations and idle time
(0.011954 versus 0.008632). The motor-current model was retained, with an alert rule requiring a
validation-derived threshold to be crossed in two consecutive cycles. Both choices were fixed before
the held-out period was evaluated once; that run saved aggregate results only.

| Measure | Validation | Held-out test |
| --- | ---: | ---: |
| Rows / positive rows | 4,730 / 5 | 4,217 / 13 |
| AUPRC | 0.011954 | 0.001671 |
| Failure events detected | 1 of 1 | 0 of 1 |
| Warning before detected failure | 27 min 41 sec | None |
| False alert episodes | 33 | 73 |
| False alerts per operating day | 1.1786 | 1.1774 |

The false-alert burden stayed near 1.18 episodes per day, but the model missed the held-out
failure. Each period contains only one independent failure event, so the validation result cannot
support a reliability claim. The final decision is `NOT_PRODUCTION_READY`; the held-out result is
kept as observed.

## Dashboard

The [dashboard definition](dashboards/railpulse_maintenance_dashboard.lvdash.json) and
[SQL datasets](sql/maintenance_dashboard_queries.sql) are source-controlled. Six read-only datasets
cover the final model result, data-product counts, telemetry quality, daily cycle activity, and
monthly failure summaries. The one-page, 13-widget AI/BI draft is unpublished and unscheduled.
Its final visual review is still pending.

## Run the repository checks

Raw telemetry and generated Delta storage are not stored in Git. Download MetroPT-3 from UCI and
follow the [data placement guide](data/README.md). On Windows, the non-Spark checks run in a virtual
environment:

```powershell
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -e ".[dev,spark,tracking]"
.\.venv\Scripts\python.exe -m ruff check .
.\.venv\Scripts\python.exe -m ruff format --check .
.\.venv\Scripts\python.exe -m pytest -m "not spark"
```

Spark/Delta integration was verified separately in Ubuntu WSL with Python 3.12 and JDK 21; see the
[Bronze ingestion guide](docs/bronze_ingestion.md). GitHub Actions runs Ruff and the non-Spark
tests.

## Evidence and source

- [Data contract](docs/data_contract.md) and [source manifest](docs/dataset_manifest.json)
- [Managed Silver reconciliation](docs/managed_silver_first_run.md) and
  [Gold modelling-view reconciliation](docs/managed_modeling_view_v2_first_run.md)
- [Model comparison](docs/managed_model_candidate_comparison_first_run.md) and
  [held-out evaluation](docs/managed_sealed_test_evaluation_result.md)
- [Dashboard contract](docs/maintenance_dashboard_contract.md) and
  [portfolio demonstration guide](docs/portfolio_demo.md)

MetroPT-3 is published by UCI under CC BY 4.0
([DOI 10.24432/C5VW3R](https://doi.org/10.24432/C5VW3R)).
Its four failure records are too few to establish model performance across a fleet. RailPulse makes
no claim of prevented failures, reduced downtime, or maintenance cost savings.
