
# ML Baseline Evaluation

## Business Objective

Prioritize NYC restaurants likely to receive a score of 14
or higher during their next routine inspection, supporting
risk-based inspection resource allocation.

## Dataset

Evaluation date: November 28, 2026.

Source: nyc_analytics.ml_inspection_features

| Metric | Result |
|---|---:|
| Total inspection records | 43,490 |
| Unique inspection IDs | 43,490 |
| Unique restaurants | 21,932 |
| Missing historical scores | 13,835 |
| Missing ZIP codes | 573 |
| Missing labels | 0 |
| Nonpositive historical intervals | 0 |

## Evaluation Methodology

A chronological train/test split reserves the most recent
six months of inspection records for evaluation.

The historical baseline ranks inspections by their previous
inspection score. Missing scores are replaced with an
approximate median calculated from training-period records.

Inspection IDs provide deterministic tie-breaking.
AUC is calculated using average ranks to account for tied scores.

## Baseline Results

| Metric | Result |
|---|---:|
| Test start date | April 28, 2026 |
| Test end date | October 28, 2026 |
| Test observations | 8,632 |
| Positive outcomes | 3,797 |
| Negative outcomes | 4,835 |
| Random selection hit rate | 43.99% |
| Historical baseline top-10% hit rate | 65.70% |
| Historical baseline AUC | 0.6006 |
| Lift over random selection | 1.49x |

## Preliminary Model Comparison

| Model | AUC | Top-10% Hit Rate |
|---|---:|---:|
| Historical baseline | 0.6006 | 65.70% |
| Logistic regression | 0.647 | 69.20% |
| Random forest | 0.644 | 67.80% |
| Gradient boosting | 0.648 | 68.20% |

The ML results come from the team's November 26 experiments,
whereas the baseline was evaluated on November 28.
These results are preliminary and do not constitute a
controlled same-dataset comparison.

## Business Interpretation

Historical inspection scores provide a strong business
baseline. Machine learning should demonstrate incremental
value beyond this information rather than being compared
exclusively against random selection.

Top-10% hit rate is the primary proposed selection metric
because it reflects inspection prioritization under limited
resources. AUC is a secondary ranking metric.

## Automated Data Quality Checks

Six additional dbt tests were implemented:

- Unique inspection identifiers.
- Non-null inspection identifiers.
- Non-null restaurant identifiers.
- Non-null inspection dates.
- Non-null target labels.
- Positive historical inspection intervals when available.

All six tests passed in dbt_dev_shanmati.

The selected dbt build completed successfully:

- Models built: 6
- Data tests passed: 31
- Errors: 0
- Warnings: 0

## MLOps Implementation

- ml_inspection_risk.py: weekly training, dynamic task
  mapping, baseline comparison and candidate registration.
- ml_deploy.py: model activation and deployment tracking.
- ml-predict-inspection: model retrieval and risk scoring.
- ml_score_daily.py: daily scoring orchestration and
  prediction validation.

## Limitations

The temporal test verifies one specific historical ordering
constraint rather than comprehensive leakage prevention.

The training function reads a live feature table.
Modification timestamps provide consistency checks but
do not guarantee immutable dataset versioning.

Model scores represent relative prioritization rather than
calibrated probabilities.

The training workflow recalculates the baseline during each
training cycle.

The Python implementation has passed syntax validation.
Airflow runtime, authentication and end-to-end integration
testing remain pending.

Automatic deployment and production scoring are disabled
by default until configuration and team approval.
