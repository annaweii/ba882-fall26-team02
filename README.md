# NYC Restaurant Food Safety — Team 2 (BA882, Fall 2026)

**Which NYC restaurants should inspectors visit first, and why?**

This repository holds a cloud data pipeline that loads NYC restaurant inspections and
food-related 311 complaints every morning, models them in BigQuery with dbt, predicts
which restaurants are likely to fail to earn an A at their next routine inspection, and
uses Gemini to turn violation codes into plain-English highlights for the dashboard.

| Phase | Question it answers | What it delivers |
|---|---|---|
| 1. Data pipeline | **Where** is food-safety risk concentrated? | Daily ingestion → BigQuery → dbt → Looker Studio |
| 2. MLOps | **Which** restaurants are likely to fail next? | Weekly training, model registry, daily risk scores |
| 3. GenAI | **Why** is a restaurant flagged? | Reviewed Gemini labels + citation highlights per restaurant |

**Dashboard:** [Looker Studio report](https://datastudio.google.com/reporting/69200efd-ebba-45fa-9eb5-75c463d0189c)

---

## Architecture

```mermaid
flowchart LR
    A[NYC Open Data<br/>Socrata API] --> B[nyc_food_safety_daily<br/>Airflow on Astronomer]
    B --> C[(BigQuery raw<br/>nyc_restaurants)]
    C --> D[dbt: staging → intermediate<br/>→ marts + ML features]
    D --> E[(BigQuery<br/>nyc_analytics)]
    E --> F[Looker Studio]
    E --> G[ml_inspection_risk<br/>weekly training]
    G --> H[Cloud Function<br/>ml-train-inspection]
    H --> I[(GCS model bucket<br/>+ mlops registry)]
    I --> J[ml_deploy]
    J --> K[ml_score_daily]
    K --> L[Cloud Function<br/>ml-predict-inspection]
    L --> M[(mlops.predictions)]
    M --> F
    E --> N[Gemini via BigQuery<br/>remote model]
    N --> O[Human-reviewed labels<br/>dbt seed]
    O --> E
```

---

## Pipelines (Airflow DAGs)

All DAGs run on Astronomer (deployment **BA882 Team Project**). Cron schedules are in **UTC**
(11:00 UTC = 6:00am Eastern in winter). The deployment hibernates outside 6–8am Eastern, so
every scheduled run falls inside that window.

| Pipeline | Scheduled | When it runs | Depends on | Purpose / notes |
|---|---|---|---|---|
| `nyc_food_safety_daily` | Yes | `0 11 * * *` (daily, 6:00am ET) | — | `inspections` → `complaints_311` → `dbt_build` → `genai_label_proposals`. Loads raw data with MERGE (no duplicates), builds and tests every dbt model (including the ML feature table and citation highlights), then asks Gemini to draft labels for up to 10 unreviewed violation codes (switch: `ENABLE_GENAI_LABEL_PROPOSALS`). 2 retries. |
| `ml_inspection_risk` | Yes | `30 11 * * 1` (Mondays, 6:30am ET) | `nyc_food_safety_daily` (`dbt_build` must succeed) | Weekly training: registers the dataset, computes the baseline, trains 3 models in parallel (logistic regression, random forest, gradient boosting) through `ml-train-inspection`, picks the best and registers a candidate version. If it beats the baseline and auto-promote is on, it triggers `ml_deploy`. |
| `ml_deploy` | No | Triggered by `ml_inspection_risk` (or manually with a `model_version_id`) | `ml_inspection_risk` | Validates the model artifact in GCS and activates exactly one model version in `mlops.deployment`. |
| `ml_score_daily` | Yes | `30 11 * * *` (daily, 6:30am ET) | `nyc_food_safety_daily` (`dbt_build`) and an active model from `ml_deploy` | Calls `ml-predict-inspection` to score every restaurant in `mart_restaurant_risk`; writes `mlops.predictions` (risk score + High / Medium / Low), then validates the output. |
| `nyc_food_safety_cosmos_test` | No | Manual | — | The same dbt project rendered by **Astronomer Cosmos**, one Airflow task per model and test, in a scratch dataset (`nyc_analytics_cosmos_test`). Tests that compare two tables run as separate tasks after both tables are built. Used for visibility and testing; production stays on `dbt_build`. |

**Safety switches.** The ML DAGs only do real work when these Astronomer environment variables
are `true`: `ML_TRAINING_ENABLED`, `ML_AUTO_PROMOTE`, `ML_DEPLOY_ENABLED`, `ML_SCORING_ENABLED`.

**GenAI label proposals** (`genai_violation_label_proposals`) run as the last step of the daily
DAG when `ENABLE_GENAI_LABEL_PROPOSALS=true`. Drafts are reviewed by a person before they are added
to the `violation_labels_reviewed` seed; only reviewed labels reach the dashboard.

---

## Data

| Source | Dataset ID | Load pattern |
|---|---|---|
| DOHMH Restaurant Inspection Results | `43nn-pn8j` | Full refresh each morning, merged on a row key; history table keeps records that disappear from the source |
| 311 Service Requests (Food Poisoning, Food Establishment) | `erm2-nwe9` | First load from 2023-01-01, then a 30-day lookback, merged on `unique_key` |

**BigQuery (project `sambisha-ba882-fall26`)**

| Dataset | Owner | Contents |
|---|---|---|
| `nyc_restaurants` | Python loaders | Raw tables (`raw_inspections`, `raw_inspections_history`, `raw_311_complaints`) |
| `nyc_analytics` | dbt | Staging views, intermediate views, marts, ML features, citation highlights |
| `mlops` | Airflow + Cloud Functions | `model`, `dataset`, `training_run`, `model_version`, `deployment`, `predictions` |
| `genai` | GenAI setup | Gemini remote model used from BigQuery |

**dbt layers:** `staging` (clean, typed) → `intermediate` (inspections rebuilt from violation
rows, restaurant history) → `marts/core` (facts and dimensions) → `marts/reporting`
(dashboard tables) · `ml` (training features) · `genai` (label proposals) · `seeds`
(reviewed labels). Tests cover keys, nulls, relationships and a leakage check
(no feature may use data from on or after the inspection date).

**Semantic layer.** Models and columns carry plain-English `description:` fields, and
`persist_docs` copies them into BigQuery table and column metadata, so analysts, BI tools and
future natural-language (NL2SQL) interfaces see what each field means.

---

## Machine learning

- **Question:** will a restaurant score 14 or more (fail to earn an A) at its next routine
  inspection? About 40% of routine inspections do.
- **Features:** only information known *before* each inspection: last score and grade, days since
  the last inspection, 12-month critical violations, ZIP-level 311 food complaints, borough, cuisine.
- **Evaluation:** time-based split (train on older inspections, test on the latest 6 months).
- **Result (production training run, Dec 5, 2026):** all three models scored AUC ≈ 0.65. The winner
  (gradient boosting) caught about **68% failing restaurants in its top 10%**, versus **44%** at random
  and **66%** for the "previous score" baseline. It beat the baseline, so the pipeline promoted and
  deployed it automatically.
- **Daily output:** `mlops.predictions` scores every restaurant (31,526 on Dec 5): the top 10% are
  labelled High, the next 20% Medium, the rest Low.
- Details: [`dbt/nyc_food_safety/docs/ml_baseline_evaluation.md`](dbt/nyc_food_safety/docs/ml_baseline_evaluation.md)

## Generative AI

Free-text Gemini summaries were tested first and sometimes overstated what the data showed, so
the design moved to a safer pattern: Gemini **drafts short labels for violation codes**, a person
**reviews** them, and SQL **assembles** each restaurant's citation highlights
(`mart_restaurant_citation_highlights`). The first 18 reviewed labels cover about 92% of recent
critical citations; uncovered codes stay visible by their official code.

---

## Repository layout

```
dags/                       Airflow DAGs (the pipelines above)
include/extract/            Python loaders for the two NYC Open Data sources
include/dbt_runner.py       Runs `dbt build` for the daily DAG
include/ml_auth.py          Google credentials for ML tasks
dbt/nyc_food_safety/        dbt project (models, tests, seeds, macros, docs)
functions/                  Cloud Functions: ml-train-inspection, ml-predict-inspection
requirements.txt            Python packages for the Airflow image
```

## Deploying

- DAG-only changes: `astro deploy <deployment-id> --dags` (about a minute).
- dbt, requirements or Dockerfile changes: `astro deploy <deployment-id>` (full image).
- Cloud Functions: `gcloud functions deploy …` from `functions/<name>/`.
- Secrets (the service-account key, the dbt connection) live only in Astronomer environment
  variables, never in this repository.

## Team 2

Anna Wei · Hamza Tariq · Sambisha Godi · Shanmathi Sivakumar · Tzu Hsuan Liu · Zixuan Zhu
