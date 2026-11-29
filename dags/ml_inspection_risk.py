
"""Weekly restaurant inspection risk model training."""

import hashlib
import json
import os
from datetime import timedelta

import pendulum
from airflow.sdk import dag, task
from airflow.providers.standard.sensors.external_task import ExternalTaskSensor
from include.ml_auth import (
    bigquery_client, storage_client, get_identity_token,
)
from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator


# ============================================================
# Configuration
# ============================================================

PROJECT = os.getenv("GCP_PROJECT_ID", "sambisha-ba882-fall26")
MODEL_ID = "model-inspection-risk"

FEATURE_TABLE = f"{PROJECT}.nyc_analytics.ml_inspection_features"
REGISTRY = f"{PROJECT}." + os.getenv("ML_REGISTRY_DATASET", "mlops")

CONFIGS = [
    {
        "algorithm": "logistic_regression",
        "hyperparameters": {
            "max_iter": 1000,
        },
    },
    {
        "algorithm": "random_forest",
        "hyperparameters": {
            "n_estimators": 200,
            "max_depth": 10,
        },
    },
    {
        "algorithm": "gradient_boosting",
        "hyperparameters": {
            "n_estimators": 200,
            "max_depth": 3,
            "learning_rate": 0.05,
        },
    },
]


# ============================================================
# Helper functions
# ============================================================

def query(sql, **params):
    """Execute parameterized BigQuery SQL."""

    from google.cloud import bigquery

    client = bigquery_client(PROJECT)

    config = bigquery.QueryJobConfig(
        query_parameters=[
            bigquery.ScalarQueryParameter(key, "STRING", value)
            for key, value in params.items()
        ]
    )

    return list(
        client.query(sql, job_config=config).result()
    )


def feature_version():
    """Identify the observed version of the feature table."""

    from google.cloud import bigquery

    client = bigquery_client(PROJECT)
    table = client.get_table(FEATURE_TABLE)

    return table.modified.isoformat()


def stable_id(value):
    """Generate a deterministic identifier for retry safety."""

    return hashlib.sha256(value.encode()).hexdigest()[:20]


# ============================================================
# Weekly training DAG
# ============================================================


def upstream_logical_date(logical_date, **context):
    """Find the upstream daily interval for this ML run."""
    interval_end = context["data_interval_end"]
    upstream_end = interval_end.in_timezone("UTC").replace(
        hour=11, minute=0, second=0, microsecond=0
    )
    return upstream_end.subtract(days=1)


@dag(
    dag_id="ml_inspection_risk",
    schedule="30 11 * * 1",
    start_date=pendulum.datetime(
        2026, 11, 30, tz="UTC"
    ),
    catchup=False,
    max_active_runs=1,
    default_args={
        "retries": 1,
        "retry_delay": timedelta(minutes=3),
    },
    tags=["ba882", "phase2", "mlops"],
    description="Weekly restaurant inspection risk model training",
)
def ml_inspection_risk():

    # --------------------------------------------------------
    # Task 1: Register the model
    # --------------------------------------------------------

    @task
    def register_model():

        if os.getenv("ML_TRAINING_ENABLED", "false").lower() != "true":
            from airflow.exceptions import AirflowSkipException
            raise AirflowSkipException("ML training is disabled")


        query(
            f"""
            MERGE `{REGISTRY}.model` T
            USING (
                SELECT @model_id AS model_id
            ) S

            ON T.model_id = S.model_id

            WHEN NOT MATCHED THEN
                INSERT (
                    model_id,
                    name,
                    business_problem,
                    ticket_number,
                    owner,
                    created_at
                )
                VALUES (
                    S.model_id,
                    'Restaurant Inspection Risk',
                    'Prioritize restaurants likely to score 14 or higher',
                    NULL,
                    'Team 02',
                    CURRENT_TIMESTAMP()
                )
            """,
            model_id=MODEL_ID,
        )

        print(f"Registered model: {MODEL_ID}")

        return MODEL_ID

    # --------------------------------------------------------
    # Task 2: Register the training dataset
    # --------------------------------------------------------

    @task
    def register_dataset(model_id):

        version = feature_version()

        dataset_id = "dataset-" + stable_id(
            model_id + version
        )

        query(
            f"""
            MERGE `{REGISTRY}.dataset` T
            USING (
                SELECT
                    @dataset_id AS dataset_id,
                    COUNT(*) AS row_count
                FROM `{FEATURE_TABLE}`
            ) S

            ON T.dataset_id = S.dataset_id

            WHEN NOT MATCHED THEN
                INSERT (
                    dataset_id,
                    model_id,
                    data_version,
                    gcs_path,
                    row_count,
                    feature_count,
                    created_at
                )
                VALUES (
                    S.dataset_id,
                    @model_id,
                    @version,
                    NULL,
                    S.row_count,
                    11,
                    CURRENT_TIMESTAMP()
                )
            """,
            dataset_id=dataset_id,
            model_id=model_id,
            version=version,
        )

        if feature_version() != version:
            raise RuntimeError(
                "Feature table changed during registration"
            )

        print(f"Registered dataset: {dataset_id}")

        return {
            "dataset_id": dataset_id,
            "data_version": version,
        }

    # --------------------------------------------------------
    # Task 3: Calculate the historical score baseline
    # --------------------------------------------------------

    @task
    def calculate_baseline(dataset):

        if feature_version() != dataset["data_version"]:
            raise RuntimeError(
                "Feature table version changed"
            )

        rows = query(
            f"""
            WITH features AS (
                SELECT *
                FROM `{FEATURE_TABLE}`
            ),

            cutoff AS (
                SELECT
                    DATE_SUB(
                        MAX(inspection_date),
                        INTERVAL 6 MONTH
                    ) AS test_start
                FROM features
            ),

            median_score AS (
                SELECT
                    APPROX_QUANTILES(
                        last_inspection_score, 100
                    )[OFFSET(50)] AS median_value
                FROM features
                CROSS JOIN cutoff
                WHERE inspection_date < test_start
            ),

            test_data AS (
                SELECT
                    inspection_id,
                    CAST(label_not_a AS INT64) AS label,

                    CAST(
                        COALESCE(
                            last_inspection_score,
                            median_value
                        ) AS NUMERIC
                    ) AS score

                FROM features
                CROSS JOIN cutoff
                CROSS JOIN median_score

                WHERE inspection_date >= test_start
            ),

            ranked AS (
                SELECT
                    *,

                    ROW_NUMBER() OVER (
                        ORDER BY score DESC, inspection_id
                    ) AS risk_rank,

                    COUNT(*) OVER () AS total_rows,

                    RANK() OVER (
                        ORDER BY score
                    ) + (
                        COUNT(*) OVER (
                            PARTITION BY score
                        ) - 1
                    ) / 2.0 AS avg_rank

                FROM test_data
            ),

            stats AS (
                SELECT
                    COUNT(*) AS test_rows,

                    AVG(label) AS base_rate,

                    AVG(
                        IF(
                            risk_rank <= GREATEST(
                                1,
                                FLOOR(total_rows * 0.10)
                            ),
                            label,
                            NULL
                        )
                    ) AS hit_rate_top10,

                    COUNTIF(label = 1) AS positives,

                    COUNTIF(label = 0) AS negatives,

                    SUM(
                        IF(label = 1, avg_rank, 0)
                    ) AS rank_sum

                FROM ranked
            )

            SELECT
                test_rows,
                base_rate,
                hit_rate_top10,

                SAFE_DIVIDE(
                    rank_sum
                    - positives * (positives + 1) / 2.0,
                    positives * negatives
                ) AS auc,

                (
                    SELECT test_start FROM cutoff
                ) AS test_start_date

            FROM stats
            """
        )

        if feature_version() != dataset["data_version"]:
            raise RuntimeError(
                "Feature table changed during evaluation"
            )

        result = dict(rows[0])

        result["test_start_date"] = str(
            result["test_start_date"]
        )

        if result["auc"] is None:
            raise ValueError(
                "Baseline AUC could not be calculated"
            )

        print("Historical baseline:")
        print(json.dumps(result, default=str))

        return result

    # --------------------------------------------------------
    # Task 4: Prepare algorithm configurations
    # --------------------------------------------------------

    @task
    def prepare_training_runs(dataset, baseline, **context):

        airflow_run_id = context["run_id"]

        configurations = []

        for config in CONFIGS:

            run_id = "run-" + stable_id(
                airflow_run_id
                + config["algorithm"]
                + dataset["dataset_id"]
            )

            configurations.append(
                {
                    **config,
                    **dataset,
                    "run_id": run_id,
                    "airflow_run_id": airflow_run_id,
                }
            )

        return configurations

    # --------------------------------------------------------
    # Task 5: Train one model
    # Dynamically mapped across all three algorithms
    # --------------------------------------------------------

    @task
    def train_model(config):

        import requests

        if feature_version() != config["data_version"]:
            raise RuntimeError(
                "Feature table version changed"
            )

        url = os.environ["ML_TRAIN_URL"]

        params = {
            "algorithm": config["algorithm"],
            "hyperparameters": config["hyperparameters"],
        }

        query(
            f"""
            MERGE `{REGISTRY}.training_run` T
            USING (
                SELECT @run_id AS run_id
            ) S

            ON T.run_id = S.run_id

            WHEN NOT MATCHED THEN
                INSERT (
                    run_id,
                    model_id,
                    dataset_id,
                    airflow_run_id,
                    params,
                    status,
                    created_at
                )
                VALUES (
                    S.run_id,
                    @model_id,
                    @dataset_id,
                    @airflow_run_id,
                    PARSE_JSON(@params),
                    'RUNNING',
                    CURRENT_TIMESTAMP()
                )

            WHEN MATCHED THEN
                UPDATE SET status = 'RUNNING'
            """,
            run_id=config["run_id"],
            model_id=MODEL_ID,
            dataset_id=config["dataset_id"],
            airflow_run_id=config["airflow_run_id"],
            params=json.dumps(params),
        )

        try:

            response = requests.post(
                url,
                headers={
                    "Authorization": f"Bearer {get_identity_token(url)}",
                },
                json={
                    "run_id": config["run_id"],
                    "dataset_id": config["dataset_id"],
                    **params,
                },
                timeout=(15, 930),
            )

            response.raise_for_status()

            result = response.json()

            if feature_version() != config["data_version"]:
                raise RuntimeError(
                    "Feature table changed during training"
                )

            for key in (
                "run_id",
                "dataset_id",
                "algorithm",
            ):

                if result.get(key) != config[key]:
                    raise ValueError(
                        f"Unexpected response field: {key}"
                    )

            query(
                f"""
                UPDATE `{REGISTRY}.training_run`

                SET
                    metrics = PARSE_JSON(@metrics),
                    artifact = @artifact,
                    status = 'SUCCEEDED'

                WHERE run_id = @run_id
                """,
                metrics=json.dumps(result["metrics"]),
                artifact=result["artifact"],
                run_id=config["run_id"],
            )

            print(
                f"Completed training: {config['algorithm']}"
            )

            print(json.dumps(result, default=str))

            return result

        except Exception:

            query(
                f"""
                UPDATE `{REGISTRY}.training_run`

                SET status = 'FAILED'

                WHERE run_id = @run_id
                """,
                run_id=config["run_id"],
            )

            raise

    # --------------------------------------------------------
    # Task 6: Evaluate and select the best model
    # --------------------------------------------------------

    @task
    def select_best_model(results, baseline, dataset):

        results = list(results)

        if feature_version() != dataset["data_version"]:
            raise RuntimeError(
                "Feature table changed during experiment"
            )

        for result in results:

            metrics = result["metrics"]

            if (
                metrics["test_rows"] != baseline["test_rows"]
                or metrics["test_start_date"]
                != baseline["test_start_date"]
                or abs(
                    metrics["base_rate"]
                    - baseline["base_rate"]
                ) > 0.0001
            ):
                raise ValueError(
                    "Inconsistent evaluation datasets"
                )

        eligible = [
            result
            for result in results

            if (
                result["metrics"]["hit_rate_top10"]
                > baseline["hit_rate_top10"]

                and result["metrics"]["auc"]
                > baseline["auc"]
            )
        ]

        if not eligible:

            print(
                "No model outperformed both baseline metrics"
            )

            return {
                "eligible": False,
            }

        best = max(
            eligible,
            key=lambda result: (
                result["metrics"]["hit_rate_top10"],
                result["metrics"]["auc"],
            ),
        )

        print("Winning model:")
        print(json.dumps(best, default=str))

        return {
            **best,
            "eligible": True,
        }

    # --------------------------------------------------------
    # Task 7: Register the selected model version
    # --------------------------------------------------------

    @task
    def register_model_version(best):

        if not best["eligible"]:
            return {
                "eligible": False,
            }

        version_id = "version-" + stable_id(
            best["run_id"]
        )

        query(
            f"""
            MERGE `{REGISTRY}.model_version` T
            USING (
                SELECT @version_id AS model_version_id
            ) S

            ON T.model_version_id = S.model_version_id

            WHEN NOT MATCHED THEN
                INSERT (
                    model_version_id,
                    model_id,
                    training_run_id,
                    artifact_path,
                    metrics,
                    status,
                    created_at
                )
                VALUES (
                    S.model_version_id,
                    @model_id,
                    @run_id,
                    @artifact,
                    PARSE_JSON(@metrics),
                    'CANDIDATE',
                    CURRENT_TIMESTAMP()
                )
            """,
            version_id=version_id,
            model_id=MODEL_ID,
            run_id=best["run_id"],
            artifact=best["artifact"],
            metrics=json.dumps(best["metrics"]),
        )

        print(f"Registered model version: {version_id}")

        return {
            "eligible": True,
            "model_version_id": version_id,
        }

    # --------------------------------------------------------
    # Task 8: Check deployment eligibility
    # --------------------------------------------------------

    @task.short_circuit
    def promotion_allowed(candidate):

        enabled = (
            os.getenv(
                "ML_AUTO_PROMOTE",
                "false",
            ).lower() == "true"
        )

        if not enabled:
            print("Automatic deployment is disabled")

        if not candidate["eligible"]:
            print("No eligible model candidate")

        return candidate["eligible"] and enabled

    # --------------------------------------------------------
    # Task dependencies
    # --------------------------------------------------------


    upstream_ready = ExternalTaskSensor(
        task_id="wait_for_dbt_build",
        external_dag_id="nyc_food_safety_daily",
        external_task_id="dbt_build",
        allowed_states=["success"],
        failed_states=["failed", "upstream_failed", "skipped"],
        execution_date_fn=upstream_logical_date,
        mode="reschedule",
        poke_interval=60,
        timeout=1800,
        check_existence=True,
        retries=0,
    )

    model = register_model()
    model >> upstream_ready

    dataset = register_dataset(model)

    upstream_ready >> dataset

    baseline = calculate_baseline(dataset)

    configs = prepare_training_runs(
        dataset,
        baseline,
    )

    results = train_model.expand(
        config=configs
    )

    best = select_best_model(
        results,
        baseline,
        dataset,
    )

    candidate = register_model_version(best)

    gate = promotion_allowed(candidate)

    # --------------------------------------------------------
    # Task 9: Trigger the deployment DAG
    # --------------------------------------------------------

    deploy = TriggerDagRunOperator(
        task_id="trigger_deployment",
        trigger_dag_id="ml_deploy",
        conf={
            "model_version_id": (
                "{{ ti.xcom_pull("
                "task_ids='register_model_version'"
                ")['model_version_id'] }}"
            )
        },
    )

    gate >> deploy


ml_inspection_risk()
