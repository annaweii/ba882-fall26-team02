
"""Daily restaurant inspection risk scoring."""

import os
from datetime import timedelta

import pendulum
from airflow.sdk import dag, task
from airflow.providers.standard.sensors.external_task import ExternalTaskSensor
from include.ml_auth import (
    bigquery_client, storage_client, get_identity_token,
)


PROJECT = os.getenv(
    "GCP_PROJECT_ID",
    "sambisha-ba882-fall26",
)

MODEL_ID = "model-inspection-risk"

REGISTRY = f"{PROJECT}." + os.getenv("ML_REGISTRY_DATASET", "mlops")

FEATURE_TABLE = (
    f"{PROJECT}.nyc_analytics.mart_restaurant_risk"
)

PREDICTIONS_TABLE = f"{REGISTRY}.predictions"



def upstream_logical_date(logical_date, **context):
    """Find the upstream daily interval for this ML run."""
    interval_end = context["data_interval_end"]
    upstream_end = interval_end.in_timezone("UTC").replace(
        hour=11, minute=0, second=0, microsecond=0
    )
    return upstream_end.subtract(days=1)


@dag(
    dag_id="ml_score_daily",
    schedule="30 11 * * *",
    start_date=pendulum.datetime(
        2026, 11, 29,
        tz="UTC",
    ),
    catchup=False,
    max_active_runs=1,
    default_args={
        "retries": 2,
        "retry_delay": timedelta(minutes=5),
    },
    tags=["ba882", "phase2", "mlops"],
    description="Generate daily restaurant risk predictions",
)
def ml_score_daily():

    # --------------------------------------------------------
    # Task 1: Check whether a model is available
    # --------------------------------------------------------

    @task.short_circuit
    def scoring_ready():

        from google.cloud import bigquery

        if os.getenv(
            "ML_SCORING_ENABLED",
            "false",
        ).lower() != "true":

            print("Daily scoring is disabled")
            return False

        client = bigquery_client(PROJECT)

        sql = f"""
            SELECT
                COUNT(*) AS active_models

            FROM `{REGISTRY}.deployment` d

            JOIN `{REGISTRY}.model_version` v
                ON d.model_version_id = v.model_version_id

            WHERE v.model_id = @model_id
                AND v.status = 'ACTIVE'
                AND d.traffic_split = 1.0
        """

        config = bigquery.QueryJobConfig(
            query_parameters=[
                bigquery.ScalarQueryParameter(
                    "model_id",
                    "STRING",
                    MODEL_ID,
                )
            ]
        )

        rows = list(
            client.query(
                sql,
                job_config=config,
            ).result()
        )

        active_models = rows[0]["active_models"]

        if active_models == 0:

            print("No active model available")
            return False

        if active_models != 1:

            raise RuntimeError(
                "Multiple active models detected"
            )

        return True

    # --------------------------------------------------------
    # Task 2: Validate the scoring dataset
    # --------------------------------------------------------

    @task
    def validate_features():

        from google.cloud import bigquery

        client = bigquery_client(PROJECT)

        sql = f"""
            SELECT
                COUNT(*) AS row_count,
                COUNT(DISTINCT camis) AS restaurant_count,
                COUNTIF(camis IS NULL) AS missing_ids,
                MIN(as_of_date) AS earliest_date,
                MAX(as_of_date) AS latest_date,
                MIN(built_at) AS earliest_build,
                MAX(built_at) AS latest_build

            FROM `{FEATURE_TABLE}`
        """

        rows = list(
            client.query(sql).result()
        )

        stats = dict(rows[0])

        if stats["row_count"] == 0:

            raise ValueError(
                "Scoring feature table is empty"
            )

        if stats["missing_ids"] > 0:

            raise ValueError(
                "Missing restaurant identifiers"
            )

        if (
            stats["row_count"]
            != stats["restaurant_count"]
        ):

            raise ValueError(
                "Duplicate restaurant identifiers"
            )

        if (
            stats["earliest_date"] is None
            or stats["earliest_date"]
            != stats["latest_date"]
        ):

            raise ValueError(
                "Invalid or inconsistent snapshot dates"
            )

        today = pendulum.now(
            "America/New_York"
        ).date()

        if (
            stats["earliest_build"] is None
            or pendulum.instance(
                stats["earliest_build"]
            ).in_timezone(
                "America/New_York"
            ).date() != today
        ):

            raise RuntimeError(
                "Today's restaurant feature build "
                "has not completed"
            )

        print("Scoring dataset validated:", stats)

        return {
            "row_count": stats["row_count"],
            "as_of_date": str(stats["latest_date"]),
        }

    # --------------------------------------------------------
    # Task 3: Call the prediction Cloud Function
    # --------------------------------------------------------

    @task
    def generate_predictions(features):

        import requests

        url = os.environ["ML_PREDICT_URL"]

        # Obtain an identity token for authenticated invocation.
        token = get_identity_token(url)

        response = requests.post(
            url,
            headers={
                "Authorization": f"Bearer {token}",
            },
            json={
                "dry_run": False,
            },
            timeout=(15, 300),
        )

        response.raise_for_status()

        result = response.json()

        if result.get("status") != "success":

            raise RuntimeError(
                "Prediction function did not succeed"
            )

        if not result.get("predictions_written"):

            raise RuntimeError(
                "Predictions were not written"
            )

        if (
            result["restaurants_scored"]
            != features["row_count"]
        ):

            raise RuntimeError(
                "Unexpected number of scored restaurants"
            )

        if (
            result["as_of_date"]
            != features["as_of_date"]
        ):

            raise RuntimeError(
                "Prediction snapshot date mismatch"
            )

        print("Prediction results:", result)

        return result

    # --------------------------------------------------------
    # Task 4: Validate the persisted predictions
    # --------------------------------------------------------

    @task
    def validate_predictions(result):

        from google.cloud import bigquery

        client = bigquery_client(PROJECT)

        sql = f"""
            SELECT
                COUNT(*) AS total_predictions,

                COUNT(DISTINCT camis)
                    AS unique_restaurants,

                COUNTIF(camis IS NULL)
                    AS missing_ids,

                COUNTIF(
                    risk_score IS NULL
                    OR IS_NAN(risk_score)
                    OR IS_INF(risk_score)
                    OR risk_score < 0
                    OR risk_score > 1
                ) AS invalid_scores,

                COUNTIF(
                    risk_level IS NULL
                    OR risk_level NOT IN (
                        'High', 'Medium', 'Low'
                    )
                ) AS invalid_risk_levels,

                COUNTIF(risk_level = 'High')
                    AS high_risk,

                COUNTIF(risk_level = 'Medium')
                    AS medium_risk,

                COUNTIF(risk_level = 'Low')
                    AS low_risk,

                COUNT(DISTINCT model_version_id)
                    AS model_versions,

                COUNTIF(
                    model_version_id IS NULL
                    OR model_version_id != @version_id
                ) AS incorrect_model_versions

            FROM `{PREDICTIONS_TABLE}`

            WHERE as_of_date = CAST(
                @snapshot_date AS DATE
            )
        """

        config = bigquery.QueryJobConfig(
            query_parameters=[
                bigquery.ScalarQueryParameter(
                    "snapshot_date",
                    "STRING",
                    result["as_of_date"],
                ),
                bigquery.ScalarQueryParameter(
                    "version_id",
                    "STRING",
                    result["model_version_id"],
                ),
            ]
        )

        rows = list(
            client.query(
                sql,
                job_config=config,
            ).result()
        )

        stats = dict(rows[0])

        if (
            stats["total_predictions"]
            != result["restaurants_scored"]
        ):

            raise RuntimeError(
                "Prediction row count mismatch"
            )

        if (
            stats["unique_restaurants"]
            != stats["total_predictions"]
        ):

            raise RuntimeError(
                "Duplicate restaurant predictions"
            )

        if (
            stats["missing_ids"] > 0
            or stats["invalid_scores"] > 0
            or stats["invalid_risk_levels"] > 0
            or stats["incorrect_model_versions"] > 0
            or stats["model_versions"] != 1
        ):

            raise RuntimeError(
                "Prediction data quality validation failed"
            )

        for category in (
            "high_risk",
            "medium_risk",
            "low_risk",
        ):

            if stats[category] != result[category]:

                raise RuntimeError(
                    f"Risk category mismatch: {category}"
                )

        print("Prediction validation passed:", stats)

        return stats

    # --------------------------------------------------------
    # Task dependencies
    # --------------------------------------------------------

    ready = scoring_ready()

    features = validate_features()

    predictions = generate_predictions(features)

    validated = validate_predictions(predictions)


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

    ready >> upstream_ready >> features


ml_score_daily()
