
"""Deploy an eligible restaurant inspection risk model."""

import hashlib
import os
from datetime import timedelta

import pendulum
from airflow.sdk import dag, task
from include.ml_auth import (
    bigquery_client, storage_client, get_identity_token,
)

PROJECT = os.getenv("GCP_PROJECT_ID", "sambisha-ba882-fall26")
REGISTRY = f"{PROJECT}." + os.getenv("ML_REGISTRY_DATASET", "mlops")
MODEL_ID = "model-inspection-risk"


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

    return list(client.query(sql, job_config=config).result())


@dag(
    dag_id="ml_deploy",
    schedule=None,
    start_date=pendulum.datetime(
        2026, 11, 29, tz="America/New_York"
    ),
    catchup=False,
    max_active_runs=1,
    default_args={
        "retries": 1,
        "retry_delay": timedelta(minutes=2),
    },
    tags=["ba882", "phase2", "mlops"],
    description="Activate a selected inspection risk model version",
)
def ml_deploy():

    @task
    def get_candidate(**context):
        """Retrieve the requested model version."""

        conf = context["dag_run"].conf or {}
        version_id = conf.get("model_version_id")

        if not version_id:
            raise ValueError("model_version_id is required")

        rows = query(
            f"""
            SELECT
                v.model_version_id,
                v.model_id,
                v.training_run_id,
                v.artifact_path,
                v.status
            FROM `{REGISTRY}.model_version` v

            JOIN `{REGISTRY}.training_run` r
                ON v.training_run_id = r.run_id
                AND v.model_id = r.model_id

            WHERE v.model_version_id = @version_id
                AND v.model_id = @model_id
                AND v.status IN ('CANDIDATE', 'ACTIVE')
                AND r.status = 'SUCCEEDED'
                AND v.artifact_path = r.artifact
            """,
            version_id=version_id,
            model_id=MODEL_ID,
        )

        if len(rows) != 1:
            raise ValueError(
                f"Expected one eligible model version: {version_id}"
            )

        candidate = dict(rows[0])

        print("Selected candidate:", candidate)

        return candidate

    @task
    def validate_artifact(candidate):
        """Confirm the model artifact exists in GCS."""

        from google.cloud import storage

        artifact_path = candidate["artifact_path"]

        expected_bucket = os.getenv(
            "MODEL_BUCKET",
            "sambisha-ba882-fall26-ml-models",
        )

        expected_path = (
            f"gs://{expected_bucket}/{MODEL_ID}/"
            f"{candidate['training_run_id']}/model.pkl"
        )

        if artifact_path != expected_path:
            raise ValueError("Unexpected model artifact path")

        bucket_name, blob_name = artifact_path[5:].split("/", 1)

        client = storage_client(PROJECT)

        blob = client.bucket(bucket_name).blob(blob_name)

        if not blob.exists():
            raise FileNotFoundError(artifact_path)

        endpoint_url = os.environ["ML_PREDICT_URL"]

        print(f"Validated artifact: {artifact_path}")

        return {
            **candidate,
            "endpoint_url": endpoint_url,
        }

    @task
    def activate_model(candidate, **context):
        """Atomically activate the model and record deployment."""

        if os.getenv("ML_DEPLOY_ENABLED", "false").lower() != "true":
            raise RuntimeError(
                "Deployment disabled. Team approval required."
            )

        version_id = candidate["model_version_id"]

        deployment_id = "deployment-" + hashlib.sha256(
            (
                context["run_id"] + version_id
            ).encode()
        ).hexdigest()[:20]

        query(
            f"""
            BEGIN TRANSACTION;

            ASSERT (
                SELECT COUNT(*) = 1
                FROM `{REGISTRY}.model_version`
                WHERE model_version_id = @version_id
                    AND model_id = @model_id
                    AND status IN ('CANDIDATE', 'ACTIVE')
            ) AS 'Invalid model version';

            IF NOT EXISTS (
                SELECT 1
                FROM `{REGISTRY}.deployment`
                WHERE deployment_id = @deployment_id
            ) THEN

                UPDATE `{REGISTRY}.deployment`
                SET traffic_split = 0.0
                WHERE model_version_id IN (
                    SELECT model_version_id
                    FROM `{REGISTRY}.model_version`
                    WHERE model_id = @model_id
                )
                AND traffic_split > 0;

                UPDATE `{REGISTRY}.model_version`
                SET status = 'RETIRED'
                WHERE model_id = @model_id
                    AND status = 'ACTIVE'
                    AND model_version_id != @version_id;

                UPDATE `{REGISTRY}.model_version`
                SET status = 'ACTIVE'
                WHERE model_version_id = @version_id
                    AND model_id = @model_id;

                INSERT INTO `{REGISTRY}.deployment` (
                    deployment_id,
                    model_version_id,
                    endpoint_url,
                    traffic_split,
                    deployed_at
                )
                VALUES (
                    @deployment_id,
                    @version_id,
                    @endpoint_url,
                    1.0,
                    CURRENT_TIMESTAMP()
                );

            END IF;

            COMMIT TRANSACTION;
            """,
            model_id=MODEL_ID,
            version_id=version_id,
            deployment_id=deployment_id,
            endpoint_url=candidate["endpoint_url"],
        )

        print(f"Activated model version: {version_id}")

        return {
            "model_version_id": version_id,
            "deployment_id": deployment_id,
        }

    @task
    def verify_deployment(deployment):
        """Verify exactly one deployment receives active traffic."""

        rows = query(
            f"""
            SELECT
                d.deployment_id,
                d.model_version_id,
                d.traffic_split,
                v.status

            FROM `{REGISTRY}.deployment` d

            JOIN `{REGISTRY}.model_version` v
                ON d.model_version_id = v.model_version_id

            WHERE v.model_id = @model_id
                AND d.traffic_split > 0
            """,
            model_id=MODEL_ID,
        )

        if len(rows) != 1:
            raise RuntimeError(
                "Expected exactly one active deployment"
            )

        active = dict(rows[0])

        if (
            active["deployment_id"] != deployment["deployment_id"]
            or active["model_version_id"] != deployment["model_version_id"]
            or active["traffic_split"] != 1.0
            or active["status"] != "ACTIVE"
        ):
            raise RuntimeError("Deployment verification failed")

        print("Verified deployment:", active)

        return active

    candidate = get_candidate()
    validated = validate_artifact(candidate)
    deployment = activate_model(validated)
    verify_deployment(deployment)


ml_deploy()
