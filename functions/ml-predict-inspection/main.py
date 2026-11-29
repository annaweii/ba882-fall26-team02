
"""Score restaurant inspection risk using the active ML model."""

import json
import os
import pickle
import re
import uuid

import functions_framework
import numpy as np
import pandas as pd

from google.cloud import bigquery
from google.cloud import storage


# ============================================================
# Configuration
# ============================================================

PROJECT = os.getenv(
    "GCP_PROJECT_ID",
    "sambisha-ba882-fall26",
).strip()

MODEL_BUCKET = os.getenv(
    "MODEL_BUCKET",
    "sambisha-ba882-fall26-ml-models",
).strip()

MODEL_ID = "model-inspection-risk"

REGISTRY = f"{PROJECT}." + os.getenv("ML_REGISTRY_DATASET", "mlops")

FEATURE_TABLE = os.getenv(
    "ML_SCORE_FEATURE_TABLE",
    f"{PROJECT}.nyc_analytics.mart_restaurant_risk",
)

PREDICTIONS_TABLE = os.getenv(
    "ML_PREDICTIONS_TABLE",
    f"{REGISTRY}.predictions",
)

NUMERIC_FEATURES = [
    "days_since_last_inspection",
    "last_inspection_score",
    "inspection_count_12m",
    "average_inspection_score_12m",
    "inspections_with_critical_count_12m",
    "critical_violation_count_12m",
    "zip_food_complaint_count_90d",
]

CATEGORICAL_FEATURES = [
    "borough",
    "cuisine_description",
    "last_graded_grade",
]

FLAG_FEATURES = [
    "is_first_inspection",
]

PREDICTION_SCHEMA = [
    bigquery.SchemaField("camis", "STRING"),
    bigquery.SchemaField("risk_score", "FLOAT64"),
    bigquery.SchemaField("risk_level", "STRING"),
    bigquery.SchemaField("as_of_date", "DATE"),
    bigquery.SchemaField("model_version_id", "STRING"),
    bigquery.SchemaField("scored_at", "TIMESTAMP"),
]


# ============================================================
# Model retrieval
# ============================================================

def get_active_model(client):
    """Retrieve exactly one active inspection risk model."""

    sql = f"""
        SELECT
            v.model_version_id,
            v.training_run_id,
            v.artifact_path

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

    if len(rows) != 1:
        raise ValueError(
            "Expected exactly one active model deployment. "
            f"Found {len(rows)}."
        )

    return dict(rows[0])


def load_model(active):
    """Download and deserialize the trusted model artifact."""

    artifact_path = active["artifact_path"]

    expected_path = (
        f"gs://{MODEL_BUCKET}/{MODEL_ID}/"
        f"{active['training_run_id']}/model.pkl"
    )

    if artifact_path != expected_path:
        raise ValueError("Unexpected model artifact path")

    bucket_name, blob_name = (
        artifact_path[5:].split("/", 1)
    )

    client = storage.Client(project=PROJECT)

    blob = client.bucket(
        bucket_name
    ).blob(blob_name)

    bundle = pickle.loads(
        blob.download_as_bytes()
    )

    if bundle["model_id"] != MODEL_ID:
        raise ValueError("Incorrect model identity")

    if bundle["run_id"] != active["training_run_id"]:
        raise ValueError("Incorrect training run identity")

    if bundle["numeric_features"] != NUMERIC_FEATURES:
        raise ValueError("Numeric feature mismatch")

    if bundle["categorical_features"] != CATEGORICAL_FEATURES:
        raise ValueError("Categorical feature mismatch")

    if bundle["flag_features"] != FLAG_FEATURES:
        raise ValueError("Flag feature mismatch")

    return bundle


# ============================================================
# Feature retrieval
# ============================================================

def load_features(client):
    """Retrieve the latest restaurant feature snapshot."""

    columns = ", ".join(
        ["camis", "as_of_date"]
        + NUMERIC_FEATURES
        + CATEGORICAL_FEATURES
    )

    sql = f"""
        SELECT {columns}

        FROM `{FEATURE_TABLE}`

        WHERE as_of_date = (
            SELECT MAX(as_of_date)
            FROM `{FEATURE_TABLE}`
        )

        ORDER BY camis
    """

    df = client.query(sql).to_dataframe()

    if df.empty:
        raise ValueError("Scoring dataset is empty")

    if df["camis"].isna().any():
        raise ValueError("Missing restaurant identifiers")

    if df["camis"].duplicated().any():
        raise ValueError("Duplicate restaurant identifiers")

    if df["as_of_date"].nunique() != 1:
        raise ValueError("Multiple scoring snapshot dates")

    return df


def prepare(df):
    """Apply the same input typing as the training function."""

    df = df.copy()

    for col in NUMERIC_FEATURES:

        df[col] = pd.to_numeric(
            df[col],
            errors="coerce",
        ).astype(float)

    for col in CATEGORICAL_FEATURES:

        df[col] = (
            df[col]
            .astype("object")
            .where(df[col].notna(), "UNKNOWN")
            .astype(str)
        )

    df["is_first_inspection"] = (
        df["last_inspection_score"]
        .isna()
        .astype(int)
    )

    return df


# ============================================================
# Generate predictions
# ============================================================

def score_restaurants(df, bundle, model_version_id):
    """Generate risk scores and relative priority categories."""

    df = prepare(df)

    feature_columns = (
        NUMERIC_FEATURES
        + CATEGORICAL_FEATURES
        + FLAG_FEATURES
    )

    model = bundle["model"]

    scores = model.predict_proba(
        df[feature_columns]
    )[:, 1]

    if not np.isfinite(scores).all():
        raise ValueError("Non-finite risk scores detected")

    if ((scores < 0) | (scores > 1)).any():
        raise ValueError("Risk score outside expected range")

    predictions = pd.DataFrame({
        "camis": df["camis"].astype(str),
        "risk_score": scores.astype(float),
        "as_of_date": pd.to_datetime(
            df["as_of_date"]
        ).dt.date,
        "model_version_id": model_version_id,
        "scored_at": pd.Timestamp.now(tz="UTC"),
    })

    predictions = predictions.sort_values(
        by=["risk_score", "camis"],
        ascending=[False, True],
    ).reset_index(drop=True)

    total = len(predictions)

    high_count = max(1, int(total * 0.10))

    medium_end = max(
        high_count,
        int(total * 0.30),
    )

    predictions["risk_level"] = "Low"

    predictions.loc[
        predictions.index < medium_end,
        "risk_level",
    ] = "Medium"

    predictions.loc[
        predictions.index < high_count,
        "risk_level",
    ] = "High"

    return predictions[
        [
            "camis",
            "risk_score",
            "risk_level",
            "as_of_date",
            "model_version_id",
            "scored_at",
        ]
    ]


# ============================================================
# Save predictions to BigQuery
# ============================================================

def save_predictions(client, predictions):
    """Replace one snapshot date atomically."""

    destination = PREDICTIONS_TABLE

    if not re.fullmatch(
        r"[\w-]+\.[\w]+\.[\w]+",
        destination,
    ):
        raise ValueError("Invalid predictions table name")

    # Create the output table only if it does not exist.
    table = bigquery.Table(
        destination,
        schema=PREDICTION_SCHEMA,
    )

    table.time_partitioning = bigquery.TimePartitioning(
        type_=bigquery.TimePartitioningType.DAY,
        field="as_of_date",
    )

    client.create_table(
        table,
        exists_ok=True,
    )

    project, dataset, _ = destination.split(".")

    staging_table = (
        f"{project}.{dataset}."
        f"_predictions_stage_{uuid.uuid4().hex}"
    )

    stage = bigquery.Table(
        staging_table,
        schema=PREDICTION_SCHEMA,
    )

    stage.expires = (
        pd.Timestamp.now(tz="UTC")
        + pd.Timedelta(hours=2)
    ).to_pydatetime()

    client.create_table(stage)

    try:

        load_config = bigquery.LoadJobConfig(
            schema=PREDICTION_SCHEMA,
            write_disposition="WRITE_EMPTY",
        )

        client.load_table_from_dataframe(
            predictions,
            staging_table,
            job_config=load_config,
        ).result()

        snapshot_date = predictions[
            "as_of_date"
        ].iloc[0]

        sql = f"""
            BEGIN TRANSACTION;

            DELETE FROM `{destination}`
            WHERE as_of_date = @snapshot_date;

            INSERT INTO `{destination}` (
                camis,
                risk_score,
                risk_level,
                as_of_date,
                model_version_id,
                scored_at
            )

            SELECT
                camis,
                risk_score,
                risk_level,
                as_of_date,
                model_version_id,
                scored_at

            FROM `{staging_table}`;

            COMMIT TRANSACTION;
        """

        config = bigquery.QueryJobConfig(
            query_parameters=[
                bigquery.ScalarQueryParameter(
                    "snapshot_date",
                    "DATE",
                    snapshot_date,
                )
            ]
        )

        client.query(
            sql,
            job_config=config,
        ).result()

    finally:

        # Only remove the temporary table created by this call.
        client.delete_table(
            staging_table,
            not_found_ok=True,
        )


# ============================================================
# HTTP Cloud Function entry point
# ============================================================

@functions_framework.http
def predict(request):
    """Generate and optionally persist daily risk scores."""

    if request.method != "POST":
        return (
            json.dumps({"error": "POST required"}),
            405,
            {"Content-Type": "application/json"},
        )

    try:

        body = request.get_json(silent=True) or {}

        dry_run = body.get("dry_run", True)

        if not isinstance(dry_run, bool):
            raise ValueError("dry_run must be a boolean")

        client = bigquery.Client(project=PROJECT)

        active = get_active_model(client)

        bundle = load_model(active)

        features = load_features(client)

        predictions = score_restaurants(
            features,
            bundle,
            active["model_version_id"],
        )

        if not dry_run:

            if os.getenv(
                "ML_PREDICT_WRITE_ENABLED",
                "false",
            ).lower() != "true":

                raise RuntimeError(
                    "Prediction writes are disabled"
                )

            save_predictions(
                client,
                predictions,
            )

        counts = predictions[
            "risk_level"
        ].value_counts()

        result = {
            "status": "success",
            "dry_run": dry_run,
            "model_version_id": active["model_version_id"],
            "algorithm": bundle["algorithm"],
            "as_of_date": str(
                predictions["as_of_date"].iloc[0]
            ),
            "restaurants_scored": int(len(predictions)),
            "high_risk": int(counts.get("High", 0)),
            "medium_risk": int(counts.get("Medium", 0)),
            "low_risk": int(counts.get("Low", 0)),
            "predictions_written": not dry_run,
        }

        print(json.dumps(result))

        return (
            json.dumps(result),
            200,
            {"Content-Type": "application/json"},
        )

    except Exception as exc:

        print(json.dumps({
            "event": "prediction_failed",
            "error": str(exc),
        }))

        return (
            json.dumps({
                "status": "failed",
                "error": str(exc),
            }),
            500,
            {"Content-Type": "application/json"},
        )
