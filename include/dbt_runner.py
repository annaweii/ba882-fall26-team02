"""Run NYC Food Safety dbt models from the Astronomer Airflow deployment."""

import json
import os
import subprocess
import tempfile
from contextlib import contextmanager
from pathlib import Path

import yaml


DBT_PROJECT_DIR = Path(__file__).resolve().parents[1] / "dbt" / "nyc_food_safety"
PRODUCTION_DATASET = "nyc_analytics"
GENAI_MODEL = "genai_violation_label_proposals"


@contextmanager
def _prod_profile():
    """Write a temporary dbt profile and service-account key, then clean up."""

    project = os.environ["GCP_PROJECT_ID"].strip()
    key_json = os.environ["GCP_SA_KEY_JSON"]

    # Validate the credentials without printing their contents.
    credentials = json.loads(key_json)
    if credentials.get("type") != "service_account":
        raise ValueError("Expected Google service-account credentials")

    with tempfile.TemporaryDirectory(prefix="nyc_dbt_") as directory:
        temp_dir = Path(directory)
        key_path = temp_dir / "service_account.json"
        profile_path = temp_dir / "profiles.yml"

        key_path.write_text(key_json, encoding="utf-8")
        key_path.chmod(0o600)

        profile = {
            "nyc_food_safety": {
                "target": "prod",
                "outputs": {
                    "prod": {
                        "type": "bigquery",
                        "method": "service-account",
                        "project": project,
                        "dataset": PRODUCTION_DATASET,
                        "location": "US",
                        "threads": 1,
                        "keyfile": str(key_path),
                        "job_execution_timeout_seconds": 300,
                        "job_retries": 1,
                    }
                },
            }
        }

        profile_path.write_text(
            yaml.safe_dump(profile),
            encoding="utf-8",
        )
        profile_path.chmod(0o600)

        yield temp_dir


def run_dbt_build():
    """Build and test production dbt models after raw ingestion succeeds."""

    with _prod_profile() as profiles_dir:
        command = [
            "dbt",
            "build",
            "--project-dir",
            str(DBT_PROJECT_DIR),
            "--profiles-dir",
            str(profiles_dir),
            "--target",
            "prod",
            "--exclude",
            "setup_check",
        ]

        print("Running production dbt build in dataset:", PRODUCTION_DATASET)
        subprocess.run(command, check=True, cwd=DBT_PROJECT_DIR)


def genai_proposals_enabled():
    """The Gemini drafting step runs only when the team switches it on."""

    return os.getenv("ENABLE_GENAI_LABEL_PROPOSALS", "false").strip().lower() == "true"


def run_genai_label_proposals():
    """Ask Gemini to draft labels for up to 10 unreviewed critical violation codes.

    Drafts land in nyc_analytics.genai_violation_label_proposals for human review.
    They never reach the dashboard until a reviewer adds them to the
    violation_labels_reviewed seed.
    """

    with _prod_profile() as profiles_dir:
        command = [
            "dbt",
            "build",
            "--project-dir",
            str(DBT_PROJECT_DIR),
            "--profiles-dir",
            str(profiles_dir),
            "--target",
            "prod",
            "--select",
            GENAI_MODEL,
            "--vars",
            json.dumps({"enable_genai_label_proposals": True}),
        ]

        print("Drafting Gemini label proposals with model:", GENAI_MODEL)
        subprocess.run(command, check=True, cwd=DBT_PROJECT_DIR)

        print("Running production dbt build in dataset:", PRODUCTION_DATASET)
        subprocess.run(command, check=True, cwd=DBT_PROJECT_DIR)
