"""Google Cloud authentication helpers for ML pipelines."""

import json
import os

from google.cloud import bigquery, storage
from google.oauth2 import service_account
from google.oauth2 import id_token
from google.auth.transport.requests import Request


def get_credentials():
    key_json = os.getenv("GCP_SA_KEY_JSON")

    if key_json:
        return service_account.Credentials.from_service_account_info(
            json.loads(key_json),
            scopes=["https://www.googleapis.com/auth/cloud-platform"],
        )

    return None


def bigquery_client(project):
    return bigquery.Client(
        project=project,
        credentials=get_credentials(),
    )


def storage_client(project):
    return storage.Client(
        project=project,
        credentials=get_credentials(),
    )


def get_identity_token(audience):
    key_json = os.getenv("GCP_SA_KEY_JSON")
    request = Request()

    if key_json:
        credentials = (
            service_account.IDTokenCredentials
            .from_service_account_info(
                json.loads(key_json),
                target_audience=audience,
            )
        )
        credentials.refresh(request)
        return credentials.token

    return id_token.fetch_id_token(request, audience)
