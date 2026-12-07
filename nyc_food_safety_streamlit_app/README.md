# Streamlit demo: NYC Restaurant Inspection Risk

A small data app on top of the tables our pipelines build in BigQuery.

| Tab | Shows | Source tables |
|---|---|---|
| Risk list | Today's ranked restaurants, filter by risk level, borough, cuisine, name | `mlops.predictions`, `nyc_analytics.mart_restaurant_risk` |
| Restaurant detail | One restaurant's rank, last score and grade, reviewed citation highlights | `nyc_analytics.mart_restaurant_citation_highlights` |
| Model | Live model vs. last-score baseline vs. random, recent training runs | `mlops.deployment`, `mlops.model_version`, `mlops.training_run`, `nyc_analytics.ml_inspection_features` |

The app only reads data. Query results are cached for one hour.

## 1. Create a read-only service account (project admin)

1. Google Cloud console → IAM & Admin → Service Accounts → **Create service account**, e.g. `streamlit-reader`.
2. Grant it **BigQuery Data Viewer** and **BigQuery Job User**.
3. Open the account → Keys → **Add key → JSON**. Keep this file private.

## 2. Deploy on Streamlit Community Cloud

1. Go to share.streamlit.io and sign in with GitHub.
2. **Create app** → repo `annaweii/ba882-fall26-team02`, branch `main`, main file `streamlit_app/app.py`.
3. Advanced settings → **Secrets**: paste the contents of `.streamlit/secrets.toml.example`, replacing the
   `[gcp_service_account]` values with the fields from the JSON key.
4. Deploy. The free tier sleeps when idle, so open the link a few minutes before presenting.

## Run locally

```bash
pip install -r streamlit_app/requirements.txt
cp streamlit_app/.streamlit/secrets.toml.example streamlit_app/.streamlit/secrets.toml  # fill in the key
streamlit run streamlit_app/app.py
```

Never commit `secrets.toml` (it is in `.gitignore`).
