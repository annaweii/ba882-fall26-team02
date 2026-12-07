"""NYC Food Safety: restaurant inspection risk demo (BA882 Team 02).

Reads the tables our Airflow pipelines build in BigQuery:
  mlops.predictions                       daily risk scores (ml_score_daily)
  mlops.deployment / model_version        which model is live (ml_deploy)
  mlops.training_run                      weekly training results (ml_inspection_risk)
  nyc_analytics.mart_restaurant_risk      restaurant facts (dbt)
  nyc_analytics.mart_restaurant_citation_highlights   reviewed citation labels (dbt + Gemini)
  nyc_analytics.ml_inspection_features    used to recompute the last-score baseline
"""

import altair as alt
import pandas as pd
import streamlit as st
from google.cloud import bigquery
from google.oauth2 import service_account

PROJECT = st.secrets.get("gcp_project", "sambisha-ba882-fall26")
ANALYTICS = f"{PROJECT}.nyc_analytics"
MLOPS = f"{PROJECT}.mlops"

st.set_page_config(page_title="NYC Restaurant Inspection Risk", layout="wide")


# ---------------------------------------------------------------- data access
@st.cache_resource
def get_client() -> bigquery.Client:
    info = dict(st.secrets["gcp_service_account"])
    creds = service_account.Credentials.from_service_account_info(info)
    return bigquery.Client(project=PROJECT, credentials=creds)


@st.cache_data(ttl=3600, show_spinner=False)
def run_query(sql: str) -> pd.DataFrame:
    return get_client().query(sql).to_dataframe()


def load_risk_list() -> pd.DataFrame:
    return run_query(f"""
        WITH latest AS (
            SELECT MAX(as_of_date) AS d FROM `{MLOPS}.predictions`
        )
        SELECT
            p.camis, p.risk_score, p.risk_level, p.as_of_date, p.model_version_id,
            r.restaurant_name, r.borough, r.zip_code, r.cuisine_description,
            r.last_inspection_date, r.last_inspection_score, r.last_graded_grade,
            r.days_since_last_inspection, r.critical_violation_count_12m,
            r.inspection_count_12m, r.zip_food_complaint_count_90d,
            h.citation_highlights_12m
        FROM `{MLOPS}.predictions` p
        JOIN latest ON p.as_of_date = latest.d
        LEFT JOIN `{ANALYTICS}.mart_restaurant_risk` r USING (camis)
        LEFT JOIN `{ANALYTICS}.mart_restaurant_citation_highlights` h USING (camis)
        ORDER BY p.risk_score DESC
    """)


def load_active_model() -> pd.DataFrame:
    return run_query(f"""
        SELECT
            d.model_version_id, d.deployed_at, v.created_at,
            JSON_VALUE(t.params, '$.algorithm') AS algorithm,
            SAFE_CAST(JSON_VALUE(v.metrics, '$.hit_rate_top10') AS FLOAT64) AS hit_rate_top10,
            SAFE_CAST(JSON_VALUE(v.metrics, '$.auc') AS FLOAT64) AS auc,
            SAFE_CAST(JSON_VALUE(v.metrics, '$.base_rate') AS FLOAT64) AS base_rate,
            JSON_VALUE(v.metrics, '$.test_start_date') AS test_start_date
        FROM `{MLOPS}.deployment` d
        JOIN `{MLOPS}.model_version` v USING (model_version_id)
        LEFT JOIN `{MLOPS}.training_run` t ON t.run_id = v.training_run_id
        ORDER BY d.deployed_at DESC
        LIMIT 1
    """)


def load_training_runs() -> pd.DataFrame:
    return run_query(f"""
        SELECT
            created_at, status,
            JSON_VALUE(params, '$.algorithm') AS algorithm,
            SAFE_CAST(JSON_VALUE(metrics, '$.hit_rate_top10') AS FLOAT64) AS hit_rate_top10,
            SAFE_CAST(JSON_VALUE(metrics, '$.auc') AS FLOAT64) AS auc
        FROM `{MLOPS}.training_run`
        WHERE status = 'SUCCEEDED'
        ORDER BY created_at DESC
        LIMIT 30
    """)


def load_baseline() -> pd.DataFrame:
    # Same "rank by last inspection score" baseline that ml_inspection_risk computes.
    return run_query(f"""
        WITH features AS (SELECT * FROM `{ANALYTICS}.ml_inspection_features`),
        cutoff AS (SELECT DATE_SUB(MAX(inspection_date), INTERVAL 6 MONTH) AS test_start FROM features),
        median_score AS (
            SELECT APPROX_QUANTILES(last_inspection_score, 100)[OFFSET(50)] AS median_value
            FROM features CROSS JOIN cutoff WHERE inspection_date < test_start
        ),
        test_data AS (
            SELECT inspection_id, CAST(label_not_a AS INT64) AS label,
                   CAST(COALESCE(last_inspection_score, median_value) AS NUMERIC) AS score
            FROM features CROSS JOIN cutoff CROSS JOIN median_score
            WHERE inspection_date >= test_start
        ),
        ranked AS (
            SELECT *,
                   ROW_NUMBER() OVER (ORDER BY score DESC, inspection_id) AS risk_rank,
                   COUNT(*) OVER () AS total_rows,
                   RANK() OVER (ORDER BY score) + (COUNT(*) OVER (PARTITION BY score) - 1) / 2.0 AS avg_rank
            FROM test_data
        ),
        stats AS (
            SELECT AVG(label) AS base_rate,
                   AVG(IF(risk_rank <= GREATEST(1, FLOOR(total_rows * 0.10)), label, NULL)) AS hit_rate_top10,
                   COUNTIF(label = 1) AS positives, COUNTIF(label = 0) AS negatives,
                   SUM(IF(label = 1, avg_rank, 0)) AS rank_sum
            FROM ranked
        )
        SELECT base_rate, hit_rate_top10,
               SAFE_DIVIDE(rank_sum - positives * (positives + 1) / 2.0, positives * negatives) AS auc
        FROM stats
    """)


def fmt_pct(x) -> str:
    return "n/a" if pd.isna(x) else f"{x:.0%}"


# Risk level colors: (cell background, text color)
RISK_COLORS = {
    "High": ("#f8d7da", "#9b1c1c"),
    "Medium": ("#fff3c4", "#8a6100"),
    "Low": ("#d9f2dc", "#1e6b2a"),
}


def risk_cell_style(level) -> str:
    bg, fg = RISK_COLORS.get(level, ("transparent", "inherit"))
    return f"background-color: {bg}; color: {fg}; font-weight: 600"


def risk_badge(level) -> str:
    bg, fg = RISK_COLORS.get(level, ("#eeeeee", "#333333"))
    return (f'<span style="background:{bg}; color:{fg}; font-weight:700; '
            f'padding:4px 14px; border-radius:6px; font-size:1.6rem">{level}</span>')


# ---------------------------------------------------------------- layout
st.title("NYC Restaurant Inspection Risk")
st.caption(
    "Which restaurants should inspectors visit first, and why? "
    "Scores refresh every morning from our Airflow pipelines on Astronomer."
)

try:
    risk = load_risk_list()
except Exception as e:  # missing secrets or permissions
    st.error(
        "Could not read from BigQuery. Check that the service account key is in "
        "Streamlit secrets and has BigQuery Data Viewer + Job User roles."
    )
    st.exception(e)
    st.stop()

if risk.empty:
    st.warning("No predictions found in mlops.predictions yet.")
    st.stop()

as_of = pd.to_datetime(risk["as_of_date"].iloc[0]).strftime("%b %d, %Y")
tab_list, tab_detail, tab_model = st.tabs(["Risk list", "Restaurant detail", "Model"])

# ---- Tab 1: risk list
with tab_list:
    c1, c2, c3, c4 = st.columns(4)
    c1.metric("Scored on", as_of)
    c2.metric("Restaurants scored", f"{len(risk):,}")
    c3.metric("High risk", f"{(risk['risk_level'] == 'High').sum():,}")
    c4.metric("Medium risk", f"{(risk['risk_level'] == 'Medium').sum():,}")

    f1, f2, f3, f4 = st.columns([1, 1, 1.4, 1.6])
    levels = f1.multiselect("Risk level", ["High", "Medium", "Low"], default=["High"])
    boroughs = sorted(risk["borough"].dropna().unique())
    borough = f2.selectbox("Borough", ["All"] + boroughs)
    cuisines = sorted(risk["cuisine_description"].dropna().unique())
    cuisine = f3.selectbox("Cuisine", ["All"] + cuisines)
    search = f4.text_input("Search by name")

    view = risk[risk["risk_level"].isin(levels)] if levels else risk
    if borough != "All":
        view = view[view["borough"] == borough]
    if cuisine != "All":
        view = view[view["cuisine_description"] == cuisine]
    if search:
        view = view[view["restaurant_name"].str.contains(search, case=False, na=False)]

    view = view.reset_index(drop=True)
    view.insert(0, "rank", view.index + 1)
    st.caption(f"{len(view):,} restaurants match. Ranked by risk score, highest first.")
    table = view[["rank", "restaurant_name", "borough", "zip_code", "cuisine_description",
                  "risk_level", "risk_score", "last_inspection_date", "last_inspection_score",
                  "last_graded_grade", "days_since_last_inspection"]]
    st.dataframe(
        table.style.map(risk_cell_style, subset=["risk_level"]),
        hide_index=True,
        width="stretch",
        height=480,
        column_config={
            "rank": "Rank",
            "restaurant_name": "Restaurant",
            "borough": "Borough",
            "zip_code": "ZIP",
            "cuisine_description": "Cuisine",
            "risk_level": "Risk",
            "risk_score": st.column_config.NumberColumn("Risk score", format="%.2f"),
            "last_inspection_date": st.column_config.DateColumn("Last inspected"),
            "last_inspection_score": st.column_config.NumberColumn("Last score", format="%d"),
            "last_graded_grade": "Last grade",
            "days_since_last_inspection": st.column_config.NumberColumn("Days since", format="%d"),
        },
    )
    st.caption("Scores rank restaurants against each other; they are not exact probabilities.")

# ---- Tab 2: restaurant detail
with tab_detail:
    options = risk.assign(
        label=risk["restaurant_name"].fillna("Unknown") + "  ·  " + risk["borough"].fillna("")
        + " " + risk["zip_code"].fillna("") + "  (" + risk["camis"] + ")"
    )
    choice = st.selectbox(
        "Choose a restaurant (list starts with the highest risk)",
        options["label"].tolist(),
    )
    r = options[options["label"] == choice].iloc[0]
    rank = int(r.name) + 1

    st.subheader(r["restaurant_name"])
    st.caption(f"{r['cuisine_description']} · {r['borough']} {r['zip_code']} · CAMIS {r['camis']}")

    m1, m2, m3, m4 = st.columns(4)
    with m1:
        st.caption("Risk level")
        st.markdown(risk_badge(r["risk_level"]), unsafe_allow_html=True)
    m2.metric("Citywide rank", f"{rank:,} of {len(risk):,}")
    m3.metric("Last score", "n/a" if pd.isna(r["last_inspection_score"]) else f"{r['last_inspection_score']:.0f}")
    m4.metric("Last grade", r["last_graded_grade"] if pd.notna(r["last_graded_grade"]) else "n/a")

    st.markdown("#### Why it was flagged: critical citations in the last 12 months")
    highlights = r["citation_highlights_12m"]
    if pd.isna(highlights) or not str(highlights).strip():
        st.info("No citation highlights available for this restaurant.")
    else:
        for item in str(highlights).split("; "):
            st.markdown(f"- {item}")
    st.caption(
        "Labels were drafted by Gemini and reviewed by a team member before use. "
        "Counts come straight from inspection records through SQL."
    )

    st.markdown("#### Recent history")
    h1, h2, h3, h4 = st.columns(4)
    h1.metric("Last inspected", "n/a" if pd.isna(r["last_inspection_date"])
              else pd.to_datetime(r["last_inspection_date"]).strftime("%b %d, %Y"))
    h2.metric("Inspections, 12 months", int(r["inspection_count_12m"] or 0))
    h3.metric("Critical violations, 12 months", int(r["critical_violation_count_12m"] or 0))
    h4.metric("Food complaints in ZIP, 90 days", int(r["zip_food_complaint_count_90d"] or 0))

# ---- Tab 3: model
with tab_model:
    active = load_active_model()
    baseline = load_baseline()

    if active.empty:
        st.warning("No deployed model found in mlops.deployment.")
    else:
        a = active.iloc[0]
        b = baseline.iloc[0] if not baseline.empty else None
        algo = (a["algorithm"] or "model").replace("_", " ")

        st.markdown(
            f"**Live model:** {algo} · version `{a['model_version_id']}` · "
            f"deployed {pd.to_datetime(a['deployed_at']).strftime('%b %d, %Y')}"
        )
        st.caption(
            "Every Monday three models are trained. The best one only replaces the live model "
            "if it beats the last-score baseline on both top-10% hit rate and AUC."
        )

        rows = [{"group": "Random pick", "hit_rate": a["base_rate"], "auc": 0.5}]
        if b is not None:
            rows.append({"group": "Last-score baseline", "hit_rate": b["hit_rate_top10"], "auc": b["auc"]})
        rows.append({"group": f"{algo.capitalize()} (deployed)", "hit_rate": a["hit_rate_top10"], "auc": a["auc"]})
        comp = pd.DataFrame(rows)
        comp["label"] = comp.apply(lambda x: f"{fmt_pct(x['hit_rate'])}  (AUC {x['auc']:.2f})", axis=1)

        colors = ["#d9d9d9", "#a9bfdc", "#5a9e4b"][: len(comp)]
        base = alt.Chart(comp).encode(
            y=alt.Y("group:N", sort=None, title=None, axis=alt.Axis(labelFontSize=13, labelLimit=260)),
            x=alt.X("hit_rate:Q", title="Top-10% hit rate", scale=alt.Scale(domain=[0, 1]),
                    axis=alt.Axis(format="%", tickCount=5)),
        )
        bars = base.mark_bar(height=34).encode(
            color=alt.Color("group:N", scale=alt.Scale(domain=comp["group"].tolist(), range=colors),
                            legend=None))
        text = base.mark_text(align="left", dx=6, fontSize=13).encode(text="label:N")
        st.altair_chart((bars + text).properties(height=200), width="stretch")
        st.caption(
            f"Test set: inspections since {a['test_start_date']}. Hit rate = share of the 10% "
            "highest-ranked inspections that ended with a score of 14 or more (no A)."
        )

    st.markdown("#### Recent weekly training runs")
    runs = load_training_runs()
    if runs.empty:
        st.info("No completed training runs yet.")
    else:
        runs["trained_on"] = pd.to_datetime(runs["created_at"]).dt.strftime("%Y-%m-%d")
        st.dataframe(
            runs[["trained_on", "algorithm", "hit_rate_top10", "auc"]],
            hide_index=True,
            width="stretch",
            column_config={
                "trained_on": "Trained on",
                "algorithm": "Algorithm",
                "hit_rate_top10": st.column_config.NumberColumn("Top-10% hit rate", format="%.3f"),
                "auc": st.column_config.NumberColumn("AUC", format="%.3f"),
            },
        )

st.divider()
st.caption(
    "BA882 Team 02 · Data: NYC DOHMH inspections and 311 complaints (NYC Open Data) · "
    "Pipelines: Airflow on Astronomer, dbt, BigQuery, Cloud Functions, Gemini · "
    "[GitHub](https://github.com/annaweii/ba882-fall26-team02)"
)
