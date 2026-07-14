import streamlit as st
import duckdb
import pandas as pd
import plotly.express as px

st.set_page_config(
    page_title="GitHub Activity Pipeline",
    page_icon="🐙",
    layout="wide"
)

@st.cache_resource
def get_connection():
    return duckdb.connect("data/github.duckdb", read_only=True)

con = get_connection()

@st.cache_data(ttl=300)
def run_query(query: str) -> pd.DataFrame:
    return con.execute(query).fetchdf()

st.title("🐙 GitHub Activity Pipeline")
st.caption("Tracking dbt-core · Prefect · DuckDB")

st.divider()

# --- KPI cards ---
st.subheader("Overview")

kpis = run_query("""
    SELECT
        COUNT(DISTINCT repo)        AS repos_tracked,
        SUM(event_count)            AS total_events,
        COUNT(DISTINCT event_type)  AS event_types,
        SUM(unique_actors)          AS total_contributors
    FROM main.mart_github_events
""")

col1, col2, col3, col4 = st.columns(4)
col1.metric("Repos Tracked", int(kpis["repos_tracked"][0]))
col2.metric("Total Events", f"{int(kpis['total_events'][0]):,}")
col3.metric("Event Types", int(kpis["event_types"][0]))
col4.metric("Total Contributors", f"{int(kpis['total_contributors'][0]):,}")

st.divider()

# --- Events over time ---
st.subheader("Events Over Time")

events_over_time = run_query("""
    SELECT
        event_date,
        repo,
        SUM(event_count) AS event_count
    FROM main.mart_github_events
    GROUP BY event_date, repo
    ORDER BY event_date
""")

fig_timeline = px.line(
    events_over_time,
    x="event_date",
    y="event_count",
    color="repo",
    markers=True,
    labels={"event_date": "Date", "event_count": "Events", "repo": "Repo"}
)
fig_timeline.update_layout(height=400)
st.plotly_chart(fig_timeline, use_container_width=True)

st.divider()

# --- Event type breakdown + Top repos ---
col_left, col_right = st.columns(2)

with col_left:
    st.subheader("Event Type Breakdown")

    event_types = run_query("""
        SELECT
            event_type,
            SUM(event_count) AS event_count
        FROM main.mart_github_events
        GROUP BY event_type
        ORDER BY event_count DESC
    """)

    fig_types = px.bar(
        event_types,
        x="event_count",
        y="event_type",
        orientation="h",
        labels={"event_count": "Events", "event_type": "Event Type"}
    )
    fig_types.update_layout(height=400, yaxis={'categoryorder': 'total ascending'})
    st.plotly_chart(fig_types, use_container_width=True)

with col_right:
    st.subheader("Activity by Repo")

    repo_activity = run_query("""
        SELECT
            repo,
            SUM(event_count)        AS total_events,
            SUM(unique_actors)      AS total_actors
        FROM main.mart_github_events
        GROUP BY repo
        ORDER BY total_events DESC
    """)

    fig_repos = px.bar(
        repo_activity,
        x="repo",
        y="total_events",
        labels={"repo": "Repo", "total_events": "Total Events"}
    )
    fig_repos.update_layout(height=400)
    st.plotly_chart(fig_repos, use_container_width=True)
