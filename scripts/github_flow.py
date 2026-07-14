import requests
import os
import pandas as pd
import subprocess
import glob
import duckdb
from pathlib import Path
from datetime import datetime, timezone
from dotenv import load_dotenv
from prefect import flow, task

load_dotenv()

GITHUB_TOKEN = os.getenv("GITHUB_TOKEN")
HEADERS = {"Authorization": f"Bearer {GITHUB_TOKEN}"}

REPOS = [
    "dbt-labs/dbt-core",
    "PrefectHQ/prefect",
    "duckdb/duckdb",
]

PARQUET_DIR = Path("data/events")
DB_PATH = "data/github.duckdb"

@task(retries=3, retry_delay_seconds=10, log_prints=True)
def fetch_and_save(repo: str) -> str:
    """Fetch events for one repo and save to Parquet."""
    url = f"https://api.github.com/repos/{repo}/events"
    all_events = []
    page = 1

    while page <= 3:
        response = requests.get(
            url, headers=HEADERS,
            params={"per_page": 30, "page": page}
        )
        response.raise_for_status()
        data = response.json()
        if not data:
            break
        all_events.extend(data)
        page += 1

    records = [{
        "event_id":   e["id"],
        "event_type": e["type"],
        "repo":       repo,
        "actor":      e["actor"]["login"],
        "action":     e.get("payload", {}).get("action"),
        "created_at": e["created_at"],
        "fetched_at": datetime.now(timezone.utc).isoformat(),
    } for e in all_events]

    PARQUET_DIR.mkdir(parents=True, exist_ok=True)
    repo_slug = repo.replace("/", "_")
    timestamp = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
    path = PARQUET_DIR / f"{repo_slug}_{timestamp}.parquet"
    pd.DataFrame(records).to_parquet(path, index=False)
    print(f"  {repo}: {len(records)} events → {path.name}")
    return str(path)

@task(log_prints=True)
def load_to_duckdb() -> int:
    """Load all Parquet files into DuckDB, deduplicating on event_id."""
    files = glob.glob("data/events/*.parquet")
    con = duckdb.connect(DB_PATH)
    con.execute("""
        CREATE TABLE IF NOT EXISTS raw_github_events (
            event_id    VARCHAR PRIMARY KEY,
            event_type  VARCHAR,
            repo        VARCHAR,
            actor       VARCHAR,
            action      VARCHAR,
            created_at  TIMESTAMP,
            fetched_at  TIMESTAMP WITH TIME ZONE
        )
    """)
    con.execute(f"""
        INSERT OR IGNORE INTO raw_github_events
        SELECT event_id, event_type, repo, actor, action,
               created_at::timestamp, fetched_at::timestamp
        FROM read_parquet({files})
    """)
    count = con.execute("SELECT COUNT(*) FROM raw_github_events").fetchone()[0]
    print(f"raw_github_events: {count:,} rows")
    con.close()
    return count

@task(log_prints=True)
def run_dbt() -> None:
    """Run dbt models and tests."""
    for cmd in [["dbt", "run"], ["dbt", "test"]]:
        result = subprocess.run(
            cmd, cwd="github_dbt",
            capture_output=True, text=True
        )
        print(result.stdout)
        if result.returncode != 0:
            raise Exception(f"{cmd} failed:\n{result.stderr}")
    print("dbt completed successfully")

@flow(name="github_pipeline", log_prints=True)
def github_pipeline():
    """Main pipeline: fetch → load → transform → test."""
    print(f"Starting at {datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M UTC')}")
    for repo in REPOS:
        fetch_and_save(repo)
    load_to_duckdb()
    run_dbt()

if __name__ == "__main__":
    github_pipeline()
