import requests
import os
import pandas as pd
from pathlib import Path
from datetime import datetime, timezone
from dotenv import load_dotenv

load_dotenv()

GITHUB_TOKEN = os.getenv("GITHUB_TOKEN")
HEADERS = {"Authorization": f"Bearer {GITHUB_TOKEN}"}

REPOS = [
    "dbt-labs/dbt-core",
    "PrefectHQ/prefect",
    "duckdb/duckdb",
]

PARQUET_DIR = Path("data/events")

def fetch_events(repo: str, max_pages: int = 3) -> list:
    """Fetch recent events for a repo with pagination."""
    url = f"https://api.github.com/repos/{repo}/events"
    all_events = []
    page = 1

    while page <= max_pages:
        response = requests.get(
            url,
            headers=HEADERS,
            params={"per_page": 30, "page": page}
        )
        response.raise_for_status()
        data = response.json()

        if not data:
            break

        all_events.extend(data)
        print(f"  {repo} — page {page}: {len(data)} events")
        page += 1

    return all_events

def parse_event(event: dict, repo: str) -> dict:
    """Flatten a raw GitHub event into a simple row."""
    return {
        "event_id":    event["id"],
        "event_type":  event["type"],
        "repo":        repo,
        "actor":       event["actor"]["login"],
        "action":      event.get("payload", {}).get("action", None),
        "created_at":  event["created_at"],
        "fetched_at":  datetime.now(timezone.utc).isoformat(),
    }

def save_to_parquet(records: list, repo: str) -> None:
    """Save records to a Parquet file — one file per repo per run."""
    PARQUET_DIR.mkdir(parents=True, exist_ok=True)
    repo_slug = repo.replace("/", "_")
    timestamp = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
    path = PARQUET_DIR / f"{repo_slug}_{timestamp}.parquet"

    df = pd.DataFrame(records)
    df.to_parquet(path, index=False)
    print(f"  Saved {len(records)} rows → {path}")

if __name__ == "__main__":
    print(f"Fetching at {datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M UTC')}\n")
    for repo in REPOS:
        events = fetch_events(repo)
        records = [parse_event(e, repo) for e in events]
        save_to_parquet(records, repo)
        print()
    print("Done.")
