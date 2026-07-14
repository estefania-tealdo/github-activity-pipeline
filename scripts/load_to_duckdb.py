import duckdb
import glob
from pathlib import Path

DB_PATH = "data/github.duckdb"
PARQUET_DIR = "data/events/*.parquet"

def load_events():
    files = glob.glob(PARQUET_DIR)
    if not files:
        print("No Parquet files found in data/events/")
        return

    con = duckdb.connect(DB_PATH)

    # Create table if it doesn't exist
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

    # Load all parquet files, deduplicate on event_id
    con.execute(f"""
        INSERT OR IGNORE INTO raw_github_events
        SELECT
            event_id,
            event_type,
            repo,
            actor,
            action,
            created_at::timestamp,
            fetched_at::timestamp
        FROM read_parquet({files})
    """)

    count = con.execute("SELECT COUNT(*) FROM raw_github_events").fetchone()[0]
    print(f"raw_github_events: {count:,} rows")
    con.close()

if __name__ == "__main__":
    load_events()
