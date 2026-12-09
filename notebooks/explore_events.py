import json
from collections import Counter
from pathlib import Path
from typing import Any

import pandas as pd

DEFAULT_EVENTS_PATH = Path("data/events/eventos_producto.jsonl")


def load_events_jsonl(file_path: Path) -> list[dict[str, Any]]:
    # Load newline-delimited JSON records from disk
    events: list[dict[str, Any]] = []
    with file_path.open("r", encoding="utf-8") as file:
        for line_number, line in enumerate(file, start=1):
            stripped_line = line.strip()
            if not stripped_line:
                continue
            try:
                events.append(json.loads(stripped_line))
            except json.JSONDecodeError as exc:
                print(f"Warning: skipping malformed JSON on line {line_number}: {exc}")
    return events


def parse_timestamps(df: pd.DataFrame, column_name: str = "timestamp") -> pd.DataFrame:
    # Convert timestamp column to UTC datetime, coercing invalid values to NaT
    if column_name not in df.columns:
        print(f"Warning: '{column_name}' column not found in dataset.")
        return df

    df = df.copy()
    raw_non_null = df[column_name].notna().sum()
    df[column_name] = pd.to_datetime(df[column_name], utc=True, errors="coerce")
    invalid_timestamps = raw_non_null - df[column_name].notna().sum()
    if invalid_timestamps > 0:
        print(
            f"Warning: {invalid_timestamps:,} non-null '{column_name}' values could not be parsed."
        )
    return df


def summarize_events(df: pd.DataFrame, top_n: int = 10) -> None:
    # Print volume, entity counts, time coverage, and basic data quality checks
    print(f"Total events in sample: {len(df):,}")
    print(f"Columns ({len(df.columns)}): {list(df.columns)}")
    print(f"Data types:\n{df.dtypes}")

    if "event_type" in df.columns:
        event_counts = Counter(df["event_type"].dropna())
        print(f"\nUnique event types: {len(event_counts)}")
        print(f"Top {top_n} events by volume:")
        for event_type, count in event_counts.most_common(top_n):
            print(f"  {event_type}: {count:,}")

    for entity_col in ("user_id", "workspace_id"):
        if entity_col in df.columns:
            print(f"\nUnique {entity_col}s: {df[entity_col].nunique(dropna=True):,}")

    if "timestamp" in df.columns and df["timestamp"].notna().any():
        valid_ts = df["timestamp"].dropna()
        print("\nTemporal range (UTC):")
        print(f"  Min: {valid_ts.min()}")
        print(f"  Max: {valid_ts.max()}")
        print(f"  Days covered: {valid_ts.dt.normalize().nunique():,}")

    print("\nNull counts per column:")
    print(df.isnull().sum())

    if "event_id" in df.columns:
        duplicate_count = int(df["event_id"].duplicated().sum())
        print(f"\nDuplicate event_ids: {duplicate_count:,}")


def run_exploration(events_path: Path = DEFAULT_EVENTS_PATH, top_n: int = 10) -> pd.DataFrame:
    # Execute the event exploration workflow and return the loaded DataFrame
    if not events_path.exists():
        raise FileNotFoundError(f"Events file not found at: {events_path}")

    events = load_events_jsonl(events_path)
    events_df = pd.DataFrame(events)
    events_df = parse_timestamps(events_df, column_name="timestamp")
    summarize_events(events_df, top_n=top_n)
    return events_df


if __name__ == "__main__":
    run_exploration()
