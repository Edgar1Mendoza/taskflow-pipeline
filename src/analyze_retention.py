# src/analyze_retention.py - Compare W0 event adoption between retained and churned users
import logging
from pathlib import Path

import pandas as pd

from src.config import config

LOG_DIR = (
    Path(getattr(config, "base_dir", Path(__file__).resolve().parent.parent)) / "data" / "logs"
)
LOG_DIR.mkdir(parents=True, exist_ok=True)
LOG_FILE = LOG_DIR / "analysis_retained_vs_churned.log"

logger = logging.getLogger("taskflow_analysis")
logger.setLevel(logging.INFO)
logger.propagate = False

if not logger.handlers:
    formatter = logging.Formatter("%(asctime)s - %(levelname)s - %(name)s - %(message)s")
    file_handler = logging.FileHandler(LOG_FILE, encoding="utf-8")
    file_handler.setFormatter(formatter)
    stream_handler = logging.StreamHandler()
    stream_handler.setFormatter(formatter)
    logger.addHandler(file_handler)
    logger.addHandler(stream_handler)


def _resolve_paths() -> tuple[Path, Path]:
    staging_dir = getattr(
        config,
        "staging_output_path",
        Path(getattr(config, "base_dir", Path("."))) / "data" / "processed",
    )
    raw_dir = getattr(
        config,
        "raw_path",
        Path(getattr(config, "base_dir", Path("."))) / "data" / "raw",
    )
    return (
        Path(staging_dir) / "stg_product_events.parquet",
        Path(raw_dir) / "usuarios.csv",
    )


def compute_w0_adoption_rate(
    events: pd.DataFrame,
    users: pd.DataFrame,
    user_set: set,
    label: str,
) -> pd.Series:
    if not user_set:
        logger.warning("Empty user set for '%s'; returning empty adoption series", label)
        return pd.Series(dtype="float64", name=label)

    user_events = events[events["user_id"].isin(user_set)].copy()
    user_events = user_events.merge(
        users[["user_id", "signup_date"]],
        on="user_id",
        how="inner",
    )
    user_events["days_since_signup"] = (
        user_events["event_timestamp"] - user_events["signup_date"]
    ).dt.days

    w0_events = user_events[user_events["days_since_signup"].between(0, 6, inclusive="both")]
    adoption_pct = w0_events.groupby("event_type")["user_id"].nunique() / len(user_set) * 100.0
    return adoption_pct.rename(label)


def run_analysis() -> pd.DataFrame:
    events_path, users_path = _resolve_paths()
    logger.info("Starting retained vs churned analysis")
    logger.info("Reading events from: %s", events_path)
    logger.info("Reading users from: %s", users_path)
    logger.info("Writing analysis log to: %s", LOG_FILE)

    events = pd.read_parquet(events_path)
    users = pd.read_csv(users_path)

    events["event_timestamp"] = pd.to_datetime(
        events["event_timestamp"], utc=True, errors="coerce"
    )
    users["signup_date"] = pd.to_datetime(users["user_created_at"], utc=True, errors="coerce")

    total_users = users["user_id"].nunique()
    users_with_any_event = events["user_id"].nunique()
    logger.info(
        "Total users in CSV: %s | Users with any event: %s | Users without events: %s",
        f"{total_users:,}",
        f"{users_with_any_event:,}",
        f"{total_users - users_with_any_event:,}",
    )

    # Retained: core activity at least 28 days (W4+) after signup
    # Churned: no core events (NaN) or last core activity up to 14 days (W2) after signup
    core_events = events[events["event_category"] == "core"]
    last_core_by_user = core_events.groupby("user_id", as_index=False).agg(
        last_event=("event_timestamp", "max")
    )

    user_last = (
        users[["user_id", "signup_date"]]
        .drop_duplicates("user_id")
        .merge(
            last_core_by_user,
            on="user_id",
            how="left",
        )
    )
    user_last["days_active"] = (user_last["last_event"] - user_last["signup_date"]).dt.days

    retained_users = set(user_last[user_last["days_active"] >= 28]["user_id"])
    churned_users = set(
        user_last[user_last["days_active"].isna() | (user_last["days_active"] <= 14)]["user_id"]
    )

    logger.info("Retained users (28+ days): %s", f"{len(retained_users):,}")
    logger.info(
        "Churned users (no core event or <=14 days): %s",
        f"{len(churned_users):,}",
    )

    retained_features = compute_w0_adoption_rate(events, users, retained_users, "retained_pct")
    churned_features = compute_w0_adoption_rate(events, users, churned_users, "churned_pct")

    comparison = pd.concat([retained_features, churned_features], axis=1).fillna(0.0)
    comparison["ratio"] = comparison["retained_pct"] / comparison["churned_pct"].clip(lower=0.1)
    comparison = comparison.sort_values("ratio", ascending=False)

    top_10 = comparison.head(10).round(2)
    logger.info(
        "Top 10 features by retained/churned W0 adoption ratio:\n%s",
        top_10.to_string(),
    )
    return comparison


if __name__ == "__main__":
    run_analysis()
