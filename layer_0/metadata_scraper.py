import logging
import os
import sys
from datetime import datetime, timezone
from typing import Dict

import psycopg2

# Add parent directory to path to allow importing config
sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import config
from layer_0.get_events import get_epl_series_id, get_active_events, parse_api_list, is_target_market

# --- Logging Configuration ---
logger = logging.getLogger("metadata_scraper")


def process_market(cursor, market: Dict, event_title: str, insert_query: str, now: datetime) -> int:
    """
    Validates a single market and inserts it into Postgres if it passes filters.
    Returns: 1 if inserted, 0 if skipped.
    """
    market_question = market.get("question", "")
    outcomes = parse_api_list(market.get("outcomes", []))
    token_ids = parse_api_list(market.get("clobTokenIds", []))

    # --- THE FILTER ---
    # We silently skip non-target markets to keep the DB clean
    if not is_target_market(market_question, outcomes):
        return 0

    count = 0
    market_id = market.get("id")

    # Only insert if we have a valid 1-to-1 mapping of outcome to token
    if outcomes and token_ids and len(outcomes) == len(token_ids):
        for outcome_str, asset_id in zip(outcomes, token_ids):
            try:
                cursor.execute(
                    insert_query,
                    (asset_id, market_id, event_title, market_question, outcome_str, now)
                )
                count += 1
            except Exception as e:
                logger.error(f"SQL Insert Error for {asset_id}: {e}")
    else:
        logger.debug(f"Skipping market {market_id}: Mismatched outcomes/tokens length.")

    return count


def fetch_and_store_metadata():
    """Main execution function."""
    logger.info("Starting Metadata Scraper...")

    # Replaced fetch_epl_events with shared logic
    series_id = get_epl_series_id()
    if not series_id:
        logger.warning("No EPL Series ID found.")
        return

    events = get_active_events(series_id)
    if not events:
        logger.warning("No events returned from API. Exiting.")
        return

    logger.info(f"Fetched {len(events)} events.")

    # Connect to Database
    try:
        conn = psycopg2.connect(**config.DB_PARAMS)
        cursor = conn.cursor()
        logger.info("Connected to PostgreSQL/TimescaleDB.")
    except Exception as e:
        logger.error(f"Database connection failed: {e}")
        return

    # Upsert Query: Updates 'last_updated' if the asset_id already exists
    # Note: 'market_type' column stores the market question in the current schema
    insert_query = """
                   INSERT INTO asset_metadata (asset_id, market_id, event_title, market_type, outcome, last_updated)
                   VALUES (%s, %s, %s, %s, %s, %s)
                   ON CONFLICT (asset_id) DO UPDATE
                       SET last_updated = EXCLUDED.last_updated; \
                   """

    total_inserted = 0
    now = datetime.now(timezone.utc)

    # Loop through all events and process their markets
    for event in events:
        event_title = event.get("title")
        for market in event.get("markets", []):
            total_inserted += process_market(cursor, market, event_title, insert_query, now)

    conn.commit()
    cursor.close()
    conn.close()

    logger.info("--- Metadata Sync Complete ---")
    logger.info(f"Total Assets Mapped: {total_inserted}")


if __name__ == "__main__":
    fetch_and_store_metadata()
