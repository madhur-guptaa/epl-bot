import ast
import json
import logging
from datetime import datetime, timezone
from typing import Any, List, Dict

import psycopg2
import requests

import config

logger = logging.getLogger("metadata_scraper")


def parse_api_list(data: Any) -> List[Any]:
    """
    Safely unpacks Polymarket's messy stringified arrays.
    Handles both standard JSON strings and single-quoted Python literal strings.
    """
    if isinstance(data, list):
        return data

    if isinstance(data, str):
        try:
            parsed = json.loads(data)
            if isinstance(parsed, list):
                return parsed
            if isinstance(parsed, str):
                data = parsed
        except json.JSONDecodeError:
            pass

        try:
            parsed = ast.literal_eval(data)
            if isinstance(parsed, list):
                return parsed
        except (ValueError, SyntaxError):
            pass

    return []


def fetch_epl_events() -> List[Dict]:
    """
    Fetches the EPL series ID and retrieves all active events.
    Extracted to reduce cognitive complexity of the main function.
    """
    sports_url = f"{config.GAMMA_API_URL}/sports"
    try:
        sports_data = requests.get(sports_url, timeout=10).json()
        epl_series_id = next((s.get("series") for s in sports_data if s.get("sport") == "epl"), None)
    except requests.exceptions.RequestException as e:
        logger.error(f"Failed to fetch sports data: {e}")
        return []

    if not epl_series_id:
        logger.warning("Could not find EPL series.")
        return []

    events_url = f"{config.GAMMA_API_URL}/events"
    params = {"series_id": epl_series_id, "active": "true", "closed": "false"}

    try:
        return requests.get(events_url, params=params, timeout=15).json()
    except requests.exceptions.RequestException as e:
        logger.error(f"Failed to fetch events: {e}")
        return []


def process_market(cursor, market: Dict, event_title: str, insert_query: str, now: datetime) -> int:
    """
    Processes a single market and inserts its outcomes into the database.
    Extracted to prevent deep nesting and reduce complexity.
    """
    count = 0
    market_id = market.get("id")
    market_question = market.get("question")

    outcomes = parse_api_list(market.get("outcomes", []))
    token_ids = parse_api_list(market.get("clobTokenIds", []))

    if outcomes and token_ids and len(outcomes) == len(token_ids):
        for outcome_str, asset_id in zip(outcomes, token_ids):
            cursor.execute(
                insert_query,
                (asset_id, market_id, event_title, market_question, outcome_str, now)
            )
            count += 1
    else:
        logger.debug(f"Skipping market {market_id}: mismatched data. Outcomes: {outcomes}")

    return count


def fetch_and_store_metadata():
    """Main orchestration function to fetch and store market metadata."""
    logger.info("Starting metadata fetch process...")

    events = fetch_epl_events()
    if not events:
        logger.warning("No events found. Exiting.")
        return

    try:
        conn = psycopg2.connect(**config.DB_PARAMS)
        cursor = conn.cursor()
    except Exception as e:
        logger.error(f"Database connection failed: {e}")
        return

    insert_query = """
                   INSERT INTO asset_metadata (asset_id, market_id, event_title, market_type, outcome, last_updated)
                   VALUES (%s, %s, %s, %s, %s, %s)
                   ON CONFLICT (asset_id) DO UPDATE
                       SET last_updated = EXCLUDED.last_updated; \
                   """

    total_inserted = 0
    now = datetime.now(timezone.utc)

    # The complexity is now drastically reduced to a simple, readable double-loop
    for event in events:
        event_title = event.get("title")
        for market in event.get("markets", []):
            total_inserted += process_market(cursor, market, event_title, insert_query, now)

    conn.commit()
    cursor.close()
    conn.close()
    logger.info(f"Successfully mapped {total_inserted} assets to human-readable metadata.")


if __name__ == "__main__":
    fetch_and_store_metadata()
