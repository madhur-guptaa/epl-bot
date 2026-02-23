import ast
import json
import logging
import os
import sys
from typing import List, Dict, Optional, Any

import requests

# Add parent directory to path to allow importing config
sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import config

# --- Logging Configuration ---
# We use a specific logger for this module to track API interactions
logger = logging.getLogger("get_events")


def parse_api_list(data: Any) -> List[Any]:
    """
    Robustly parses list-like data from the API.

    Polymarket's API is inconsistent: sometimes it returns a native list,
    sometimes a JSON-stringified list, and sometimes a python-stringified list.
    This function handles all three cases to prevent crashes.
    """
    if isinstance(data, list):
        return data

    if isinstance(data, str):
        # Attempt 1: Standard JSON decode (e.g., '["Yes", "No"]')
        try:
            parsed = json.loads(data)
            if isinstance(parsed, list):
                return parsed
            # Handle double-encoded strings if necessary
            if isinstance(parsed, str):
                data = parsed
        except json.JSONDecodeError:
            logger.debug(f"JSON decode failed for: {data}")
            pass

        # Attempt 2: AST Literal Eval (Catches single-quoted strings like "['Yes', 'No']")
        try:
            parsed = ast.literal_eval(data)
            if isinstance(parsed, list):
                return parsed
        except (ValueError, SyntaxError):
            logger.debug(f"AST eval failed for: {data}")
            pass

    return []


def get_epl_series_id() -> Optional[str]:
    """
    Fetches the specific Series ID for the English Premier League (EPL).
    We need this ID to filter the /events endpoint efficiently.
    """
    sports_url = f"{config.GAMMA_API_URL}/sports"
    try:
        logger.info(f"Fetching sports metadata from {sports_url}...")
        sports_data = requests.get(sports_url, timeout=10).json()

        for sport in sports_data:
            if sport.get("sport") == "epl":
                series_id = sport.get("series")
                logger.debug(f"Found EPL Series ID: {series_id}")
                return series_id

    except requests.exceptions.RequestException as e:
        logger.error(f"Failed to fetch sports data from Gamma API: {e}")

    return None


def get_active_events(series_id: str) -> List[Dict]:
    """
    Queries the Gamma API for all OPEN and ACTIVE events within the EPL series.
    """
    events_url = f"{config.GAMMA_API_URL}/events"
    params = {
        "series_id": series_id,
        "active": "true",
        "closed": "false",
        "limit": 100  # Adjust pagination if fixtures > 100
    }
    try:
        logger.info(f"Fetching active EPL events for series_id: {series_id}...")
        response = requests.get(events_url, params=params, timeout=15)
        response.raise_for_status()
        events = response.json()
        logger.info(f"Retrieved {len(events)} active events from API.")
        return events
    except requests.exceptions.RequestException as e:
        logger.error(f"Failed to fetch events from Gamma API: {e}")
        return []


def is_target_market(market_question: str, outcomes: list) -> bool:
    """
    The Dual-Filter:
    1. Checks if the question contains target keywords (e.g., "win on").
    2. Strictly enforces that outcomes are exactly ["Yes", "No"].

    This prevents ingesting complex prop bets like 'Correct Score' or 'First Goalscorer'.
    """
    if not market_question or not outcomes:
        return False

    # 1. Strict Outcome Filter (Must be exactly Yes/No)
    outcomes_lower = {str(o).lower() for o in outcomes}
    target_lower = {str(t).lower() for t in config.TARGET_OUTCOMES}

    if outcomes_lower != target_lower:
        return False

    # 2. Pattern Match Filter
    question_lower = market_question.lower()
    return any(pattern.lower() in question_lower for pattern in config.TARGET_MARKET_PATTERNS)


def fetch_epl_asset_ids() -> List[str]:
    """
    Main Orchestrator:
    1. Gets the Series ID.
    2. Fetches all events.
    3. Filters down to specific Match Winner/Draw markets.
    4. Returns a clean list of asset_ids for WebSocket subscription.
    """
    epl_series_id = get_epl_series_id()

    if not epl_series_id:
        logger.warning("Could not find EPL series ID. Aborting.")
        return []

    events = get_active_events(epl_series_id)
    epl_asset_ids = []
    filtered_count = 0  # To track how many noise markets we reject

    for event in events:
        for market in event.get("markets", []):
            question = market.get("question", "")

            # Use our robust parser for the outcomes
            outcomes = parse_api_list(market.get("outcomes", []))

            # Apply the Dual Filter
            if is_target_market(question, outcomes):
                # If it passes, grab the token IDs
                token_ids = parse_api_list(market.get("clobTokenIds", []))
                epl_asset_ids.extend(token_ids)
            else:
                filtered_count += 1

    logger.info(f"Filtering Complete: Kept {len(epl_asset_ids)} asset IDs.")
    logger.info(f"Ignored {filtered_count} irrelevant sub-markets (Goals, Cards, etc).")

    return epl_asset_ids


if __name__ == "__main__":
    # When run directly, print a sample payload to verify it works
    ids = fetch_epl_asset_ids()
    if ids:
        logger.info(f"Sample Asset ID: {ids[0]}")
        logger.info(f"Total IDs ready for subscription: {len(ids)}")
