import json
import logging
from typing import List, Dict, Optional

import requests

import config

logger = logging.getLogger("get_events")


def get_epl_series_id() -> Optional[str]:
    """Fetches the specific series ID for the English Premier League."""
    sports_url = f"{config.GAMMA_API_URL}/sports"
    try:
        logger.info(f"Fetching sports metadata from {sports_url}...")
        sports_data = requests.get(sports_url, timeout=10).json()

        for sport in sports_data:
            if sport.get("sport") == "epl":
                return sport.get("series")

    except requests.exceptions.RequestException as e:
        logger.error(f"Failed to fetch sports data from Gamma API: {e}")

    return None


def get_active_events(series_id: str) -> List[Dict]:
    """Fetches all active events for a given series ID."""
    events_url = f"{config.GAMMA_API_URL}/events"
    params = {
        "series_id": series_id,
        "active": "true",
        "closed": "false",
        "limit": 100
    }
    try:
        logger.info(f"Fetching active EPL events for series_id: {series_id}...")
        response = requests.get(events_url, params=params, timeout=15)
        response.raise_for_status()
        return response.json()
    except requests.exceptions.RequestException as e:
        logger.error(f"Failed to fetch events from Gamma API: {e}")
        return []


def extract_token_ids(market: Dict) -> List[str]:
    """Safely extracts and parses clobTokenIds from a market dictionary."""
    token_ids = market.get("clobTokenIds", [])

    if isinstance(token_ids, str):
        try:
            token_ids = json.loads(token_ids)
        except json.JSONDecodeError:
            logger.debug(f"Failed to parse clobTokenIds string: {token_ids}")
            return []

    if isinstance(token_ids, list):
        return token_ids

    return []


def fetch_epl_asset_ids() -> List[str]:
    """
    Main orchestrator to query Polymarket's Gamma API
    and extract active EPL tradable asset_ids.
    """
    epl_series_id = get_epl_series_id()

    if not epl_series_id:
        logger.warning("Could not find EPL series ID in the Gamma API response.")
        return []

    logger.debug(f"Discovered EPL Series ID: {epl_series_id}")

    events = get_active_events(epl_series_id)
    epl_asset_ids = []

    # The complexity is now a simple, clean double-loop
    for event in events:
        for market in event.get("markets", []):
            epl_asset_ids.extend(extract_token_ids(market))

    logger.info(f"Successfully extracted {len(epl_asset_ids)} active token IDs.")
    return epl_asset_ids


if __name__ == "__main__":
    asset_ids = fetch_epl_asset_ids()

    if asset_ids:
        ws_subscription_payload = {
            "type": "market",
            "assets_ids": asset_ids
        }
        logger.info("Sample WebSocket Payload Generated successfully.")
        logger.info(f"Sample Asset ID: {asset_ids[0]}")
