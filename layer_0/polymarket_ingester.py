import asyncio
import json
import logging
import os
import sys

import websockets
from confluent_kafka import Producer

# Add parent directory to path to allow importing config
sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from layer_0.get_events import fetch_epl_asset_ids

"""
Polymarket Real-time Data Ingester.

This module establishes a WebSocket connection to the Polymarket CLOB,
subscribes to live order book updates for active EPL assets, and
streams these updates into a Kafka topic for downstream consumption.
"""

# --- Logging Configuration ---
# Logging is configured in config.py, which is imported above.
logger = logging.getLogger("polymarket_ingester")

# --- Kafka Configuration ---
# Bootstrap servers and client identification for the Kafka producer.
KAFKA_CONF = {
    'bootstrap.servers': 'localhost:9092',
    'client.id': 'polymarket_ws_producer'
}
logger.info("Initializing Kafka Producer...")
producer = Producer(KAFKA_CONF)
KAFKA_TOPIC = 'epl_live_prices'

# --- Market Subscription Setup ---
# Fetch the initial list of EPL assets to monitor upon startup.
logger.info("Fetching active EPL asset IDs from Gamma API...")
active_asset_ids = fetch_epl_asset_ids()
logger.info(f"Successfully fetched {len(active_asset_ids)} asset IDs.")

SUBSCRIPTION_PAYLOAD = {
    "type": "market",
    "assets_ids": active_asset_ids,
    "custom_feature_enabled": True  # Required for specific market updates
}


async def heartbeat(ws):
    """
    Sends a keep-alive ping to the WebSocket server at regular intervals.

    Polymarket requires a strict PING every 10 seconds on the market channel.
    Failure to send this heart-beat result in an immediate connection termination.

    Args:
        ws (websockets.WebSocketClientProtocol): The active WebSocket connection.
    """
    logger.info("Heartbeat background task started.")
    while True:
        try:
            await asyncio.sleep(10)
            await ws.send("PING")
            logger.debug("Sent PING to WebSocket server.")
        except websockets.ConnectionClosed as e:
            logger.warning(f"Heartbeat task stopping. Connection closed: {e}")
            break


async def process_messages(ws):
    """
    Consumes messages from the WebSocket and produces them to Kafka.

    This function normalizes both single and batched updates from the server,
    filtering for 'best_bid_ask' events before serializing to Kafka.

    Args:
        ws (websockets.WebSocketClientProtocol): The active WebSocket connection.
    """
    logger.info("Message processing loop started. Listening for updates...")
    async for message in ws:

        # 1. Skip control messages (PING/PONG strings) that are not part of the data stream.
        if isinstance(message, str) and message.lower() in ["ping", "pong"]:
            logger.debug(f"Received '{message}' from server. Ignored.")
            continue

        try:
            data = json.loads(message)

            # 2. Normalize response format. The API can return a single object or a list.
            if isinstance(data, list):
                events = data
                logger.debug(f"Received batched data dump with {len(events)} events.")
            elif isinstance(data, dict):
                events = [data]
            else:
                logger.warning(f"Skipped unexpected data format: {type(data)}")
                continue

            # 3. Filter for 'best_bid_ask' updates and push to Kafka.
            for event in events:
                if isinstance(event, dict) and event.get("event_type") == "best_bid_ask":
                    payload = json.dumps(event).encode('utf-8')
                    producer.produce(
                        topic=KAFKA_TOPIC,
                        value=payload
                    )
                    logger.debug(f"Pushed to Kafka [{KAFKA_TOPIC}]: {event.get('asset_id')}")

            # 4. Trigger delivery callback for the batch (non-blocking).
            producer.poll(0)

        except json.JSONDecodeError:
            logger.warning(f"Failed to decode JSON payload. Raw message: {message}")
            continue
        except Exception as e:
            logger.error(f"Message Processing Error: {e}", exc_info=True)


async def connect_and_listen():
    """
    Manages the long-lived WebSocket connection with automatic reconnection.

    Implements an exponential backoff strategy to ensure the service remains 
    resilient against transient network issues or server maintenance.
    """
    uri = "wss://ws-subscriptions-clob.polymarket.com/ws/market"
    reconnect_delay = 1
    max_delay = 30

    while True:
        try:
            logger.info(f"Connecting to {uri}...")
            async with websockets.connect(uri) as ws:
                logger.info("WebSocket connected! Sending subscription payload...")

                # 1. Subscribe to the identified EPL assets.
                await ws.send(json.dumps(SUBSCRIPTION_PAYLOAD))
                logger.info("Subscription payload sent successfully.")

                # 2. Reset the backoff delay on a successful connection attempt.
                reconnect_delay = 1

                # 3. Initialize the heartbeat task to keep the session alive.
                heartbeat_task = asyncio.create_task(heartbeat(ws))

                # 4. Enter the message consumption loop.
                await process_messages(ws)

        except (websockets.ConnectionClosed, ConnectionRefusedError) as e:
            logger.error(f"WebSocket connection dropped: {e}. Reconnecting in {reconnect_delay}s...")
            await asyncio.sleep(reconnect_delay)
            # Apply exponential backoff capped at max_delay.
            reconnect_delay = min(reconnect_delay * 2, max_delay)


if __name__ == "__main__":
    logger.info("--- Starting Layer 0: Kafka Ingestion Firehose ---")
    try:
        # Launch the asynchronous connection manager.
        asyncio.run(connect_and_listen())
    except KeyboardInterrupt:
        logger.info("Keyboard interrupt received. Shutting down gracefully...")
        # Crucial for production: Ensure all buffered messages are delivered to Kafka.
        logger.info("Flushing remaining messages to Kafka...")
        producer.flush()
        logger.info("Shutdown complete.")
