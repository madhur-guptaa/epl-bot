import asyncio
import json
import logging
import sys

import websockets
from confluent_kafka import Producer

from get_events import fetch_epl_asset_ids

# --- Logging Configuration ---
# Set to logging.DEBUG if you want to see every individual ping and Kafka push in the console.
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s [%(levelname)s] %(name)s: %(message)s',
    handlers=[
        logging.StreamHandler(sys.stdout)
    ]
)
logger = logging.getLogger("polymarket_ingester")

# --- Kafka Configuration ---
KAFKA_CONF = {
    'bootstrap.servers': 'localhost:9092',
    'client.id': 'polymarket_ws_producer'
}
logger.info("Initializing Kafka Producer...")
producer = Producer(KAFKA_CONF)
KAFKA_TOPIC = 'epl_live_prices'

# --- The Payload from the Gamma API ---
logger.info("Fetching active EPL asset IDs from Gamma API...")
active_asset_ids = fetch_epl_asset_ids()
logger.info(f"Successfully fetched {len(active_asset_ids)} asset IDs.")

SUBSCRIPTION_PAYLOAD = {
    "type": "market",
    "assets_ids": active_asset_ids,
    "custom_feature_enabled": True  # <--- CRITICAL ADDITION
}


async def heartbeat(ws):
    """
    Polymarket requires a strict ping every 10 seconds on the market channel
    to keep the connection alive.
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
    Listens to the stream, safely handles both single dictionaries
    and batched lists of updates, and fires them into Kafka.
    """
    logger.info("Message processing loop started. Listening for updates...")
    async for message in ws:

        # 1. Ignore server ping/pong strings sent outside of JSON
        if isinstance(message, str) and message.lower() in ["ping", "pong"]:
            logger.debug(f"Received '{message}' from server. Ignored.")
            continue

        try:
            data = json.loads(message)

            # 2. Normalize the payload into a list so we can always iterate
            if isinstance(data, list):
                events = data
                logger.debug(f"Received batched data dump with {len(events)} events.")
            elif isinstance(data, dict):
                events = [data]
            else:
                logger.warning(f"Skipped unexpected data format: {type(data)}")
                continue

                # 3. Process each event individually
            for event in events:
                if isinstance(event, dict) and event.get("event_type") == "best_bid_ask":
                    payload = json.dumps(event).encode('utf-8')
                    producer.produce(
                        topic=KAFKA_TOPIC,
                        value=payload
                    )
                    logger.debug(f"Pushed to Kafka [{KAFKA_TOPIC}]: {event.get('asset_id')}")

            producer.poll(0)

        except json.JSONDecodeError:
            # This will now only catch actual malformed JSON, not standard pongs
            logger.warning(f"Failed to decode JSON payload. Raw message: {message}")
            continue
        except Exception as e:
            logger.error(f"Message Processing Error: {e}", exc_info=True)


async def connect_and_listen():
    """
    The main connection loop wrapped in an exponential backoff strategy.
    """
    uri = "wss://ws-subscriptions-clob.polymarket.com/ws/market"
    reconnect_delay = 1
    max_delay = 30

    while True:
        try:
            logger.info(f"Connecting to {uri}...")
            async with websockets.connect(uri) as ws:
                logger.info("WebSocket connected! Sending subscription payload...")

                # 1. Subscribe to the EPL markets
                await ws.send(json.dumps(SUBSCRIPTION_PAYLOAD))
                logger.info("Subscription payload sent successfully.")

                # 2. Reset the backoff delay on a successful connection
                reconnect_delay = 1

                # 3. Spin up the heartbeat in the background
                heartbeat_task = asyncio.create_task(heartbeat(ws))

                # 4. Block on the message processor
                await process_messages(ws)

        except (websockets.ConnectionClosed, ConnectionRefusedError) as e:
            logger.error(f"WebSocket connection dropped: {e}. Reconnecting in {reconnect_delay}s...")
            await asyncio.sleep(reconnect_delay)
            # Exponential backoff to prevent spamming the server if it goes down
            reconnect_delay = min(reconnect_delay * 2, max_delay)


if __name__ == "__main__":
    logger.info("--- Starting Layer 0: Kafka Ingestion Firehose ---")
    try:
        # Run the async event loop
        asyncio.run(connect_and_listen())
    except KeyboardInterrupt:
        logger.info("Keyboard interrupt received. Shutting down gracefully...")
        # Ensure all remaining messages in the Kafka buffer are sent before exiting
        logger.info("Flushing remaining messages to Kafka...")
        producer.flush()
        logger.info("Shutdown complete.")
