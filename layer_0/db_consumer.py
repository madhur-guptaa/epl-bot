import json
import logging
import sys
from datetime import datetime, timezone

import psycopg2
from confluent_kafka import Consumer, KafkaError

# Import our central configuration
import config

logger = logging.getLogger("db_consumer")

# --- Kafka Configuration ---
KAFKA_CONF = {
    'bootstrap.servers': 'localhost:9092',
    'group.id': 'timescaledb_inserter',
    'auto.offset.reset': 'latest'  # Only read new messages if restarted
}


def connect_db():
    """Establishes a connection to the PostgreSQL/TimescaleDB database."""
    try:
        # Securely unpacking the DB credentials from config.py
        conn = psycopg2.connect(**config.DB_PARAMS)
        conn.autocommit = True  # Required for high-frequency tick inserts
        return conn
    except Exception as e:
        logger.error(f"Database connection failed: {e}")
        sys.exit(1)


def process_message(cursor, msg, insert_query: str):
    """
    Decodes the Kafka message, parses the JSON payload,
    and executes the SQL insert. Extracted to keep the main loop clean.
    """
    data = json.loads(msg.value().decode('utf-8'))

    # Polymarket timestamps are strings in milliseconds, convert to datetime
    timestamp_ms = int(data.get("timestamp"))
    dt_object = datetime.fromtimestamp(timestamp_ms / 1000.0, tz=timezone.utc)

    # Extract the fields
    market_id = data.get("market")
    asset_id = data.get("asset_id")
    best_bid = float(data.get("best_bid", 0))
    best_ask = float(data.get("best_ask", 0))
    spread = float(data.get("spread", 0))

    # Execute the DB insert
    cursor.execute(
        insert_query,
        (dt_object, market_id, asset_id, best_bid, best_ask, spread)
    )
    logger.debug(f"Inserted tick for asset: {asset_id} | Spread: {spread}")


def consume_and_insert():
    """Main loop that continuously polls Kafka and routes messages to the DB."""
    conn = connect_db()
    cursor = conn.cursor()

    consumer = Consumer(KAFKA_CONF)
    consumer.subscribe(['epl_live_prices'])

    logger.info("Kafka Consumer started. Listening for epl_live_prices...")

    insert_query = """
                   INSERT INTO epl_order_book (time, market_id, asset_id, best_bid, best_ask, spread)
                   VALUES (%s, %s, %s, %s, %s, %s) \
                   """

    try:
        while True:
            msg = consumer.poll(timeout=1.0)

            if msg is None:
                continue

            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    continue
                else:
                    logger.error(f"Kafka error: {msg.error()}")
                    break

            # Route the valid message to our helper function
            try:
                process_message(cursor, msg, insert_query)
            except Exception as e:
                # Setting exc_info=True prints the full traceback to help debug malformed data
                logger.error(f"Failed to process or insert message: {e}", exc_info=True)

    except KeyboardInterrupt:
        logger.info("Keyboard interrupt received. Shutting down consumer...")
    finally:
        consumer.close()
        cursor.close()
        conn.close()
        logger.info("Shutdown complete.")


if __name__ == "__main__":
    consume_and_insert()
