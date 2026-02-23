import json
import logging
import os
import sys
from datetime import datetime, timezone

import psycopg2
from confluent_kafka import Consumer, KafkaError

# Add parent directory to path to allow importing config
sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import config

"""
Database Ingestion Consumer.

This module consumes live price updates from a Kafka topic and persists them 
into a PostgreSQL/TimescaleDB instance. It handles timestamp conversion, 
data normalization, and high-frequency batch insertion.
"""

logger = logging.getLogger("db_consumer")

# --- Kafka Consumer Configuration ---
# 'auto.offset.reset': 'latest' ensures that when the consumer starts, it 
# skips old messages and only processes new live price ticks.
KAFKA_CONF = {
    'bootstrap.servers': 'localhost:9092',
    'group.id': 'timescaledb_inserter',
    'auto.offset.reset': 'latest'
}


def connect_db():
    """
    Establishes a connection to the PostgreSQL/TimescaleDB database.

    Returns:
        psycopg2.extensions.connection: An active database connection with autocommit enabled.
    
    Raises:
        SystemExit: If the connection cannot be established.
    """
    try:
        # Securely unpacking credentials defined in the environment/.env.
        conn = psycopg2.connect(**config.DB_PARAMS)
        # Autocommit is set to True to optimize for high-frequency individual row inserts.
        conn.autocommit = True
        return conn
    except Exception as e:
        logger.error(f"Database connection failed: {e}")
        sys.exit(1)


def process_message(cursor, msg, insert_query: str):
    """
    Decodes a Kafka message and executes a database insertion.

    Args:
        cursor (psycopg2.extensions.cursor): The database cursor for SQL execution.
        msg (confluent_kafka.Message): The raw Kafka message object.
        insert_query (str): The pre-defined SQL INSERT template.
    """
    # 1. Decode and parse the JSON payload from Kafka.
    data = json.loads(msg.value().decode('utf-8'))

    # 2. Polymarket provides timestamps in millisecond strings. 
    # Convert to UTC datetime for database compatibility.
    timestamp_ms = int(data.get("timestamp"))
    dt_object = datetime.fromtimestamp(timestamp_ms / 1000.0, tz=timezone.utc)

    # 3. Extract relevant market fields for the order book table.
    market_id = data.get("market")
    asset_id = data.get("asset_id")
    best_bid = float(data.get("best_bid", 0))
    best_ask = float(data.get("best_ask", 0))
    spread = float(data.get("spread", 0))

    # Calculate spread if missing or zero, provided we have valid bid/ask
    if spread == 0 and best_ask > 0 and best_bid > 0:
        spread = round(best_ask - best_bid, 4)

    # 4. Execute the parameterized SQL insert.
    cursor.execute(
        insert_query,
        (dt_object, market_id, asset_id, best_bid, best_ask, spread)
    )
    logger.debug(f"Inserted tick for asset: {asset_id} | Spread: {spread}")


def consume_and_insert():
    """
    Main orchestration loop for the Kafka-to-Database pipeline.

    Continuously polls Kafka for new price updates and routes valid 
    messages to the processing logic.
    """
    # Initialize database connection and cursor.
    conn = connect_db()
    cursor = conn.cursor()

    # Initialize and subscribe the Kafka consumer.
    consumer = Consumer(KAFKA_CONF)
    consumer.subscribe(['epl_live_prices'])

    logger.info("Kafka Consumer started. Listening for epl_live_prices...")

    # Define the optimized SQL insert query.
    insert_query = """
                   INSERT INTO epl_order_book (time, market_id, asset_id, best_bid, best_ask, spread)
                   VALUES (%s, %s, %s, %s, %s, %s) \
                   """

    try:
        while True:
            # Poll for new messages with a 1-second timeout.
            msg = consumer.poll(timeout=1.0)

            if msg is None:
                continue

            # Handle Kafka errors gracefully.
            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    # End of partition event (not an actual error).
                    continue
                else:
                    logger.error(f"Kafka error: {msg.error()}")
                    break

            # Process and persist the message.
            try:
                process_message(cursor, msg, insert_query)
            except Exception as e:
                # Log detailed traceback for debugging malformed messages or DB constraints.
                logger.error(f"Failed to process or insert message: {e}", exc_info=True)

    except KeyboardInterrupt:
        logger.info("Keyboard interrupt received. Shutting down consumer...")
    finally:
        # Clean shutdown of resources.
        consumer.close()
        cursor.close()
        conn.close()
        logger.info("Shutdown complete.")


if __name__ == "__main__":
    consume_and_insert()
