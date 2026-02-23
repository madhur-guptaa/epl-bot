"""
Configuration module for the EPL Bot.

This module handles environment variable loading and provides centralized
configuration for logging, API endpoints, and database connection parameters.
"""

import logging
import os

from dotenv import load_dotenv

# Load environment variables from .env file into os.environ
load_dotenv()

# --- Logging Configuration ---
# Default to INFO if LOG_LEVEL is not set in the environment.
LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO")
logging.basicConfig(
    level=getattr(logging, LOG_LEVEL.upper()),
    format='%(asctime)s [%(levelname)s] %(name)s: %(message)s'
)

# --- Global API URLs ---
# Public endpoints for Polymarket's Gamma API and Central Limit Order Book (CLOB) WebSocket.
GAMMA_API_URL = "https://gamma-api.polymarket.com"
CLOB_WS_URL = "wss://ws-subscriptions-clob.polymarket.com/ws/market"

# --- Database Credentials ---
# Connection parameters for PostgreSQL/TimescaleDB.
# Ensure these are provided in the .env file for production environments.
DB_PARAMS = {
    "dbname": os.getenv("DB_NAME", "postgres"),
    "user": os.getenv("DB_USER", ""),
    "password": os.getenv("DB_PASSWORD", ""),
    "host": os.getenv("DB_HOST", "localhost"),
    "port": os.getenv("DB_PORT", "5432")
}

# --- Market Filtering Configurations ---
TARGET_MARKET_PATTERNS = [
    "win on ",  # Catches: "Will [Team] win on [Date]?"
    "end in a draw"  # Catches: "Will [Team A] vs [Team B] end in a draw?"
]
TARGET_OUTCOMES = ["Yes", "No"]
