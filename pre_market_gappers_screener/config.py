# File: config.py | Last Modified: 2026-12-01 | Version: V1.0
"""Shared configuration and credential loading for the pre-market gappers DAG."""
import os
from pathlib import Path

from dotenv import load_dotenv

load_dotenv(Path(__file__).resolve().parent / ".env_credentials")

EODHD_API_TOKEN = os.environ.get("EODHD_API_TOKEN", "")
SENDER_EMAIL = os.environ.get("SENDER_EMAIL", "")
SENDER_APP_PASSWORD = os.environ.get("SENDER_APP_PASSWORD", "")
RECIPIENT_EMAIL = os.environ.get("RECIPIENT_EMAIL", "")

EOD_BASE = "https://eodhd.com/api"
WS_URL = "wss://ws.eodhistoricaldata.com/ws/us"

DATA_DIR = Path(__file__).resolve().parent / "data"
RESULTS_FILE = "gappers.csv"

MIN_PRICE = 10.0
MAX_PRICE = 2_500.0
MIN_MARKET_CAP = 5_000_000_000
GAP_PCT_THRESHOLD = 2.0

WS_BATCH_SIZE = 40
WS_MAX_CONCURRENT = 5
WS_LISTEN_SECS = 8.0
