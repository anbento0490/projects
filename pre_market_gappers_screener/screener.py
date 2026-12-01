# File: screener.py | Last Modified: 2026-12-01 | Version: V1.0
"""Task 1 — build the pre-market gapper universe with the EODHD API."""
import asyncio
import json
import time
from datetime import date, timedelta

import pandas as pd
import requests
import websockets

import config


def _api_get(url: str, **params) -> dict:
    """GET an EODHD endpoint, injecting the token and requesting JSON."""
    params.setdefault("api_token", config.EODHD_API_TOKEN)
    params.setdefault("fmt", "json")
    resp = requests.get(url, params=params, timeout=60)
    resp.raise_for_status()
    return resp.json()


def _previous_trading_day(today: date) -> date:
    """Roll back to the previous weekday (no holiday calendar for this demo)."""
    prev = today - timedelta(days=1)
    while prev.weekday() >= 5:
        prev -= timedelta(days=1)
    return prev


def fetch_universe() -> pd.DataFrame:
    """Paginate the EODHD screener to collect the broad US equity universe."""
    filters = [
        ["exchange", "=", "us"],
        ["market_capitalization", ">", config.MIN_MARKET_CAP],
        ["adjusted_close", ">=", config.MIN_PRICE],
        ["adjusted_close", "<=", config.MAX_PRICE],
    ]
    rows, offset = [], 0
    while True:
        batch = _api_get(
            f"{config.EOD_BASE}/screener",
            filters=json.dumps(filters),
            sort="market_capitalization.desc",
            limit=100,
            offset=offset,
        ).get("data", [])
        if not batch:
            break
        rows.extend(batch)
        offset += len(batch)
        time.sleep(0.3)
    return pd.DataFrame(rows).drop_duplicates("code")


def fetch_prev_closes(prev_date: date) -> dict:
    """Bulk previous close for every US ticker in a single request."""
    data = _api_get(f"{config.EOD_BASE}/eod-bulk-last-day/US", date=prev_date.isoformat())
    closes = {}
    for row in data:
        close = row.get("adjusted_close") or row.get("close")
        if row.get("code") and close:
            closes[row["code"]] = float(close)
    return closes


async def _listen(batch: list, sem: asyncio.Semaphore) -> dict:
    """Subscribe to one batch of tickers and keep the last trade price each."""
    prices = {}
    async with sem:
        ws_url = f"{config.WS_URL}?api_token={config.EODHD_API_TOKEN}"
        async with websockets.connect(ws_url, ping_interval=20, ping_timeout=10) as ws:
            try:
                await asyncio.wait_for(ws.recv(), timeout=3)
            except (asyncio.TimeoutError, json.JSONDecodeError):
                pass
            await ws.send(json.dumps({"action": "subscribe", "symbols": ",".join(batch)}))
            deadline = time.monotonic() + config.WS_LISTEN_SECS
            while time.monotonic() < deadline:
                try:
                    msg = json.loads(await asyncio.wait_for(ws.recv(), timeout=1))
                except (asyncio.TimeoutError, json.JSONDecodeError):
                    continue
                if msg.get("s") and msg.get("p") is not None:
                    prices[msg["s"]] = float(msg["p"])
    return prices


async def _snapshot(tickers: list) -> dict:
    """Concurrent WebSocket snapshot of live pre-market prices."""
    batches = [tickers[i:i + config.WS_BATCH_SIZE] for i in range(0, len(tickers), config.WS_BATCH_SIZE)]
    sem = asyncio.Semaphore(config.WS_MAX_CONCURRENT)
    results = await asyncio.gather(*(_listen(b, sem) for b in batches))
    prices = {}
    for result in results:
        prices.update(result)
    return prices


def fetch_live_prices(tickers: list) -> dict:
    """Return {code: live_price} for a list of tickers."""
    return asyncio.run(_snapshot(tickers))


def run_screener(**context) -> dict:
    """Airflow entry point — screen gappers and persist them to CSV."""
    if not config.EODHD_API_TOKEN:
        raise ValueError("Set EODHD_API_TOKEN in .env_credentials")

    universe = fetch_universe()
    closes = fetch_prev_closes(_previous_trading_day(date.today()))
    live = fetch_live_prices(universe["code"].tolist())

    df = universe[["code", "name"]].copy()
    df["prev_close"] = df["code"].map(closes)
    df["price"] = df["code"].map(live)
    df = df.dropna(subset=["price", "prev_close"])
    df["gap_pct"] = (df["price"] - df["prev_close"]) / df["prev_close"] * 100

    gappers = df[df["gap_pct"].abs() >= config.GAP_PCT_THRESHOLD].copy()
    gappers["direction"] = gappers["gap_pct"].apply(lambda g: "UP" if g > 0 else "DOWN")
    gappers = gappers.sort_values("gap_pct", ascending=False).round(2)

    config.DATA_DIR.mkdir(parents=True, exist_ok=True)
    gappers.to_csv(config.DATA_DIR / config.RESULTS_FILE, index=False)
    return {
        "up": int((gappers["direction"] == "UP").sum()),
        "down": int((gappers["direction"] == "DOWN").sum()),
        "total": len(gappers),
    }
