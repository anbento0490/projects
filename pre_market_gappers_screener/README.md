<!--
  File: README.md
  Last Modified: 2026-12-01
  Version: V1.0
-->

# Pre-Market Gappers Screener (EODHD + Airflow)

An Airflow DAG that screens the US market for pre-market gappers every weekday
and emails the result to you before the open. It uses three EODHD endpoints:

- **Screener** — a filtered universe of liquid US equities.
- **Bulk EOD** — every US ticker's previous close in one request.
- **WebSocket** — a real-time snapshot of pre-market prices.

The gap is simply `(price - prev_close) / prev_close`, and any ticker moving
more than ±2% is kept, split into "UP" and "DOWN" tables.

## Structure

```
config.py                constants + credential loading (.env_credentials)
screener.py              Task 1 — universe, prev close, WebSocket, gap calc
emailer.py               Task 2 — HTML report + Gmail SMTP
pre_market_gappers_dag.py  the DAG, scheduled 7:00 AM ET Mon–Fri
```

## Setup

```bash
pip install -r requirements.txt
cp .env_credentials.example .env_credentials   # then fill in your values
```

Point Airflow's `dags_folder` at this directory (or copy the files into your
existing DAGs folder), start the scheduler, and the `pre_market_gappers` DAG
will run on the `0 7 * * 1-5` schedule.

## Notes

- Credentials live in `.env_credentials` (git-ignored) — never commit them.
- For a Gmail sender, enable 2FA and generate an **App Password**.
- The WebSocket snapshot only returns tickers that actually traded pre-market,
  so quiet names are simply absent from the final list.
- The intermediate result is written to `data/gappers.csv`; swap that for a
  database of your choice in production.
