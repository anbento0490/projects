# File: emailer.py | Last Modified: 2026-12-01 | Version: V1.0
"""Task 2 — render and email the pre-market gappers report."""
import smtplib
from datetime import datetime
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText

import pandas as pd

import config


def _rows(df: pd.DataFrame) -> str:
    """Render the table body for one direction."""
    return "".join(
        f"<tr><td>{r.code}</td><td>{r.name}</td>"
        f"<td>{r.price:.2f}</td><td>{r.gap_pct:+.2f}%</td></tr>"
        for r in df.itertuples()
    )


def build_report(df: pd.DataFrame) -> str:
    """Build a compact HTML report from the screener output."""
    up = df[df["direction"] == "UP"]
    down = df[df["direction"] == "DOWN"]
    return (
        '<div style="font-family:Arial,sans-serif">'
        f"<h2>Pre-Market Gappers — {datetime.today():%Y-%m-%d}</h2>"
        f"<h3>Gap Up ({len(up)})</h3><table>{_rows(up)}</table>"
        f"<h3>Gap Down ({len(down)})</h3><table>{_rows(down)}</table>"
        "</div>"
    )


def send_email(subject: str, html: str) -> None:
    """Send the report via Gmail SMTP with app-password credentials."""
    msg = MIMEMultipart("alternative")
    msg["From"] = config.SENDER_EMAIL
    msg["To"] = config.RECIPIENT_EMAIL
    msg["Subject"] = subject
    msg.attach(MIMEText(html, "html"))
    with smtplib.SMTP("smtp.gmail.com", 587) as server:
        server.starttls()
        server.login(config.SENDER_EMAIL, config.SENDER_APP_PASSWORD)
        server.send_message(msg)


def email_report(**context) -> None:
    """Airflow entry point — read the CSV and email the report."""
    if not config.SENDER_EMAIL or not config.SENDER_APP_PASSWORD:
        raise ValueError("Set SENDER_EMAIL and SENDER_APP_PASSWORD in .env_credentials")

    df = pd.read_csv(config.DATA_DIR / config.RESULTS_FILE)
    if df.empty:
        return
    send_email(
        f"Pre-Market Gappers — {len(df)} symbols",
        build_report(df),
    )
