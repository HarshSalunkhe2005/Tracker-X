"""Tracker-X: fetch market data and sync it to a Google Sheet."""

from __future__ import annotations

import json
import math
import os
import sys
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import datetime, timezone
from urllib.parse import quote as url_quote
from zoneinfo import ZoneInfo

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

# Sheet layout: row 1 is the header, one row per asset from row 2.
FIRST_ROW = 2
INDIA_TIME_CELL = "A14"
UGANDA_TIME_CELL = "A15"

SCOPES = ["https://www.googleapis.com/auth/spreadsheets"]

YAHOO_URL = "https://query1.finance.yahoo.com/v8/finance/chart/"
COINGECKO_URL = "https://api.coingecko.com/api/v3/coins/"
TIMEOUT = (5, 20)  # connect, read
MAX_WORKERS = 4


@dataclass(frozen=True)
class Asset:
    name: str
    ticker: str
    coingecko_id: str | None = None  # used only when Yahoo fails


@dataclass(frozen=True)
class Quote:
    price: float  # bedrock-ignore: FLOAT-MONEY - market prices for display, no money is moved
    low_52w: float
    high_52w: float
    low_5y: float | None
    high_5y: float | None
    source: str


ASSETS: tuple[Asset, ...] = (
    Asset("NASDAQ", "^IXIC"),
    Asset("S&P 500", "^GSPC"),
    Asset("DOW JONES", "^DJI"),
    Asset("SENSEX", "^BSESN"),
    Asset("NIFTY 50", "^NSEI"),
    Asset("NIKKEI 225", "^N225"),
    Asset("GOLD 24 CARAT", "GC=F"),
    Asset("SILVER", "SI=F"),
    Asset("OIL (BRENT)", "BZ=F"),
    Asset("BITCOIN", "BTC-USD", "bitcoin"),
    Asset("ETHEREUM", "ETH-USD", "ethereum"),
)


class DataError(ValueError):
    """The provider answered, but the numbers cannot be trusted."""


def make_session() -> requests.Session:
    """Session with bounded, jittered retries. Only GET is retried."""
    session = requests.Session()
    session.headers["User-Agent"] = "Mozilla/5.0"
    retry = Retry(
        total=3,
        backoff_factor=1,
        backoff_jitter=0.5,
        status_forcelist=(429, 500, 502, 503, 504),
        allowed_methods=("GET",),
        # A provider could ask us to wait for an hour; use our own backoff.
        respect_retry_after_header=False,
    )
    session.mount("https://", HTTPAdapter(max_retries=retry))
    return session


def _number(value: object, label: str) -> float:
    """Return a finite positive number or raise DataError."""
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise DataError(f"{label} is missing")
    if not math.isfinite(value) or value <= 0:
        raise DataError(f"{label} is not a positive number")
    return float(value)


def _clean(values: object) -> list[float]:
    """Drop gaps (holidays come back as null) and unusable values."""
    if not isinstance(values, list):
        return []
    return [
        float(v)
        for v in values
        if isinstance(v, (int, float)) and not isinstance(v, bool) and math.isfinite(v) and v > 0
    ]


def parse_yahoo(payload: dict) -> Quote:
    """Turn a five-year chart response into a Quote."""
    try:
        result = payload["chart"]["result"][0]
        meta = result["meta"]
        candles = result["indicators"]["quote"][0]
    except (KeyError, IndexError, TypeError) as exc:
        raise DataError("unexpected Yahoo response") from exc

    price = _number(meta.get("regularMarketPrice"), "price")
    lows = _clean(candles.get("low"))
    highs = _clean(candles.get("high"))
    if not lows or not highs:
        raise DataError("no price history")

    # The live price can sit outside the last stored candle.
    low_52w = min(_number(meta.get("fiftyTwoWeekLow"), "52-week low"), price)
    high_52w = max(_number(meta.get("fiftyTwoWeekHigh"), "52-week high"), price)
    return Quote(
        price=price,
        low_52w=low_52w,
        high_52w=high_52w,
        low_5y=min(*lows, low_52w),
        high_5y=max(*highs, high_52w),
        source="Yahoo Finance",
    )


def parse_coingecko(payload: dict) -> Quote:
    """Turn a one-year chart into a Quote. The free tier has no 5-year data."""
    try:
        prices = _clean([point[1] for point in payload["prices"]])
    except (KeyError, IndexError, TypeError) as exc:
        raise DataError("unexpected CoinGecko response") from exc
    if not prices:
        raise DataError("no price history")
    return Quote(prices[-1], min(prices), max(prices), None, None, "CoinGecko")


def fetch_yahoo(session: requests.Session, ticker: str) -> Quote:
    response = session.get(
        YAHOO_URL + url_quote(ticker, safe=""),
        params={"range": "5y", "interval": "1d"},
        timeout=TIMEOUT,
    )
    response.raise_for_status()
    return parse_yahoo(response.json())


def fetch_coingecko(session: requests.Session, coin_id: str) -> Quote:
    response = session.get(
        f"{COINGECKO_URL}{url_quote(coin_id, safe='')}/market_chart",
        params={"vs_currency": "usd", "days": 365, "interval": "daily"},
        timeout=TIMEOUT,
    )
    response.raise_for_status()
    return parse_coingecko(response.json())


def fetch(session: requests.Session, asset: Asset) -> Quote | None:
    """Fetch one asset. None means: keep what the sheet already has."""
    attempts = [("Yahoo", fetch_yahoo, asset.ticker)]
    if asset.coingecko_id:
        attempts.append(("CoinGecko", fetch_coingecko, asset.coingecko_id))
    for provider, getter, key in attempts:
        try:
            return getter(session, key)
        except (requests.RequestException, ValueError) as exc:
            print(f"  {asset.name}: {provider} failed ({type(exc).__name__}: {exc})")
    return None


def fetch_all(session: requests.Session) -> list[Quote | None]:
    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as pool:
        return list(pool.map(lambda asset: fetch(session, asset), ASSETS))


def _cell(value: float | None) -> float | str:
    return "N/A" if value is None else round(value, 2)


def build_updates(quotes: list[Quote | None], now: datetime) -> list[dict]:
    """Build one batch update: a range per fetched asset, plus both clocks.

    Assets that failed are left out, so their last good row stays untouched.
    """
    updates = []
    for row, (asset, quote) in enumerate(zip(ASSETS, quotes, strict=True), FIRST_ROW):
        if quote is None:
            continue
        numbers = (
            quote.price,
            quote.low_52w,
            quote.high_52w,
            quote.low_5y,
            quote.high_5y,
        )
        updates.append(
            {
                "range": f"A{row}:F{row}",
                "values": [[asset.name, *(_cell(n) for n in numbers)]],
            }
        )
    if updates:
        for cell, zone in (
            (INDIA_TIME_CELL, "Asia/Kolkata"),
            (UGANDA_TIME_CELL, "Africa/Kampala"),
        ):
            stamp = now.astimezone(ZoneInfo(zone)).strftime("%d-%m-%Y %H:%M:%S")
            updates.append({"range": cell, "values": [[stamp]]})
    return updates


def load_config() -> tuple[dict, str]:
    """Read the settings, without ever echoing their contents."""
    missing = [k for k in ("GCP_SA_KEY", "SPREADSHEET_ID") if not os.environ.get(k)]
    if missing:
        raise SystemExit(f"Missing environment variables: {', '.join(missing)}")
    try:
        credentials = json.loads(os.environ["GCP_SA_KEY"])
    except json.JSONDecodeError:
        raise SystemExit("GCP_SA_KEY is not valid JSON") from None
    return credentials, os.environ["SPREADSHEET_ID"]


def write_sheet(credentials: dict, spreadsheet_id: str, updates: list[dict]) -> None:
    import gspread

    client = gspread.service_account_from_dict(credentials, scopes=SCOPES)
    client.set_timeout(TIMEOUT)
    client.open_by_key(spreadsheet_id).sheet1.batch_update(updates, raw=True)


def report(quotes: list[Quote | None]) -> None:
    """Print a table, and add it to the run summary on GitHub Actions."""
    lines = ["| Asset | Price | 52w low | 52w high | 5y low | 5y high | Source |"]
    lines.append("|---|---|---|---|---|---|---|")
    for asset, q in zip(ASSETS, quotes, strict=True):
        if q is None:
            lines.append(f"| {asset.name} | kept last value | | | | | failed |")
            continue
        cells = (q.price, q.low_52w, q.high_52w, q.low_5y, q.high_5y)
        text = " | ".join("N/A" if c is None else f"{c:,.2f}" for c in cells)
        lines.append(f"| {asset.name} | {text} | {q.source} |")
    table = "\n".join(lines)
    print(table)
    summary = os.environ.get("GITHUB_STEP_SUMMARY")
    if summary:
        with open(summary, "a", encoding="utf-8") as handle:
            handle.write(table + "\n")


def main(argv: list[str] | None = None) -> int:
    dry_run = "--dry-run" in (sys.argv[1:] if argv is None else argv)
    config = None if dry_run else load_config()

    quotes = fetch_all(make_session())
    report(quotes)
    failed = [a.name for a, q in zip(ASSETS, quotes, strict=True) if q is None]
    updates = build_updates(quotes, datetime.now(timezone.utc))

    if updates and config:
        write_sheet(*config, updates)
        print(f"Sheet updated: {len(ASSETS) - len(failed)} of {len(ASSETS)} assets")
    if failed:
        print(f"::warning::Kept the last values for: {', '.join(failed)}")
    # A few gaps are normal. Half the list missing means something broke.
    return 1 if len(failed) * 2 >= len(ASSETS) else 0


if __name__ == "__main__":
    sys.exit(main())
