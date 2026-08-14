#!/usr/bin/env python3
"""
Fetch financial data for US-listed companies and store it in a SQLite database.

Data sources:
  - Ticker universe: NASDAQ Trader's official symbol directory (NASDAQ, NYSE, AMEX).
  - Financial data: Yahoo Finance, via the `yfinance` package.

Usage:
  pip install -r requirements.txt

  # Fetch data for the first 200 companies (good for a quick test run)
  python fetch_us_financial_data.py --limit 200

  # Fetch everything (tens of thousands of requests -- expect this to take hours)
  python fetch_us_financial_data.py

  # Resume a previous run, skipping tickers already refreshed in the last 7 days
  python fetch_us_financial_data.py --resume --max-age-days 7

  # Only common stocks on NASDAQ/NYSE, skip ETFs and test issues
  python fetch_us_financial_data.py --exclude-etf

Database layout (SQLite, default path: us_financial_data.db):
  companies          - one row per ticker: name, exchange, sector, industry, etc.
  financial_summary  - one row per ticker: valuation & profitability snapshot
  income_statement    - one row per (ticker, period): revenue, net income, ...
  balance_sheet       - one row per (ticker, period): assets, liabilities, ...
  cash_flow           - one row per (ticker, period): operating/investing/financing CF
  fetch_log          - bookkeeping: last fetch time / status per ticker
"""

from __future__ import annotations

import argparse
import io
import logging
import sqlite3
import sys
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Iterable, Optional

import requests

try:
    import yfinance as yf
except ImportError:
    print("Missing dependency: yfinance. Install with `pip install -r requirements.txt`.", file=sys.stderr)
    raise

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger("us_financial_data")

NASDAQ_LISTED_URL = "https://www.nasdaqtrader.com/dynamic/SymDir/nasdaqlisted.txt"
OTHER_LISTED_URL = "https://www.nasdaqtrader.com/dynamic/SymDir/otherlisted.txt"

DDL = """
CREATE TABLE IF NOT EXISTS companies (
    symbol          TEXT PRIMARY KEY,
    company_name    TEXT,
    exchange        TEXT,
    sector          TEXT,
    industry        TEXT,
    country         TEXT,
    currency        TEXT,
    website         TEXT,
    employees       INTEGER,
    is_etf          INTEGER,
    updated_at      TEXT
);

CREATE TABLE IF NOT EXISTS financial_summary (
    symbol                  TEXT PRIMARY KEY REFERENCES companies(symbol),
    market_cap              REAL,
    enterprise_value        REAL,
    trailing_pe             REAL,
    forward_pe              REAL,
    peg_ratio               REAL,
    price_to_book           REAL,
    dividend_yield          REAL,
    trailing_eps            REAL,
    revenue_ttm             REAL,
    gross_margin            REAL,
    operating_margin        REAL,
    profit_margin           REAL,
    return_on_assets        REAL,
    return_on_equity        REAL,
    debt_to_equity          REAL,
    current_ratio           REAL,
    total_cash              REAL,
    total_debt              REAL,
    free_cash_flow          REAL,
    beta                    REAL,
    fifty_two_week_high     REAL,
    fifty_two_week_low      REAL,
    current_price           REAL,
    updated_at              TEXT
);

CREATE TABLE IF NOT EXISTS income_statement (
    symbol          TEXT REFERENCES companies(symbol),
    period_end      TEXT,
    period_type     TEXT,
    total_revenue   REAL,
    cost_of_revenue REAL,
    gross_profit    REAL,
    operating_income REAL,
    net_income      REAL,
    ebitda          REAL,
    updated_at      TEXT,
    PRIMARY KEY (symbol, period_end, period_type)
);

CREATE TABLE IF NOT EXISTS balance_sheet (
    symbol                  TEXT REFERENCES companies(symbol),
    period_end              TEXT,
    period_type             TEXT,
    total_assets            REAL,
    total_liabilities       REAL,
    total_equity            REAL,
    cash_and_equivalents    REAL,
    total_debt              REAL,
    updated_at              TEXT,
    PRIMARY KEY (symbol, period_end, period_type)
);

CREATE TABLE IF NOT EXISTS cash_flow (
    symbol                  TEXT REFERENCES companies(symbol),
    period_end              TEXT,
    period_type             TEXT,
    operating_cash_flow     REAL,
    investing_cash_flow     REAL,
    financing_cash_flow     REAL,
    free_cash_flow          REAL,
    capital_expenditures    REAL,
    updated_at              TEXT,
    PRIMARY KEY (symbol, period_end, period_type)
);

CREATE TABLE IF NOT EXISTS fetch_log (
    symbol      TEXT PRIMARY KEY,
    status      TEXT,
    error       TEXT,
    fetched_at  TEXT
);
"""


@dataclass
class TickerRecord:
    symbol: str
    name: str
    exchange: str
    is_etf: bool
    test_issue: bool


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def fetch_us_tickers() -> list[TickerRecord]:
    """Download the full list of NASDAQ / NYSE / AMEX listed symbols."""
    records: list[TickerRecord] = []

    log.info("Downloading NASDAQ-listed symbols...")
    resp = requests.get(NASDAQ_LISTED_URL, timeout=30)
    resp.raise_for_status()
    lines = resp.text.splitlines()
    header = lines[0].split("|")
    for line in lines[1:-1]:  # last line is a file-creation-time footer
        fields = dict(zip(header, line.split("|")))
        if not fields.get("Symbol"):
            continue
        records.append(
            TickerRecord(
                symbol=fields["Symbol"].strip(),
                name=fields.get("Security Name", "").strip(),
                exchange="NASDAQ",
                is_etf=fields.get("ETF", "N") == "Y",
                test_issue=fields.get("Test Issue", "N") == "Y",
            )
        )

    log.info("Downloading NYSE/AMEX/other-listed symbols...")
    resp = requests.get(OTHER_LISTED_URL, timeout=30)
    resp.raise_for_status()
    lines = resp.text.splitlines()
    header = lines[0].split("|")
    exch_map = {"A": "NYSE American", "N": "NYSE", "P": "NYSE Arca", "Z": "Cboe BZX"}
    for line in lines[1:-1]:
        fields = dict(zip(header, line.split("|")))
        symbol = fields.get("ACT Symbol", "").strip()
        if not symbol:
            continue
        records.append(
            TickerRecord(
                symbol=symbol,
                name=fields.get("Security Name", "").strip(),
                exchange=exch_map.get(fields.get("Exchange", ""), fields.get("Exchange", "")),
                is_etf=fields.get("ETF", "N") == "Y",
                test_issue=fields.get("Test Issue", "N") == "Y",
            )
        )

    records = [r for r in records if not r.test_issue]
    log.info("Found %d listed symbols.", len(records))
    return records


def init_db(db_path: str) -> sqlite3.Connection:
    conn = sqlite3.connect(db_path)
    conn.executescript(DDL)
    conn.commit()
    return conn


def already_fresh(conn: sqlite3.Connection, symbol: str, max_age_days: Optional[float]) -> bool:
    if max_age_days is None:
        return False
    row = conn.execute(
        "SELECT fetched_at FROM fetch_log WHERE symbol = ? AND status = 'ok'", (symbol,)
    ).fetchone()
    if not row:
        return False
    fetched_at = datetime.fromisoformat(row[0])
    age_days = (datetime.now(timezone.utc) - fetched_at).total_seconds() / 86400
    return age_days < max_age_days


def upsert_company(conn: sqlite3.Connection, ticker_rec: TickerRecord, info: dict) -> None:
    conn.execute(
        """
        INSERT INTO companies (symbol, company_name, exchange, sector, industry, country,
                                currency, website, employees, is_etf, updated_at)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(symbol) DO UPDATE SET
            company_name=excluded.company_name, exchange=excluded.exchange,
            sector=excluded.sector, industry=excluded.industry, country=excluded.country,
            currency=excluded.currency, website=excluded.website, employees=excluded.employees,
            is_etf=excluded.is_etf, updated_at=excluded.updated_at
        """,
        (
            ticker_rec.symbol,
            info.get("longName") or info.get("shortName") or ticker_rec.name,
            ticker_rec.exchange,
            info.get("sector"),
            info.get("industry"),
            info.get("country"),
            info.get("currency"),
            info.get("website"),
            info.get("fullTimeEmployees"),
            int(ticker_rec.is_etf),
            now_iso(),
        ),
    )


def upsert_financial_summary(conn: sqlite3.Connection, symbol: str, info: dict) -> None:
    conn.execute(
        """
        INSERT INTO financial_summary (
            symbol, market_cap, enterprise_value, trailing_pe, forward_pe, peg_ratio,
            price_to_book, dividend_yield, trailing_eps, revenue_ttm, gross_margin,
            operating_margin, profit_margin, return_on_assets, return_on_equity,
            debt_to_equity, current_ratio, total_cash, total_debt, free_cash_flow,
            beta, fifty_two_week_high, fifty_two_week_low, current_price, updated_at
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(symbol) DO UPDATE SET
            market_cap=excluded.market_cap, enterprise_value=excluded.enterprise_value,
            trailing_pe=excluded.trailing_pe, forward_pe=excluded.forward_pe,
            peg_ratio=excluded.peg_ratio, price_to_book=excluded.price_to_book,
            dividend_yield=excluded.dividend_yield, trailing_eps=excluded.trailing_eps,
            revenue_ttm=excluded.revenue_ttm, gross_margin=excluded.gross_margin,
            operating_margin=excluded.operating_margin, profit_margin=excluded.profit_margin,
            return_on_assets=excluded.return_on_assets, return_on_equity=excluded.return_on_equity,
            debt_to_equity=excluded.debt_to_equity, current_ratio=excluded.current_ratio,
            total_cash=excluded.total_cash, total_debt=excluded.total_debt,
            free_cash_flow=excluded.free_cash_flow, beta=excluded.beta,
            fifty_two_week_high=excluded.fifty_two_week_high,
            fifty_two_week_low=excluded.fifty_two_week_low,
            current_price=excluded.current_price, updated_at=excluded.updated_at
        """,
        (
            symbol,
            info.get("marketCap"),
            info.get("enterpriseValue"),
            info.get("trailingPE"),
            info.get("forwardPE"),
            info.get("pegRatio"),
            info.get("priceToBook"),
            info.get("dividendYield"),
            info.get("trailingEps"),
            info.get("totalRevenue"),
            info.get("grossMargins"),
            info.get("operatingMargins"),
            info.get("profitMargins"),
            info.get("returnOnAssets"),
            info.get("returnOnEquity"),
            info.get("debtToEquity"),
            info.get("currentRatio"),
            info.get("totalCash"),
            info.get("totalDebt"),
            info.get("freeCashflow"),
            info.get("beta"),
            info.get("fiftyTwoWeekHigh"),
            info.get("fiftyTwoWeekLow"),
            info.get("currentPrice") or info.get("regularMarketPrice"),
            now_iso(),
        ),
    )


def _row_value(df, row_names: Iterable[str], col) -> Optional[float]:
    if df is None or df.empty:
        return None
    for name in row_names:
        if name in df.index:
            val = df.loc[name, col]
            try:
                return float(val)
            except (TypeError, ValueError):
                return None
    return None


def save_statements(conn: sqlite3.Connection, symbol: str, ticker: "yf.Ticker") -> None:
    ts = now_iso()

    for period_type, income_df, balance_df, cf_df in (
        ("annual", ticker.financials, ticker.balance_sheet, ticker.cashflow),
        ("quarterly", ticker.quarterly_financials, ticker.quarterly_balance_sheet, ticker.quarterly_cashflow),
    ):
        columns = []
        if income_df is not None and not income_df.empty:
            columns = list(income_df.columns)
        elif balance_df is not None and not balance_df.empty:
            columns = list(balance_df.columns)
        elif cf_df is not None and not cf_df.empty:
            columns = list(cf_df.columns)

        for col in columns[:4]:  # last 4 periods is plenty
            period_end = str(col.date()) if hasattr(col, "date") else str(col)

            conn.execute(
                """
                INSERT INTO income_statement (symbol, period_end, period_type, total_revenue,
                    cost_of_revenue, gross_profit, operating_income, net_income, ebitda, updated_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(symbol, period_end, period_type) DO UPDATE SET
                    total_revenue=excluded.total_revenue, cost_of_revenue=excluded.cost_of_revenue,
                    gross_profit=excluded.gross_profit, operating_income=excluded.operating_income,
                    net_income=excluded.net_income, ebitda=excluded.ebitda, updated_at=excluded.updated_at
                """,
                (
                    symbol, period_end, period_type,
                    _row_value(income_df, ["Total Revenue"], col),
                    _row_value(income_df, ["Cost Of Revenue"], col),
                    _row_value(income_df, ["Gross Profit"], col),
                    _row_value(income_df, ["Operating Income"], col),
                    _row_value(income_df, ["Net Income"], col),
                    _row_value(income_df, ["EBITDA"], col),
                    ts,
                ),
            )

            conn.execute(
                """
                INSERT INTO balance_sheet (symbol, period_end, period_type, total_assets,
                    total_liabilities, total_equity, cash_and_equivalents, total_debt, updated_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(symbol, period_end, period_type) DO UPDATE SET
                    total_assets=excluded.total_assets, total_liabilities=excluded.total_liabilities,
                    total_equity=excluded.total_equity, cash_and_equivalents=excluded.cash_and_equivalents,
                    total_debt=excluded.total_debt, updated_at=excluded.updated_at
                """,
                (
                    symbol, period_end, period_type,
                    _row_value(balance_df, ["Total Assets"], col),
                    _row_value(balance_df, ["Total Liabilities Net Minority Interest"], col),
                    _row_value(balance_df, ["Total Equity Gross Minority Interest", "Stockholders Equity"], col),
                    _row_value(balance_df, ["Cash And Cash Equivalents"], col),
                    _row_value(balance_df, ["Total Debt"], col),
                    ts,
                ),
            )

            conn.execute(
                """
                INSERT INTO cash_flow (symbol, period_end, period_type, operating_cash_flow,
                    investing_cash_flow, financing_cash_flow, free_cash_flow, capital_expenditures, updated_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(symbol, period_end, period_type) DO UPDATE SET
                    operating_cash_flow=excluded.operating_cash_flow,
                    investing_cash_flow=excluded.investing_cash_flow,
                    financing_cash_flow=excluded.financing_cash_flow,
                    free_cash_flow=excluded.free_cash_flow,
                    capital_expenditures=excluded.capital_expenditures, updated_at=excluded.updated_at
                """,
                (
                    symbol, period_end, period_type,
                    _row_value(cf_df, ["Operating Cash Flow", "Total Cash From Operating Activities"], col),
                    _row_value(cf_df, ["Investing Cash Flow", "Total Cashflows From Investing Activities"], col),
                    _row_value(cf_df, ["Financing Cash Flow", "Total Cash From Financing Activities"], col),
                    _row_value(cf_df, ["Free Cash Flow"], col),
                    _row_value(cf_df, ["Capital Expenditure"], col),
                    ts,
                ),
            )


def log_fetch(conn: sqlite3.Connection, symbol: str, status: str, error: str = "") -> None:
    conn.execute(
        """
        INSERT INTO fetch_log (symbol, status, error, fetched_at) VALUES (?, ?, ?, ?)
        ON CONFLICT(symbol) DO UPDATE SET status=excluded.status, error=excluded.error,
            fetched_at=excluded.fetched_at
        """,
        (symbol, status, error, now_iso()),
    )


def process_ticker(conn: sqlite3.Connection, rec: TickerRecord, delay: float) -> bool:
    try:
        ticker = yf.Ticker(rec.symbol)
        info = ticker.info or {}
        if not info or info.get("regularMarketPrice") is None and info.get("currentPrice") is None:
            # Still store what we have (name/exchange); some tickers lack live price data.
            pass

        upsert_company(conn, rec, info)
        upsert_financial_summary(conn, rec.symbol, info)
        if not rec.is_etf:
            save_statements(conn, rec.symbol, ticker)

        log_fetch(conn, rec.symbol, "ok")
        conn.commit()
        return True
    except Exception as exc:  # noqa: BLE001 - keep the batch job alive on any single failure
        log.warning("Failed to fetch %s: %s", rec.symbol, exc)
        log_fetch(conn, rec.symbol, "error", str(exc))
        conn.commit()
        return False
    finally:
        time.sleep(delay)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--db", default="us_financial_data.db", help="SQLite database file path")
    parser.add_argument("--limit", type=int, default=None, help="Max number of tickers to process (default: all)")
    parser.add_argument("--delay", type=float, default=0.5, help="Seconds to sleep between requests (default: 0.5)")
    parser.add_argument("--exclude-etf", action="store_true", help="Skip ETFs, keep only operating companies")
    parser.add_argument("--exchange", choices=["NASDAQ", "NYSE"], default=None,
                         help="Restrict to one exchange (matches on exchange name prefix)")
    parser.add_argument("--resume", action="store_true", help="Skip tickers already fetched successfully")
    parser.add_argument("--max-age-days", type=float, default=None,
                         help="With --resume, refetch tickers whose last successful fetch is older than N days")
    parser.add_argument("--start-from", default=None, help="Skip alphabetically until this ticker symbol (inclusive)")
    args = parser.parse_args()

    conn = init_db(args.db)

    tickers = fetch_us_tickers()
    tickers.sort(key=lambda r: r.symbol)

    if args.exclude_etf:
        tickers = [t for t in tickers if not t.is_etf]
    if args.exchange:
        tickers = [t for t in tickers if t.exchange.startswith(args.exchange)]
    if args.start_from:
        tickers = [t for t in tickers if t.symbol >= args.start_from]
    if args.limit:
        tickers = tickers[: args.limit]

    log.info("Processing %d tickers -> %s", len(tickers), args.db)

    ok_count = 0
    err_count = 0
    skip_count = 0
    for i, rec in enumerate(tickers, start=1):
        if args.resume and already_fresh(conn, rec.symbol, args.max_age_days if args.max_age_days else 36500):
            skip_count += 1
            continue

        success = process_ticker(conn, rec, args.delay)
        ok_count += 1 if success else 0
        err_count += 0 if success else 1

        if i % 50 == 0 or i == len(tickers):
            log.info("Progress: %d/%d (ok=%d, error=%d, skipped=%d)", i, len(tickers), ok_count, err_count, skip_count)

    conn.close()
    log.info("Done. ok=%d error=%d skipped=%d -> %s", ok_count, err_count, skip_count, args.db)


if __name__ == "__main__":
    main()
