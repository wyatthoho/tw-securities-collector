import datetime
import functools
import logging
import time
from collections.abc import Callable
from typing import TypedDict

import psycopg2
import psycopg2.extras
from psycopg2 import InterfaceError, OperationalError

from collector.capital_reduction_crawler import CapitalReductionEvent
from collector.delisted_crawler import DelistedSecurity
from collector.etf_split_crawler import EtfSplitEvent
from collector.ex_rights_crawler import ExRightsEvent
from collector.par_value_change_crawler import ParValueChangeEvent
from collector.security_crawler import DailyBar, Security

TABLE_SECURITIES = "securities"
TABLE_DAILY_BARS = "daily_bars"
TABLE_EX_RIGHTS_EVENTS = "ex_rights_events"
TABLE_ETF_SPLIT_EVENTS = "etf_split_events"
TABLE_PAR_VALUE_CHANGE_EVENTS = "par_value_change_events"
TABLE_CAPITAL_REDUCTION_EVENTS = "capital_reduction_events"
MAX_ATTEMPTS = 5
BACKOFF_SECONDS = 3

logger = logging.getLogger(__name__)


class CrawlPlanRow(TypedDict):
    security_code: str
    listing_date: datetime.date | None
    delisting_date: datetime.date | None
    fetched_through: datetime.date | None
    last_trade_date: datetime.date | None


class PostgresConnectionError(Exception):
    """Raised when the PostgreSQL connection drops and cannot serve the request."""


def with_retry[T](func: Callable[..., T]) -> Callable[..., T]:
    @functools.wraps(func)
    def wrapper(self: "PostgresHandler", *args, **kwargs) -> T:
        last_error: Exception | None = None

        for attempt in range(1, MAX_ATTEMPTS + 1):
            try:
                return func(self, *args, **kwargs)
            except (OperationalError, InterfaceError) as e:
                last_error = e
                logger.warning(f"Postgres connection error: {e}")

            if attempt == MAX_ATTEMPTS:
                break

            time.sleep(BACKOFF_SECONDS)
            logger.info(
                f"Reconnecting to PostgreSQL (attempt {attempt}/{MAX_ATTEMPTS})..."
            )
            try:
                self.reconnect()
            except (OperationalError, InterfaceError) as e:
                last_error = e

        raise PostgresConnectionError(f"{last_error}") from last_error

    return wrapper


class PostgresHandler:
    def __init__(self, url: str):
        self.url = url
        self.conn = psycopg2.connect(url)
        self.conn.autocommit = True
        logger.info("Connected to PostgreSQL.")

    def reconnect(self) -> None:
        try:
            self.conn.close()
        except psycopg2.Error as e:
            logger.debug(f"Ignoring error while closing broken connection: {e}")

        self.conn = psycopg2.connect(self.url)
        self.conn.autocommit = True
        logger.info("Reconnected to PostgreSQL.")

    @with_retry
    def upload_securities(self, securities: list[Security]) -> None:
        if not securities:
            return

        columns = ", ".join(f'"{col}"' for col in Security.__annotations__)
        sql = f"""
            INSERT INTO {TABLE_SECURITIES} ({columns})
            VALUES %s
            ON CONFLICT (security_code) DO NOTHING
        """
        values = [tuple(security[col] for col in security) for security in securities]

        with self.conn.cursor() as cur:
            psycopg2.extras.execute_values(cur, sql, values)

        logger.info(f"Synchronized {len(securities)} securities.")

    @with_retry
    def fetch_securities(self) -> list[Security]:
        logger.info("Fetching securities from databse...")
        columns = ", ".join(f'"{col}"' for col in Security.__annotations__)
        sql = f"""
            SELECT {columns}
            FROM {TABLE_SECURITIES}
            ORDER BY security_code
        """
        with self.conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
            cur.execute(sql)
            return cur.fetchall()

    @with_retry
    def sync_delisted(self, delisted: list[DelistedSecurity]) -> None:
        """Add delisted companies to securities and record their delisting dates.

        Codes not in the table yet get a row with what the delisted list gives:
        code, name and delisting date. Existing rows only get delisting_date set,
        and only while it is NULL. A code whose existing listing_date is after
        its delisting date belongs to a later company that reused the code, so
        it is skipped.
        """
        if not delisted:
            return

        values = [
            (security["security_code"], security["security_name"], security["delisting_date"])
            for security in delisted
        ]
        with self.conn.cursor() as cur:
            reused = psycopg2.extras.execute_values(
                cur,
                f"""
                    SELECT s.security_code
                    FROM {TABLE_SECURITIES} s
                    JOIN (VALUES %s) AS d (security_code, security_name, delisting_date)
                        ON d.security_code = s.security_code
                    WHERE s.listing_date > d.delisting_date::date
                """,
                values,
                fetch=True,
            )
            reused_codes = {row[0] for row in reused}
            for code in sorted(reused_codes):
                logger.warning(
                    f"Skipping delisted code {code}: a later company in securities reuses it."
                )
            values = [value for value in values if value[0] not in reused_codes]
            if not values:
                return

            inserted = psycopg2.extras.execute_values(
                cur,
                f"""
                    INSERT INTO {TABLE_SECURITIES}
                        (security_code, security_name, market_type, security_type, delisting_date)
                    SELECT d.security_code, d.security_name, '上市', '股票', d.delisting_date::date
                    FROM (VALUES %s) AS d (security_code, security_name, delisting_date)
                    ON CONFLICT (security_code) DO NOTHING
                    RETURNING security_code
                """,
                values,
                fetch=True,
            )
            psycopg2.extras.execute_values(
                cur,
                f"""
                    UPDATE {TABLE_SECURITIES} s
                    SET delisting_date = d.delisting_date::date
                    FROM (VALUES %s) AS d (security_code, security_name, delisting_date)
                    WHERE s.security_code = d.security_code
                        AND s.delisting_date IS NULL
                """,
                values,
            )

        logger.info(
            f"Synchronized {len(values)} delisted securities ({len(inserted)} new)."
        )

    @with_retry
    def fetch_crawl_plan(self) -> list[CrawlPlanRow]:
        """Return what the daily bars loop needs to know about every security."""
        sql = f"""
            SELECT
                s.security_code,
                s.listing_date,
                s.delisting_date,
                s.fetched_through,
                b.last_trade_date
            FROM {TABLE_SECURITIES} s
            LEFT JOIN (
                SELECT security_code, MAX(trade_date) AS last_trade_date
                FROM {TABLE_DAILY_BARS}
                GROUP BY security_code
            ) b ON b.security_code = s.security_code
            ORDER BY s.security_code
        """
        with self.conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
            cur.execute(sql)
            return cur.fetchall()

    @with_retry
    def set_fetched_through(self, security_code: str, fetched_through: datetime.date) -> None:
        sql = f"""
            UPDATE {TABLE_SECURITIES}
            SET fetched_through = %s
            WHERE security_code = %s
        """
        with self.conn.cursor() as cur:
            cur.execute(sql, (fetched_through, security_code))

    @with_retry
    def upload_daily_bars(self, daily_bars: list[DailyBar]) -> int:
        if not daily_bars:
            return 0

        columns = ", ".join(DailyBar.__annotations__)
        sql = f"""
            INSERT INTO {TABLE_DAILY_BARS} ({columns})
            VALUES %s
            ON CONFLICT (security_code, trade_date) DO NOTHING
            RETURNING security_code
        """
        values = [
            tuple(daily_bar[col] for col in daily_bar) for daily_bar in daily_bars
        ]

        with self.conn.cursor() as cur:
            # fetch=True collects RETURNING rows from every page of 100 rows,
            # where cur.fetchall() would only see the last page.
            inserted = psycopg2.extras.execute_values(cur, sql, values, fetch=True)

        return len(inserted)

    @with_retry
    def upload_ex_rights_events(self, events: list[ExRightsEvent]) -> int:
        if not events:
            return 0

        columns = ", ".join(ExRightsEvent.__annotations__)
        sql = f"""
            INSERT INTO {TABLE_EX_RIGHTS_EVENTS} ({columns})
            VALUES %s
            ON CONFLICT (security_code, event_date) DO NOTHING
            RETURNING security_code
        """
        values = [tuple(event[col] for col in event) for event in events]

        with self.conn.cursor() as cur:
            # fetch=True collects RETURNING rows from every page of 100 rows,
            # where cur.fetchall() would only see the last page.
            inserted = psycopg2.extras.execute_values(cur, sql, values, fetch=True)

        return len(inserted)

    @with_retry
    def get_latest_ex_rights_date(self) -> datetime.date | None:
        sql = f"""
            SELECT MAX(event_date)
            FROM {TABLE_EX_RIGHTS_EVENTS}
        """
        with self.conn.cursor() as cur:
            cur.execute(sql)
            row = cur.fetchone()
        return row[0] if row and row[0] else None

    @with_retry
    def upload_etf_split_events(self, events: list[EtfSplitEvent]) -> int:
        if not events:
            return 0

        columns = ", ".join(EtfSplitEvent.__annotations__)
        sql = f"""
            INSERT INTO {TABLE_ETF_SPLIT_EVENTS} ({columns})
            VALUES %s
            ON CONFLICT (security_code, event_date) DO NOTHING
            RETURNING security_code
        """
        values = [tuple(event[col] for col in event) for event in events]

        with self.conn.cursor() as cur:
            # fetch=True collects RETURNING rows from every page of 100 rows,
            # where cur.fetchall() would only see the last page.
            inserted = psycopg2.extras.execute_values(cur, sql, values, fetch=True)

        return len(inserted)

    @with_retry
    def get_latest_etf_split_date(self) -> datetime.date | None:
        sql = f"""
            SELECT MAX(event_date)
            FROM {TABLE_ETF_SPLIT_EVENTS}
        """
        with self.conn.cursor() as cur:
            cur.execute(sql)
            row = cur.fetchone()
        return row[0] if row and row[0] else None

    @with_retry
    def upload_par_value_change_events(self, events: list[ParValueChangeEvent]) -> int:
        if not events:
            return 0

        columns = ", ".join(ParValueChangeEvent.__annotations__)
        sql = f"""
            INSERT INTO {TABLE_PAR_VALUE_CHANGE_EVENTS} ({columns})
            VALUES %s
            ON CONFLICT (security_code, event_date) DO NOTHING
            RETURNING security_code
        """
        values = [tuple(event[col] for col in event) for event in events]

        with self.conn.cursor() as cur:
            # fetch=True collects RETURNING rows from every page of 100 rows,
            # where cur.fetchall() would only see the last page.
            inserted = psycopg2.extras.execute_values(cur, sql, values, fetch=True)

        return len(inserted)

    @with_retry
    def get_latest_par_value_change_date(self) -> datetime.date | None:
        sql = f"""
            SELECT MAX(event_date)
            FROM {TABLE_PAR_VALUE_CHANGE_EVENTS}
        """
        with self.conn.cursor() as cur:
            cur.execute(sql)
            row = cur.fetchone()
        return row[0] if row and row[0] else None

    @with_retry
    def upload_capital_reduction_events(self, events: list[CapitalReductionEvent]) -> int:
        if not events:
            return 0

        columns = ", ".join(CapitalReductionEvent.__annotations__)
        sql = f"""
            INSERT INTO {TABLE_CAPITAL_REDUCTION_EVENTS} ({columns})
            VALUES %s
            ON CONFLICT (security_code, event_date) DO NOTHING
            RETURNING security_code
        """
        values = [tuple(event[col] for col in event) for event in events]

        with self.conn.cursor() as cur:
            # fetch=True collects RETURNING rows from every page of 100 rows,
            # where cur.fetchall() would only see the last page.
            inserted = psycopg2.extras.execute_values(cur, sql, values, fetch=True)

        return len(inserted)

    @with_retry
    def get_latest_capital_reduction_date(self) -> datetime.date | None:
        sql = f"""
            SELECT MAX(event_date)
            FROM {TABLE_CAPITAL_REDUCTION_EVENTS}
        """
        with self.conn.cursor() as cur:
            cur.execute(sql)
            row = cur.fetchone()
        return row[0] if row and row[0] else None

    def close(self) -> None:
        self.conn.close()
        logger.info("PostgreSQL connection closed.")
