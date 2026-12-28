import datetime
import logging
import os
import random
import sys
import time
import zoneinfo

from dotenv import load_dotenv

from collector.delisted_crawler import DelistedCrawler, FetchDelistedError
from collector.postgres_handler import (
    CrawlPlanRow,
    PostgresConnectionError,
    PostgresHandler,
)
from collector.security_crawler import (
    FetchDailyBarsError,
    FetchSecuritiesError,
    SecurityCrawler,
)

load_dotenv()
POSTGRES_URL = os.environ.get("POSTGRES_URL")
TRACEABLE_DATE = datetime.date(2010, 1, 4)
TIMEZONE = zoneinfo.ZoneInfo("Asia/Taipei")
TODAY = datetime.datetime.now(tz=TIMEZONE).date()
MIN_CYCLE_SECONDS = 7
MAX_CYCLE_SECONDS = 14


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
    handlers=[
        logging.StreamHandler(sys.stdout),
        logging.FileHandler("run_trading.log", encoding="utf-8"),
    ],
)

logger = logging.getLogger(__name__)


def next_month(_date: datetime.date) -> datetime.date:
    if _date.month < 12:
        return datetime.date(_date.year, _date.month + 1, 1)
    return datetime.date(_date.year + 1, 1, 1)


def month_end(_date: datetime.date) -> datetime.date:
    return next_month(_date) - datetime.timedelta(days=1)


def throttle(elapsed: float) -> None:
    cycle_seconds = random.randint(MIN_CYCLE_SECONDS, MAX_CYCLE_SECONDS)
    remaining = cycle_seconds - elapsed
    if remaining > 0:
        time.sleep(remaining)


def plan_months(
    row: CrawlPlanRow, listed_codes: set[str], today: datetime.date
) -> tuple[datetime.date, datetime.date] | None:
    """Return the first month and the end date to fetch, or None to skip.

    - A delisted security is done once fetched_through reaches its delisting date.
    - A security that is neither on TWSE's current list nor on the delisted
      list (e.g. a delisted ETF) is skipped, or it would be fetched forever.
    - The start is the later of fetched_through and the last saved bar, so
      bars written by an older collector version aren't fetched again. With
      neither, it is the listing date, and never before TWSE's first date.
      The start month is always fetched again, so a run made before the
      close on a month's last day doesn't lose that day.
    - The end is the delisting date, or today.
    """
    security_code = row["security_code"]
    delisting_date = row["delisting_date"]
    fetched_through = row["fetched_through"]

    if delisting_date is not None:
        if fetched_through is not None and fetched_through >= delisting_date:
            return None
    elif security_code not in listed_codes:
        logger.warning(
            f"Skipping {security_code}: not on TWSE's listed or delisted list."
        )
        return None

    progress = [d for d in (fetched_through, row["last_trade_date"]) if d is not None]
    start = max(progress) if progress else (row["listing_date"] or TRACEABLE_DATE)
    start = max(start, TRACEABLE_DATE)
    end = min(delisting_date or today, today)

    if start > end:
        return None
    return start.replace(day=1), end


def main():
    logger.info("Initializing trading pipeline...")
    crawler = SecurityCrawler()
    delisted_crawler = DelistedCrawler()
    postgres = PostgresHandler(url=POSTGRES_URL)

    # Sync TWSE's listed securities, then its delisted companies.
    try:
        securities = crawler.fetch_securities()
    except FetchSecuritiesError as e:
        logger.error(f"Failed to fetch the securities list.\n\n{e}\n")
        postgres.close()
        sys.exit(1)
    postgres.upload_securities(securities)
    listed_codes = {security["security_code"] for security in securities}

    try:
        delisted = delisted_crawler.fetch_delisted()
    except FetchDelistedError as e:
        logger.error(f"Failed to fetch the delisted list.\n\n{e}\n")
        postgres.close()
        sys.exit(1)
    postgres.sync_delisted(delisted)

    plan = []
    for row in postgres.fetch_crawl_plan():
        months = plan_months(row, listed_codes, TODAY)
        if months is not None:
            plan.append((row["security_code"], *months))

    plan_count = len(plan)
    logger.info(f"{plan_count} securities to fetch.")
    for idx, (security_code, fetch_date, end_date) in enumerate(plan, 1):
        logger.info(f"[{idx}/{plan_count}] Processing {security_code}")

        while fetch_date <= end_date:
            fetch_date_str = fetch_date.strftime("%Y-%m")
            t0 = time.time()

            try:
                daily_bars = crawler.fetch_daily_bars(security_code, fetch_date)
                if daily_bars:
                    inserted_count = postgres.upload_daily_bars(daily_bars)
                    logger.info(
                        f"Uploaded {inserted_count} daily bars for {security_code} in {fetch_date_str}."
                    )
                else:
                    # A month with no trades (e.g. a trading suspension, or the
                    # months before a delisting) is not the end of the series.
                    logger.warning(
                        f"No data returned for {security_code} in {fetch_date_str}, moving on to the next month."
                    )
                postgres.set_fetched_through(
                    security_code, min(month_end(fetch_date), TODAY)
                )
            except FetchDailyBarsError as e:
                logger.error(
                    f"Failed to fetch daily bars for {security_code} in {fetch_date_str}.\n\n{e}\n"
                )
                logger.info("Aborting pipeline...")
                postgres.close()
                sys.exit(1)
            except PostgresConnectionError as e:
                logger.error(
                    f"Postgres connection error while processing {security_code} in {fetch_date_str}.\n\n{e}\n"
                )
                logger.info("Aborting pipeline...")
                postgres.close()
                sys.exit(1)

            fetch_date = next_month(fetch_date)
            throttle(elapsed=time.time() - t0)

    postgres.close()
    logger.info("Pipeline execution completed successfully.")


if __name__ == "__main__":
    main()
