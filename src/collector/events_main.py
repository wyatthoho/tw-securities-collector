import datetime
import logging
import os
import sys
import time
import zoneinfo
from collections.abc import Iterator

from dotenv import load_dotenv

from collector.capital_reduction_crawler import (
    CapitalReductionCrawler,
    FetchCapitalReductionEventsError,
)
from collector.etf_split_crawler import EtfSplitCrawler, FetchEtfSplitEventsError
from collector.ex_rights_crawler import ExRightsCrawler, FetchExRightsEventsError
from collector.par_value_change_crawler import (
    FetchParValueChangeEventsError,
    ParValueChangeCrawler,
)
from collector.postgres_handler import PostgresConnectionError, PostgresHandler

load_dotenv()
POSTGRES_URL = os.environ.get("POSTGRES_URL")
TIMEZONE = zoneinfo.ZoneInfo("Asia/Taipei")
TODAY = datetime.datetime.now(tz=TIMEZONE).date()

# TWSE rejects ex-rights queries starting before 2003-05-05 (民國92年5月5日).
# The ETF split and par value change sources accept it too and have no events that early.
EARLIEST_DATE = datetime.date(2003, 5, 5)
# TWSE rejects capital reduction queries starting before 2011-01-01 (民國100年1月1日).
EARLIEST_CAPITAL_REDUCTION_DATE = datetime.date(2011, 1, 1)
# A full-history request takes over a minute, so backfill one year at a time.
CHUNK_DAYS = 365
SECONDS_BETWEEN_CHUNKS = 3

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
    handlers=[
        logging.StreamHandler(sys.stdout),
        logging.FileHandler("run_events.log", encoding="utf-8"),
    ],
)

logger = logging.getLogger(__name__)


def iter_date_ranges(
    start_date: datetime.date, end_date: datetime.date
) -> Iterator[tuple[datetime.date, datetime.date]]:
    chunk_start = start_date
    while chunk_start <= end_date:
        chunk_end = min(chunk_start + datetime.timedelta(days=CHUNK_DAYS - 1), end_date)
        yield chunk_start, chunk_end
        chunk_start = chunk_end + datetime.timedelta(days=1)


def run_ex_rights(crawler: ExRightsCrawler, postgres: PostgresHandler) -> bool:
    """Fetch and store ex-rights events; return False if a fetch failed."""
    # Resume from the latest stored date (inclusive); an empty table means backfill.
    start_date = postgres.get_latest_ex_rights_date() or EARLIEST_DATE
    logger.info(f"Fetching ex-rights events from {start_date} to {TODAY}...")

    for idx, (chunk_start, chunk_end) in enumerate(iter_date_ranges(start_date, TODAY)):
        if idx > 0:
            time.sleep(SECONDS_BETWEEN_CHUNKS)
        try:
            events = crawler.fetch_ex_rights_events(chunk_start, chunk_end)
        except FetchExRightsEventsError as e:
            # Stop here so the next run resumes from the last stored date without a gap.
            logger.error(f"Failed to fetch ex-rights events.\n\n{e}\n")
            return False
        inserted_count = postgres.upload_ex_rights_events(events)
        logger.info(
            f"Uploaded {inserted_count} ex-rights events from {chunk_start} to {chunk_end}."
        )
    return True


def run_etf_split(crawler: EtfSplitCrawler, postgres: PostgresHandler) -> bool:
    """Fetch and store ETF split events; return False if a fetch failed."""
    # Resume from the latest stored date (inclusive); an empty table means backfill.
    start_date = postgres.get_latest_etf_split_date() or EARLIEST_DATE
    logger.info(f"Fetching ETF split events from {start_date} to {TODAY}...")

    for idx, (chunk_start, chunk_end) in enumerate(iter_date_ranges(start_date, TODAY)):
        if idx > 0:
            time.sleep(SECONDS_BETWEEN_CHUNKS)
        try:
            events = crawler.fetch_etf_split_events(chunk_start, chunk_end)
        except FetchEtfSplitEventsError as e:
            # Stop here so the next run resumes from the last stored date without a gap.
            logger.error(f"Failed to fetch ETF split events.\n\n{e}\n")
            return False
        inserted_count = postgres.upload_etf_split_events(events)
        logger.info(
            f"Uploaded {inserted_count} ETF split events from {chunk_start} to {chunk_end}."
        )
    return True


def run_par_value_change(
    crawler: ParValueChangeCrawler, postgres: PostgresHandler
) -> bool:
    """Fetch and store par value change events; return False if a fetch failed."""
    # Resume from the latest stored date (inclusive); an empty table means backfill.
    start_date = postgres.get_latest_par_value_change_date() or EARLIEST_DATE
    logger.info(f"Fetching par value change events from {start_date} to {TODAY}...")

    for idx, (chunk_start, chunk_end) in enumerate(iter_date_ranges(start_date, TODAY)):
        if idx > 0:
            time.sleep(SECONDS_BETWEEN_CHUNKS)
        try:
            events = crawler.fetch_par_value_change_events(chunk_start, chunk_end)
        except FetchParValueChangeEventsError as e:
            # Stop here so the next run resumes from the last stored date without a gap.
            logger.error(f"Failed to fetch par value change events.\n\n{e}\n")
            return False
        inserted_count = postgres.upload_par_value_change_events(events)
        logger.info(
            f"Uploaded {inserted_count} par value change events "
            f"from {chunk_start} to {chunk_end}."
        )
    return True


def run_capital_reduction(
    crawler: CapitalReductionCrawler, postgres: PostgresHandler
) -> bool:
    """Fetch and store capital reduction events; return False if a fetch failed."""
    # Resume from the latest stored date (inclusive); an empty table means backfill.
    start_date = (
        postgres.get_latest_capital_reduction_date() or EARLIEST_CAPITAL_REDUCTION_DATE
    )
    logger.info(f"Fetching capital reduction events from {start_date} to {TODAY}...")

    for idx, (chunk_start, chunk_end) in enumerate(iter_date_ranges(start_date, TODAY)):
        if idx > 0:
            time.sleep(SECONDS_BETWEEN_CHUNKS)
        try:
            events = crawler.fetch_capital_reduction_events(chunk_start, chunk_end)
        except FetchCapitalReductionEventsError as e:
            # Stop here so the next run resumes from the last stored date without a gap.
            logger.error(f"Failed to fetch capital reduction events.\n\n{e}\n")
            return False
        inserted_count = postgres.upload_capital_reduction_events(events)
        logger.info(
            f"Uploaded {inserted_count} capital reduction events "
            f"from {chunk_start} to {chunk_end}."
        )
    return True


def main():
    logger.info("Initializing events pipeline...")
    ex_rights_crawler = ExRightsCrawler()
    etf_split_crawler = EtfSplitCrawler()
    par_value_change_crawler = ParValueChangeCrawler()
    capital_reduction_crawler = CapitalReductionCrawler()
    postgres = PostgresHandler(url=POSTGRES_URL)

    try:
        # Run all even if one fails, so one source's outage doesn't block the others.
        ex_rights_ok = run_ex_rights(ex_rights_crawler, postgres)
        etf_split_ok = run_etf_split(etf_split_crawler, postgres)
        par_value_change_ok = run_par_value_change(par_value_change_crawler, postgres)
        capital_reduction_ok = run_capital_reduction(capital_reduction_crawler, postgres)
    except PostgresConnectionError as e:
        logger.error(f"Postgres connection error.\n\n{e}\n")
        postgres.close()
        sys.exit(1)

    postgres.close()
    all_ok = ex_rights_ok and etf_split_ok and par_value_change_ok and capital_reduction_ok
    if not all_ok:
        logger.error("Pipeline finished with fetch failures.")
        sys.exit(1)
    logger.info("Pipeline execution completed successfully.")


if __name__ == "__main__":
    main()
