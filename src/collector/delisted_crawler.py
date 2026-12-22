import datetime
import functools
import logging
import re
import time
from collections.abc import Callable
from typing import TypedDict

import requests
from bs4 import BeautifulSoup

URL_FETCH_DELISTED = "https://www.twse.com.tw/company/suspendListingCsvAndHtml"
USER_AGENT = "Mozilla/5.0 (Linux; Android 6.0; Nexus 5 Build/MRA58N) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/89.0.4389.114 Mobile Safari/537.36"
HEADERS_DELISTED = {
    "user-agent": USER_AGENT,
    "Accept-Language": "zh-TW,zh;q=0.9,en-US;q=0.8,en;q=0.7",
}
REQUEST_TIMEOUT_SECONDS = 30

# Columns of the 終止上市公司 table, in order.
EXPECTED_COLUMNS = ["終止上市日期", "公司名稱", "上市編號"]
# TWSE serves daily bars from this date on, so earlier delistings are not kept.
EARLIEST_DELISTING_DATE = datetime.date(2010, 1, 4)
# Taiwan Depositary Receipts (TDRs) use codes starting with 91, both 4-digit
# (e.g. 9188 精熙-DR) and 6-digit (e.g. 912398 友佳-DR). The collector only
# tracks stocks and ETFs, so they are left out.
TDR_CODE_PREFIX = "91"
ROC_DATE_PATTERN = re.compile(r"^(\d+)年(\d+)月(\d+)日$")

MAX_ATTEMPTS = 5
BACKOFF_SECONDS = 360

logger = logging.getLogger(__name__)


def with_retry[T](func: Callable[..., T]) -> Callable[..., T]:
    @functools.wraps(func)
    def wrapper(self: "DelistedCrawler", *args, **kwargs) -> T:
        last_error: Exception | None = None

        for attempt in range(1, MAX_ATTEMPTS + 1):
            try:
                return func(self, *args, **kwargs)
            except DelistedResponseError as e:
                last_error = e
                logger.warning(f"Got invalid delisted response: {e}")
            except DelistedHTTPError as e:
                last_error = e
                logger.warning(f"Fetch delisted securities failed: {e}")

            if attempt == MAX_ATTEMPTS:
                break

            logger.info(f"Sleeping for {BACKOFF_SECONDS} seconds...")
            time.sleep(BACKOFF_SECONDS)
            logger.info(f"Retrying (attempt {attempt}/{MAX_ATTEMPTS})...")

        raise FetchDelistedError(f"{last_error}") from last_error

    return wrapper


class DelistedHTTPError(Exception):
    """Raised when a HTTP error occurs while fetching the delisted list."""


class DelistedResponseError(Exception):
    """Raised when the delisted list page doesn't have the expected table."""


class FetchDelistedError(Exception):
    """Raised when fetching the delisted list fails after exhausting all retry attempts."""


class DelistedSecurity(TypedDict):
    security_code: str
    security_name: str
    delisting_date: datetime.date


class DelistedCrawler:
    def __init__(self):
        logger.info("Initialized DelistedCrawler.")

    @staticmethod
    def _send_request() -> requests.Response:
        payload = {"lang": "zh", "type": "html"}
        try:
            response = requests.get(
                URL_FETCH_DELISTED,
                params=payload,
                headers=HEADERS_DELISTED,
                timeout=REQUEST_TIMEOUT_SECONDS,
            )
            response.raise_for_status()
        except requests.exceptions.RequestException as e:
            raise DelistedHTTPError(f"{type(e).__name__}: {e}") from e
        response.encoding = "utf-8"
        return response

    @staticmethod
    def _roc_date_to_date(roc_date: str) -> datetime.date:
        """Convert a ROC date such as '115年11月18日' to a date."""
        match = ROC_DATE_PATTERN.match(roc_date)
        if not match:
            raise DelistedResponseError(f"Unexpected date format: {roc_date!r}")
        year, month, day = map(int, match.groups())
        return datetime.date(year + 1911, month, day)

    def _parse(self, html: str) -> list[DelistedSecurity]:
        soup = BeautifulSoup(html, "html.parser")
        table = soup.find("table")
        if table is None or table.thead is None or table.tbody is None:
            raise DelistedResponseError("No delisted table in the page.")

        header_rows = table.thead.find_all("tr")
        columns = [th.get_text(strip=True) for th in header_rows[-1].find_all("th")]
        if columns != EXPECTED_COLUMNS:
            raise DelistedResponseError(f"Unexpected columns: {columns}")

        delisted: list[DelistedSecurity] = []
        for row in table.tbody.find_all("tr"):
            cells = [td.get_text(strip=True) for td in row.find_all("td")]
            if len(cells) != len(EXPECTED_COLUMNS):
                raise DelistedResponseError(f"Unexpected row: {cells}")

            date_text, name, code = cells
            delisted.append(
                {
                    "security_code": code,
                    "security_name": name,
                    "delisting_date": self._roc_date_to_date(date_text),
                }
            )

        if not delisted:
            raise DelistedResponseError("The delisted table has no rows.")
        return delisted

    @staticmethod
    def _check_is_target(security: DelistedSecurity) -> bool:
        code = security["security_code"]
        return (
            code.isdigit()
            and not code.startswith(TDR_CODE_PREFIX)
            and security["delisting_date"] >= EARLIEST_DELISTING_DATE
        )

    @with_retry
    def fetch_delisted(self) -> list[DelistedSecurity]:
        """Fetch TWSE's list of delisted companies (終止上市公司).

        Page: https://www.twse.com.tw/zh/listed/suspend-listing.html
        Only stocks delisted on or after 2010-01-04 are returned; TDRs are
        left out.
        """
        logger.info("Fetching delisted securities from TWSE...")
        response = self._send_request()
        delisted = self._parse(response.text)
        targets = [security for security in delisted if self._check_is_target(security)]
        logger.info(
            f"Got {len(delisted)} delisted companies, {len(targets)} of them stocks delisted since {EARLIEST_DELISTING_DATE}."
        )
        return targets
