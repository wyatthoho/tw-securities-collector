import datetime
import functools
import logging
import time
from collections.abc import Callable
from typing import TypedDict

import requests

URL_FETCH_ETF_SPLIT = "https://www.twse.com.tw/rwd/zh/split/TWTCAU"
USER_AGENT = "Mozilla/5.0 (Linux; Android 6.0; Nexus 5 Build/MRA58N) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/89.0.4389.114 Mobile Safari/537.36"
HEADERS_ETF_SPLIT = {
    "user-agent": USER_AGENT,
    "Accept": "application/json, text/javascript, */*; q=0.01",
    "Accept-Language": "zh-TW,zh;q=0.9,en-US;q=0.8,en;q=0.7",
}
REQUEST_TIMEOUT_SECONDS = 30

# ETF splits / reverse splits (分割/反分割).
COLUMN_MAPPING_ETF_SPLIT = {
    "ETF代號": "security_code",
    "恢復買賣日期": "event_date",
    "停止買賣前收盤價格": "prior_closing_price",
    "恢復買賣參考價": "reference_price",
}
STAT_NO_DATA = "很抱歉，沒有符合條件的資料!"

MAX_ATTEMPTS = 5
BACKOFF_SECONDS = 360

logger = logging.getLogger(__name__)


def with_retry[T](func: Callable[..., T]) -> Callable[..., T]:
    @functools.wraps(func)
    def wrapper(self: "EtfSplitCrawler", *args, **kwargs) -> T:
        last_error: Exception | None = None

        for attempt in range(1, MAX_ATTEMPTS + 1):
            try:
                return func(self, *args, **kwargs)
            except EtfSplitResponseError as e:
                last_error = e
                logger.warning(f"Got invalid ETF split response: {e}")
            except EtfSplitHTTPError as e:
                last_error = e
                logger.warning(f"Fetch ETF split events failed: {e}")

            if attempt == MAX_ATTEMPTS:
                break

            logger.info(f"Sleeping for {BACKOFF_SECONDS} seconds...")
            time.sleep(BACKOFF_SECONDS)
            logger.info(f"Retrying (attempt {attempt}/{MAX_ATTEMPTS})...")

        raise FetchEtfSplitEventsError(f"{last_error}") from last_error

    return wrapper


class EtfSplitHTTPError(Exception):
    """Raised when a HTTP error occurs while fetching ETF split events."""


class EtfSplitResponseError(Exception):
    """Raised when the response content fails schema/data validation."""


class FetchEtfSplitEventsError(Exception):
    """Raised when fetching ETF split events fails after exhausting all retry attempts."""


class EtfSplitEvent(TypedDict):
    security_code: str
    event_date: datetime.date
    prior_closing_price: float
    reference_price: float


class EtfSplitCrawler:
    def __init__(self):
        logger.info("Initialized EtfSplitCrawler.")

    @staticmethod
    def _send_request(
        start_date: datetime.date, end_date: datetime.date
    ) -> requests.Response:
        payload = {
            "startDate": start_date.strftime("%Y%m%d"),
            "endDate": end_date.strftime("%Y%m%d"),
            "response": "json",
        }
        try:
            response = requests.get(
                URL_FETCH_ETF_SPLIT,
                params=payload,
                headers=HEADERS_ETF_SPLIT,
                timeout=REQUEST_TIMEOUT_SECONDS,
            )
            response.raise_for_status()
        except requests.exceptions.RequestException as e:
            raise EtfSplitHTTPError(f"{type(e).__name__}: {e}") from e
        return response

    @staticmethod
    def _roc_date_to_date(roc_date: str) -> datetime.date:
        """Convert a ROC date such as '115/07/07' to a date."""
        try:
            year, month, day = map(int, roc_date.split("/"))
            return datetime.date(year + 1911, month, day)
        except ValueError as e:
            raise EtfSplitResponseError(f"Unexpected date format: {roc_date!r}.") from e

    @staticmethod
    def _parse_price(value: str) -> float:
        try:
            return float(value.replace(",", ""))
        except ValueError as e:
            raise EtfSplitResponseError(f"Unexpected price: {value!r}.") from e

    @staticmethod
    def _examine_response_content(content: dict) -> None:
        """Validate that the response contains the fields required to assemble events."""
        if content.get("stat") != "OK":
            raise EtfSplitResponseError(f"Response stat is not OK: {content.get('stat')!r}.")

        fields = content.get("fields")
        if not fields:
            raise EtfSplitResponseError("No fields response.")

        missing_fields = COLUMN_MAPPING_ETF_SPLIT.keys() - set(fields)
        if missing_fields:
            raise EtfSplitResponseError(f"Missing required fields: {missing_fields}.")

        data = content.get("data")
        if data is None:
            raise EtfSplitResponseError("No data response.")

        for row in data:
            if len(row) != len(fields):
                raise EtfSplitResponseError(f"Row length mismatches fields: {row}.")
            if any(ele is None for ele in row):
                raise EtfSplitResponseError(f"Data containing NULL: {row}.")

    def _assemble_etf_split_events(
        self,
        content: dict,
        start_date: datetime.date,
        end_date: datetime.date,
    ) -> list[EtfSplitEvent]:
        """Parse the raw response content into a list of EtfSplitEvent."""
        fields = content["fields"]
        events = []
        for elements in content["data"]:
            raw = {
                COLUMN_MAPPING_ETF_SPLIT[column_twse]: element
                for column_twse, element in zip(fields, elements)
                if column_twse in COLUMN_MAPPING_ETF_SPLIT
            }

            event_date = self._roc_date_to_date(raw["event_date"])
            if not start_date <= event_date <= end_date:
                raise EtfSplitResponseError(f"Out of target date range: {event_date}.")

            event: EtfSplitEvent = {
                "security_code": raw["security_code"].strip(),
                "event_date": event_date,
                "prior_closing_price": self._parse_price(raw["prior_closing_price"]),
                "reference_price": self._parse_price(raw["reference_price"]),
            }
            events.append(event)
        return events

    @with_retry
    def fetch_etf_split_events(
        self, start_date: datetime.date, end_date: datetime.date
    ) -> list[EtfSplitEvent]:
        """Fetch ETF split/reverse split events between the given dates (inclusive).

        Example request URL:
        https://www.twse.com.tw/rwd/zh/split/TWTCAU?startDate=20250601&endDate=20250630&response=json

        The API returns {"stat": "OK", "data": []} when there are no events in the
        range; {"stat": "很抱歉，沒有符合條件的資料!"} is treated the same way.
        """
        response = self._send_request(start_date, end_date)

        try:
            content: dict = response.json()
        except ValueError as e:
            raise EtfSplitResponseError(
                f"Invalid JSON response: {e}\nBody: {response.text!r}"
            ) from e

        if content.get("stat") == STAT_NO_DATA:
            return []

        self._examine_response_content(content)
        return self._assemble_etf_split_events(content, start_date, end_date)
