import datetime
import functools
import logging
import time
from collections.abc import Callable
from typing import TypedDict

import requests

URL_FETCH_ETF_SPLIT = "https://www.twse.com.tw/rwd/zh/split/TWTCAU"
URL_FETCH_PAR_VALUE_CHANGE = "https://www.twse.com.tw/rwd/zh/change/TWTB8U"
USER_AGENT = "Mozilla/5.0 (Linux; Android 6.0; Nexus 5 Build/MRA58N) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/89.0.4389.114 Mobile Safari/537.36"
HEADERS_SPLIT = {
    "user-agent": USER_AGENT,
    "Accept": "application/json, text/javascript, */*; q=0.01",
    "Accept-Language": "zh-TW,zh;q=0.9,en-US;q=0.8,en;q=0.7",
}
REQUEST_TIMEOUT_SECONDS = 30
SECONDS_BETWEEN_REQUESTS = 3

# ETF splits / reverse splits (分割/反分割).
COLUMN_MAPPING_ETF_SPLIT = {
    "ETF代號": "security_code",
    "恢復買賣日期": "event_date",
    "停止買賣前收盤價格": "prior_closing_price",
    "恢復買賣參考價": "reference_price",
}
# Stock par value changes (變更面額), the way stocks split in Taiwan.
COLUMN_MAPPING_PAR_VALUE_CHANGE = {
    "股票代號": "security_code",
    "恢復買賣日期": "event_date",
    "停止買賣前收盤價格": "prior_closing_price",
    "恢復買賣參考價": "reference_price",
}
SOURCES_SPLIT = [
    (URL_FETCH_ETF_SPLIT, COLUMN_MAPPING_ETF_SPLIT),
    (URL_FETCH_PAR_VALUE_CHANGE, COLUMN_MAPPING_PAR_VALUE_CHANGE),
]
STAT_NO_DATA = "很抱歉，沒有符合條件的資料!"

MAX_ATTEMPTS = 5
BACKOFF_SECONDS = 360

logger = logging.getLogger(__name__)


def with_retry[T](func: Callable[..., T]) -> Callable[..., T]:
    @functools.wraps(func)
    def wrapper(self: "SplitCrawler", *args, **kwargs) -> T:
        last_error: Exception | None = None

        for attempt in range(1, MAX_ATTEMPTS + 1):
            try:
                return func(self, *args, **kwargs)
            except SplitResponseError as e:
                last_error = e
                logger.warning(f"Got invalid split response: {e}")
            except SplitHTTPError as e:
                last_error = e
                logger.warning(f"Fetch split events failed: {e}")

            if attempt == MAX_ATTEMPTS:
                break

            logger.info(f"Sleeping for {BACKOFF_SECONDS} seconds...")
            time.sleep(BACKOFF_SECONDS)
            logger.info(f"Retrying (attempt {attempt}/{MAX_ATTEMPTS})...")

        raise FetchSplitEventsError(f"{last_error}") from last_error

    return wrapper


class SplitHTTPError(Exception):
    """Raised when a HTTP error occurs while fetching split events."""


class SplitResponseError(Exception):
    """Raised when the response content fails schema/data validation."""


class FetchSplitEventsError(Exception):
    """Raised when fetching split events fails after exhausting all retry attempts."""


class SplitEvent(TypedDict):
    security_code: str
    event_date: datetime.date
    prior_closing_price: float
    reference_price: float


class SplitCrawler:
    def __init__(self):
        logger.info("Initialized SplitCrawler.")

    @staticmethod
    def _send_request(
        url: str, start_date: datetime.date, end_date: datetime.date
    ) -> requests.Response:
        payload = {
            "startDate": start_date.strftime("%Y%m%d"),
            "endDate": end_date.strftime("%Y%m%d"),
            "response": "json",
        }
        try:
            response = requests.get(
                url,
                params=payload,
                headers=HEADERS_SPLIT,
                timeout=REQUEST_TIMEOUT_SECONDS,
            )
            response.raise_for_status()
        except requests.exceptions.RequestException as e:
            raise SplitHTTPError(f"{type(e).__name__}: {e}") from e
        return response

    @staticmethod
    def _roc_date_to_date(roc_date: str) -> datetime.date:
        """Convert a ROC date such as '115/07/07' to a date."""
        try:
            year, month, day = map(int, roc_date.split("/"))
            return datetime.date(year + 1911, month, day)
        except ValueError as e:
            raise SplitResponseError(f"Unexpected date format: {roc_date!r}.") from e

    @staticmethod
    def _parse_price(value: str) -> float:
        try:
            return float(value.replace(",", ""))
        except ValueError as e:
            raise SplitResponseError(f"Unexpected price: {value!r}.") from e

    @staticmethod
    def _examine_response_content(content: dict, column_mapping: dict[str, str]) -> None:
        """Validate that the response contains the fields required to assemble events."""
        if content.get("stat") != "OK":
            raise SplitResponseError(f"Response stat is not OK: {content.get('stat')!r}.")

        fields = content.get("fields")
        if not fields:
            raise SplitResponseError("No fields response.")

        missing_fields = column_mapping.keys() - set(fields)
        if missing_fields:
            raise SplitResponseError(f"Missing required fields: {missing_fields}.")

        data = content.get("data")
        if data is None:
            raise SplitResponseError("No data response.")

        for row in data:
            if len(row) != len(fields):
                raise SplitResponseError(f"Row length mismatches fields: {row}.")
            if any(ele is None for ele in row):
                raise SplitResponseError(f"Data containing NULL: {row}.")

    def _assemble_split_events(
        self,
        content: dict,
        column_mapping: dict[str, str],
        start_date: datetime.date,
        end_date: datetime.date,
    ) -> list[SplitEvent]:
        """Parse the raw response content into a list of SplitEvent."""
        fields = content["fields"]
        events = []
        for elements in content["data"]:
            raw = {
                column_mapping[column_twse]: element
                for column_twse, element in zip(fields, elements)
                if column_twse in column_mapping
            }

            event_date = self._roc_date_to_date(raw["event_date"])
            if not start_date <= event_date <= end_date:
                raise SplitResponseError(f"Out of target date range: {event_date}.")

            event: SplitEvent = {
                "security_code": raw["security_code"].strip(),
                "event_date": event_date,
                "prior_closing_price": self._parse_price(raw["prior_closing_price"]),
                "reference_price": self._parse_price(raw["reference_price"]),
            }
            events.append(event)
        return events

    def _fetch_source(
        self,
        url: str,
        column_mapping: dict[str, str],
        start_date: datetime.date,
        end_date: datetime.date,
    ) -> list[SplitEvent]:
        response = self._send_request(url, start_date, end_date)

        try:
            content: dict = response.json()
        except ValueError as e:
            raise SplitResponseError(
                f"Invalid JSON response: {e}\nBody: {response.text!r}"
            ) from e

        if content.get("stat") == STAT_NO_DATA:
            return []

        self._examine_response_content(content, column_mapping)
        return self._assemble_split_events(content, column_mapping, start_date, end_date)

    @with_retry
    def fetch_split_events(
        self, start_date: datetime.date, end_date: datetime.date
    ) -> list[SplitEvent]:
        """Fetch split events between the given dates (inclusive).

        Combines ETF splits/reverse splits and stock par value changes, since both
        rescale the share price by a ratio. Example request URLs:
        https://www.twse.com.tw/rwd/zh/split/TWTCAU?startDate=20250601&endDate=20250630&response=json
        https://www.twse.com.tw/rwd/zh/change/TWTB8U?startDate=20250601&endDate=20250630&response=json

        Both APIs return {"stat": "OK", "data": []} when there are no events in the
        range; {"stat": "很抱歉，沒有符合條件的資料!"} is treated the same way.
        """
        events = []
        for idx, (url, column_mapping) in enumerate(SOURCES_SPLIT):
            if idx > 0:
                time.sleep(SECONDS_BETWEEN_REQUESTS)
            events.extend(self._fetch_source(url, column_mapping, start_date, end_date))
        return events
