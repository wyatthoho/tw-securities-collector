import datetime
import functools
import logging
import time
from collections.abc import Callable
from typing import TypedDict

import requests

# "reducation" is TWSE's own spelling in this endpoint's path.
URL_FETCH_CAPITAL_REDUCTION = "https://www.twse.com.tw/rwd/zh/reducation/TWTAUU"
USER_AGENT = "Mozilla/5.0 (Linux; Android 6.0; Nexus 5 Build/MRA58N) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/89.0.4389.114 Mobile Safari/537.36"
HEADERS_CAPITAL_REDUCTION = {
    "user-agent": USER_AGENT,
    "Accept": "application/json, text/javascript, */*; q=0.01",
    "Accept-Language": "zh-TW,zh;q=0.9,en-US;q=0.8,en;q=0.7",
}
REQUEST_TIMEOUT_SECONDS = 30

# Capital reductions (普通股減資): cash returned (退還股款) or losses offset (彌補虧損).
COLUMN_MAPPING_CAPITAL_REDUCTION = {
    "股票代號": "security_code",
    "恢復買賣日期": "event_date",
    "停止買賣前收盤價格": "prior_closing_price",
    "恢復買賣參考價": "reference_price",
    "減資原因": "reason",
}
STAT_NO_DATA = "很抱歉，沒有符合條件的資料!"

MAX_ATTEMPTS = 5
BACKOFF_SECONDS = 360

logger = logging.getLogger(__name__)


def with_retry[T](func: Callable[..., T]) -> Callable[..., T]:
    @functools.wraps(func)
    def wrapper(self: "CapitalReductionCrawler", *args, **kwargs) -> T:
        last_error: Exception | None = None

        for attempt in range(1, MAX_ATTEMPTS + 1):
            try:
                return func(self, *args, **kwargs)
            except CapitalReductionResponseError as e:
                last_error = e
                logger.warning(f"Got invalid capital reduction response: {e}")
            except CapitalReductionHTTPError as e:
                last_error = e
                logger.warning(f"Fetch capital reduction events failed: {e}")

            if attempt == MAX_ATTEMPTS:
                break

            logger.info(f"Sleeping for {BACKOFF_SECONDS} seconds...")
            time.sleep(BACKOFF_SECONDS)
            logger.info(f"Retrying (attempt {attempt}/{MAX_ATTEMPTS})...")

        raise FetchCapitalReductionEventsError(f"{last_error}") from last_error

    return wrapper


class CapitalReductionHTTPError(Exception):
    """Raised when a HTTP error occurs while fetching capital reduction events."""


class CapitalReductionResponseError(Exception):
    """Raised when the response content fails schema/data validation."""


class FetchCapitalReductionEventsError(Exception):
    """Raised when fetching capital reduction events fails after exhausting all retry attempts."""


class CapitalReductionEvent(TypedDict):
    security_code: str
    event_date: datetime.date
    prior_closing_price: float
    reference_price: float
    reason: str


class CapitalReductionCrawler:
    def __init__(self):
        logger.info("Initialized CapitalReductionCrawler.")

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
                URL_FETCH_CAPITAL_REDUCTION,
                params=payload,
                headers=HEADERS_CAPITAL_REDUCTION,
                timeout=REQUEST_TIMEOUT_SECONDS,
            )
            response.raise_for_status()
        except requests.exceptions.RequestException as e:
            raise CapitalReductionHTTPError(f"{type(e).__name__}: {e}") from e
        return response

    @staticmethod
    def _roc_date_to_date(roc_date: str) -> datetime.date:
        """Convert a ROC date such as '115/12/14' to a date."""
        try:
            year, month, day = map(int, roc_date.split("/"))
            return datetime.date(year + 1911, month, day)
        except ValueError as e:
            raise CapitalReductionResponseError(
                f"Unexpected date format: {roc_date!r}."
            ) from e

    @staticmethod
    def _parse_price(value: str) -> float:
        try:
            return float(value.replace(",", ""))
        except ValueError as e:
            raise CapitalReductionResponseError(f"Unexpected price: {value!r}.") from e

    @staticmethod
    def _examine_response_content(content: dict) -> None:
        """Validate that the response contains the fields required to assemble events."""
        if content.get("stat") != "OK":
            raise CapitalReductionResponseError(
                f"Response stat is not OK: {content.get('stat')!r}."
            )

        fields = content.get("fields")
        if not fields:
            raise CapitalReductionResponseError("No fields response.")

        missing_fields = COLUMN_MAPPING_CAPITAL_REDUCTION.keys() - set(fields)
        if missing_fields:
            raise CapitalReductionResponseError(f"Missing required fields: {missing_fields}.")

        data = content.get("data")
        if data is None:
            raise CapitalReductionResponseError("No data response.")

        for row in data:
            if len(row) != len(fields):
                raise CapitalReductionResponseError(f"Row length mismatches fields: {row}.")
            if any(ele is None for ele in row):
                raise CapitalReductionResponseError(f"Data containing NULL: {row}.")

    def _assemble_capital_reduction_events(
        self,
        content: dict,
        start_date: datetime.date,
        end_date: datetime.date,
    ) -> list[CapitalReductionEvent]:
        """Parse the raw response content into a list of CapitalReductionEvent."""
        fields = content["fields"]
        events = []
        for elements in content["data"]:
            raw = {
                COLUMN_MAPPING_CAPITAL_REDUCTION[column_twse]: element
                for column_twse, element in zip(fields, elements)
                if column_twse in COLUMN_MAPPING_CAPITAL_REDUCTION
            }

            event_date = self._roc_date_to_date(raw["event_date"])
            if not start_date <= event_date <= end_date:
                raise CapitalReductionResponseError(
                    f"Out of target date range: {event_date}."
                )

            event: CapitalReductionEvent = {
                "security_code": raw["security_code"].strip(),
                "event_date": event_date,
                "prior_closing_price": self._parse_price(raw["prior_closing_price"]),
                "reference_price": self._parse_price(raw["reference_price"]),
                "reason": raw["reason"].strip(),
            }
            events.append(event)
        return events

    @with_retry
    def fetch_capital_reduction_events(
        self, start_date: datetime.date, end_date: datetime.date
    ) -> list[CapitalReductionEvent]:
        """Fetch capital reduction events between the given dates (inclusive).

        Example request URL:
        https://www.twse.com.tw/rwd/zh/reducation/TWTAUU?startDate=20221001&endDate=20221031&response=json

        {"stat": "很抱歉，沒有符合條件的資料!"} means no events in the range and returns
        an empty list. Queries starting before 2011-01-01 are rejected.
        """
        response = self._send_request(start_date, end_date)

        try:
            content: dict = response.json()
        except ValueError as e:
            raise CapitalReductionResponseError(
                f"Invalid JSON response: {e}\nBody: {response.text!r}"
            ) from e

        if content.get("stat") == STAT_NO_DATA:
            return []

        self._examine_response_content(content)
        return self._assemble_capital_reduction_events(content, start_date, end_date)
