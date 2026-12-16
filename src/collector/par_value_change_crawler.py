import datetime
import functools
import logging
import time
from collections.abc import Callable
from typing import TypedDict

import requests

URL_FETCH_PAR_VALUE_CHANGE = "https://www.twse.com.tw/rwd/zh/change/TWTB8U"
USER_AGENT = "Mozilla/5.0 (Linux; Android 6.0; Nexus 5 Build/MRA58N) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/89.0.4389.114 Mobile Safari/537.36"
HEADERS_PAR_VALUE_CHANGE = {
    "user-agent": USER_AGENT,
    "Accept": "application/json, text/javascript, */*; q=0.01",
    "Accept-Language": "zh-TW,zh;q=0.9,en-US;q=0.8,en;q=0.7",
}
REQUEST_TIMEOUT_SECONDS = 30

# Stock par value changes (變更面額), the way stocks split in Taiwan.
COLUMN_MAPPING_PAR_VALUE_CHANGE = {
    "股票代號": "security_code",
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
    def wrapper(self: "ParValueChangeCrawler", *args, **kwargs) -> T:
        last_error: Exception | None = None

        for attempt in range(1, MAX_ATTEMPTS + 1):
            try:
                return func(self, *args, **kwargs)
            except ParValueChangeResponseError as e:
                last_error = e
                logger.warning(f"Got invalid par value change response: {e}")
            except ParValueChangeHTTPError as e:
                last_error = e
                logger.warning(f"Fetch par value change events failed: {e}")

            if attempt == MAX_ATTEMPTS:
                break

            logger.info(f"Sleeping for {BACKOFF_SECONDS} seconds...")
            time.sleep(BACKOFF_SECONDS)
            logger.info(f"Retrying (attempt {attempt}/{MAX_ATTEMPTS})...")

        raise FetchParValueChangeEventsError(f"{last_error}") from last_error

    return wrapper


class ParValueChangeHTTPError(Exception):
    """Raised when a HTTP error occurs while fetching par value change events."""


class ParValueChangeResponseError(Exception):
    """Raised when the response content fails schema/data validation."""


class FetchParValueChangeEventsError(Exception):
    """Raised when fetching par value change events fails after exhausting all retry attempts."""


class ParValueChangeEvent(TypedDict):
    security_code: str
    event_date: datetime.date
    prior_closing_price: float
    reference_price: float


class ParValueChangeCrawler:
    def __init__(self):
        logger.info("Initialized ParValueChangeCrawler.")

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
                URL_FETCH_PAR_VALUE_CHANGE,
                params=payload,
                headers=HEADERS_PAR_VALUE_CHANGE,
                timeout=REQUEST_TIMEOUT_SECONDS,
            )
            response.raise_for_status()
        except requests.exceptions.RequestException as e:
            raise ParValueChangeHTTPError(f"{type(e).__name__}: {e}") from e
        return response

    @staticmethod
    def _roc_date_to_date(roc_date: str) -> datetime.date:
        """Convert a ROC date such as '114/06/30' to a date."""
        try:
            year, month, day = map(int, roc_date.split("/"))
            return datetime.date(year + 1911, month, day)
        except ValueError as e:
            raise ParValueChangeResponseError(
                f"Unexpected date format: {roc_date!r}."
            ) from e

    @staticmethod
    def _parse_price(value: str) -> float:
        try:
            return float(value.replace(",", ""))
        except ValueError as e:
            raise ParValueChangeResponseError(f"Unexpected price: {value!r}.") from e

    @staticmethod
    def _examine_response_content(content: dict) -> None:
        """Validate that the response contains the fields required to assemble events."""
        if content.get("stat") != "OK":
            raise ParValueChangeResponseError(
                f"Response stat is not OK: {content.get('stat')!r}."
            )

        fields = content.get("fields")
        if not fields:
            raise ParValueChangeResponseError("No fields response.")

        missing_fields = COLUMN_MAPPING_PAR_VALUE_CHANGE.keys() - set(fields)
        if missing_fields:
            raise ParValueChangeResponseError(f"Missing required fields: {missing_fields}.")

        data = content.get("data")
        if data is None:
            raise ParValueChangeResponseError("No data response.")

        for row in data:
            if len(row) != len(fields):
                raise ParValueChangeResponseError(f"Row length mismatches fields: {row}.")
            if any(ele is None for ele in row):
                raise ParValueChangeResponseError(f"Data containing NULL: {row}.")

    def _assemble_par_value_change_events(
        self,
        content: dict,
        start_date: datetime.date,
        end_date: datetime.date,
    ) -> list[ParValueChangeEvent]:
        """Parse the raw response content into a list of ParValueChangeEvent."""
        fields = content["fields"]
        events = []
        for elements in content["data"]:
            raw = {
                COLUMN_MAPPING_PAR_VALUE_CHANGE[column_twse]: element
                for column_twse, element in zip(fields, elements)
                if column_twse in COLUMN_MAPPING_PAR_VALUE_CHANGE
            }

            event_date = self._roc_date_to_date(raw["event_date"])
            if not start_date <= event_date <= end_date:
                raise ParValueChangeResponseError(
                    f"Out of target date range: {event_date}."
                )

            event: ParValueChangeEvent = {
                "security_code": raw["security_code"].strip(),
                "event_date": event_date,
                "prior_closing_price": self._parse_price(raw["prior_closing_price"]),
                "reference_price": self._parse_price(raw["reference_price"]),
            }
            events.append(event)
        return events

    @with_retry
    def fetch_par_value_change_events(
        self, start_date: datetime.date, end_date: datetime.date
    ) -> list[ParValueChangeEvent]:
        """Fetch par value change events between the given dates (inclusive).

        Example request URL:
        https://www.twse.com.tw/rwd/zh/change/TWTB8U?startDate=20250601&endDate=20250630&response=json

        The API returns {"stat": "OK", "data": []} when there are no events in the
        range; {"stat": "很抱歉，沒有符合條件的資料!"} is treated the same way.
        """
        response = self._send_request(start_date, end_date)

        try:
            content: dict = response.json()
        except ValueError as e:
            raise ParValueChangeResponseError(
                f"Invalid JSON response: {e}\nBody: {response.text!r}"
            ) from e

        if content.get("stat") == STAT_NO_DATA:
            return []

        self._examine_response_content(content)
        return self._assemble_par_value_change_events(content, start_date, end_date)
