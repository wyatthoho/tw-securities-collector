import datetime
import functools
import logging
import re
import time
from collections.abc import Callable
from typing import TypedDict

import requests

URL_FETCH_EX_RIGHTS = "https://www.twse.com.tw/rwd/zh/exRight/TWT49U"
USER_AGENT = "Mozilla/5.0 (Linux; Android 6.0; Nexus 5 Build/MRA58N) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/89.0.4389.114 Mobile Safari/537.36"
HEADERS_EX_RIGHTS = {
    "user-agent": USER_AGENT,
    "Accept": "application/json, text/javascript, */*; q=0.01",
    "Accept-Language": "zh-TW,zh;q=0.9,en-US;q=0.8,en;q=0.7",
}
REQUEST_TIMEOUT_SECONDS = 30

COLUMN_MAPPING_EX_RIGHTS = {
    "股票代號": "security_code",
    "資料日期": "event_date",
    "除權息前收盤價": "prior_closing_price",
    "除權息參考價": "reference_price",
}
STAT_NO_DATA = "很抱歉，沒有符合條件的資料!"
ROC_DATE_PATTERN = re.compile(r"^(\d+)年(\d+)月(\d+)日$")

MAX_ATTEMPTS = 5
BACKOFF_SECONDS = 360

logger = logging.getLogger(__name__)


def with_retry[T](func: Callable[..., T]) -> Callable[..., T]:
    @functools.wraps(func)
    def wrapper(self: "ExRightsCrawler", *args, **kwargs) -> T:
        last_error: Exception | None = None

        for attempt in range(1, MAX_ATTEMPTS + 1):
            try:
                return func(self, *args, **kwargs)
            except ExRightsResponseError as e:
                last_error = e
                logger.warning(f"Got invalid ex-rights response: {e}")
            except ExRightsHTTPError as e:
                last_error = e
                logger.warning(f"Fetch ex-rights events failed: {e}")

            if attempt == MAX_ATTEMPTS:
                break

            logger.info(f"Sleeping for {BACKOFF_SECONDS} seconds...")
            time.sleep(BACKOFF_SECONDS)
            logger.info(f"Retrying (attempt {attempt}/{MAX_ATTEMPTS})...")

        raise FetchExRightsEventsError(f"{last_error}") from last_error

    return wrapper


class ExRightsHTTPError(Exception):
    """Raised when a HTTP error occurs while fetching ex-rights events."""


class ExRightsResponseError(Exception):
    """Raised when the response content fails schema/data validation."""


class FetchExRightsEventsError(Exception):
    """Raised when fetching ex-rights events fails after exhausting all retry attempts."""


class ExRightsEvent(TypedDict):
    security_code: str
    event_date: datetime.date
    prior_closing_price: float
    reference_price: float


class ExRightsCrawler:
    def __init__(self):
        logger.info("Initialized ExRightsCrawler.")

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
                URL_FETCH_EX_RIGHTS,
                params=payload,
                headers=HEADERS_EX_RIGHTS,
                timeout=REQUEST_TIMEOUT_SECONDS,
            )
            response.raise_for_status()
        except requests.exceptions.RequestException as e:
            raise ExRightsHTTPError(f"{type(e).__name__}: {e}") from e
        return response

    @staticmethod
    def _roc_date_to_date(roc_date: str) -> datetime.date:
        """Convert a ROC date such as '115年10月19日' to a date."""
        match = ROC_DATE_PATTERN.match(roc_date)
        if not match:
            raise ExRightsResponseError(f"Unexpected date format: {roc_date!r}.")
        year, month, day = map(int, match.groups())
        return datetime.date(year + 1911, month, day)

    @staticmethod
    def _parse_price(value: str) -> float:
        try:
            return float(value.replace(",", ""))
        except ValueError as e:
            raise ExRightsResponseError(f"Unexpected price: {value!r}.") from e

    @staticmethod
    def _examine_response_content(content: dict) -> None:
        """Validate that the response contains the fields required to assemble events."""
        if content.get("stat") != "OK":
            raise ExRightsResponseError(f"Response stat is not OK: {content.get('stat')!r}.")

        fields = content.get("fields")
        if not fields:
            raise ExRightsResponseError("No fields response.")

        missing_fields = COLUMN_MAPPING_EX_RIGHTS.keys() - set(fields)
        if missing_fields:
            raise ExRightsResponseError(f"Missing required fields: {missing_fields}.")

        data = content.get("data")
        if data is None:
            raise ExRightsResponseError("No data response.")

        for row in data:
            if len(row) != len(fields):
                raise ExRightsResponseError(f"Row length mismatches fields: {row}.")
            if any(ele is None for ele in row):
                raise ExRightsResponseError(f"Data containing NULL: {row}.")

    def _assemble_ex_rights_events(
        self,
        content: dict,
        start_date: datetime.date,
        end_date: datetime.date,
    ) -> list[ExRightsEvent]:
        """Parse the raw response content into a list of ExRightsEvent."""
        fields = content["fields"]
        events = []
        for elements in content["data"]:
            raw = {
                COLUMN_MAPPING_EX_RIGHTS[column_twse]: element
                for column_twse, element in zip(fields, elements)
                if column_twse in COLUMN_MAPPING_EX_RIGHTS
            }

            event_date = self._roc_date_to_date(raw["event_date"])
            if not start_date <= event_date <= end_date:
                raise ExRightsResponseError(f"Out of target date range: {event_date}.")

            event: ExRightsEvent = {
                "security_code": raw["security_code"].strip(),
                "event_date": event_date,
                "prior_closing_price": self._parse_price(raw["prior_closing_price"]),
                "reference_price": self._parse_price(raw["reference_price"]),
            }
            events.append(event)
        return events

    @with_retry
    def fetch_ex_rights_events(
        self, start_date: datetime.date, end_date: datetime.date
    ) -> list[ExRightsEvent]:
        """Fetch ex-rights/ex-dividend events between the given dates (inclusive).

        Example request URL:
        https://www.twse.com.tw/rwd/zh/exRight/TWT49U?startDate=20251013&endDate=20251017&response=json

        The API returns {"stat": "很抱歉，沒有符合條件的資料!"} when there are no events
        in the range. This is treated as a valid "no data" case, returning an empty list.
        """
        response = self._send_request(start_date, end_date)

        try:
            content: dict = response.json()
        except ValueError as e:
            raise ExRightsResponseError(
                f"Invalid JSON response: {e}\nBody: {response.text!r}"
            ) from e

        if content.get("stat") == STAT_NO_DATA:
            return []

        self._examine_response_content(content)
        return self._assemble_ex_rights_events(content, start_date, end_date)
