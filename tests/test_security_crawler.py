import datetime
import unittest
from unittest.mock import patch

import requests

from collector import security_crawler as crawler


def response(url, status, body=""):
    result = requests.Response()
    result.url = url
    result.status_code = status
    result._content = body.encode()
    result.encoding = "utf-8"
    return result


SECURITIES_HTML = """<table class="h4"><tr>
<td>有價證券代號</td>
<td>有價證券名稱</td>
<td>市場別</td>
<td>有價證券別</td>
<td>公開發行/上市(櫃)/發行日</td>
</tr><tr>
<td>2330</td>
<td>台積電</td>
<td>上市</td>
<td>股票</td>
<td>1994/09/05</td>
</tr></table>"""


class SecurityCrawlerTests(unittest.TestCase):
    def setUp(self):
        self.client = crawler.SecurityCrawler()
        self.date = datetime.date(2024, 1, 1)

    @patch.object(crawler.time, "sleep")
    @patch.object(requests, "get")
    def test_persistent_securities_404_raises_after_all_attempts(self, get, sleep):
        get.return_value = response(crawler.URL_FETCH_SECURITIES, 404, "Not found")
        with self.assertRaises(crawler.FetchSecuritiesError) as error:
            self.client.fetch_securities()
        self.assertIsInstance(error.exception.__cause__, crawler.TWSEHTTPError)
        self.assertIn("404", str(error.exception))
        self.assertEqual(get.call_count, crawler.MAX_ATTEMPTS)
        self.assertEqual(sleep.call_count, crawler.MAX_ATTEMPTS - 1)

    @patch.object(crawler.time, "sleep")
    @patch.object(requests, "get")
    def test_securities_recovers_from_temporary_failures(self, get, sleep):
        get.side_effect = [
            requests.ConnectionError("connection reset"),
            requests.Timeout("timed out"),
            response(crawler.URL_FETCH_SECURITIES, 200, "<html>Maintenance</html>"),
            response(crawler.URL_FETCH_SECURITIES, 200, SECURITIES_HTML),
        ]
        securities = self.client.fetch_securities()
        self.assertEqual([s["security_code"] for s in securities], ["2330"])
        self.assertEqual(sleep.call_count, 3)

    @patch.object(crawler.time, "sleep")
    @patch.object(requests.Session, "get")
    def test_failed_page_visit_retries_before_requesting_bars(self, get, sleep):
        get.side_effect = [
            response(crawler.URL_PAGE, 404),
            response(crawler.URL_PAGE, 200),
            response(
                crawler.URL_FETCH_DAILY_BARS,
                200,
                '{"stat": "很抱歉，沒有符合條件的資料!", "total": 0}',
            ),
        ]
        self.assertEqual(self.client.fetch_daily_bars("0050", self.date), [])
        self.assertEqual(
            [call.kwargs["url"] for call in get.call_args_list],
            [crawler.URL_PAGE, crawler.URL_PAGE, crawler.URL_FETCH_DAILY_BARS],
        )
        sleep.assert_called_once_with(crawler.BACKOFF_SECONDS)

    @patch.object(crawler.time, "sleep")
    @patch.object(requests.Session, "get")
    def test_persistent_page_404_is_not_an_empty_month(self, get, sleep):
        get.return_value = response(crawler.URL_PAGE, 404)
        with self.assertRaises(crawler.FetchDailyBarsError) as error:
            self.client.fetch_daily_bars("0050", self.date)
        self.assertIsInstance(error.exception.__cause__, crawler.VisitPageError)
        self.assertEqual(get.call_count, crawler.MAX_ATTEMPTS)
        self.assertEqual(sleep.call_count, crawler.MAX_ATTEMPTS - 1)

    @patch.object(crawler.time, "sleep")
    @patch.object(requests.Session, "get")
    def test_daily_bars_html_404_is_an_http_error_before_json_parsing(self, get, sleep):
        missing = response(crawler.URL_FETCH_DAILY_BARS, 404, "<html>Not Found</html>")
        get.side_effect = [response(crawler.URL_PAGE, 200), missing] * crawler.MAX_ATTEMPTS
        with patch.object(missing, "json") as decode:
            with self.assertRaises(crawler.FetchDailyBarsError) as error:
                self.client.fetch_daily_bars("1213", self.date)
            decode.assert_not_called()
        self.assertIsInstance(error.exception.__cause__, crawler.TWSEHTTPError)
        self.assertIn("404", str(error.exception))
        self.assertEqual(sleep.call_count, crawler.MAX_ATTEMPTS - 1)
