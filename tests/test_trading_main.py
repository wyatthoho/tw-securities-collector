import unittest
from unittest.mock import patch

from collector import trading_main
from collector.security_crawler import FetchSecuritiesError


class TradingMainTests(unittest.TestCase):
    @patch.object(trading_main, "PostgresHandler")
    @patch.object(trading_main.SecurityCrawler, "fetch_securities")
    def test_securities_failure_is_logged_and_closes_postgres(self, fetch, handler):
        fetch.side_effect = FetchSecuritiesError("HTTPError: 404")
        with self.assertLogs(trading_main.logger, "ERROR") as logs:
            with self.assertRaises(SystemExit) as error:
                trading_main.main()
        self.assertEqual(error.exception.code, 1)
        self.assertIn("HTTPError: 404", logs.output[0])
        handler.return_value.close.assert_called_once_with()
        handler.return_value.upload_securities.assert_not_called()
