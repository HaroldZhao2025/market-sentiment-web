"""Offline regression checks for SEC identification, access controls and issuer validation."""
import json
import unittest
from types import SimpleNamespace
from unittest.mock import patch

import requests

from market_sentiment import edgar


def response(payload="", status=200):
    raw = payload if isinstance(payload, str) else json.dumps(payload)
    return SimpleNamespace(status_code=status, content=raw.encode())


def submissions(*forms, ticker="ABC-B", cik="0000000123"):
    return {
        "name": "ABC Example Inc.",
        "tickers": [ticker],
        "cik": cik,
        "filings": {"recent": {
            "form": list(forms),
            "filingDate": [f"2026-03-{i+1:02d}" for i in range(len(forms))],
            "accessionNumber": [f"0000000999-26-{i:06d}" for i in range(len(forms))],
            "items": ["2.02,9.01" if f == "8-K" else "" for f in forms],
            "primaryDocDescription": ["" for f in forms],
        }},
    }


TICKERS = {"0": {"ticker": "ABC-B", "cik_str": 123}}
INDEX = """<table><tr><th>Seq</th><th>Description</th><th>Document</th><th>Type</th></tr>
<tr><td>1</td><td>Press release</td><td><a href="news.htm">news.htm</a></td><td>EX-99.1</td></tr>
<tr><td>2</td><td>Earnings Call Transcript</td><td><a href="call.htm">call.htm</a></td><td>EX-99.2</td></tr>
<tr><td>3</td><td>EX-99</td><td><a href="https://offsite.invalid/d.htm">d.htm</a></td><td>EX-99.3</td></tr>
<tr><td>4</td><td>EX-99</td><td><a href="../999/d.htm">d.htm</a></td><td>EX-99.4</td></tr>
<tr><td>5</td><td>Slides</td><td><a href="deck.htm">deck.htm</a></td><td>EX-99.5</td><td>9133121</td></tr>
</table>"""


def query(symbol="abc.b"):
    return edgar.fetch_earnings_evidence(symbol, "2026-03-01", "2026-03-31")


class EdgarRecovery(unittest.TestCase):
    def setUp(self):
        edgar._ticker_ciks.cache_clear()
        self.addCleanup(edgar._ticker_ciks.cache_clear)
        env = patch.dict("os.environ", SEC_UA="Research test@example.org")
        env.start()
        self.addCleanup(env.stop)
        self.access = edgar._Access()
        self.addCleanup(self.access.session.close)
        for mock in [patch.object(edgar, "_ACCESS", self.access), patch.object(edgar.time, "sleep"),
                     patch.object(edgar.time, "monotonic", return_value=100.)]:
            mock.start()
            self.addCleanup(mock.stop)
        http = patch.object(self.access.session, "get")
        self.http = http.start()
        self.addCleanup(http.stop)

    def test_document_scope_and_fair_access(self):
        sec = submissions("8-K", "10-Q", "8-K", "8-K", "4")
        sec["filings"]["recent"]["filingDate"][2] = "2025-02-01"
        sec["filings"]["recent"]["items"][3] = "5.02"
        self.http.side_effect = [
            response(TICKERS), response(sec), response(INDEX),
            response("<p>Operator: Welcome to the earnings call.</p><p>First question comes from John.</p>"),
            response("Earnings results. Prepared remarks will be followed by a question and answer session."),
        ]
        rows = query()
        self.assertEqual([r["document_type"] for r in rows],
                         ["transcript", "earnings_release", "filing", "filing"])
        self.assertIn("\n", rows[0]["text"])
        folder = "https://www.sec.gov/Archives/edgar/data/123/000000099926000000/"
        urls = [call.args[0] for call in self.http.call_args_list]
        self.assertEqual(urls, [edgar.TICKER_FILE, "https://data.sec.gov/submissions/CIK0000000123.json",
                                folder + "0000000999-26-000000-index.htm", folder + "call.htm", folder + "news.htm"])
        for call in self.http.call_args_list:
            self.assertFalse(call.kwargs["allow_redirects"])
            self.assertEqual(call.kwargs["headers"]["User-Agent"], "Research test@example.org")
        self.assertEqual(edgar.time.sleep.call_count, 4)
        self.assertAlmostEqual(edgar.time.sleep.call_args.args[0], 0.2)
        self.assertEqual(query("NOTFOUND"), [])
        self.assertEqual(edgar.sec_batch_status()["requests"], 5)
        self.assertNotIn("@", json.dumps(edgar.sec_batch_status()))

    def test_circuit_stops_after_first_denial(self):
        for code in (403, 429):
            with self.subTest(code=code), patch.object(edgar, "_ACCESS", edgar._Access()) as access:
                with patch.object(access.session, "get", return_value=response(status=code)) as get:
                    with self.assertRaises(requests.HTTPError):
                        query()
                    with self.assertRaises(edgar.SecCircuitOpen):
                        query()
                    self.assertEqual(get.call_count, 1)
                    self.assertEqual(edgar.sec_batch_status()["circuit_open"], f"HTTP_{code}")
                    self.assertEqual(edgar.sec_batch_status()["http_errors"], {str(code): 1})
                    self.assertEqual(edgar.sec_batch_status()["blocked_at"], "tickers")
                access.session.close()

    def test_archive_denial_preserves_verified_filings_and_diagnostic(self):
        self.http.side_effect = [response(TICKERS), response(submissions("6-K")), response(status=403)]
        rows = query()
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["sec_error"], "HTTP_403")
        self.assertEqual(rows[0]["document_type"], "filing")
        self.assertEqual(edgar.sec_batch_status()["blocked_at"], "archive")
        with self.assertRaises(edgar.SecCircuitOpen):
            query()
        self.assertEqual(self.http.call_count, 3)

    def test_rate_denial_page_cannot_be_scored(self):
        self.http.side_effect = [response(TICKERS), response(submissions("8-K")), response(INDEX),
                                 response("<title>SEC.gov | Request Rate Threshold Exceeded</title>")]
        rows = query()
        self.assertFalse(any(r["document_type"] == "transcript" for r in rows))
        self.assertEqual(edgar.sec_batch_status()["circuit_open"], "SEC_ACCESS_DENIED")
        self.assertEqual(self.http.call_count, 4)

    def test_broken_mapping_response_stops_after_three_attempts(self):
        self.http.return_value = response("<html>busy</html>")
        for _ in range(3):
            with self.assertRaises(ValueError):
                query()
        with self.assertRaises(edgar.SecCircuitOpen):
            query()
        self.assertEqual(self.http.call_count, 3)
        self.assertEqual(edgar.sec_batch_status()["blocked_at"], "tickers")

    def test_missing_document_does_not_hide_other_evidence(self):
        self.http.side_effect = [response(TICKERS), response(submissions("8-K")), response(INDEX),
                                 response(status=404), response("Financial results https://ir.example.org/earnings")]
        rows = query()
        self.assertEqual(rows[0]["sec_error"], "HTTP_404")
        self.assertEqual(rows[1]["public_links"], ["https://ir.example.org/earnings"])
        self.assertIsNone(edgar.sec_batch_status()["circuit_open"])

    def test_bad_issuer_and_broken_column_shape_fail_closed(self):
        broken = submissions("8-K")
        broken["filings"]["recent"]["form"].append("6-K")
        self.http.side_effect = [response(TICKERS), response(submissions("8-K", ticker="XYZ")),
                                 response(submissions("8-K", cik=345)), response(broken)]
        for _ in range(3):
            with self.assertRaises(ValueError):
                query()
        self.assertEqual(self.http.call_count, 4)

    def test_retrieval_cost_is_bounded(self):
        self.http.side_effect = [response(TICKERS), response(submissions(*(["8-K"] * 10))),
                                 response(INDEX), response(INDEX), response(INDEX),
                                 response("Operator: earnings call transcript."), response("Operator: earnings call transcript.")]
        self.assertEqual(sum(r["document_type"] == "filing" for r in query()), 10)
        self.assertEqual(self.http.call_count, 7)

    def test_source_identification(self):
        with patch.dict("os.environ", SEC_UA=""), patch.object(
            edgar.Path, "read_text", return_value="- Site by **HaroldZhao2025** (public@example.org)"
        ):
            self.assertIn("public@example.org", edgar._user_agent())
        with patch.dict("os.environ", SEC_UA=""), patch.object(edgar.Path, "read_text", side_effect=FileNotFoundError):
            self.assertFalse(edgar._user_agent())
        self.access.agent = ""
        with self.assertRaises(edgar.SecCircuitOpen):
            query()
        self.http.assert_not_called()
        self.assertEqual(edgar.sec_batch_status()["circuit_open"], "SEC_UA_UNCONFIGURED")

    def test_announcements_are_not_transcripts(self):
        for label in ("Press Release", "EX-99.1", "Quarterly Results", "Prepared remarks"):
            result = edgar._classify_document(label, "EX-99.1", "Earnings call transcript will be posted after Q&A.")
            self.assertNotEqual(result, "transcript")
        self.assertNotEqual(edgar._classify_document("Earnings call transcript", "8-K"), "transcript")
        self.assertNotEqual(edgar._classify_document(
            "EX-99.1", "EX-99.1", "The mobile operator will post the earnings transcript tomorrow."
        ), "transcript")
