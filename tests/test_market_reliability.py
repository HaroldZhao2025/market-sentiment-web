"""Offline checks for the jobs that write the same company artifacts."""
import gzip
import json
from datetime import datetime, timezone, timedelta
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest import TestCase
from unittest.mock import patch, Mock

import pandas as pd

from market_sentiment import broad_transcripts as broad
from market_sentiment import free_transcripts as public
from market_sentiment import edgar
from market_sentiment.cli import fulfill_company_data as news
from market_sentiment.cli import build_v6_market as refresh
from market_sentiment.cli import fulfill_earnings_calls as calls
from market_sentiment.cli import fulfill_earnings_calls_tiered as tier
from market_sentiment.earnings_store import read_earnings, merge_earnings, complete_call
from market_sentiment.finbert import SCORE_VERSION, sentiment_columns
from market_sentiment.retained_transcripts import retained_candidates, separate_mismatches
from market_sentiment.transcript_checks import ticker_slug, issuer_matches
from market_sentiment.v6_news import ReusableNewsScorer


def full(url):
    return dict(source_url=url, source_type="free_public_transcript",
                summary=dict(overall_sentiment=0, prepared_sentiment=0, qa_sentiment=0, qa_tone_shift=0))


class Reliability(TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)

    def test_retained_archive_is_not_treated_as_missing_after_a_read_error(self):
        from market_sentiment.cli.build_v5_market import load_json
        for folder in ("history", "news"):
            path = self.root / folder / "A.json"
            path.parent.mkdir()
            self.assertEqual(load_json(path, {}), {})
            for data in ('{"date": [', 'null', '{"symbol": "B"}'):
                path.write_text(data)
                with self.assertRaises(ValueError):
                    load_json(path, {})
                self.assertEqual(path.read_text(), data)

    def test_event_aggregation_excludes_legacy_scores_but_preserves_evidence(self):
        from market_sentiment.v5_events import article_events
        from market_sentiment.v6_events import build_event_store_v3
        articles = [
            dict(ts="2026-12-10", title="Earnings outlook", s=.9),
            dict(ts="2026-12-11", title="Earnings report", s=-.3, score_version=SCORE_VERSION),
            dict(ts="2026-12-12", title="Earnings update", s=0, score_version=SCORE_VERSION),
        ]
        events = article_events({"ticker": "ABC"}, articles)
        store = build_event_store_v3({"events": events})
        self.assertEqual(store["article_events"][0]["sentiment"], .9)
        item, = store["event_instances"]
        self.assertEqual(item["article_count"], 3)
        self.assertEqual(item["scored_article_count"], 2)
        self.assertEqual(item["sentiment_mean"], -.15)
        self.assertEqual(item["sentiment_disagreement"], .15)
        self.assertIsNone(item["articles"][-1]["sentiment"])
        unscored, = build_event_store_v3({"events": events[:1]})["event_instances"]
        self.assertIsNone(unscored["sentiment_mean"])

    def test_real_model_order_and_permutation(self):
        for order, values in [
            ({"0": "positive", "1": "negative", "2": "neutral"}, [.75, .1, .15]),
            ({0: "NEGATIVE", 1: "Neutral", 2: "Positive"}, [.1, .15, .75]),
        ]:
            pos, neg = sentiment_columns(order)
            self.assertAlmostEqual(values[pos] - values[neg], .65)
        with self.assertRaises(ValueError):
            sentiment_columns({0: "LABEL_0", 1: "LABEL_1", 2: "LABEL_2"})

    def test_no_legacy_cache_or_duplicate_inference(self):
        from hashlib import sha256
        path = self.root / "scores.gz"
        with gzip.open(path, "wt") as out:
            json.dump({sha256(b"growth").hexdigest(): -.6}, out)
        scorer = ReusableNewsScorer(path)
        scorer.model = Mock()
        scorer.model.score.return_value = [.65]
        rows = scorer.score([dict(title="growth", s=-.6)] * 2)
        scorer.model.score.assert_called_once_with(["growth"], batch_size=32)
        self.assertEqual([r["s"] for r in rows], [.65, .65])
        self.assertEqual(rows[0]["score_version"], SCORE_VERSION)
        self.assertEqual(ReusableNewsScorer(path).score([{"title": "growth"}]), rows[:1])
        self.assertEqual(ReusableNewsScorer(self.root / "cold.gz").score(rows), rows)

    def test_missing_or_nonfinite_predictions_are_not_saved(self):
        path = self.root / "scores.gz"
        scorer = ReusableNewsScorer(path)
        scorer.model = Mock()
        for values in [[], [float("nan")], [1.5]]:
            scorer.model.score.return_value = values
            with self.assertRaises(ValueError):
                scorer.score([{"title": "sales"}])
            self.assertFalse(path.exists())

    def test_refresh_does_not_destroy_calls_or_eps(self):
        old = {"calls": [full("a")], "call_links": [{"url": "a"}],
               "filing_fallback": [{"url": "filing"}], "schema_version": 8,
               "earnings_history": [{"date": "2026-08-01", "reported_eps": 1.5}]}
        fresh = {"calls": [], "filing_fallback": [], "schema_version": 6,
                 "earnings_history": [{"date": "2026-08-01", "reported_eps": None},
                                      {"date": "2026-11-01", "reported_eps": 0}]}
        result = merge_earnings(old, fresh)
        self.assertEqual(result["schema_version"], 8)
        for key in ["calls", "call_links", "filing_fallback"]:
            self.assertEqual(result[key], old[key])
        self.assertEqual([r["reported_eps"] for r in result["earnings_history"]], [0, 1.5])
        self.assertEqual(merge_earnings(result, fresh), result)

    def test_bad_score_or_invalid_artifact(self):
        for bad in (None, False, "", float("nan"), float("inf")):
            call = full("a")
            call["summary"]["qa_sentiment"] = bad
            self.assertFalse(complete_call(call))
        path = self.root / "A.json"
        for invalid in ('{', '{"symbol":"B"}', '{"calls":"oops"}'):
            path.write_text(invalid)
            with self.assertRaises(ValueError):
                read_earnings(path)
            self.assertEqual(path.read_text(), invalid)

    def test_wrong_issuer_archived_outside_coverage(self):
        wrong = full("https://finance.yahoo.com/m/id/harrow-%28hrow%29-q2-2026.html")
        right = full("https://www.fool.com/earnings/call-transcripts/abat-q3-2026/")
        data = {"calls": [wrong, right]}
        result = separate_mismatches("ABAT", data)
        self.assertEqual(result["issuer_mismatch_calls"], [wrong])
        self.assertEqual(result["calls"], [right])
        self.assertEqual(separate_mismatches("ABAT", result), result)
        self.assertFalse(issuer_matches("ACNB", "ACNB", "QuickLogic (QUIK) Q2 Earnings Call Transcript"))
        self.assertTrue(issuer_matches("BRK B", "", "Berkshire (BRK.B) Q2 Earnings Call Transcript"))
        self.assertFalse(broad.marketbeat_heading("A", "American (ABC) Earnings"))
        self.assertTrue(broad.marketbeat_heading("BRK B", "Berkshire (BRK.B) Earnings"))
        self.assertEqual(ticker_slug("BF B"), "BF-B")

    def test_only_allowed_and_matching_retained_urls(self):
        url = "https://www.fool.com/earnings/call-transcripts/2026/aeva-aeva-q3-2026/"
        data = {"calls": [full(url)], "call_links": [
            {"url": url}, {"url": "https://stockanalysis.com/stocks/xyz/transcripts/aeva"},
            {"url": "https://www.fool.com.example.org/earnings/call-transcripts/aeva/"},
            {"url": "https://finance.yahoo.com/example", "title": "Aeva earnings highlights"},
        ]}
        self.assertEqual([c.url for c in retained_candidates("AEVA", "Aeva", data)], [url])

    def test_agenda_does_not_consume_prepared_remarks(self):
        url = "https://www.fool.com/earnings/call-transcripts/2026/aeva-aeva-q3-2026/"
        blocks = ["Operator: A question-and-answer session will follow our prepared remarks.",
                  "Jane Smith: Revenue grew " + "strongly " * 300,
                  "Q&A", "Operator: Our first question comes from Alex Analyst.",
                  "Alex Analyst: Can you explain the outlook for next year?",
                  "Jane Smith: We expect " + "growth " * 300]
        page = "<article>" + "".join("<p>" + b + "</p>" for b in blocks) + "</article>"
        candidate = public.TranscriptCandidate(url, "Aeva (AEVA) Earnings Call Transcript", "Fool")
        with patch.object(public, "_get", return_value=SimpleNamespace(url=url, content=page.encode())):
            parsed = public.extract_public_transcript(candidate)
        self.assertEqual([t["section"] for t in parsed["turns"]], ["prepared"] * 2 + ["qa"] * 3)
        model = Mock()
        model.score.return_value = [.5, .3, -.1, -.2, -.3]
        call = public.score_public_transcript(parsed, model)
        self.assertTrue(complete_call(call))
        self.assertEqual(call["summary"]["qa_tone_shift"], -.6)
        self.assertFalse(any("text" in t for t in call["turns"]))

    def test_recovery_opens_once_then_respects_backoff(self):
        now = datetime.now(timezone.utc)
        url = "https://stockanalysis.com/stocks/xyz/transcripts/123/"
        company = {"ticker": "XYZ"}
        meta = {"attempts": 150, "last_attempt_utc": (now - timedelta(hours=5)).isoformat()}
        artifact = {"call_links": [{"url": url}]}
        (self.root / "XYZ.json").write_text(json.dumps(artifact))
        def plan():
            schedule, _, _ = tier.plan_recovery([company], self.root, {"XYZ": meta}, now)
            return calls.batch_targets([company], self.root, 100, ["XYZ", "XYZ"], schedule, 1)
        self.assertEqual(plan(), [company])
        meta["evidence_key"] = tier.evidence_key(retained_candidates("XYZ", "", artifact))
        self.assertEqual(plan(), [])

    def test_rescore_requires_complete_same_source(self):
        base = {"calls": [full("a")]}
        partial = dict(source_url="a", summary={}, score_version=SCORE_VERSION)
        self.assertEqual(merge_earnings(base, {"calls": [partial]})["calls"], base["calls"])
        updated = {**full("a"), "score_version": SCORE_VERSION}
        self.assertEqual(merge_earnings(base, {"calls": [updated]})["calls"], [updated])

    def test_batch_price_data_cannot_bleed_between_tickers(self):
        frame = pd.DataFrame({("AAA", "Close"): [11.]}, index=pd.to_datetime(["2026-01-02"]))
        with patch.object(news.yf, "download", return_value=frame):
            self.assertEqual(set(news.download_price_history(["AAA", "BBB"])), {"AAA"})
            self.assertEqual(set(refresh.market_snapshots(["AAA", "BBB"])), {"AAA"})
        frame.columns = ["Close"]
        with patch.object(news.yf, "download", return_value=frame):
            self.assertEqual(news.download_price_history(["AAA", "BBB"]), {})
            self.assertEqual(refresh.market_snapshots(["AAA", "BBB"]), {})
            self.assertEqual(news.download_price_history(["AAA"])["AAA"][1], [11.])

    def test_sec_block_is_not_a_clean_empty_response(self):
        with patch.object(edgar, "_get", return_value=SimpleNamespace(content=b"<html>busy</html>")):
            with self.assertRaises(ValueError):
                edgar.fetch_earnings_evidence("A", "2026-01-01", "2026-12-01")
