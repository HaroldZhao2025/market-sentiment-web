import sys
import unittest
from datetime import datetime, timedelta, timezone
from unittest.mock import patch

from market_sentiment.cli import fulfill_earnings_calls as calls
from market_sentiment.cli import fulfill_earnings_calls_tiered as tier
from market_sentiment.free_transcripts import _starts_qa


class Recovery(unittest.TestCase):
    def test_agenda(self):
        self.assertFalse(_starts_qa("", "Operator", "A question-and-answer session will follow."))
        self.assertFalse(_starts_qa("We'll take questions after the prepared remarks."))
        self.assertTrue(_starts_qa("Questions & Answers:"))
        self.assertTrue(_starts_qa("Operator: Our first question comes from Jane."))
        self.assertTrue(_starts_qa("We’ll now open the call for questions."))

    def test_cooldown(self):
        now = datetime.now(timezone.utc)
        for count, hours in [(1, 1), (3, 6), (5, 24), (10, 72), (100, 168)]:
            meta = dict(attempts=count, last_attempt_utc=(now-timedelta(hours=hours)).isoformat())
            self.assertTrue(calls.retry_eligible(meta, 1, now))
            self.assertFalse(calls.retry_eligible(meta, 1, now-timedelta(seconds=1)))
        meta.update(miss_streak=0, last_attempt_utc=(now-timedelta(hours=1)).isoformat())
        self.assertTrue(calls.retry_eligible(meta, 1, now))
        self.assertFalse(calls.retry_eligible(meta, 2, now))

    def test_merge(self):
        full = dict(source_url="u", summary=dict(overall_sentiment=0, prepared_sentiment=0,
                                                qa_sentiment=0, qa_tone_shift=0))
        weak = dict(source_url="u", summary={})
        for old, new in [(full, weak), (weak, full)]:
            merged = calls.merge_artifact(dict(calls=[old, {"date": "legacy"}]), [new], [])
            self.assertEqual(merged["calls"], [full, {"date": "legacy"}])

    def test_idle_batch(self):
        out = {}
        with patch.object(sys, "argv", ["run", "--public-root", self.enterContextDir()]), patch.multiple(
            tier, load_json=lambda *a: {"symbols": {"A": {"attempts": 110}}},
            symbol_rows=lambda p: [{"ticker": "A"}], batch_targets=lambda *a: [],
            atomic_json=lambda p, v: out.update({p.name: v}),
            coverage_summary=lambda *a: dict(company_count=1, complete_company_count=0, complete_coverage_rate=0),
        ):
            tier.main()
        self.assertEqual(out["earnings_coverage.json"]["search_progress"]["tier3_attempted"], 1)
        self.assertEqual(out["earnings_fulfillment_status.json"]["results"], [])
        self.assertNotIn("earnings_fulfillment_attempts.json", out)

    def enterContextDir(self):
        from tempfile import TemporaryDirectory
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        return tmp.name

    def test_active_batch(self):
        out = {}
        url = "https://www.fool.com/earnings/call-transcripts/example"
        prior = dict(calls=[dict(source_url=url, summary=dict(overall_sentiment=0))],
                     call_links=[dict(url=url, title="A Earnings Call Transcript")])

        def read(path, default):
            if path.name == "A.json" and path.parent.name == "earnings":
                return prior
            return {"symbols": {"A": {"attempts": 100}}}

        def public(symbol, name, news, model):
            self.assertEqual(news, [])
            return [], []

        def unavailable(*args):
            raise TimeoutError()

        with patch.object(sys, "argv", ["run", "--public-root", self.enterContextDir()]), patch.multiple(
            tier, load_json=read, read_earnings=lambda path: prior, recover_call=lambda *a: None, symbol_rows=lambda p: [{"ticker": "A"}],
            batch_targets=lambda *a: [{"ticker": "A"}], FinBERT=object,
            base_artifact=lambda s, old: old, fulfill_public_transcript=public,
            fulfill_broad_transcript=lambda *a, **k: ([], []),
            fetch_earnings_evidence=unavailable, build_free_earnings_intelligence=lambda *a: {},
            merge_sec_fields=lambda base, sec: base, atomic_json=lambda p, v: out.update({p.name: v}),
            coverage_summary=lambda *a: dict(company_count=1, complete_company_count=0, complete_coverage_rate=0),
        ):
            tier.main()
        result = out["earnings_fulfillment_status.json"]["results"][0]
        self.assertEqual(result["sec_error"], "TimeoutError")
        self.assertEqual(result["outcome"], "partial")
        self.assertEqual(out["A.json"]["calls"], prior["calls"])
        self.assertEqual(out["earnings_fulfillment_attempts.json"]["symbols"]["A"]["miss_streak"], 101)
