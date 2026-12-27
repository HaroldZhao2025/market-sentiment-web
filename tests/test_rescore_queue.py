"""Production sweep regressions, with sources and the model replaced by offline fixtures."""
import json
import sys
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch, Mock

import requests

from market_sentiment.cli import fulfill_earnings_calls as calls
from market_sentiment.cli import fulfill_earnings_calls_tiered as tier
from market_sentiment.cli.build_v5_market import atomic_json
from market_sentiment.earnings_store import read_earnings
from market_sentiment.finbert import SCORE_VERSION


def full(ticker, quarter=1, version=None):
    row = {"source_url": f"https://stockanalysis.com/stocks/{ticker.lower()}/transcripts/10-q{quarter}-2026/",
           "source": "Stock Analysis / Quartr", "source_type": "free_public_transcript",
           "date": f"2026-0{quarter * 3}-01", "summary": {
               "overall_sentiment": 0.2, "prepared_sentiment": 0.3, "qa_sentiment": 0.1, "qa_tone_shift": -0.2}}
    if version:
        row["score_version"] = version
    return row


class Queue(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.base = self.root / "data/v5"
        self.earnings = self.base / "earnings"
        self.path = self.earnings / "ABC.json"
        self.now = datetime.now(timezone.utc)

    def plan(self, attempts):
        return tier.plan_recovery([{"ticker": "ABC"}], self.earnings, attempts, self.now)[1]

    def test_capacity_is_shared_and_bounded(self):
        for n, legacy, size, cap, expected in (
            (100, 200, 100, 100, (80, 20)), (100, 200, 100, 12, (88, 12)),
            (2, 200, 100, 100, (2, 98)), (5, 200, 5, 100, (4, 1)),
            (1, 200, 1, 100, (1, 0)), (0, 200, 1, 100, (0, 1)),
            (100, 0, 100, 100, (100, 0)), (100, 100, 100, 0, (100, 0)),
        ):
            self.assertEqual(tuple(map(len, tier.allocate_batch(range(n), range(legacy), size, cap))), expected)

    def test_current_call_does_not_block_old_quarters(self):
        current = full("ABC", 3, SCORE_VERSION)
        one, two = full("ABC"), full("ABC", 2)
        atomic_json(self.path, {"calls": [current, two, one]})
        key = tier.document_key(two["source_url"])
        record = {"at": self.now.isoformat(), "version": SCORE_VERSION}
        attempts = {"ABC": {"rescore_documents": {key: record}, "attempts": 120}}
        self.assertEqual(self.plan(attempts)[0][2].url, one["source_url"])
        atomic_json(self.path, {"calls": [current, two]})
        self.assertEqual(self.plan(attempts), [])
        record["at"] = (self.now - timedelta(days=7)).isoformat()
        self.assertEqual(self.plan(attempts)[0][2].url, two["source_url"])

    def test_rescore_cannot_substitute_a_newer_source_or_drop_history(self):
        old = dict(full("ABC"), quarter="Q1", price_reaction={"return_1d": 0.1})
        next_call = full("ABC", 2)
        original = {"calls": [old, next_call], "earnings_history": [{"date": "2026-03-01", "reported_eps": 0}]}
        atomic_json(self.path, original)
        candidate = self.plan({})[0][2]
        model = object()
        updated = dict(full("ABC", version=SCORE_VERSION), quarter=None)
        for invalid in (full("ABC", 3, SCORE_VERSION), old, dict(updated, summary={}),
                        dict(updated, turns=[{"text": "private"}])):
            with patch.object(tier, "recover_call", return_value=invalid), self.assertRaises(ValueError):
                tier.rescore_document(self.path, candidate, model)
            self.assertEqual(read_earnings(self.path), original)
        with patch.object(tier, "recover_call", return_value=None):
            self.assertFalse(tier.rescore_document(self.path, candidate, model))
        self.assertEqual(read_earnings(self.path), original)
        with patch.object(tier, "recover_call", return_value=updated):
            self.assertTrue(tier.rescore_document(self.path, candidate, model))
        saved = read_earnings(self.path)
        self.assertIn("updated_at_utc", saved)
        self.assertEqual(saved["earnings_history"], original["earnings_history"])
        self.assertEqual(saved["calls"], [next_call, {**old, "score_version": SCORE_VERSION}])
        self.assertEqual(self.plan({})[0][2].url, next_call["source_url"])

    def test_sweep_records_real_corrections_misses_quarantine_and_sec_denial(self):
        tickers = ["ABC", "DEF", "XYZ", "UVW", "GHI"]
        atomic_json(self.base / "universe.json", {"companies": [{"ticker": x} for x in tickers]})
        atomic_json(self.path, {"calls": [full("ABC")]})
        atomic_json(self.earnings / "XYZ.json", {"calls": [full("WRONG")]})
        ledger = self.base / "earnings_fulfillment_attempts.json"
        atomic_json(ledger, {"symbols": {x: {"attempts": 8} for x in tickers}})
        sec = {"circuit_open": None, "requests": 0}
        def denied(*args):
            sec.update(circuit_open="HTTP_403", requests=1)
            raise requests.HTTPError(response=type("Denied", (), {"status_code": 403})())
        fetch = Mock(side_effect=denied)
        def broad(symbol, model):
            return ([full(symbol, version=SCORE_VERSION)] if symbol == "DEF" else []), []
        with patch.object(sys, "argv", ["sweep", "--public-root", str(self.root), "--batch-size", "5"]), \
                patch.multiple(tier, FinBERT=object, recover_call=lambda *a: full("ABC", version=SCORE_VERSION),
                               fulfill_broad_transcript=broad, fulfill_public_transcript=lambda *a, **kw: ([], []),
                               fetch_earnings_evidence=fetch, sec_batch_status=lambda: sec,
                               build_free_earnings_intelligence=lambda *a: {}):
            tier.main()
        def load(name):
            return json.loads((self.base / (name + ".json")).read_text())
        audit = load("earnings_fulfillment_status")
        self.assertEqual(audit["newly_complete"], 1)
        self.assertEqual(audit["issuer_mismatches_excluded"], 1)
        self.assertEqual(audit["rescore"]["attempted"], 1)
        self.assertEqual(audit["rescore"]["corrected"], 1)
        self.assertEqual(audit["sec"]["skipped"], 2)
        self.assertEqual(sum(r["sec_error"] == "HTTP_403" for r in audit["results"]), 1)
        self.assertEqual(fetch.call_count, 1)
        coverage = load("earnings_coverage")
        self.assertEqual(coverage["quarantined"]["issuer_mismatch_calls"], 1)
        self.assertEqual(coverage["current_score_call_count"], 2)
        self.assertEqual(coverage["legacy_complete_call_count"], 0)
        self.assertEqual(coverage["complete_company_count"], 2)
        self.assertEqual(load("universe")["structured_call_companies"], 2)
        self.assertEqual(json.loads(ledger.read_text())["symbols"]["ABC"]["attempts"], 8)

    def test_ignore_short_headings_but_keep_real_answer_section(self):
        from market_sentiment.v5_earnings import _sec_transcript_turns
        model = Mock()
        model.score.return_value = [.5, -.5]
        lines = ["We started the quarter well and saw improved demand for our products across all regions.",
                 "Questions and answers", "Could you describe how you see your backlog changing in the next two quarters?"]
        turns = _sec_transcript_turns("\n".join(lines), model)
        self.assertEqual([r["section"] for r in turns], ["prepared", "qa"])
        model.score.return_value = [.5]
        self.assertEqual(len(_sec_transcript_turns("\n".join(lines[:2]), model)), 1)

    def test_no_unexplained_loss_of_previous_calls(self):
        path = self.base / "earnings_coverage.json"
        atomic_json(path, {"companies": [{"ticker": "ABC", "complete_calls": 1}]})
        coverage = calls.coverage_summary([{"ticker": "ABC"}], self.earnings)
        with self.assertRaisesRegex(ValueError, "Unexplained loss"):
            calls.validate_coverage_change(path, coverage)
        coverage["companies"][0]["invalid_section_calls"] = 1
        calls.validate_coverage_change(path, coverage)

    def test_coverage_keeps_mixed_versions_and_delisted_files_separate(self):
        atomic_json(self.path, {"calls": [full("ABC", 2, SCORE_VERSION), full("ABC")]})
        atomic_json(self.earnings / "OLD.json", {"calls": [full("OLD")]})
        universe = {"companies": [{"ticker": "ABC"}, {"ticker": "DEF"}]}
        coverage = calls.coverage_summary(universe["companies"], self.earnings)
        calls.update_universe_earnings(universe, coverage)
        self.assertEqual(universe["structured_call_companies"], 1)
        self.assertEqual(coverage["complete_call_count"], 2)
        self.assertEqual(coverage["legacy_complete_call_count"], 1)
        self.assertEqual(coverage["current_score_company_count"], 1)
        with self.assertRaises(ValueError):
            calls.coverage_summary([{"ticker": "ABC"}, {"ticker": "ABC"}], self.earnings)
