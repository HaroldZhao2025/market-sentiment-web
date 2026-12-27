"""Offline regressions for retained issuer evidence and transcript sections."""
from types import SimpleNamespace
from unittest import TestCase
from unittest.mock import patch

from bs4 import BeautifulSoup

from market_sentiment import broad_transcripts as broad, free_transcripts as public
from market_sentiment.finbert import SCORE_VERSION
from market_sentiment.retained_transcripts import retained_candidates, separate_mismatches
from market_sentiment.transcript_checks import issuer_matches, starts_qa


def historic(url):
    return dict(source_url=url, source_type="free_public_transcript", summary=dict(
        overall_sentiment=0, prepared_sentiment=0, qa_sentiment=0, qa_tone_shift=0))


class IssuerIntegrity(TestCase):
    def test_conflicting_explicit_tickers_and_common_words(self):
        self.assertFalse(issuer_matches("AA", "Alcoa", "Alcoa (AA) Q2 Earnings Call Transcript",
                                        "https://finance.yahoo.com/m/id/other-%28abc%29-q2.html"))
        self.assertFalse(issuer_matches("ON", "ON Semiconductor", "Discussion on Q3 earnings",
                                        "https://finance.yahoo.com/a/discussion-on-q3-earnings.html"))
        self.assertFalse(issuer_matches("A", "Agilent", "Other Class A Q3 Earnings Call Transcript"))
        self.assertTrue(issuer_matches("BRK B", "", "Berkshire (NYSE: BRK.B) Earnings Call Transcript"))
        self.assertTrue(issuer_matches("Z", "Zillow", "Zillow (ZG) Q3 Earnings Call Transcript"))
        url = "https://www.fool.com/earnings/call-transcripts/2026/zillow-zg-q3-2026-earnings-call-transcript/"
        self.assertEqual([c.url for c in retained_candidates("Z", "", {"calls": [historic(url)]})], [url])

    def test_archive_only_definite_transcript_mismatches(self):
        wrong = "https://finance.yahoo.com/m/id/908-devices-%28mass%29-q2.html"
        bad = {"url": wrong, "title": "908 Devices (MASS) Q2 Earnings Call Transcript"}
        other = {"url": "https://example.com/industry", "title": "SFL and 908 Devices (MASS) updates"}
        stock = "https://stockanalysis.com/stocks/mass/transcripts/123/"
        valid = historic("https://stockanalysis.com/stocks/sfl/transcripts/123/")
        data = dict(calls=[historic(wrong), historic(stock), valid], call_links=[bad, other])
        result = separate_mismatches("SFL", data)
        self.assertEqual(result["calls"], [valid])
        self.assertEqual(result["issuer_mismatch_calls"], data["calls"][:2])
        self.assertEqual(result["call_links"], [other])
        self.assertEqual(result["issuer_mismatch_links"], [bad])
        self.assertIs(separate_mismatches("SFL", result), result)
        repeated = separate_mismatches("SFL", {**result, "call_links": [bad, other]})
        self.assertEqual(repeated, result)
        self.assertEqual(len(data["calls"]), 3)

    def test_footer_only_qa_is_quarantined_separately(self):
        for label in ("UNLOCKED", "Up Next"):
            qa = [dict(section="qa", speaker=s) for s in ("Disclaimer", label, "AMDOCS (DOX)")]
            bad = dict(historic("u1"), turns=qa)
            valid = dict(historic("u2"), turns=[dict(section="qa", speaker="Jane Doe"), *qa])
            result = separate_mismatches("DOX", {"calls": [bad, valid]})
            self.assertEqual(result["calls"], [valid])
            self.assertEqual(result["invalid_section_calls"], [bad])
            self.assertNotIn("issuer_mismatch_calls", result)
        body = ["Amdocs (NASDAQ: DOX) reported an update.", "Disclaimer: Not investment advice.",
                "Up Next: This is an unrelated story."]
        self.assertIsNone(public._speaker_from_block(body[0]))
        self.assertEqual(public._trim_to_transcript(body), body[:1])

    def test_linkless_yahoo_legacy_requires_issuer_and_landing_title(self):
        y = "https://finance.yahoo.com/markets/stocks/articles/brinker-eat-q1-2027-earnings-211329998.html"
        encoded = "https://finance.yahoo.com/m/id/brinker-%28eat%29-q4-2026.html"
        stored = {"calls": [historic(y), historic(encoded), historic(y.replace("eat-", "wrong-"))]}
        candidates = list(retained_candidates("EAT", "Brinker International", stored))
        self.assertEqual([c.url for c in candidates], [y, encoded])
        for title, valid in [("Brinker (EAT) Q1 2027 Earnings Call Transcript", True),
                             ("Other (ABC) Q1 2027 Earnings Call Transcript", False),
                             ("Brinker (EAT) Q1 earnings highlights", False), ("", False)]:
            html = BeautifulSoup(f"<h1>{title}</h1>", "lxml")
            self.assertEqual(public._same_article(candidates[0], y, html), valid)
        html = BeautifulSoup("<h1>Brinker (EAT) Q1 2027 Earnings Call Transcript</h1>", "lxml")
        self.assertFalse(public._same_article(candidates[1], y, html))
        self.assertFalse(list(retained_candidates("EAT", "", {"call_links": [{"url": y}]})))

    def test_current_complete_document_not_requeued_through_link(self):
        url = "https://stockanalysis.com/stocks/xyz/transcripts/123/"
        data = {"calls": [dict(historic(url), score_version=SCORE_VERSION)], "call_links": [{"url": url}]}
        self.assertEqual(list(retained_candidates("XYZ", "", data)), [])
        data["calls"][0]["summary"]["qa_sentiment"] = None
        self.assertEqual([c.url for c in retained_candidates("XYZ", "", data)], [url])

    def test_marketbeat_listing_and_final_issuer_are_independent(self):
        index = "https://www.marketbeat.com/stocks/NYSE/A/earnings/"
        path = "/earnings/reports/2026-5-27-agilent-technologies-inc-stock/#transcript"
        response = SimpleNamespace(content=(
            f'<h1>Agilent Technologies (A) Earnings</h1><a href="{path}">Read Transcript</a>'
            f'<a href="https://bad.example.org{path}">Read Transcript</a>'
            '<a href="https://[bad">Read Transcript</a>').encode())
        candidates = broad.marketbeat_reports("A", index, response, 3)
        self.assertEqual(len(candidates), 1)
        candidate = candidates[0]
        self.assertEqual(candidate.published, "2026-05-27T00:00:00+00:00")
        self.assertFalse(broad.marketbeat_heading("A", "Class A (ABC) Earnings"))
        for title, valid in [("Agilent Technologies (A) Q2 2026 Earnings Results & Call Transcript", True),
                             ("Alcoa (AA) Q2 2026 Earnings Results & Call Transcript", False),
                             ("Earnings Call Transcript", False)]:
            response = SimpleNamespace(url=candidate.url.split("#")[0], content=f"<title>{title}</title>".encode())
            with patch.object(broad, "_get", return_value=response), patch.object(
                    broad, "_marketbeat_turns", return_value=[]) as parse:
                broad.extract_broad_transcript(candidate)
                self.assertEqual(parse.called, valid)

    def test_stockanalysis_redirects_must_preserve_document(self):
        url = "https://stockanalysis.com/stocks/xyz/transcripts/123-q1-2026/"
        candidate = broad.BroadCandidate(url, "", "Stock Analysis", symbol="XYZ")
        for target in [url.replace("xyz", "abc"), url.replace("123", "456"), "https://[bad"]:
            response = SimpleNamespace(url=target, content=b"<main>Full Transcript</main>")
            with patch.object(broad, "_get", return_value=response), patch.object(broad, "_stockanalysis_turns") as parse:
                self.assertIsNone(broad.extract_broad_transcript(candidate))
                parse.assert_not_called()

    def test_immediate_qa_handoffs_and_opening_agendas(self):
        for phrase in ("We will now open for a Q&A session.", "We will now move into our Q&A session.",
                       "Now, we'll open it up to Q&A.", "We are now going to take our first question.",
                       "The question and answer period will now begin.", "We will now be taking questions.",
                       "We take our first question from Ana."):
            self.assertTrue(starts_qa(phrase), phrase)
        for phrase in ("We expect questions at the end.", "We will have our first question after our remarks.",
                       "A Q&A session will follow later.", "We will go first to our CFO for prepared remarks.",
                       "We will now take questions after the prepared remarks."):
            self.assertFalse(starts_qa(phrase), phrase)
