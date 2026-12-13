from datetime import date
import unittest

from market_sentiment.history_stability import (
    merge_company_history, preserve_index_rows, preserve_spx_rows, SPX_FIELDS,
)


class HistoryStabilityTests(unittest.TestCase):
    def test_company_eviction_and_price_download_gaps(self):
        old = {"date": ["2026-11-30", "2026-12-01"], "price": [10, 11],
               "sentiment": [.4, .6], "sentiment_observed": [True, True]}
        fresh = {"date": ["2026-12-01", "2026-12-12"], "price": [12, 13],
                 "sentiment": [None, 0.0], "sentiment_observed": [False, True]}
        merged = merge_company_history(old, fresh, date(2026, 12, 12))
        self.assertEqual(merged["date"], ["2026-11-30", "2026-12-01", "2026-12-12"])
        self.assertEqual(merged["sentiment"], [.4, .6, 0.0])
        self.assertEqual(merged["sentiment_observed"], [True, True, True])
        self.assertEqual(merged["price"], [10, 12, 13])
        self.assertEqual(merge_company_history(merged, fresh, date(2026, 12, 12)), merged)

    def test_index_immutability_missing_dates_and_provisional_updates(self):
        def row(day, score, n):
            return {"date": day, "sentiment_equal_weighted": score, "observed_tickers": n}
        old = [row("2026-11-01", .6, 5), row("2026-11-02", -.1, 2), row("2026-12-11", .4, 5)]
        new = [row("2026-11-01", .2, 15), row("2026-12-11", .7, 20), row("2026-12-12", .1, 2)]
        merged = preserve_index_rows(old, new, date(2026, 12, 12))
        self.assertEqual(merged, [old[0], old[1], new[1], new[2]])
        self.assertEqual(preserve_index_rows(merged, new, date(2026, 12, 12)), merged)

    def test_spx_preserves_full_diagnostic_tuple_but_not_latest(self):
        def row(day, score, close):
            return {"date": day, "close": close, **{key: score for key in SPX_FIELDS}}
        old = [row("2026-10-01", .2, 100), row("2026-10-02", .3, 101), row("2026-12-11", .4, 102)]
        fresh = [row("2026-10-01", .6, 110), row("2026-10-02", .7, 111), row("2026-12-11", .8, 112)]
        merged = preserve_spx_rows(old, fresh, date(2026, 12, 12), legacy_boundary=True)
        self.assertEqual(merged[0], fresh[0])
        self.assertEqual(merged[1]["sentiment_cap_weighted"], .3)
        self.assertEqual(merged[1]["close"], 111)
        self.assertEqual(merged[-1], fresh[-1])
        next_fresh = [row("2026-10-01", .9, 115), *fresh[1:]]
        next_merged = preserve_spx_rows(merged, next_fresh, date(2026, 12, 13))
        self.assertEqual(next_merged[0]["sentiment_cap_weighted"], .6)
        self.assertEqual(next_merged[0]["close"], 115)

    def test_spx_rolling_window_and_missing_dates_are_retained(self):
        def row(day, score, close):
            return {"date": day, "close": close, **{key: score for key in SPX_FIELDS}}
        old = [row("2026-10-01", .2, 100), row("2026-10-02", .3, 101),
               row("2026-10-05", .4, 102)]
        fresh = [row("2026-10-02", .7, 111), row("2026-12-11", .8, 112)]
        merged = preserve_spx_rows(old, fresh, date(2026, 12, 12))
        self.assertEqual([r["date"] for r in merged],
                         ["2026-10-01", "2026-10-02", "2026-10-05", "2026-12-11"])
        self.assertEqual(merged[0], old[0])
        self.assertEqual(merged[2], old[2])
        self.assertEqual(merged[1]["sentiment_cap_weighted"], .3)
        self.assertEqual(merged[1]["close"], 111)
        self.assertEqual(preserve_spx_rows(merged, fresh, date(2026, 12, 12)), merged)
        with self.assertRaisesRegex(ValueError, "regressed"):
            preserve_spx_rows(merged, fresh[:1], date(2026, 12, 12))

    def test_duplicate_dates_fail_closed(self):
        row = {"date": "2026-12-01", "sentiment_equal_weighted": .3}
        with self.assertRaisesRegex(ValueError, "Duplicate"):
            preserve_index_rows([row, row], [], date(2026, 12, 12))


if __name__ == "__main__":
    unittest.main()
