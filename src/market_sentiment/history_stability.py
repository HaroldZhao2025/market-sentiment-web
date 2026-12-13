"""Preserve published historical observations independently of rolling source inputs."""
from __future__ import annotations

from datetime import date, timedelta
import math
from typing import Any

REVISION_DAYS = 3
HISTORY_POLICY = "published-vintage-v1"


def cutoff_day(as_of: date) -> str:
    return (as_of - timedelta(days=REVISION_DAYS)).isoformat()


def finite(value: Any) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(value)


def valid_date(value: Any) -> str:
    if not isinstance(value, str) or date.fromisoformat(value).isoformat() != value:
        raise ValueError(f"Invalid history date: {value!r}")
    return value


def row_map(rows: list[dict]) -> dict[str, dict]:
    result = {}
    for row in rows:
        day = valid_date(row["date"])
        if day in result:
            raise ValueError(f"Duplicate history date: {day}")
        result[day] = dict(row)
    return result


def preserve_index_rows(previous: list[dict], fresh: list[dict], as_of: date,
                        score_field: str = "sentiment_equal_weighted") -> list[dict]:
    """Old observed rows are immutable outside the revision window.
    Retain missing fresh dates and observations; permit real late evidence on
    previously unobserved days. Recomputed history is published separately.
    """
    old, new = row_map(previous), row_map(fresh)
    cutoff = cutoff_day(as_of)
    for day, prior in old.items():
        current = new.get(day)
        if current is None or (
            finite(prior.get(score_field))
            and (day < cutoff or not finite(current.get(score_field)))
        ):
            new[day] = prior
    return [new[day] for day in sorted(new)]


def merge_company_history(previous: dict, fresh: dict, as_of: date) -> dict:
    """A bounded news response must never erase an observed company/day."""
    def unpack(payload):
        dates = payload.get("date", [])
        fields = [payload.get(k, []) for k in ("price", "sentiment", "sentiment_observed")]
        if not dates:
            return {}
        if any(not isinstance(v, list) or len(v) != len(dates) for v in fields):
            raise ValueError("Invalid company history column lengths")
        return row_map([
            dict(date=d, price=p, sentiment=s if o is True and finite(s) else None,
                 sentiment_observed=o is True and finite(s))
            for d, p, s, o in zip(dates, *fields)
        ])

    old, new = unpack(previous), unpack(fresh)
    cutoff = cutoff_day(as_of)
    for day, prior in old.items():
        if day not in new:
            new[day] = prior
            continue
        current = new[day]
        if not finite(current["price"]) and finite(prior["price"]):
            current["price"] = prior["price"]
        if prior["sentiment_observed"] and (
            day < cutoff or not current["sentiment_observed"]
        ):
            current["sentiment"] = prior["sentiment"]
            current["sentiment_observed"] = True
    ordered = [new[d] for d in sorted(new)]
    return {**fresh, "history_policy": HISTORY_POLICY, "revision_window_calendar_days": REVISION_DAYS,
            **{key: [row[key] for row in ordered] for key in
               ("date", "price", "sentiment", "sentiment_observed")}}


def preserve_multi_index(previous: dict, fresh: dict, as_of: date) -> dict:
    old = {row["code"]: row for row in previous.get("indexes", [])}
    result = []
    for row in fresh["indexes"]:
        prior = old.get(row["code"], {})
        result.append({**row, "daily": preserve_index_rows(prior.get("daily", []), row["daily"], as_of)})
    if set(old) - {row["code"] for row in result}:
        raise ValueError("Previously published index disappeared")
    return {**fresh, "history_policy": HISTORY_POLICY, "revision_window_calendar_days": REVISION_DAYS,
            "methodology": {**fresh["methodology"],
                "history": "Published observed rows older than the revision window are preserved; late backfills and new rows may be added. The revised artifact contains the latest recomputation. This is a publication vintage, not a point-in-time constituent reconstruction."},
            "indexes": result}


SPX_FIELDS = ("sentiment_cap_weighted", "sentiment_equal_weighted",
              "sentiment_coverage_market_cap", "sentiment_observed_tickers",
              "sentiment_coverage_tickers", "sentiment_unique_news_count")


def preserve_spx_rows(previous: list[dict], fresh: list[dict], as_of: date, *,
                      legacy_boundary: bool = False) -> list[dict]:
    """Keep historical sentiment/coverage together while allowing price corrections.
    The newest trading date remains provisional and agrees with the live heatmap.
    Do not freeze the first row of a legacy rolling window: older news was
    incorrectly mapped into that boundary by earlier builders.
    """
    old = row_map(previous)
    if legacy_boundary and old:
        old.pop(min(old))
    new = row_map(fresh)
    latest = max(new, default="")
    cutoff = cutoff_day(as_of)
    if not latest or (old and latest < max(old)):
        raise ValueError("Fresh SPX price window is empty or regressed")
    for day, prior in old.items():
        if day not in new:
            # A rolling price window or temporary provider gap must not erase
            # already published dates and their observed sentiment.
            new[day] = prior
            continue
        current = new[day]
        if (day != latest and finite(prior.get("sentiment_cap_weighted"))
                and (day < cutoff or not finite(current.get("sentiment_cap_weighted")))
                and all(field in prior for field in SPX_FIELDS)):
            current.update({field: prior[field] for field in SPX_FIELDS})
    return [new[day] for day in sorted(new)]
