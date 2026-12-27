from __future__ import annotations

import argparse
import hashlib
import json
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from market_sentiment.broad_transcripts import fulfill_broad_transcript
from market_sentiment.cli.build_v5_market import atomic_json, load_json
from market_sentiment.cli.fulfill_earnings_calls import (
    batch_targets,
    complete_call,
    coverage_summary,
    merge_artifact,
    rows,
    symbol_rows,
)
from market_sentiment.cli.fulfill_earnings_calls_fast import base_artifact, merge_sec_fields
from market_sentiment.edgar import fetch_earnings_evidence
from market_sentiment.earnings_store import merge_earnings, populated, read_earnings
from market_sentiment.finbert import FinBERT, SCORE_VERSION
from market_sentiment.retained_transcripts import recover_call, retained_candidates, separate_mismatches
from market_sentiment.free_transcripts import fulfill_public_transcript
from market_sentiment.v5_earnings import build_free_earnings_intelligence


def attempt_meta(attempts: dict[str, Any], symbol: str) -> dict[str, Any]:
    value = attempts.get(symbol)
    return value if isinstance(value, dict) else {}


def evidence_key(candidates) -> str:
    urls = sorted({c.url for c in candidates})
    return hashlib.sha256("\n".join([SCORE_VERSION, *urls]).encode()).hexdigest() if urls else ""


def plan_recovery(companies, directory, attempts, now):
    """Reopen a miss once for new evidence. Keep rescoring separate from missing-call attempts."""
    schedule = dict(attempts)
    legacy = []
    excluded = 0
    for company in companies:
        symbol = str(company["ticker"]).upper()
        path = directory / f"{symbol}.json"
        previous = read_earnings(path)
        artifact = separate_mismatches(symbol, previous)
        meta = attempt_meta(attempts, symbol)
        if artifact is not previous:
            excluded += len(previous["calls"]) - len(artifact["calls"])
            atomic_json(path, artifact)
            meta = {**meta, "complete": any(complete_call(c) for c in artifact["calls"])}
            attempts[symbol] = meta
        calls = [c for c in artifact.get("calls", []) if complete_call(c)]
        if any(c.get("score_version") == SCORE_VERSION for c in calls):
            continue
        candidates = list(retained_candidates(symbol, str(company.get("name") or ""), artifact))
        if calls:
            # Recompute only from the same document, never a substitute call.
            urls = {c.get("source_url") for c in calls}
            same = next((c for c in candidates if c.url in urls), None)
            last = str(meta.get("last_rescore_utc") or "")
            if same and (not last or last < (now - timedelta(days=7)).isoformat()):
                legacy.append((last, symbol, same))
        elif candidates and evidence_key(candidates) != meta.get("evidence_key"):
            schedule[symbol] = {**meta, "miss_streak": 0}
    return schedule, sorted(legacy, key=lambda row: row[:2]), excluded


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--public-root", default="apps/web/public")
    parser.add_argument("--batch-size", type=int, default=100)
    parser.add_argument("--batch-index", type=int, default=0)
    parser.add_argument("--priority-symbols", default="AAPL,MSFT,NVDA,AMZN,GOOGL,META,TSLA")
    parser.add_argument("--sec-days", type=int, default=550)
    parser.add_argument("--retry-cooldown-hours", type=int, default=1)
    parser.add_argument("--rescore-limit", type=int, default=12)
    args = parser.parse_args()
    if not 1 <= args.batch_size <= 500 or not 0 <= args.rescore_limit <= 100:
        parser.error("batch size must be 1..500 and rescore limit 0..100")

    public_root = Path(args.public_root)
    v5 = public_root / "data" / "v5"
    news_dir = v5 / "news"
    earnings_dir = v5 / "earnings"
    earnings_dir.mkdir(parents=True, exist_ok=True)
    attempts_path = v5 / "earnings_fulfillment_attempts.json"
    attempts_payload = load_json(attempts_path, {})
    if attempts_path.exists() and (
        not isinstance(attempts_payload, dict) or not isinstance(attempts_payload.get("symbols"), dict)
        or not all(isinstance(row, dict) for row in attempts_payload["symbols"].values())
    ):
        raise ValueError("Refusing to replace an unreadable earnings attempt ledger")
    attempts = attempts_payload.get("symbols", {})

    companies = symbol_rows(public_root)
    if not companies:
        raise RuntimeError("No extended-universe companies available for fulfillment")
    priority_symbols = [value.strip().upper() for value in args.priority_symbols.split(",") if value.strip()]
    now = datetime.now(timezone.utc)
    schedule, legacy, excluded = plan_recovery(companies, earnings_dir, attempts, now)
    targets = batch_targets(
        companies,
        earnings_dir,
        args.batch_size,
        priority_symbols,
        schedule,
        args.retry_cooldown_hours,
    )

    if not targets:
        # Keep search_progress and a current empty batch for workflow validation.
        print("No eligible incomplete calls")

    model: FinBERT | None = None
    results: list[dict[str, Any]] = []
    deadline = time.monotonic() + 85 * 60
    rescored = 0
    rescore_attempts = 0
    for _, symbol, candidate in legacy[:min(args.rescore_limit, args.batch_size - len(targets))]:
        if time.monotonic() >= deadline:
            break
        model = model or FinBERT()
        call = recover_call(candidate, model)
        rescore_attempts += 1
        path = earnings_dir / f"{symbol}.json"
        if call:
            atomic_json(path, merge_earnings(read_earnings(path), {"calls": [call]}))
            rescored += 1
        attempts[symbol] = {**attempt_meta(attempts, symbol), "last_rescore_utc": now.isoformat(),
                            "rescore_status": "corrected" if call else "source_unavailable_or_incomplete"}

    for index, company in enumerate(targets, 1):
        if time.monotonic() >= deadline:
            print(f"::warning::Saved progress after {len(results)} companies; remaining targets deferred")
            break
        symbol = str(company.get("ticker") or "").upper()
        name = str(company.get("name") or symbol)
        previous = attempt_meta(attempts, symbol)
        prior_attempts = int(previous.get("attempts") or 0)
        stage = 1 if prior_attempts <= 0 else 2 if prior_attempts == 1 else 3
        print(f"[TIER {stage} {index}/{len(targets)}] {symbol} {name}", flush=True)

        existing = read_earnings(earnings_dir / f"{symbol}.json")
        base = base_artifact(symbol, existing)
        news_payload = load_json(news_dir / f"{symbol}.json", {})
        news_rows = rows(news_payload.get("articles") if isinstance(news_payload, dict) else None)
        model = model or FinBERT()

        discovered_calls: list[dict[str, Any]] = []
        discovered_links: list[dict[str, Any]] = []
        sec_evidence: list[dict[str, Any]] = []

        sec_error = None
        broad_links = []
        search_path = "retained"
        retained = list(retained_candidates(symbol, name, existing))
        for candidate in retained[:2]:
            call = recover_call(candidate, model)
            if call:
                discovered_calls.append(call)
                break
        if not discovered_calls:
            broad_calls, broad_links = fulfill_broad_transcript(symbol, model=model)
            discovered_calls.extend(broad_calls)
            discovered_links.extend(broad_links)
            search_path += "+stockanalysis+marketbeat"

        # Tier 2: public search / retained-news transcript discovery.
        if stage >= 2 and not any(complete_call(call) for call in discovered_calls):
            public_calls, public_links = fulfill_public_transcript(symbol, name, news_rows, model=model)
            discovered_calls.extend(public_calls)
            discovered_links.extend(public_links)
            search_path += "+yahoo_motley_google"

        # Tier 3: SEC exhibit-level deep fallback. It is intentionally deferred so
        # slow EDGAR crawling cannot block the first full-market coverage pass.
        if stage >= 3 and not any(complete_call(call) for call in discovered_calls):
            end = datetime.now(timezone.utc).date()
            start = end.fromordinal(max(1, end.toordinal() - max(90, args.sec_days)))
            try:
                sec_evidence = fetch_earnings_evidence(symbol, start.isoformat(), end.isoformat())
            except (OSError, TimeoutError, ValueError) as exc:
                status = getattr(getattr(exc, "response", None), "status_code", None)
                sec_error = f"HTTP_{status}" if status else type(exc).__name__
                sec_evidence = []
            sec_base = build_free_earnings_intelligence(symbol, sec_evidence)
            base = merge_sec_fields(base, sec_base)
            discovered_calls.extend(rows(sec_base.get("calls")))
            discovered_links.extend(rows(sec_base.get("call_links")))
            search_path += "+sec_edgar"

        artifact = merge_artifact(base, discovered_calls, discovered_links)
        artifact.setdefault("methodology", {})
        artifact["methodology"]["fulfillment_stage"] = stage
        atomic_json(earnings_dir / f"{symbol}.json", artifact)

        calls = rows(artifact.get("calls"))
        complete = [call for call in calls if complete_call(call)]
        links = rows(artifact.get("call_links"))
        outcome = ("complete" if complete else "partial" if calls else
                   "link_only" if links else "no_structured_call")
        old_urls = {r.get("url") for r in rows(existing.get("call_links"))}
        progress = any(r.get("url") and r["url"] not in old_urls for r in links)
        old_scores = {c.get("source_url"): populated(c) for c in existing.get("calls", [])}
        progress |= any(populated(c) > old_scores.get(c.get("source_url"), set()) for c in calls)
        new_key = evidence_key(retained_candidates(symbol, name, artifact))
        result = {
            "outcome": outcome,
            "sec_error": sec_error,
            "new_evidence": progress,
            "symbol": symbol,
            "stage": stage,
            "structured_calls": len(calls),
            "complete_calls": len(complete),
            "call_links": len(rows(artifact.get("call_links"))),
            "broad_candidates": len(broad_links),
            "sec_evidence": len(sec_evidence),
            "search_path": search_path,
            "latest_source": str(complete[0].get("source") or "") if complete else "",
        }
        results.append(result)
        attempts[symbol] = {
            **previous,
            "evidence_key": new_key,
            "outcome": outcome,
            "miss_streak": 0 if progress or complete else int(previous.get("miss_streak", prior_attempts)) + 1,
            "attempts": prior_attempts + 1,
            "last_attempt_utc": datetime.now(timezone.utc).isoformat(),
            "complete": bool(complete),
            "latest_source": result["latest_source"],
            "broad_candidates": result["broad_candidates"],
            "last_stage": stage,
            "search_path": search_path,
        }
        print(
            f"[TIER RESULT] {symbol} stage={stage} complete={len(complete)} "
            f"broad={len(broad_links)} sec={len(sec_evidence)} source={result['latest_source'] or '-'}",
            flush=True,
        )

    if results or rescore_attempts or excluded:
        atomic_json(attempts_path, {
            **attempts_payload,
            "schema_version": 3,
            "updated_at_utc": datetime.now(timezone.utc).isoformat(),
            "symbols": attempts,
        })
    coverage = coverage_summary(companies, earnings_dir)
    attempted_once = sum(1 for company in companies if int(attempt_meta(attempts, str(company.get("ticker") or "").upper()).get("attempts") or 0) >= 1)
    attempted_twice = sum(1 for company in companies if int(attempt_meta(attempts, str(company.get("ticker") or "").upper()).get("attempts") or 0) >= 2)
    attempted_thrice = sum(1 for company in companies if int(attempt_meta(attempts, str(company.get("ticker") or "").upper()).get("attempts") or 0) >= 3)
    coverage["search_progress"] = {
        "tier1_attempted": attempted_once,
        "tier2_attempted": attempted_twice,
        "tier3_attempted": attempted_thrice,
    }
    atomic_json(v5 / "earnings_coverage.json", coverage)
    atomic_json(v5 / "earnings_fulfillment_status.json", {
        "schema_version": 5,
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "batch_index": args.batch_index,
        "batch_size": args.batch_size,
        "source_policy": "free_public_only",
        "tier_policy": {
            "tier1": ["Stock Analysis / Quartr", "MarketBeat"],
            "tier2": ["Yahoo/Motley Fool public", "Google public discovery"],
            "tier3": ["SEC EDGAR exhibits"],
        },
        "results": results,
        "issuer_mismatches_excluded": excluded,
        "rescore": {"version": SCORE_VERSION, "attempted": rescore_attempts, "corrected": rescored},
        "deferred": len(targets) - len(results),
        "coverage": {
            "company_count": coverage["company_count"],
            "complete_company_count": coverage["complete_company_count"],
            "complete_coverage_rate": coverage["complete_coverage_rate"],
            "search_progress": coverage["search_progress"],
        },
    })
    print(f"SOURCE AUDIT | excluded={excluded} rescored={rescored}/{rescore_attempts} "
          f"sec_errors={sum(1 for r in results if r['sec_error'])}")
    successful = sum(1 for row in results if int(row["complete_calls"]) > 0)
    print(
        f"TIERED SWEEP OK | targets={len(results)} complete_in_batch={successful} "
        f"market_complete={coverage['complete_company_count']}/{coverage['company_count']} "
        f"coverage={coverage['complete_coverage_rate']:.1%} "
        f"tier1={attempted_once} tier2={attempted_twice} tier3={attempted_thrice}"
    )


if __name__ == "__main__":
    main()
