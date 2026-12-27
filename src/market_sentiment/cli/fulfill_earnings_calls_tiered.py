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
    update_universe_earnings,
    validate_coverage_change,
    _parse_iso,
)
from market_sentiment.cli.fulfill_earnings_calls_fast import base_artifact, merge_sec_fields
from market_sentiment.edgar import fetch_earnings_evidence, sec_batch_status
from market_sentiment.earnings_store import populated, read_earnings
from market_sentiment.finbert import FinBERT, SCORE_VERSION
from market_sentiment.retained_transcripts import recover_call, retained_candidates, separate_mismatches
from market_sentiment.free_transcripts import fulfill_public_transcript
from market_sentiment.v5_earnings import build_free_earnings_intelligence


def attempt_meta(attempts: dict[str, Any], symbol: str) -> dict[str, Any]:
    value = attempts.get(symbol)
    return value if isinstance(value, dict) else {}


def evidence_key(candidates) -> str:
    urls = sorted({c.url for c in candidates})
    return hashlib.sha256("\n".join([SCORE_VERSION, "issuer-qa-v2", *urls]).encode()).hexdigest() if urls else ""


QUARANTINE = ("issuer_mismatch_calls", "issuer_mismatch_links", "invalid_section_calls")


def audit_sources(symbol, artifact, counts):
    checked = separate_mismatches(symbol, artifact)
    if checked is not artifact:
        for key in QUARANTINE:
            counts[key] += len(checked.get(key, [])) - len(artifact.get(key, []))
        checked["updated_at_utc"] = datetime.now(timezone.utc).isoformat()
    return checked


def document_key(url):
    return hashlib.sha256(url.encode("utf-8")).hexdigest()


def plan_recovery(companies, directory, attempts, now, priority_symbols=()):
    """Queue one eligible legacy document per issuer, independent of the missing-call ledger."""
    schedule = dict(attempts)
    legacy = []
    excluded = dict.fromkeys(QUARANTINE, 0)
    ranks = {s: i for i, s in enumerate(priority_symbols)}
    for company in companies:
        symbol = str(company["ticker"]).upper()
        path = directory / f"{symbol}.json"
        previous = read_earnings(path)
        artifact = audit_sources(symbol, previous, excluded)
        meta = attempt_meta(attempts, symbol)
        calls = [c for c in artifact.get("calls", []) if complete_call(c)]
        if artifact is not previous:
            atomic_json(path, artifact)
            if len(previous.get("calls", [])) != len(artifact.get("calls", [])):
                meta = {**meta, "complete": bool(calls)}
                if not calls:
                    meta.update(miss_streak=0, latest_source="")
                attempts[symbol] = schedule[symbol] = meta
        urls = {c.get("source_url") for c in calls if c.get("score_version") != SCORE_VERSION}
        if calls and not urls:
            continue
        candidates = list(retained_candidates(symbol, str(company.get("name") or ""), artifact))
        if not calls:
            if candidates and evidence_key(candidates) != meta.get("evidence_key"):
                schedule[symbol] = {**meta, "miss_streak": 0}
            continue

        # One inaccessible URL must not block the next quarter or an unrelated document.
        history = meta.get("rescore_documents", {})
        options = []
        for candidate in candidates:
            if candidate.url not in urls:
                continue
            record = history.get(document_key(candidate.url), {})
            last = _parse_iso(record.get("at")) if record.get("version") == SCORE_VERSION else None
            if last and now - timedelta(days=7) < last <= now + timedelta(minutes=5):
                continue
            options.append((last.isoformat() if last else "", candidate))
        if options:
            last, candidate = min(options, key=lambda row: row[0])
            legacy.append((last, symbol, candidate))
    legacy.sort(key=lambda row: (row[0], ranks.get(row[1], len(ranks)), row[1]))
    return schedule, legacy, excluded


def allocate_batch(targets, legacy, batch_size, rescore_limit):
    """Reserve a fifth of a busy batch, then lend unused capacity to either queue."""
    reserve = min(max(1, batch_size // 5), batch_size - 1) if targets else 0
    count = min(len(legacy), rescore_limit, max(reserve, batch_size - len(targets)))
    return targets[:batch_size - count], legacy[:count]


def rescore_document(path, candidate, model):
    call = recover_call(candidate, model)
    if not call:
        return False
    previous = read_earnings(path)
    if (call.get("source_url") != candidate.url or call.get("score_version") != SCORE_VERSION
            or not complete_call(call) or not any(
                c.get("source_url") == candidate.url and complete_call(c)
                and c.get("score_version") != SCORE_VERSION for c in previous["calls"])):
        raise ValueError(f"Unexpected rescore document or model for {path.stem}")
    if call.get("transcript_text_redistributed") or any(t.get("text") for t in call.get("turns", [])):
        raise ValueError("Rescore contains transcript text")
    merged = merge_artifact(previous, [call], [])
    if separate_mismatches(path.stem, merged) is not merged:
        return False
    atomic_json(path, merged)
    saved = read_earnings(path)
    if not any(c.get("source_url") == candidate.url and c.get("score_version") == SCORE_VERSION
               and c.get("summary") == call["summary"] for c in saved["calls"]):
        raise ValueError(f"Rescore was not persisted for {path.stem}")
    return True


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--public-root", default="apps/web/public")
    parser.add_argument("--batch-size", type=int, default=100)
    parser.add_argument("--batch-index", type=int, default=0)
    parser.add_argument("--priority-symbols", default="AAPL,MSFT,NVDA,AMZN,GOOGL,META,TSLA")
    parser.add_argument("--sec-days", type=int, default=550)
    parser.add_argument("--retry-cooldown-hours", type=int, default=1)
    parser.add_argument("--rescore-limit", type=int, default=100)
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
    schedule, legacy, excluded = plan_recovery(companies, earnings_dir, attempts, now, priority_symbols)
    targets = batch_targets(
        companies,
        earnings_dir,
        args.batch_size,
        priority_symbols,
        schedule,
        args.retry_cooldown_hours,
    )

    targets, rescore_queue = allocate_batch(targets, legacy, args.batch_size, args.rescore_limit)
    if not targets:
        # Keep search_progress and a current empty batch for workflow validation.
        print("No eligible incomplete calls")

    model: FinBERT | None = None
    results: list[dict[str, Any]] = []
    deadline = time.monotonic() + 85 * 60
    rescored = 0
    rescore_results = []
    for _, symbol, candidate in rescore_queue:
        if time.monotonic() >= deadline:
            break
        model = model or FinBERT()
        corrected = rescore_document(earnings_dir / f"{symbol}.json", candidate, model)
        rescored += int(corrected)
        key = document_key(candidate.url)
        status = "corrected" if corrected else "source_unavailable_or_incomplete"
        previous = attempt_meta(attempts, symbol)
        record = {"at": now.isoformat(), "version": SCORE_VERSION, "status": status}
        attempts[symbol] = {**previous, "last_rescore_utc": now.isoformat(), "rescore_status": status,
                            "rescore_documents": {**previous.get("rescore_documents", {}), key: record}}
        rescore_results.append({"symbol": symbol, "document": key, "status": status})
        print(f"[RESCORE] {symbol} {status}", flush=True)
    rescore_attempts = len(rescore_results)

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

        sec_error = sec_skipped = None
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
            sec_skipped = sec_batch_status()["circuit_open"]
            if not sec_skipped:
                try:
                    sec_evidence = fetch_earnings_evidence(symbol, start.isoformat(), end.isoformat())
                    sec_error = next((r["sec_error"] for r in sec_evidence if r.get("sec_error")), None)
                except (OSError, ValueError) as exc:
                    status = getattr(getattr(exc, "response", None), "status_code", None)
                    sec_error = f"HTTP_{status}" if status else type(exc).__name__
            # Preserve the independent public EPS calendar even when EDGAR is unavailable.
            sec_base = build_free_earnings_intelligence(symbol, sec_evidence)
            base = merge_sec_fields(base, sec_base)
            discovered_calls.extend(rows(sec_base.get("calls")))
            discovered_links.extend(rows(sec_base.get("call_links")))
            search_path += "+sec_deferred" if sec_skipped else "+sec_edgar"

        artifact = merge_artifact(base, discovered_calls, discovered_links)
        artifact = audit_sources(symbol, artifact, excluded)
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
            "sec_skipped": sec_skipped,
            "newly_complete": bool(complete) and not any(complete_call(c) for c in existing.get("calls", [])),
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

    if results or rescore_attempts or any(excluded.values()):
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
    validate_coverage_change(v5 / "earnings_coverage.json", coverage)
    universe_path = v5 / "universe.json"
    if universe_path.is_file():
        universe = json.loads(universe_path.read_text(encoding="utf-8"))
        update_universe_earnings(universe, coverage)
        atomic_json(universe_path, universe)
    atomic_json(v5 / "earnings_coverage.json", coverage)
    atomic_json(v5 / "earnings_fulfillment_status.json", {
        "schema_version": 6,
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
        "issuer_mismatches_excluded": excluded["issuer_mismatch_calls"],
        "issuer_links_excluded": excluded["issuer_mismatch_links"],
        "invalid_sections_excluded": excluded["invalid_section_calls"],
        "newly_complete": sum(r["newly_complete"] for r in results),
        "sec": {**sec_batch_status(), "skipped": sum(bool(r["sec_skipped"]) for r in results),
                "companies_with_evidence": sum(bool(r["sec_evidence"]) for r in results)},
        "rescore": {"version": SCORE_VERSION, "attempted": rescore_attempts, "corrected": rescored,
                    "eligible_companies": len(legacy), "results": rescore_results},
        "deferred": len(targets) - len(results) + len(rescore_queue) - rescore_attempts,
        "coverage": {
            "company_count": coverage["company_count"],
            "complete_company_count": coverage["complete_company_count"],
            "complete_coverage_rate": coverage["complete_coverage_rate"],
            "search_progress": coverage["search_progress"],
        },
    })
    print(f"SEC BATCH | {sec_batch_status()}", flush=True)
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
