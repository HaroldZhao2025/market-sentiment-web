"""Recheck first-party identifiers before reusing free transcript evidence."""
from __future__ import annotations

import re
from urllib.parse import unquote, urlparse

from . import broad_transcripts as broad
from . import free_transcripts as public
from .earnings_store import complete_call
from .finbert import SCORE_VERSION
from .transcript_checks import issuer_matches, ticker_slug


def conflicting_issuer(symbol: str, title: str, url: str) -> bool:
    try:
        path = unquote(urlparse(url).path)
    except ValueError:
        return True
    # Only an explicit, unambiguous ticker can disqualify a retained match.
    for text in (title, path.upper()):
        codes = re.findall(r"\((?:(?:NYSE|NASDAQ|AMEX)\s*:\s*)?([A-Z]{1,6}(?:[. -][A-Z])?)\)", text)
        if len(codes) == 1 and not re.fullmatch(r"Q[1-4]|CEO|CFO|EPS|GAAP|USD|ADR|REIT", codes[0]):
            if ticker_slug(codes[0]) != ticker_slug(symbol):
                return True
    return False


def separate_mismatches(symbol: str, artifact: dict) -> dict:
    links = artifact.get("call_links", [])
    titles = {row.get("url"): str(row.get("title") or "") for row in links}
    kept, excluded = [], []
    for call in artifact.get("calls", []):
        url = str(call.get("source_url") or "")
        title = titles.get(url, "")
        if (call.get("source_type") == "free_public_transcript"
                and conflicting_issuer(symbol, title, url)):
            excluded.append(call)
        else:
            kept.append(call)
    if not excluded:
        return artifact
    # Retain the entire evidence for audit, outside the scored call list.
    return {**artifact, "calls": kept,
            "issuer_mismatch_calls": [*artifact.get("issuer_mismatch_calls", []), *excluded]}


def retained_candidates(symbol: str, name: str, artifact: dict):
    """Follow only issuer-matched direct transcript URLs, never search or webcast URLs."""
    links = artifact.get("call_links", [])
    by_url = {link.get("url"): link for link in links}
    seen = set()
    for item in [*artifact.get("calls", []), *links]:
        url = str(item.get("source_url") or item.get("url") or "")
        if not url or url in seen or item.get("score_version") == SCORE_VERSION:
            continue
        seen.add(url)
        link = by_url.get(url, {})
        title = str(link.get("title") or "")
        if conflicting_issuer(symbol, title, url):
            continue
        parsed = urlparse(url)
        if parsed.scheme != "https" or parsed.username or parsed.netloc not in (
            "www.fool.com", "fool.com", "finance.yahoo.com", "stockanalysis.com", "www.marketbeat.com"
        ):
            continue
        source = str(item.get("source") or link.get("source") or parsed.netloc)
        stamp = str(item.get("date") or link.get("ts") or "")
        if parsed.netloc == "stockanalysis.com":
            if parsed.path.startswith(f"/stocks/{ticker_slug(symbol).lower()}/transcripts/"):
                yield broad.BroadCandidate(url, title, source, stamp)
        elif parsed.netloc == "www.marketbeat.com":
            if parsed.path.startswith("/earnings/reports/") and (
                title == f"{ticker_slug(symbol)} Earnings Call Transcript"
                or issuer_matches(symbol, name, title, url)
            ):
                yield broad.BroadCandidate(url, title, source, stamp)
        elif (public._looks_like_transcript(title) or "/earnings/call-transcripts/" in parsed.path):
            if issuer_matches(symbol, name, title, url):
                yield public.TranscriptCandidate(url, title, source, stamp)


def recover_call(candidate, model) -> dict | None:
    if isinstance(candidate, broad.BroadCandidate):
        parsed = broad.extract_broad_transcript(candidate)
        call = broad.score_broad_transcript(parsed, model) if parsed else None
    else:
        parsed = public.extract_public_transcript(candidate)
        call = public.score_public_transcript(parsed, model) if parsed else None
    return call if call and complete_call(call) else None
