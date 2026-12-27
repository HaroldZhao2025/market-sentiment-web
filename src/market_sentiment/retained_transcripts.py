"""Recheck first-party identifiers before reusing free transcript evidence."""
from __future__ import annotations

import re
from urllib.parse import unquote, urlparse

from . import broad_transcripts as broad
from . import free_transcripts as public
from .earnings_store import complete_call
from .finbert import SCORE_VERSION
from .transcript_checks import explicit_tickers, issuer_matches, issuer_tickers, ticker_slug


def conflicting_issuer(symbol: str, title: str, url: str) -> bool:
    try:
        parsed = urlparse(url)
    except ValueError:
        # Unreadable URLs are ineligible for reuse, not proof of an issuer mismatch.
        return False
    path = unquote(parsed.path)
    allowed = issuer_tickers(symbol)
    if parsed.hostname == "stockanalysis.com":
        match = re.match(r"^/stocks/([\w.-]+)/transcripts/", path)
        if match and ticker_slug(match.group(1)) not in allowed:
            return True
    # Only an explicit, unambiguous ticker can disqualify a retained match.
    for text in (title, path.rstrip("/").split("/")[-1].upper()):
        codes = explicit_tickers(text)
        if len(codes) == 1 and codes.isdisjoint(allowed):
            return True
    return False


def _footer_only_qa(call: dict) -> bool:
    # Some legacy articles treated the publisher's disclaimer, ad and quote
    # card as the entire Q&A. Do not infer a missing section from brevity.
    qa = [str(t.get("speaker") or "").strip().lower() for t in (call.get("turns") or [])
          if isinstance(t, dict) and t.get("section") == "qa"]
    return (len(qa) >= 2 and qa[0] == "disclaimer" and qa[1] in {"unlocked", "up next"}
            and all(re.fullmatch(r".+\([a-z]{1,6}\)", speaker) for speaker in qa[2:]))


def separate_mismatches(symbol: str, artifact: dict) -> dict:
    links = artifact.get("call_links", [])
    titles = {row.get("url"): str(row.get("title") or "") for row in links}
    kept, excluded, invalid = [], [], []
    for call in artifact.get("calls", []):
        url = str(call.get("source_url") or "")
        title = titles.get(url, "")
        if (call.get("source_type") == "free_public_transcript"
                and conflicting_issuer(symbol, title, url)):
            excluded.append(call)
        elif call.get("source_type") == "free_public_transcript" and _footer_only_qa(call):
            invalid.append(call)
        else:
            kept.append(call)
    bad_urls = {c.get("source_url") for c in [*artifact.get("issuer_mismatch_calls", []), *excluded]
                if c.get("source_url")}
    kept_links, bad_links = [], []
    for row in links:
        url = str(row.get("url") or "")
        title = str(row.get("title") or "")
        if url in bad_urls or (public._looks_like_transcript(title) and conflicting_issuer(symbol, title, url)):
            bad_links.append(row)
        else:
            kept_links.append(row)
    if not (excluded or invalid or bad_links):
        return artifact
    result = {**artifact, "calls": kept, "call_links": kept_links}
    for key, rows in (("issuer_mismatch_calls", excluded), ("invalid_section_calls", invalid),
                      ("issuer_mismatch_links", bad_links)):
        if rows:
            archive = list(artifact.get(key, []))
            for row in rows:
                if row not in archive:
                    archive.append(row)
            result[key] = archive
    return result


def retained_candidates(symbol: str, name: str, artifact: dict):
    """Follow only issuer-matched direct transcript URLs, never search or webcast URLs."""
    links = artifact.get("call_links", [])
    by_url = {link.get("url"): link for link in links}
    seen = {c.get("source_url") for c in artifact.get("calls", [])
            if c.get("score_version") == SCORE_VERSION and complete_call(c)}
    for item in [*artifact.get("calls", []), *links]:
        url = str(item.get("source_url") or item.get("url") or "")
        if not url or url in seen:
            continue
        seen.add(url)
        link = by_url.get(url, {})
        title = str(link.get("title") or "")
        if conflicting_issuer(symbol, title, url):
            continue
        try:
            parsed = urlparse(url)
        except ValueError:
            continue
        if parsed.scheme != "https" or parsed.username or parsed.netloc not in (
            "www.fool.com", "fool.com", "finance.yahoo.com", "stockanalysis.com", "www.marketbeat.com"
        ):
            continue
        source = str(item.get("source") or link.get("source") or parsed.netloc)
        stamp = str(item.get("date") or link.get("ts") or "")
        stored = not title and item.get("source_type") == "free_public_transcript" and item.get("source_url")
        if parsed.netloc == "stockanalysis.com":
            if broad._report_path(symbol, url):
                yield broad.BroadCandidate(url, title, source, stamp, symbol)
        elif parsed.netloc == "www.marketbeat.com":
            if broad._report_path(symbol, url) and (
                stored or title == f"{ticker_slug(symbol)} Earnings Call Transcript"
                or issuer_matches(symbol, name, title, url)
            ):
                yield broad.BroadCandidate(url, title, source, stamp, symbol)
        elif (public._looks_like_transcript(title) or (stored and "/earnings/call-transcripts/" in parsed.path)
              or (parsed.netloc == "finance.yahoo.com" and stored)):
            if issuer_matches(symbol, name, title, url):
                yield public.TranscriptCandidate(url, title, source, stamp, symbol, name)


def recover_call(candidate, model) -> dict | None:
    if isinstance(candidate, broad.BroadCandidate):
        parsed = broad.extract_broad_transcript(candidate)
        call = broad.score_broad_transcript(parsed, model) if parsed else None
    else:
        parsed = public.extract_public_transcript(candidate)
        call = public.score_public_transcript(parsed, model) if parsed else None
    return call if call and complete_call(call) else None
