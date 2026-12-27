"""Conservative issuer and section checks shared by public transcript sources."""
from __future__ import annotations

import re
from urllib.parse import unquote, urlparse

from bs4 import BeautifulSoup, ParserRejectedMarkup


def parse_page(content: bytes, parser: str = "lxml") -> BeautifulSoup | None:
    if not content:
        return None
    try:
        return BeautifulSoup(content, parser)
    except (ParserRejectedMarkup, ValueError, LookupError):
        return None


def ticker_slug(symbol: str) -> str:
    return re.sub(r"[./\s]+", "-", symbol.upper().strip())


def explicit_tickers(text: str) -> set[str]:
    tokens = re.findall(r"\((?:(?i:NYSE|NASDAQ|AMEX)\s*:\s*)?([A-Z]{1,6}(?:[. -][A-Z])?)\)", text)
    return {ticker_slug(t) for t in tokens if not re.fullmatch(
        r"CEO|CFO|EPS|GAAP|USD|ADR|REIT|CLASS[. -][A-Z]", t
    )}


# Different listed classes can report the same issuer-level call. Do not
# infer relationships from similar ticker prefixes (e.g. A and AA).
_SHARE_CLASSES = ({"Z", "ZG"}, {"GOOG", "GOOGL"}, {"NWS", "NWSA"}, {"FOX", "FOXA"})


def issuer_tickers(symbol: str) -> set[str]:
    ticker = ticker_slug(symbol)
    return next((codes for codes in _SHARE_CLASSES if ticker in codes), {ticker})


def issuer_matches(symbol: str, name: str, title: str, url: str = "") -> bool:
    ticker = ticker_slug(symbol)
    if not ticker:
        return False
    try:
        slug = unquote(urlparse(url).path).rstrip("/").split("/")[-1]
    except ValueError:
        return False
    # Ticker-bearing search titles and URL slugs must agree, even when one
    # of them explicitly includes the requested ticker.
    explicit = explicit_tickers(title) | explicit_tickers(slug.upper())
    symbols = issuer_tickers(ticker)
    if explicit:
        return explicit <= symbols
    # Common words such as "on" and "it" occur in unrelated URL slugs.
    # Accept a bare ticker only in its earnings headline position.
    codes = "|".join(re.escape(t).replace(r"\-", r"[. -]") for t in sorted(symbols))
    label_pattern = r"\b(?:" + codes + r")(?=[ -]+(?:Q[1-4]\b|FY[ -]?20\d\d\b|Earnings Call\b))"
    # Linkless historical records need a separate issuer match on the
    # downloaded headline before scoring, including single-letter classes.
    if ((len(ticker) >= 2 and re.search(label_pattern, title))
            or ((len(ticker) >= 3 or not title) and re.search(label_pattern, slug, re.I))):
        return True
    company = re.split(r"\b(?:inc|corp|corporation|ltd|plc|class|holdings?|company)\b", name, flags=re.I)[0]
    words = re.findall(r"\w+", company.lower())[:3]
    label = " ".join(words)
    return len(label) >= 4 and f" {label} " in " " + " ".join(re.findall(r"\w+", title.lower())) + " "


def starts_qa(text: str) -> bool:
    line = " ".join(text.lower().replace("’", "'").split())
    qa = r"(?:questions?[- ](?:and|&)[- ]answers?|q\s*&\s*a)"
    if re.fullmatch(qa + r"(?: session| section| portion| period)?[:.]?", line):
        return True
    if re.search(r"\b(?:will follow|after (?:the |our )?(?:prepared |opening )?remarks|at the end|later on)\b", line):
        return False
    if re.search(r"\bfirst question (?:today )?(?:comes |is |will come |will be )?(?:in |on the line )?from\b", line):
        return True
    if re.search(r"\b" + qa + r" (?:period|session|portion) will now begin\b", line):
        return True
    if "limit" in line and "question" in line and re.search(r"\bwe(?:'ll| will) go first to\b", line):
        return True
    return bool(re.search(
        r"\b(?:(?:we'll|we will|let's|we can|we are|we're|i'll|i will) now |now,? (?:we'll |we will |let's )?)"
        r"(?:open (?:(?:up )?(?:the )?(?:call|lines?|floor|it) (?:up )?)?(?:for|to) (?:questions|(?:a |the |our )?" + qa + r")|"
        r"(?:take|be taking|ready to take) (?:your )?questions|(?:going to )?take (?:our|the) first question|"
        r"(?:begin|start|move (?:on )?(?:to|into)|enter) (?:the |our )?" + qa + r")\b", line
    ))
