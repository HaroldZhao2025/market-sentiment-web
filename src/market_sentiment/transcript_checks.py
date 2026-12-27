"""Conservative issuer and section checks shared by public transcript sources."""
from __future__ import annotations

import re
from urllib.parse import unquote, urlparse


def ticker_slug(symbol: str) -> str:
    return re.sub(r"[./\s]+", "-", symbol.upper().strip())


def issuer_matches(symbol: str, name: str, title: str, url: str = "") -> bool:
    ticker = ticker_slug(symbol)
    if not ticker:
        return False
    # A search result can match a news keyword but explicitly name a different issuer.
    explicit = re.findall(r"\((?:(?:NYSE|NASDAQ|AMEX)\s*:\s*)?([A-Z]{1,6}(?:[. -][A-Z])?)\)", title)
    if explicit:
        return ticker in {ticker_slug(t) for t in explicit}
    try:
        slug = unquote(urlparse(url).path).replace("-", " ")
    except ValueError:
        return False
    if len(ticker) >= 2 and re.search(r"\b" + re.escape(ticker).replace(r"\-", r"[. -]") + r"\b", title):
        return True
    if len(ticker) >= 2 and re.search(r"\b" + re.escape(ticker.replace("-", " ")) + r"\b", slug, re.I):
        return True
    company = re.split(r"\b(?:inc|corp|corporation|ltd|plc|class|holdings?|company)\b", name, flags=re.I)[0]
    words = re.findall(r"\w+", company.lower())[:3]
    label = " ".join(words)
    return len(label) >= 4 and f" {label} " in " " + " ".join(re.findall(r"\w+", title.lower())) + " "


def starts_qa(text: str) -> bool:
    line = " ".join(text.lower().replace("’", "'").split())
    qa = r"(?:questions?[- ](?:and|&)[- ]answers?|q\s*&\s*a)"
    if re.fullmatch(qa + r"(?: session| section| portion)?[:.]?", line):
        return True
    if re.search(r"\b(?:(?:our|the|your) )?first question (?:comes|is|will come|today comes) (?:in |on the line )?from\b", line):
        return True
    if re.search(r"\b(?:will follow|after (?:the |our )?(?:prepared |opening )?remarks|at the end)\b", line):
        return False
    return bool(re.search(
        r"\b(?:(?:we'll|we will|let's|we can|we are|we're|i'll|i will) now |now (?:we'll |we will |let's )?)"
        r"(?:open (?:up )?(?:the )?(?:call|lines?|floor) (?:up )?(?:for|to) questions|"
        r"take (?:your )?questions|(?:begin|start|move (?:on )?to|enter) (?:the |our )?" + qa + r")\b", line
    ))
