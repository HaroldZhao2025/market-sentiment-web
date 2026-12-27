"""Free SEC submissions and bounded exhibit retrieval, shared by both refresh jobs."""
from __future__ import annotations

import json
import os
import re
import time
from collections import Counter
from datetime import date
from functools import lru_cache
from pathlib import Path
from threading import Lock
from urllib.parse import urljoin

import pandas as pd
import requests
from bs4 import BeautifulSoup

from .transcript_checks import ticker_slug

TICKER_FILE = "https://www.sec.gov/files/company_tickers.json"
SUBMISSIONS = "https://data.sec.gov/submissions/"
ARCHIVES = "https://www.sec.gov/Archives/edgar/data/"
MAX_EXHIBIT_BYTES = 5_000_000

RELEASE_TERMS = (
    "earnings release",
    "press release",
    "results of operations",
    "financial results",
    "quarterly results",
)
PRESENTATION_TERMS = (
    "presentation",
    "investor presentation",
    "earnings presentation",
    "slides",
    "slide deck",
)
WEBCAST_TERMS = (
    "webcast",
    "replay",
    "conference call",
    "earnings call",
    "investor call",
)


def _user_agent() -> str:
    """SEC asks for project identification and a contact. Never log this header."""
    configured = os.getenv("SEC_UA", "").strip()
    if configured:
        return configured if configured.isascii() and configured.isprintable() and "@" in configured else ""
    try:
        readme = (Path(__file__).resolve().parents[2] / "README.md").read_text(encoding="utf-8")
    except (OSError, UnicodeError):
        return ""
    owner = re.search(r"\*\*HaroldZhao2025\*\* \(([\w.+-]+@[\w.-]+\.\w+)\)", readme, re.ASCII)
    return f"market-sentiment-web/1.0 {owner[1]}" if owner else ""


class SecCircuitOpen(OSError):
    """No request was sent. The source is unavailable for the rest of this sweep."""


class _Access:
    # Each production sweep runs in its own process. Serialize requests across
    # both SEC domains, allowing at most five starts per second (SEC limit 10).
    def __init__(self):
        self.session = requests.Session()
        self.lock = Lock()
        self.agent = _user_agent()
        self.next_start = 0.0
        self.sent = 0
        self.http_errors = Counter()
        self.failures = Counter()
        self.blocked = None
        self.blocked_at = None

    def get(self, url: str):
        with self.lock:
            if not self.agent:
                self.blocked = "SEC_UA_UNCONFIGURED"
            if self.blocked:
                raise SecCircuitOpen(self.blocked)
            delay = self.next_start - time.monotonic()
            if delay > 0:
                time.sleep(delay)
            self.next_start = time.monotonic() + 0.2
            self.sent += 1
            source = ("tickers" if url == TICKER_FILE else
                      "submissions" if url.startswith(SUBMISSIONS) else "archive")
            try:
                response = self.session.get(
                    url, timeout=(4, 10), allow_redirects=False,
                    headers={"User-Agent": self.agent, "Accept-Encoding": "gzip, deflate"},
                )
                if response.status_code != 200:
                    raise requests.HTTPError(response=response)
                header = response.content[:1024].lower()
                if b"request rate threshold exceeded" in header or b"undeclared automated tool" in header:
                    self.blocked = "SEC_ACCESS_DENIED"
                    raise ValueError(self.blocked)
                if source != "archive" and not header.lstrip().startswith(b"{"):
                    raise ValueError("SEC endpoint did not return JSON")
            except (OSError, ValueError) as exc:
                status = getattr(getattr(exc, "response", None), "status_code", None)
                if status:
                    self.http_errors[str(status)] += 1
                self.failures[source] += 1
                if status in (401, 403, 429) or self.failures[source] >= 3:
                    self.blocked = self.blocked or (f"HTTP_{status}" if status else type(exc).__name__)
                if self.blocked:
                    self.blocked_at = source
                raise
            self.failures[source] = 0
            return response


_ACCESS = _Access()


def sec_batch_status() -> dict:
    return {"requests": _ACCESS.sent, "http_errors": dict(_ACCESS.http_errors),
            "circuit_open": _ACCESS.blocked, "blocked_at": _ACCESS.blocked_at}


def _get(url: str):
    return _ACCESS.get(url)


def _read_object(url: str) -> dict:
    data = json.loads(_get(url).content)
    if not isinstance(data, dict) or not data:
        raise ValueError("Invalid EDGAR JSON")
    return data


@lru_cache(maxsize=1)
def _ticker_ciks() -> dict[str, set[int]]:
    mapping: dict[str, set[int]] = {}
    for row in _read_object(TICKER_FILE).values():
        if not isinstance(row, dict) or not isinstance(row.get("ticker"), str):
            raise ValueError("Invalid EDGAR ticker mapping")
        cik = str(row.get("cik_str"))
        if not re.fullmatch(r"[0-9]{1,10}", cik) or int(cik) <= 0:
            raise ValueError("Invalid EDGAR CIK")
        mapping.setdefault(ticker_slug(row["ticker"]), set()).add(int(cik))
    return mapping


def _filings(ticker: str, start: date, end: date) -> list[dict]:
    symbol = ticker_slug(ticker)
    ciks = _ticker_ciks().get(symbol)
    if not ciks:
        return []
    if len(ciks) != 1:
        raise ValueError("Ambiguous SEC issuer")
    cik = next(iter(ciks))
    data = _read_object(f"{SUBMISSIONS}CIK{cik:010d}.json")
    tickers = data.get("tickers")
    if (str(data.get("cik")) not in {str(cik), f"{cik:010d}"} or not isinstance(tickers, list)
            or symbol not in {ticker_slug(t) for t in tickers if isinstance(t, str)}):
        raise ValueError("SEC submissions issuer mismatch")
    filings = data.get("filings")
    recent = filings.get("recent") if isinstance(filings, dict) else None
    keys = ("form", "filingDate", "accessionNumber", "items", "primaryDocDescription")
    if not isinstance(recent, dict) or not all(isinstance(recent.get(k), list) for k in keys):
        raise ValueError("Invalid EDGAR filings")
    rows = []
    for form, filed, accession, items, description in zip(*(recent[key] for key in keys), strict=True):
        if form not in ("8-K", "6-K", "10-Q", "10-K"):
            continue
        if not start <= date.fromisoformat(str(filed)) <= end:
            continue
        if not re.fullmatch(r"[0-9]{10}-[0-9]{2}-[0-9]{6}", str(accession)):
            raise ValueError("Invalid EDGAR accession")
        earnings = bool(re.search(r"earnings|results|transcript", str(description), re.I))
        if form == "8-K" and "2.02" not in re.split(r"[,\s]+", str(items)) and not earnings:
            continue
        folder = f"{ARCHIVES}{cik}/{accession.replace('-', '')}/"
        url = f"{folder}{accession}-index.htm"
        title = f"{form} - {data.get('name') or symbol}"
        rows.append({
            "ts": f"{filed}T00:00:00+00:00", "title": title, "url": url, "source": "SEC EDGAR",
            "document_type": "filing", "filing_title": title, "filing_url": url,
            "sec_form_type": form, "text": "", "public_links": [],
        })
    return sorted(rows, key=lambda r: r["ts"], reverse=True)[:16]


def _classify_document(description: str, doc_type: str, text: str = "") -> str:
    label = description.lower()
    opening = text[:2500].lower()
    haystack = f"{label} {opening}"
    # Press releases frequently advertise a future transcript or Q&A. Require
    # transcript-specific evidence before passing a document to the scorer.
    dialogue = re.search(r"\boperator(?:[ \t]*[:.\n]| +(welcome|thank you|good))|\bfirst question comes from\b",
                         text, re.I)
    if (doc_type.upper().startswith("EX-99") and (not text or dialogue)
            and re.search(r"\b(earnings|results)\b", haystack)
            and "transcript" in haystack
            and not any(term in label for term in ("press release", "earnings release", "presentation"))):
        return "transcript"
    if any(term in haystack for term in RELEASE_TERMS):
        return "earnings_release"
    if any(term in haystack for term in PRESENTATION_TERMS):
        return "presentation"
    if any(term in haystack for term in WEBCAST_TERMS):
        return "webcast_or_replay"
    return "exhibit_99" if doc_type.upper().startswith("EX-99") else "filing"


def _filing_documents(index_url: str) -> list[dict]:
    soup = BeautifulSoup(_get(index_url).content, "lxml")
    folder = index_url.rsplit("/", 1)[0] + "/"
    for table in soup.find_all("table"):
        if not any(th.get_text(strip=True).lower() == "document" for th in table.find_all("th")):
            continue
        docs = []
        for tr in table.find_all("tr"):
            cells = tr.find_all("td")
            if len(cells) < 4:
                continue
            form = cells[3].get_text(strip=True).upper()
            link = cells[2].find("a", href=True)
            if not form.startswith("EX-99") or link is None:
                continue
            # Only request plain HTML/text exhibits under this accession. Never
            # forward our project contact to links embedded in a document.
            url = urljoin(index_url, link["href"])
            if not url.startswith(folder) or not re.fullmatch(r"[\w.-]+\.(?:html?|txt)", url[len(folder):], re.I):
                continue
            size = cells[4].get_text(strip=True).replace(",", "") if len(cells) > 4 else ""
            if size.isdigit() and int(size) > MAX_EXHIBIT_BYTES:
                continue
            title = cells[1].get_text(" ", strip=True) or link.get_text(strip=True)
            docs.append({"title": title, "sec_form_type": form, "url": url})
        return docs
    raise ValueError("Invalid SEC filing index")


def _clean_text(content: bytes) -> str:
    soup = BeautifulSoup(content, "lxml")
    for tag in soup(["script", "style", "noscript"]):
        tag.extract()
    for tag in soup(["p", "div", "br", "tr"]):
        tag.insert_after("\n")
    return "\n".join(" ".join(line.split()) for line in soup.get_text(" ").splitlines() if line.strip())


def _public_links_from_text(text: str) -> list[str]:
    if not text:
        return []
    urls = re.findall(r"https?://[^\s<>'\"]+", text)
    out: list[str] = []
    for raw in urls:
        clean = raw.rstrip(".,);]")
        lower = clean.lower()
        if any(term in lower for term in ("webcast", "investor", "events", "earnings", "ir.")):
            if clean not in out:
                out.append(clean)
    return out[:10]


def _mark_partial(row: dict, exc: Exception):
    status = getattr(getattr(exc, "response", None), "status_code", None)
    row["sec_error"] = _ACCESS.blocked or (f"HTTP_{status}" if status else type(exc).__name__)


def fetch_earnings_evidence(ticker: str, start: str, end: str) -> list[dict]:
    """Keep filing metadata even if an archive request fails mid-sweep."""
    filings = _filings(ticker, date.fromisoformat(start), date.fromisoformat(end))
    current = [row for row in filings if row["sec_form_type"] in ("8-K", "6-K")]
    exhibits = []
    # At most six requests per issuer plus the single shared ticker map.
    for filing in current[:3]:
        try:
            for doc in _filing_documents(filing["url"]):
                exhibits.append({**filing, **doc, "document_type": "exhibit_99"})
        except (OSError, ValueError) as exc:
            _mark_partial(filing, exc)
            if _ACCESS.blocked:
                return exhibits + filings
    exhibits.sort(key=lambda row: "transcript" not in row["title"].lower())
    for exhibit in exhibits[:2]:
        try:
            content = _get(exhibit["url"]).content
            if len(content) > MAX_EXHIBIT_BYTES:
                continue
            text = _clean_text(content)
            if not text:
                raise ValueError("Empty SEC exhibit")
            exhibit["text"] = text
            exhibit["public_links"] = _public_links_from_text(text)
            exhibit["document_type"] = _classify_document(exhibit["title"], exhibit["sec_form_type"], text)
        except (OSError, ValueError) as exc:
            _mark_partial(exhibit, exc)
            if _ACCESS.blocked:
                break
    return exhibits + filings


def fetch_earnings_docs(ticker: str, start: str, end: str) -> pd.DataFrame:
    """Compatibility dataframe backed by document-level SEC earnings evidence."""
    evidence = fetch_earnings_evidence(ticker, start, end)
    if not evidence:
        return pd.DataFrame(columns=["ticker", "ts", "title", "url", "text", "document_type"])
    rows = [
        (
            ticker,
            pd.to_datetime(row.get("ts"), utc=True, errors="coerce"),
            str(row.get("title") or ""),
            str(row.get("url") or ""),
            str(row.get("text") or ""),
            str(row.get("document_type") or "filing"),
        )
        for row in evidence
    ]
    return pd.DataFrame(rows, columns=["ticker", "ts", "title", "url", "text", "document_type"])
