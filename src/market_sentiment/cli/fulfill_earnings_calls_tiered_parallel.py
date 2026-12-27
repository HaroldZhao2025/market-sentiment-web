from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor, as_completed

from market_sentiment import broad_transcripts as broad
from market_sentiment.cli import fulfill_earnings_calls_tiered as tiered


_ORIGINAL_GET = broad._get


def _fast_get(url: str, timeout: int = 7):
    """Bound broad-source latency so missing tickers cannot stall a full sweep."""
    return _ORIGINAL_GET(url, timeout=min(timeout, 7))


def _marketbeat_candidates_parallel(symbol: str, limit: int = 2):
    ticker = broad.ticker_slug(symbol)
    variants = list(dict.fromkeys((ticker, ticker.replace("-", "."))))
    exchanges = ("NASDAQ", "NYSE", "AMEX")
    urls = [
        f"https://www.marketbeat.com/stocks/{exchange}/{variant}/earnings/"
        for exchange in exchanges
        for variant in variants
    ]

    def fetch(url: str):
        return url, _fast_get(url)

    valid: list[tuple[str, object]] = []
    with ThreadPoolExecutor(max_workers=min(6, len(urls))) as pool:
        futures = [pool.submit(fetch, url) for url in urls]
        for future in as_completed(futures):
            try:
                url, response = future.result()
            except Exception:
                continue
            if response is not None:
                valid.append((url, response))

    for index_url, response in sorted(valid, key=lambda pair: urls.index(pair[0])):
        out = broad.marketbeat_reports(ticker, index_url, response, limit)
        if out:
            return out
    return []


def main() -> None:
    broad._get = _fast_get
    broad.marketbeat_candidates = _marketbeat_candidates_parallel
    tiered.main()


if __name__ == "__main__":
    main()
