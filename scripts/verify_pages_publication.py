"""Verify real public Pages data against its immutable source."""
from __future__ import annotations

import argparse
import gzip
import hashlib
import json
import random
import re
import subprocess
import time
import zlib
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from http.client import IncompleteRead
from urllib.error import HTTPError
from urllib.request import Request, urlopen

RAW_PREFIX = "https://raw.githubusercontent.com/HaroldZhao2025/market-sentiment-web/"
MAX_BYTES = 100_000_000
SAMPLES = ("AAPL", "MSFT", "AA")
KINDS = ("news", "history", "earnings")
ROUTES = ("", "sp500/", "companies/", "agent/", "data/", "ticker/AAPL/", "earnings/AAPL/", "ticker/AA/")
ARCHIVE = "data/v5/event_archive"


def get_bytes(url: str) -> bytes:
    request = Request(url, headers={"User-Agent": "market-sentiment-publication-check/1",
                                    "Accept-Encoding": "identity", "Cache-Control": "no-cache"})
    with urlopen(request, timeout=30) as response:
        data = response.read(MAX_BYTES + 1)
        if len(data) > MAX_BYTES:
            raise ValueError(f"Live artifact exceeds verification limit: {url}")
        if response.headers.get("Content-Encoding", "").lower() == "gzip":
            data = gzip.decompress(data)
        return data


def matches_checkout(snapshot: str) -> bool:
    # The deployment job already has this exact commit in a sparse checkout.
    try:
        result = subprocess.run(["git", "rev-parse", "--verify", "HEAD"], capture_output=True)
    except FileNotFoundError:
        return False
    return result.returncode == 0 and result.stdout.strip() == snapshot.encode("ascii")


def check_blob(snapshot: str, path: str, data: bytes) -> None:
    # Tree entries are available even when checkout omitted all the large blobs.
    # Compare exact bytes without making Git download any missing blob.
    entry = subprocess.check_output(["git", "ls-tree", "-z", snapshot, "--", "apps/web/public/" + path])
    oid = subprocess.check_output(["git", "hash-object", "--stdin"], input=data).strip()
    if not entry.startswith(b"100644 blob " + oid + b"\t"):
        raise ValueError(f"Published bytes differ from Git snapshot: {path}")


def verify(site: str, snapshot: str, get=get_bytes, attempt: int = 1) -> dict[str, int]:
    if not re.fullmatch(r"[0-9a-f]{40}", snapshot):
        raise ValueError("Expected an immutable 40-character Git snapshot")
    if not site.startswith("https://"):
        raise ValueError("Expected HTTPS Pages URL")
    raw = RAW_PREFIX + snapshot + "/apps/web/public/"
    def pages(path: str) -> str:
        return site.rstrip("/") + "/" + path.lstrip("/") + f"?snapshot={snapshot}&check={attempt}"

    use_tree = matches_checkout(snapshot)

    def source(path: str, mirrored: bytes | None, error: str) -> bytes:
        if mirrored is None:
            # Remote-only data must actually be available to public clients.
            return get(raw + path)
        if use_tree:
            check_blob(snapshot, path, mirrored)
        elif get(raw + path) != mirrored:
            raise ValueError(error)
        return mirrored

    manifest = json.loads(get(pages("agent-manifest.json")))
    if manifest.get("company_data_snapshot") != snapshot or manifest.get("schema_version", 0) < 5:
        raise ValueError("Pages manifest is not the expected schema/snapshot")
    remote = set(manifest["company_data_delivery"]["remote_only_groups"])
    resources = {r["id"]: r for r in manifest["resources"]}
    metrics = {"pages": 0, "company_files": 0, "archive_shards": 0}
    company_page = b""
    for path in ROUTES:
        page = get(pages(path))
        if path == "companies/":
            company_page = page
        if b"<html" not in page[:4096].lower():
            raise ValueError(f"Live page is not HTML: {path}")
        metrics["pages"] += 1
    for kind in KINDS:
        resource = resources["company_" + kind]
        directory = "data/v5/" + kind
        expected = raw + directory + "/{SYMBOL}.json"
        if resource.get("url_template") != expected:
            raise ValueError(f"Wrong source URL for {kind}")
        offloaded = directory in remote
        if offloaded:
            if resource.get("storage") != "immutable_source" or "path_template" in resource:
                raise ValueError(f"Inconsistent remote storage contract for {kind}")
        elif resource.get("storage") != "pages_gzip" or resource.get("path_template") != "/" + directory + "/{SYMBOL}.json.gz":
            raise ValueError(f"Inconsistent gzip storage contract for {kind}")
        for symbol in SAMPLES:
            decoded = None
            if not offloaded:
                packed = get(pages(resource["path_template"].replace("{SYMBOL}", symbol)))
                decoded = gzip.decompress(packed) if packed.startswith(b"\x1f\x8b") else packed
            original = source(f"{directory}/{symbol}.json", decoded, f"Live gzip/source mismatch: {kind}/{symbol}")
            json.loads(original)
            metrics["company_files"] += 1
    # Both files are copied without transformation. Verify live bytes, not
    # just the batch number or a matching manifest pointing to stale data.
    summaries = {}
    for name in ("earnings_coverage", "earnings_fulfillment_status"):
        path = f"data/v5/{name}.json"
        data = json.loads(source(path, get(pages(path)), f"Stale earnings summary: {path}"))
        if data.get("source_policy") != "free_public_only":
            raise ValueError(f"Unexpected earnings policy: {path}")
        summaries[name] = data
    coverage = summaries["earnings_coverage"]
    batch = summaries["earnings_fulfillment_status"]
    if (len(coverage["companies"]) != coverage["company_count"]
            or sum(r["status"] == "complete" for r in coverage["companies"]) != coverage["complete_company_count"]):
        raise ValueError("Invalid published earnings totals")
    if coverage.get("schema_version", 1) >= 2:
        ready = sum(r["current_score_calls"] > 0 for r in coverage["companies"])
        if (ready != coverage["current_score_company_count"]
                or f'data-current-score-companies="{ready}"'.encode() not in company_page
                or f'data-complete-call-companies="{coverage["complete_company_count"]}"'.encode() not in company_page):
            raise ValueError("Live Companies page does not match verified earnings coverage")
        print(f"LIVE COMPANY SCORES | current={ready} legacy_calls={coverage['legacy_complete_call_count']}",
              flush=True)
    metrics["earnings_summaries"] = len(summaries)
    print(f"LIVE EARNINGS | batch={batch['batch_index']} "
          f"complete={coverage['complete_company_count']}/{coverage['company_count']} "
          f"rescored={batch['rescore']['corrected']}/{batch['rescore']['attempted']}", flush=True)
    event = resources["event_archive"]
    expected_url = raw + ARCHIVE + "/manifest.json"
    if event.get("url") != expected_url:
        raise ValueError("Wrong event archive source URL")
    offloaded = ARCHIVE in remote
    if offloaded:
        if event.get("storage") != "immutable_source" or "path" in event:
            raise ValueError("Inconsistent remote event archive contract")
    elif event.get("storage") != "pages_json" or event.get("path") != "/" + ARCHIVE + "/manifest.json":
        raise ValueError("Inconsistent local event archive contract")
    mirrored = None if offloaded else get(pages(event["path"]))
    archive = json.loads(source(ARCHIVE + "/manifest.json", mirrored, "Live event archive manifest changed"))
    shards = archive["article_shards"] + archive["instance_shards"]
    if not shards:
        raise ValueError("No event archive shards")
    # Verify the smallest real shard to bound recurring bandwidth; all shards
    # are verified before export when the entire group is moved.
    shard = min(shards, key=lambda item: item["bytes"])
    name = shard["file"]
    if not re.fullmatch(r"(?:articles|instances)-[0-9a-f]{64}\.json", name):
        raise ValueError("Unsafe event shard filename")
    blob = get(raw + ARCHIVE + "/" + name if offloaded else pages(ARCHIVE + "/" + name))
    if len(blob) != shard["bytes"] or hashlib.sha256(blob).hexdigest() != shard["sha256"]:
        raise ValueError(f"Live event shard integrity mismatch: {name}")
    metrics["archive_shards"] += 1
    print("Mirror reference: " + ("exact Git tree" if use_tree else "public snapshot"), flush=True)
    print("LIVE PUBLICATION OK | " + " ".join(f"{k}={v}" for k, v in metrics.items()), flush=True)
    return metrics


def retry_delay(exc: Exception, attempt: int, base: int) -> float:
    if not isinstance(exc, (HTTPError, OSError, IncompleteRead)):
        return base
    wait = min(90, base * 2 ** min(attempt - 1, 3))
    if isinstance(exc, HTTPError):
        hint = (exc.headers or {}).get("Retry-After", "").strip()
        if hint.isdecimal():
            wait = max(wait, int(hint))
        elif hint:
            try:
                until = parsedate_to_datetime(hint)
                wait = max(wait, (until - datetime.now(timezone.utc)).total_seconds())
            except (ValueError, TypeError, OverflowError):
                pass
    return wait + random.uniform(0, min(5, wait / 4))


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--site", required=True)
    parser.add_argument("--snapshot", required=True)
    parser.add_argument("--attempts", type=int, default=6)
    parser.add_argument("--delay", type=int, default=20)
    args = parser.parse_args()
    if args.attempts < 1 or args.delay < 0:
        parser.error("attempts must be positive and delay nonnegative")
    # Cache only small, valid immutable JSON within this snapshot check.
    cache: dict[str, bytes] = {}

    def fetch(url: str) -> bytes:
        if url in cache:
            return cache[url]
        data = get_bytes(url)
        if url.startswith(RAW_PREFIX) and len(data) <= 2_000_000:
            json.loads(data)
            cache[url] = data
        return data

    deadline = time.monotonic() + 900
    for attempt in range(1, args.attempts + 1):
        try:
            verify(args.site, args.snapshot, get=fetch, attempt=attempt)
            return
        except (OSError, ValueError, KeyError, TypeError, EOFError, IncompleteRead, zlib.error) as exc:
            url = exc.geturl().split("?")[0] if isinstance(exc, HTTPError) else ""
            print(f"Live verification attempt {attempt}/{args.attempts}: {exc} {url}", flush=True)
            delay = retry_delay(exc, attempt, args.delay)
            if attempt == args.attempts or time.monotonic() + delay >= deadline:
                raise
            time.sleep(delay)


if __name__ == "__main__":
    main()
