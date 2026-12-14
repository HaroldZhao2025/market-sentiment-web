"""Verify real public Pages data against its immutable source."""
from __future__ import annotations

import argparse
import gzip
import hashlib
import json
import re
import time
from urllib.request import Request, urlopen

RAW_PREFIX = "https://raw.githubusercontent.com/HaroldZhao2025/market-sentiment-web/"
MAX_BYTES = 100_000_000
SAMPLES = ("AAPL", "MSFT", "AA")
KINDS = ("news", "history", "earnings")
ROUTES = ("", "sp500/", "agent/", "data/", "ticker/AAPL/", "earnings/AAPL/", "ticker/AA/")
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


def verify(site: str, snapshot: str, get=get_bytes, attempt: int = 1) -> dict[str, int]:
    if not re.fullmatch(r"[0-9a-f]{40}", snapshot):
        raise ValueError("Expected an immutable 40-character Git snapshot")
    if not site.startswith("https://"):
        raise ValueError("Expected HTTPS Pages URL")
    raw = RAW_PREFIX + snapshot + "/apps/web/public/"
    def pages(path: str) -> str:
        return site.rstrip("/") + "/" + path.lstrip("/") + f"?snapshot={snapshot}&check={attempt}"

    manifest = json.loads(get(pages("agent-manifest.json")))
    if manifest.get("company_data_snapshot") != snapshot or manifest.get("schema_version", 0) < 5:
        raise ValueError("Pages manifest is not the expected schema/snapshot")
    remote = set(manifest["company_data_delivery"]["remote_only_groups"])
    resources = {r["id"]: r for r in manifest["resources"]}
    metrics = {"pages": 0, "company_files": 0, "archive_shards": 0}
    for path in ROUTES:
        if b"<html" not in get(pages(path))[:4096].lower():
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
            original = get(expected.replace("{SYMBOL}", symbol))
            json.loads(original)
            if not offloaded:
                packed = get(pages(resource["path_template"].replace("{SYMBOL}", symbol)))
                decoded = gzip.decompress(packed) if packed.startswith(b"\x1f\x8b") else packed
                if decoded != original:
                    raise ValueError(f"Live gzip/source mismatch: {kind}/{symbol}")
            metrics["company_files"] += 1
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
    original = get(expected_url)
    archive = json.loads(original)
    if not offloaded and get(pages(event["path"])) != original:
        raise ValueError("Live event archive manifest changed")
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
    print("LIVE PUBLICATION OK | " + " ".join(f"{k}={v}" for k, v in metrics.items()), flush=True)
    return metrics


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--site", required=True)
    parser.add_argument("--snapshot", required=True)
    parser.add_argument("--attempts", type=int, default=6)
    parser.add_argument("--delay", type=int, default=20)
    args = parser.parse_args()
    if args.attempts < 1 or args.delay < 0:
        parser.error("attempts must be positive and delay nonnegative")
    for attempt in range(1, args.attempts + 1):
        try:
            verify(args.site, args.snapshot, attempt=attempt)
            return
        except (OSError, ValueError, KeyError, TypeError, EOFError) as exc:
            print(f"Live verification attempt {attempt}/{args.attempts}: {exc}", flush=True)
            if attempt == args.attempts:
                raise
            time.sleep(args.delay)


if __name__ == "__main__":
    main()
