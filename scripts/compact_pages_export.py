"""Reduce Pages sync payload without changing data tokens or archive hashes."""
from __future__ import annotations

import argparse
import gzip
import json
import re
from pathlib import Path

# Match complete strings first, including escaped quotes/backslashes. Only
# insignificant whitespace outside strings is removed; numbers and Unicode
# escapes are never reserialized or rounded.
TOKENS = re.compile(rb'"[^"\\]*(?:\\.[^"\\]*)*"|[ \t\r\n]+', re.DOTALL)
PACKED_DIRS = ("data/v5/history", "data/v5/news", "data/v5/earnings")
RAW_PREFIX = "https://raw.githubusercontent.com/HaroldZhao2025/market-sentiment-web/"
RESOURCE_IDS = {"company_history", "company_news", "company_earnings"}
PAGES_LIMIT = 1_000_000_000


def compact_json(raw: bytes) -> bytes:
    json.loads(raw)  # Reject malformed JSON rather than concealing bad data.
    return TOKENS.sub(lambda match: match[0] if match[0].startswith(b'"') else b"", raw)


def inventory(root: Path) -> tuple[list[Path], int, dict[str, int]]:
    files = sorted(p for p in root.rglob("*") if p.is_file())
    groups: dict[str, int] = {}
    for path in files:
        parts = path.relative_to(root).parts
        depth = 3 if parts[:2] == ("data", "v5") and len(parts) > 3 else min(2, len(parts))
        group = "/".join(parts[:depth])
        groups[group] = groups.get(group, 0) + path.stat().st_size
    return files, sum(groups.values()), groups


def update_manifest(root: Path, snapshot: str) -> None:
    path = root / "agent-manifest.json"
    manifest = json.loads(path.read_bytes())
    if not re.fullmatch(r"[0-9a-f]{40}", snapshot):
        raise ValueError("A full immutable Git commit SHA is required for the data contract")
    manifest["schema_version"] = max(4, manifest.get("schema_version", 0))
    manifest["company_data_snapshot"] = snapshot
    manifest["company_data_delivery"] = {
        "description": "Full JSON is retained at the immutable public repository URL; the Pages copy is losslessly gzip packed.",
        "legacy_pages_paths": "Use url_template for plain JSON or path_template for the local gzip bytes.",
    }
    found = set()
    for resource in manifest["resources"]:
        if resource.get("id") not in RESOURCE_IDS:
            continue
        found.add(resource["id"])
        original = resource["path_template"].removesuffix(".gz")
        if not any(original.startswith("/" + directory + "/") for directory in PACKED_DIRS):
            raise ValueError(f"Unexpected archive contract: {original}")
        resource["url_template"] = RAW_PREFIX + snapshot + "/apps/web/public" + original
        resource["url_format"] = "json"
        resource["path_template"] = original + ".gz"
        resource["format"] = "json+gzip"
    if found != RESOURCE_IDS:
        raise ValueError(f"Missing company resource contracts: {RESOURCE_IDS - found}")
    path.write_text(json.dumps(manifest, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


def compact_export(root: Path, snapshot: str) -> dict[str, int]:
    if not (root / "index.html").is_file():
        raise ValueError(f"Not a complete static export: {root}")
    if not re.fullmatch(r"[0-9a-f]{40}", snapshot):
        raise ValueError("A full immutable Git commit SHA is required")
    if not (root / "agent-manifest.json").is_file():
        raise ValueError("Missing public agent manifest")
    _, before, before_groups = inventory(root)
    compacted = 0
    packed = 0
    for path in sorted((root / "data/ticker").glob("*.json")):
        raw = path.read_bytes()
        try:
            compact = compact_json(raw)
        except (ValueError, UnicodeError) as exc:
            raise ValueError(f"Invalid exported JSON: {path}") from exc
        if compact != raw:
            path.write_bytes(compact)
            compacted += 1
    for relative in PACKED_DIRS:
        for path in sorted((root / relative).glob("*.json")):
            raw = path.read_bytes()
            try:
                json.loads(raw)
            except (ValueError, UnicodeError) as exc:
                raise ValueError(f"Invalid exported JSON: {path}") from exc
            packed_bytes = gzip.compress(raw, compresslevel=6, mtime=0)
            if gzip.decompress(packed_bytes) != raw:
                raise ValueError(f"Archive roundtrip mismatch: {path}")
            destination = path.with_suffix(".json.gz")
            if destination.exists() and destination.read_bytes() != packed_bytes:
                raise ValueError(f"Conflicting packed artifact: {destination}")
            destination.write_bytes(packed_bytes)
            if destination.read_bytes() != packed_bytes:
                raise ValueError(f"Packed write mismatch: {destination}")
            path.unlink()
            packed += 1
    # Only the export is transformed. Source files, index histories and
    # content-addressed event archive manifests/shards remain untouched.
    update_manifest(root, snapshot)
    files, after, after_groups = inventory(root)
    metrics = {"files": len(files), "compacted_files": compacted, "packed_files": packed,
               "before_bytes": before, "after_bytes": after,
               "saved_bytes": before - after}
    print("PAGES EXPORT | " + " ".join(f"{k}={v}" for k, v in metrics.items()), flush=True)
    for group in sorted(set(before_groups) | set(after_groups),
                        key=lambda g: before_groups.get(g, 0), reverse=True)[:15]:
        print(f"PAGES GROUP | {group} before={before_groups.get(group, 0)} after={after_groups.get(group, 0)}", flush=True)
    for path in sorted(files, key=lambda p: p.stat().st_size, reverse=True)[:10]:
        print(f"PAGES LARGEST | {path.stat().st_size} {path.relative_to(root)}", flush=True)
    if after > PAGES_LIMIT:
        raise ValueError(f"Pages export exceeds 1 GB: {after} bytes")
    if after > 800_000_000:
        print("WARNING: Pages export is above the 800 MB operational target", flush=True)
    return metrics


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    parser.add_argument("--snapshot", required=True, help="Exact public company-data source commit")
    args = parser.parse_args()
    compact_export(args.root, args.snapshot)


if __name__ == "__main__":
    main()
