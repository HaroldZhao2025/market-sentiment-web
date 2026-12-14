"""Reduce Pages sync payload without changing data tokens or archive hashes."""
from __future__ import annotations

import argparse
import gzip
import hashlib
import json
import re
from pathlib import Path

# Match complete strings first, including escaped quotes/backslashes. Only
# insignificant whitespace outside strings is removed; numbers and Unicode
# escapes are never reserialized or rounded.
TOKENS = re.compile(rb'"[^"\\]*(?:\\.[^"\\]*)*"|[ \t\r\n]+', re.DOTALL)
PACKED_DIRS = ("data/v5/history", "data/v5/news", "data/v5/earnings")
RAW_PREFIX = "https://raw.githubusercontent.com/HaroldZhao2025/market-sentiment-web/"
RESOURCE_DIRS = {"company_history": "data/v5/history", "company_news": "data/v5/news",
                 "company_earnings": "data/v5/earnings"}
RESOURCE_IDS = set(RESOURCE_DIRS)
EVENT_DIR = "data/v5/event_archive"
PAGES_LIMIT = 1_000_000_000
# Leave headroom for file growth and other static assets. Only immutable,
# publicly available source artifacts may be moved out of the Pages copy.
PAGES_TARGET = 700_000_000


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


def update_manifest(root: Path, snapshot: str, remote: set[str]) -> None:
    path = root / "agent-manifest.json"
    manifest = json.loads(path.read_bytes())
    if not re.fullmatch(r"[0-9a-f]{40}", snapshot):
        raise ValueError("A full immutable Git commit SHA is required for the data contract")
    manifest["schema_version"] = max(5, manifest.get("schema_version", 0))
    manifest["company_data_snapshot"] = snapshot
    manifest["company_data_delivery"] = {
        "description": "Complete immutable source JSON is always available. Pages hosts verified gzip copies when within budget.",
        "remote_only_groups": sorted(remote),
        "pages_target_bytes": PAGES_TARGET,
        "legacy_pages_paths": "Use url_template for full plain JSON; path_template exists only when locally gzip packed.",
    }
    raw_root = RAW_PREFIX + snapshot + "/apps/web/public/"
    found = set()
    for resource in manifest["resources"]:
        rid = resource.get("id")
        if rid not in RESOURCE_IDS:
            continue
        found.add(rid)
        directory = RESOURCE_DIRS[rid]
        original = "/" + directory + "/{SYMBOL}.json"
        old = resource.get("path_template")
        if old and old.removesuffix(".gz") != original:
            raise ValueError(f"Unexpected archive contract: {old}")
        resource["url_template"] = raw_root + original.lstrip("/")
        resource["url_format"] = "json"
        if directory in remote:
            resource.pop("path_template", None)
            resource["format"] = "json"
            resource["storage"] = "immutable_source"
        else:
            resource["path_template"] = original + ".gz"
            resource["format"] = "json+gzip"
            resource["storage"] = "pages_gzip"
    if found != RESOURCE_IDS:
        raise ValueError(f"Missing company resource contracts: {RESOURCE_IDS - found}")
    # Preserve the original manifest and SHA-256 identities of event shards.
    # When moved, its own relative shard filenames resolve at the raw source.
    resources = [r for r in manifest["resources"] if r.get("id") != "event_archive"]
    if (root / EVENT_DIR / "manifest.json").is_file() or EVENT_DIR in remote:
        event = {"id": "event_archive", "format": "json",
                 "description": "Content-addressed event evidence; resolve shard filenames relative to the archive manifest and verify sha256.",
                 "url": raw_root + EVENT_DIR + "/manifest.json",
                 "storage": "immutable_source" if EVENT_DIR in remote else "pages_json"}
        if EVENT_DIR not in remote:
            event["path"] = "/" + EVENT_DIR + "/manifest.json"
        resources.append(event)
    manifest["resources"] = resources
    path.write_text(json.dumps(manifest, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


def verify_offload(root: Path, source_root: Path, group: str, paths: list[Path]) -> None:
    """Never remove a Pages copy without an exact matching source artifact."""
    for path in paths:
        relative = path.relative_to(root)
        packed = group in PACKED_DIRS
        source = source_root / (str(relative).removesuffix(".gz") if packed else relative)
        if not source.is_file():
            raise ValueError(f"Cannot offload missing immutable source: {relative}")
        original = gzip.decompress(path.read_bytes()) if packed else path.read_bytes()
        if original != source.read_bytes():
            raise ValueError(f"Cannot offload mismatched immutable source: {relative}")
    if group == EVENT_DIR:
        manifest = json.loads((root / group / "manifest.json").read_bytes())
        shards = manifest["article_shards"] + manifest["instance_shards"]
        expected = {"manifest.json"}
        for shard in shards:
            name = shard["file"]
            if not re.fullmatch(r"(?:articles|instances)-[0-9a-f]{64}\.json", name):
                raise ValueError(f"Invalid event shard path: {name}")
            p = root / group / name
            if (not p.is_file() or p.stat().st_size != shard["bytes"]
                    or hashlib.sha256(p.read_bytes()).hexdigest() != shard["sha256"]
                    or name != name.split("-")[0] + "-" + shard["sha256"] + ".json"):
                raise ValueError(f"Event shard integrity mismatch: {name}")
            expected.add(name)
        if expected != {p.name for p in paths}:
            raise ValueError("Event archive contains unaccounted files")


def offload_to_budget(root: Path, source_root: Path, snapshot: str) -> tuple[set[str], int]:
    """Evict complete, discoverable data groups (largest first), not evidence."""
    existing = json.loads((root / "agent-manifest.json").read_bytes())
    remote = set(existing.get("company_data_delivery", {}).get("remote_only_groups", []))
    if not remote.issubset(set(PACKED_DIRS) | {EVENT_DIR}):
        raise ValueError("Unknown remote-only data group")
    update_manifest(root, snapshot, remote)
    _, total, _ = inventory(root)
    removed = 0
    if total <= PAGES_TARGET:
        return remote, removed
    candidates = {}
    for group in (*PACKED_DIRS, EVENT_DIR):
        pattern = "*.json" if group == EVENT_DIR else "*.json.gz"
        paths = sorted((root / group).glob(pattern))
        if paths:
            candidates[group] = (sum(p.stat().st_size for p in paths), paths)
    # Prefer dropping the largest duplicate cache, so as few groups as possible
    # change storage. The source data remains pinned and accessible.
    for group, (_, paths) in sorted(candidates.items(), key=lambda item: (-item[1][0], item[0])):
        if total <= PAGES_TARGET:
            break
        verify_offload(root, source_root, group, paths)
        for path in paths:
            path.unlink()
            removed += 1
        remote.add(group)
        update_manifest(root, snapshot, remote)
        _, total, _ = inventory(root)
        print(f"PAGES OFFLOAD | group={group} files={len(paths)} remaining_bytes={total}", flush=True)
    return remote, removed


def compact_export(root: Path, snapshot: str, source_root: Path | None = None) -> dict[str, int]:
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
    remote, offloaded = offload_to_budget(root, source_root or root.parent / "public", snapshot)
    files, after, after_groups = inventory(root)
    metrics = {"files": len(files), "compacted_files": compacted, "packed_files": packed,
               "offloaded_files": offloaded, "remote_groups": len(remote),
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
    if after > PAGES_TARGET:
        print(f"::warning::Pages essential assets exceed target ({after} bytes); no verified duplicate group remains", flush=True)
    return metrics


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    parser.add_argument("--snapshot", required=True, help="Exact public company-data source commit")
    parser.add_argument("--source-root", type=Path, help="Immutable checkout public root (default: sibling public directory)")
    args = parser.parse_args()
    compact_export(args.root, args.snapshot, args.source_root)


if __name__ == "__main__":
    main()
