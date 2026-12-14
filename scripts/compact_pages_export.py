"""Reduce Pages sync payload without changing data tokens or archive hashes."""
from __future__ import annotations

import argparse
import json
import re
from pathlib import Path

# Match complete strings first, including escaped quotes/backslashes. Only
# insignificant whitespace outside strings is removed; numbers and Unicode
# escapes are never reserialized or rounded.
TOKENS = re.compile(rb'"[^"\\]*(?:\\.[^"\\]*)*"|[ \t\r\n]+', re.DOTALL)
DATA_DIRS = ("data/ticker", "data/v5/history", "data/v5/news", "data/v5/earnings")
PAGES_LIMIT = 1_000_000_000


def compact_json(raw: bytes) -> bytes:
    json.loads(raw)  # Reject malformed JSON rather than concealing bad data.
    return TOKENS.sub(lambda match: match[0] if match[0].startswith(b'"') else b"", raw)


def compact_export(root: Path) -> dict[str, int]:
    if not (root / "index.html").is_file():
        raise ValueError(f"Not a complete static export: {root}")
    files = sorted(p for p in root.rglob("*") if p.is_file())
    before = sum(p.stat().st_size for p in files)
    changed = 0
    for relative in DATA_DIRS:
        directory = root / relative
        if not directory.is_dir():
            continue
        for path in sorted(directory.glob("*.json")):
            raw = path.read_bytes()
            try:
                compact = compact_json(raw)
            except (ValueError, UnicodeError) as exc:
                raise ValueError(f"Invalid exported JSON: {path}") from exc
            if compact != raw:
                path.write_bytes(compact)
                changed += 1
    after = sum(p.stat().st_size for p in files)
    # The backend is not modified and no exported path is removed. In particular
    # the content-addressed event archive (manifest + shards) is byte-identical.
    metrics = {"files": len(files), "compacted_files": changed,
               "before_bytes": before, "after_bytes": after,
               "saved_bytes": before - after}
    print("PAGES EXPORT | " + " ".join(f"{k}={v}" for k, v in metrics.items()))
    for path in sorted(files, key=lambda p: p.stat().st_size, reverse=True)[:10]:
        print(f"PAGES LARGEST | {path.stat().st_size} {path.relative_to(root)}")
    # Separate immutable API payload from the rendered route overhead so a
    # capacity failure can be diagnosed without another production attempt.
    groups: dict[str, dict[str, int]] = {}
    for path in files:
        parts = path.relative_to(root).parts
        depth = 3 if parts[:2] == ("data", "v5") and len(parts) > 3 else 2 if parts[0] == "data" and len(parts) > 2 else 1
        group = "/".join(parts[:depth]) if len(parts) > 1 else "(root)"
        record = groups.setdefault(group, {"files": 0, "bytes": 0})
        record["files"] += 1
        record["bytes"] += path.stat().st_size
    for group, stats in sorted(groups.items(), key=lambda item: (-item[1]["bytes"], item[0])):
        print(f"PAGES GROUP | {group} files={stats['files']} bytes={stats['bytes']}")
    if after > PAGES_LIMIT:
        raise ValueError(f"Pages export exceeds 1 GB: {after} bytes")
    return metrics


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    compact_export(parser.parse_args().root)


if __name__ == "__main__":
    main()
