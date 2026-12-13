"""Lossless, size-bounded event archives for Git and GitHub Pages."""
from __future__ import annotations

import hashlib
import json
from pathlib import Path
from typing import Any

MAX_SHARD_BYTES = 16 * 1024 * 1024
PREVIEW_ROWS = 1000
MANIFEST = "event_archive/manifest.json"


def encode(value: Any) -> bytes:
    return json.dumps(value, ensure_ascii=False, allow_nan=False,
                      separators=(",", ":"), sort_keys=True).encode("utf-8")


def atomic_bytes(path: Path, value: bytes) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temp = path.with_suffix(path.suffix + ".tmp")
    temp.write_bytes(value)
    temp.replace(path)


def read_object(path: Path) -> dict:
    value = json.loads(path.read_bytes())
    if not isinstance(value, dict):
        raise ValueError(f"Invalid event archive object: {path}")
    return value


def write_shards(root: Path, kind: str, rows: list[dict],
                 max_bytes: int = MAX_SHARD_BYTES) -> list[dict]:
    """Byte-bound compact JSON arrays; deterministic order and integrity hashes."""
    result = []
    chunk: list[bytes] = []
    size = 2
    def flush():
        nonlocal chunk, size
        if not chunk:
            return
        payload = b"[" + b",".join(chunk) + b"]"
        digest = hashlib.sha256(payload).hexdigest()
        name = f"{kind}-{digest}.json"
        atomic_bytes(root / name, payload)
        result.append({"file": name, "count": len(chunk), "bytes": len(payload), "sha256": digest})
        chunk, size = [], 2
    for row in rows:
        item = encode(row)
        if len(item) + 2 > max_bytes:
            raise ValueError(f"One {kind} row exceeds archive shard limit")
        if size + len(item) + bool(chunk) > max_bytes:
            flush()
        size += len(item) + bool(chunk)
        chunk.append(item)
    flush()
    return result


def read_shards(root: Path, specs: list[dict], expected: int) -> list[dict]:
    rows = []
    for spec in specs:
        name = spec["file"]
        if Path(name).name != name:
            raise ValueError("Invalid archive shard path")
        payload = (root / name).read_bytes()
        if len(payload) != spec["bytes"] or hashlib.sha256(payload).hexdigest() != spec["sha256"]:
            raise ValueError(f"Event archive checksum mismatch: {name}")
        batch = json.loads(payload)
        if not isinstance(batch, list) or len(batch) != spec["count"] or not all(isinstance(r, dict) for r in batch):
            raise ValueError(f"Invalid event archive shard: {name}")
        rows.extend(batch)
    if len(rows) != expected:
        raise ValueError("Event archive count mismatch")
    return rows


def load_article_archive(public: Path, state: Path) -> dict:
    manifest_path = public / MANIFEST
    if manifest_path.exists():
        manifest = read_object(manifest_path)
        return {"events": read_shards(manifest_path.parent, manifest["article_shards"], manifest["article_count"])}
    # First migration: union both legacy stores instead of replacing either.
    by_id = {}
    for path in (state / "events.json", public / "events.json"):
        if not path.exists():
            continue
        value = read_object(path)
        if value.get("archive_manifest"):
            raise ValueError("Event archive manifest is missing; refusing to use a preview as history")
        if not isinstance(value.get("events"), list):
            raise ValueError(f"Invalid legacy event list: {path}")
        for row in value["events"]:
            if isinstance(row, dict) and row.get("event_id"):
                by_id[str(row["event_id"])] = row
    return {"events": list(by_id.values())}


def persist_event_archive(public: Path, state: Path, article_store: dict, instances: dict) -> dict:
    root = public / "event_archive"
    articles = article_store["events"]
    events = instances["event_instances"]
    # Stable ordering even when input insertion order differs.
    articles = sorted(articles, key=lambda r: (str(r.get("date")), str(r.get("event_id"))), reverse=True)
    events = sorted(events, key=lambda r: (str(r.get("end_date")), str(r.get("event_instance_id"))), reverse=True)
    a = write_shards(root, "articles", articles)
    e = write_shards(root, "instances", events)
    manifest = {"schema_version": 1, "article_count": len(articles), "event_instance_count": len(events),
                "article_shards": a, "instance_shards": e, "clustering": instances["clustering"]}
    # Verify the entire new archive before replacing the manifest.
    read_shards(root, a, len(articles))
    read_shards(root, e, len(events))
    atomic_bytes(public / MANIFEST, encode(manifest))
    preview = {**article_store, "events": articles[:PREVIEW_ROWS],
               "archive_manifest": MANIFEST, "total_event_count": len(articles), "is_preview": True}
    atomic_bytes(public / "events.json", encode(preview))
    atomic_bytes(state / "events.json", encode(preview))
    instance_preview = {**instances, "event_instances": events[:PREVIEW_ROWS],
                        "article_events": articles[:PREVIEW_ROWS], "archive_manifest": MANIFEST,
                        "total_event_instance_count": len(events), "total_article_event_count": len(articles),
                        "is_preview": True}
    atomic_bytes(public / "event_instances.json", encode(instance_preview))
    used = {item["file"] for item in a + e}
    for path in root.glob("*.json"):
        if path.name != "manifest.json" and path.name not in used:
            path.unlink()
    return manifest
