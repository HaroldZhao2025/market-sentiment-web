import gzip
import hashlib
import json
import shutil
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
from compact_pages_export import compact_export, compact_json

SNAPSHOT = "a" * 40
PACKED = ["data/v5/history/AAPL.json", "data/v5/news/AAPL.json", "data/v5/earnings/AAPL.json"]
UNCHANGED = ["data/v5/event_archive/articles-hash.json",
             "data/v5/event_archive/manifest.json", "data/v5/index_sentiment.json"]


class PagesExportTests(unittest.TestCase):
    def test_preserves_tokens_and_strings(self):
        raw = rb'''{
  "precise": -1.234567890123456789e-100, "x": "white space \"a\" \\ \u4e2d \n", "zero": -0.0, "a": [ true, null ]
}'''
        expected = rb'''{"precise":-1.234567890123456789e-100,"x":"white space \"a\" \\ \u4e2d \n","zero":-0.0,"a":[true,null]}'''
        self.assertEqual(compact_json(raw), expected)
        self.assertEqual(json.loads(compact_json(raw)), json.loads(raw))
        self.assertEqual(compact_json(expected), expected)

    def test_malformed_json_is_not_silently_repaired(self):
        with self.assertRaises(ValueError):
            compact_json(b'{"x": 1 2}')

    def fixture(self, root: Path):
        (root / "index.html").write_text("<html></html>")
        resources = [{"id": "company_" + name, "path_template": "/data/v5/" + name + "/{SYMBOL}.json", "format": "json"}
                     for name in ("history", "news", "earnings")]
        resources.append({"id": "multi_index_sentiment", "path": "/data/v5/index_sentiment.json", "format": "json"})
        (root / "agent-manifest.json").write_text(json.dumps({"schema_version": 3, "resources": resources}))
        payload = json.dumps({"daily": [{"score": -0.12345678901234567, "missing": None, "summary": "preserve this string"}] * 1000}, indent=2).encode()
        for name in ["data/ticker/AAPL.json", *PACKED, *UNCHANGED]:
            path = root / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(payload)
        return payload

    def test_export_gzip_roundtrip_preserves_exact_bytes_and_all_other_paths(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            payload = self.fixture(root)
            paths_before = {str(p.relative_to(root)) for p in root.rglob("*") if p.is_file()}
            metrics = compact_export(root, SNAPSHOT)
            paths_after = {str(p.relative_to(root)) for p in root.rglob("*") if p.is_file()}
            self.assertEqual(paths_after, (paths_before - set(PACKED)) | {p + ".gz" for p in PACKED})
            self.assertEqual(metrics["packed_files"], 3)
            self.assertEqual(metrics["compacted_files"], 1)
            self.assertGreater(metrics["saved_bytes"], 0)
            for name in PACKED:
                self.assertEqual(gzip.decompress((root / (name + ".gz")).read_bytes()), payload)
                self.assertFalse((root / name).exists())
            self.assertEqual((root / "data/ticker/AAPL.json").read_bytes(), compact_json(payload))
            for name in UNCHANGED:
                self.assertEqual(hashlib.sha256((root / name).read_bytes()).digest(), hashlib.sha256(payload).digest())
            manifest = json.loads((root / "agent-manifest.json").read_bytes())
            self.assertEqual(manifest["schema_version"], 5)
            self.assertEqual(manifest["company_data_snapshot"], SNAPSHOT)
            for resource in manifest["resources"][:3]:
                self.assertTrue(resource["path_template"].endswith(".json.gz"))
                self.assertTrue(resource["url_template"].startswith("https://raw.githubusercontent.com/HaroldZhao2025/market-sentiment-web/" + SNAPSHOT))
                self.assertTrue(resource["url_template"].endswith(".json"))
                self.assertEqual(resource["url_format"], "json")
            self.assertEqual(manifest["resources"][3]["path"], "/data/v5/index_sentiment.json")
            self.assertEqual(compact_export(root, SNAPSHOT)["saved_bytes"], 0)

    def test_capacity_guard_remains_fail_closed(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            self.fixture(root)
            with patch("compact_pages_export.PAGES_LIMIT", 1024):
                with self.assertRaisesRegex(ValueError, "Pages export exceeds"):
                    compact_export(root, SNAPSHOT)

    def test_budget_offloads_verified_groups_and_keeps_source(self):
        with tempfile.TemporaryDirectory() as directory:
            base = Path(directory)
            root, source = base / "out", base / "public"
            root.mkdir()
            payload = self.fixture(root)
            # Build a real content-addressed event fixture.
            event = root / "data/v5/event_archive"
            (event / "articles-hash.json").unlink()
            digest = hashlib.sha256(payload).hexdigest()
            name = "articles-" + digest + ".json"
            (event / name).write_bytes(payload)
            (event / "manifest.json").write_text(json.dumps({
                "article_shards": [{"file": name, "sha256": digest, "bytes": len(payload)}],
                "instance_shards": [],
            }))
            shutil.copytree(root, source)
            # Force all eligible duplicate caches to move, while core data stays.
            with patch("compact_pages_export.PAGES_TARGET", 1):
                metrics = compact_export(root, SNAPSHOT, source)
                again = compact_export(root, SNAPSHOT, source)
            self.assertEqual(metrics["remote_groups"], 4)
            self.assertEqual(metrics["offloaded_files"], 5)
            self.assertEqual(again["offloaded_files"], 0)
            for name in PACKED:
                self.assertEqual((source / name).read_bytes(), payload)
                self.assertFalse((root / (name + ".gz")).exists())
            manifest = json.loads((root / "agent-manifest.json").read_bytes())
            for resource in manifest["resources"][:3]:
                self.assertEqual(resource["storage"], "immutable_source")
                self.assertNotIn("path_template", resource)
                self.assertIn(SNAPSHOT, resource["url_template"])
            event_resource = next(r for r in manifest["resources"] if r["id"] == "event_archive")
            self.assertEqual(event_resource["storage"], "immutable_source")
            self.assertNotIn("path", event_resource)
            self.assertTrue((source / "data/v5/event_archive/manifest.json").is_file())
            self.assertTrue((root / "data/v5/index_sentiment.json").is_file())

    def test_offload_refuses_missing_or_mismatched_source(self):
        with tempfile.TemporaryDirectory() as directory:
            base = Path(directory)
            root, source = base / "out", base / "public"
            root.mkdir()
            self.fixture(root)
            shutil.copytree(root, source)
            (source / "data/v5/event_archive/articles-hash.json").write_bytes(b"not the source")
            with patch("compact_pages_export.PAGES_TARGET", 1):
                with self.assertRaisesRegex(ValueError, "mismatched immutable source"):
                    compact_export(root, SNAPSHOT, source)
            self.assertTrue((root / "data/v5/event_archive/articles-hash.json").is_file())

    def test_requires_immutable_commit(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            self.fixture(root)
            with self.assertRaises(ValueError):
                compact_export(root, "main")
            self.assertTrue((root / PACKED[0]).is_file())


if __name__ == "__main__":
    unittest.main()
