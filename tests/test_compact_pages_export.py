import hashlib
import contextlib
import io
import json
from pathlib import Path
import sys
import tempfile
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
from compact_pages_export import compact_export, compact_json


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

    def test_export_keeps_every_path_and_archive_hash(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            payload = b'{\n  "daily": [ { "score": 0.1234567890123456789 } ]\n}\n'
            paths = ["data/ticker/AAPL.json", "data/v5/history/AAPL.json",
                     "data/v5/news/AAPL.json", "data/v5/earnings/AAPL.json",
                     "data/v5/event_archive/articles-hash.json",
                     "data/v5/event_archive/manifest.json", "data/v5/index_sentiment.json"]
            (root / "index.html").write_text("<html></html>")
            for name in paths:
                path = root / name
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_bytes(payload)
            before = {str(p.relative_to(root)) for p in root.rglob("*") if p.is_file()}
            archive_digest = hashlib.sha256(payload).hexdigest()
            report = io.StringIO()
            with contextlib.redirect_stdout(report):
                metrics = compact_export(root)
            self.assertIn("PAGES GROUP | data/v5/event_archive files=2 bytes=", report.getvalue())
            self.assertIn("PAGES GROUP | data/v5/news files=1 bytes=", report.getvalue())
            after = {str(p.relative_to(root)) for p in root.rglob("*") if p.is_file()}
            self.assertEqual(before, after)
            self.assertEqual(metrics["compacted_files"], 4)
            self.assertGreater(metrics["saved_bytes"], 0)
            for name in paths[:4]:
                self.assertEqual((root / name).read_bytes(), compact_json(payload))
            for name in paths[4:]:
                self.assertEqual(hashlib.sha256((root / name).read_bytes()).hexdigest(), archive_digest)
            self.assertEqual(compact_export(root)["saved_bytes"], 0)


if __name__ == "__main__":
    unittest.main()
