import json
from pathlib import Path
import tempfile
import unittest

from market_sentiment.event_archive import (
    load_article_archive, persist_event_archive, read_shards, write_shards, MANIFEST,
)


class EventArchiveTests(unittest.TestCase):
    def test_byte_bounded_round_trip_and_corruption(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            rows = [{"event_id": str(i), "title": "é" * 30} for i in range(20)]
            specs = write_shards(root, "articles", rows, max_bytes=350)
            self.assertGreater(len(specs), 1)
            self.assertTrue(all(s["bytes"] <= 350 for s in specs))
            self.assertEqual(read_shards(root, specs, len(rows)), rows)
            (root / specs[0]["file"]).write_bytes(b"[]")
            with self.assertRaisesRegex(ValueError, "checksum"):
                read_shards(root, specs, len(rows))

    def test_legacy_migration_and_full_archive_not_preview(self):
        with tempfile.TemporaryDirectory() as temp:
            public, state = Path(temp) / "public", Path(temp) / "state"
            public.mkdir()
            state.mkdir()
            old = [{"event_id": str(i), "date": "2026-12-01"} for i in range(1100)]
            (state / "events.json").write_text(json.dumps({"events": old[:600]}))
            (public / "events.json").write_text(json.dumps({"events": old[500:]}))
            full = load_article_archive(public, state)
            self.assertEqual(len(full["events"]), 1100)
            manifest = persist_event_archive(public, state, full, {"event_instances": [], "clustering": {}})
            self.assertEqual(manifest["article_count"], 1100)
            self.assertEqual(len(json.loads((public / "events.json").read_text())["events"]), 1000)
            self.assertEqual(len(load_article_archive(public, state)["events"]), 1100)
            (public / MANIFEST).unlink()
            with self.assertRaisesRegex(ValueError, "manifest is missing"):
                load_article_archive(public, state)


if __name__ == "__main__":
    unittest.main()
