import gzip
import hashlib
import json
from pathlib import Path
import sys
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
from verify_pages_publication import verify, RAW_PREFIX, SAMPLES, KINDS, ROUTES, ARCHIVE

SNAP = "a" * 40
SITE = "https://example.github.io/market-sentiment-web"
RAW = RAW_PREFIX + SNAP + "/apps/web/public/"


class PublicationTests(unittest.TestCase):
    def fixture(self, remote=()):
        remote = set(remote)
        payload = b'{"s":-0.123456789,"missing":null}'
        files, resources = {}, []
        for kind in KINDS:
            directory = "data/v5/" + kind
            resource = {"id": "company_" + kind,
                        "url_template": RAW + directory + "/{SYMBOL}.json",
                        "storage": "immutable_source" if directory in remote else "pages_gzip"}
            if directory not in remote:
                resource["path_template"] = "/" + directory + "/{SYMBOL}.json.gz"
            resources.append(resource)
            for symbol in SAMPLES:
                path = directory + "/" + symbol + ".json"
                files[RAW + path] = payload
                if directory not in remote:
                    files[SITE + "/" + path + ".gz"] = gzip.compress(payload)
        digest = hashlib.sha256(payload).hexdigest()
        name = "articles-" + digest + ".json"
        archive = json.dumps({"article_shards": [{"file": name, "bytes": len(payload), "sha256": digest}], "instance_shards": []}).encode()
        event = {"id": "event_archive", "url": RAW + ARCHIVE + "/manifest.json",
                 "storage": "immutable_source" if ARCHIVE in remote else "pages_json"}
        files[event["url"]] = archive
        files[RAW + ARCHIVE + "/" + name] = payload
        if ARCHIVE not in remote:
            event["path"] = "/" + ARCHIVE + "/manifest.json"
            files[SITE + event["path"]] = archive
            files[SITE + "/" + ARCHIVE + "/" + name] = payload
        resources.append(event)
        files[SITE + "/agent-manifest.json"] = json.dumps({
            "schema_version": 5, "company_data_snapshot": SNAP,
            "company_data_delivery": {"remote_only_groups": sorted(remote)},
            "resources": resources}).encode()
        for path in ROUTES:
            files[SITE + "/" + path] = b"<!doctype html><html></html>"
        def get(url):
            return files[url.split("?")[0]]
        return files, get, name

    def test_local_gzip_matches_raw(self):
        _, get, _ = self.fixture()
        self.assertEqual(verify(SITE, SNAP, get), {"pages": 7, "company_files": 9, "archive_shards": 1})

    def test_all_data_remote(self):
        _, get, _ = self.fixture([*["data/v5/" + kind for kind in KINDS], ARCHIVE])
        self.assertEqual(verify(SITE, SNAP, get)["company_files"], 9)

    def test_stale_manifest_rejected(self):
        files, get, _ = self.fixture()
        path = SITE + "/agent-manifest.json"
        manifest = json.loads(files[path])
        manifest["company_data_snapshot"] = "b" * 40
        files[path] = json.dumps(manifest).encode()
        with self.assertRaisesRegex(ValueError, "expected schema/snapshot"):
            verify(SITE, SNAP, get)

    def test_wrong_gzip_and_corrupt_event_rejected(self):
        files, get, _ = self.fixture()
        files[SITE + "/data/v5/news/AAPL.json.gz"] = gzip.compress(b'{"wrong":true}')
        with self.assertRaisesRegex(ValueError, "gzip/source mismatch"):
            verify(SITE, SNAP, get)
        files, get, name = self.fixture()
        files[SITE + "/" + ARCHIVE + "/" + name] = b"bad"
        with self.assertRaisesRegex(ValueError, "event shard integrity mismatch"):
            verify(SITE, SNAP, get)


if __name__ == "__main__":
    unittest.main()
