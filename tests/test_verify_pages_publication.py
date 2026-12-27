import gzip
import hashlib
import json
from pathlib import Path
import sys
import subprocess
import tempfile
import os
from unittest.mock import patch
from urllib.error import HTTPError
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
import verify_pages_publication as live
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
        for name, summary in (
            ("earnings_coverage", {"company_count": 1, "complete_company_count": 1,
                                   "companies": [{"ticker": "AAPL", "status": "complete"}]}),
            ("earnings_fulfillment_status", {"batch_index": 2, "rescore": {"attempted": 1, "corrected": 1}}),
        ):
            path = "data/v5/" + name + ".json"
            data = json.dumps({**summary, "source_policy": "free_public_only"}).encode()
            files[RAW + path] = files[SITE + "/" + path] = data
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

    def test_sparse_checkout_checks_exact_mirrors_without_raw(self):
        files, _, _ = self.fixture()
        with tempfile.TemporaryDirectory() as tmp:
            def git(*args):
                return subprocess.check_output(["git", "-C", tmp, *args]).decode().strip()

            git("init", "-q")
            for url, data in files.items():
                if url.startswith(RAW):
                    path = Path(tmp, "apps/web/public", url[len(RAW):])
                    path.parent.mkdir(parents=True, exist_ok=True)
                    path.write_bytes(data)
            git("add", "-f", "apps")
            git("-c", "user.name=test", "-c", "user.email=test@example.org", "commit", "-qm", "snapshot")
            commit = git("rev-parse", "HEAD")
            git("sparse-checkout", "set", "--cone", "scripts")
            self.assertFalse(Path(tmp, "apps").exists())
            key = SITE + "/agent-manifest.json"
            files[key] = files[key].replace(SNAP.encode(), commit.encode())

            def pages_only(url):
                if url.startswith(RAW_PREFIX):
                    raise HTTPError(url, 503, "Backend.max_conn reached", {}, None)
                return files[url.split("?")[0]]

            with patch.dict(os.environ, {"GIT_DIR": str(Path(tmp, ".git")), "GIT_WORK_TREE": tmp}):
                self.assertEqual(verify(SITE, commit, pages_only)["company_files"], 9)
                files[SITE + "/data/v5/news/AAPL.json.gz"] = gzip.compress(b'{"wrong":true}')
                with self.assertRaisesRegex(ValueError, "differ from Git snapshot"):
                    verify(SITE, commit, pages_only)

    def test_remote_only_outage_stays_a_failure(self):
        _, get, _ = self.fixture(["data/v5/news"])
        def outage(url):
            if url.startswith(RAW_PREFIX):
                raise HTTPError(url, 503, "Backend.max_conn reached", {}, None)
            return get(url)
        with patch.object(live, "matches_checkout", return_value=True):
            with self.assertRaises(HTTPError):
                verify(SITE, SNAP, outage)

    def test_retry_honors_server_and_reuses_immutable_data(self):
        _, get, _ = self.fixture(["data/v5/news"])
        calls = []
        def busy_once(url):
            calls.append(url)
            if url.endswith("/news/MSFT.json") and calls.count(url) == 1:
                raise HTTPError(url, 503, "Backend.max_conn reached", {"Retry-After": "35"}, None)
            return get(url)
        with patch.object(sys, "argv", ["verify", "--site", SITE, "--snapshot", SNAP]), \
                patch.object(live, "get_bytes", busy_once), patch.object(live.time, "sleep") as sleep:
            live.main()
        self.assertGreaterEqual(sleep.call_args.args[0], 35)
        self.assertEqual(calls.count(RAW + "data/v5/news/AAPL.json"), 1)
        self.assertEqual(sum("agent-manifest.json?" in url for url in calls), 2)

    def test_retry_budget_is_bounded(self):
        error = HTTPError(SITE, 429, "Busy", {"Retry-After": "1800"}, None)
        with patch.object(sys, "argv", ["verify", "--site", SITE, "--snapshot", SNAP]), \
                patch.object(live, "get_bytes", side_effect=error), patch.object(live.time, "sleep") as sleep:
            with self.assertRaises(HTTPError):
                live.main()
            sleep.assert_not_called()

    def test_local_gzip_matches_raw(self):
        _, get, _ = self.fixture()
        self.assertEqual(verify(SITE, SNAP, get), {"pages": 8, "company_files": 9, "archive_shards": 1, "earnings_summaries": 2})

    def test_rejects_changed_earnings_bytes_even_with_current_manifest(self):
        for name in ("earnings_coverage", "earnings_fulfillment_status"):
            files, get, _ = self.fixture()
            files[SITE + "/data/v5/" + name + ".json"] += b" "
            with self.assertRaisesRegex(ValueError, "Stale earnings summary"):
                verify(SITE, SNAP, get)

    def test_companies_page_must_separate_legacy_from_current_scores(self):
        files, get, _ = self.fixture()
        key = "data/v5/earnings_coverage.json"
        coverage = json.loads(files[RAW + key])
        coverage.update(schema_version=2, current_score_company_count=0, legacy_complete_call_count=1)
        coverage["companies"][0]["current_score_calls"] = 0
        files[RAW + key] = files[SITE + "/" + key] = json.dumps(coverage).encode()
        html = b'<html><section data-complete-call-companies="1" data-current-score-companies="0"></section></html>'
        files[SITE + "/companies/"] = html
        self.assertEqual(verify(SITE, SNAP, get)["earnings_summaries"], 2)
        files[SITE + "/companies/"] = html.replace(b'="0"', b'="1"')
        with self.assertRaisesRegex(ValueError, "Live Companies page"):
            verify(SITE, SNAP, get)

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
