import unittest

from verify_incident_desk import ASSETS, DEFAULT_URL, expected_release, verify

REVISION = "a" * 40
CONSOLE = "projects/ticket_drop/console"
EVIDENCE = "projects/ticket_drop/INTEGRATION.md"


class ReleaseTest(unittest.TestCase):
    def setUp(self):
        self.blobs = {
            f"{CONSOLE}/index.html": b'<a href="../INTEGRATION.md">Evidence</a>\n',
            EVIDENCE: b"# captured replay\n",
            **{f"{CONSOLE}/{name}": name.encode() for name in ASSETS},
        }

    def read(self, revision, path):
        self.assertEqual(revision, REVISION)
        return self.blobs[path]

    def get(self, path):
        expected = expected_release(REVISION, self.read)
        return expected[path.removeprefix(DEFAULT_URL) or "index.html"]

    def test_matches_all_six_and_uses_pinned_link(self):
        expected = expected_release(REVISION, self.read)
        self.assertIn(f"/blob/{REVISION}/{EVIDENCE}".encode(), expected["index.html"])
        self.assertEqual(len(verify(DEFAULT_URL, expected, self.get)), 6)

    def test_corrupted_capture_reported(self):
        expected = expected_release(REVISION, self.read)
        with self.assertRaisesRegex(ValueError, "native-capture.js: expected"):
            verify(DEFAULT_URL, expected, lambda url: b"altered" if url.endswith("native-capture.js") else self.get(url))

    def test_stale_index_reported_even_when_scripts_match(self):
        expected = expected_release(REVISION, self.read)
        with self.assertRaisesRegex(ValueError, "index.html: expected"):
            verify(DEFAULT_URL, expected, lambda url: self.get(url).replace(REVISION.encode(), b"b" * 40))

    def test_unsafe_base_and_bad_revision_rejected_before_access(self):
        with self.assertRaises(ValueError):
            verify("https://ok.example/?token=bad", {}, self.get)
        with self.assertRaises(ValueError):
            expected_release("main", self.read)

    def test_missing_evidence_aborts_before_network(self):
        del self.blobs[EVIDENCE]
        with self.assertRaises(KeyError):
            expected_release(REVISION, self.read)
