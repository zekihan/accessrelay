"""Renovate bumps the GoAccess image tag only; the bundled source must move with it."""
from pathlib import Path
import re
import unittest

ROOT = Path(__file__).resolve().parents[2]
DOCKERFILE = (ROOT / "Dockerfile").read_text()
SMOKE = (ROOT / "scripts/container_smoke.sh").read_text()


class GoAccessPinTests(unittest.TestCase):
    def test_image_tag_is_three_part_and_digest_pinned(self):
        found = re.findall(r"^FROM docker\.io/allinurl/goaccess:(\d+\.\d+\.\d+)@sha256:[0-9a-f]{64}$", DOCKERFILE, re.M)
        self.assertEqual(len(found), 1, "GoAccess image needs a three-part tag and a digest")

    def test_source_tarball_matches_image_tag(self):
        version = re.search(r"^FROM docker\.io/allinurl/goaccess:(\d+\.\d+\.\d+)@", DOCKERFILE, re.M).group(1)
        versions = set(re.findall(r"goaccess-(\d+\.\d+\.\d+)\.tar\.gz", DOCKERFILE))
        versions |= set(re.findall(r"goaccess-(\d+\.\d+\.\d+)/COPYING", DOCKERFILE))
        versions |= set(re.findall(r"source-(\d+\.\d+\.\d+)\.tar\.gz", DOCKERFILE + SMOKE))
        versions |= set(re.findall(r"goaccess-(\d+\.\d+\.\d+)/COPYING", SMOKE))
        self.assertEqual(versions, {version}, "update the source tarball URL, checksum and file names together with the image")
        self.assertRegex(DOCKERFILE, r"--checksum=sha256:[0-9a-f]{64} https://tar\.goaccess\.io/goaccess-%s\.tar\.gz" % re.escape(version))


if __name__ == "__main__":
    unittest.main()
