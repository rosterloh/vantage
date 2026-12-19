#!/usr/bin/env python3
"""Tests for changelog_release.py."""

from __future__ import annotations

import subprocess
import sys
import tempfile
import unittest
from pathlib import Path


sys.dont_write_bytecode = True
SCRIPT = Path(__file__).with_name("changelog_release.py")

CHANGELOG = """# Changelog

## [Unreleased]

### Fixed

- Old fix.

## [1.0.0] - 2026-01-01

- First.
"""


def run(root: Path, *args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, str(SCRIPT), "--root", str(root), *args],
        capture_output=True,
        text=True,
    )


class ChangelogReleaseTest(unittest.TestCase):
    def test_prepare_merges_fragments_into_release_and_removes_them(self) -> None:
        with tempfile.TemporaryDirectory() as temp_dir:
            root = Path(temp_dir)
            (root / "CHANGELOG.md").write_text(CHANGELOG)
            frags = root / "changelog.d"
            frags.mkdir()
            (frags / "README.md").write_text("How to add fragments.\n")
            (frags / "12.added.md").write_text("- New thing.\n")
            (frags / "13.fixed.md").write_text("- Another fix.\n")
            notes = root / "notes.md"

            result = run(root, "prepare", "1.1.0", "--notes-file", str(notes))
            self.assertEqual(result.returncode, 0, result.stderr)

            expected = "### Added\n\n- New thing.\n\n### Fixed\n\n- Old fix.\n\n- Another fix.\n"
            self.assertEqual(notes.read_text(), expected)
            text = (root / "CHANGELOG.md").read_text()
            self.assertIn("## [Unreleased]\n\n## [1.1.0] - TBD\n\n" + expected, text)
            self.assertEqual([p.name for p in frags.iterdir()], ["README.md"])

            result = run(root, "finalize", "1.1.0", "--date", "2026-02-02")
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertIn("## [1.1.0] - 2026-02-02", (root / "CHANGELOG.md").read_text())

    def test_prepare_rejects_unknown_fragment_type_and_keeps_files(self) -> None:
        with tempfile.TemporaryDirectory() as temp_dir:
            root = Path(temp_dir)
            (root / "CHANGELOG.md").write_text(CHANGELOG)
            frags = root / "changelog.d"
            frags.mkdir()
            (frags / "12.feature.md").write_text("- Typo'd type.\n")

            result = run(root, "prepare", "1.1.0")
            self.assertNotEqual(result.returncode, 0)
            self.assertIn("unknown type 'feature'", result.stderr)
            self.assertEqual((root / "CHANGELOG.md").read_text(), CHANGELOG)
            self.assertTrue((frags / "12.feature.md").exists())


if __name__ == "__main__":
    unittest.main()
