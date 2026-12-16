"""Regression tests for the shared compile-cache root cap."""

from __future__ import annotations

import fcntl
import os
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from scripts import exi_cache


def add_slot(space: Path, number: int, built_at: int) -> Path:
    """Create a slot with a target and a distinct last-build time."""
    slot = space / f"slot-{number}"
    target = slot / "target"
    target.mkdir(parents=True)
    (target / "blob").write_bytes(b"x" * 16)
    built = slot / "sources" / "built"
    built.parent.mkdir()
    built.write_text("built")
    os.utime(built, (built_at, built_at))
    (slot / "compile.lock").touch()
    return slot


def target_count(space: Path) -> int:
    """The fake disk usage: one unit for each surviving target."""
    return sum(1 for slot in space.glob("slot-*") if (slot / "target").exists())


class LimitSpaceTest(unittest.TestCase):
    def limit(self, space: Path, current: Path, cap: int) -> None:
        with (
            mock.patch.object(exi_cache, "SPACE_LIMIT_BYTES", cap),
            mock.patch.object(exi_cache, "space_bytes", target_count),
        ):
            exi_cache.limit_space(space, current)

    def test_only_current_slot_is_evicted_as_a_last_resort(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            space = Path(temporary)
            current = add_slot(space, 0, 1)
            self.limit(space, current, 0)
            self.assertFalse((current / "target").exists())

    def test_oldest_unlocked_target_goes_first_and_current_survives(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            space = Path(temporary)
            oldest = add_slot(space, 0, 1)
            current = add_slot(space, 1, 2)
            self.limit(space, current, 1)
            self.assertFalse((oldest / "target").exists())
            self.assertTrue((current / "target").exists())

    def test_locked_slot_is_skipped_while_room_remains(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            space = Path(temporary)
            locked = add_slot(space, 0, 1)
            middle = add_slot(space, 1, 2)
            current = add_slot(space, 2, 3)
            with (locked / "compile.lock").open("a+") as handle:
                fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
                self.limit(space, current, 2)
                self.assertTrue((locked / "target").exists())
                self.assertFalse((middle / "target").exists())
                self.assertTrue((current / "target").exists())

    def test_locked_older_slot_survives_and_current_is_evicted(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            space = Path(temporary)
            locked = add_slot(space, 0, 1)
            current = add_slot(space, 1, 2)
            with (locked / "compile.lock").open("a+") as handle:
                fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
                self.limit(space, current, 0)
                self.assertTrue((locked / "target").exists())
                self.assertFalse((current / "target").exists())


if __name__ == "__main__":
    unittest.main()
