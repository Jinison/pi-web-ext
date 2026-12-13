#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Durability regressions: FULL WAL commits, atomic terminal snapshots, Pi JSONL recovery."""
from __future__ import annotations

import importlib.util
import json
import queue
import sqlite3
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
_spec = importlib.util.spec_from_file_location("persistence_scheduler", ROOT / "runtime" / "scheduler.py")
assert _spec and _spec.loader
scheduler = importlib.util.module_from_spec(_spec)
sys.modules[_spec.name] = scheduler
_spec.loader.exec_module(scheduler)


class PersistenceTests(unittest.TestCase):
    def setUp(self) -> None:
        with scheduler.STATE["lock"]:
            scheduler.STATE.update({
                "tasks": {}, "order": [], "queue": queue.Queue(), "workers": [],
                "clients": set(), "token": "", "canonical_host": "", "scheduler": None,
            })

    def make_scheduler(self, root: str) -> scheduler.Scheduler:
        sch = scheduler.Scheduler("/bin/true", root, 1, root)
        self.addCleanup(sch.store.close)
        return sch

    def make_task(self, sch: scheduler.Scheduler, *, status: str = scheduler.QUEUED) -> scheduler.Task:
        task = scheduler.Task(
            id="20261212_100000_abcdef", name="durability", cwd=str(sch.state_dir),
            prompt="persist this task", session_dir=str(sch.sessions_dir / "20261212_100000_abcdef"),
            status=status,
        )
        with scheduler.STATE["lock"]:
            scheduler.STATE["tasks"][task.id] = task
            scheduler.STATE["order"].append(task.id)
        Path(task.session_dir).mkdir(parents=True, exist_ok=True)
        sch.store.insert(task)
        return task

    def test_sqlite_uses_wal_and_full_synchronous(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            sch = self.make_scheduler(td)
            self.assertEqual(str(sch.store._one("PRAGMA journal_mode")[0]).lower(), "wal")
            # SQLite numeric value 2 is SQLITE_SYNC_FULL.
            self.assertEqual(int(sch.store._one("PRAGMA synchronous")[0]), 2)
            sch.store.close()

    def test_terminal_row_and_snapshot_commit_atomically(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            sch = self.make_scheduler(td)
            task = self.make_task(sch, status=scheduler.RUNNING)
            sch.store.write_snapshot(task.id, {"version": "old"})
            task.status = scheduler.DONE
            task.finished_at = 100.0
            task.end_reason = "agent_settled"
            before = sch.store.snapshot(task.id)
            self.assertEqual(before, {"version": "old"})
            sch.store._write(
                "CREATE TRIGGER reject_snapshot BEFORE INSERT ON snapshots "
                "BEGIN SELECT RAISE(ABORT, 'injected snapshot failure'); END", ())
            with self.assertRaises(sqlite3.IntegrityError):
                sch.store.commit_finished(task, {"version": "new"})
            row = sch.store.row(task.id)
            self.assertIsNotNone(row)
            self.assertEqual(row["status"], scheduler.RUNNING)
            self.assertEqual(sch.store.snapshot(task.id), {"version": "old"})
            sch.store.close()

    def test_terminal_row_and_snapshot_are_both_visible_after_commit(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            sch = self.make_scheduler(td)
            task = self.make_task(sch, status=scheduler.DONE)
            task.finished_at = 200.0
            task.end_reason = "agent_settled"
            payload = {"version": 1, "log": [{"kind": "text", "text": "saved"}]}
            sch.store.commit_finished(task, payload)
            self.assertEqual(sch.store.row(task.id)["status"], scheduler.DONE)
            self.assertEqual(sch.store.snapshot(task.id), payload)
            sch.store.close()

    def test_restart_recovers_pi_jsonl_metadata_when_sqlite_lagged(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            sch = self.make_scheduler(td)
            task = self.make_task(sch, status=scheduler.FAILED)
            task.session_file = ""
            task.session_id = ""
            sch.store.update(task)
            session_file = Path(task.session_dir) / "2026-12-12T10-00-00-000Z_pi-session.jsonl"
            header = {
                "type": "session", "version": 3, "id": "pi-session-id",
                "timestamp": "2026-12-12T10:00:00.000Z", "cwd": task.cwd,
            }
            entry = {
                "type": "message", "id": "entry1", "parentId": None,
                "timestamp": "2026-12-12T10:00:01.000Z",
                "message": {"role": "user", "content": "persist this task"},
            }
            session_file.write_text(
                json.dumps(header, ensure_ascii=False) + "\n" +
                json.dumps(entry, ensure_ascii=False) + "\n", encoding="utf-8")
            sch.store.close()

            # New process reconstructs task metadata from SQLite and checks the task-owned JSONL.
            with scheduler.STATE["lock"]:
                scheduler.STATE.update({"tasks": {}, "order": [], "queue": queue.Queue(), "workers": []})
            restarted = self.make_scheduler(td)
            restored = scheduler.STATE["tasks"][task.id]
            self.assertEqual(restored.session_id, "pi-session-id")
            self.assertEqual(Path(restored.session_file).resolve(), session_file.resolve())
            self.assertEqual(session_file.read_text(encoding="utf-8").splitlines()[0], json.dumps(header, ensure_ascii=False))
            restarted.store.close()

    def test_restart_ignores_invalid_or_out_of_scope_session_files(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            sch = self.make_scheduler(td)
            task = self.make_task(sch, status=scheduler.FAILED)
            task.session_file = ""
            task.session_id = ""
            sch.store.update(task)
            owned = Path(task.session_dir)
            (owned / "broken.jsonl").write_text("{broken\n", encoding="utf-8")
            sibling = sch.sessions_dir / "20261212_100001_aaaaaa"
            sibling.mkdir(parents=True)
            (sibling / "other.jsonl").write_text(json.dumps({
                "type": "session", "version": 3, "id": "foreign", "timestamp": "t", "cwd": td,
            }) + "\n", encoding="utf-8")
            sch.store.close()
            with scheduler.STATE["lock"]:
                scheduler.STATE.update({"tasks": {}, "order": [], "queue": queue.Queue(), "workers": []})
            restarted = self.make_scheduler(td)
            restored = scheduler.STATE["tasks"][task.id]
            self.assertEqual(restored.session_id, "")
            self.assertEqual(restored.session_file, "")
            restarted.store.close()


if __name__ == "__main__":
    unittest.main()
