#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""网页 Pi 工程纪律的失败测试（RED 阶段先提交）。"""

from __future__ import annotations

import importlib.util
import sqlite3
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SCHEDULER_PATH = ROOT / "runtime" / "scheduler.py"

_spec = importlib.util.spec_from_file_location("pi_web_ext_scheduler", SCHEDULER_PATH)
assert _spec and _spec.loader
scheduler = importlib.util.module_from_spec(_spec)
sys.modules[_spec.name] = scheduler
_spec.loader.exec_module(scheduler)


class LuoboPolicyTests(unittest.TestCase):
    def test_daily_keeps_original_prompt(self) -> None:
        policy = scheduler.normalize_task_policy({"prompt": "整理笔记"})
        self.assertEqual(policy["workMode"], "daily")
        self.assertEqual(policy["authorization"], "read_only_audit")
        self.assertEqual(policy["verification"], "pending")
        self.assertEqual(policy["effectivePrompt"], "整理笔记")

    def test_engineering_injects_fixed_rules(self) -> None:
        policy = scheduler.normalize_task_policy({"prompt": "修复支付回调", "workMode": "engineering"})
        self.assertEqual(policy["workMode"], "engineering")
        self.assertIn("权威事实源", policy["effectivePrompt"])
        self.assertIn("PASS", policy["effectivePrompt"])
        self.assertIn("PENDING_VERIFICATION", policy["effectivePrompt"])
        self.assertIn("INFRA", policy["effectivePrompt"])
        self.assertIn("owner", policy["effectivePrompt"])

    def test_invalid_work_mode_is_rejected(self) -> None:
        with self.assertRaises(ValueError):
            scheduler.normalize_task_policy({"prompt": "x", "workMode": "hacker"})

    def test_pass_without_evidence_is_rejected(self) -> None:
        with self.assertRaises(ValueError):
            scheduler.normalize_task_policy({"prompt": "x", "workMode": "engineering", "verification": "pass"})

    def test_write_authorization_without_note_is_rejected(self) -> None:
        with self.assertRaises(ValueError):
            scheduler.normalize_task_policy({
                "prompt": "x", "workMode": "engineering",
                "authorization": "owner_approved_write",
            })

    def test_write_authorization_with_note_is_accepted(self) -> None:
        policy = scheduler.normalize_task_policy({
            "prompt": "x", "workMode": "engineering",
            "authorization": "owner_approved_write",
            "authorizationNote": "owner approved in issue 42",
        })
        self.assertEqual(policy["authorization"], "owner_approved_write")
        self.assertEqual(policy["authorizationNote"], "owner approved in issue 42")

    def test_non_string_note_and_evidence_are_rejected(self) -> None:
        with self.assertRaises(ValueError):
            scheduler.normalize_task_policy({
                "prompt": "x", "workMode": "engineering",
                "authorization": "owner_approved_write",
                "authorizationNote": 123,
            })
        with self.assertRaises(ValueError):
            scheduler.normalize_task_policy({
                "prompt": "x", "workMode": "engineering",
                "verification": "pass", "evidence": {"x": 1},
            })

    def test_task_json_exposes_policy_fields_and_keeps_original_prompt(self) -> None:
        sch = object.__new__(scheduler.Scheduler)
        task = scheduler.Task(
            id="20261207_120000_abcdef", name="支付回调", cwd="/tmp",
            prompt="修复支付回调",
            work_mode="engineering", authorization="read_only_audit",
            verification="pending", evidence="", authorization_note="",
            effective_prompt="【工程纪律】修复支付回调",
        )
        data = sch.task_json(task)
        self.assertEqual(data["workMode"], "engineering")
        self.assertEqual(data["authorization"], "read_only_audit")
        self.assertEqual(data["verification"], "pending")
        self.assertEqual(data["effectivePrompt"], "【工程纪律】修复支付回调")
        self.assertEqual(data["prompt"], "修复支付回调")

    def test_legacy_database_migrates_with_defaults(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            db = Path(td) / "state.db"
            conn = sqlite3.connect(str(db))
            conn.execute("""
                CREATE TABLE sessions (
                    id TEXT PRIMARY KEY, name TEXT NOT NULL DEFAULT '', prompt TEXT NOT NULL DEFAULT '',
                    cwd TEXT NOT NULL DEFAULT '', status TEXT NOT NULL DEFAULT 'queued',
                    end_reason TEXT NOT NULL DEFAULT '', error TEXT NOT NULL DEFAULT '',
                    exit_code INTEGER, created_at REAL NOT NULL DEFAULT 0, started_at REAL,
                    ended_at REAL, last_activity_at REAL, tokens_input INTEGER NOT NULL DEFAULT 0,
                    tokens_output INTEGER NOT NULL DEFAULT 0, tokens_total INTEGER NOT NULL DEFAULT 0,
                    tool_calls INTEGER NOT NULL DEFAULT 0, turn_count INTEGER NOT NULL DEFAULT 0,
                    span_count INTEGER NOT NULL DEFAULT 0, archived INTEGER NOT NULL DEFAULT 0,
                    pinned INTEGER NOT NULL DEFAULT 0, session_dir TEXT NOT NULL DEFAULT ''
                )
            """)
            conn.execute("INSERT INTO sessions (id, name, prompt, cwd) VALUES (?,?,?,?)",
                         ("20261207_120000_abcdef", "旧任务", "旧 prompt", "/tmp"))
            conn.commit()
            conn.close()

            store = scheduler.SessionStore(db)
            self.addCleanup(store.close)
            row = store.row("20261207_120000_abcdef")
            self.assertIsNotNone(row)
            self.assertEqual(row["work_mode"], "daily")
            self.assertEqual(row["authorization"], "read_only_audit")
            self.assertEqual(row["verification"], "pending")
            self.assertEqual(row["effective_prompt"], "")

            sch = object.__new__(scheduler.Scheduler)
            task = sch._row_to_task(row)
            self.assertEqual(task.work_mode, "daily")
            self.assertEqual(task.effective_prompt, "")
            self.assertEqual(task.prompt, "旧 prompt")


if __name__ == "__main__":
    unittest.main()
