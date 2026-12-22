#!/usr/bin/env python3
"""对话框与命令行双端切换模式的契约测试。"""
from __future__ import annotations

import importlib.util
import json
import queue
import re
import sqlite3
import sys
import tempfile
import threading
import unittest
import urllib.error
import urllib.request
from http.server import ThreadingHTTPServer
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
_spec = importlib.util.spec_from_file_location("dual_surface_scheduler", ROOT / "runtime" / "scheduler.py")
assert _spec and _spec.loader
scheduler = importlib.util.module_from_spec(_spec)
sys.modules[_spec.name] = scheduler
_spec.loader.exec_module(scheduler)


class DualSurfaceTests(unittest.TestCase):
    def setUp(self) -> None:
        with scheduler.STATE["lock"]:
            scheduler.STATE.update({
                "tasks": {}, "order": [], "queue": queue.Queue(), "workers": [],
                "clients": set(), "token": "", "canonical_host": "", "scheduler": None,
                "host": "127.0.0.1",
            })

    def make_scheduler(self, root: str) -> scheduler.Scheduler:
        sch = scheduler.Scheduler("/bin/true", root, 0, root)
        self.addCleanup(sch.shutdown)
        scheduler.STATE["scheduler"] = sch
        return sch

    def make_task(self, sch: scheduler.Scheduler, *, status: str = scheduler.QUEUED,
                  session_file: str = "", session_id: str = "") -> scheduler.Task:
        task = scheduler.Task(
            id="20261215_113000_d0a15f", name="dual-surface", cwd=str(sch.state_dir),
            prompt="test", session_dir=str(sch.sessions_dir / "20261215_113000_dualsurface"),
            status=status, session_file=session_file, session_id=session_id,
        )
        with scheduler.STATE["lock"]:
            scheduler.STATE["tasks"][task.id] = task
            scheduler.STATE["order"].append(task.id)
        Path(task.session_dir).mkdir(parents=True, exist_ok=True)
        if sch.store is not None:
            sch.store.insert(task)
        return task

    def test_task_json_defaults_chat_and_mode_switch_rejects_invalid(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            sch = self.make_scheduler(td)
            task = self.make_task(sch)
            self.assertEqual(task.interaction_mode, "chat")
            self.assertEqual(sch.task_json(task)["interactionMode"], "chat")
            result = sch.set_interaction_mode(task.id, "cli")
            self.assertTrue(result["ok"])
            self.assertEqual(task.interaction_mode, "cli")
            self.assertEqual(sch.task_json(task)["interactionMode"], "cli")
            bad = sch.set_interaction_mode(task.id, "shell")
            self.assertFalse(bad["ok"])
            self.assertIn(bad.get("error"), {"invalid_interaction_mode", "invalid_mode"})
            self.assertEqual(task.interaction_mode, "cli")

    def test_interaction_mode_schema_and_legacy_migration_default_chat(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            # 先由产品创建完整 schema，再模拟旧库删除新增列，验证启动迁移可恢复。
            first = scheduler.SessionStore(Path(td) / "state.db")
            initial_columns = {row[1] for row in first.conn.execute("PRAGMA table_info(sessions)")}
            self.assertIn("interaction_mode", initial_columns)
            first.conn.execute("ALTER TABLE sessions DROP COLUMN interaction_mode")
            first.conn.commit()
            first.close()
            store = scheduler.SessionStore(Path(td) / "state.db")
            self.addCleanup(store.close)
            columns = {row[1]: row for row in store.conn.execute("PRAGMA table_info(sessions)")}
            self.assertIn("interaction_mode", columns)
            store.conn.execute(
                "INSERT INTO sessions (id, name, interaction_mode) VALUES (?, ?, ?)",
                ("legacy", "old", "chat"),
            )
            store.conn.commit()
            row = store.conn.execute(
                "SELECT interaction_mode FROM sessions WHERE id = 'legacy'"
            ).fetchone()
            self.assertEqual(row[0], "chat")

    def test_cli_help_does_not_change_task(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            sch = self.make_scheduler(td)
            task = self.make_task(sch, status=scheduler.RUNNING)
            before = (task.status, task.prompt, task.interaction_mode)
            result = sch.submit_cli_command(task.id, "/help")
            self.assertTrue(result["ok"])
            self.assertEqual(result["action"], "help")
            self.assertEqual(before, (task.status, task.prompt, task.interaction_mode))
            records, total = sch.log_json(task.id)
            self.assertEqual(total, 1)
            self.assertEqual(records[0]["kind"], "cli_command")
            self.assertEqual(records[0]["command"], "/help")
            self.assertEqual(records[0]["status"], "ok")

    def test_cli_commands_are_persisted_with_cursor_replay(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            sch = self.make_scheduler(td)
            task = self.make_task(sch, status=scheduler.RUNNING)
            sch.steer = lambda tid, msg: True
            sch.follow_up = lambda tid, msg: True
            self.assertTrue(sch.submit_cli_command(task.id, "/help")["ok"])
            self.assertTrue(sch.submit_cli_command(task.id, "/steer first")["ok"])
            self.assertTrue(sch.submit_cli_command(task.id, "/follow second")["ok"])
            self.assertFalse(sch.submit_cli_command(task.id, "/wat")["ok"])

            full, total = sch.log_json(task.id)
            self.assertEqual(total, 4)
            self.assertEqual([r["seq"] for r in full], [1, 2, 3, 4])
            self.assertEqual([r["command"] for r in full],
                             ["/help", "/steer first", "/follow second", "/wat"])
            self.assertEqual([r["status"] for r in full], ["ok", "ok", "ok", "invalid_command"])

            partial, partial_total = sch.log_json(task.id, after=2)
            self.assertEqual(partial_total, 4)
            self.assertEqual([r["seq"] for r in partial], [3, 4])

            store = scheduler.SessionStore(Path(td) / "state.db")
            self.addCleanup(store.close)
            rows = store.task_log_rows(task.id)
            self.assertEqual([r["seq"] for r in rows], [1, 2, 3, 4])
            self.assertEqual(store.task_log_count(task.id), 4)

    def test_cli_running_commands_reuse_existing_controls(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            sch = self.make_scheduler(td)
            task = self.make_task(sch, status=scheduler.RUNNING)
            calls = []
            sch.steer = lambda tid, msg: calls.append(("steer", tid, msg)) or True
            sch.follow_up = lambda tid, msg: calls.append(("follow", tid, msg)) or True
            sch.abort = lambda tid: calls.append(("abort", tid)) or True
            self.assertTrue(sch.submit_cli_command(task.id, "/steer focus")["ok"])
            self.assertTrue(sch.submit_cli_command(task.id, "/follow next")["ok"])
            self.assertTrue(sch.submit_cli_command(task.id, "/abort")["ok"])
            self.assertEqual([item[0] for item in calls], ["steer", "follow", "abort"])

    def test_cli_terminal_resume_and_unavailable(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            sch = self.make_scheduler(td)
            task = self.make_task(
                sch, status=scheduler.DONE,
                session_file="session.jsonl", session_id="session-1",
            )
            child = scheduler.Task(id="child", name="child", cwd=td, prompt="resume")
            sch.resume_task = mock.Mock(return_value=child)
            result = sch.submit_cli_command(task.id, "/resume continue")
            self.assertTrue(result["ok"])
            self.assertEqual(result["action"], "resume")
            self.assertEqual(result.get("childTaskId"), "child")
            sch.resume_task.assert_called_once_with(task.id, "continue")

            sch.resume_task = mock.Mock(side_effect=scheduler.ResumeError("历史任务没有可恢复的 session 文件"))
            unavailable = sch.submit_cli_command(task.id, "/resume again")
            self.assertFalse(unavailable["ok"])
            self.assertEqual(unavailable.get("error"), "resume_failed")

    def test_cli_invalid_and_non_actionable_are_distinct(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            sch = self.make_scheduler(td)
            task = self.make_task(sch, status=scheduler.DONE)
            unsupported = sch.submit_cli_command(task.id, "/wat")
            self.assertFalse(unsupported["ok"])
            self.assertEqual(unsupported.get("error"), "invalid_command")
            actionable = sch.submit_cli_command(task.id, "/steer no")
            self.assertFalse(actionable["ok"])
            self.assertEqual(actionable.get("error"), "task_not_actionable")

    def test_bridge_evidence_contains_mode_and_cli_events(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            sch = self.make_scheduler(td)
            task = self.make_task(sch, status=scheduler.RUNNING)
            sch.set_interaction_mode(task.id, "cli")
            sch.abort = lambda tid: True
            sch.submit_cli_command(task.id, "/abort")
            evidence = sch.bridge_evidence_json(task.id)
            self.assertIsNotNone(evidence)
            kinds = {event.get("kind", event.get("type")) for event in evidence["events"]}
            self.assertIn("interaction_mode_changed", kinds)
            self.assertIn("cli_command", kinds)

    def post(self, base: str, path: str, body: object | None = None):
        data = None if body is None else json.dumps(body).encode()
        headers = {"Content-Type": "application/json"} if data is not None else {}
        req = urllib.request.Request(base + path, data=data, headers=headers, method="POST")
        try:
            with urllib.request.urlopen(req, timeout=3) as response:
                return response.status, json.loads(response.read())
        except urllib.error.HTTPError as exc:
            return exc.code, json.loads(exc.read())

    def test_http_mode_and_cli_routes_statuses_body_and_auth_compatibility(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            sch = self.make_scheduler(td)
            task = self.make_task(sch, status=scheduler.RUNNING)
            sch.steer = lambda tid, msg: True
            server = ThreadingHTTPServer(("127.0.0.1", 0), scheduler.HttpHandler)
            thread = threading.Thread(target=server.serve_forever, daemon=True); thread.start()
            base = f"http://127.0.0.1:{server.server_port}"
            try:
                status, body = self.post(base, f"/api/tasks/{task.id}/interaction-mode", {"mode": "cli"})
                self.assertEqual(status, 200); self.assertTrue(body["ok"])
                status, body = self.post(base, f"/api/tasks/{task.id}/cli-command", {"command": "/steer x"})
                self.assertEqual(status, 200); self.assertTrue(body["ok"])
                status, body = self.post(base, f"/api/tasks/{task.id}/interaction-mode", {"mode": "nope"})
                self.assertEqual(status, 400); self.assertFalse(body["ok"])
                status, _ = self.post(base, f"/api/tasks/{task.id}/cli-command")
                self.assertIn(status, (400, 411))
                status, _ = self.post(base, "/api/tasks/missing/cli-command", {"command": "/help"})
                self.assertIn(status, (400, 404))
            finally:
                server.shutdown(); server.server_close(); thread.join(timeout=2)

    def test_frontend_static_contract_has_dual_surface_without_shell_execution(self) -> None:
        text = (ROOT / "runtime" / "static" / "index.html").read_text(encoding="utf-8")
        self.assertRegex(text, r"interaction[-_]mode|interactionMode|cli", "缺少双端切换控件契约")
        self.assertIn("/cli-command", text)
        for verb in ("/help", "/steer", "/follow", "/append", "/abort", "/resume"):
            self.assertIn(verb, text)
        self.assertRegex(text, r"childTaskId|child.*task|resume.*navigate|navigate.*resume", re.IGNORECASE)
        # 仅拦截 shell/子进程执行 API；`document.execCommand` 等前端 DOM API 合法且不应误报。
        self.assertNotRegex(
            text,
            r"(?:child_process|os\.system|shell\s*=\s*True|(?<![\w.$])(?:spawn|exec)\s*\()",
        )


if __name__ == "__main__":
    unittest.main()
