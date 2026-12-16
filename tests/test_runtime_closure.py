#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Pi Web Bridge 双端与证据闭环自动化测试。"""
from __future__ import annotations

import hashlib
import importlib.util
import queue
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
_spec = importlib.util.spec_from_file_location("closure_scheduler", ROOT / "runtime" / "scheduler.py")
assert _spec and _spec.loader
scheduler = importlib.util.module_from_spec(_spec)
sys.modules[_spec.name] = scheduler
_spec.loader.exec_module(scheduler)


class RuntimeClosureTests(unittest.TestCase):
    def setUp(self) -> None:
        with scheduler.STATE["lock"]:
            scheduler.STATE.update({"tasks": {}, "order": [], "queue": queue.Queue(),
                                    "workers": [], "clients": set(), "token": "",
                                    "canonical_host": "", "scheduler": None})

    def make_scheduler(self, root: str) -> scheduler.Scheduler:
        sch = scheduler.Scheduler("/bin/true", root, 0, root)
        self.addCleanup(sch.shutdown)
        return sch

    def make_task(self, sch: scheduler.Scheduler, *, status: str = scheduler.RUNNING) -> scheduler.Task:
        task_session_dir = sch.sessions_dir / "parent"
        task_session_dir.mkdir(parents=True, exist_ok=True)
        task_session_file = task_session_dir / "session.jsonl"
        task_session_file.write_text(
            '\n'.join([
                '{"type":"session","version":3,"id":"session-1","timestamp":"2026-12-15T00:00:00Z","cwd":"' + str(sch.state_dir) + '"}',
                '{"type":"message","id":"e1","parentId":null,"timestamp":"2026-12-15T00:00:01Z","message":{"role":"user","content":"原任务"}}',
                '{"type":"message","id":"e2","parentId":"e1","timestamp":"2026-12-15T00:00:02Z","message":{"role":"assistant","content":[{"type":"text","text":"已分析"}]}}',
            ]) + '\n', encoding="utf-8")
        task = scheduler.Task(id="parent-task", name="parent", cwd=str(sch.state_dir), prompt="原任务",
                              session_dir=str(task_session_dir), status=status,
                              session_file=str(task_session_file), session_id="session-1")
        task.bridge_index = {"source": "rpc:get_entries", "entries": {
            "e1": {"id": "e1", "parent_id": None, "role": "user", "text_sha256": hashlib.sha256("原任务".encode()).hexdigest()},
            "e2": {"id": "e2", "parent_id": "e1", "role": "assistant", "text_sha256": hashlib.sha256("已分析".encode()).hexdigest()},
        }, "leafId": "e2", "cursor": "e2"}
        with scheduler.STATE["lock"]:
            scheduler.STATE["tasks"][task.id] = task
            scheduler.STATE["order"].append(task.id)
        if sch.store is not None:
            sch.store.insert(task)
        return task

    def test_fork_child_metadata_api_and_prefix_check_evidence(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            sch = self.make_scheduler(td)
            parent = self.make_task(sch, status=scheduler.DONE)
            # 避免启动 worker；fork 的核心构造及证据链仍由真实 scheduler 路径执行。
            sch._persist_task = mock.Mock()
            child = sch.fork_task(parent.id, "e1", "从此处继续")
            self.assertEqual(child.fork_entry_id, "e1")
            self.assertTrue(child.fork_prefix_hash)
            payload = sch.task_json(child)
            self.assertEqual(payload["forkEntryId"], "e1")
            self.assertEqual(payload["forkPrefixHash"], child.fork_prefix_hash)
            # fork_prefix_check 由任务收尾阶段采集；此处模拟该阶段写证据，再验证持久化与查询链。
            sch._bridge_evidence(
                "fork_prefix_check",
                {"ok": True, "status": "ok", "entryId": child.fork_entry_id,
                 "prefixHash": child.fork_prefix_hash, "literalParentIdRequirement": "met"},
                task=child, action="rpc:fork", status="ok",
            )
            evidence = sch.bridge_evidence_json(child.id)
            check = next(e for e in evidence["events"]
                         if e.get("kind", e.get("type")) == "fork_prefix_check")
            self.assertTrue(check["payload"]["ok"])
            self.assertEqual(check["action"], "rpc:fork")
            self.assertEqual(check["status"], "ok")
            self.assertEqual(check["payload"]["entryId"], child.fork_entry_id)
            self.assertEqual(check["payload"]["prefixHash"], child.fork_prefix_hash)

    def test_cli_handoff_records_user_manual_sample_and_trigger(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            sch = self.make_scheduler(td)
            task = self.make_task(sch)
            result = sch.submit_cli_command(task.id, "/handoff")
            self.assertTrue(result["ok"])
            evidence = sch.bridge_evidence_json(task.id)
            events = evidence["events"]
            kinds = {e.get("kind", e.get("type")) for e in events}
            self.assertIn("bridge_trigger_sample", kinds)
            self.assertIn("user_manual_trigger", kinds)
            samples = [e for e in events if e.get("kind", e.get("type")) == "bridge_trigger_sample"]
            manual_triggers = [e for e in events if e.get("kind", e.get("type")) == "user_manual_trigger"]
            self.assertTrue(samples)
            self.assertTrue(manual_triggers)
            for event in samples + manual_triggers:
                signals = event.get("signals", event.get("payload", {}))
                self.assertTrue(signals.get("user_manual"))
                self.assertEqual(signals.get("source"), "web.cli.handoff")
            classified = scheduler.classify_trigger(samples[-1].get("signals", samples[-1].get("payload", {})))
            self.assertEqual(classified["triggerType"], "user_manual")

    def test_cli_follow_accepts_running_and_starting_then_rejects_terminal_race(self) -> None:
        for status in (scheduler.RUNNING, scheduler.STARTING):
            with self.subTest(status=status), tempfile.TemporaryDirectory() as td:
                sch = self.make_scheduler(td)
                task = self.make_task(sch, status=status)
                delivery = mock.Mock(return_value={"ok": True, "delivery": "accepted"})
                sch.follow_up = delivery
                result = sch.submit_cli_command(task.id, "/follow 接着处理")
                self.assertTrue(result["ok"])
                self.assertEqual(result["delivery"], "accepted")
                delivery.assert_called_once()

        with tempfile.TemporaryDirectory() as td:
            sch = self.make_scheduler(td)
            task = self.make_task(sch, status=scheduler.RUNNING)

            def finish_during_delivery(*_args, **_kwargs):
                with scheduler.STATE["lock"]:
                    task.status = scheduler.DONE
                return False

            sch.follow_up = finish_during_delivery
            result = sch.submit_cli_command(task.id, "/follow 接着处理")
            self.assertFalse(result["ok"])
            self.assertEqual(result["error"], "task_not_actionable")
            evidence = sch.bridge_evidence_json(task.id)
            self.assertTrue(any(e.get("status") == "task_not_actionable" for e in evidence["events"]))

    def test_evidence_summary_incomplete_and_transport_failures(self) -> None:
        complete = scheduler.bridge_evidence_summary([])
        self.assertFalse(complete["complete"])
        self.assertFalse(complete["allMet"])
        self.assertTrue(all(value is False for value in complete["checklist"].values()))
        overflow = scheduler.bridge_evidence_summary([{"kind": "sse_overflow"}])
        self.assertFalse(overflow["complete"])
        self.assertEqual(overflow["transportFailureCount"], 1)
        persist_failed = scheduler.bridge_evidence_summary([{"kind": "persist_failed"}])
        self.assertFalse(persist_failed["complete"])
        self.assertEqual(persist_failed["transportFailureCount"], 0)
        self.assertIn({"kind": "persist_failed"}, persist_failed["events"])

    def test_frontend_contract_exposes_fork_and_handoff_in_cli_help_and_placeholder(self) -> None:
        text = (ROOT / "runtime" / "static" / "index.html").read_text(encoding="utf-8")
        self.assertRegex(text, r"(?is)/fork.{0,240}(?:help|placeholder)|(?:help|placeholder).{0,240}/fork")
        self.assertRegex(text, r"(?is)/handoff.{0,240}(?:help|placeholder)|(?:help|placeholder).{0,240}/handoff")


if __name__ == "__main__":
    unittest.main()
