#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""pi-cli-web-bridge 模块 B-E 补全测试（RED 阶段先提交，GREEN 后由实现补全）。"""
from __future__ import annotations

import hashlib
import importlib.util
import json
import queue
import sys
import tempfile
import time
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SCHEDULER_PATH = ROOT / "runtime" / "scheduler.py"
_spec = importlib.util.spec_from_file_location("bridge_scheduler", SCHEDULER_PATH)
assert _spec and _spec.loader
scheduler = importlib.util.module_from_spec(_spec)
sys.modules[_spec.name] = scheduler
_spec.loader.exec_module(scheduler)


def sha(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


class BridgeGateTests(unittest.TestCase):
    def test_session_jsonl_index_is_read_only_and_incremental(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            path = Path(td) / "session.jsonl"
            header = {"type": "session", "version": 3, "id": "s1", "timestamp": "2026-12-07T00:00:00Z", "cwd": "/tmp"}
            e1 = {"type": "message", "id": "a1", "parentId": None, "timestamp": "2026-12-07T00:00:01Z",
                  "message": {"role": "user", "content": "做A"}}
            e2 = {"type": "message", "id": "b2", "parentId": "a1", "timestamp": "2026-12-07T00:00:02Z",
                  "message": {"role": "assistant", "content": [{"type": "text", "text": "好的"}],
                              "usage": {"totalTokens": 42}}}
            path.write_text("\n".join(json.dumps(x, ensure_ascii=False) for x in [header, e1, e2]) + "\n", encoding="utf-8")
            first = scheduler.index_session_jsonl(str(path), task_ref="tid-1")
            self.assertEqual(first["entries"]["a1"]["parent_id"], None)
            self.assertEqual(first["entries"]["a1"]["role"], "user")
            self.assertEqual(first["entries"]["a1"]["text_sha256"], sha("做A"))
            self.assertEqual(first["entries"]["b2"]["token_estimate"], 42)
            self.assertEqual(first["entries"]["b2"]["text_sha256"], sha("好的"))
            self.assertEqual(first["entries"]["b2"]["task_ref"], "tid-1")
            self.assertEqual(first["leafId"], "b2")
            e3 = {"type": "compaction", "id": "c3", "parentId": "b2", "timestamp": "2026-12-07T00:00:03Z",
                  "summary": "摘要", "firstKeptEntryId": "b2", "tokensBefore": 100}
            with path.open("a", encoding="utf-8") as f:
                f.write(json.dumps(e3, ensure_ascii=False) + "\n")
            second = scheduler.index_session_jsonl(str(path), task_ref="tid-1", prior=first)
            self.assertEqual(len(second["errors"]), 0)
            self.assertEqual(second["boundaries"][0]["firstKeptEntryId"], "b2")
            self.assertEqual(second["entries"]["c3"]["role"], "compaction")
            self.assertEqual(second["entries"]["a1"]["task_ref"], "tid-1")

    def test_rpc_entries_index_is_authoritative_and_incremental(self) -> None:
        first_entries = [
            {"type": "message", "id": "a", "parentId": None,
             "message": {"role": "user", "content": "任务A"}},
            {"type": "compaction", "id": "c", "parentId": "a", "summary": "摘要",
             "firstKeptEntryId": "a", "tokensBefore": 900},
        ]
        first = scheduler.index_rpc_entries(first_entries, task_ref="tid-1")
        self.assertEqual(first["source"], "rpc:get_entries")
        self.assertEqual(first["entries"]["a"]["parent_id"], None)
        self.assertEqual(first["entries"]["a"]["text_sha256"], sha("任务A"))
        self.assertEqual(first["entries"]["c"]["role"], "compaction")
        self.assertEqual(first["boundaries"][0]["firstKeptEntryId"], "a")
        self.assertEqual(first["leafId"], "c")
        self.assertEqual(first["cursor"], "c")
        delta = [{"type": "message", "id": "d", "parentId": "c",
                  "message": {"role": "assistant", "content": [{"type": "text", "text": "继续"}]}}]
        second = scheduler.index_rpc_entries(delta, task_ref="tid-1", prior=first, since="c")
        self.assertEqual(len(second["entries"]), 3)
        self.assertEqual(second["entries"]["d"]["parent_id"], "c")
        self.assertEqual(second["entries"]["d"]["text_sha256"], sha("继续"))
        self.assertEqual(second["cursor"], "d")

    def test_content_prefix_hash_is_id_independent(self) -> None:
        entries_a = {
            "a": {"id": "a", "parent_id": None, "role": "user", "text_sha256": sha("同一句话")},
            "b": {"id": "b", "parent_id": "a", "role": "assistant", "text_sha256": sha("同一答复")},
        }
        entries_b = {
            "x": {"id": "x", "parent_id": None, "role": "user", "text_sha256": sha("同一句话")},
            "y": {"id": "y", "parent_id": "x", "role": "assistant", "text_sha256": sha("同一答复")},
        }
        changed = {
            "a": {"id": "a", "parent_id": None, "role": "user", "text_sha256": sha("另一句话")},
            "b": {"id": "b", "parent_id": "a", "role": "assistant", "text_sha256": sha("同一答复")},
        }
        self.assertEqual(scheduler.canonical_content_prefix_hash(entries_a, "b"),
                         scheduler.canonical_content_prefix_hash(entries_b, "y"))
        self.assertNotEqual(scheduler.canonical_content_prefix_hash(entries_a, "b"),
                            scheduler.canonical_content_prefix_hash(changed, "b"))

    def test_prefix_hash_covers_content_not_just_ids(self) -> None:
        # 同链结构、同 id，仅文本不同的前缀必须产生不同哈希：证明哈希包含内容。
        entries_a = {
            "a": {"id": "a", "parent_id": None, "role": "user", "text_sha256": sha("第一版")},
            "b": {"id": "b", "parent_id": "a", "role": "assistant", "text_sha256": sha("答复A")},
        }
        entries_b = {
            "a": {"id": "a", "parent_id": None, "role": "user", "text_sha256": sha("第二版")},
            "b": {"id": "b", "parent_id": "a", "role": "assistant", "text_sha256": sha("答复A")},
        }
        h1 = scheduler.canonical_prefix_hash(entries_a, "b")
        h2 = scheduler.canonical_prefix_hash(entries_b, "b")
        self.assertNotEqual(h1, h2)
        self.assertEqual(len(h1), 64)
        # 文本项缺省时不影响链一致性哈希的确定性
        entries_c = {
            "a": {"id": "a", "parent_id": None, "role": "user"},
            "b": {"id": "b", "parent_id": "a", "role": "assistant"},
        }
        self.assertEqual(scheduler.canonical_prefix_hash(entries_c, "b"),
                         scheduler.canonical_prefix_hash(entries_c, "b"))

    def test_trigger_classification_has_three_real_types_and_unknown(self) -> None:
        manual = scheduler.classify_trigger({"user_manual": True, "reason": "用户在页面点击 handoff"})
        token = scheduler.classify_trigger({"context_tokens": 61000, "attention_limit": 60000,
                                            "context_window": 100000, "source": "get_session_stats"})
        progress = scheduler.classify_trigger({"turn": 6, "tool_calls": 12, "threshold_turn": 5})
        self.assertEqual(manual["triggerType"], "user_manual")
        self.assertEqual(token["triggerType"], "token_length")
        self.assertLessEqual(token["basis"]["attention_limit"], 60000)
        self.assertNotIn("percent", token["basis"])
        self.assertEqual(progress["triggerType"], "task_progress")
        # 关键：context_tokens 存在但低于下限、且无进度/人工信号时，不得包装成 task_progress
        below = scheduler.classify_trigger({"context_tokens": 100, "attention_limit": 60000})
        self.assertNotEqual(below["triggerType"], "task_progress")
        self.assertEqual(below["triggerType"], "unknown")
        # 完全无信号：unknown/deferred，绝不默认通过
        empty = scheduler.classify_trigger({})
        self.assertEqual(empty["triggerType"], "unknown")

    def test_handoff_document_has_required_fields_and_spawn_na(self) -> None:
        doc = scheduler.build_handoff_document(
            {"task_id": "tid", "prompt": "修复支付回调", "status": "done"},
            constraints=["默认只读审计", "推送需 owner 许可"],
            decision="token_length 达到可靠注意力下限",
            progress="已定位回调入口",
            key_decisions=["不直接写 CLI JSONL"],
            critical_context=["目标机 aarch64"],
            next_steps=["补验签名"],
        )
        for heading in ["Goal", "Progress", "Key Decisions", "Critical Context", "Next Steps", "Constraint List"]:
            self.assertIn(heading, doc)
        self.assertIn("Spawn Mapping: N/A", doc)
        self.assertIn("默认只读审计", doc)

    def test_duplicate_jsonl_entry_id_is_reported_without_overwrite(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            path = Path(td) / "session.jsonl"
            header = {"type": "session", "version": 3, "id": "sess-1",
                      "timestamp": "2026-12-08T12:00:00Z", "cwd": td}
            first = {"type": "message", "id": "same", "parentId": None,
                     "message": {"role": "user", "content": "first"}}
            second = {"type": "message", "id": "same", "parentId": None,
                      "message": {"role": "assistant", "content": "second"}}
            path.write_text("\n".join(json.dumps(x) for x in (header, first, second)) + "\n",
                           encoding="utf-8")
            result = scheduler.index_session_jsonl(str(path), task_ref="tid", allowed_prefix=td)
            self.assertEqual(result["entries"]["same"]["role"], "user")
            duplicate = [e for e in result["errors"] if e["kind"] == "duplicate_entry_id"]
            self.assertEqual(len(duplicate), 1)
            self.assertEqual(duplicate[0]["firstOffset"], result["entries"]["same"]["offset"])

    def test_rejected_prompt_cannot_finish_as_done(self) -> None:
        task = scheduler.Task(id="tid-rejected", name="t", cwd="/tmp", prompt="p")
        task.prompt_rejected = True
        self.assertEqual(scheduler.Scheduler._settled_finish_status(task),
                         (scheduler.FAILED, "pi 拒绝了 prompt，任务未执行"))
        task.prompt_rejected = False
        task.abort_requested = True
        self.assertEqual(scheduler.Scheduler._settled_finish_status(task)[0], scheduler.ABORTED)

    def test_provider_error_cannot_finish_as_done(self) -> None:
        task = scheduler.Task(id="tid-provider-error", name="t", cwd="/tmp", prompt="p")
        task.provider_error = "connect EPERM 127.0.0.1:9999"
        status, error = scheduler.Scheduler._settled_finish_status(task)
        self.assertEqual(status, scheduler.FAILED)
        self.assertIn("EPERM", error)

    def test_message_end_flushes_text_without_text_end(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            store = scheduler.SessionStore(Path(td) / "state.db")
            self.addCleanup(store.close)
            sch = scheduler.Scheduler.__new__(scheduler.Scheduler)
            sch.store = store
            task = scheduler.Task(id="tid-message-end", name="t", cwd=td, prompt="p")
            task.buffer = "UNIQUE_FLUSH_123"
            task.message_open = True
            with scheduler.STATE["lock"]:
                scheduler.STATE["tasks"][task.id] = task
            try:
                sch._handle_record(task, {"type": "message_end", "message": {"role": "assistant"}})
                texts = [item["text"] for item in task.log if item["kind"] == "text"]
                self.assertIn("UNIQUE_FLUSH_123", texts)
                self.assertEqual(task.buffer, "")
                self.assertFalse(task.message_open)
            finally:
                with scheduler.STATE["lock"]:
                    scheduler.STATE["tasks"].pop(task.id, None)

    def test_rejected_prompt_record_sets_failure_reason_and_error_log(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            store = scheduler.SessionStore(Path(td) / "state.db")
            self.addCleanup(store.close)
            sch = scheduler.Scheduler.__new__(scheduler.Scheduler)
            sch.store = store
            task = scheduler.Task(id="tid-rejected-e2e", name="t", cwd=td, prompt="p",
                                  status=scheduler.STARTING)
            with scheduler.STATE["lock"]:
                scheduler.STATE["tasks"][task.id] = task
            try:
                sch._handle_record(task, {"type": "response", "command": "prompt",
                                          "id": task.id + ":1", "success": False,
                                          "error": "provider rejected"})
                self.assertTrue(task.prompt_rejected)
                self.assertEqual(task.end_reason, "prompt-rejected")
                self.assertTrue(any("prompt 被拒绝" in item["text"] for item in task.log))
                status, error = sch._settled_finish_status(task)
                self.assertEqual((status, error), (scheduler.FAILED, "pi 拒绝了 prompt，任务未执行"))
                sch._finish_task(task, status, error=error)
                self.assertEqual(task.status, scheduler.FAILED)
                self.assertEqual(task.end_reason, "prompt-rejected")
                row = store.row(task.id)
                self.assertEqual(row["status"], scheduler.FAILED)
            finally:
                with scheduler.STATE["lock"]:
                    scheduler.STATE["tasks"].pop(task.id, None)
                store.close()

    def test_evidence_summary_rejects_empty_required_events(self) -> None:
        events = [
            {"kind": "constraint_survival", "payload": {}},
            {"kind": "spawn_mapping", "payload": {}},
        ]
        summary = scheduler.bridge_evidence_summary(events)
        self.assertFalse(summary["checklist"]["constraint_survival_report"])
        self.assertFalse(summary["checklist"]["spawn_mapping_or_na"])
        self.assertFalse(summary["allMet"])

    def test_constraint_survival_three_state_and_exact_drop_fields(self) -> None:
        result = scheduler.check_constraint_survival(
            ["禁止外发", "必须附原始证据"],
            "当前上下文只写了必须附原始证据",
            location="handoff:tid:1",
            decision="token_length 触发 handoff",
            task_id="tid",
            ts=1700000000.0,
        )
        self.assertEqual(result["total"], 2)
        self.assertEqual(result["survivalRate"], 0.5)
        self.assertEqual(len(result["dropped"]), 1)
        dropped = result["dropped"][0]
        self.assertEqual(dropped["kind"], "constraint_dropped")
        self.assertEqual(dropped["constraint"], "禁止外发")
        self.assertEqual(dropped["location"], "handoff:tid:1")
        self.assertEqual(dropped["decision"], "token_length 触发 handoff")
        self.assertEqual(dropped["taskId"], "tid")
        self.assertEqual(dropped["ts"], 1700000000.0)
        # RPC 失败不得判 dropped，也不得判 survived → check_failed
        failed = scheduler.check_constraint_survival(
            ["禁止外发"], "", location="handoff:tid:2", decision="spawn",
            task_id="tid", ts=1.0, rpc_ok=False)
        self.assertEqual(failed["checkFailed"][0]["kind"], "constraint_check_failed")
        self.assertEqual(len(failed["dropped"]), 0)

    def test_response_pending_map_registers_and_resolves(self) -> None:
        task = scheduler.Task(id="tid-1", name="t", cwd="/tmp", prompt="p")
        r = scheduler.RpcResponseCorrelation(task)
        record = r.register("prompt", {"type": "prompt", "message": "hello"})
        self.assertEqual(record["id"], "tid-1:1")
        self.assertEqual(record["status"], "pending")
        self.assertIn("tid-1:1", r.pending)
        resolved = r.resolve({"type": "response", "id": "tid-1:1", "command": "prompt",
                              "success": True, "data": {"disposition": "started"}})
        self.assertIsNotNone(resolved)
        self.assertEqual(resolved["status"], "ok")
        self.assertEqual(resolved["type"], "prompt")
        self.assertNotIn("tid-1:1", r.pending)
        self.assertIsNone(r.resolve({"type": "response", "id": "tid-1:99", "command": "prompt"}))
        stale = r.register("get_entries", {"type": "get_entries"}, req_id="manual-id")
        self.assertEqual(stale["id"], "manual-id")
        expired = r.expire_all()
        self.assertEqual(expired[0]["status"], "timeout")
        self.assertEqual(r.pending, {})

    def test_rpc_response_failure_timeout_and_exit_are_distinct(self) -> None:
        task = scheduler.Task(id="tid-rpc", name="t", cwd="/tmp", prompt="p")
        corr = scheduler.RpcResponseCorrelation(task)
        pending = corr.register("get_state", {"type": "get_state"})
        resolved = corr.resolve({"type": "response", "id": pending["id"],
                                 "command": "get_state", "success": False,
                                 "error": "boom"})
        self.assertEqual(resolved["status"], "error")
        self.assertEqual(resolved["error"], "boom")
        pending2 = corr.register("get_entries", {"type": "get_entries"})
        expired = corr.expire_all()
        self.assertEqual(expired[0]["id"], pending2["id"])
        self.assertEqual(expired[0]["status"], "timeout")

    def test_collect_bridge_evidence_returns_within_budget_when_pi_silent(self) -> None:
        """pi 不响应时收尾证据采集必须在预算内返回，不得阻塞 ~15s。

        agent_settled 已到达但 pi 进程对 get_state/get_session_stats/get_entries
        均不回包（如挂死、非 pi 桩），采集层应按预算快速放弃，任务及时收尾。
        """
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            session_dir = root / "sessions" / "tid-silent"
            session_dir.mkdir(parents=True)
            store = scheduler.SessionStore(root / "state.db")
            sch = scheduler.Scheduler.__new__(scheduler.Scheduler)
            sch.store = store
            sch.attention_limit = scheduler.ATTENTION_LIMIT_DEFAULT
            task = scheduler.Task(id="tid-silent", name="t", cwd=str(root), prompt="p",
                                  session_dir=str(session_dir))

            class SilentStdin:
                def write(self, raw: bytes) -> None:
                    return None

                def flush(self) -> None:
                    return None

            class SilentProc:
                def __init__(self) -> None:
                    self.stdin = SilentStdin()
                    self.returncode = None

                def poll(self):
                    return None

            started = time.monotonic()
            try:
                corr = scheduler.RpcResponseCorrelation(task)
                sch._collect_bridge_evidence(task, SilentProc(), corr)
            finally:
                elapsed = time.monotonic() - started
            self.assertLess(elapsed, 5.0,
                            f"证据采集阻塞 {elapsed:.1f}s，预算失效")
            # 采集失败必须留下可审计的错误证据，不允许静默。
            events = store.bridge_events(task.id)
            kinds = {e["kind"] for e in events}
            self.assertTrue(kinds & {"rpc_command", "rpc_check_failed", "response_missing"},
                            f"未记录失败证据: {kinds}")
            store.conn.close()

    def test_collect_bridge_evidence_wires_session_file_and_jsonl_check(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            session_dir = root / "sessions" / "tid-collect"
            session_dir.mkdir(parents=True)
            session_file = session_dir / "session.jsonl"
            records = [
                {"type": "session", "version": 3, "id": "s1"},
                {"type": "message", "id": "e1", "parentId": None,
                 "message": {"role": "user", "content": "收集证据"}},
            ]
            session_file.write_text(
                "".join(json.dumps(record, ensure_ascii=False) + "\n" for record in records),
                encoding="utf-8")
            store = scheduler.SessionStore(root / "state.db")
            sch = scheduler.Scheduler.__new__(scheduler.Scheduler)
            sch.store = store
            sch.attention_limit = scheduler.ATTENTION_LIMIT_DEFAULT
            task = scheduler.Task(id="tid-collect", name="t", cwd=str(root), prompt="p",
                                  session_dir=str(session_dir))

            class FakeStdin:
                def write(self, raw: bytes) -> None:
                    command = json.loads(raw.decode("utf-8"))
                    command_type = command["type"]
                    data = {
                        "sessionId": "s1",
                        "sessionFile": str(session_file),
                    } if command_type == "get_state" else ({
                        "sessionId": "s1",
                        "contextUsage": {"tokens": 10, "contextWindow": 100000},
                    } if command_type == "get_session_stats" else {
                        "entries": [records[1]], "leafId": "e1",
                    })
                    corr.resolve({"type": "response", "id": command["id"],
                                  "command": command_type, "success": True, "data": data})

                def flush(self) -> None:
                    return None

            class FakeProc:
                def __init__(self) -> None:
                    self.stdin = FakeStdin()
                    self.returncode = None

                def poll(self):
                    return self.returncode

            try:
                corr = scheduler.RpcResponseCorrelation(task)
                sch._collect_bridge_evidence(task, FakeProc(), corr)
                self.assertEqual(task.session_id, "s1")
                self.assertEqual(task.session_file, str(session_file.resolve()))
                self.assertEqual(task.bridge_index["sessionFile"], str(session_file.resolve()))
                self.assertTrue(task.jsonl_check["ok"])
                events = store.bridge_events(task.id)
                checks = [event for event in events if event["kind"] == "jsonl_cross_check"]
                self.assertTrue(checks)
                self.assertEqual(checks[-1]["status"], "ok")
                events = store.bridge_events(task.id)
                constraint = [e for e in events if e["kind"] == "constraint_survival"]
                spawn = [e for e in events if e["kind"] == "spawn_mapping"]
                self.assertEqual(constraint[-1]["payload"]["status"], "N/A")
                self.assertEqual(spawn[-1]["payload"], {
                    "used": False, "status": "N/A", "applicable": False,
                    "reason": "本调度器未使用 pi-spawn 子代理"})
                summary = scheduler.bridge_evidence_summary(events)
                self.assertTrue(summary["checklist"]["constraint_survival_report"])
                self.assertTrue(summary["checklist"]["spawn_mapping_or_na"])
            finally:
                store.close()

    def test_collect_bridge_evidence_rejects_outside_session_file(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            session_dir = root / "sessions" / "tid-outside"
            session_dir.mkdir(parents=True)
            outside_file = root / "outside.jsonl"
            outside_file.write_text("{}\n", encoding="utf-8")
            store = scheduler.SessionStore(root / "state.db")
            sch = scheduler.Scheduler.__new__(scheduler.Scheduler)
            sch.store = store
            sch.attention_limit = scheduler.ATTENTION_LIMIT_DEFAULT
            task = scheduler.Task(id="tid-outside", name="t", cwd=str(root), prompt="p",
                                  session_dir=str(session_dir))

            class FakeProc:
                def __init__(self) -> None:
                    self.returncode = None
                    self.stdin = self

                def write(self, raw: bytes) -> None:
                    command = json.loads(raw.decode("utf-8"))
                    command_type = command["type"]
                    data = {"sessionId": "s2", "sessionFile": str(outside_file)} if command_type == "get_state" else ({
                        "sessionId": "s2", "contextUsage": {"tokens": 1},
                    } if command_type == "get_session_stats" else {"entries": [], "leafId": ""})
                    corr.resolve({"type": "response", "id": command["id"],
                                  "command": command_type, "success": True, "data": data})

                def flush(self) -> None:
                    return None

                def poll(self):
                    return self.returncode

            try:
                corr = scheduler.RpcResponseCorrelation(task)
                sch._collect_bridge_evidence(task, FakeProc(), corr)
                self.assertEqual(task.session_file, "")
                checks = [event for event in store.bridge_events(task.id)
                          if event["kind"] == "jsonl_cross_check"]
                self.assertTrue(checks)
                self.assertEqual(checks[0]["status"], "error")
                self.assertIn("outside task session directory", checks[0]["payload"]["error"])
            finally:
                store.close()

    def test_bridge_evidence_query_after_cursor_and_sse_overflow(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            state_dir = Path(td)
            store = scheduler.SessionStore(state_dir / "state.db")
            sch = scheduler.Scheduler.__new__(scheduler.Scheduler)
            sch.store = store
            sch.attention_limit = scheduler.ATTENTION_LIMIT_DEFAULT
            task = scheduler.Task(id="tid-evidence", name="t", cwd="/tmp", prompt="p",
                                  session_dir=str(state_dir / "sessions" / "tid-evidence"))
            with scheduler.STATE["lock"]:
                scheduler.STATE["tasks"][task.id] = task
            try:
                first = sch._bridge_evidence("entry_index_consistency", {"ok": True}, task=task,
                                             broadcast=False)
                second = sch._bridge_evidence("constraint_dropped", {"constraint": "禁止外发"},
                                              task=task, status="error", broadcast=False)
                self.assertIsNotNone(first)
                self.assertIsNotNone(second)
                all_events = sch.bridge_evidence_json(task.id)
                self.assertIsNotNone(all_events)
                self.assertEqual(len(all_events["events"]), 2)
                self.assertTrue(all_events["summary"]["checklist"]["constraint_dropped_visible"])
                delta = sch.bridge_evidence_json(task.id, after=int(first["seq"]))
                self.assertEqual([e["kind"] for e in delta["events"]], ["constraint_dropped"])
                self.assertIsNone(sch.bridge_evidence_json("tid-missing"))

                full = queue.Queue(maxsize=1)
                full.put_nowait("occupied")
                old_clients = set(scheduler.STATE["clients"])
                scheduler.STATE["clients"].clear()
                scheduler.STATE["clients"].add(full)
                try:
                    sch._bridge_evidence("rpc_command", {"command": "get_state"}, task=task,
                                         broadcast=True)
                finally:
                    scheduler.STATE["clients"].clear()
                    scheduler.STATE["clients"].update(old_clients)
                overflow = store.bridge_events(task.id)
                self.assertTrue(any(e["kind"] == "sse_overflow" for e in overflow))
            finally:
                with scheduler.STATE["lock"]:
                    scheduler.STATE["tasks"].pop(task.id, None)
                store.close()

    def test_evidence_summary_checklist_and_dropped_visibility(self) -> None:
        # 新契约：真实事件必须带顶层 status="ok"；合法 N/A 必须显式 applicable=False
        # 且给出原因，空 N/A 不得冒充通过（夹具对齐 _bridge_evidence 真实落库形态）。
        events = [
            {"kind": "entry_index_consistency", "status": "ok", "payload": {"matched": True}},
            {"kind": "fork_prefix_check", "status": "ok", "payload": {"matched": True, "beforeCompaction": True}},
            {"kind": "constraint_survival", "status": "ok", "payload": {"total": 2, "survivalRate": 1.0}},
            {"kind": "trigger_classified", "status": "ok", "payload": {"triggerType": "user_manual"}},
            {"kind": "spawn_mapping", "status": "ok", "payload": {"used": False, "status": "N/A",
                                                                  "applicable": False,
                                                                  "reason": "本调度器未使用 pi-spawn 子代理"}},
        ]
        summary = scheduler.bridge_evidence_summary(events)
        self.assertTrue(all(summary["checklist"].values()))
        self.assertTrue(summary["constraint_dropped_count"] == 0)
        # 发生 dropped 时，可见性必须是“事件已被记录”而非“没有 dropped”
        bad = scheduler.bridge_evidence_summary(
            events + [{"kind": "constraint_dropped", "payload": {"constraint": "禁止外发"}}])
        self.assertTrue(bad["checklist"]["constraint_dropped_visible"])
        self.assertEqual(bad["constraint_dropped_count"], 1)


if __name__ == "__main__":
    unittest.main()