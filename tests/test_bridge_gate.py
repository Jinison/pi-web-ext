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

    def test_evidence_summary_rejects_failed_and_deferred_events(self) -> None:
        """D3：error/blocked/timeout/deferred 事件不能当作功能通过。"""
        events = [
            {"kind": "entry_index_consistency", "status": "error", "payload": {"matched": False}},
            {"kind": "fork_prefix_check", "status": "blocked", "payload": {"status": "blocked"}},
            {"kind": "constraint_survival", "status": "ok", "payload": {"total": 1, "survivalRate": 1.0}},
            {"kind": "trigger_classified", "status": "deferred", "payload": {"triggerType": "unknown"}},
            {"kind": "spawn_mapping", "status": "ok", "payload": {"status": "N/A", "applicable": False,
                                                                         "reason": "本任务未使用子代理"}},
        ]
        summary = scheduler.bridge_evidence_summary(events)
        self.assertFalse(summary["allMet"])
        false_keys = [k for k, v in summary["checklist"].items() if not v]
        self.assertIn("session_entry_consistency_log", false_keys)
        self.assertIn("compaction_prefix_check", false_keys)
        self.assertIn("trigger_classification_log", false_keys)

    def test_evidence_summary_rejects_timeout_or_empty_payload(self) -> None:
        """D3：同名 kind 的 timeout 与空 payload 不能伪造通过。"""
        for status, payload in (("timeout", {"matched": True}), ("ok", {}), ("ok", None)):
            with self.subTest(status=status, payload=payload):
                events = [
                    {"kind": "entry_index_consistency", "status": status, "payload": payload},
                    {"kind": "fork_prefix_check", "status": status, "payload": payload},
                    {"kind": "constraint_survival", "status": status, "payload": payload},
                    {"kind": "trigger_classified", "status": status, "payload": payload},
                    {"kind": "spawn_mapping", "status": status, "payload": payload},
                ]
                summary = scheduler.bridge_evidence_summary(events)
                self.assertFalse(summary["allMet"], f"不应通过：{status}/{payload}")

    def test_evidence_summary_requires_applicability_and_reason_for_na(self) -> None:
        """D3：合法 N/A 必须同时具备适用性与原因，且仅限明确语义。"""
        events = [
            {"kind": "entry_index_consistency", "status": "ok", "payload": {"matched": True}},
            {"kind": "fork_prefix_check", "status": "ok", "payload": {"matched": True, "beforeCompaction": True}},
            {"kind": "constraint_survival", "status": "ok", "payload": {"status": "N/A"}},
            {"kind": "trigger_classified", "status": "ok", "payload": {"triggerType": "user_manual"}},
            {"kind": "spawn_mapping", "status": "ok", "payload": {"status": "N/A", "applicable": False,
                                                                         "reason": "本任务未使用子代理"}},
        ]
        summary = scheduler.bridge_evidence_summary(events)
        self.assertFalse(summary["checklist"]["constraint_survival_report"])
        self.assertFalse(summary["allMet"])

    def test_evidence_summary_distinguishes_real_success_from_mixed_events(self) -> None:
        """D3：混合事件里成功事件必须逐项核对，不能按 kind 存在打包判绿。"""
        events = [
            {"kind": "entry_index_consistency", "status": "ok", "payload": {"matched": True}},
            {"kind": "fork_prefix_check", "status": "ok", "payload": {"matched": True, "beforeCompaction": True}},
            {"kind": "constraint_survival", "status": "ok", "payload": {"total": 2, "survivalRate": 0.5, "dropped": 1}},
            {"kind": "constraint_dropped", "status": "ok", "payload": {"constraint": "禁止外发"}},
            {"kind": "trigger_classified", "status": "ok", "payload": {"triggerType": "user_manual"}},
            {"kind": "spawn_mapping", "status": "ok", "payload": {"used": True, "agentCount": 1, "mapping": [{"role": "worker"}]}},
        ]
        summary = scheduler.bridge_evidence_summary(events)
        self.assertTrue(summary["allMet"])
        self.assertEqual(summary["constraint_dropped_count"], 1)

    def test_evidence_summary_requires_event_outcome_for_each_check(self) -> None:
        """D3：缺 status/空 payload/无名事件不能作为通过证据。"""
        cases = [
            ("missing_status", [
                {"kind": "entry_index_consistency", "payload": {"matched": True}},
                {"kind": "fork_prefix_check", "payload": {"matched": True, "beforeCompaction": True}},
                {"kind": "constraint_survival", "payload": {"total": 2, "survivalRate": 1.0}},
                {"kind": "trigger_classified", "payload": {"triggerType": "user_manual"}},
                {"kind": "spawn_mapping", "payload": {"used": False, "status": "N/A", "applicable": False, "reason": "无子代理"}},
            ]),
        ]
        for label, events in cases:
            with self.subTest(label=label):
                summary = scheduler.bridge_evidence_summary(events)
                self.assertFalse(summary["allMet"])
                self.assertFalse(summary["checklist"]["session_entry_consistency_log"])

    # ---- D3：混合成功/失败与 action/reqId 重试语义（RED 先写，GREEN 后保留） ----
    @staticmethod
    def _d3_success(kind: str, *, action: str = "", req_id: str = "") -> dict:
        """同 kind 的有效成功事件；不同检查项使用不同 payload 形态。"""
        payloads = {
            "entry_index_consistency": {"ok": True, "count": 2, "cursor": "leaf-1"},
            "fork_prefix_check": {"ok": True, "literalParentIdRequirement": "met"},
            "constraint_survival": {"total": 2, "survivalRate": 1.0},
            "trigger_classified": {"triggerType": "user_manual"},
            "spawn_mapping": {"used": False},
        }
        return {"kind": kind, "status": "ok", "action": action, "reqId": req_id,
                "payload": dict(payloads[kind])}

    @staticmethod
    def _d3_bad(kind: str, status: str, *, action: str = "", req_id: str = "") -> dict:
        """同 kind 的失败/未决事件，payload 保留失败语义，按请求身份归并。"""
        payloads = {
            "error": {"matched": False, "error": "rpc failed"},
            "blocked": {"status": "blocked", "reason": "blocked"},
            "timeout": {"status": "timeout", "reason": "timeout"},
            "deferred": {"triggerType": "unknown", "status": "deferred"},
        }
        return {"kind": kind, "status": status, "action": action, "reqId": req_id,
                "payload": dict(payloads[status])}

    def _d3_mixed_summary(self, kind: str, status: str, first_success: bool,
                          *, same_request: bool = False) -> dict:
        """构造一个检查项的 success × 失败混合；其余检查项保持有效成功。"""
        kinds = ("entry_index_consistency", "fork_prefix_check",
                 "constraint_survival", "trigger_classified", "spawn_mapping")
        action = "retry-check" if same_request else ""
        req_id = "task-1:9" if same_request else ""
        success = self._d3_success(kind, action=action, req_id=req_id)
        bad = self._d3_bad(kind, status, action=action, req_id=req_id)
        pair = [success, bad] if first_success else [bad, success]
        events = []
        pos = 0
        for item in kinds:
            if item == kind:
                events.extend(pair)
            else:
                events.append(self._d3_success(item))
                pos += 1
        return scheduler.bridge_evidence_summary(events)

    def test_evidence_summary_rejects_success_and_failure_mixed_in_both_orders(self) -> None:
        """D3：成功与 error/blocked/timeout/deferred 混合，无论顺序都不得判功能通过。"""
        for kind in ("entry_index_consistency", "fork_prefix_check",
                     "constraint_survival", "trigger_classified", "spawn_mapping"):
            for status in ("error", "blocked", "timeout", "deferred"):
                for first_success in (True, False):
                    with self.subTest(kind=kind, status=status, first_success=first_success):
                        summary = self._d3_mixed_summary(kind, status, first_success)
                        self.assertFalse(summary["allMet"])
                        self.assertNotEqual(summary.get("outcome"), "ok")

    def test_evidence_summary_named_success_then_failure_orders_are_conflicts(self) -> None:
        """D3：固化八组历史反例，success/failure 顺序不能改变失败语义。"""
        cases = {
            "success_then_error": ("error", True),
            "error_then_success": ("error", False),
            "success_then_blocked": ("blocked", True),
            "blocked_then_success": ("blocked", False),
            "success_then_timeout": ("timeout", True),
            "timeout_then_success": ("timeout", False),
            "success_then_deferred": ("deferred", True),
            "deferred_then_success": ("deferred", False),
        }
        for name, (status, first_success) in cases.items():
            with self.subTest(case=name):
                summary = self._d3_mixed_summary(
                    "entry_index_consistency", status, first_success)
                self.assertFalse(summary["allMet"])
                self.assertEqual(summary.get("outcome"), "conflict")

    def test_evidence_summary_accepts_same_reqid_retry_finally_success(self) -> None:
        """D3：同一 action/reqId 明确重试后终态成功可通过，不一票否决历史失败。"""
        for status in ("error", "blocked", "timeout", "deferred"):
            summary = self._d3_mixed_summary(
                "entry_index_consistency", status, first_success=False, same_request=True)
            with self.subTest(status=status):
                self.assertTrue(summary["allMet"])
                self.assertEqual(summary.get("outcome"), "ok")
                self.assertEqual(summary["checklist"]["session_entry_consistency_log"], True)

    def test_evidence_summary_rejects_explicit_retry_still_failed(self) -> None:
        """D3：同身份重试但终态仍是失败，不得因为历史成功而判通过。"""
        events = [
            self._d3_success("entry_index_consistency", action="retry", req_id="r1"),
            self._d3_bad("entry_index_consistency", "error", action="retry", req_id="r1"),
            self._d3_success("fork_prefix_check"),
            self._d3_success("constraint_survival"),
            self._d3_success("trigger_classified"),
            self._d3_success("spawn_mapping"),
        ]
        summary = scheduler.bridge_evidence_summary(events)
        self.assertFalse(summary["allMet"])
        self.assertEqual(summary.get("outcome"), "failed")
        self.assertEqual(summary["conflicts"][0]["status"], "error")

    def test_evidence_summary_rejects_different_identity_success_failure(self) -> None:
        """D3：不同 reqId/action 的失败与成功并存必须显式冲突，不能用 any 吞掉。"""
        for vary in ("reqId", "action"):
            for status in ("error", "blocked", "timeout", "deferred"):
                with self.subTest(vary=vary, status=status):
                    success = self._d3_success("entry_index_consistency", action="a1", req_id="r1")
                    bad = self._d3_bad("entry_index_consistency", status,
                                       action="a2" if vary == "action" else "a1",
                                       req_id="r2" if vary == "reqId" else "r1")
                    events = [
                        success, bad,
                        self._d3_success("fork_prefix_check"),
                        self._d3_success("constraint_survival"),
                        self._d3_success("trigger_classified"),
                        self._d3_success("spawn_mapping"),
                    ]
                    summary = scheduler.bridge_evidence_summary(events)
                    self.assertFalse(summary["allMet"])
                    self.assertEqual(summary.get("outcome"), "conflict")
                    self.assertTrue(summary.get("conflicts"))
                    self.assertIn("session_entry_consistency_log",
                                  [c["check"] for c in summary.get("conflicts", [])])

    def test_evidence_summary_rejects_conflicting_bad_outcomes(self) -> None:
        """D3：blocked/timeout/deferred 等失败语义并存时不得互相覆盖为通过。"""
        events = [
            self._d3_bad("entry_index_consistency", "blocked", action="a1", req_id="r1"),
            self._d3_bad("entry_index_consistency", "timeout", action="a2", req_id="r2"),
            self._d3_bad("entry_index_consistency", "deferred", action="a3", req_id="r3"),
            self._d3_success("fork_prefix_check"),
            self._d3_success("constraint_survival"),
            self._d3_success("trigger_classified"),
            self._d3_success("spawn_mapping"),
        ]
        summary = scheduler.bridge_evidence_summary(events)
        self.assertFalse(summary["allMet"])
        self.assertEqual(summary.get("outcome"), "conflict")

    def test_evidence_summary_missing_identity_is_not_a_retry_chain(self) -> None:
        """D3：行动/请求身份缺失时不得擅自合并成同一重试链。"""
        events = [
            self._d3_success("entry_index_consistency"),
            self._d3_bad("entry_index_consistency", "error"),
            self._d3_success("fork_prefix_check"),
            self._d3_success("constraint_survival"),
            self._d3_success("trigger_classified"),
            self._d3_success("spawn_mapping"),
        ]
        summary = scheduler.bridge_evidence_summary(events)
        self.assertFalse(summary["allMet"])
        self.assertEqual(summary.get("outcome"), "conflict")

    def test_evidence_summary_rejects_unknown_top_level_status(self) -> None:
        """D3 RED：未知顶层状态不能与同 kind 合法成功混合后静默通过。"""
        for unknown in ("weird", "surprise", "unknown_state"):
            with self.subTest(unknown=unknown):
                events = [
                    self._d3_success("entry_index_consistency"),
                    {"kind": "entry_index_consistency", "status": unknown,
                     "action": "a-unknown", "reqId": "r-unknown",
                     "payload": {"matched": True}},
                    self._d3_success("fork_prefix_check"),
                    self._d3_success("constraint_survival"),
                    self._d3_success("trigger_classified"),
                    self._d3_success("spawn_mapping"),
                ]
                summary = scheduler.bridge_evidence_summary(events)
                self.assertFalse(summary["allMet"], f"{unknown}: 未知状态不得静默通过")
                self.assertNotEqual(summary.get("outcome"), "ok")
                self.assertTrue(summary.get("conflicts"))
    def test_evidence_summary_rejects_payload_bad_status_behind_top_ok(self) -> None:
        """D3 RED：顶层 ok 但 payload 为 error/timeout 等坏状态时不得被同 kind 成功遮盖。"""
        for bad in ("error", "timeout", "blocked", "deferred", "failed", "pending", "unknown"):
            with self.subTest(payload_status=bad):
                events = [
                    self._d3_success("entry_index_consistency"),
                    {"kind": "entry_index_consistency", "status": "ok",
                     "action": "a-bad-payload", "reqId": "r-bad-payload",
                     "payload": {"status": bad, "matched": True}},
                    self._d3_success("fork_prefix_check"),
                    self._d3_success("constraint_survival"),
                    self._d3_success("trigger_classified"),
                    self._d3_success("spawn_mapping"),
                ]
                summary = scheduler.bridge_evidence_summary(events)
                self.assertFalse(summary["allMet"], f"{bad}: payload 坏状态不得静默通过")
                self.assertNotEqual(summary.get("outcome"), "ok")
                self.assertTrue(summary.get("conflicts"))
    def test_evidence_summary_rejects_top_payload_status_conflict(self) -> None:
        """D3：顶层与 payload 的坏状态不一致时必须显式失败，不能按任一状态收敛。"""
        for top, payload_status in (("error", "timeout"), ("timeout", "error"),
                                    ("blocked", "failed"), ("weird", "error")):
            with self.subTest(top=top, payload_status=payload_status):
                events = [
                    self._d3_success("entry_index_consistency"),
                    {"kind": "entry_index_consistency", "status": top,
                     "action": "a1", "reqId": "r1", "payload": {"status": payload_status}},
                    self._d3_success("fork_prefix_check"),
                    self._d3_success("constraint_survival"),
                    self._d3_success("trigger_classified"),
                    self._d3_success("spawn_mapping"),
                ]
                summary = scheduler.bridge_evidence_summary(events)
                self.assertFalse(summary["allMet"])
                self.assertNotEqual(summary.get("outcome"), "ok")
                self.assertTrue(summary.get("conflicts"))

    def test_evidence_summary_accepts_plain_payload_and_legitimate_na(self) -> None:
        """D3：正常无 status 的 payload 与合法 N/A 仍保持通过语义。"""
        events = [
            {"kind": "entry_index_consistency", "status": "ok", "payload": {"matched": True}},
            {"kind": "fork_prefix_check", "status": "ok",
             "payload": {"matched": True, "beforeCompaction": True}},
            {"kind": "constraint_survival", "status": "ok",
             "payload": {"status": "N/A", "applicable": False, "reason": "无 handoff 约束"}},
            {"kind": "trigger_classified", "status": "ok", "payload": {"triggerType": "user_manual"}},
            {"kind": "spawn_mapping", "status": "ok",
             "payload": {"status": "N/A", "applicable": False, "reason": "无子代理"}},
        ]
        summary = scheduler.bridge_evidence_summary(events)
        self.assertTrue(summary["allMet"])
        self.assertEqual(summary["outcome"], "ok")

    def test_evidence_summary_rejects_success_then_failure_same_request(self) -> None:
        """D3：同一 action/reqId 成功后又失败，终态失败不能由历史成功吞掉。"""
        for status in ("error", "blocked", "timeout", "deferred"):
            with self.subTest(status=status):
                summary = self._d3_mixed_summary(
                    "entry_index_consistency", status, first_success=True, same_request=True)
                self.assertFalse(summary["allMet"])
                self.assertEqual(summary.get("outcome"), "failed")
                self.assertTrue(summary.get("conflicts"))

    def test_evidence_summary_exposes_failure_semantics_for_ui(self) -> None:
        """D3：summary 输出稳定 outcome/conflicts，供 UI 显示失败语义。"""
        events = [
            self._d3_bad("entry_index_consistency", "error", action="a1", req_id="r1"),
            self._d3_success("fork_prefix_check"),
            self._d3_success("constraint_survival"),
            self._d3_success("trigger_classified"),
            self._d3_success("spawn_mapping"),
        ]
        summary = scheduler.bridge_evidence_summary(events)
        self.assertEqual(summary.get("outcome"), "failed")
        self.assertTrue(summary.get("conflicts"))
        self.assertEqual(summary["conflicts"][0]["status"], "error")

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
        events = [
            {"kind": "entry_index_consistency", "status": "ok", "payload": {"matched": True}},
            {"kind": "fork_prefix_check", "status": "ok", "payload": {"matched": True, "beforeCompaction": True}},
            {"kind": "constraint_survival", "status": "ok", "payload": {"total": 2, "survivalRate": 1.0}},
            {"kind": "trigger_classified", "status": "ok", "payload": {"triggerType": "user_manual"}},
            {"kind": "spawn_mapping", "status": "ok", "payload": {"used": False, "status": "N/A",
                "applicable": False, "reason": "本调度器未使用 pi-spawn 子代理"}},
        ]
        summary = scheduler.bridge_evidence_summary(events)
        self.assertTrue(all(summary["checklist"].values()))
        self.assertTrue(summary["constraint_dropped_count"] == 0)
        # 发生 dropped 时，可见性必须是“事件已被记录”而非“没有 dropped”
        bad = scheduler.bridge_evidence_summary(
            events + [{"kind": "constraint_dropped", "payload": {"constraint": "禁止外发"}}])
        self.assertTrue(bad["checklist"]["constraint_dropped_visible"])
        self.assertEqual(bad["constraint_dropped_count"], 1)




class BridgeEvidenceRealShapeTests(unittest.TestCase):
    """D3：用去标识化的稳定事件样例验证门禁判定。"""
    @classmethod
    def setUpClass(cls) -> None:
        # 不依赖某台机器上的 /tmp 实测证据文件，避免 CI 因运行环境不同而失败。
        cls.events = [
            {"kind": "rpc_command", "status": "ok", "payload": {}},
            {"kind": "entry_index_consistency", "status": "ok", "payload": {"matched": True}},
            {"kind": "jsonl_cross_check", "status": "ok", "payload": {"matched": True}},
            {"kind": "constraint_survival", "status": "ok", "payload": {"total": 1, "survivalRate": 1.0}},
            {"kind": "spawn_mapping", "status": "ok", "payload": {"used": False, "status": "N/A", "applicable": False}},
            {"kind": "trigger_classified", "status": "deferred", "payload": {"triggerType": "unknown"}},
            {"kind": "fork_prefix_check", "status": "blocked", "payload": {"matched": False, "beforeCompaction": False}},
        ]

    def test_success_events_do_not_mask_incomplete_evidence(self) -> None:
        summary = scheduler.bridge_evidence_summary(self.events)
        self.assertFalse(summary["allMet"])
        self.assertFalse(summary["checklist"]["compaction_prefix_check"])
        self.assertFalse(summary["checklist"]["trigger_classification_log"])

    def test_ok_events_alone_do_not_override_blocked_semantics(self) -> None:
        events = [e for e in self.events if e["kind"] in ("fork_prefix_check", "trigger_classified")]
        summary = scheduler.bridge_evidence_summary(events)
        self.assertFalse(summary["allMet"])

class SingleScheduleUiRegressionTests(unittest.TestCase):
    """单机调度台前端静态回归：DOM id 唯一、页签可见性、列表刷新与实时更新落点。"""
    @classmethod
    def setUpClass(cls) -> None:
        cls.html = (Path(__file__).resolve().parents[1] / "runtime/static/index.html").read_text(encoding="utf-8")

    @staticmethod
    def _function_body(html: str, signature: str) -> str:
        tail = html[html.index(signature):]
        return tail[:tail.index("\n}") + 2]

    def test_reply_conversation_has_single_append_callsite(self) -> None:
        """D1：reply 面板只允许在对话分栏创建一次，权威容器唯一。"""
        appends = [line.strip() for line in self.html.splitlines()
                   if "appendReplyConversation(" in line and not line.strip().startswith("function")]
        self.assertEqual(len(appends), 1, f"reply 容器创建点应唯一: {appends}")
        self.assertIn("appendReplyConversation(conversationBox, id)", self.html)

    def test_reply_lookup_uses_scoped_container(self) -> None:
        """D1：回复更新必须命中 conversation-<id> 内的容器，不能全局按 id 取首个节点。"""
        fn = self._function_body(self.html, "function renderReplyConversation(")
        self.assertIn('conversationBox = $("conversation-" + id)', fn)
        self.assertIn('conversationBox.querySelector("#reply-conversation-" + id)', fn)
        self.assertNotIn('var box = $("reply-conversation-" + id)', fn)

    def test_reply_conversation_id_is_not_hardcoded_duplicate(self) -> None:
        """D1：reply 容器 id 只能由 append 函数按 id 生成，详情根不得再追加同名容器。"""
        self.assertEqual(self.html.count('box.id = "reply-conversation-" + id;'), 1)
        self.assertNotIn('appendReplyConversation(vd, id)', self.html)

    def test_detail_tab_visibility_hides_conversation_panel(self) -> None:
        """D1：日志/时间线页签打开时，对话分栏包括回复面板必须不可见。"""
        fn = self._function_body(self.html, "function applyDetailTabVisibility(")
        self.assertIn('boxes[name].style.display = name === tab ? "" : "none"', fn)
        self.assertIn('"conversation-" + id', fn)

    def test_upsert_task_refreshes_list_when_archived_flag_changes(self) -> None:
        """D2：详情内归档/恢复必须同步隐藏列表数据与计数，不能等返回列表才刷新。"""
        fn = self._function_body(self.html, "function upsertTask(")
        self.assertIn("prevArchived", fn)
        self.assertIn("renderList()", fn)
        self.assertIn("patchDetailStatus(t.id)", fn)

    def test_archive_menu_reflects_current_task_archive_state(self) -> None:
        """D2 恢复缺陷：菜单文案/动作必须读取当前 tasks[id].archived，而不是建菜单时的旧快照。"""
        sync_fn = self._function_body(self.html, "function syncArchiveMenu(")
        self.assertIn("arcItem.textContent = archived ? \"恢复到活跃\" : \"归档\"", sync_fn)
        self.assertIn('[data-op="archive-toggle"]', sync_fn)
        fn = self._function_body(self.html, "function buildTaskMenu(")
        self.assertIn("function currentArchived()", fn)
        self.assertIn('currentArchived() ? "恢复到活跃" : "归档"', fn)
        self.assertIn("wasArchived ? \"restore\" : \"archive\"", fn)

    def test_patch_detail_status_refreshes_archive_menu(self) -> None:
        """D2 恢复缺陷：详情内 chip 与 ⋯ 菜单必须一起同步，避免归档后菜单仍能再次归档。"""
        fn = self._function_body(self.html, "function patchDetailStatus(")
        self.assertIn("syncArchiveMenu(id)", fn)

    def test_evidence_ui_separates_completeness_from_success(self) -> None:
        """D3：前端不得只按 kind/事件数判 PASS，必须展示失败语义。"""
        fn = self._function_body(self.html, "function renderBridgeEvidence(")
        self.assertIn("summary.allMet", fn)
        self.assertIn("badOutcomes", fn)
        self.assertIn("functionalPass", fn)
        self.assertIn("evidenceComplete", fn)

    def test_evidence_ui_uses_summary_conflict_for_functional_pass(self) -> None:
        """D3：后端 outcome=conflict 时前端 functionalPass 必须为 false 并显示冲突。"""
        fn = self._function_body(self.html, "function renderBridgeEvidence(")
        self.assertIn("summary.outcome", fn)
        self.assertIn("summary.conflicts", fn)
        self.assertIn("conflicts.length === 0", fn)
        self.assertIn("summary.outcome === \"ok\"", fn)
        self.assertIn("冲突", fn)
        self.assertIn("功能未通过", fn)


class BridgeEvidenceUiFailClosedTests(unittest.TestCase):
    """D3 UI fail-closed：在真实 DOM 桩上执行 renderBridgeEvidence，覆盖 payload 内失败状态。"""

    BAD_PAYLOAD_STATUSES = ("timeout", "error", "blocked", "deferred", "failed", "pending")

    @classmethod
    def setUpClass(cls) -> None:
        cls.html = (Path(__file__).resolve().parents[1] / "runtime/static/index.html").read_text(encoding="utf-8")
        cls.fn = cls._function_body(cls.html, "function renderBridgeEvidence(")

    @staticmethod
    def _function_body(html: str, signature: str) -> str:
        tail = html[html.index(signature):]
        return tail[:tail.index("\n}") + 2]

    def _render(self, data: dict) -> dict:
        """用 node + 最小 DOM 桩执行渲染函数，返回标题、事件类名与正文文本。"""
        import subprocess

        stub = r"""
const fs = require('fs');
const html = fs.readFileSync(process.argv[1], 'utf8');
const sig = 'function renderBridgeEvidence(';
const tail = html.slice(html.indexOf(sig));
const source = tail.slice(0, tail.indexOf('\n}') + 2);
function Node(tag) {
  this.tag = tag; this.className = ''; this.textContent = ''; this.children = [];
  this.parentElement = null;
  const classes = new Set();
  const self = this;
  this.classList = {
    toggle: function (name, on) { if (on) classes.add(name); else classes.delete(name); self.className = Array.from(classes).join(' '); }
  };
}
Node.prototype.appendChild = function (child) {
  child.parentElement = this; this.children.push(child);
  if (child.tag === 'summary') this.summary = child;
  return child;
};
Node.prototype.querySelector = function (sel) {
  if (sel === ':scope > summary') return this.summary || null;
  for (const c of this.children) { const r = c.querySelector(sel); if (r) return r; }
  return null;
};
Object.defineProperty(Node.prototype, 'innerHTML', { set: function (v) { if (v === '') this.children = []; } });
const body = new Node('div');
const box = new Node('details');
const title = new Node('summary');
box.appendChild(title);
box.appendChild(body);
const document = { createElement: function (tag) { return new Node(tag); } };
const el = function (tag, cls, txt) {
  const e = document.createElement(tag);
  if (cls) e.className = cls;
  if (txt != null) e.textContent = txt;
  return e;
};
const evidenceText = function (value) {
  if (value == null) return '';
  if (typeof value === 'string') return value;
  try { return JSON.stringify(value, null, 2); } catch (e) { return String(value); }
};
const bridgeEvidence = { '__test__': JSON.parse(process.argv[2]) };
eval(source);
renderBridgeEvidence('__test__', body);
function nodeText(n) {
  let s = n.textContent || '';
  for (const c of n.children) s += ' ' + nodeText(c);
  return s;
}
const events = body.children.filter(function (c) { return c.tag === 'details'; });
process.stdout.write(JSON.stringify({
  title: title.textContent,
  eventClasses: events.map(function (e) { return e.className; }),
  eventLabels: events.map(function (e) { return nodeText(e); }),
  body: nodeText(body)
}));
"""
        proc = subprocess.run(
            ["node", "-e", stub, str(Path(__file__).resolve().parents[1] / "runtime/static/index.html"),
            json.dumps(data, ensure_ascii=False)],
            stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, timeout=30, check=False,
        )
        self.assertEqual(proc.returncode, 0, f"node 桩执行失败: {proc.stderr}")
        return json.loads(proc.stdout)

    def test_ui_checks_payload_status_for_bad_outcomes(self) -> None:
        """D3 fail-closed：badOutcomes 必须读取 ev.payload.status，不能只看 ev.status。"""
        self.assertIn("payload.status", self.fn, "badOutcomes 未检查 payload.status")
        self.assertIn("ev.status", self.fn)

    def test_payload_bad_status_with_lying_summary_does_not_show_pass(self) -> None:
        """D3 fail-closed：payload 内失败状态叠加不一致 summary 时不得显示功能通过。"""
        for bad in self.BAD_PAYLOAD_STATUSES:
            with self.subTest(payload_status=bad):
                data = {
                    "summary": {
                        "allMet": True, "outcome": "ok", "conflicts": [],
                        "checklist": {"entry_index_consistency": True, "spawn_mapping": True},
                    },
                    "events": [
                        {"kind": "entry_index_consistency", "status": "ok",
                         "payload": {"status": bad, "matched": True}},
                        {"kind": "spawn_mapping", "status": "ok",
                         "payload": {"status": "N/A", "applicable": False, "reason": "无子代理"}},
                    ],
                }
                out = self._render(data)
                self.assertIn("功能未通过", out["title"], f"{bad}: 标题不应显示功能通过: {out['title']}")
                self.assertTrue(any("bad-outcome" in cls for cls in out["eventClasses"]),
                                f"{bad}: 事件应带 bad-outcome 类名: {out['eventClasses']}")
                self.assertIn(bad, out["body"], f"{bad}: 事件详情应展示 payload 失败状态")
                self.assertIn("失败语义 1", out["title"], f"{bad}: 标题应展示失败计数: {out['title']}")

    def test_production_bridge_event_carries_full_identity(self) -> None:
        """D3：真实采集写入点必须给出 action+reqId，不能只写 reqId。"""
        src = (Path(__file__).resolve().parents[1] / "runtime/scheduler.py").read_text(encoding="utf-8")
        pos = src.index('"entry_index_consistency",', src.index("def _collect_bridge_evidence"))
        call = src[pos:src.index('status="ok" if ok', pos)]
        self.assertIn('action="rpc:get_entries"', call)
        self.assertIn("req_id=req_id", call)

    def test_top_level_bad_status_still_fails_closed(self) -> None:
        """D3 fail-closed：顶层失败状态回归保护，payload 为 ok 时仍须失败。"""
        data = {
            "summary": {"allMet": True, "outcome": "ok", "conflicts": [], "checklist": {}},
            "events": [{"kind": "fork_prefix_check", "status": "blocked",
                        "payload": {"status": "ok", "matched": True}}],
        }
        out = self._render(data)
        self.assertIn("功能未通过", out["title"])
        self.assertTrue(any("bad-outcome" in cls for cls in out["eventClasses"]))

    @staticmethod
    def _d3_success_event(kind: str, action: str = "a1", req_id: str = "r1") -> dict:
        payloads = {
            "entry_index_consistency": {"ok": True, "count": 2, "cursor": "leaf-1"},
            "fork_prefix_check": {"ok": True, "literalParentIdRequirement": "met"},
            "constraint_survival": {"total": 2, "survivalRate": 1.0},
            "trigger_classified": {"triggerType": "user_manual"},
            "spawn_mapping": {"used": False},
        }
        return {"kind": kind, "status": "ok", "action": action, "reqId": req_id,
                "payload": dict(payloads[kind])}

    @staticmethod
    def _d3_bad_event(kind: str, status: str = "error", *, top: str = "",
                      action: str = "a1", req_id: str = "r1") -> dict:
        payloads = {
            "entry_index_consistency": {"matched": False, "error": "rpc failed"},
            "fork_prefix_check": {"ok": False, "reason": "prefix failed"},
            "constraint_survival": {"total": 2, "survivalRate": 0.0},
            "trigger_classified": {"triggerType": "unknown"},
            "spawn_mapping": {"used": False},
        }
        event = {"kind": kind, "status": top or "error", "action": action, "reqId": req_id,
                 "payload": dict(payloads[kind])}
        event["payload"]["status"] = status
        return event

    def _render_d3(self, target_events: list[dict]) -> dict:
        """将目标事件叠加在其余合法成功事件上，构造完整的 renderBridgeEvidence 输入。"""
        kinds = ("entry_index_consistency", "fork_prefix_check", "constraint_survival",
                 "trigger_classified", "spawn_mapping")
        events = []
        idx = 0
        remaining = list(target_events)
        for kind in kinds:
            group = [event for event in remaining if event["kind"] == kind]
            remaining = [event for event in remaining if event["kind"] != kind]
            events.extend(group or [self._d3_success_event(
                kind, action=f"ok-{kind}", req_id=f"ok-{kind}")])
        data = {
            "summary": {"allMet": True, "outcome": "ok", "conflicts": [],
                        "checklist": {k: True for k in kinds}},
            "events": events,
        }
        return self._render(data)

    def test_ui_same_identity_error_then_success_shows_pass(self) -> None:
        """D3 DOM：同一 (kind,action,reqId) 历史 error 后终态 ok 时显示功能通过。"""
        kind = "entry_index_consistency"
        target = [self._d3_bad_event(kind, "error"), self._d3_success_event(kind)]
        out = self._render_d3(target)
        self.assertIn("功能通过", out["title"], f"标题应显示功能通过: {out['title']}")
        self.assertNotIn("功能未通过", out["title"])
        self.assertEqual([c.strip() for c in out["eventClasses"]], ["bridge-event"] * len(out["eventClasses"]),
                        f"已解决的历史失败不应继续标红: {out['eventClasses']}")

    def test_ui_same_identity_success_then_error_shows_fail(self) -> None:
        """D3 DOM：同一身份成功后失败时终态失败，显示功能未通过。"""
        kind = "fork_prefix_check"
        target = [self._d3_success_event(kind), self._d3_bad_event(kind, "error")]
        out = self._render_d3(target)
        self.assertIn("功能未通过", out["title"])

    def test_ui_different_identity_mixed_shows_fail(self) -> None:
        """D3 DOM：不同身份的成功与失败并存时显示功能未通过。"""
        kind = "constraint_survival"
        target = [self._d3_bad_event(kind, "error", action="a-bad", req_id="r-bad"),
                  self._d3_success_event(kind, action="a-good", req_id="r-good")]
        out = self._render_d3(target)
        self.assertIn("功能未通过", out["title"])

    def test_ui_top_ok_payload_error_shows_fail(self) -> None:
        """D3 DOM：顶层 ok 但 payload.status=error 时不得显示功能通过。"""
        kind = "trigger_classified"
        target = [self._d3_bad_event(kind, "error", top="ok")]
        out = self._render_d3(target)
        self.assertIn("功能未通过", out["title"])
        self.assertTrue(any("bad-outcome" in cls for cls in out["eventClasses"]))

    def test_ui_missing_identity_bad_event_shows_fail(self) -> None:
        """D3 DOM：缺身份的坏事件不能与同 kind 成功合并，必须显示未通过。"""
        kind = "entry_index_consistency"
        bad = self._d3_bad_event(kind, "error")
        bad.pop("action")
        bad.pop("reqId")
        out = self._render_d3([bad])
        self.assertIn("功能未通过", out["title"])

    def test_ui_same_identity_retry_then_payload_error_shows_fail(self) -> None:
        """D3 DOM：同身份成功后的 payload 失败是终态失败，必须显示未通过。"""
        kind = "entry_index_consistency"
        good = self._d3_success_event(kind)
        bad = self._d3_bad_event(kind, "error", top="ok")
        out = self._render_d3([good, bad])
        self.assertIn("功能未通过", out["title"])

    def test_ui_different_registered_ids_fail_closed(self) -> None:
        """D3 DOM：不同 reqId 的成功/失败是不同身份，不得折叠为重试成功。"""
        kind = "entry_index_consistency"
        target = [self._d3_bad_event(kind, "error", action="rpc:get_entries", req_id="req-1"),
                  self._d3_success_event(kind, action="rpc:get_entries", req_id="req-2")]
        out = self._render_d3(target)
        self.assertIn("功能未通过", out["title"])

    def test_ui_lying_summary_with_bad_event_fails_closed(self) -> None:
        """D3 DOM：summary 声称通过但原始事件坏语义时必须显示未通过。"""
        kind = "entry_index_consistency"
        target = [self._d3_bad_event(kind, "error")]
        kinds = ("entry_index_consistency", "fork_prefix_check", "constraint_survival",
                 "trigger_classified", "spawn_mapping")
        events = []
        remaining = list(target)
        for k in kinds:
            group = [e for e in remaining if e["kind"] == k]
            remaining = [e for e in remaining if e["kind"] != k]
            events.extend(group or [self._d3_success_event(k, action=f"ok-{k}", req_id=f"ok-{k}")])
        data = {
            "summary": {"allMet": True, "outcome": "ok", "conflicts": [],
                        "checklist": {k: True for k in kinds}},
            "events": events,
        }
        out = self._render(data)
        self.assertIn("功能未通过", out["title"])
        self.assertTrue(any("bad-outcome" in c for c in out["eventClasses"]))

    def test_ui_unknown_top_status_shows_fail(self) -> None:
        """D3 DOM：未知顶层状态与合法成功混合时不得显示功能通过。"""
        kind = "spawn_mapping"
        target = [self._d3_bad_event(kind, "error", top="weird")]
        out = self._render_d3(target)
        self.assertIn("功能未通过", out["title"])
        self.assertTrue(any("bad-outcome" in cls for cls in out["eventClasses"]))


if __name__ == "__main__":
    unittest.main()