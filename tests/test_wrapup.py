#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""收尾轮回归：HTTP body 上限 / prune 内存清理 / resume digest 变化重试。

契约（2026-12-11 收尾轮）：
- _read_json：Content-Length > HTTP_BODY_MAX_BYTES → 413，不读 body。
- prune(days)：state.db 与内存 STATE["tasks"]/STATE["order"] 同步清理。
- resume：复制 session 后 digest 校验失败时，若源文件仍可解析出相同 sessionId
  且摘要稳定，自动重试一次复制；仍失败才抛 ResumeError。
"""
from __future__ import annotations

import importlib.util
import json
import sys
import tempfile
import time
import unittest
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
SCHEDULER_PATH = ROOT / "runtime" / "scheduler.py"
_spec = importlib.util.spec_from_file_location("wrapup_scheduler", SCHEDULER_PATH)
assert _spec and _spec.loader
scheduler = importlib.util.module_from_spec(_spec)
sys.modules[_spec.name] = scheduler
_spec.loader.exec_module(scheduler)


class _SendCapture:
    def __init__(self) -> None:
        self.sent: list[tuple[dict, int]] = []

    def __call__(self, obj, code=200):
        self.sent.append((obj, code))


def _make_handler(path: str, headers: dict) -> scheduler.HttpHandler:
    h = object.__new__(scheduler.HttpHandler)
    h.command = "POST"
    h.path = path
    h.headers = headers
    return h


class HttpBodyLimitTests(unittest.TestCase):
    def test_oversized_body_rejected_with_413(self) -> None:
        """Content-Length 超限 → 413 payload_too_large，且不读 body。"""
        h = _make_handler("/api/tasks", {"Content-Length": str(scheduler.HTTP_BODY_MAX_BYTES + 1)})
        sent = _SendCapture()
        h._send_json = sent
        read_flag = {"read": False}

        def fake_read(n):
            read_flag["read"] = True
            return b"{}"

        h.rfile = mock.Mock()
        h.rfile.read = fake_read
        body = h._read_json()
        self.assertEqual(body, None)
        self.assertEqual(sent.sent[-1][1], 413)
        self.assertFalse(read_flag["read"], "超限时不得读取 body")

    def test_body_within_limit_is_read(self) -> None:
        h = _make_handler("/api/tasks", {"Content-Length": "12"})
        h.rfile = mock.Mock()
        h.rfile.read = lambda n: b'{"prompt":"x"}'
        body = h._read_json()
        self.assertEqual(body, {"prompt": "x"})


class PruneMemoryTests(unittest.TestCase):
    def test_prune_clears_in_memory_state(self) -> None:
        """prune 删除 state.db 行的同时必须同步清理 STATE 内存态。"""
        with tempfile.TemporaryDirectory() as td:
            sch = scheduler.Scheduler(
                str(ROOT / "runtime" / "scheduler.py"), td, 1, td)
            try:
                old = sch.create_task("old", td, "old prompt")
                old.status = scheduler.DONE
                old.finished_at = time.time() - (scheduler.PRUNE_KEEP_DAYS + 5) * 86400
                sch.store.update(old)  # 先把终态与过期 finished_at 写进库
                # 内存对象可能被 _load_history 等覆盖；直接保证内存里有这条且字段同步
                with scheduler.STATE["lock"]:
                    old.finished_at = time.time() - (scheduler.PRUNE_KEEP_DAYS + 5) * 86400
                    old.status = scheduler.DONE
                    scheduler.STATE["tasks"][old.id] = old
                    if old.id not in scheduler.STATE["order"]:
                        scheduler.STATE["order"].append(old.id)
                removed = sch.prune(days=30)
                self.assertIn(old.id, removed)
                with scheduler.STATE["lock"]:
                    self.assertNotIn(old.id, scheduler.STATE["tasks"],
                                     "prune 后内存 tasks 必须同步清理")
                    self.assertNotIn(old.id, scheduler.STATE["order"],
                                     "prune 后内存 order 必须同步清理")
            finally:
                sch.store.close()


class ResumeRetryTests(unittest.TestCase):
    def test_resume_retries_copy_once_on_transient_change(self) -> None:
        """复制期间 digest 变化 → 自动重试一次；第二次一致则成功。"""
        with tempfile.TemporaryDirectory() as td:
            sch = scheduler.Scheduler.__new__(scheduler.Scheduler)
            sch.state_dir = Path(td)
            sch.sessions_dir = Path(td) / "sessions"
            sch.sessions_dir.mkdir()
            sch.default_workdir = td
            sch.token = ""
            sch.store = None
            sch._resume_lock = __import__("threading").Lock()
            src_dir = Path(td) / "src"
            src_dir.mkdir()
            src = src_dir / "s.jsonl"
            header = {"type": "session", "version": 3, "id": "sess-1"}
            line1 = json.dumps({"type": "message", "id": "e1", "parentId": None,
                                "message": {"role": "user", "content": "hi"}}, ensure_ascii=False)
            src.write_text(json.dumps(header, ensure_ascii=False) + "\n" + line1 + "\n",
                           encoding="utf-8")

            task = scheduler.Task(id="20261211_100000_aaa111", name="t", cwd=td,
                                  prompt="p", status=scheduler.DONE,
                                  session_dir=str(src_dir), session_file=str(src),
                                  session_id="sess-1")
            with scheduler.STATE["lock"]:
                scheduler.STATE["tasks"][task.id] = task
                scheduler.STATE["order"].append(task.id)
            with mock.patch.object(scheduler.Scheduler, "create_task") as fake_create, \
                 mock.patch.object(scheduler.Scheduler, "_persist"), \
                 mock.patch.object(scheduler.Scheduler, "_emit"), \
                 mock.patch.object(scheduler.Scheduler, "_enqueue_task"), \
                 mock.patch.object(scheduler.Scheduler, "_append_log"), \
                 mock.patch.object(scheduler.Scheduler, "_forget"), \
                 mock.patch.object(scheduler.Scheduler, "_delete_session_dir"):
                created = []
                fake_create.side_effect = lambda name, cwd, prompt, policy=None, **kw: (
                    created.append(scheduler.Task(
                        id=f"20261211_10000{len(created):02d}_bbb222",
                        name=name, cwd=cwd, prompt=prompt,
                        session_dir=str(sch.sessions_dir / f"child{len(created)}"))) or
                    created[-1])
                # copyfile 第一次写入额外一行（digest 不一致），第二次保持一致
                real_copyfile = scheduler.shutil.copyfile
                calls = {"n": 0}

                def flaky_copyfile(src_p, dst_p, *a, **kw):
                    calls["n"] += 1
                    real_copyfile(src_p, dst_p, *a, **kw)
                    if calls["n"] == 1:
                        with open(dst_p, "a", encoding="utf-8") as f:
                            f.write(json.dumps({"type": "message", "id": "rogue",
                                                "message": {"role": "user", "content": "x"}}) + "\n")

                with mock.patch.object(scheduler.shutil, "copyfile", side_effect=flaky_copyfile):
                    child = sch.resume_task(task.id, "retry message")
                self.assertGreaterEqual(calls["n"], 2, "digest 变化必须触发重试复制")
                self.assertIsNotNone(child)
                self.assertEqual(child.session_id, "sess-1")
            # frozen 文件最终必须与源一致
            frozen = Path(child.session_file)
            self.assertEqual(frozen.read_bytes(), src.read_bytes(),
                             "重试后 frozen 内容必须与源一致")


if __name__ == "__main__":
    unittest.main()
