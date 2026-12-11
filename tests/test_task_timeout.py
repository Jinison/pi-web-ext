#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""任务级总超时回归：--task-timeout-seconds。

契约（2026-12-11 修复轮）：
- task_timeout_s > 0：_wait_for_settled 超过 started_at + task_timeout_s
  且进程仍存活时返回 False；_run_task 以 FAILED + end_reason=task-timeout 收尾。
- task_timeout_s = 0（默认）：行为与旧版一致（settled / 进程退出 / handled 15s 兜底）。
"""
from __future__ import annotations

import importlib.util
import sys
import tempfile
import time
import unittest
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
SCHEDULER_PATH = ROOT / "runtime" / "scheduler.py"
_spec = importlib.util.spec_from_file_location("timeout_scheduler", SCHEDULER_PATH)
assert _spec and _spec.loader
scheduler = importlib.util.module_from_spec(_spec)
sys.modules[_spec.name] = scheduler
_spec.loader.exec_module(scheduler)


class _SilentProc:
    """永不退出、永不回包的 pi 进程桩。"""

    returncode = None

    def poll(self):
        return None


class TaskTimeoutTests(unittest.TestCase):
    def _make_scheduler(self, timeout_s: float) -> scheduler.Scheduler:
        sch = scheduler.Scheduler.__new__(scheduler.Scheduler)
        sch.task_timeout_s = timeout_s
        return sch

    def test_wait_for_settled_returns_false_after_task_timeout(self) -> None:
        """超时路径：超过 task_timeout_s 且进程存活 → 2s 内返回 False。"""
        sch = self._make_scheduler(1.0)
        task = scheduler.Task(id="t-timeout", name="t", cwd="/tmp", prompt="p",
                              started_at=time.time() - 2.0)
        started = time.monotonic()
        ok = sch._wait_for_settled(task, _SilentProc())
        elapsed = time.monotonic() - started
        self.assertFalse(ok)
        self.assertLess(elapsed, 2.0, f"超时路径阻塞 {elapsed:.1f}s")

    def test_zero_timeout_keeps_legacy_behaviour(self) -> None:
        """默认 0=不限：settled 快速路径不受影响（不写长阻塞用例）。"""
        sch = self._make_scheduler(0.0)
        task = scheduler.Task(id="t-settled", name="t", cwd="/tmp", prompt="p",
                              started_at=time.time() - 3600.0, settled=True)
        self.assertTrue(sch._wait_for_settled(task, _SilentProc()))

    def test_run_task_finishes_failed_with_task_timeout_reason(self) -> None:
        """收尾分支：wait_ok=False 且超时 → FAILED + end_reason=task-timeout。"""
        with tempfile.TemporaryDirectory() as td:
            sch = self._make_scheduler(1.0)
            sch.pi_path = str(Path(td) / "pi")
            sch.store = None
            Path(sch.pi_path).write_text("#!/bin/sh\nsleep 30\n")
            Path(sch.pi_path).chmod(0o755)
            task = scheduler.Task(id="t-finish", name="t", cwd=str(td), prompt="p",
                                  started_at=time.time() - 5.0)
            task.status = scheduler.RUNNING
            finished: list[tuple[str, str]] = []
            old_workers = scheduler.STATE["workers"]
            scheduler.STATE["workers"] = [{"busy": True, "task_id": "t-finish",
                                           "proc": None, "runs": 0,
                                           "busy_seconds": 0.0, "busy_since": None}]
            try:
                with mock.patch.object(scheduler.Scheduler, "_finish_task",
                                       side_effect=lambda t, s, error="": finished.append((s, error))), \
                     mock.patch.object(scheduler.Scheduler, "_collect_bridge_evidence"), \
                     mock.patch.object(scheduler.Scheduler, "_terminate"), \
                     mock.patch.object(scheduler.Scheduler, "_append_log"), \
                     mock.patch.object(scheduler.Scheduler, "_emit"), \
                     mock.patch.object(scheduler.Scheduler, "_persist"), \
                     mock.patch.object(scheduler.Scheduler, "_pi_command",
                                       return_value=[sch.pi_path, "--mode", "rpc"]):
                    sch._run_task(task, 0)
            finally:
                scheduler.STATE["workers"] = old_workers
            self.assertEqual(len(finished), 1)
            status, error = finished[0]
            self.assertEqual(status, scheduler.FAILED)
            self.assertIn("超时", error)
            self.assertEqual(task.end_reason, "task-timeout")


if __name__ == "__main__":
    unittest.main()
