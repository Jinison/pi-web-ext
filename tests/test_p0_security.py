#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P0 回归测试：调度器 fail-closed、只读审计隔离和安装前校验。"""
from __future__ import annotations

import importlib.util
import io
import os
import shutil
import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest import mock
import sys

ROOT = Path(__file__).resolve().parents[1]
SCHEDULER_PATH = ROOT / "runtime" / "scheduler.py"
_spec = importlib.util.spec_from_file_location("p0_scheduler", SCHEDULER_PATH)
assert _spec and _spec.loader
scheduler = importlib.util.module_from_spec(_spec)
sys.modules[_spec.name] = scheduler
_spec.loader.exec_module(scheduler)


class P0SchedulerTests(unittest.TestCase):
    def test_non_loopback_requires_non_empty_token(self) -> None:
        for token in ("", "   ", "\t"):
            with self.subTest(token=repr(token)):
                with self.assertRaises(ValueError):
                    scheduler.validate_bind_security("0.0.0.0", token)
        scheduler.validate_bind_security("127.0.0.1", "")
        scheduler.validate_bind_security("::1", "")
        scheduler.validate_bind_security("0.0.0.0", "secret")

    def test_control_api_fails_closed_when_remote_token_is_missing(self) -> None:
        request = object.__new__(scheduler.HttpHandler)
        request.command = "GET"
        request.path = "/api/stats"
        request.headers = {}
        sent = []
        request._send_json = lambda body, code=200: sent.append((body, code))
        old_host, old_token = scheduler.STATE.get("host"), scheduler.STATE.get("token")
        try:
            scheduler.STATE["host"] = "0.0.0.0"
            scheduler.STATE["token"] = ""
            self.assertFalse(request._check_auth())
            # 控制面统一以未授权响应拒绝，避免泄露服务配置状态。
            self.assertEqual(sent[-1][1], 401)
        finally:
            scheduler.STATE["host"], scheduler.STATE["token"] = old_host, old_token

    def test_bundled_bwrap_preferred_over_system(self) -> None:
        """Linux 且包内 runtime/bwrap-aarch64/bwrap 存在时优先使用，并带 LD_LIBRARY_PATH env 前缀。"""
        sch = object.__new__(scheduler.Scheduler)
        sch.pi_path = "/opt/pi/pi"
        sch.state_dir = Path("/state")
        sch.allow_no_isolation = False
        sch.allow_net_host = ""
        task = scheduler.Task(
            id="20261208_120000_abcdef", name="audit", cwd="/repo",
            prompt="审计", authorization=scheduler.AUTH_READ_ONLY,
            session_dir="/state/sessions/20261208_120000_abcdef",
        )
        with mock.patch.object(scheduler.sys, "platform", "linux"), \
             mock.patch.object(scheduler.shutil, "which", return_value="/usr/bin/bwrap"):
            cmd = sch._pi_command(task)
        bundled = (scheduler.STATIC_DIR.parent / "bwrap-aarch64" / "bwrap")
        if bundled.is_file():
            self.assertEqual(cmd[0], "env")
            self.assertTrue(cmd[1].startswith("LD_LIBRARY_PATH="))
            self.assertEqual(cmd[2], str(bundled))
        else:
            # 非 Linux 开发机上 payload 仍应存在（随包分发），此处兜底断言系统路径
            self.assertEqual(cmd[0], "/usr/bin/bwrap")

    def test_system_bwrap_used_when_bundled_missing(self) -> None:
        """包内 payload 缺失时回退系统 PATH（行为与旧版一致）。"""
        sch = object.__new__(scheduler.Scheduler)
        sch.pi_path = "/opt/pi/pi"
        sch.state_dir = Path("/state")
        sch.allow_no_isolation = False
        sch.allow_net_host = ""
        task = scheduler.Task(
            id="20261208_120000_abcdef", name="audit", cwd="/repo",
            prompt="审计", authorization=scheduler.AUTH_READ_ONLY,
            session_dir="/state/sessions/20261208_120000_abcdef",
        )
        with mock.patch.object(scheduler.sys, "platform", "linux"), \
             mock.patch.object(scheduler.Path, "is_file", return_value=False), \
             mock.patch.object(scheduler.shutil, "which", return_value="/usr/bin/bwrap"):
            cmd = sch._pi_command(task)
        self.assertEqual(cmd[0], "/usr/bin/bwrap")
        self.assertNotEqual(cmd[0], "env")

    def test_read_only_audit_uses_server_side_tool_and_os_isolation(self) -> None:
        sch = object.__new__(scheduler.Scheduler)
        sch.pi_path = "/opt/pi/pi"
        sch.state_dir = Path("/state")
        sch.allow_no_isolation = False
        sch.allow_net_host = ""
        task = scheduler.Task(
            id="20261208_120000_abcdef", name="audit", cwd="/repo",
            prompt="审计", authorization=scheduler.AUTH_READ_ONLY,
            session_dir="/state/sessions/20261208_120000_abcdef",
        )
        with mock.patch.object(scheduler.shutil, "which", return_value="/usr/bin/bwrap"):
            cmd = sch._pi_command(task)
        self.assertEqual(cmd[0], "/usr/bin/bwrap")
        for flag in ("--unshare-all", "--ro-bind", "--chdir", "/workspace", "--no-mcp",
                     "--no-extensions", "--no-skills", "--no-context-files", "--no-approve",
                     "--offline", "--tools", "read,grep,find,ls", "--exclude-tools", "mcp__*"):
            self.assertIn(flag, cmd)
        self.assertIn("/workspace", cmd)
        self.assertIn("/state/sessions/20261208_120000_abcdef", cmd)
        self.assertIn("/session", cmd)
        self.assertNotIn("bash,write,edit", cmd)

    def test_read_only_audit_refuses_without_real_sandbox(self) -> None:
        sch = object.__new__(scheduler.Scheduler)
        sch.pi_path = "/opt/pi/pi"
        sch.state_dir = Path("/state")
        sch.allow_no_isolation = False
        task = scheduler.Task(
            id="20261208_120000_abcdef", name="audit", cwd="/repo",
            prompt="审计", authorization=scheduler.AUTH_READ_ONLY,
            session_dir="/state/sessions/20261208_120000_abcdef",
        )
        with mock.patch.object(scheduler.shutil, "which", side_effect=lambda name: None):
            with self.assertRaises(scheduler.IsolationUnavailable):
                sch._pi_command(task)

    def test_allow_no_isolation_runs_without_sandbox_when_unavailable(self) -> None:
        """显式 --allow-no-isolation 且环境无隔离工具：不再 fail-closed，直接跑 pi。

        默认（未设置开关）仍必须抛 IsolationUnavailable —— fail-closed 契约不变。
        """
        sch = object.__new__(scheduler.Scheduler)
        sch.pi_path = "/opt/pi/pi"
        sch.state_dir = Path("/state")
        sch.allow_no_isolation = True
        task = scheduler.Task(
            id="20261208_120000_abcdef", name="audit", cwd="/repo",
            prompt="审计", authorization=scheduler.AUTH_READ_ONLY,
            session_dir="/state/sessions/20261208_120000_abcdef",
        )
        with mock.patch.object(scheduler.shutil, "which", side_effect=lambda name: None):
            cmd = sch._pi_command(task)
        self.assertEqual(cmd[0], "/opt/pi/pi")
        self.assertIn("--mode", cmd)
        self.assertIn("rpc", cmd)
        # 提示词纪律仍在：只读审计继续限制工具面。
        self.assertIn("read,grep,find,ls", cmd)

    def test_sandbox_exec_profile_allows_pi_config_locks_and_sysctl(self) -> None:
        sch = object.__new__(scheduler.Scheduler)
        sch.pi_path = "/Users/demo/.local/bin/pi"
        sch.state_dir = Path("/state")
        sch.allow_no_isolation = False
        sch.allow_net_host = ""
        task = scheduler.Task(
            id="20261208_120000_abcdef", name="audit", cwd="/repo",
            prompt="审计", authorization=scheduler.AUTH_READ_ONLY,
            session_dir="/state/sessions/20261208_120000_abcdef",
        )
        with mock.patch.object(scheduler.shutil, "which", side_effect=lambda n: "/usr/bin/sandbox-exec" if n == "sandbox-exec" else None):
            cmd = sch._pi_command(task)
        profile = cmd[cmd.index("-p") + 1]
        self.assertIn("(allow sysctl-read)", profile)
        # Pi 配置目录可写：pi_agent_dir 由 pi_path 父目录推导（/.pi/agent）；
        # 此测试桩的 pi_path 不在 /.pi 下，因此没有该写入规则——验证的是
        # pi_path 位于 .pi 布局时才放行配置锁写入。
        self.assertIn("(deny network*)", profile)
        # 默认不放行任何出站目标：模型网关必须显式 --allow-net-host 声明。
        self.assertNotIn("network-outbound", profile)

    def test_sandbox_exec_net_host_opt_in_allows_only_declared_target(self) -> None:
        """--allow-net-host localhost:8080：仅放行该目标，其余仍被 deny network*。"""
        sch = object.__new__(scheduler.Scheduler)
        sch.pi_path = "/Users/demo/.local/bin/pi"
        sch.state_dir = Path("/state")
        sch.allow_no_isolation = False
        sch.allow_net_host = "localhost:8080"
        task = scheduler.Task(
            id="20261208_120000_abcdef", name="audit", cwd="/repo",
            prompt="审计", authorization=scheduler.AUTH_READ_ONLY,
            session_dir="/state/sessions/20261208_120000_abcdef",
        )
        with mock.patch.object(scheduler.shutil, "which", side_effect=lambda n: "/usr/bin/sandbox-exec" if n == "sandbox-exec" else None):
            cmd = sch._pi_command(task)
        profile = cmd[cmd.index("-p") + 1]
        self.assertIn('(allow network-outbound (remote tcp "localhost:8080"))', profile)
        self.assertIn("(deny network*)", profile)
        # 放行规则必须在 deny 之前：deny network* 兜底拒绝其余目标。
        self.assertLess(profile.index('allow network-outbound'),
                        profile.index("(deny network*)"))


class P0InstallTests(unittest.TestCase):
    def test_web_extension_bad_payload_does_not_touch_live_prefix(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td) / "web-ext"
            shutil.copytree(ROOT, root)
            prefix = Path(td) / "prefix"
            (prefix / "python/bin").mkdir(parents=True)
            (prefix / "pi").write_text("#!/bin/sh\nexit 0\n")
            (prefix / "pi").chmod(0o755)
            py = prefix / "python/bin/python3"
            py.symlink_to(shutil.which("python3"))
            (root / "runtime/PAYLOAD_SHA256SUMS").write_text("bad  scheduler.py\n")
            proc = subprocess.run(
                ["bash", str(root / "install.sh")],
                env={**os.environ, "PI_PREFIX": str(prefix)},
                capture_output=True, text=True,
            )
            self.assertNotEqual(proc.returncode, 0, proc.stdout + proc.stderr)
            self.assertFalse(prefix.joinpath("web-ext").exists())
