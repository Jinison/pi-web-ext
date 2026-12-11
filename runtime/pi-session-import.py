#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""pi-session-import：把本机 pi 原生历史会话只读导入 pi-web-ext 调度台。

原则：
- 只读扫描源目录（默认 ~/.pi/agent/sessions/），不移动/修改/删除任何原始文件。
- 每个原生 JSONL 生成一条 sessions 记录：status=done、end_reason=imported、
  historical=1、session_file 指向**原文件绝对路径**（续接时按调度器既有校验链路走）。
- 幂等：同 session_file 已导入过则跳过（按 session_file 精确匹配）。
- cwd 取自 session 头部（原生 cwd），页面续接/重放可用。
- prompt 取第一条 user 消息文本（截断 200 字）作为会话名/描述。

用法：
  python3 pi-session-import.py --scheduler-state <调度器state-dir> \
      [--pi-sessions ~/.pi/agent/sessions] [--dry-run]
"""
from __future__ import annotations

import argparse
import hashlib
import json
import sqlite3
import sys
import time
from pathlib import Path

WORK_MODE_DAILY = "daily"
AUTH_READ_ONLY = "read_only_audit"
VERIFY_PENDING = "pending"


def first_user_prompt(path: Path) -> str:
    try:
        with path.open("r", encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if not line:
                    continue
                try:
                    d = json.loads(line)
                except json.JSONDecodeError:
                    continue
                if d.get("type") == "message" and (d.get("message") or {}).get("role") == "user":
                    content = d["message"].get("content")
                    if isinstance(content, list):
                        texts = [b.get("text", "") for b in content if isinstance(b, dict) and b.get("type") == "text"]
                        text = "\n".join(t for t in texts if t)
                    else:
                        text = str(content or "")
                    return text.strip()[:200]
    except OSError:
        pass
    return ""


def session_cwd(path: Path) -> str:
    try:
        with path.open("r", encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if not line:
                    continue
                try:
                    d = json.loads(line)
                except json.JSONDecodeError:
                    continue
                if d.get("type") == "session":
                    return str(d.get("cwd") or "")
                break
    except OSError:
        pass
    return ""


def session_meta(path: Path) -> tuple[str, float, int]:
    """返回 (sessionId, created_at epoch, token 估算)。"""
    sid = ""
    created = path.stat().st_mtime
    lines = 0
    try:
        with path.open("r", encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if not line:
                    continue
                lines += 1
                if not sid:
                    try:
                        d = json.loads(line)
                    except json.JSONDecodeError:
                        continue
                    if d.get("type") == "session" and d.get("id"):
                        sid = str(d["id"])
                        ts = d.get("timestamp")
                        if isinstance(ts, str) and ts.endswith("Z"):
                            try:
                                from datetime import datetime, timezone
                                created = datetime.fromisoformat(
                                    ts.replace("Z", "+00:00")).timestamp()
                            except ValueError:
                                pass
    except OSError:
        pass
    return sid, created, lines


def main() -> int:
    ap = argparse.ArgumentParser(description="导入 pi 原生历史会话到 pi-web-ext 调度台（只读）")
    ap.add_argument("--scheduler-state", required=True, help="调度器 --state-dir（含 state.db）")
    ap.add_argument("--pi-sessions", default=str(Path.home() / ".pi/agent/sessions"),
                    help="pi 原生会话根目录")
    ap.add_argument("--dry-run", action="store_true", help="只列出将导入的会话，不写库")
    args = ap.parse_args()

    state_db = Path(args.scheduler_state) / "state.db"
    if not state_db.is_file():
        sys.stderr.write(f"错误: 未找到 {state_db}（先用调度器启动一次以生成 state.db）\n")
        return 1

    root = Path(args.pi_sessions)
    if not root.is_dir():
        sys.stderr.write(f"错误: pi 会话目录不存在: {root}\n")
        return 1

    # 导入副本目录：state-dir/imported-sessions/。复制而非引用——调度器续接的
    # 安全校验要求 session 必须位于 state-dir 内；原始文件保持只读不动。
    import shutil as _shutil
    import_dir = Path(args.scheduler_state) / "imported-sessions"
    import_dir.mkdir(parents=True, exist_ok=True)

    import importlib.util
    sched_path = Path(__file__).resolve().parent / "scheduler.py"
    spec = importlib.util.spec_from_file_location("sched_imp", sched_path)
    mod = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = mod
    spec.loader.exec_module(mod)
    store = mod.SessionStore(state_db)
    try:
        imported = skipped = failed = 0
        for jsonl in sorted(root.rglob("*.jsonl")):
            try:
                sid, created, lines = session_meta(jsonl)
                if not sid:
                    sys.stderr.write(f"[skip] 无法解析 sessionId: {jsonl}\n")
                    skipped += 1
                    continue
                # 幂等：同 session_file 已导入则跳过
                row = store._one(
                    "SELECT id FROM sessions WHERE session_file=?", (str(jsonl),))
                if row is not None:
                    skipped += 1
                    continue
                # 复制进 state-dir（幂等：目标已存在同 sha256 则跳过）
                raw = jsonl.read_bytes()
                digest = hashlib.sha256(raw).hexdigest()
                dest = import_dir / f"{jsonl.stem}__{digest[:8]}.jsonl"
                row = store._one(
                    "SELECT id FROM sessions WHERE session_file=?", (str(dest),))
                if row is not None:
                    skipped += 1
                    continue
                if not dest.exists():
                    _shutil.copyfile(jsonl, dest)
                prompt = first_user_prompt(jsonl) or jsonl.stem
                cwd = session_cwd(jsonl) or str(Path.home())
                # 生成不冲突的会话 id（绕过 Scheduler 实例：id 生成逻辑简单，本地实现）
                while True:
                    tid = time.strftime("%Y%m%d_%H%M%S") + "_" + hashlib.sha256(
                        str(jsonl).encode()).hexdigest()[:6]
                    if store.row(tid) is None:
                        break
                task = mod.Task(
                    id=tid,
                    name=f"[导入] {prompt[:40]}" if prompt else f"[导入] {jsonl.stem}",
                    cwd=cwd,
                    prompt=prompt,
                    created_at=created,
                    status=mod.DONE,
                    finished_at=jsonl.stat().st_mtime,
                    session_file=str(dest),
                    session_id=sid,
                    end_reason="imported",
                    work_mode=WORK_MODE_DAILY,
                    authorization=AUTH_READ_ONLY,
                    verification=VERIFY_PENDING,
                    historical=True,
                )
                if args.dry_run:
                    print(f"[dry-run] {jsonl.name} sid={sid[:8]} cwd={cwd} prompt={prompt[:50]!r}")
                    imported += 1
                    continue
                store.insert(task)
                imported += 1
                print(f"[导入] {task.id} ← {jsonl.name}（{lines} 行）")
            except Exception as exc:  # 单文件失败不阻断整体
                failed += 1
                sys.stderr.write(f"[失败] {jsonl}: {exc!r}\n")
        print(f"\n完成：导入 {imported}，跳过 {skipped}（含已导入），失败 {failed}")
        print("重启调度器后生效（调度器启动时 _load_history 从 state.db 载入）")
        return 0
    finally:
        store.close()


if __name__ == "__main__":
    sys.exit(main())
