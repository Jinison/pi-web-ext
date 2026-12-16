#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
pi-web-ext 调度器：把 pi-agent 的 RPC 模式包装成「多 agent 并行任务队列 + 浏览器控制台」。

纯 Python 3.12 标准库实现，零第三方依赖：
  - 启动 N 个 worker，每个 worker 持有一个 `pi --mode rpc` 子进程（一个 agent）
  - 任务队列：POST /api/tasks 入队，空闲 worker 领取，真正多 agent 并行
  - 浏览器页：GET / 返回静态 index.html；GET /api/events 用 SSE 推送进度
  - 控制面：POST /api/tasks/{id}/abort 中止、/follow_up 追加指令、（可经 source header 续跑）
  - 会话管理：指定工作目录；归档 / 恢复 / 重命名 / 置顶 / 删除 / 按保留期批量清理（prune）
  - 会话持久化：`<state-dir>/state.db`（SQLite 标准库），会话索引 + zlib 压缩快照（SHA-256），
    模型照 NousResearch/hermes-agent 的 state.db 会话表（archived/pinned/end_reason/cwd 绑定）
  - 会话隔离：每个任务用独立 `--session-dir` 与独立进程 cwd，多 agent 并行互不干扰

协议要点（对齐 pi 官方 docs/rpc.md、rpc-commands.md、json.md）：
  - 严格 JSONL 切帧：只在 LF 处切，剥掉可选 CR；绝不用通用行读取器（U+2028/2029 是合法 JSON 字符）
  - stdout 持续读，不读则管道背压卡死 pi；stdout 只放协议记录，stderr 是诊断
  - 先订阅（本实现：reader 线程常驻、持续消费）再发 prompt
  - `prompt` 响应 disposition 为 "started" | "queued" | "handled"；handled 表示本轮不会起跑
  - 真正的空闲信号是 `agent_settled{aborted}`，不是 agent_end（重试/压缩/转向还会继续）
  - 判定运行结束：到 agent_settled 为止；关闭 = 先关 stdin（优雅），超时再 SIGTERM/SIGHUP

用法：
  python3 scheduler.py [--pi /path/to/pi] [--workers 4] [--host 127.0.0.1] [--port 8199]
     --state-dir /path/to/runtime-state   # 会话与 pid 存放（默认 ~/.local/state/pi-web-ext）
     --workdir /path/to/default      # 未显式指定目录的任务的工作目录（默认调用时 cwd）
     --token mytoken                # 可选：前端访问令牌（否则仅建议本机访问）
     --canonical-host my.host       # 通配绑定（0.0.0.0/::）时必填；等价于 PI_WEB_CANONICAL_HOST
"""

from __future__ import annotations

import argparse
import hashlib
import hmac
import io
import ipaddress
import json
import mimetypes
import os
import queue
import re
import shutil
import signal
import sqlite3
import subprocess
import sys
import threading
import time
import traceback
import uuid
import zlib
from collections import deque
from dataclasses import dataclass, field
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any, Optional
from urllib.parse import parse_qs, urlparse

# GenUI：声明式动态界面（```ui 围栏解析 + 组件目录白名单校验）
try:
    from genui import SpecError, extract_ui_specs, format_ui_log, parse_ui_spec
except ImportError:  # 直接以脚本路径运行时兜底
    from pathlib import Path as _P
    import sys as _sys
    _sys.path.insert(0, str(_P(__file__).resolve().parent))
    from genui import SpecError, extract_ui_specs, format_ui_log, parse_ui_spec

# ---------------------------------------------------------------- 状态模型

# 任务生命周期
QUEUED = "queued"        # 排队中，尚无 worker 领取
STARTING = "starting"    # 已被 worker 领取，pi 进程刚拉起
RUNNING = "running"      # prompt 已接受，agent 正在工作
DONE = "done"            # agent_settled 到达，正常结束
ABORTED = "aborted"      # 用户中止
FAILED = "failed"        # 进程异常退出或协议层失败

# 运行模式：local 由本机调度器直接拉起 Pi；remote 只提供控制平面；worker
# 通过 HTTP 拉取任务并在远端节点执行，三者共享同一 lease/fencing 协议。
MODE_LOCAL = "local"
MODE_REMOTE = "remote"
MODE_WORKER = "worker"
CLUSTER_WORKER_ID_RE = r"^[A-Za-z0-9._:-]{1,96}$"
CLUSTER_DEFAULT_LEASE_S = 45.0
CLUSTER_HEARTBEAT_S = 10.0
CLUSTER_EVENT_MAX_BYTES = 256 * 1024

# 工程纪律：日常轻量 / 工程严谨双路径，默认只读审计。
WORK_MODE_DAILY = "daily"
WORK_MODE_ENGINEERING = "engineering"
AUTH_READ_ONLY = "read_only_audit"
AUTH_OWNER_WRITE = "owner_approved_write"
VERIFY_PENDING = "pending"
VERIFY_PASS = "pass"
VERIFY_INFRA = "infra"
ENGINEERING_RULES = (
    "【工程纪律】先定位权威事实源、写集与控制面，再按独立维度并行取证；"
    "真实验证并附原始证据，结论标记 PASS / PENDING_VERIFICATION / INFRA/*；"
    "默认只读审计，提交、推送、外部评论、标签、PR、帖子及持久化变更需 owner 许可。"
)


@dataclass
class Task:
    id: str
    name: str
    cwd: str
    prompt: str
    created_at: float = field(default_factory=time.time)
    status: str = QUEUED
    worker: Optional[int] = None
    dispatch_claimed: bool = False  # 运行时门禁：防止 outbox 重复发布同一 child
    session_dir: str = ""
    started_at: Optional[float] = None
    finished_at: Optional[float] = None
    # 事件流日志（扁平化后的展示记录）
    log: list[dict[str, Any]] = field(default_factory=list)
    # 运行期实时消息缓冲（text_delta 累积）
    buffer: str = ""
    # 截断索引：log 超过上限时丢弃最旧条目
    log_head: int = 0
    # 最近一次 usage（token 统计）
    usage: dict[str, Any] = field(default_factory=dict)
    # 出错信息
    error: str = ""
    # 命令序号，用于响应关联
    seq: int = 0
    # pi 进程退出码
    exit_code: Optional[int] = None
    # 会话 id / cwd 展示
    session_file: str = ""
    # ---- 历史会话续接：父任务保持终态，新 child task 继承上下文 ----
    parent_task_id: str = ""       # continuation 的父任务 id；普通任务为空
    resume_of: str = ""            # 与 parent_task_id 一致，兼容展示字段
    resume_session_sha256: str = ""  # 恢复前对 session JSONL 做只读 SHA-256 校验
    resume_of_session_dir: str = ""  # 续接源会话目录：JSONL 交叉校验的额外允许前缀
    # ---- pi-cli-web-bridge 运行期证据状态 ----
    bridge_index: dict[str, Any] = field(default_factory=dict)  # get_entries 权威 entry 索引
    jsonl_check: dict[str, Any] = field(default_factory=dict)   # 只读 JSONL 交叉校验结果
    session_id: str = ""          # get_state / get_session_stats 返回的 CLI sessionId
    interaction_mode: str = "chat"  # 同一 task 的交互表面：chat / cli
    fork_entry_id: str = ""
    fork_parent_task_id: str = ""
    fork_prefix_hash: str = ""
    trigger_log: list[dict[str, Any]] = field(default_factory=list)
    rpc_corr: Any = None              # 当前 RPC 进程的 response correlation；任务结束后保留证据引用
    # ---- 运行期协议状态机字段（必须先初始化：_wait_for_settled / _handle_record 直接读写）----
    settled: bool = False          # 收到 agent_settled（真正空闲信号）
    abort_requested: bool = False  # agent_settled.aborted 标记
    cancel_before_prompt: bool = False  # 启动窗口取消：不得在此之后发送 prompt
    prompt_sent: bool = False      # 与 cancel_before_prompt 在 STATE["lock"] 下串行化
    prompt_handled: bool = False   # prompt disposition == "handled"（本轮不会起跑）
    prompt_rejected: bool = False  # prompt 被拒
    provider_error: str = ""       # provider/模型网关错误；不能按成功 done 收尾
    message_open: bool = False     # assistant 消息流进行中
    bash_buffer: str = ""          # bash_execution_update 增量缓冲
    # ---- 链路追踪：span 集合（瀑布时间线数据源）----
    spans: list[dict[str, Any]] = field(default_factory=list)      # 所有 span（扁平，parent 表达树）
    span_stack: list[dict[str, Any]] = field(default_factory=list)  # 打开中的 span 栈
    span_head: int = 0             # spans 软截断起始索引
    turn_idx: int = 0              # 当前 run 内回合序号
    run_idx: int = 0               # agent 运行次数
    tool_stack: list[dict[str, Any]] = field(default_factory=list)  # 打开中的工具配对（name+起始时刻）
    span_seq: int = 0              # span 序号（单调递增，兼作 spanId）
    tool_calls: int = 0            # 工具调用累计（与 span 解耦：快照未加载时也不会归零）
    # ---- 工程纪律元数据（prompt 保留用户输入，effective_prompt 发送给 Pi）----
    work_mode: str = WORK_MODE_DAILY
    authorization: str = AUTH_READ_ONLY
    verification: str = VERIFY_PENDING
    evidence: str = ""
    authorization_note: str = ""
    effective_prompt: str = ""
    # ---- 会话管理（对照 hermes-agent sessions 表语义）----
    archived: bool = False          # 归档 = 布尔标记，不移动磁盘会话目录
    archived_at: Optional[float] = None
    pinned: bool = False            # 置顶保护：prune 不清理
    end_reason: str = ""            # 结束原因：agent_settled / aborted / scheduler-restart / spawn-error ...
    task_type: str = "code"
    pi_provider: str = ""
    pi_model: str = ""
    pi_thinking: str = ""
    historical: bool = False        # 启动时从 state.db 恢复的历史会话（无活动进程）
    purge_after_finish: bool = False  # 强制删除运行中会话：结束后立即清除
    snap_loaded: bool = False       # 历史会话的 spans/log 是否已从快照懒加载
    snapshot_spans: int = 0         # 历史会话的 span 条数（快照加载前用于任务卡展示）
    # ---- GenUI：模型回复内嵌的声明式 UI surface（白名单目录渲染，action 结构化回传）----
    ui_surfaces: list[dict[str, Any]] = field(default_factory=list)  # 已解析并校验的 surface
    ui_seq: int = 0                 # surface 单调序号（SSE 去重 key）


# 全局状态（单调度器进程内）
class IsolationUnavailable(RuntimeError):
    """只读审计无法获得真实 OS 隔离边界。"""


def validate_bind_security(host: str, token: str) -> None:
    """非 loopback 监听必须配置非空访问令牌。"""
    try:
        addresses = [ipaddress.ip_address(host)]
    except ValueError:
        # 主机名无法证明是 loopback，按远端地址处理。
        addresses = []
    is_loopback = bool(addresses) and all(address.is_loopback for address in addresses)
    if not is_loopback and not str(token or "").strip():
        raise ValueError("非 loopback host 必须配置非空 token")


STATE: dict[str, Any] = {
    "tasks": {},          # id -> Task
    "order": [],          # 创建顺序，保证 /api/tasks 稳定
    "lock": threading.RLock(),
    "queue": queue.Queue(),  # 待领取的任务 id
    "workers": [],        # [WorkerState, ...]
    "clients": set(),     # SSE 客户端队列
    "pi_path": "",
    "state_dir": "",
    "default_workdir": "",
    "host": "127.0.0.1",
    "canonical_host": "",  # 通配绑定时必须显式声明的对外 hostname
    "token": "",
}

MAX_LOG = 20_000  # 每个任务最多保留的事件行（防内存膨胀）
SPAN_MAX = 3_000  # 每个任务最多保留的 span 条数（软截断）
PROC_SAMPLE_S = 10  # 进程 CPU/RSS 采样周期（秒）
SNAP_LOG_MAX = 400  # 会话快照保留的日志尾部行数（归档后仍可查看）
HISTORY_MAX = 500  # 启动时重新载入的会话索引上限（最近 N 条）
PRUNE_KEEP_DAYS = 30  # prune 默认保留期（天）
RESUME_DEDUP_WINDOW_S = 300.0  # 同一父任务 + 同一消息的短时重复点击去重窗口
RESUME_CLAIM_GRACE_S = 20.0  # 空 claim 的宽限期；超期后可安全回收并重新占用
RESUME_CLAIM_RETRY_S = 0.02  # 等待另一进程绑定 claim 的轮询间隔
RESUME_CLAIM_TIMEOUT_S = 10.0  # 返回“另一进程处理中”前的等待上限
BRIDGE_EVIDENCE_BUDGET_S = 4.0  # 收尾证据采集整体预算：pi 不响应时快速放弃，不阻塞收尾
HTTP_BODY_MAX_BYTES = 1_048_576  # 请求体上限（1MB）：超限 413，不读 body，防内存膨胀


class ResumeError(ValueError):
    """历史会话续接失败：统一映射为 HTTP 400，不改变父任务终态。"""


def principal_hash_for_token(token: str) -> str:
    """把访问令牌映射为续接 claim 的主键哈希（HMAC 域分离）。

    HMAC 将密钥与固定标签绑定，避免直接 SHA-256 造成标签间的可迁移性
    （同一 token 的哈希在不同用途间不可互换）。空 token 恒为固定占位符，
    保证无鉴权部署下 claim 归属稳定可复现；占位符明文不直接进入哈希。
    """
    if not str(token or "").strip():
        return "anonymous"
    return hmac.new(str(token).encode("utf-8"),
                    b"pi-web-ext/resume-principal/v1",
                    hashlib.sha256).hexdigest()


SESSION_ID_RE = r"^[0-9]{8}_[0-9]{6}_[0-9a-f]{6,}$"  # hermes 风格：YYYYMMDD_HHMMSS_hex


def build_effective_prompt(prompt: str, policy: dict[str, Any]) -> str:
    """按工作模式生成发送给 Pi 的 prompt；原始 prompt 始终保留。"""
    type_rules = {
        "code": "任务类型：编码实现。理解现有架构，完成需求、兼容性处理和针对性验证。",
        "review": "任务类型：代码审查。检查改动与调用链，按严重程度列出可复现问题、证据和影响；无问题时说明检查范围。",
        "debug": "任务类型：调试排障。先复现并保留原始错误，再沿调用链定位根因，做最小修复并回归验证。",
        "research": "任务类型：研究分析。明确问题范围，优先查一手来源；区分事实、推断和未知项，并给出来源。",
        "deploy": "任务类型：发布运维。检查环境、变更和依赖，列出发布步骤、验证点与回滚方案；执行前遵守授权门禁。",
    }
    prefix = type_rules.get(str(policy.get("taskType") or "code"), type_rules["code"])
    context = str(policy.get("taskContext") or "").strip()
    if not policy.get("taskTypeExplicit"):
        base = f"{ENGINEERING_RULES}\n\n用户任务：{prompt}" if policy.get("workMode") == WORK_MODE_ENGINEERING else prompt
        return f"{base}\n\n补充上下文：\n{context}" if context else base
    result = prefix
    if context:
        result += f"\n本类型补充信息：\n{context}"
    if policy.get("workMode") == WORK_MODE_ENGINEERING:
        result += f"\n{ENGINEERING_RULES}"
    return f"{result}\n\n用户任务：{prompt}"


def normalize_task_policy(body: dict[str, Any]) -> dict[str, Any]:
    """校验并归一化网页任务策略；显式非法值抛 ValueError 交给 HTTP 层转 400。"""
    prompt = str(body.get("prompt") or "").strip()
    if not prompt:
        raise ValueError("prompt 必填")

    task_type_explicit = body.get("taskType") not in (None, "")
    task_type = str(body.get("taskType") or "code").strip().lower()
    if task_type not in ("code", "review", "debug", "research", "deploy"):
        raise ValueError("taskType 仅支持 code / review / debug / research / deploy")
    raw_context = body.get("taskContext", "")
    if not isinstance(raw_context, str) or len(raw_context) > 8000:
        raise ValueError("taskContext 必须是 8000 字以内的字符串")

    raw_mode = body.get("workMode")
    if raw_mode in (None, ""):
        mode = WORK_MODE_DAILY
    elif raw_mode in (WORK_MODE_DAILY, WORK_MODE_ENGINEERING):
        mode = str(raw_mode)
    else:
        raise ValueError("workMode 仅支持 daily / engineering")

    raw_auth = body.get("authorization")
    if raw_auth in (None, ""):
        authorization = AUTH_READ_ONLY
    elif raw_auth == AUTH_READ_ONLY:
        authorization = AUTH_READ_ONLY
    elif raw_auth == AUTH_OWNER_WRITE and mode == WORK_MODE_ENGINEERING:
        authorization = AUTH_OWNER_WRITE
    else:
        raise ValueError("authorization 非法或未被该工作模式允许")
    raw_note = body.get("authorizationNote")
    if raw_note is not None and not isinstance(raw_note, str):
        raise ValueError("authorizationNote 必须是字符串")
    note = str(raw_note or "").strip()
    if authorization == AUTH_OWNER_WRITE and not note:
        raise ValueError("owner_approved_write 需要 authorizationNote")

    raw_verify = body.get("verification")
    if raw_verify in (None, ""):
        verification = VERIFY_PENDING
    elif raw_verify in (VERIFY_PENDING, VERIFY_PASS, VERIFY_INFRA):
        verification = str(raw_verify)
    else:
        raise ValueError("verification 仅支持 pending / pass / infra")
    raw_evidence = body.get("evidence")
    if raw_evidence is not None and not isinstance(raw_evidence, str):
        raise ValueError("evidence 必须是字符串")
    evidence = str(raw_evidence or "").strip()
    if verification == VERIFY_PASS and not evidence:
        raise ValueError("pass 需要 evidence")

    policy = {
        "taskType": task_type,
        "taskTypeExplicit": task_type_explicit,
        "taskContext": raw_context.strip(),
        "piProvider": str(body.get("piProvider") or "").strip()[:80],
        "piModel": str(body.get("piModel") or "").strip()[:160],
        "piThinking": str(body.get("piThinking") or "").strip()[:20],
        "workMode": mode,
        "authorization": authorization,
        "authorizationNote": note if authorization == AUTH_OWNER_WRITE else "",
        "verification": verification,
        "evidence": evidence,
    }
    policy["effectivePrompt"] = build_effective_prompt(prompt, policy)
    return policy


# ---------------------------------------------------------------- pi-cli-web-bridge 门禁补全
# CLI 会话文件是唯一事实源；Web 端只读索引，不写 JSONL。索引字段 task_ref/token_estimate
# 是派生的桥接元数据，必须显式标注来源，不能伪装成 Pi 原生字段。
ATTENTION_LIMIT_DEFAULT = 60_000  # ≤100k 标称窗口的可靠注意力下限（默认 60k，可配置）
BRIDGE_TRIGGERS = ("token_length", "task_progress", "user_manual")
HANDOFF_FIELDS = ("Goal", "Progress", "Key Decisions", "Critical Context", "Next Steps", "Constraint List")


def _entry_role(entry: dict[str, Any]) -> str:
    """从 session entry 派生角色；compaction/branch summary 保留其 entry type。"""
    if entry.get("type") in ("compaction", "branch_summary"):
        return str(entry["type"])
    message = entry.get("message")
    if isinstance(message, dict):
        return str(message.get("role", "unknown"))
    return str(entry.get("type", "unknown"))


def _entry_text(entry: dict[str, Any]) -> str:
    """提取 entry 的可核验证据文本；只用于规范化哈希，不向 Web 暴露原文。"""
    message = entry.get("message") if isinstance(entry.get("message"), dict) else {}
    content = message.get("content")
    if isinstance(content, str):
        return content
    if isinstance(content, list):
        parts = [block["text"] for block in content
                 if isinstance(block, dict) and isinstance(block.get("text"), str)]
        return "\n".join(parts)
    for key in ("summary", "text"):
        value = entry.get(key)
        if isinstance(value, str):
            return value
    return ""


def _entry_token_estimate(entry: dict[str, Any]) -> int:
    """token_estimate 为派生估计：优先 usage.totalTokens，其次文本长度//4；无内容记 0。"""
    message = entry.get("message") if isinstance(entry.get("message"), dict) else {}
    usage = message.get("usage") if isinstance(message.get("usage"), dict) else {}
    for key in ("totalTokens", "total"):
        value = usage.get(key)
        if isinstance(value, (int, float)) and value >= 0:
            return int(value)
    text = _entry_text(entry)
    return len(text) // 4


def _valid_session_header(header: dict[str, Any]) -> bool:
    """Pi session JSONL 首行必须是 session header；id 必须是非空字符串。"""
    if not isinstance(header, dict) or header.get("type") != "session":
        return False
    version = header.get("version")
    if not isinstance(version, int) or isinstance(version, bool) or version < 3:
        return False
    sid = header.get("id")
    return isinstance(sid, str) and bool(sid.strip())


def index_session_jsonl(path: str, task_ref: str,
                        prior: Optional[dict[str, Any]] = None,
                        allowed_prefix: Optional[str] = None) -> dict[str, Any]:
    """只读扫描 Pi 的 append-only JSONL，建立 entry_id → 元数据增量索引。

    支持 byte offset 游标 + id 链一致性检查；只读取 path，不写入。allowed_prefix
    用于把扫描限制在 --state-dir 等允许路径内（防止路径遍历读任意文件）。
    """
    p = Path(path).resolve()
    if allowed_prefix is not None:
        allowed = Path(allowed_prefix).resolve()
        if p != allowed and allowed not in p.parents:
            raise ValueError("session path outside allowed prefix")
    if not p.is_file():
        raise ValueError("session file not found")

    entries: dict[str, Any] = dict((prior or {}).get("entries", {}))
    boundaries: list[dict[str, Any]] = list((prior or {}).get("boundaries", []))
    errors: list[dict[str, Any]] = list((prior or {}).get("errors", []))
    start = int((prior or {}).get("offset", 0))
    header: dict[str, Any] = dict((prior or {}).get("header", {}))
    leaf_id = (prior or {}).get("leafId")
    seq = 0

    with p.open("rb") as fh:
        fh.seek(start)
        while True:
            offset = fh.tell()
            line = fh.readline()
            if not line:
                break
            seq += 1
            raw = line[:-1] if line.endswith(b"\n") else line
            if raw.endswith(b"\r"):
                raw = raw[:-1]
            if not raw.strip():
                continue
            try:
                record = json.loads(raw.decode("utf-8"))
            except (UnicodeDecodeError, json.JSONDecodeError) as exc:
                errors.append({"kind": "parse_error", "offset": offset, "error": str(exc)})
                continue
            if not isinstance(record, dict):
                errors.append({"kind": "invalid_record", "offset": offset})
                continue
            if not header:
                header = record
                if not _valid_session_header(header):
                    errors.append({"kind": "invalid_session_header", "offset": offset})
                continue
            eid = record.get("id")
            if not isinstance(eid, str) or not eid:
                errors.append({"kind": "missing_entry_id", "offset": offset})
                continue
            parent = record.get("parentId")
            if parent is not None and parent not in entries:
                errors.append({"kind": "parent_not_indexed", "entryId": eid, "parentId": parent,
                               "offset": offset})
            if eid in entries:
                errors.append({"kind": "duplicate_entry_id", "entryId": eid, "offset": offset,
                               "firstOffset": entries[eid].get("offset")})
                # 保留首次出现的记录，避免后写内容静默改写索引事实源。
                continue
            entries[eid] = {
                "id": eid,
                "parent_id": parent,
                "role": _entry_role(record),
                "token_estimate": _entry_token_estimate(record),
                "text_sha256": hashlib.sha256(_entry_text(record).encode("utf-8")).hexdigest(),
                "task_ref": task_ref,
                "type": str(record.get("type", "message")),
                "offset": offset,
            }
            leaf_id = eid
            if record.get("type") == "compaction":
                boundaries.append({
                    "entryId": eid,
                    "parentId": parent,
                    "firstKeptEntryId": record.get("firstKeptEntryId"),
                    "tokensBefore": record.get("tokensBefore"),
                    "offset": offset,
                })
            if record.get("type") == "fork" and isinstance(record.get("parentId"), str):
                errors.append({"kind": "fork_parent_observed", "entryId": eid,
                               "parentId": record["parentId"], "offset": offset})
        cursor = fh.tell()

    # 链一致性：逐 entry 检查 parent 是否存在、是否有环；只报告，不改写源数据。
    for eid, item in entries.items():
        seen = set()
        cur = eid
        while cur:
            if cur in seen:
                errors.append({"kind": "parent_cycle", "entryId": eid})
                break
            seen.add(cur)
            nxt = entries.get(cur)
            cur = nxt.get("parent_id") if nxt else None
    return {
        "path": str(p),
        "sessionId": header.get("id"),
        "header": header,
        "entries": entries,
        "boundaries": boundaries,
        "errors": errors,
        "leafId": leaf_id,
        "offset": cursor,
        "scanned": seq,
        "source": "read-only-cli-jsonl",
    }


def index_rpc_entries(entries: list[dict[str, Any]], task_ref: str,
                      prior: Optional[dict[str, Any]] = None,
                      since: Optional[str] = None) -> dict[str, Any]:
    """把 CLI RPC get_entries 响应归一化为权威 entry 索引（只读、不写 JSONL）。

    get_entries 明确包含 compaction 前历史与废弃分支，是运行期的事实来源；
    task_ref/token_estimate/text_sha256 均为 Web 派生元数据，不冒充 Pi 原生字段。
    """
    if not isinstance(entries, list):
        raise ValueError("get_entries response must contain a list")
    index: dict[str, Any] = dict((prior or {}).get("entries", {}))
    boundaries: list[dict[str, Any]] = list((prior or {}).get("boundaries", []))
    errors: list[dict[str, Any]] = list((prior or {}).get("errors", []))
    if since and since not in index:
        errors.append({"kind": "cursor_not_found", "since": since})
    for record in entries:
        if not isinstance(record, dict):
            errors.append({"kind": "invalid_entry"})
            continue
        eid = record.get("id")
        if not isinstance(eid, str) or not eid:
            errors.append({"kind": "missing_entry_id"})
            continue
        parent = record.get("parentId")
        if parent is not None and parent not in index:
            errors.append({"kind": "parent_not_indexed", "entryId": eid, "parentId": parent})
        index[eid] = {
            "id": eid,
            "parent_id": parent,
            "role": _entry_role(record),
            "token_estimate": _entry_token_estimate(record),
            "text_sha256": hashlib.sha256(_entry_text(record).encode("utf-8")).hexdigest(),
            "task_ref": task_ref,
            "type": str(record.get("type", "message")),
        }
        if record.get("type") == "compaction":
            boundaries.append({
                "entryId": eid,
                "parentId": parent,
                "firstKeptEntryId": record.get("firstKeptEntryId"),
                "tokensBefore": record.get("tokensBefore"),
            })
    cursor = (prior or {}).get("cursor")
    if entries:
        cursor = entries[-1].get("id", cursor)
    return {
        "source": "rpc:get_entries",
        "sessionId": (prior or {}).get("sessionId"),
        "entries": index,
        "boundaries": boundaries,
        "errors": errors,
        "leafId": (prior or {}).get("leafId", cursor),
        "cursor": cursor,
        "since": since,
        "count": len(entries),
    }


class RpcResponseCorrelation:
    """每个 Task 一份 pending response map：请求发出前注册，响应到达后按 id 消费。

    官方 RPC 用 id 关联命令响应；现有 _handle_record 只认 prompt，
    其它命令需要这条关联层才能安全调用 get_entries/get_state/fork 等只读命令。
    """

    def __init__(self, task: Any, lock: Optional[threading.Lock] = None) -> None:
        self.task = task
        self.lock = lock or threading.Lock()
        self.pending: dict[str, dict[str, Any]] = {}
        self.completed: dict[str, dict[str, Any]] = {}

    def register(self, cmd_type: str, command: dict[str, Any],
                 req_id: Optional[str] = None) -> dict[str, Any]:
        with self.lock:
            seq = getattr(self.task, "seq", 0) + 1
            self.task.seq = seq
            rid = req_id or f"{getattr(self.task, 'id', 'task')}:{seq}"
            rec = {"id": rid, "type": cmd_type, "status": "pending",
                   "sentAt": time.time(), "command": command}
            self.pending[rid] = rec
            return dict(rec)

    def resolve(self, record: dict[str, Any]) -> Optional[dict[str, Any]]:
        rid = record.get("id")
        if not rid:
            return None
        with self.lock:
            rec = self.pending.pop(str(rid), None)
            if rec is None:
                return None
            rec["status"] = "ok" if record.get("success", False) else "error"
            rec["resolvedAt"] = time.time()
            rec["response"] = record
            if rec["status"] == "error":
                rec["error"] = record.get("error", "rpc command failed")
            self.completed[rid] = dict(rec)
            return dict(rec)

    def expire_all(self) -> list[dict[str, Any]]:
        with self.lock:
            stale = list(self.pending.values())
            for rec in stale:
                rec["status"] = "timeout"
                rec["resolvedAt"] = time.time()
            self.pending.clear()
            return [dict(rec) for rec in stale]


def canonical_content_prefix_hash(entries: dict[str, Any], target_id: str) -> str:
    """内容前缀哈希：只含 role/type/text_sha256，不含 id/parentId。

    用于分叉前后同一对话内容的一致性比对；id 变化不应影响内容一致性结论。
    """
    chain: list[dict[str, Any]] = []
    seen: set[str] = set()
    cur: Optional[str] = target_id
    while cur:
        if cur in seen:
            raise ValueError("parent cycle in entry chain")
        seen.add(cur)
        item = entries.get(cur)
        if item is None:
            raise ValueError(f"entry not found: {cur}")
        chain.append(item)
        cur = item.get("parent_id")
    chain.reverse()
    canonical = [{"role": item.get("role"), "type": item.get("type", ""),
                  "textSha256": item.get("text_sha256", "")} for item in chain]
    payload = json.dumps(canonical, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def canonical_prefix_hash(entries: dict[str, Any], target_id: str) -> str:
    """从 root 到 target（含 target）的规范化前缀哈希，用于分叉前后证据比对。"""
    chain: list[dict[str, Any]] = []
    seen: set[str] = set()
    cur: Optional[str] = target_id
    while cur:
        if cur in seen:
            raise ValueError("parent cycle in entry chain")
        seen.add(cur)
        item = entries.get(cur)
        if item is None:
            raise ValueError(f"entry not found: {cur}")
        chain.append(item)
        cur = item.get("parent_id")
    chain.reverse()
    canonical = [{"id": item.get("id"), "parentId": item.get("parent_id"),
                  "role": item.get("role"), "textSha256": item.get("text_sha256", ""),
                  "type": item.get("type", "")} for item in chain]
    payload = json.dumps(canonical, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def classify_trigger(signals: dict[str, Any]) -> dict[str, Any]:
    """三类真实触发依据；无信号返回 unknown，token 只看 contextUsage.tokens。"""
    if bool(signals.get("user_manual")):
        return {"triggerType": "user_manual",
                "basis": {"reason": str(signals.get("reason", "用户显式触发")),
                          "attention_limit": int(signals.get("attention_limit", ATTENTION_LIMIT_DEFAULT)),
                          "source": str(signals.get("source", "web"))}}
    limit = int(signals.get("attention_limit", ATTENTION_LIMIT_DEFAULT))
    if signals.get("context_window") is None or signals.get("context_window", 100_000) <= 100_000:
        limit = min(limit, ATTENTION_LIMIT_DEFAULT)
    tokens = signals.get("context_tokens")
    if isinstance(tokens, (int, float)) and tokens >= limit:
        return {"triggerType": "token_length",
                "basis": {"context_tokens": int(tokens), "attention_limit": limit,
                          "context_window": signals.get("context_window"),
                          "source": str(signals.get("source", "get_session_stats.contextUsage.tokens"))}}
    threshold = signals.get("threshold_turn")
    turn = signals.get("turn")
    if (isinstance(threshold, (int, float)) and isinstance(turn, (int, float))
            and turn >= threshold):
        return {"triggerType": "task_progress",
                "basis": {"turn": int(turn), "threshold_turn": int(threshold),
                          "tool_calls": signals.get("tool_calls"),
                          "source": str(signals.get("source", "scheduler.progress"))}}
    return {"triggerType": "unknown",
            "basis": {"reason": "context_usage_unavailable" if tokens is None else "below_threshold",
                      "context_tokens": tokens, "attention_limit": limit,
                      "context_window": signals.get("context_window"),
                      "status": "deferred"}}


def build_handoff_document(snapshot: dict[str, Any], constraints: list[str], decision: str,
                           progress: str, key_decisions: list[str], critical_context: list[str],
                           next_steps: list[str], spawn_mapping: Optional[list[dict[str, Any]]] = None) -> str:
    """handoff 与 compaction 分离：新会话 + 结构化六字段文档 + spawn 映射。"""
    def section(name: str, value: Any) -> str:
        if isinstance(value, (list, tuple)):
            body = "\n".join(f"- {item}" for item in value) if value else "- (未提供)"
        else:
            body = str(value or "(未提供)")
        return f"{name}:\n{body}"

    spawn_text = ("Spawn Mapping: N/A（未使用 pi-spawn 子代理隔离）" if not spawn_mapping
                  else "Spawn Mapping:\n" + json.dumps(spawn_mapping, ensure_ascii=False, indent=2))
    parts = [
        section("Goal", snapshot.get("prompt", "")),
        section("Progress", progress),
        section("Key Decisions", key_decisions),
        section("Critical Context", critical_context),
        section("Next Steps", next_steps),
        section("Constraint List", constraints),
        spawn_text,
        f"Handoff Decision: {decision}",
        f"Task ID: {snapshot.get('task_id', '')}",
    ]
    return "\n\n".join(parts)


def check_constraint_survival(constraints: list[str], context: str, location: str,
                              decision: str, task_id: str, ts: float,
                              rpc_ok: bool = True) -> dict[str, Any]:
    """逐条文本可检索性检查；区分 survived / check_failed / dropped 三态。

    这里只能证明约束原文在 handoff/新上下文中可检索，不声称模型语义记忆。
    RPC 失败、超时、目标 session/leaf 不确定时 rpc_ok=False，判 check_failed，
    绝不当作 dropped 或 survived。
    """
    dropped: list[dict[str, Any]] = []
    check_failed: list[dict[str, Any]] = []
    survived: list[dict[str, Any]] = []
    checks: list[dict[str, Any]] = []
    for text in constraints:
        if not rpc_ok:
            item = {"kind": "constraint_check_failed", "constraint": text,
                    "location": location, "decision": decision, "taskId": task_id, "ts": ts}
            check_failed.append(item)
            checks.append({"constraint": text, "status": "check_failed"})
            continue
        found = bool(text) and text in context
        checks.append({"constraint": text, "status": "survived" if found else "dropped"})
        if found:
            survived.append({"kind": "constraint_survived", "constraint": text,
                             "location": location, "taskId": task_id, "ts": ts})
        else:
            dropped.append({"kind": "constraint_dropped", "constraint": text,
                            "location": location, "decision": decision,
                            "taskId": task_id, "ts": ts})
    total = len(constraints)
    return {"total": total, "survived": len(survived), "dropped": dropped,
            "checkFailed": check_failed, "survivedEvents": survived,
            "checks": checks,
            "survivalRate": (len(survived) / total) if total else None,
            "location": location, "decision": decision, "taskId": task_id, "ts": ts,
            "rpcOk": bool(rpc_ok), "method": "literal-retrievability"}


def bridge_evidence_summary(events: list[dict[str, Any]]) -> dict[str, Any]:
    """模块 E 证据清单：只把真实成功或有充分理由的 N/A 计为通过。

    error/blocked/timeout/deferred 是“已采集到失败/未决证据”，不是功能通过；
    同 kind 的空 payload、缺 outcome、缺 N/A 适用性与原因一律不得冒充通过。
    """
    dropped = [event for event in events if isinstance(event, dict) and event.get("kind") == "constraint_dropped"]

    def is_na(payload: dict[str, Any]) -> bool:
        """合法 N/A：明确不适用、给出原因，且不是 failures 字段被误用。"""
        if payload.get("status") not in ("N/A", "not_applicable"):
            return False
        if payload.get("applicable") is not False:
            return False
        reason = payload.get("reason")
        return isinstance(reason, str) and bool(reason.strip())

    def event_ok(event: Any, kind: str) -> bool:
        if not isinstance(event, dict) or event.get("kind") != kind:
            return False
        # 顶层 outcome 必须存在且为 ok；payload 里也不能藏失败语义。
        if event.get("status") != "ok":
            return False
        payload = event.get("payload")
        if not isinstance(payload, dict) or not payload:
            return False
        payload_status = str(payload.get("status") or event.get("status") or "ok")
        if payload_status in ("error", "blocked", "timeout", "deferred", "failed", "pending", "unknown"):
            return False
        if is_na(payload):
            # N/A 只能出现在明确可不适用的检查项；entry/prefix/trigger 必须有真实结果。
            return kind in ("constraint_survival", "spawn_mapping")
        if kind == "entry_index_consistency":
            # 真实采集事件形态：count>0、cursor/leafId、ok=true；matched 仅用于旧夹具。
            return ((payload.get("ok") is True and isinstance(payload.get("count"), int)
                     and payload["count"] > 0 and bool(payload.get("cursor")))
                    or (payload.get("matched") is True and not payload.get("decodeError")))
        if kind == "fork_prefix_check":
            return (payload.get("ok") is True and payload.get("literalParentIdRequirement") != "not_met"
                    and not payload.get("status") == "blocked") or (
                        payload.get("matched") is True and bool(payload.get("beforeCompaction")))
        if kind == "trigger_classified":
            # deferred/unknown 表示采集成功但分类未决，不能判功能通过。
            trigger = payload.get("triggerType")
            return trigger not in (None, "", "unknown", "deferred", "pending")
        if kind == "constraint_survival":
            return (isinstance(payload.get("total"), int)
                    and isinstance(payload.get("survivalRate"), (int, float)))
        if kind == "spawn_mapping":
            return isinstance(payload.get("used"), bool)
        return False

    def identity(event: dict[str, Any]) -> tuple[str, str]:
        """D3：只有 action 与 reqId 同时明确时，事件才可归入同一请求链。"""
        action = event.get("action")
        req_id = event.get("reqId", event.get("req_id"))
        if not isinstance(action, str) or not action.strip():
            return ("", "")
        if not isinstance(req_id, str) or not req_id.strip():
            return ("", "")
        return (action, req_id)

    def conflict_detail(kind: str, event: dict[str, Any], reason: str) -> dict[str, Any]:
        action, req_id = identity(event)
        return {"check": CHECK_LABELS.get(kind, kind), "kind": kind,
                "status": event.get("status"), "action": action, "reqId": req_id,
                "reason": reason}

    # 检查项 kind → checklist 字段；只聚合这五类功能检查，不把 dropped 事件当检查成功。
    CHECK_LABELS = {
        "entry_index_consistency": "session_entry_consistency_log",
        "fork_prefix_check": "compaction_prefix_check",
        "constraint_survival": "constraint_survival_report",
        "trigger_classified": "trigger_classification_log",
        "spawn_mapping": "spawn_mapping_or_na",
    }
    BAD_STATUSES = ("error", "blocked", "timeout", "deferred", "failed", "pending",
                    "unknown")
    # D3 收严：顶层 ok 之外一律不接受；payload 内也不能藏失败状态。
    PAYLOAD_BAD_STATUSES = BAD_STATUSES
    VALID_KINDS = tuple(CHECK_LABELS)
    conflicts: list[dict[str, Any]] = []
    kind_states: dict[str, str] = {}

    def event_status(event: dict[str, Any]) -> tuple[str, str]:
        """返回 (状态, 来源)；payload 与顶层不一致时按不一致处理。"""
        top = event.get("status")
        payload = event.get("payload")
        payload_status = (payload.get("status") if isinstance(payload, dict) else None)
        if top == "ok" and payload_status is None:
            return "ok", "top"
        if top == "ok" and payload_status == "ok":
            return "ok", "payload"
        if top in BAD_STATUSES or payload_status in PAYLOAD_BAD_STATUSES:
            if top in BAD_STATUSES and payload_status in PAYLOAD_BAD_STATUSES and top != payload_status:
                return "inconsistent", "top/payload"
            return (top if top in BAD_STATUSES else str(payload_status)), "top/payload"
        if is_na(payload):
            return "na", "payload"
        # 未知顶层状态、未知 payload 状态、缺状态或状态类型异常一律 fail-closed。
        return "invalid", "top/payload"

    # D3：按 kind 与完整请求身份聚合。先解析每个请求链的终态，再判断不同链之间是否冲突；
    # 不用 any() 让成功吞掉失败，也不让同一重试链的历史失败一票否决最终成功。
    for kind in VALID_KINDS:
        relevant = [event for event in events
                    if isinstance(event, dict) and event.get("kind") == kind]
        chains: dict[tuple[str, str], dict[str, Any]] = {}
        anonymous: list[dict[str, Any]] = []
        status_conflicts: list[dict[str, Any]] = []
        for event in relevant:
            key = identity(event)
            # 先判完整成功（含合法 N/A），其余事件按状态归类，未知/不一致不静默丢弃。
            if event_ok(event, kind):
                classification = "success"
            else:
                classification, _ = event_status(event)
            if key == ("", ""):
                anonymous.append({"event": event, "class": classification})
                continue
            chain = chains.setdefault(key, {"terminal": None, "problems": []})
            if classification == "success":
                chain["terminal"] = "success"
            elif classification == "na":
                # 合法 N/A 只能单独成立，不能让同身份后续失败被历史 N/A 覆盖。
                if chain["terminal"] is None:
                    chain["terminal"] = "na"
            else:
                # 未知、不一致、顶层 ok 但 payload 坏状态、实质条件未满足均不静默通过。
                chain["terminal"] = "failure"
                chain["problems"].append((event, classification))

        successes = [chain for chain in chains.values() if chain["terminal"] == "success"]
        failures = [chain for chain in chains.values()
                    if chain["terminal"] in ("failure", "unresolved", "na")]
        unresolved: list[tuple[dict[str, Any], str]] = []
        for chain in failures:
            unresolved.extend(chain["problems"])
        unresolved.extend((item["event"], item["class"]) for item in anonymous
                          if item["class"] not in ("success", "na"))

        failure_statuses = {cls for _, cls in unresolved}
        if len(failure_statuses) > 1:
            status_conflicts.extend(event for event, _ in unresolved)

        anonymous_ok = [item["event"] for item in anonymous if item["class"] == "success"]
        bad_events = [event for event, _ in unresolved]
        if anonymous_ok and unresolved:
            state = "conflict"
            for event in bad_events:
                conflicts.append(conflict_detail(
                    kind, event, "缺身份的成功与失败无法归并为同一重试链"))
        elif successes and unresolved:
            state = "conflict"
            for event in bad_events:
                conflicts.append(conflict_detail(
                    kind, event, "不同请求身份的成功与失败并存"))
        elif unresolved:
            state = "conflict" if status_conflicts else "failed"
            for event in bad_events:
                reason = ("多个失败状态并存，不能互相覆盖" if event in status_conflicts
                          else "未解决的检查失败")
                conflicts.append(conflict_detail(kind, event, reason))
        elif successes or anonymous_ok:
            state = "ok"
        else:
            state = "missing"
        kind_states[kind] = state

    failed_checks = [state for state in kind_states.values()
                     if state in ("conflict", "failed", "missing")]
    if "conflict" in failed_checks:
        outcome = "conflict"
    elif failed_checks:
        outcome = "failed"
    else:
        outcome = "ok"

    checklist = {
        "session_entry_consistency_log": kind_states["entry_index_consistency"] == "ok",
        "compaction_prefix_check": kind_states["fork_prefix_check"] == "ok",
        "constraint_survival_report": kind_states["constraint_survival"] == "ok",
        "constraint_dropped_visible": (kind_states["constraint_survival"] == "ok"
                                       or bool(dropped)),
        "trigger_classification_log": kind_states["trigger_classified"] == "ok",
        "spawn_mapping_or_na": kind_states["spawn_mapping"] == "ok",
    }
    all_met = all(checklist.values()) and outcome == "ok"
    transport_failures = [event for event in events
                          if (event.get("status") in ("persist_failed", "no_store")
                              or event.get("kind") == "sse_overflow")]
    for event in events:
        payload = event.get("payload")
        if isinstance(payload, dict) and event.get("status") == "ok" and payload.get("status") in (
                "persist_failed", "no_store", "sse_overflow"):
            transport_failures.append(event)
    complete = bool(events) and len(events) >= len(VALID_KINDS) and not transport_failures
    return {"checklist": checklist, "allMet": all_met, "outcome": outcome,
            "complete": complete, "transportFailureCount": len(transport_failures),
            "conflicts": conflicts, "constraint_dropped_count": len(dropped),
            "events": events}


def _valid_session_id(tid: str) -> bool:
    """会话 id 校验：同时用于路由参数与磁盘路径拼接，拒绝一切路径技巧字符。"""
    import re as _re
    return bool(tid) and len(tid) <= 64 and _re.match(SESSION_ID_RE, tid) is not None


def _bucket(seconds: float) -> str:
    """任务耗时 → 直方图桶。"""
    if seconds < 1:
        return "<1s"
    if seconds < 5:
        return "1-5s"
    if seconds < 30:
        return "5-30s"
    if seconds < 120:
        return "30-120s"
    if seconds < 600:
        return "2-10m"
    return ">10m"


def _throughput_history(done_ts: deque, now: float, buckets: int = 30) -> list[dict]:
    """近 N 分钟的每分钟完成数（未满从 0 补齐），供前端 sparkline。"""
    minute = int(now // 60)
    counts: dict[int, int] = {}
    for t in done_ts:
        m0 = int(t // 60)
        if m0 > minute - buckets:
            counts[m0] = counts.get(m0, 0) + 1
    start = minute - buckets + 1
    return [{"min": start + i, "count": counts.get(start + i, 0)} for i in range(buckets)]


# ---------------------------------------------------------------- 会话索引（SQLite）

SESSIONS_SCHEMA = """
CREATE TABLE IF NOT EXISTS sessions (
    id               TEXT PRIMARY KEY,
    name             TEXT NOT NULL DEFAULT '',
    prompt           TEXT NOT NULL DEFAULT '',
    cwd              TEXT NOT NULL DEFAULT '',
    status           TEXT NOT NULL DEFAULT 'queued',
    end_reason       TEXT NOT NULL DEFAULT '',
    error            TEXT NOT NULL DEFAULT '',
    exit_code        INTEGER,
    created_at       REAL NOT NULL DEFAULT 0,
    started_at       REAL,
    ended_at         REAL,
    last_activity_at REAL,
    tokens_input     INTEGER NOT NULL DEFAULT 0,
    tokens_output    INTEGER NOT NULL DEFAULT 0,
    tokens_total     INTEGER NOT NULL DEFAULT 0,
    tool_calls       INTEGER NOT NULL DEFAULT 0,
    turn_count       INTEGER NOT NULL DEFAULT 0,
    span_count       INTEGER NOT NULL DEFAULT 0,
    archived         INTEGER NOT NULL DEFAULT 0,
    pinned           INTEGER NOT NULL DEFAULT 0,
    session_dir      TEXT NOT NULL DEFAULT '',
    work_mode        TEXT NOT NULL DEFAULT 'daily',
    authorization    TEXT NOT NULL DEFAULT 'read_only_audit',
    verification     TEXT NOT NULL DEFAULT 'pending',
    evidence         TEXT NOT NULL DEFAULT '',
    authorization_note TEXT NOT NULL DEFAULT '',
    effective_prompt TEXT NOT NULL DEFAULT '',
    session_file      TEXT NOT NULL DEFAULT '',
    session_id        TEXT NOT NULL DEFAULT '',
    parent_task_id    TEXT NOT NULL DEFAULT '',
    resume_of         TEXT NOT NULL DEFAULT '',
    resume_session_sha256 TEXT NOT NULL DEFAULT '',
    resume_of_session_dir TEXT NOT NULL DEFAULT '',
    task_type        TEXT NOT NULL DEFAULT 'code',
    pi_provider      TEXT NOT NULL DEFAULT '',
    pi_model         TEXT NOT NULL DEFAULT '',
    pi_thinking      TEXT NOT NULL DEFAULT '',
    interaction_mode TEXT NOT NULL DEFAULT 'chat',
    fork_entry_id    TEXT NOT NULL DEFAULT '',
    fork_parent_task_id TEXT NOT NULL DEFAULT '',
    fork_prefix_hash TEXT NOT NULL DEFAULT ''
);
CREATE INDEX IF NOT EXISTS idx_sessions_created ON sessions(created_at DESC);
CREATE INDEX IF NOT EXISTS idx_sessions_state ON sessions(archived, status);
CREATE TABLE IF NOT EXISTS snapshots (
    session_id  TEXT PRIMARY KEY,
    captured_at REAL NOT NULL,
    encoding    TEXT NOT NULL DEFAULT 'zlib+json',
    sha256      TEXT NOT NULL,
    data        BLOB NOT NULL
);
-- 门禁证据：append-only，先落库再广播；日志与快照截断不能吞掉 constraint_dropped。
CREATE TABLE IF NOT EXISTS bridge_events (
    seq         INTEGER PRIMARY KEY AUTOINCREMENT,
    task_id     TEXT NOT NULL,
    session_id  TEXT NOT NULL DEFAULT '',
    kind        TEXT NOT NULL,
    action      TEXT NOT NULL DEFAULT '',
    req_id      TEXT NOT NULL DEFAULT '',
    status      TEXT NOT NULL DEFAULT 'pending',
    payload     TEXT NOT NULL DEFAULT '{}',
    created_at  REAL NOT NULL,
    updated_at  REAL
);
CREATE INDEX IF NOT EXISTS idx_bridge_events_task ON bridge_events(task_id, seq);
CREATE INDEX IF NOT EXISTS idx_bridge_events_kind ON bridge_events(kind, seq);
CREATE TABLE IF NOT EXISTS bridge_entries (
    task_id    TEXT NOT NULL,
    entry_id   TEXT NOT NULL,
    session_id TEXT NOT NULL DEFAULT '',
    parent_id  TEXT,
    role       TEXT NOT NULL DEFAULT '',
    token_estimate INTEGER NOT NULL DEFAULT 0,
    text_sha256 TEXT NOT NULL DEFAULT '',
    source     TEXT NOT NULL,
    task_ref   TEXT NOT NULL DEFAULT '',
    updated_at REAL NOT NULL,
    PRIMARY KEY (task_id, entry_id)
);
CREATE INDEX IF NOT EXISTS idx_bridge_entries_parent ON bridge_entries(task_id, parent_id);
-- 全量动作日志：append-only；内存展示日志与快照可截断，但审计回放必须完整。
CREATE TABLE IF NOT EXISTS task_log (
    seq         INTEGER PRIMARY KEY AUTOINCREMENT,
    task_id     TEXT NOT NULL,
    record      TEXT NOT NULL,
    created_at  REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_task_log_task ON task_log(task_id, seq);
-- 跨进程续接幂等：claim_key 唯一，先占后建，失败可释放。
CREATE TABLE IF NOT EXISTS resume_claims (
    claim_key      TEXT PRIMARY KEY,
    child_task_id  TEXT NOT NULL DEFAULT '',
    principal_hash TEXT NOT NULL DEFAULT '',
    parent_task_id TEXT NOT NULL DEFAULT '',
    message_hash   TEXT NOT NULL DEFAULT '',
    session_digest TEXT NOT NULL DEFAULT '',
    created_at     REAL NOT NULL,
    enqueued_at    REAL
);
CREATE INDEX IF NOT EXISTS idx_resume_claims_parent ON resume_claims(parent_task_id, created_at);
-- Cluster control plane: task leases, worker heartbeats and append-only replay events.
CREATE TABLE IF NOT EXISTS cluster_workers (
    worker_id       TEXT PRIMARY KEY,
    mode            TEXT NOT NULL DEFAULT 'worker',
    capabilities    TEXT NOT NULL DEFAULT '{}',
    status          TEXT NOT NULL DEFAULT 'online',
    last_seen_at    REAL NOT NULL,
    lease_until     REAL,
    updated_at      REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS task_leases (
    task_id         TEXT PRIMARY KEY,
    worker_id       TEXT NOT NULL,
    attempt         INTEGER NOT NULL DEFAULT 1,
    fencing_token   TEXT NOT NULL,
    lease_until     REAL NOT NULL,
    claimed_at      REAL NOT NULL,
    updated_at      REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_task_leases_expiry ON task_leases(lease_until);
CREATE TABLE IF NOT EXISTS cluster_events (
    seq             INTEGER PRIMARY KEY AUTOINCREMENT,
    task_id         TEXT NOT NULL DEFAULT '',
    event_type      TEXT NOT NULL,
    worker_id       TEXT NOT NULL DEFAULT '',
    attempt         INTEGER NOT NULL DEFAULT 0,
    fencing_token   TEXT NOT NULL DEFAULT '',
    payload         TEXT NOT NULL DEFAULT '{}',
    created_at      REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_cluster_events_task ON cluster_events(task_id, seq);
"""

# 允许通过 set() 单独更新的列（其它列只由 insert/update 整行写）
SET_FIELDS = frozenset({
    "name", "status", "end_reason", "error", "exit_code", "started_at", "ended_at",
    "last_activity_at", "tokens_input", "tokens_output", "tokens_total", "tool_calls",
    "turn_count", "span_count", "archived", "pinned", "session_dir",
    "work_mode", "authorization", "verification", "evidence", "authorization_note", "effective_prompt",
    "session_file", "session_id", "parent_task_id", "resume_of", "resume_session_sha256",
    "resume_of_session_dir", "task_type", "pi_provider", "pi_model", "pi_thinking",
    "interaction_mode", "fork_entry_id", "fork_parent_task_id", "fork_prefix_hash",
})

SCHEMA_COLUMNS: dict[str, str] = {
    "name": "TEXT NOT NULL DEFAULT ''",
    "prompt": "TEXT NOT NULL DEFAULT ''",
    "cwd": "TEXT NOT NULL DEFAULT ''",
    "status": "TEXT NOT NULL DEFAULT 'queued'",
    "end_reason": "TEXT NOT NULL DEFAULT ''",
    "error": "TEXT NOT NULL DEFAULT ''",
    "exit_code": "INTEGER",
    "created_at": "REAL NOT NULL DEFAULT 0",
    "started_at": "REAL",
    "ended_at": "REAL",
    "last_activity_at": "REAL",
    "tokens_input": "INTEGER NOT NULL DEFAULT 0",
    "tokens_output": "INTEGER NOT NULL DEFAULT 0",
    "tokens_total": "INTEGER NOT NULL DEFAULT 0",
    "tool_calls": "INTEGER NOT NULL DEFAULT 0",
    "turn_count": "INTEGER NOT NULL DEFAULT 0",
    "span_count": "INTEGER NOT NULL DEFAULT 0",
    "archived": "INTEGER NOT NULL DEFAULT 0",
    "pinned": "INTEGER NOT NULL DEFAULT 0",
    "session_dir": "TEXT NOT NULL DEFAULT ''",
    "work_mode": "TEXT NOT NULL DEFAULT 'daily'",
    "authorization": "TEXT NOT NULL DEFAULT 'read_only_audit'",
    "verification": "TEXT NOT NULL DEFAULT 'pending'",
    "evidence": "TEXT NOT NULL DEFAULT ''",
    "authorization_note": "TEXT NOT NULL DEFAULT ''",
    "effective_prompt": "TEXT NOT NULL DEFAULT ''",
    "session_file": "TEXT NOT NULL DEFAULT ''",
    "session_id": "TEXT NOT NULL DEFAULT ''",
    "parent_task_id": "TEXT NOT NULL DEFAULT ''",
    "resume_of": "TEXT NOT NULL DEFAULT ''",
    "resume_session_sha256": "TEXT NOT NULL DEFAULT ''",
    "resume_of_session_dir": "TEXT NOT NULL DEFAULT ''",
    "task_type": "TEXT NOT NULL DEFAULT 'code'",
    "pi_provider": "TEXT NOT NULL DEFAULT ''",
    "pi_model": "TEXT NOT NULL DEFAULT ''",
    "pi_thinking": "TEXT NOT NULL DEFAULT ''",
    "interaction_mode": "TEXT NOT NULL DEFAULT 'chat'",
    "fork_entry_id": "TEXT NOT NULL DEFAULT ''",
    "fork_parent_task_id": "TEXT NOT NULL DEFAULT ''",
    "fork_prefix_hash": "TEXT NOT NULL DEFAULT ''",
}
POLICY_COLUMNS = SCHEMA_COLUMNS


class SessionStore:
    """会话索引与快照（`<state-dir>/state.db`）。

    模型照 NousResearch/hermes-agent（MIT）的 state.db：一张 sessions 表持有会话元数据
    （cwd 绑定、archived/pinned 布尔位、end_reason、token 计数），归档只是翻标志位，
    不移动磁盘会话目录。快照（spans + 日志尾部）另存一张表，zlib 压缩并用 SHA-256 校验
    （对应其导出 manifest 的校验思路）。全部为 Python 标准库，状态只写 --state-dir。
    """

    def __init__(self, path: Path):
        self._lock = threading.Lock()
        self._closed = False
        self.conn = sqlite3.connect(str(path), check_same_thread=False, timeout=30.0)
        try:
            self.conn.row_factory = sqlite3.Row
            self._migrate_schema()
        except BaseException:
            self.close()
            raise

    def close(self) -> None:
        """幂等关闭连接；关闭后的读写一律 fail-fast，不允许静默降级。"""
        with self._lock:
            self._closed = True
            try:
                self.conn.close()
            except sqlite3.Error:
                pass

    def _ensure_open(self) -> None:
        if getattr(self, "_closed", False):
            raise sqlite3.ProgrammingError("store closed")

    def _migrate_schema(self) -> None:
        """并发安全地把旧 sessions 表补到当前契约；迁移失败必须 fail-fast。"""
        last_exc: Optional[sqlite3.OperationalError] = None
        for attempt in range(20):
            try:
                with self.conn:
                    self.conn.execute("PRAGMA busy_timeout=30000")
                    self.conn.execute("PRAGMA journal_mode=WAL")
                    # FULL: each committed WAL transaction is synced before success returns.
                    # NORMAL can lose recent commits after power loss/hard reset.
                    self.conn.execute("PRAGMA synchronous=FULL")
                    if int(self.conn.execute("PRAGMA synchronous").fetchone()[0]) != 2:
                        raise sqlite3.OperationalError("SQLite synchronous=FULL could not be enabled")
                    self.conn.execute("BEGIN IMMEDIATE")
                    self.conn.executescript(SESSIONS_SCHEMA)
                    existing = {str(row[1]) for row in self.conn.execute("PRAGMA table_info(sessions)")}
                    for column, definition in SCHEMA_COLUMNS.items():
                        if column in existing:
                            continue
                        try:
                            self.conn.execute(f"ALTER TABLE sessions ADD COLUMN {column} {definition}")
                        except sqlite3.OperationalError as exc:
                            # 并发进程可能已先完成同一迁移；以 PRAGMA 复核为准。
                            current = {str(row[1]) for row in self.conn.execute("PRAGMA table_info(sessions)")}
                            if column not in current:
                                raise
                    final = {str(row[1]) for row in self.conn.execute("PRAGMA table_info(sessions)")}
                    claim_cols = {str(row[1]) for row in self.conn.execute("PRAGMA table_info(resume_claims)")}
                    if "enqueued_at" not in claim_cols:
                        try:
                            self.conn.execute("ALTER TABLE resume_claims ADD COLUMN enqueued_at REAL")
                        except sqlite3.OperationalError:
                            if "enqueued_at" not in {
                                str(row[1]) for row in self.conn.execute("PRAGMA table_info(resume_claims)")
                            }:
                                raise
                    missing = set(SCHEMA_COLUMNS) - final
                    if missing:
                        raise sqlite3.OperationalError(f"sessions 表缺少必需列: {sorted(missing)}")
                return
            except sqlite3.OperationalError as exc:
                last_exc = exc
                message = str(exc).lower()
                if "locked" not in message and "busy" not in message:
                    raise
                time.sleep(min(0.25 * (attempt + 1), 2.0))
        assert last_exc is not None
        raise last_exc

    # ---- 基础 ----
    def _one(self, sql: str, params: tuple = ()) -> Optional[sqlite3.Row]:
        self._ensure_open()
        with self._lock:
            return self.conn.execute(sql, params).fetchone()

    def _all(self, sql: str, params: tuple = ()) -> list[sqlite3.Row]:
        self._ensure_open()
        with self._lock:
            return self.conn.execute(sql, params).fetchall()

    def _write(self, sql: str, params: tuple = ()) -> int:
        self._ensure_open()
        with self._lock, self.conn:
            cur = self.conn.execute(sql, params)
            return cur.rowcount

    def _sync_directory(self, path: Path) -> None:
        """Best-effort directory fsync after atomic rename on POSIX filesystems."""
        if not hasattr(os, "O_DIRECTORY"):
            return
        fd = None
        try:
            fd = os.open(str(path), os.O_RDONLY | os.O_DIRECTORY)
            os.fsync(fd)
        except OSError as exc:
            sys.stderr.write(f"[scheduler] 目录 fsync 不可用 {path}: {exc!r}\n")
        finally:
            if fd is not None:
                os.close(fd)

    def checkpoint(self) -> None:
        """Checkpoint WAL on orderly shutdown; crash recovery still uses WAL automatically."""
        self._ensure_open()
        with self._lock:
            self.conn.execute("PRAGMA wal_checkpoint(FULL)")

    @staticmethod
    def _params(task: Task) -> tuple:
        u = task.usage or {}
        ti = u.get("inputTokens", u.get("input", 0)) or 0
        to = u.get("outputTokens", u.get("output", 0)) or 0
        tt = u.get("totalTokens", u.get("total", 0)) or 0
        tool_calls = int(task.tool_calls)
        span_count = (len(task.spans) - task.span_head) if task.spans else task.snapshot_spans
        return (
            task.id, task.name or "", task.prompt or "", task.cwd or "", task.status,
            task.end_reason or "", task.error or "", task.exit_code,
            task.created_at or 0.0, task.started_at, task.finished_at,
            max(task.finished_at or 0.0, task.created_at or 0.0),
            int(ti), int(to), int(tt), tool_calls, task.turn_idx,
            span_count, int(bool(task.archived)), int(bool(task.pinned)),
            task.session_dir or "", task.work_mode or WORK_MODE_DAILY,
            task.authorization or AUTH_READ_ONLY, task.verification or VERIFY_PENDING,
            task.evidence or "", task.authorization_note or "", task.effective_prompt or "",
            task.session_file or "", task.session_id or "", task.parent_task_id or "",
            task.resume_of or "", task.resume_session_sha256 or "", task.resume_of_session_dir or "",
            task.task_type or "code", task.pi_provider or "", task.pi_model or "", task.pi_thinking or "",
            task.interaction_mode if task.interaction_mode in ("chat", "cli") else "chat",
            task.fork_entry_id or "", task.fork_parent_task_id or "", task.fork_prefix_hash or "",
        )

    # ---- 行写 ----
    def insert(self, task: Task) -> None:
        self._write(
            "INSERT OR REPLACE INTO sessions ("
            "id, name, prompt, cwd, status, end_reason, error, exit_code, created_at,"
            " started_at, ended_at, last_activity_at, tokens_input, tokens_output, tokens_total,"
            " tool_calls, turn_count, span_count, archived, pinned, session_dir,"
            " work_mode, authorization, verification, evidence, authorization_note, effective_prompt,"
            " session_file, session_id, parent_task_id, resume_of, resume_session_sha256, resume_of_session_dir,"
            " task_type, pi_provider, pi_model, pi_thinking, interaction_mode,"
            " fork_entry_id, fork_parent_task_id, fork_prefix_hash"
            ") VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            self._params(task),
        )

    def update(self, task: Task) -> None:
        """整行刷新（结束、恢复历史等场景）；行不存在时退化为插入。"""
        if self._write(
            "UPDATE sessions SET name=?, prompt=?, cwd=?, status=?, end_reason=?, error=?,"
            " exit_code=?, created_at=?, started_at=?, ended_at=?, last_activity_at=?,"
            " tokens_input=?, tokens_output=?, tokens_total=?, tool_calls=?, turn_count=?,"
            " span_count=?, archived=?, pinned=?, session_dir=?,"
            " work_mode=?, authorization=?, verification=?, evidence=?, authorization_note=?, effective_prompt=?,"
            " session_file=?, session_id=?, parent_task_id=?, resume_of=?, resume_session_sha256=?,"
            " resume_of_session_dir=?, task_type=?, pi_provider=?, pi_model=?, pi_thinking=?, interaction_mode=?,"
            " fork_entry_id=?, fork_parent_task_id=?, fork_prefix_hash=?"
            " WHERE id=?",
            self._params(task)[1:] + (task.id,),
        ) == 0:
            self.insert(task)

    def set(self, tid: str, **fields: Any) -> None:
        kv = {k: v for k, v in fields.items() if k in SET_FIELDS}
        if not kv:
            return
        cols = ", ".join(f"{k}=?" for k in kv)
        self._write(f"UPDATE sessions SET {cols} WHERE id=?", tuple(kv.values()) + (tid,))

    def touch_activity(self, tid: str) -> None:
        self._write("UPDATE sessions SET last_activity_at=? WHERE id=?", (time.time(), tid))

    # ---- cluster control-plane primitives ----
    def register_worker(self, worker_id: str, capabilities: dict[str, Any],
                        *, lease_s: float = CLUSTER_DEFAULT_LEASE_S) -> dict[str, Any]:
        now = time.time()
        until = now + max(5.0, float(lease_s))
        payload = json.dumps(capabilities or {}, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
        with self._lock, self.conn:
            self.conn.execute(
                "INSERT INTO cluster_workers(worker_id,mode,capabilities,status,last_seen_at,lease_until,updated_at) "
                "VALUES(?,?,?,?,?,?,?) ON CONFLICT(worker_id) DO UPDATE SET capabilities=excluded.capabilities,"
                "status='online',last_seen_at=excluded.last_seen_at,lease_until=excluded.lease_until,updated_at=excluded.updated_at",
                (worker_id, MODE_WORKER, payload, "online", now, until, now),
            )
        return {"workerId": worker_id, "status": "online", "leaseUntil": until,
                "heartbeatInterval": CLUSTER_HEARTBEAT_S}

    def heartbeat_worker(self, worker_id: str, *, lease_s: float = CLUSTER_DEFAULT_LEASE_S) -> dict[str, Any]:
        now = time.time()
        until = now + max(5.0, float(lease_s))
        changed = self._write(
            "UPDATE cluster_workers SET status='online',last_seen_at=?,lease_until=?,updated_at=? WHERE worker_id=?",
            (now, until, now, worker_id),
        )
        if changed != 1:
            return {"ok": False, "error": "worker_not_registered", "workerId": worker_id}
        return {"ok": True, "workerId": worker_id, "leaseUntil": until}

    def reap_cluster_workers(self, now: Optional[float] = None) -> int:
        now = float(now or time.time())
        changed = self._write(
            "UPDATE cluster_workers SET status='offline',updated_at=? WHERE status='online' AND lease_until<?",
            (now, now),
        )
        return int(changed)

    def append_cluster_event(self, event_type: str, *, task_id: str = "", worker_id: str = "",
                             attempt: int = 0, fencing_token: str = "",
                             payload: Optional[dict[str, Any]] = None) -> dict[str, Any]:
        data = json.dumps(payload or {}, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
        if len(data.encode("utf-8")) > CLUSTER_EVENT_MAX_BYTES:
            raise ValueError("cluster event payload too large")
        now = time.time()
        with self._lock, self.conn:
            cur = self.conn.execute(
                "INSERT INTO cluster_events(task_id,event_type,worker_id,attempt,fencing_token,payload,created_at) "
                "VALUES(?,?,?,?,?,?,?)",
                (task_id, event_type, worker_id, int(attempt), fencing_token, data, now),
            )
            seq = int(cur.lastrowid)
        return {"seq": seq, "taskId": task_id, "eventType": event_type,
                "workerId": worker_id, "attempt": int(attempt),
                "fencingToken": fencing_token, "payload": payload or {}, "createdAt": now}

    def cluster_events(self, *, after: int = 0, task_id: str = "", limit: int = 500) -> list[dict[str, Any]]:
        limit = max(1, min(int(limit), 2000))
        sql = "SELECT * FROM cluster_events WHERE seq>?"
        params: list[Any] = [int(after)]
        if task_id:
            sql += " AND task_id=?"
            params.append(task_id)
        sql += " ORDER BY seq ASC LIMIT ?"
        params.append(limit)
        out: list[dict[str, Any]] = []
        for row in self._all(sql, tuple(params)):
            try:
                payload = json.loads(row["payload"])
            except (TypeError, json.JSONDecodeError):
                payload = {"decodeError": True}
            out.append({"seq": row["seq"], "taskId": row["task_id"],
                        "eventType": row["event_type"], "workerId": row["worker_id"],
                        "attempt": row["attempt"], "fencingToken": row["fencing_token"],
                        "payload": payload, "createdAt": row["created_at"]})
        return out

    def reap_expired_task_leases(self, now: Optional[float] = None) -> int:
        """Requeue expired active attempts; retain their monotonically increasing identity."""
        self._ensure_open()
        now = float(time.time() if now is None else now)
        with self._lock, self.conn:
            self.conn.execute("BEGIN IMMEDIATE")
            rows = self.conn.execute(
                "SELECT l.* FROM task_leases l JOIN sessions s ON s.id=l.task_id "
                "WHERE l.lease_until<? AND s.status IN ('starting','running')", (now,)
            ).fetchall()
            for row in rows:
                self.conn.execute(
                    "UPDATE sessions SET status='queued',last_activity_at=? WHERE id=?",
                    (now, row["task_id"]),
                )
                self.conn.execute(
                    "INSERT INTO cluster_events(task_id,event_type,worker_id,attempt,fencing_token,payload,created_at) VALUES(?,?,?,?,?,?,?)",
                    (row["task_id"], "task.lease_expired", row["worker_id"], row["attempt"],
                     row["fencing_token"], "{}", now),
                )
                # Keep the last attempt so a later claim cannot reuse its number.
                self.conn.execute("UPDATE task_leases SET lease_until=0,updated_at=? WHERE task_id=?",
                                  (now, row["task_id"]))
        return len(rows)

    def claim_remote_task(self, worker_id: str, *, lease_s: float = CLUSTER_DEFAULT_LEASE_S,
                          capabilities: Optional[dict[str, Any]] = None) -> Optional[dict[str, Any]]:
        now = time.time()
        until = now + max(5.0, float(lease_s))
        caps = capabilities or {}
        cap_json = json.dumps(caps, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
        self.reap_expired_task_leases(now)
        with self._lock, self.conn:
            self.conn.execute("BEGIN IMMEDIATE")
            worker = self.conn.execute("SELECT worker_id,status FROM cluster_workers WHERE worker_id=?", (worker_id,)).fetchone()
            if worker is None:
                return None
            self.conn.execute(
                "UPDATE cluster_workers SET status='online',last_seen_at=?,lease_until=?,updated_at=? WHERE worker_id=?",
                (now, until, now, worker_id),
            )
            row = self.conn.execute(
                "SELECT s.* FROM sessions s LEFT JOIN task_leases l ON l.task_id=s.id "
                "WHERE s.status='queued' AND (l.task_id IS NULL OR l.lease_until<?) "
                "ORDER BY s.created_at ASC LIMIT 1", (now,)
            ).fetchone()
            if row is None:
                return None
            task_id = str(row["id"])
            old = self.conn.execute("SELECT attempt FROM task_leases WHERE task_id=?", (task_id,)).fetchone()
            attempt = int(old[0]) + 1 if old else 1
            token = uuid.uuid4().hex
            self.conn.execute(
                "INSERT INTO task_leases(task_id,worker_id,attempt,fencing_token,lease_until,claimed_at,updated_at) "
                "VALUES(?,?,?,?,?,?,?) ON CONFLICT(task_id) DO UPDATE SET worker_id=excluded.worker_id,"
                "attempt=excluded.attempt,fencing_token=excluded.fencing_token,lease_until=excluded.lease_until,"
                "claimed_at=excluded.claimed_at,updated_at=excluded.updated_at",
                (task_id, worker_id, attempt, token, until, now, now),
            )
            self.conn.execute("UPDATE sessions SET status='starting',started_at=COALESCE(started_at,?),last_activity_at=? WHERE id=?",
                              (now, now, task_id))
            payload = {"task": {key: row[key] for key in row.keys()}, "capabilities": caps,
                       "leaseUntil": until}
            data = json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
            self.conn.execute(
                "INSERT INTO cluster_events(task_id,event_type,worker_id,attempt,fencing_token,payload,created_at) VALUES(?,?,?,?,?,?,?)",
                (task_id, "task.claimed", worker_id, attempt, token, data, now),
            )
        return {"taskId": task_id, "attempt": attempt, "fencingToken": token,
                "leaseUntil": until, "task": dict(row)}

    def renew_task_lease(self, worker_id: str, task_id: str, attempt: int, fencing_token: str,
                         *, lease_s: float = CLUSTER_DEFAULT_LEASE_S) -> dict[str, Any]:
        now = time.time()
        until = now + max(5.0, float(lease_s))
        changed = self._write(
            "UPDATE task_leases SET lease_until=?,updated_at=? WHERE task_id=? AND worker_id=? AND attempt=? "
            "AND fencing_token=? AND lease_until>=?",
            (until, now, task_id, worker_id, int(attempt), fencing_token, now),
        )
        if changed != 1:
            return {"ok": False, "error": "stale_lease", "taskId": task_id}
        self.append_cluster_event("task.heartbeat", task_id=task_id, worker_id=worker_id,
                                  attempt=attempt, fencing_token=fencing_token,
                                  payload={"leaseUntil": until})
        return {"ok": True, "taskId": task_id, "leaseUntil": until}

    def complete_remote_task(self, worker_id: str, task_id: str, attempt: int, fencing_token: str,
                             status: str, payload: Optional[dict[str, Any]] = None,
                             error: str = "") -> dict[str, Any]:
        if status not in (DONE, FAILED, ABORTED):
            return {"ok": False, "error": "invalid_terminal_status"}
        self._ensure_open()
        event_payload = dict(payload or {})
        if error:
            event_payload["error"] = error[:2000]
        data = json.dumps(event_payload, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
        if len(data.encode("utf-8")) > CLUSTER_EVENT_MAX_BYTES:
            raise ValueError("cluster event payload too large")
        with self._lock, self.conn:
            self.conn.execute("BEGIN IMMEDIATE")
            now = time.time()
            lease = self.conn.execute(
                "SELECT * FROM task_leases WHERE task_id=? AND worker_id=? AND attempt=? AND fencing_token=?",
                (task_id, worker_id, int(attempt), fencing_token),
            ).fetchone()
            if lease is None:
                return {"ok": False, "error": "stale_lease", "taskId": task_id}
            existing = self.conn.execute("SELECT status,end_reason FROM sessions WHERE id=?", (task_id,)).fetchone()
            if existing is None:
                return {"ok": False, "error": "task_not_active", "taskId": task_id}
            if existing["status"] in (DONE, FAILED, ABORTED):
                saved = self.conn.execute(
                    "SELECT payload FROM cluster_events WHERE task_id=? AND worker_id=? AND attempt=? "
                    "AND fencing_token=? AND event_type='task.completed' ORDER BY seq DESC LIMIT 1",
                    (task_id, worker_id, int(attempt), fencing_token),
                ).fetchone()
                if (existing["status"] == status and existing["end_reason"] == "remote_worker"
                        and saved is not None and saved["payload"] == data):
                    return {"ok": True, "taskId": task_id, "status": status, "idempotent": True}
                return {"ok": False, "error": "completion_conflict", "taskId": task_id}
            if lease["lease_until"] <= now:
                return {"ok": False, "error": "stale_lease", "taskId": task_id}
            self.conn.execute(
                "UPDATE sessions SET status=?,end_reason=?,error=?,ended_at=?,last_activity_at=? WHERE id=?",
                (status, "remote_worker", error[:2000], now, now, task_id),
            )
            self.conn.execute(
                "INSERT INTO cluster_events(task_id,event_type,worker_id,attempt,fencing_token,payload,created_at) VALUES(?,?,?,?,?,?,?)",
                (task_id, "task.completed", worker_id, int(attempt), fencing_token, data, now),
            )
            # Keep identity for duplicate completion acknowledgement, but never renew a terminal attempt.
            self.conn.execute("UPDATE task_leases SET lease_until=0,updated_at=? WHERE task_id=?",
                              (now, task_id))
        return {"ok": True, "taskId": task_id, "status": status}

    # ---- 行读 ----
    def rows(self, limit: int = HISTORY_MAX) -> list[sqlite3.Row]:
        return self._all("SELECT * FROM sessions ORDER BY created_at DESC LIMIT ?", (int(limit),))

    def row(self, tid: str) -> Optional[sqlite3.Row]:
        return self._one("SELECT * FROM sessions WHERE id=?", (tid,))

    def recent_cwds(self, limit: int = 20) -> list[str]:
        rows = self._all(
            "SELECT cwd, MAX(created_at) AS last FROM sessions WHERE cwd<>''"
            " GROUP BY cwd ORDER BY last DESC LIMIT ?", (int(limit),))
        return [r["cwd"] for r in rows]

    # ---- 快照 ----
    def write_snapshot(self, tid: str, payload: dict[str, Any]) -> str:
        raw = json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        digest = hashlib.sha256(raw).hexdigest()
        self._write(
            "INSERT OR REPLACE INTO snapshots (session_id, captured_at, encoding, sha256, data)"
            " VALUES (?,?,?,?,?)",
            (tid, time.time(), "zlib+json", digest, zlib.compress(raw, 6)),
        )
        return digest

    def commit_finished(self, task: Task, snapshot: dict[str, Any]) -> str:
        """Atomically commit terminal session metadata and its recovery snapshot."""
        raw = json.dumps(snapshot, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        digest = hashlib.sha256(raw).hexdigest()
        compressed = zlib.compress(raw, 6)
        with self._lock, self.conn:
            values = self._params(task)
            columns = (
                "id,name,prompt,cwd,status,end_reason,error,exit_code,created_at,started_at,ended_at,last_activity_at,"
                "tokens_input,tokens_output,tokens_total,tool_calls,turn_count,span_count,archived,pinned,session_dir,"
                "work_mode,authorization,verification,evidence,authorization_note,effective_prompt,session_file,session_id,"
                "parent_task_id,resume_of,resume_session_sha256,resume_of_session_dir,task_type,pi_provider,pi_model,pi_thinking,interaction_mode,"
                "fork_entry_id,fork_parent_task_id,fork_prefix_hash"
            )
            placeholders = ",".join("?" for _ in values)
            self.conn.execute(f"INSERT OR REPLACE INTO sessions ({columns}) VALUES ({placeholders})", values)
            self.conn.execute(
                "INSERT OR REPLACE INTO snapshots (session_id,captured_at,encoding,sha256,data) VALUES (?,?,?,?,?)",
                (task.id, time.time(), "zlib+json", digest, compressed),
            )
        return digest

    def snapshot(self, tid: str) -> Optional[dict[str, Any]]:
        row = self._one("SELECT encoding, sha256, data FROM snapshots WHERE session_id=?", (tid,))
        if row is None:
            return None
        raw = bytes(row["data"])
        if str(row["encoding"]).startswith("zlib"):
            try:
                raw = zlib.decompress(raw)
            except zlib.error:
                return None
        if hashlib.sha256(raw).hexdigest() != row["sha256"]:
            sys.stderr.write(f"[scheduler] 会话快照 SHA-256 校验失败: {tid}\n")
            return None
        try:
            obj = json.loads(raw.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError):
            return None
        return obj if isinstance(obj, dict) else None

    # ---- 全量任务日志（append-only；SSE 和内存窗口都不是事实源）----
    def append_task_log(self, task_id: str, record: dict[str, Any]) -> dict[str, Any]:
        raw = json.dumps(record, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
        now = float(record.get("ts") or time.time())
        with self._lock, self.conn:
            cur = self.conn.execute(
                "INSERT INTO task_log (task_id, record, created_at) VALUES (?,?,?)",
                (task_id, raw, now),
            )
            seq = int(cur.lastrowid)
        out = dict(record)
        out["seq"] = seq
        return out

    def task_log_count(self, task_id: str) -> int:
        row = self._one("SELECT COUNT(*) AS n FROM task_log WHERE task_id=?", (task_id,))
        return int(row["n"] if row else 0)

    def task_log_rows(self, task_id: str, after: int = 0,
                      limit: int = 5000) -> list[dict[str, Any]]:
        rows = self._all(
            "SELECT seq, record FROM task_log WHERE task_id=? AND seq>? ORDER BY seq ASC LIMIT ?",
            (task_id, int(after), max(1, min(int(limit), 20000))),
        )
        out: list[dict[str, Any]] = []
        for row in rows:
            try:
                record = json.loads(row["record"])
            except (TypeError, json.JSONDecodeError):
                record = {"kind": "error", "text": "[日志] 记录解码失败"}
            if isinstance(record, dict):
                record["seq"] = int(row["seq"])
                out.append(record)
        return out

    # ---- pi-cli-web-bridge 证据与索引（append-only，先落库再广播）----
    def append_bridge_event(self, task_id: str, kind: str, payload: dict[str, Any],
                            session_id: str = "", action: str = "",
                            req_id: str = "", status: str = "ok") -> dict[str, Any]:
        now = time.time()
        raw = json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
        with self._lock, self.conn:
            cur = self.conn.execute(
                "INSERT INTO bridge_events"
                " (task_id, session_id, kind, action, req_id, status, payload, created_at, updated_at)"
                " VALUES (?,?,?,?,?,?,?,?,?)",
                (task_id, session_id, kind, action, req_id, status, raw, now, now),
            )
            seq = int(cur.lastrowid)
        return {"seq": seq, "taskId": task_id, "sessionId": session_id, "kind": kind,
                "action": action, "reqId": req_id, "status": status, "payload": payload,
                "createdAt": now}

    def bridge_events(self, task_id: str = "", after: int = 0,
                      limit: int = 500) -> list[dict[str, Any]]:
        sql = "SELECT * FROM bridge_events WHERE seq>?"
        params: list[Any] = [int(after)]
        if task_id:
            sql += " AND task_id=?"
            params.append(task_id)
        sql += " ORDER BY seq ASC LIMIT ?"
        params.append(int(limit))
        rows = self._all(sql, tuple(params))
        out = []
        for row in rows:
            try:
                payload = json.loads(row["payload"])
            except (TypeError, json.JSONDecodeError):
                payload = {"decodeError": True}
            out.append({
                "seq": row["seq"], "taskId": row["task_id"], "sessionId": row["session_id"],
                "kind": row["kind"], "action": row["action"], "reqId": row["req_id"],
                "status": row["status"], "payload": payload, "createdAt": row["created_at"],
            })
        return out

    def upsert_bridge_entries(self, task_id: str, entries: dict[str, Any],
                              session_id: str = "") -> int:
        now = time.time()
        rows = []
        for eid, item in entries.items():
            rows.append((task_id, str(eid), session_id, item.get("parent_id"),
                         str(item.get("role", "")), int(item.get("token_estimate") or 0),
                         str(item.get("text_sha256", "")), str(item.get("source", "rpc:get_entries")),
                         str(item.get("task_ref", task_id)), now))
        if not rows:
            return 0
        with self._lock, self.conn:
            self.conn.executemany(
                "INSERT OR REPLACE INTO bridge_entries"
                " (task_id, entry_id, session_id, parent_id, role, token_estimate,"
                "  text_sha256, source, task_ref, updated_at)"
                " VALUES (?,?,?,?,?,?,?,?,?,?)", rows)
        return len(rows)

    def bridge_entry_rows(self, task_id: str = "", limit: int = 1000) -> list[dict[str, Any]]:
        sql = "SELECT * FROM bridge_entries"
        params: tuple[Any, ...] = ()
        if task_id:
            sql += " WHERE task_id=?"
            params = (task_id,)
        sql += " ORDER BY updated_at DESC LIMIT ?"
        params += (int(limit),)
        return [dict(row) for row in self._all(sql, params)]

    # ---- resume claim（跨进程幂等）----
    def claim_resume(self, claim_key: str, child_task_id: str, principal_hash: str,
                     parent_task_id: str, message: str, session_digest: str,
                     *, timeout: float = 0.0) -> str:
        """原子占用续接 claim；重复请求等待并复用同一 child，超时返回空串。

        进程内锁不足以保证跨进程幂等；唯一约束在第一写入者提交时决定归属。
        第二写入者遇到空 child_task_id 时不能把“正在创建”误报为冲突。
        """
        now = time.time()
        message_hash = hashlib.sha256(message.encode("utf-8")).hexdigest()
        expected = (principal_hash, parent_task_id, message_hash, session_digest)
        deadline = now + max(0.0, float(timeout))
        while True:
            try:
                self._write(
                    "INSERT INTO resume_claims (claim_key, child_task_id, principal_hash,"
                    " parent_task_id, message_hash, session_digest, created_at)"
                    " VALUES (?,?,?,?,?,?,?)",
                    (claim_key, child_task_id, principal_hash, parent_task_id,
                     message_hash, session_digest, now))
                return child_task_id
            except sqlite3.IntegrityError:
                row = self._one(
                    "SELECT child_task_id, principal_hash, parent_task_id, message_hash,"
                    " session_digest, created_at FROM resume_claims WHERE claim_key=?",
                    (claim_key,))
                if row is not None:
                    # NULL/非字符串说明写入方绕过了本层或 schema 损坏，立即失败，
                    # 不许与空字符串归一化混同——避免 NULL 与 '' 语义被静默合并。
                    actual = []
                    for key in ("principal_hash", "parent_task_id", "message_hash", "session_digest"):
                        value = row[key]
                        if not isinstance(value, str):
                            raise ResumeError("续接请求 claim 字段损坏")
                        actual.append(value)
                    if tuple(actual) != expected:
                        raise ResumeError("续接请求 claim 冲突")
                    bound = str(row["child_task_id"] or "")
                    if bound:
                        return bound
                    stale = now - float(row["created_at"] or now) > RESUME_CLAIM_GRACE_S
                    if stale:
                        # 原进程可能崩溃；只回收尚未绑定 child 的 claim。
                        self._write(
                            "DELETE FROM resume_claims WHERE claim_key=? AND child_task_id=''"
                            " AND created_at=?",
                            (claim_key, float(row["created_at"] or 0.0)))
                        continue
                if time.time() >= deadline:
                    return ""
                time.sleep(RESUME_CLAIM_RETRY_S)

    def bind_resume_claim(self, claim_key: str, child_task_id: str) -> None:
        changed = self._write(
            "UPDATE resume_claims SET child_task_id=? WHERE claim_key=? AND child_task_id=''",
            (child_task_id, claim_key))
        if changed != 1:
            row = self._one("SELECT child_task_id FROM resume_claims WHERE claim_key=?", (claim_key,))
            if row is not None and str(row["child_task_id"] or "") == child_task_id:
                return
            raise ResumeError("续接 claim 已被其他 owner 绑定")

    def mark_resume_enqueued(self, claim_key: str, child_task_id: str) -> None:
        """幂等记录已发布；两个进程同时恢复时只有一个条件更新生效。"""
        self._write(
            "UPDATE resume_claims SET enqueued_at=? WHERE claim_key=?"
            " AND child_task_id=? AND enqueued_at IS NULL",
            (time.time(), claim_key, child_task_id))

    def release_resume_claim(self, claim_key: str) -> None:
        self._write("DELETE FROM resume_claims WHERE claim_key=? AND child_task_id=''", (claim_key,))

    # ---- 删除 / 清理 ----
    def delete(self, tid: str) -> None:
        with self._lock, self.conn:
            self.conn.execute("DELETE FROM snapshots WHERE session_id=?", (tid,))
            self.conn.execute("DELETE FROM sessions WHERE id=?", (tid,))

    def prune_candidates(self, cutoff: float) -> list[sqlite3.Row]:
        """已结束、未置顶、结束时间早于 cutoff 的会话（对照 hermes sessions prune）。"""
        return self._all(
            "SELECT id, session_dir FROM sessions WHERE pinned=0"
            " AND status IN ('done','aborted','failed')"
            " AND COALESCE(ended_at, created_at) < ?", (cutoff,))

    def pending_resume_children(self) -> list[sqlite3.Row]:
        """已绑定 claim、已持久化、但尚未入队的续接 child（含崩溃窗口）。"""
        return self._all(
            "SELECT c.child_task_id, c.claim_key FROM resume_claims c"
            " JOIN sessions s ON s.id=c.child_task_id"
            " WHERE c.child_task_id<>'' AND c.enqueued_at IS NULL"
            " AND s.parent_task_id<>'' AND s.status='queued' AND s.started_at IS NULL")

    def reconcile(self, now: float, keep_queued: tuple[str, ...] = ()) -> int:
        """启动对账：上次异常退出时仍在跑的会话标记 failed（end_reason=scheduler-restart）。

        keep_queued 中的续接 child 已持久化且已绑定 claim，只等重新发布，不能标 failed。
        """
        sql = ("UPDATE sessions SET status='failed', end_reason='scheduler-restart',"
               " ended_at=COALESCE(ended_at, ?) WHERE status IN ('queued','starting','running')")
        params: list[Any] = [now]
        if keep_queued:
            sql += f" AND id NOT IN ({','.join('?' for _ in keep_queued)})"
            params.extend(keep_queued)
        return self._write(sql, tuple(params))


# ---------------------------------------------------------------- Scheduler

class Scheduler:
    """任务队列 + worker 池的核心。"""

    def __init__(self, pi_path: str, state_dir: str, workers: int,
                 default_workdir: str, token: str = "",
                 attention_limit: int = ATTENTION_LIMIT_DEFAULT,
                 allow_no_isolation: bool = False,
                 allow_net_host: str = "",
                 task_timeout_s: float = 0.0,
                 mode: str = MODE_LOCAL):
        if mode not in (MODE_LOCAL, MODE_REMOTE):
            raise ValueError("unsupported scheduler mode")
        self.mode = mode
        self.pi_path = pi_path
        self.attention_limit = min(int(attention_limit), ATTENTION_LIMIT_DEFAULT)
        self.allow_no_isolation = bool(allow_no_isolation)
        self.allow_net_host = str(allow_net_host or "").strip()
        self.task_timeout_s = max(0.0, float(task_timeout_s))
        self.state_dir = Path(state_dir).expanduser().resolve()
        self.state_dir.mkdir(parents=True, exist_ok=True)
        self.state_dir = self.state_dir.resolve()
        self.pi_agent_dir = self._prepare_agent_dir()
        self.pi_provider = str(os.environ.get("PI_WEB_PI_PROVIDER") or "").strip()
        self.pi_model = str(os.environ.get("PI_WEB_PI_MODEL") or "").strip()
        self.pi_thinking = str(os.environ.get("PI_WEB_PI_THINKING") or "").strip()
        self._load_default_pi_model_config()
        self.sessions_dir = self.state_dir / "sessions"
        self.sessions_dir.mkdir(parents=True, exist_ok=True)
        self.workers_n = workers
        self.default_workdir = default_workdir
        self.token = token
        self._resume_lock = threading.Lock()
        STATE["token"] = token
        STATE["mode"] = mode
        STATE["attention_limit"] = self.attention_limit

        # 每个 worker 一个状态槽（含指标累计字段：runs/busy_seconds/busy_since）
        with STATE["lock"]:
            STATE["workers"] = [{
                "busy": False, "task_id": None, "proc": None,
                "runs": 0, "busy_seconds": 0.0, "busy_since": None,
            } for _ in range(workers)]
        # 性能指标池（内存态）
        STATE["tool_stats"] = {}  # toolName -> {calls, errors, total_ms, last_at, last_args}
        STATE["metrics"] = {
            "started_at": time.time(),
            "tasks": {"total": 0, "done": 0, "aborted": 0, "failed": 0},
            "queue": {"now": 0, "peak": 0},
            "done_ts": deque(maxlen=4096),  # 完成时刻，滑动窗口算吞吐
            "histogram": {"<1s": 0, "1-5s": 0, "5-30s": 0, "30-120s": 0, "2-10m": 0, ">10m": 0},
            "tokens": {"input": 0, "output": 0, "total": 0},
            "proc": {"supported": False, "samples": {}},  # 进程级采样（Linux /proc）
        }
        STATE["proc_prev"] = {}  # pid -> {ts, utime, stime}，CPU% 差分样本
        # 会话索引：<state-dir>/state.db（SQLite 标准库；只写 --state-dir 内）。
        # 持久化不可用必须 fail-fast：静默内存降级会让历史和续接元数据无声丢失。
        self.store: Optional[SessionStore] = SessionStore(self.state_dir / "state.db")
        self._load_history()
        self._stop = threading.Event()
        self._dispatcher = threading.Thread(target=self._dispatch_loop, daemon=True)
        # 进程级指标采样线程（仅 Linux /proc 可用时）：每 10s 采样调度器自身 + 各 worker pi 进程
        if self._proc_supported():
            threading.Thread(target=self._proc_sampler_loop, daemon=True, name="proc-sampler").start()

    def _prepare_agent_dir(self) -> str:
        """Use Pi's existing agent directory when possible; copy-free and secret-free."""
        return str(Path.home() / ".pi" / "agent")

    def _load_default_pi_model_config(self) -> None:
        path = Path(self.pi_agent_dir) / "settings.json"
        try:
            data = json.loads(path.read_text(encoding="utf-8"))
            self.pi_provider = self.pi_provider or str(data.get("defaultProvider") or "").strip()
            self.pi_model = self.pi_model or str(data.get("defaultModel") or "").strip()
        except (OSError, ValueError, TypeError):
            pass

    def register_worker(self, worker_id: str, capabilities: dict[str, Any]) -> dict[str, Any]:
        if not re.match(CLUSTER_WORKER_ID_RE, worker_id):
            raise ValueError("invalid_worker_id")
        if self.store is None:
            raise RuntimeError("cluster_store_unavailable")
        return self.store.register_worker(worker_id, capabilities)

    def heartbeat_worker(self, worker_id: str) -> dict[str, Any]:
        if not re.match(CLUSTER_WORKER_ID_RE, worker_id):
            return {"ok": False, "error": "invalid_worker_id"}
        if self.store is None:
            return {"ok": False, "error": "cluster_store_unavailable"}
        return self.store.heartbeat_worker(worker_id)

    def claim_remote_task(self, worker_id: str, capabilities: Optional[dict[str, Any]] = None) -> Optional[dict[str, Any]]:
        if not re.match(CLUSTER_WORKER_ID_RE, worker_id) or self.store is None:
            return None
        claim = self.store.claim_remote_task(worker_id, capabilities=capabilities)
        if claim:
            task = self._refresh_remote_task(str(claim["taskId"]))
            if task is not None:
                self._emit({"type": "task_update", "task": self.task_json(task)})
        return claim

    def _refresh_remote_task(self, tid: str) -> Optional[Task]:
        """Refresh durable remote status without replacing live log/span buffers."""
        if self.store is None:
            return None
        row = self.store.row(tid)
        if row is None:
            return None
        with STATE["lock"]:
            task = STATE["tasks"].get(tid)
            if task is None:
                task = self._row_to_task(row)
                STATE["tasks"][tid] = task
                STATE["order"].append(tid)
            task.status = row["status"]
            task.started_at = row["started_at"]
            task.finished_at = row["ended_at"]
            task.end_reason = row["end_reason"] or ""
            task.error = row["error"] or ""
            return task

    def renew_remote_task(self, worker_id: str, body: dict[str, Any]) -> dict[str, Any]:
        if self.store is None:
            return {"ok": False, "error": "cluster_store_unavailable"}
        return self.store.renew_task_lease(
            worker_id, str(body.get("taskId") or ""), int(body.get("attempt") or 0),
            str(body.get("fencingToken") or ""))

    def complete_remote_task(self, worker_id: str, body: dict[str, Any]) -> dict[str, Any]:
        if self.store is None:
            return {"ok": False, "error": "cluster_store_unavailable"}
        result = self.store.complete_remote_task(
            worker_id, str(body.get("taskId") or ""), int(body.get("attempt") or 0),
            str(body.get("fencingToken") or ""), str(body.get("status") or ""),
            body.get("payload") if isinstance(body.get("payload"), dict) else {},
            str(body.get("error") or ""))
        if result.get("ok"):
            task = self._refresh_remote_task(str(result["taskId"]))
            if task is not None:
                self._emit({"type": "task_update", "task": self.task_json(task)})
        return result

    def cluster_events_json(self, after: int = 0, task_id: str = "") -> list[dict[str, Any]]:
        if self.store is None:
            return []
        return self.store.cluster_events(after=after, task_id=task_id)

    def available_models(self) -> dict[str, Any]:
        """Return sanitized provider/model catalog from Pi's local models.json.

        Credentials and custom headers are never exposed to the browser.
        """
        path = Path(self.pi_agent_dir) / "models.json"
        providers: list[dict[str, Any]] = []
        try:
            raw = json.loads(path.read_text(encoding="utf-8"))
            for provider_id, provider in (raw.get("providers") or {}).items():
                if not isinstance(provider, dict):
                    continue
                models = []
                for model in provider.get("models") or []:
                    if not isinstance(model, dict) or not model.get("id"):
                        continue
                    level_map = model.get("thinkingLevelMap")
                    levels = ([k for k, v in level_map.items() if v is not None]
                              if isinstance(level_map, dict) else (["high"] if model.get("reasoning") else ["off"]))
                    models.append({"id": str(model["id"]), "name": str(model.get("name") or model["id"]),
                                   "reasoning": bool(model.get("reasoning")), "thinkingLevels": levels})
                if models:
                    providers.append({"id": str(provider_id),
                                      "name": str(provider.get("name") or provider_id), "models": models})
        except (OSError, ValueError, TypeError):
            pass
        return {"providers": providers, "defaultProvider": self.pi_provider,
                "defaultModel": self.pi_model, "defaultThinking": self.pi_thinking}

    # ---------------- 会话索引载入 ----------------
    def _load_history(self) -> None:
        """启动时把 state.db 的会话索引载入内存；上次未结束的会话标记 failed。"""
        if not self.store:
            return
        pending = []
        try:
            pending = self.store.pending_resume_children()
        except Exception as exc:
            sys.stderr.write(f"[scheduler] 续接恢复扫描失败: {exc!r}\n")
        try:
            if self.mode == MODE_REMOTE:
                # A coordinator restart does not mean the remote process stopped.
                # Preserve queued work and active leases; only recover expired attempts.
                self.store.reap_cluster_workers()
                self.store.reap_expired_task_leases()
                n = 0
            else:
                n = self.store.reconcile(time.time(), tuple(str(r["child_task_id"]) for r in pending))
        except Exception as exc:
            sys.stderr.write(f"[scheduler] 会话索引对账失败: {exc!r}\n")
            n = 0
        if n:
            sys.stderr.write(f"[scheduler] 上次退出时有 {n} 个未结束会话，已标记为 failed（scheduler-restart）\n")
        try:
            rows = self.store.rows(HISTORY_MAX)
        except Exception as exc:
            sys.stderr.write(f"[scheduler] 会话索引读取失败: {exc!r}\n")
            return
        with STATE["lock"]:
            for row in rows:
                tid = str(row["id"])
                if tid in STATE["tasks"] or not _valid_session_id(tid):
                    continue
                task = self._row_to_task(row)
                self._recover_pi_session_metadata(task)
                STATE["tasks"][tid] = task
                STATE["order"].append(tid)
            STATE["order"].sort(key=lambda t: STATE["tasks"][t].created_at)
            loaded = len(rows)
        if loaded:
            sys.stderr.write(f"[scheduler] 已载入 {loaded} 个历史会话（state.db）\n")
        recovered = self._recover_orphan_pi_sessions()
        if recovered:
            sys.stderr.write(f"[scheduler] 从 Pi JSONL 恢复 {recovered} 个未索引会话\n")
        for row in pending:
            tid = str(row["child_task_id"])
            with STATE["lock"]:
                child = STATE["tasks"].get(tid)
            if child is None or child.status != QUEUED:
                continue
            self._enqueue_task(child, claim_key=str(row["claim_key"]))
            sys.stderr.write(f"[scheduler] 已恢复续接任务入队: {tid}\n")

    def _recover_orphan_pi_sessions(self) -> int:
        """Rebuild missing index rows for valid Pi JSONL files after a crash window."""
        recovered = 0
        try:
            task_dirs = [p for p in self.sessions_dir.iterdir() if p.is_dir() and not p.is_symlink()]
        except OSError:
            return 0
        for task_dir in task_dirs:
            tid = task_dir.name
            if not _valid_session_id(tid):
                continue
            with STATE["lock"]:
                if tid in STATE["tasks"]:
                    continue
            candidates = [p for p in task_dir.iterdir()
                          if p.suffix == ".jsonl" and p.is_file() and not p.is_symlink()]
            candidates.sort(key=lambda p: p.stat().st_mtime_ns, reverse=True)
            for candidate in candidates:
                try:
                    index = index_session_jsonl(str(candidate), task_ref=tid)
                except (OSError, ValueError):
                    continue
                if index.get("errors") or not index.get("sessionId") or not index.get("leafId"):
                    # Do not modify/truncate potentially incomplete Pi-owned source files.
                    continue
                try:
                    root = index.get("header", {}).get("cwd")
                    cwd = str(root) if isinstance(root, str) and os.path.isdir(root) else self.default_workdir
                    task = Task(
                        id=tid, name=f"恢复会话 {candidate.stem[-8:]}", cwd=cwd,
                        prompt="[从 Pi JSONL 恢复的会话]", status=FAILED,
                        session_dir=str(task_dir.resolve()),
                        finished_at=candidate.stat().st_mtime,
                        end_reason="scheduler-recovered-jsonl",
                        session_file=str(candidate.resolve()),
                        session_id=str(index["sessionId"]), historical=True,
                    )
                    with STATE["lock"]:
                        STATE["tasks"][tid] = task
                        STATE["order"].append(tid)
                    if self.store is not None:
                        self.store.insert(task)
                        payload = {
                            "task": self.task_json(task), "log": [], "spans": [],
                            "uiSurfaces": [],
                            "piJsonlRecovery": {
                                "status": "recovered", "source": str(candidate.resolve()),
                                "sha256": hashlib.sha256(candidate.read_bytes()).hexdigest(),
                                "entries": len(index.get("entries", {})),
                            },
                        }
                        self.store.write_snapshot(tid, payload)
                    self._emit({"type": "task_created", "task": self.task_json(task)})
                    self._append_log(tid, {
                        "kind": "info",
                        "text": "[恢复] 从有效 Pi JSONL 恢复会话索引；原文件保持只读",
                    }, broadcast=True)
                    recovered += 1
                except Exception as exc:
                    sys.stderr.write(f"[scheduler] Pi JSONL 索引重建失败 {candidate}: {exc!r}\n")
                    with STATE["lock"]:
                        STATE["tasks"].pop(tid, None)
                        if tid in STATE["order"]:
                            STATE["order"].remove(tid)
                break
        return recovered

    def _recover_pi_session_metadata(self, task: Task) -> None:
        """Recover the authoritative Pi JSONL path/id from this task's own session dir.

        SQLite may lag a just-written Pi turn after a scheduler crash. Only direct
        regular ``*.jsonl`` children of the private task session directory are read;
        never scan a project or the global Pi session tree.
        """
        session_dir = Path(task.session_dir or "")
        try:
            expected_root = self.sessions_dir.resolve()
            actual_dir = session_dir.resolve()
            if actual_dir == expected_root or expected_root not in actual_dir.parents:
                return
            candidates = sorted(
                (p for p in actual_dir.iterdir() if p.suffix == ".jsonl" and p.is_file() and not p.is_symlink()),
                key=lambda p: p.stat().st_mtime_ns,
                reverse=True,
            )
        except OSError:
            return
        for candidate in candidates:
            try:
                with candidate.open("rb") as handle:
                    first = handle.readline(64 * 1024)
                record = json.loads(first.decode("utf-8"))
            except (OSError, UnicodeDecodeError, json.JSONDecodeError):
                continue
            if not _valid_session_header(record):
                continue
            session_id = str(record.get("id") or "")
            if task.session_id and task.session_id != session_id:
                continue
            if task.session_file and Path(task.session_file).name != candidate.name:
                continue
            task.session_file = str(candidate.resolve())
            task.session_id = session_id
            try:
                stat_result = candidate.stat()
                task.pi_session_mtime_ns = stat_result.st_mtime_ns
                task.pi_session_size = stat_result.st_size
            except OSError:
                pass
            break

    @staticmethod
    def _row_to_task(row: sqlite3.Row) -> Task:
        task = Task(
            id=str(row["id"]), name=row["name"], cwd=row["cwd"], prompt=row["prompt"],
            created_at=row["created_at"] or 0.0, status=row["status"],
            session_dir=row["session_dir"] or "", started_at=row["started_at"],
            finished_at=row["ended_at"], error=row["error"] or "",
            exit_code=row["exit_code"],
        )
        task.historical = True
        task.archived = bool(row["archived"])
        task.pinned = bool(row["pinned"])
        task.end_reason = row["end_reason"] or ""
        task.turn_idx = int(row["turn_count"] or 0)
        task.tool_calls = int(row["tool_calls"] or 0)
        task.snapshot_spans = int(row["span_count"] or 0)
        task.work_mode = row["work_mode"] or WORK_MODE_DAILY
        task.authorization = row["authorization"] or AUTH_READ_ONLY
        task.verification = row["verification"] or VERIFY_PENDING
        task.evidence = row["evidence"] or ""
        task.authorization_note = row["authorization_note"] or ""
        task.effective_prompt = row["effective_prompt"] or ""
        task.session_file = row["session_file"] or ""
        task.session_id = row["session_id"] or ""
        task.parent_task_id = row["parent_task_id"] or ""
        task.resume_of = row["resume_of"] or ""
        task.resume_session_sha256 = row["resume_session_sha256"] or ""
        task.resume_of_session_dir = row["resume_of_session_dir"] or ""
        task.task_type = row["task_type"] or "code"
        task.pi_provider = row["pi_provider"] or ""
        task.pi_model = row["pi_model"] or ""
        task.pi_thinking = row["pi_thinking"] or ""
        task.fork_entry_id = row["fork_entry_id"] or ""
        task.fork_parent_task_id = row["fork_parent_task_id"] or ""
        task.fork_prefix_hash = row["fork_prefix_hash"] or ""
        row_keys = set(row.keys())
        interaction_mode = row["interaction_mode"] if "interaction_mode" in row_keys else "chat"
        task.interaction_mode = interaction_mode if interaction_mode in ("chat", "cli") else "chat"
        if row["tokens_total"]:
            task.usage = {
                "inputTokens": int(row["tokens_input"] or 0),
                "outputTokens": int(row["tokens_output"] or 0),
                "totalTokens": int(row["tokens_total"] or 0),
            }
        return task

    def _load_snapshot(self, task: Task) -> None:
        """历史会话的 spans/log 懒加载（首次展开时间线/日志时从快照取）。"""
        if task.snap_loaded or not task.historical:
            return
        task.snap_loaded = True
        if not self.store:
            return
        try:
            snap = self.store.snapshot(task.id)
        except Exception as exc:
            sys.stderr.write(f"[scheduler] 读取会话快照失败 {task.id}: {exc!r}\n")
            return
        if not snap:
            return
        with STATE["lock"]:
            if not task.spans:
                task.spans = list(snap.get("spans") or [])
            if not task.log:
                task.log = list(snap.get("log") or [])
            task.snapshot_spans = len(task.spans)
            if not task.tool_calls:
                task.tool_calls = sum(1 for s in task.spans if s.get("kind") == "tool")
            if not task.ui_surfaces:
                restored = snap.get("uiSurfaces")
                if isinstance(restored, list):
                    task.ui_surfaces = [s for s in restored if isinstance(s, dict)]

    def _new_session_id(self) -> str:
        """hermes 风格会话 id：YYYYMMDD_HHMMSS_<hex6>（可排序、可读、可作目录名）。"""
        while True:
            tid = time.strftime("%Y%m%d_%H%M%S") + "_" + uuid.uuid4().hex[:6]
            with STATE["lock"]:
                if tid in STATE["tasks"]:
                    continue
            if self.store is not None:
                try:
                    if self.store.row(tid) is not None:
                        continue
                except Exception:
                    pass
            return tid

    # ---------------- 会话索引写入 ----------------
    def _persist(self, task: Task) -> None:
        """把会话行更新进 state.db；任何异常只告警，不影响调度主流程。"""
        if self.store is None:
            return
        try:
            self.store.update(task)
        except Exception as exc:
            sys.stderr.write(f"[scheduler] 会话索引更新失败 {task.id}: {exc!r}\n")

    def _persist_finish(self, task: Task, status: str) -> None:
        """终态索引与恢复快照同一 SQLite 事务提交，崩溃时只会看到旧态或完整终态。"""
        if self.store is None:
            return
        try:
            with STATE["lock"]:
                payload = {
                    "task": self.task_json(task),
                    "log": list(task.log[-SNAP_LOG_MAX:]),
                    "spans": list(task.spans[task.span_head:]),
                    "uiSurfaces": list(task.ui_surfaces),
                }
            self.store.commit_finished(task, payload)
        except Exception as exc:
            # 不吞掉提交失败：调用者继续记录错误，但持久化故障必须可观察。
            sys.stderr.write(f"[scheduler] 终态事务提交失败 {task.id}: {exc!r}\n")

    # ---------------- 会话管理操作 ----------------
    def archive(self, tid: str) -> Optional[Task]:
        with STATE["lock"]:
            task = STATE["tasks"].get(tid)
            if not task:
                return None
            task.archived = True
            task.archived_at = time.time()
        self._persist(task)
        self._emit({"type": "task_update", "task": self.task_json(task)})
        return task

    def restore(self, tid: str) -> Optional[Task]:
        with STATE["lock"]:
            task = STATE["tasks"].get(tid)
            if not task:
                return None
            task.archived = False
            task.archived_at = None
        self._persist(task)
        self._emit({"type": "task_update", "task": self.task_json(task)})
        return task

    def rename(self, tid: str, name: str) -> Optional[Task]:
        name = (name or "").strip()[:120]
        with STATE["lock"]:
            task = STATE["tasks"].get(tid)
            if not task:
                return None
            if name:
                task.name = name
        self._persist(task)
        self._emit({"type": "task_update", "task": self.task_json(task)})
        return task

    def pin(self, tid: str, pinned: bool = True) -> Optional[Task]:
        with STATE["lock"]:
            task = STATE["tasks"].get(tid)
            if not task:
                return None
            task.pinned = bool(pinned)
        self._persist(task)
        self._emit({"type": "task_update", "task": self.task_json(task)})
        return task

    def _delete_session_dir(self, task: Task) -> bool:
        """只删 state_dir/sessions 之下的会话目录；越界一律拒绝（防路径技巧）。"""
        target = task.session_dir or str(self.sessions_dir / task.id)
        try:
            base = self.sessions_dir.resolve()
            real = Path(target).resolve()
        except Exception:
            return False
        if real == base or base not in real.parents:
            sys.stderr.write(f"[scheduler] 拒绝删除越界目录: {target}\n")
            return False
        try:
            shutil.rmtree(real, ignore_errors=True)
            return True
        except Exception as exc:
            sys.stderr.write(f"[scheduler] 删除会话目录失败 {target}: {exc!r}\n")
            return False

    def _forget(self, tid: str) -> None:
        """从内存索引与 state.db 中摘除会话（磁盘目录由调用方决定）。"""
        with STATE["lock"]:
            STATE["tasks"].pop(tid, None)
            if tid in STATE["order"]:
                STATE["order"].remove(tid)
        if self.store is not None:
            try:
                self.store.delete(tid)
            except Exception as exc:
                sys.stderr.write(f"[scheduler] 会话索引删除失败 {tid}: {exc!r}\n")
        self._emit({"type": "task_deleted", "tid": tid})

    def purge_now(self, tid: str) -> bool:
        """立即清除一个已结束会话（含磁盘目录）。"""
        with STATE["lock"]:
            task = STATE["tasks"].get(tid)
            if not task:
                return False
            if task.status in (QUEUED, STARTING, RUNNING):
                return False
        self._delete_session_dir(task)
        self._forget(tid)
        return True

    def delete_task(self, tid: str, force: bool = False) -> str:
        """删除会话。返回 'deleted' / 'pending'（运行中，结束后清除）/ 'running' / 'missing'。"""
        with STATE["lock"]:
            task = STATE["tasks"].get(tid)
            if not task:
                return "missing"
            running = task.status in (STARTING, RUNNING)
            queued = task.status == QUEUED
            if running:
                if not force:
                    return "running"
                if not self.abort(tid):
                    return "running"
                task.purge_after_finish = True
                return "pending"
            if queued:
                # 排队中：踢出队列即刻清除
                pass
        self._delete_session_dir(task)
        self._forget(tid)
        return "deleted"

    def prune(self, days: int = PRUNE_KEEP_DAYS) -> list[str]:
        """批量清理超过保留期的已结束、未置顶会话（含磁盘目录），返回被清理的 id。"""
        days = max(0, int(days))
        cutoff = time.time() - days * 86400
        removed: list[str] = []
        # 内存中可见的会话
        with STATE["lock"]:
            in_mem = [t for t in STATE["tasks"].values()
                      if not t.pinned and t.status in (DONE, ABORTED, FAILED)
                      and (t.finished_at or t.created_at) < cutoff]
        for task in in_mem:
            self._delete_session_dir(task)
            self._forget(task.id)
            removed.append(task.id)
        # 只在 state.db 里、未载入内存的旧会话
        if self.store is not None:
            try:
                for row in self.store.prune_candidates(cutoff):
                    tid = str(row["id"])
                    if tid in removed or tid in STATE["tasks"]:
                        continue
                    with STATE["lock"]:
                        known = tid in STATE["tasks"]
                    if known:
                        continue
                    target = row["session_dir"] or str(self.sessions_dir / tid)
                    try:
                        base = self.sessions_dir.resolve()
                        real = Path(target).resolve()
                        if real != base and base in real.parents:
                            shutil.rmtree(real, ignore_errors=True)
                    except Exception:
                        pass
                    try:
                        self.store.delete(tid)
                    except Exception:
                        pass
                    removed.append(tid)
            except Exception as exc:
                sys.stderr.write(f"[scheduler] 批量清理查询失败: {exc!r}\n")
        return removed

    def recent_cwds(self, limit: int = 20) -> list[str]:
        out: list[str] = []
        if self.store is not None:
            try:
                out = [str(r["cwd"]) for r in self.store.recent_cwds(limit) if r["cwd"]]
            except Exception:
                out = []
        # 内存中的顺序作为补充（DB 尚未落盘的新会话）
        with STATE["lock"]:
            for tid in reversed(STATE["order"]):
                t = STATE["tasks"].get(tid)
                if t and t.cwd and t.cwd not in out:
                    out.append(t.cwd)
        return out[:limit]

    # ---------------- 对外提交 ----------------
    def create_task(self, name: str, cwd: str, prompt: str, policy: Optional[dict[str, Any]] = None,
                    *, enqueue: bool = True, task_id: Optional[str] = None) -> Task:
        if not policy:
            policy = normalize_task_policy({"prompt": prompt})
        elif "effectivePrompt" not in policy or "workMode" not in policy:
            raise ValueError("policy 字段不完整")
        tid = task_id or self._new_session_id()
        with STATE["lock"]:
            task = Task(
                id=tid,
                name=name or prompt[:24],
                cwd=cwd or self.default_workdir,
                prompt=prompt,
                work_mode=policy["workMode"],
                authorization=policy["authorization"],
                verification=policy["verification"],
                evidence=policy.get("evidence", ""),
                authorization_note=policy.get("authorizationNote", ""),
                effective_prompt=policy["effectivePrompt"],
                session_dir=str(self.sessions_dir / tid),
                task_type=str(policy.get("taskType") or "code"),
                pi_provider=str(policy.get("piProvider") or ""),
                pi_model=str(policy.get("piModel") or ""),
                pi_thinking=str(policy.get("piThinking") or ""),
                fork_entry_id=str(policy.get("forkEntryId") or ""),
                fork_parent_task_id=str(policy.get("forkParentTaskId") or ""),
                fork_prefix_hash=str(policy.get("forkPrefixHash") or ""),
            )
            STATE["tasks"][tid] = task
            STATE["order"].append(tid)
        # 先建好独立 session 目录：pi 的会话文件落在其中，删除时可整目录清除
        try:
            os.makedirs(task.session_dir, exist_ok=True)
        except OSError as exc:
            sys.stderr.write(f"[scheduler] 创建会话目录失败 {task.session_dir}: {exc!r}\n")
        if self.store is not None:
            try:
                self.store.insert(task)
            except Exception as exc:
                sys.stderr.write(f"[scheduler] 会话索引写入失败 {tid}: {exc!r}\n")
        self._emit({"type": "task_created", "task": self.task_json(task)})
        if enqueue:
            self._enqueue_task(task)
        return task

    def _enqueue_task(self, task: Task, claim_key: str = "") -> None:
        """仅在任务元数据完整后入队；调用方负责先完成必要字段写入。

        claim_key 提供时，先成功发布到内存队列，再记录 outbox 已发布；若
        put 失败则保留 ``enqueued_at IS NULL``，启动扫描仍可补入队。
        """
        STATE["queue"].put(task.id)
        if claim_key and self.store is not None:
            try:
                self.store.mark_resume_enqueued(claim_key, task.id)
            except Exception as exc:
                # 队列发布可能已经被 dispatcher 消费；不能回滚或删除 child。
                # 保留 enqueued_at=NULL，让下次启动按至少一次语义补偿发布。
                sys.stderr.write(f"[scheduler] 续接 outbox 标记失败，保留 pending child {task.id}: {exc!r}\n")
        with STATE["lock"]:
            m = STATE.get("metrics")
            if m:
                m["tasks"]["total"] += 1
                q = STATE["queue"].qsize()
                m["queue"]["now"] = q
                m["queue"]["peak"] = max(m["queue"]["peak"], q)

    @staticmethod
    def _resume_candidates(source: Task) -> list[Path]:
        """只读发现可恢复的 session JSONL：持久化路径优先；无记录时才扫描唯一候选。"""
        candidates: list[Path] = []
        if source.session_file:
            candidates.append(Path(source.session_file))
        try:
            base = Path(source.session_dir)
            if base.is_dir():
                for p in sorted(base.iterdir()):
                    if p.is_file() and p.suffix.lower() == ".jsonl":
                        candidates.append(p)
        except OSError:
            pass
        seen: set[str] = set()
        unique: list[Path] = []
        for p in candidates:
            try:
                key = str(p.resolve())
            except OSError:
                key = str(p)
            if key not in seen:
                seen.add(key)
                unique.append(p)
        return unique

    def _resolve_resume_session(self, source: Task) -> tuple[Path, dict[str, Any], str]:
        """校验并恢复历史 session：路径必须在 state_dir 内、JSONL 可解析、sessionId 一致。"""
        candidates = self._resume_candidates(source)
        if source.session_file:
            candidates = [c for c in candidates if Path(str(c)).name == Path(source.session_file).name]
            if not candidates:
                raise ResumeError("历史任务记录的 session 文件不存在")
        if not candidates:
            raise ResumeError("历史任务没有可恢复的 session 文件")
        base = self.state_dir.resolve()
        root_hits: list[tuple[Path, dict[str, Any]]] = []
        for candidate in candidates:
            try:
                resolved = candidate.resolve()
            except OSError as exc:
                raise ResumeError(f"session 路径解析失败: {exc}") from exc
            if resolved != base and base not in resolved.parents:
                raise ResumeError("session 路径越界：必须位于 state-dir 内")
            if not resolved.is_file():
                if source.session_file:
                    raise ResumeError("历史任务记录的 session 文件不存在")
                continue
            try:
                index = index_session_jsonl(str(resolved), task_ref=source.id)
            except (OSError, ValueError) as exc:
                raise ResumeError(f"session 文件不可读: {exc}") from exc
            if index.get("errors"):
                raise ResumeError("session JSONL 损坏或 entry 链不一致")
            actual = str(index.get("sessionId") or "")
            if not actual:
                raise ResumeError("session JSONL 缺少 session header")
            # 持久化路径命中时，只允许对应 sessionId；无持久化路径时按文件内 id 自行匹配。
            if source.session_file and source.session_id and actual != source.session_id:
                raise ResumeError("sessionId 与历史任务记录不一致")
            root_hits.append((resolved, index))
        if not root_hits:
            raise ResumeError("历史 session 文件不存在")
        matched = [(p, idx) for p, idx in root_hits
                   if not source.session_id or str(idx.get("sessionId") or "") == source.session_id]
        if source.session_id and len(matched) != 1:
            raise ResumeError(f"无法唯一确定恢复 session（候选 {len(root_hits)}，匹配 {len(matched)}）")
        if not source.session_id and len(root_hits) != 1:
            raise ResumeError(f"无法唯一确定恢复 session（候选 {len(root_hits)}）")
        path, index = matched[0] if matched else root_hits[0]
        digest = hashlib.sha256(path.read_bytes()).hexdigest()
        return path, index, digest

    def fork_task(self, tid: str, entry_id: str, message: str = "") -> Task:
        """在目标 user entry 之前分叉；先用 RPC fork 验证入口，再创建 child task。

        官方 RPC 接受 entryId，但只对 user message 支持 before 分叉。Web 端不写
        CLI JSONL；child 启动后由运行期 fork 命令完成实际 session 切换，所有
        派生的前缀/父任务证据都写入 child 的 bridge_events。
        """
        entry_id = str(entry_id or "").strip()
        if not entry_id:
            raise ResumeError("fork entryId 不能为空")
        with STATE["lock"]:
            source = STATE["tasks"].get(tid)
        if source is None:
            row = self.store.row(tid) if self.store is not None else None
            if row is None:
                raise LookupError(f"任务不存在: {tid}")
            raise ResumeError("任务不存在")
        if source.status in (QUEUED, STARTING, RUNNING):
            raise ResumeError("任务仍在运行，不能分叉")
        with self._resume_lock:
            path, index, digest = self._resolve_resume_session(source)
            entries = index.get("entries") or {}
            target = entries.get(entry_id) if isinstance(entries, dict) else None
            if not isinstance(target, dict):
                raise ResumeError("fork entryId 不在源 session 中")
            # 派生索引的 role 可能延迟/不统一：fork 的权威可选项来自 get_fork_messages。
            # 这里只拒绝明确非 message 的 entry；最终由 Pi RPC fork(entryId) 确认。
            if target.get("role") not in (None, "", "user", "message"):
                raise ResumeError("fork entryId 必须是 active branch 的 user message")
            try:
                prefix_hash = canonical_prefix_hash(entries, entry_id)
            except ValueError as exc:
                raise ResumeError(f"fork 前缀链不完整: {exc}") from exc
            target_text = _entry_text(target)
            child_message = str(message or "").strip() or target_text or "继续这个分支"

            # 复用续接的冻结/校验/claim 路径；fork 元数据在 child 入队前写入。
            policy = {
                "workMode": source.work_mode or WORK_MODE_DAILY,
                "authorization": AUTH_READ_ONLY,
                "authorizationNote": "",
                "verification": VERIFY_PENDING,
                "evidence": "",
                "effectivePrompt": build_effective_prompt(
                    child_message, {
                        "taskType": source.task_type or "code",
                        "workMode": source.work_mode or WORK_MODE_DAILY,
                    }),
                "taskType": source.task_type or "code",
                "taskTypeExplicit": True,
                "taskContext": "",
                "piProvider": source.pi_provider,
                "piModel": source.pi_model,
                "piThinking": source.pi_thinking,
                "forkEntryId": entry_id,
                "forkParentTaskId": tid,
                "forkPrefixHash": prefix_hash,
            }
            child = self.create_task(
                f"分叉 {source.name or source.id}"[:120], source.cwd, child_message,
                policy, enqueue=False)
            frozen_dir = Path(child.session_dir)
            frozen_dir.mkdir(parents=True, exist_ok=True)
            frozen = frozen_dir / "fork-session.jsonl"
            tmp = frozen_dir / "fork-session.jsonl.tmp"
            frozen_digest = ""
            for attempt in (1, 2):
                shutil.copyfile(path, tmp)
                frozen_digest = hashlib.sha256(tmp.read_bytes()).hexdigest()
                if frozen_digest == digest:
                    break
                tmp.unlink(missing_ok=True)
                if attempt == 2:
                    self._forget(child.id)
                    self._delete_session_dir(child)
                    raise ResumeError("fork session 复制过程中发生变化")
                index = index_session_jsonl(str(path), task_ref=source.id)
                digest = hashlib.sha256(Path(path).read_bytes()).hexdigest()
            with tmp.open("rb") as handle:
                os.fsync(handle.fileno())
            os.replace(tmp, frozen)
            if self.store is not None:
                self.store._sync_directory(frozen_dir)
            try:
                os.chmod(frozen, 0o600)
            except OSError:
                pass
            child.parent_task_id = tid
            child.resume_of = tid
            child.session_file = str(frozen.resolve())
            child.session_id = str(index.get("sessionId") or source.session_id or "")
            child.resume_session_sha256 = frozen_digest
            child.resume_of_session_dir = source.session_dir
            with STATE["lock"]:
                self._persist(child)
                self._emit({"type": "task_update", "task": self.task_json(child)})
            self._enqueue_task(child)
            self._append_log(source.id, {
                "kind": "info",
                "text": f"[fork] 已创建分叉任务 {child.id}，入口 entry {entry_id}",
            }, broadcast=True)
            self._append_log(child.id, {
                "kind": "info",
                "text": f"[fork] 从任务 {tid} 的 entry {entry_id} 分叉；前缀 {prefix_hash[:12]}",
            }, broadcast=True)
            return child

    def resume_task(self, tid: str, message: str) -> Task:
        """历史任务续接：父任务保持终态；新建 continuation child 继承已校验的 session。"""
        message = str(message or "").strip()
        if not message:
            raise ResumeError("续接消息不能为空")
        principal_hash = principal_hash_for_token(self.token)
        with STATE["lock"]:
            source = STATE["tasks"].get(tid)
        if source is None:
            row = self.store.row(tid) if self.store is not None else None
            if row is None:
                # 区分「任务不存在」（404）与「存在但不可续接」（400）。
                raise LookupError(f"任务不存在: {tid}")
            raise ResumeError("任务不存在")
        if source.status in (QUEUED, STARTING, RUNNING):
            raise ResumeError("任务仍在运行，请使用 follow_up / steer")
        with self._resume_lock:
            path, index, digest = self._resolve_resume_session(source)
            claim_key = hashlib.sha256("|".join([
                principal_hash, tid, message, digest,
            ]).encode("utf-8")).hexdigest()
            if self.store is not None:
                existing = self.store.claim_resume(
                    claim_key, "", principal_hash, tid, message, digest,
                    timeout=RESUME_CLAIM_TIMEOUT_S)
                if existing:
                    with STATE["lock"]:
                        found = STATE["tasks"].get(existing)
                    if found is None and self.store is not None:
                        row = self.store.row(existing)
                        if row is not None:
                            found = self._row_to_task(row)
                            with STATE["lock"]:
                                STATE["tasks"][found.id] = found
                                if found.id not in STATE["order"]:
                                    STATE["order"].append(found.id)
                    if found is not None:
                        return found
                    raise ResumeError("续接请求正在另一进程中处理")
            now = time.time()
            for old in reversed(STATE["order"]):
                other = STATE["tasks"].get(old)
                if not other or other.parent_task_id != tid:
                    continue
                if (other.prompt == message and now - other.created_at < RESUME_DEDUP_WINDOW_S
                        and other.resume_session_sha256 == digest):
                    return other
                break
            policy_prompt = message
            policy = {
                "workMode": source.work_mode or WORK_MODE_DAILY,
                "authorization": AUTH_READ_ONLY,
                "authorizationNote": "",
                "verification": VERIFY_PENDING,
                "evidence": "",
                "effectivePrompt": build_effective_prompt(policy_prompt, {
                    "workMode": source.work_mode or WORK_MODE_DAILY}),
            }
            # 续接元数据必须在入队前完整写入，否则 dispatcher 可能先启动新 session。
            # 复制期间源文件可能被并发写入（pi 仍在追加）→ digest 校验失败自动重试一次；
            # 重试仍不一致才判失败，避免用户因瞬时写竞态手动重试。
            policy.update({
                "taskType": source.task_type or "code",
                "taskTypeExplicit": True,
                "taskContext": "",
                "piProvider": source.pi_provider,
                "piModel": source.pi_model,
                "piThinking": source.pi_thinking,
            })
            child = self.create_task(
                f"续接 {source.name or source.id}"[:120], source.cwd, message, policy,
                enqueue=False)
            frozen_dir = Path(child.session_dir)
            frozen_dir.mkdir(parents=True, exist_ok=True)
            frozen = frozen_dir / "resume-session.jsonl"
            tmp = frozen_dir / "resume-session.jsonl.tmp"
            frozen_digest = ""
            for attempt in (1, 2):
                shutil.copyfile(path, tmp)
                frozen_digest = hashlib.sha256(tmp.read_bytes()).hexdigest()
                if frozen_digest == digest:
                    break
                tmp.unlink(missing_ok=True)
                if attempt == 2:
                    if self.store is not None:
                        self.store.release_resume_claim(claim_key)
                    self._forget(child.id)
                    self._delete_session_dir(child)
                    raise ResumeError("续接 session 复制过程中发生变化（含一次自动重试）")
                # 重试前重新解析源文件：若 sessionId 仍一致说明只是追加写入，可安全重试。
                try:
                    index = index_session_jsonl(str(path), task_ref=source.id)
                except ValueError as exc:
                    if self.store is not None:
                        self.store.release_resume_claim(claim_key)
                    self._forget(child.id)
                    self._delete_session_dir(child)
                    raise ResumeError("续接 session 复制过程中发生变化") from exc
                if str(index.get("sessionId") or "") != str(source.session_id or ""):
                    if self.store is not None:
                        self.store.release_resume_claim(claim_key)
                    self._forget(child.id)
                    self._delete_session_dir(child)
                    raise ResumeError("续接 session 复制过程中发生变化")
            try:
                # Ensure the copied continuation is durable before publishing its path
                # in SQLite/outbox metadata or allowing the dispatcher to launch it.
                with tmp.open("rb") as frozen_handle:
                    os.fsync(frozen_handle.fileno())
                os.replace(tmp, frozen)
                if self.store is not None:
                    self.store._sync_directory(frozen_dir)
                try:
                    # 这是 child 的活动 session：Pi 必须能追加新 user message 与 assistant 回复。
                    # 源 session 不动，完整性仍由 resumeSessionSha256 与启动前校验保证。
                    os.chmod(frozen, 0o600)
                except OSError:
                    pass
                child.parent_task_id = source.id
                child.resume_of = source.id
                child.session_file = str(frozen.resolve())
                child.session_id = str(index.get("sessionId") or source.session_id or "")
                child.resume_session_sha256 = frozen_digest
                child.resume_of_session_dir = source.session_dir
                with STATE["lock"]:
                    self._persist(child)
                    self._emit({"type": "task_update", "task": self.task_json(child)})
                if self.store is not None:
                    self.store.bind_resume_claim(claim_key, child.id)
                self._enqueue_task(child, claim_key=claim_key)
            except Exception:
                with STATE["lock"]:
                    if child.id in STATE["queue"].queue:
                        try:
                            STATE["queue"].queue.remove(child.id)
                        except ValueError:
                            pass
                if self.store is not None:
                    self.store.release_resume_claim(claim_key)
                    self._forget(child.id)
                    self._delete_session_dir(child)
                raise
            self._append_log(
                source.id,
                {"kind": "info", "text": f"[resume] 已创建续接任务 {child.id}，原任务保持 {source.status}"},
                broadcast=True)
            self._append_log(
                child.id,
                {"kind": "info", "text": f"[resume] 从任务 {source.id} 恢复 session {child.session_id}"},
                broadcast=True)
            return child

    def _pi_command(self, task: Task) -> list[str]:
        """构造 Pi RPC 启动命令，并为只读审计启用服务端隔离。

        隔离优先级：bwrap（Linux）→ sandbox-exec（macOS）→ fail-closed。
        显式 allow_no_isolation=True（--allow-no-isolation）时允许在无隔离工具的
        环境降级运行：仍保留提示词纪律与受限工具面，但明确不是安全边界。
        """
        read_only = task.authorization == AUTH_READ_ONLY
        pi_agent_dir = str(getattr(self, "pi_agent_dir", Path.home() / ".pi" / "agent"))
        if read_only:
            # bwrap 解析优先级：包内 runtime/bwrap-aarch64/（离线包自带，目标机免装）
            # → 系统 PATH。包内版本经 LD_LIBRARY_PATH 指向同目录依赖库。
            bundled_bwrap = Path(__file__).resolve().parent / "bwrap-aarch64" / "bwrap"
            bwrap = ""
            bundled_env = None
            if (sys.platform.startswith("linux") and bundled_bwrap.is_file()
                    and os.access(str(bundled_bwrap), os.X_OK)):
                bwrap = str(bundled_bwrap)
                bundled_env = str(bundled_bwrap.parent)
            if not bwrap:
                bwrap = shutil.which("bwrap") or ""
            if bwrap:
                # 只把任务目录以只读方式暴露为 /workspace；session 目录是唯一可写位置。
                runtime = str(Path(self.pi_path).resolve().parent)
                cmd = [
                    bwrap, "--die-with-parent", "--new-session", "--unshare-all",
                    "--ro-bind", runtime, "/pi-runtime",
                    "--ro-bind", str(Path(task.cwd).resolve()), "/workspace",
                    "--bind", str(Path(task.session_dir).resolve()), "/session",
                    "--ro-bind", "/usr", "/usr",
                    "--ro-bind", "/bin", "/bin",
                    "--ro-bind", "/lib", "/lib",
                    "--ro-bind", "/lib64", "/lib64",
                    "--dev", "/dev", "--proc", "/proc", "--tmpfs", "/tmp",
                    "--chdir", "/workspace", "--setenv", "HOME", "/session/home",
                    "/pi-runtime/" + Path(self.pi_path).name,
                    "--agent-dir", "/pi-runtime/agent-config",
                    "--mode", "rpc", "--session-dir", "/session", "--offline",
                    "--no-mcp", "--no-extensions", "--no-skills", "--no-context-files",
                    "--no-approve", "--tools", "read,grep,find,ls", "--exclude-tools", "mcp__*",
                ]
                if bundled_env:
                    # 包内 bwrap：LD_LIBRARY_PATH 指向 payload 目录以解析 libcap/libselinux/libpcre。
                    # 保持 env 声明在命令前面，pi 侧参数不变。
                    cmd = ["env", f"LD_LIBRARY_PATH={bundled_env}"] + cmd
            else:
                sandbox_exec = shutil.which("sandbox-exec")
                if not sandbox_exec or self.allow_no_isolation:
                    if self.allow_no_isolation:
                        # 显式降级：无 OS 隔离（或 macOS sandbox-exec 被内核策略拒绝，
                        # sandbox_apply: Operation not permitted）也继续运行——
                        # 提示词纪律不是硬沙箱，进程直接运行 pi，保持受限工具面。
                        cmd = [
                            self.pi_path,
                            "--agent-dir", pi_agent_dir,
                            "--mode", "rpc", "--session-dir", task.session_dir,
                            "--no-mcp", "--no-extensions", "--no-skills", "--no-context-files",
                            "--no-approve", "--tools", "read,grep,find,ls", "--exclude-tools", "mcp__*",
                        ]
                    else:
                        raise IsolationUnavailable(
                            "read_only_audit 需要 bubblewrap 或 macOS sandbox-exec 隔离，"
                            "当前环境不可用；确认目标机已安装 bubblewrap，或以 "
                            "--allow-no-isolation 显式接受无隔离运行")
                else:
                    # macOS 验证桩：只允许读取运行时/工作树，写入 session，且拒绝网络。
                    # Pi 启动时会写 ~/.pi/agent 下的 settings/auth/trust 锁文件；若不允许，
                    # 它在产出 session_file/session_id 前就退出，历史任务无法续接。
                    def profile_path(path: str, write: bool = False) -> str:
                        escaped = path.replace("\\", "\\\\").replace('"', '\\"')
                        mode = "write" if write else "read"
                        return f'(allow file-{mode}* (subpath "{escaped}"))'

                    def profile_literal(path: str) -> str:
                        escaped = path.replace("\\", "\\\\").replace('"', '\\"')
                        return f'(allow file-read* (literal "{escaped}"))'

                    pi_agent_dir = Path(str(Path(self.pi_path).resolve().parent.parent))
                    if pi_agent_dir.name == ".pi" and (pi_agent_dir / "agent").is_dir():
                        pi_agent_dir = pi_agent_dir / "agent"
                    profile = ("(version 1)(deny default)(allow process-exec)"
                               "(allow process-fork)(allow sysctl-read)")
                    # sandbox-exec 执行的是 pi_path 原始入口（可能是符号链接），其父目录链、
                    # shell wrapper 用到的 readlink/sh，以及 Bun/OpenSSL 所需资源都必须可读；
                    # 不整体放行根路径，保持工作区只读、session 与 Pi 配置目录可写、网络拒绝。
                    entry = Path(self.pi_path).absolute()
                    literal_parents = set(entry.parents)
                    literal_parents.update(Path(self.pi_path).resolve().parents)
                    if pi_agent_dir.is_dir():
                        literal_parents.update(pi_agent_dir.resolve().parents)
                    for parent in sorted(literal_parents, key=lambda p: (len(p.parts), str(p))):
                        profile += profile_literal(str(parent))
                    for helper in (
                        "/private", "/private/var", "/private/var/select",
                        "/private/var/select/sh", "/bin/sh", "/usr/bin/readlink",
                    ):
                        profile += profile_literal(helper)
                    for path in (
                        str(entry.parent),
                        str(Path(self.pi_path).resolve().parent),
                        str(pi_agent_dir.resolve()),
                        str(Path(task.cwd).resolve()),
                        str(Path(task.session_dir).resolve()),
                        "/System/Library/OpenSSL", "/usr/lib", "/usr/libexec",
                        "/usr/share", "/bin", "/sbin", "/etc", "/dev", "/private/var",
                    ):
                        profile += profile_path(path)
                    profile += profile_path(str(Path(task.session_dir).resolve()), write=True)
                    if pi_agent_dir.is_dir():
                        profile += profile_path(str(pi_agent_dir.resolve()), write=True)
                    # 模型网关放行：默认不放行任何网络目标；仅当 --allow-net-host
                    # 显式声明（本机调试为 localhost:8080）时加入最小规则，
                    # 其后的 (deny network*) 仍拒绝所有其他网络目标。
                    if self.allow_net_host:
                        escaped_host = str(self.allow_net_host).replace('"', '')
                        profile += (f'(allow network-outbound '
                                    f'(remote tcp "{escaped_host}"))')
                    profile += "(deny network*)"
                    cmd = [
                        sandbox_exec, "-p", profile, self.pi_path,
                        "--agent-dir", pi_agent_dir,
                        "--mode", "rpc", "--session-dir", task.session_dir, "--offline",
                        "--no-mcp", "--no-extensions", "--no-skills", "--no-context-files",
                        "--no-approve", "--tools", "read,grep,find,ls", "--exclude-tools", "mcp__*",
                    ]
        else:
            cmd = [self.pi_path, "--agent-dir", pi_agent_dir, "--mode", "rpc", "--session-dir", task.session_dir]
        provider = task.pi_provider or os.environ.get("PI_WEB_PI_PROVIDER", "") or getattr(self, "pi_provider", "")
        model = task.pi_model or os.environ.get("PI_WEB_PI_MODEL", "") or getattr(self, "pi_model", "")
        thinking = task.pi_thinking or os.environ.get("PI_WEB_PI_THINKING", "") or getattr(self, "pi_thinking", "")
        if provider and model:
            cmd.extend(["--provider", provider, "--model", model])
        elif provider:
            cmd.extend(["--provider", provider])
        if thinking:
            cmd.extend(["--thinking", thinking])
        if task.parent_task_id and task.session_file:
            try:
                path = Path(task.session_file).resolve()
                base = self.state_dir.resolve()
                if path != base and base not in path.parents:
                    raise ResumeError("续接 session 路径越界")
                if not path.is_file():
                    raise ResumeError("续接 session 文件不存在")
                actual = hashlib.sha256(path.read_bytes()).hexdigest()
                if actual != task.resume_session_sha256:
                    raise ResumeError("续接 session 内容在校验后发生变化")
                index = index_session_jsonl(str(path), task_ref=task.id)
                if index.get("errors") or str(index.get("sessionId") or "") != task.session_id:
                    raise ResumeError("续接 session JSONL 校验失败")
            except ResumeError:
                raise
            except (OSError, ValueError) as exc:
                raise ResumeError("续接 session 启动前校验失败") from exc
            cmd.extend(["--session", str(path)])
        if task.fork_entry_id and task.session_file:
            try:
                path = Path(task.session_file).resolve()
                base = self.state_dir.resolve()
                if path != base and base not in path.parents:
                    raise ResumeError("分叉 session 路径越界")
                if not path.is_file():
                    raise ResumeError("分叉 session 文件不存在")
                actual = hashlib.sha256(path.read_bytes()).hexdigest()
                if actual != task.resume_session_sha256:
                    raise ResumeError("分叉 session 内容在校验后发生变化")
                index = index_session_jsonl(str(path), task_ref=task.id)
                if index.get("errors") or str(index.get("sessionId") or "") != task.session_id:
                    raise ResumeError("分叉 session JSONL 校验失败")
                entries = index.get("entries") or {}
                target = entries.get(task.fork_entry_id) if isinstance(entries, dict) else None
                if not isinstance(target, dict) or target.get("role") != "user":
                    raise ResumeError("分叉 entryId 必须是 session 中的 user message")
                if canonical_prefix_hash(entries, task.fork_entry_id) != task.fork_prefix_hash:
                    raise ResumeError("分叉前缀哈希与创建时不一致")
            except ResumeError:
                raise
            except (OSError, ValueError) as exc:
                raise ResumeError("分叉 session 启动前校验失败") from exc
        return cmd

    def _send_running_control(self, tid: str, message: str, verb: str) -> bool:
        """向运行中 worker 投递控制消息；同时给触发分类留下显式人工信号。"""
        with STATE["lock"]:
            task = STATE["tasks"].get(tid)
            if not task or task.status not in (RUNNING, STARTING):
                return False
            cmd = {"type": verb, "message": message}
            if self._send_to_worker(task, cmd) is not True:
                return False
            sample = {
                "kind": "bridge_trigger_sample",
                "signals": {
                    "user_manual": True,
                    "reason": f"web_{verb}",
                    "source": f"web.{verb}",
                },
            }
            task.trigger_log.append(sample)
        self._append_log(tid, {"kind": "info", "text": f"[{verb}] {message}"}, broadcast=True)
        self._append_log(tid, sample, broadcast=False)
        return True

    def follow_up(self, tid: str, message: str) -> bool:
        return self._send_running_control(tid, message, "follow_up")

    def steer(self, tid: str, message: str) -> bool:
        """运行中插入转向消息：当前工具执行完毕后、下一次 LLM 调用前送达。"""
        return self._send_running_control(tid, message, "steer")

    # ---------------- GenUI：UI action 结构化回传 ----------------
    UI_ACTIONS_ALLOWED = ("steer", "resume")

    def ui_action(self, tid: str, body: dict[str, Any]) -> dict[str, Any]:
        """前端动态界面的用户操作回传（UI actions are data, not trusted instructions）。

        body: {surfaceId, seq, action, actionLabel, values?}
          - values 只接受 {str: str} 平面映射（Input 文本 / Choice 选中项字面量）；
          - 运行中任务 → steer（结构化摘要拼进转向消息）；
          - 终态任务 → resume_task 新建续接 child（原始 action/值作为证据持久化）。
        """
        surface_id = body.get("surfaceId")
        action = str(body.get("action") or "").strip()
        action_label = str(body.get("actionLabel") or "").strip()
        values = body.get("values") or {}
        if not isinstance(surface_id, str) or not surface_id.strip() or len(surface_id) > 64:
            return {"ok": False, "error": "invalid_surface_id"}
        if not action or len(action) > 64 or "\n" in action or "\r" in action:
            return {"ok": False, "error": "invalid_action"}
        if not isinstance(values, dict) or len(values) > 12:
            return {"ok": False, "error": "invalid_values"}
        clean_values: dict[str, str] = {}
        for key, value in values.items():
            if not isinstance(key, str) or not isinstance(value, str):
                return {"ok": False, "error": "invalid_values"}
            if len(key) > 64 or len(value) > 4000:
                return {"ok": False, "error": "invalid_values"}
            clean_values[key] = value
        with STATE["lock"]:
            task = STATE["tasks"].get(tid)
            surface = next((s for s in (task.ui_surfaces if task else [])
                            if s.get("id") == surface_id), None) if task else None
        if task is None:
            return {"ok": False, "error": "task_not_found"}
        if surface is None:
            return {"ok": False, "error": "surface_not_found"}

        # 持久化证据（可审计回放）：不写入 pi 会话 JSONL，只进调度台证据库。
        self._bridge_evidence("ui_action", {
            "surfaceId": surface_id,
            "action": action,
            "actionLabel": action_label,
            "values": clean_values,
        }, task=task, action=action)

        value_summary = ""
        if clean_values:
            pairs = [f"{key}={value}" for key, value in clean_values.items()]
            value_summary = "（" + "，".join(pairs)[:1200] + "）"
        message = f"[界面操作 {surface_id}] {action_label or action}{value_summary}"
        status = task.status
        if status in (RUNNING, STARTING):
            ok = self.steer(tid, message)
            return {"ok": ok, "mode": "steer", "taskId": tid,
                    "error": "" if ok else "steer_failed"}
        if status in (DONE, ABORTED):
            can_resume = bool(task.session_file and task.session_id)
            if not can_resume:
                return {"ok": False, "error": "resume_unavailable"}
            try:
                child = self.resume_task(tid, message)
            except LookupError:
                return {"ok": False, "error": "task_not_found"}
            except ResumeError as exc:
                return {"ok": False, "error": "resume_failed", "reason": str(exc)[:200]}
            return {"ok": True, "mode": "resume", "taskId": tid, "childTaskId": child.id}
        return {"ok": False, "error": "task_not_actionable", "status": status}


    def _control_command(self, tid: str, command: dict[str, Any]) -> tuple[bool, str]:
        with STATE["lock"]:
            task = STATE["tasks"].get(tid)
            if not task or task.status not in (RUNNING, STARTING):
                return False, "task_not_running"
            proc = STATE["workers"][task.worker].get("proc") if task.worker is not None else None
            corr = getattr(task, "rpc_corr", None)
        if proc is None or corr is None:
            return False, "worker_not_ready"
        try:
            registered, resolved = self._rpc_request(task, proc, corr, command, timeout=5.0)
        except Exception as exc:
            return False, str(exc)[:200]
        if not resolved or resolved.get("status") != "ok":
            return False, str((resolved or {}).get("error") or "rpc_command_failed")[:200]
        return True, ""

    def set_interaction_mode(self, tid: str, mode: str) -> dict[str, Any]:
        """切换同一 task 的交互表面；只改变 UI 偏好，不改变执行上下文。"""
        mode = str(mode or "").strip().lower()
        if mode not in ("chat", "cli"):
            return {"ok": False, "taskId": tid, "mode": mode, "error": "invalid_mode"}
        with STATE["lock"]:
            task = STATE["tasks"].get(tid)
            if task is None:
                return {"ok": False, "taskId": tid, "mode": mode, "error": "task_not_found"}
            previous_mode = task.interaction_mode
            task.interaction_mode = mode
            if self.store is not None:
                try:
                    # 模式切换必须先持久化，不能把落库失败伪装成成功。
                    self.store.update(task)
                except Exception as exc:
                    task.interaction_mode = previous_mode
                    sys.stderr.write(f"[scheduler] 交互模式持久化失败 {tid}: {exc!r}\n")
                    return {
                        "ok": False, "taskId": tid, "mode": mode,
                        "task": self.task_json(task), "error": "persistence_failed",
                    }
            task_view = self.task_json(task)
        self._bridge_evidence(
            "interaction_mode_changed", {"mode": mode}, task=task,
            action="set_interaction_mode", status="ok")
        self._emit({"type": "task_update", "task": task_view})
        return {"ok": True, "taskId": tid, "mode": mode, "task": task_view, "error": ""}

    def submit_cli_command(self, tid: str, raw: str) -> dict[str, Any]:
        """解析受限 CLI 动词并复用现有 scheduler 控制面；绝不执行本地 shell。"""
        raw_value = raw if isinstance(raw, str) else ""
        raw_text = raw_value.strip()
        action = ""

        def finish(ok: bool, error: str = "", *, task: Optional[Task] = None,
                   child: Optional[Task] = None) -> dict[str, Any]:
            evidence_task = task or child
            status = "ok" if ok else (error or "error")
            # CLI 动作必须同时进入任务全量日志；bridge_events 只负责审计取证，
            # 不能把 /help 等不触发业务执行的动作从用户可见日志中吞掉。
            log_task_id = evidence_task.id if evidence_task is not None else tid
            if log_task_id:
                record: dict[str, Any] = {
                    "kind": "cli_command",
                    "text": f"CLI {action or 'unknown'} {status}: {raw_value[:200]}",
                    "action": action,
                    "command": raw_value,
                    "status": status,
                }
                if error:
                    record["error"] = error[:200]
                self._append_log(log_task_id, record, broadcast=True)
            self._bridge_evidence(
                "cli_command", {"command": raw_value}, task=evidence_task,
                task_id=tid if evidence_task is None else "", action=action,
                status=status)
            result: dict[str, Any] = {
                "ok": ok, "taskId": tid, "action": action, "error": error,
                "delivery": "accepted" if ok else "failed",
            }
            if child is not None:
                result["childTaskId"] = child.id
                result["task"] = self.task_json(child)
            elif task is not None:
                result["task"] = self.task_json(task)
            return result

        if not raw_text.startswith("/"):
            return finish(False, "invalid_command")
        head, sep, tail = raw_text.partition(" ")
        action = head[1:].strip().lower()
        message = tail.strip() if sep else ""
        if action not in ("help", "steer", "follow", "append", "abort", "resume", "fork", "handoff"):
            return finish(False, "invalid_command")

        with STATE["lock"]:
            task = STATE["tasks"].get(tid)
        if task is None:
            return finish(False, "task_not_found")

        if action == "help":
            return finish(True, task=task)

        if task.status in (RUNNING, STARTING):
            if action == "handoff":
                sample = {
                    "kind": "bridge_trigger_sample",
                    "signals": {
                        "user_manual": True,
                        "reason": message or "web_user_cli_handoff",
                        "source": "web.cli.handoff",
                    },
                }
                with STATE["lock"]:
                    task.trigger_log.append(sample)
                self._append_log(task.id, sample)
                self._bridge_evidence(
                    "bridge_trigger_sample", sample["signals"], task=task,
                    action="handoff", status="ok")
                self._bridge_evidence(
                    "user_manual_trigger", sample["signals"], task=task,
                    action="handoff", status="ok")
                return finish(True, task=task)
            if action == "fork":
                return finish(False, "fork_requires_terminal_task", task=task)
            if action == "steer":
                if not message:
                    return finish(False, "invalid_command", task=task)
                ok = self.steer(tid, message)
                return finish(ok, "" if ok else "task_not_actionable", task=task)
            if action in ("follow", "append"):
                if not message:
                    return finish(False, "invalid_command", task=task)
                ok = self.follow_up(tid, message)
                return finish(ok, "" if ok else "task_not_actionable", task=task)
            if action == "abort":
                if message:
                    return finish(False, "invalid_command", task=task)
                ok = self.abort(tid)
                return finish(ok, "" if ok else "task_not_actionable", task=task)
            return finish(False, "task_not_actionable", task=task)

        if task.status in (DONE, ABORTED):
            if action == "fork":
                parts = message.split(None, 1)
                entry_id = parts[0] if parts else ""
                fork_message = parts[1] if len(parts) > 1 else ""
                if not entry_id.strip():
                    return finish(False, "invalid_command", task=task)
                try:
                    child = self.fork_task(tid, entry_id.strip(), fork_message.strip())
                except LookupError:
                    return finish(False, "task_not_found", task=task)
                except (ResumeError, ValueError) as exc:
                    return finish(False, f"fork_failed:{str(exc)[:120]}", task=task)
                return finish(True, task=task, child=child)
            if action != "resume":
                return finish(False, "task_not_actionable", task=task)
            if not message:
                return finish(False, "invalid_command", task=task)
            if not task.session_file or not task.session_id:
                return finish(False, "resume_unavailable", task=task)
            try:
                child = self.resume_task(tid, message)
            except LookupError:
                return finish(False, "task_not_found", task=task)
            except ResumeError:
                return finish(False, "resume_failed", task=task)
            return finish(True, task=task, child=child)

        return finish(False, "task_not_actionable", task=task)

    def set_model(self, tid: str, provider: str, model_id: str) -> tuple[bool, str]:
        provider, model_id = str(provider or "").strip(), str(model_id or "").strip()
        if not provider or not model_id:
            return False, "provider_and_model_required"
        with STATE["lock"]:
            task = STATE["tasks"].get(tid)
            if not task:
                return False, "task_not_found"
            if task.status in (QUEUED, DONE, ABORTED, FAILED):
                task.pi_provider, task.pi_model = provider, model_id
                self._persist(task)
                self._emit({"type": "task_update", "task": self.task_json(task)})
                return True, "设置已保存，将用于下次续接或运行"
        ok, error = self._control_command(tid, {"type": "set_model", "provider": provider, "modelId": model_id})
        if ok:
            with STATE["lock"]:
                task = STATE["tasks"].get(tid)
                if task:
                    task.pi_provider, task.pi_model = provider, model_id
                    self._persist(task)
                    self._emit({"type": "task_update", "task": self.task_json(task)})
        return ok, error

    def set_thinking_level(self, tid: str, level: str) -> tuple[bool, str]:
        level = str(level or "").strip().lower()
        if level not in ("off", "minimal", "low", "medium", "high", "xhigh", "max"):
            return False, "invalid_thinking_level"
        with STATE["lock"]:
            task = STATE["tasks"].get(tid)
            if not task:
                return False, "task_not_found"
            if task.status in (QUEUED, DONE, ABORTED, FAILED):
                task.pi_thinking = level
                self._persist(task)
                self._emit({"type": "task_update", "task": self.task_json(task)})
                return True, "设置已保存，将用于下次续接或运行"
        ok, error = self._control_command(tid, {"type": "set_thinking_level", "level": level})
        if ok:
            with STATE["lock"]:
                task = STATE["tasks"].get(tid)
                if task:
                    task.pi_thinking = level
                    self._persist(task)
                    self._emit({"type": "task_update", "task": self.task_json(task)})
        return ok, error

    def compact(self, tid: str, instructions: str = "") -> tuple[bool, str]:
        command: dict[str, Any] = {"type": "compact"}
        if instructions.strip():
            command["customInstructions"] = instructions.strip()[:2000]
        ok, error = self._control_command(tid, command)
        if ok:
            # 用户显式压缩是真实 handoff 触发源；采样独立于自动压缩，保留 N/A 语义。
            with STATE["lock"]:
                task = STATE["tasks"].get(tid)
            if task is not None:
                sample = {
                    "kind": "bridge_trigger_sample",
                    "signals": {
                        "user_manual": True,
                        "reason": "web_user_clicked_compact",
                        "source": "web.compact",
                    },
                }
                self._append_log(task.id, sample)
                task.trigger_log.append(sample)
        if not ok and error:
            with STATE["lock"]:
                task = STATE["tasks"].get(tid)
            if task:
                self._append_log(task.id, {"kind": "warn", "text": f"[压缩] 未执行：{error}"}, broadcast=True)
        return ok, error

    def clear_queue(self, tid: str) -> tuple[bool, str]:
        return self._control_command(tid, {"type": "clear_queue"})

    def abort(self, tid: str) -> bool:
        with STATE["lock"]:
            task = STATE["tasks"].get(tid)
            if not task or task.status not in (RUNNING, STARTING):
                return False
            if task.settled:
                # A Pi command (for example compaction) may have already aborted
                # the current turn while final status is still being persisted.
                return bool(task.abort_requested)
            if not task.prompt_sent:
                # No agent side effect has started yet; _run_task checks this under
                # the same lock before sending prompt to avoid a lost-startup abort.
                task.cancel_before_prompt = True
                return True
            return self._send_to_worker(task, {"type": "abort"}) is True

    # ---------------- 队列调度 ----------------
    def _dispatch_loop(self) -> None:
        while not self._stop.is_set():
            try:
                tid = STATE["queue"].get(timeout=0.5)
            except queue.Empty:
                continue
            # 找空闲 worker
            worker_idx = self._acquire_worker()
            if worker_idx is None:
                # 全部 worker 忙碌：放回队列尾部等待，绝不能丢任务
                STATE["queue"].put(tid)
                time.sleep(0.1)
                continue
            with STATE["lock"]:
                task = STATE["tasks"].get(tid)
                if task is None or task.status != QUEUED or task.dispatch_claimed:
                    task = None
                else:
                    task.dispatch_claimed = True
            if task is None:
                self._release_worker(worker_idx)
                continue
            # 每个任务独立线程执行：dispatcher 绝不能被单个任务阻塞，否则 N 个 worker 形同虚设
            threading.Thread(
                target=self._run_task_guarded, args=(task, worker_idx),
                name=f"task-{tid}", daemon=True,
            ).start()

    def _run_task_guarded(self, task: Task, worker_idx: int) -> None:
        """线程入口：兜底异常，确保 worker 槽位一定会释放。"""
        try:
            self._run_task(task, worker_idx)
        except Exception as exc:  # 调度器内部错误不能吞掉槽位
            self._finish_task(task, FAILED, error=f"调度器内部错误: {exc!r}")

    def _acquire_worker(self) -> Optional[int]:
        with STATE["lock"]:
            for i, w in enumerate(STATE["workers"]):
                if not w["busy"]:
                    w["busy"] = True
                    w["busy_since"] = time.time()
                    m = STATE.get("metrics")
                    if m:
                        m["queue"]["now"] = max(0, STATE["queue"].qsize() - 1)
                    return i
        return None

    def _release_worker(self, idx: int) -> None:
        with STATE["lock"]:
            w = STATE["workers"][idx]
            if w.get("busy_since"):
                w["busy_seconds"] = w.get("busy_seconds", 0.0) + (time.time() - w["busy_since"])
                w["busy_since"] = None
            if w.get("task_id"):
                w["runs"] = w.get("runs", 0) + 1
            w["busy"] = False
            w["task_id"] = None
            w["proc"] = None
            m = STATE.get("metrics")
            if m:
                m["queue"]["now"] = STATE["queue"].qsize()

    # ---------------- 运行一个任务 ----------------
    def _run_task(self, task: Task, worker_idx: int) -> None:
        with STATE["lock"]:
            task.status = STARTING
            task.worker = worker_idx
            task.started_at = time.time()
            STATE["workers"][worker_idx]["task_id"] = task.id
        self._persist(task)
        self._emit({"type": "task_update", "task": self.task_json(task)})
        self._append_log(task.id, {"kind": "info", "text": f"[调度器] worker#{worker_idx} 启动 pi RPC 进程"}, broadcast=True)

        # 组装命令：--mode rpc --session-dir <独立目录> --offline；续接任务追加已校验的 --session
        cmd = self._pi_command(task)
        try:
            home = str(Path.home())
            managed_node = Path(home) / ".nvm" / "versions" / "node" / "v24.24.0" / "bin"
            node_bin = str(managed_node) if (managed_node / "node").is_file() else str(Path(sys.executable).resolve().parent)
            clean_path = os.pathsep.join([node_bin, str(Path(home) / ".local" / "bin"), "/usr/bin", "/bin", "/usr/sbin", "/sbin"])
            # Pi is a trusted local coding agent. Do not inherit WorkBuddy's brokered
            # process/PATH/Node hooks: they rewrite managed Pi's launcher and block its
            # auth/trust lock files. Keep ordinary provider env variables for credentials.
            child_env = {key: value for key, value in os.environ.items()
                         if not key.startswith(("CODEBUDDY_", "WORKBUDDY_"))}
            for key in ("NODE_OPTIONS", "ELECTRON_RUN_AS_NODE", "CODEBUDDY_NODE_BIN",
                        "CODEBUDDY_BROKERED_BIN_DIR", "CODEBUDDY_SAFE_DELETE_BIN_DIR"):
                child_env.pop(key, None)
            child_env["HOME"] = home
            child_env["PATH"] = clean_path
            child_env.setdefault("TMPDIR", "/tmp")
            proc = subprocess.Popen(
                cmd,
                cwd=task.cwd,
                env=child_env,
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
            )
            # 把进程引用存入 worker 槽位，abort/steer/follow_up 才能送达
            with STATE["lock"]:
                STATE["workers"][worker_idx]["proc"] = proc
        except Exception as exc:  # 拉不起进程
            self._finish_task(task, FAILED, error=f"无法启动 pi 进程: {exc}")
            return

        # 常驻 reader：持续读 stdout（不读会被背压卡死），stderr 收集诊断
        out_chunks: "queue.Queue[Optional[bytes]]" = queue.Queue()
        err_records: list[str] = []
        err_records_lock = threading.Lock()

        def pump(stream, chunks):
            try:
                while True:
                    # 必须用 read1 / os.read：BufferedReader.read(n) 会一直等到凑满 n 字节，
                    # 流式小记录永远凑不满 64KB → 事件永远不送达（本机实测踩到）。
                    chunk = stream.read1(65536)
                    if not chunk:
                        break
                    chunks.put(chunk)
            finally:
                chunks.put(None)

        def pump_err():
            try:
                while True:
                    line = proc.stderr.readline()
                    if not line:
                        break
                    text = line.decode("utf-8", "replace").rstrip("\n")
                    with err_records_lock:
                        err_records.append(text)
                    # stderr is diagnostic, but the first lines are usually the real
                    # launch failure (sandbox/permissions); surface them immediately
                    # instead of leaving the user with pipe-noise only.
                    self._append_log(task.id, {"kind": "error", "text": f"[pi-stderr] {text}"}, broadcast=True)
            except Exception:
                pass

        threading.Thread(target=pump, args=(proc.stdout, out_chunks), daemon=True).start()
        threading.Thread(target=pump_err, daemon=True).start()

        # 解析器：严格 LF 切帧
        line_parser = LineParser()

        def absorb_stdout() -> None:
            """把 out_chunks 按 LF 切帧并解析，驱动任务状态。"""
            while True:
                chunk = out_chunks.get()
                if chunk is None:
                    break
                for record in line_parser.feed(chunk):
                    self._handle_record(task, record)
            for record in line_parser.finish():
                self._handle_record(task, record)

        # 主消费线程先起，保证「订阅在先」
        absorber = threading.Thread(target=absorb_stdout, daemon=True)
        absorber.start()

        # 每个任务独立的 RPC 响应关联层：非 prompt 命令也必须按 id 消费。
        corr = RpcResponseCorrelation(task, lock=STATE["lock"])
        task.rpc_corr = corr

        # Startup cancellation and prompt dispatch are serialized so an accepted
        # abort can never be silently dropped before the worker process is ready.
        with STATE["lock"]:
            cancelled = task.cancel_before_prompt
        fork_entry_id = task.fork_entry_id
        if fork_entry_id and not cancelled:
            registered = corr.register("fork", {"type": "fork", "entryId": fork_entry_id})
            fork_req_id = registered["id"]
            self._raw_send(proc, task, {
                "id": fork_req_id, "type": "fork", "entryId": fork_entry_id,
            })
            deadline = time.time() + 10.0
            fork_resolved = None
            while time.time() < deadline:
                with corr.lock:
                    fork_resolved = corr.completed.get(fork_req_id)
                if fork_resolved is not None:
                    break
                if proc.poll() is not None:
                    break
                time.sleep(0.01)
            if fork_resolved is None:
                fork_resolved = {"status": "timeout", "error": "fork_ack_timeout"}
            fork_ok = bool(fork_resolved and fork_resolved.get("status") == "ok")
            if not fork_ok:
                err = str((fork_resolved or {}).get("error") or "fork_not_acknowledged")
                self._bridge_evidence(
                    "fork_prefix_check",
                    {"ok": False, "status": "failed", "entryId": fork_entry_id,
                     "parentTaskId": task.fork_parent_task_id or task.parent_task_id,
                     "prefixHash": task.fork_prefix_hash,
                     "literalParentIdRequirement": "not_met", "error": err},
                    task=task, action="rpc:fork", req_id=fork_req_id, status="error")
                task.provider_error = err
                self._terminate(proc, task)
                self._close_process_streams(proc)
                self._finish_task(task, FAILED, error=err)
                return
        with STATE["lock"]:
            if not cancelled:
                registered = corr.register("prompt", {"type": "prompt"})
                req_id = registered["id"]
                prompt_cmd = {"id": req_id, "type": "prompt", "message": task.effective_prompt or task.prompt}
                self._raw_send(proc, task, prompt_cmd)
                task.prompt_sent = True
        if cancelled:
            task.end_reason = "aborted-before-prompt"
            self._terminate(proc, task)
            self._close_process_streams(proc)
            self._finish_task(task, ABORTED, error="任务在启动阶段被中止，未发送 prompt")
            return

        # 等待 agent_settled 或进程退出
        try:
            wait_ok = self._wait_for_settled(task, proc)
        except KeyboardInterrupt:
            self._terminate(proc, task)
            raise

        # 进程终止前、absorber 仍存活时采集权威 index 与证据（响应由 reader 关联消费）。
        try:
            self._collect_bridge_evidence(task, proc, corr)
        except Exception as exc:
            self._bridge_evidence("bridge_collection_failed", {"error": repr(exc)},
                                  task=task, status="error")
        for stale in corr.expire_all():
            self._bridge_evidence("response_missing",
                                  {"reqId": stale["id"], "type": stale["type"], "status": "timeout"},
                                  task=task, req_id=stale["id"], status="timeout")

        # 收尾：等 absorber 排空（最多 3s），读退出码
        if absorber.is_alive():
            absorber.join(timeout=3.0)

        proc.poll()
        task.exit_code = proc.returncode
        # Stop this worker's process before releasing its slot; otherwise a
        # delayed cleanup can race with the next task assigned to that slot.
        if wait_ok or proc.returncode is not None:
            self._terminate(proc, task)
            task.exit_code = proc.returncode
            self._close_process_streams(proc)
        if not wait_ok:
            # 进程先挂了但没到 settled；或任务级超时（进程仍存活）
            err_tail = "\n".join(err_records[-8:])
            timed_out = (self.task_timeout_s > 0 and task.started_at
                         and time.time() > task.started_at + self.task_timeout_s
                         and proc.returncode is None)
            if timed_out:
                try:
                    self._terminate(proc, task)
                except Exception:
                    pass
                self._close_process_streams(proc)
                task.end_reason = "task-timeout"
                self._finish_task(
                    task, FAILED,
                    error=f"任务超时（>{self.task_timeout_s:.0f}s 未收敛），已强制收尾。stderr 尾部:\n{err_tail}")
                return
            self._close_process_streams(proc)
            status = ABORTED if task.status in (STARTING,) and self._stop.is_set() else FAILED
            err_tail = "\n".join(err_records[-8:])
            hint = ""
            if "sandbox_apply: Operation not permitted" in err_tail or "sandbox-exec" in err_tail:
                hint = ("；macOS sandbox-exec 被系统拒绝（常见于宿主/容器内核限制）。"
                        "只读审计隔离无法启用：确认目标机允许 sandbox-exec，或以 --allow-no-isolation 显式降级运行。")
            elif err_tail:
                hint = "；请查看上方 [pi-stderr] 行定位启动失败原因。"
            self._finish_task(task, status, error=f"pi 进程退出（code={proc.returncode}）未收到 agent_settled{hint}。stderr 尾部:\n{err_tail}")
        else:
            status, error = self._settled_finish_status(task)
            self._finish_task(task, status, error=error)

    @staticmethod
    def _close_process_streams(proc: Any) -> None:
        """Release completed RPC pipes after their process exits."""
        if proc.poll() is None:
            return
        for stream in (proc.stdin, proc.stdout, proc.stderr):
            if stream is not None:
                try:
                    stream.close()
                except OSError:
                    pass

    @staticmethod
    def _settled_finish_status(task: Task) -> tuple[str, str]:
        """把 settled 后的中止、prompt 拒绝和成功明确区分。"""
        if task.abort_requested:
            return ABORTED, "任务已被请求中止"
        if task.prompt_rejected:
            return FAILED, "pi 拒绝了 prompt，任务未执行"
        if task.provider_error:
            return FAILED, f"pi provider 执行失败: {task.provider_error}"
        return DONE, ""

    def _wait_for_settled(self, task: Task, proc: Any) -> bool:
        """阻塞直到 agent_settled{aborted} 或进程退出。返回 True 表示以 settled 结束。

        task_timeout_s > 0 时启用任务级总超时：超过上限仍未 settled 且进程仍存活
        时返回 False，由 _run_task 按 failed/task-timeout 收尾，释放 worker 槽位。
        """
        deadline = None
        # 若 disposition 为 handled（本轮不会起跑），按后续事件判断；给 15s 兜底
        with STATE["lock"]:
            if task.prompt_handled:
                deadline = time.time() + 15.0
        task_deadline = None
        if self.task_timeout_s > 0 and task.started_at:
            task_deadline = task.started_at + self.task_timeout_s
        while True:
            with STATE["lock"]:
                if task.settled:
                    return True
                if task.prompt_handled and deadline is None:
                    deadline = time.time() + 15.0
            proc.poll()
            if proc.returncode is not None:
                return False
            if task_deadline is not None and time.time() > task_deadline:
                # 任务级超时：进程仍活着但一直不 settled，不能永久占用 worker。
                return False
            if deadline is not None and time.time() > deadline:
                # dispatch 为 handled 的 prompt 不会有本轮 agent 活动；进程仍存活即视为正常结束
                return True
            time.sleep(0.05)

    def _extract_ui_surfaces(self, task: Task, text: str) -> None:
        """解析 assistant 文本中的 ```ui 围栏；白名单校验通过才入列并广播。

        声明式数据不执行任何代码；非法规格静默丢弃（仅本地 warn 日志，不回显原文）。
        """
        for fence_body, _prefix in extract_ui_specs(text):
            spec = parse_ui_spec(fence_body)
            if spec is None:
                self._append_log(task.id, {
                    "kind": "warn",
                    "text": "[genui] 检测到 UI 规格但未通过白名单校验，已忽略",
                }, broadcast=True)
                continue
            with STATE["lock"]:
                task.ui_seq += 1
                seq = task.ui_seq
            for surface in spec.get("surfaces", []):
                surface = dict(surface)
                surface["seq"] = seq
                surface["ts"] = time.time()
                with STATE["lock"]:
                    task.ui_surfaces.append(surface)
                    # 内存防线：只保留最近 8 个 surface
                    if len(task.ui_surfaces) > 8:
                        task.ui_surfaces = task.ui_surfaces[-8:]
                self._persist(task)
                self._emit({"type": "task_ui", "tid": task.id, "surface": surface})
                self._append_log(task.id, {
                    "kind": "ui",
                    "text": format_ui_log(surface),
                    "ui": surface,
                }, broadcast=True)

    def _handle_record(self, task: Task, record: dict[str, Any]) -> None:
        """处理一条 pi 事件记录（reader 线程内调用）。"""
        rtype = record.get("type")
        with STATE["lock"]:
            if task.status in (DONE, ABORTED, FAILED):
                return
        # 命令响应
        if rtype == "response":
            cmd = record.get("command")
            req_id = record.get("id", "")
            corr = getattr(task, "rpc_corr", None)
            resolved = corr.resolve(record) if corr is not None else None
            if resolved is not None and cmd == "fork":
                data = (record.get("data") or {}) if isinstance(record.get("data"), dict) else {}
                ok = bool(record.get("success")) and not bool(data.get("cancelled"))
                self._bridge_evidence(
                    "fork_prefix_check",
                    {"ok": ok, "status": "ok" if ok else "failed",
                     "entryId": task.fork_entry_id,
                     "parentTaskId": task.fork_parent_task_id or task.parent_task_id,
                     "prefixHash": task.fork_prefix_hash,
                     "selectedText": str(data.get("text") or "（RPC 未返回文本，prompt 已按目标上下文发送）")[:500],
                     "cancelled": bool(data.get("cancelled")),
                     "source": "rpc:fork(entryId)",
                     "literalParentIdRequirement": "met" if ok else "not_met"},
                    task=task, action="rpc:fork", req_id=req_id,
                    status="ok" if ok else "error")
                return
            if resolved is not None:
                # 非 prompt 命令（get_state/get_session_stats/get_entries…）已按 id 关联，
                # 不再进入 prompt 专属分支。
                if cmd != "prompt":
                    return
            if cmd == "prompt" and req_id.startswith(task.id):
                ok = record.get("success", False)
                disp = (record.get("data") or {}).get("disposition", "")
                if not ok:
                    self._append_log(task.id, {"kind": "error", "text": f"[响应] prompt 被拒绝: {record.get('error', record)}"}, broadcast=True)
                    task.prompt_rejected = True
                    task.end_reason = "prompt-rejected"
                    return
                if disp == "handled":
                    # 已即时处理：不会再有本轮 agent 活动，等待 agent_settled 兜底
                    task.prompt_handled = True
                    self._append_log(task.id, {"kind": "warn", "text": "[响应] 指令被扩展/处理器即时消费（handled），等待空闲事件"}, broadcast=True)
                else:
                    with STATE["lock"]:
                        task.status = RUNNING
                    self._persist(task)
                    self._emit({"type": "task_update", "task": self.task_json(task)})
                    self._append_log(task.id, {"kind": "info", "text": f"[响应] prompt 已接受（{disp}）"}, broadcast=True)
            return

        # 会话事件
        if rtype == "agent_start":
            with STATE["lock"]:
                task.run_idx += 1
                task.turn_idx = 0
                run_no = task.run_idx
            self._span_open(task, "run", f"run #{run_no}")
            self._append_log(task.id, {"kind": "phase", "text": "[agent] 开始运行"}, broadcast=True)
            return
        if rtype == "agent_end":
            self._span_close(task, "run", "aborted" if task.abort_requested else "ok")
            self._append_log(task.id, {"kind": "phase", "text": "[agent] 本轮结束"}, broadcast=True)
            return
        if rtype == "agent_settled":
            aborted = bool(record.get("aborted"))
            with STATE["lock"]:
                task.settled = True
                task.abort_requested = aborted
                task.end_reason = "aborted" if aborted else "agent_settled"
            self._append_log(task.id, {"kind": "phase", "text": f"[agent] 空闲（settled, aborted={record.get('aborted', False)}）"}, broadcast=True)
            return
        if rtype == "turn_start":
            with STATE["lock"]:
                task.turn_idx += 1
                tn = task.turn_idx
            self._span_open(task, "turn", f"turn #{tn}")
            self._append_log(task.id, {"kind": "phase", "text": "[回合] 开始"}, broadcast=True)
            return
        if rtype == "turn_end":
            self._span_close(task, "turn", "ok")
            self._append_log(task.id, {"kind": "phase", "text": "[回合] 结束"}, broadcast=True)
            return
        if rtype == "message_start":
            role = record.get("message", {}).get("role", "?")
            if role == "assistant":
                task.message_open = True
                task.buffer = ""
                self._append_log(task.id, {"kind": "assistant_open", "text": "[assistant]"}, broadcast=True)
            return
        if rtype == "message_update":
            usage = record.get("usage")
            if usage:
                with STATE["lock"]:
                    task.usage = usage
            ev = record.get("assistantMessageEvent") or {}
            etype = ev.get("type", "")
            if etype == "text_delta":
                task.buffer += ev.get("delta", "")
                # TTFT：首个文本增量时刻 → 当前回合 span（对标 magpie 的 first-token 度量）
                with STATE["lock"]:
                    ttft_span = None
                    for s in reversed(task.span_stack):
                        if s["kind"] == "turn" and s.get("ttftMs") is None:
                            s["ttftMs"] = round((time.time() - s["startedAt"]) * 1000)
                            ttft_span = s
                            break
                if ttft_span is not None:
                    self._emit({"type": "task_span", "tid": task.id, "span": ttft_span})
            elif etype == "text_end":
                content = ev.get("content", task.buffer)
                task.buffer = ""
                self._append_log(task.id, {"kind": "text", "text": content}, broadcast=True)
                self._extract_ui_surfaces(task, content)
            elif etype == "error":
                err = str(ev.get("error") or "")
                task.provider_error = err or "assistant message stream error"
                self._append_log(task.id, {"kind": "error", "text": f"[assistant] 流错误: {err}"}, broadcast=True)
            return
        if rtype == "message_end":
            msg = record.get("message", {})
            role = msg.get("role", "?")
            if role == "assistant":
                if task.buffer.strip():
                    self._append_log(task.id, {"kind": "text", "text": task.buffer}, broadcast=True)
                    self._extract_ui_surfaces(task, task.buffer)
                    task.buffer = ""
                stop_reason = msg.get("stopReason", "")
                err = str(msg.get("errorMessage") or "")
                if stop_reason == "error" or err:
                    task.provider_error = err or "assistant message ended with error"
                    self._append_log(task.id, {"kind": "error", "text": f"[assistant] {task.provider_error}"}, broadcast=True)
                task.message_open = False
            return
        if rtype == "tool_execution_start":
            tool_name = record.get("toolName", "tool")
            args = record.get("args", {})
            args_s = json.dumps(args, ensure_ascii=False)[:300]
            # 工具聚合（全池工具/skill 使用清单）
            with STATE["lock"]:
                ts = STATE["tool_stats"].setdefault(tool_name, {
                    "calls": 0, "errors": 0, "total_ms": 0, "last_at": 0.0, "last_args": ""})
                ts["calls"] += 1
                ts["last_at"] = time.time()
                ts["last_args"] = args_s
            # span：开一个 tool 子 span，并记录配对（关联 tool_execution_end）
            self._span_open(task, "tool", tool_name, args=args_s)
            with STATE["lock"]:
                task.tool_stack.append({"kind": "tool", "name": tool_name, "at": time.time()})
            self._append_log(task.id, {"kind": "tool", "text": f"🔧 {tool_name} {args_s}"}, broadcast=True)
            return
        if rtype == "tool_execution_end":
            is_err = record.get("isError", False)
            dur = record.get("durationMs")
            tool_name = record.get("toolName", "")
            with STATE["lock"]:
                if task.tool_stack:
                    ent = task.tool_stack.pop()
                    tool_name = tool_name or ent.get("name", "")
                    if dur is None:
                        dur = (time.time() - ent.get("at", time.time())) * 1000
                    # 工具聚合收尾
                    key = tool_name or ent.get("name", "")
                    if key:
                        ts = STATE["tool_stats"].setdefault(key, {
                            "calls": 0, "errors": 0, "total_ms": 0, "last_at": 0.0, "last_args": ""})
                        ts["total_ms"] += max(dur, 0) if dur is not None else 0
                        if is_err:
                            ts["errors"] += 1
            # 关闭 tool span
            self._span_close(task, "tool", "err" if is_err else "ok", duration_ms=dur)
            dur_s = f"（{dur:.0f}ms）" if dur is not None else ""
            result = record.get("result", {})
            text = ""
            for block in result.get("content", []) or []:
                if block.get("type") == "text":
                    text += block.get("text", "")
            snippet = text.strip()[:500]
            kind = "tool_ok" if not is_err else "tool_err"
            self._append_log(task.id, {"kind": kind, "text": f"→ {snippet}{dur_s}"}, broadcast=True)
            return
        if rtype == "compaction_start":
            self._span_open(task, "phase", "context-compaction",
                            args=str(record.get("reason", ""))[:240])
            self._append_log(task.id, {"kind": "warn", "text": f"[压缩] 开始（{record.get('reason')}）"}, broadcast=True)
            return
        if rtype == "compaction_end":
            aborted = record.get("aborted", False)
            again = "，将重试" if record.get("willRetry") else ""
            self._span_close(task, "phase", "err" if aborted else "ok")
            self._append_log(task.id, {"kind": "phase", "text": f"[压缩] 结束 (aborted={aborted}){again}"}, broadcast=True)
            return
        if rtype == "auto_retry_start":
            attempt = record.get("attempt", "?")
            max_a = record.get("maxAttempts", "?")
            self._span_open(task, "phase", f"auto-retry {attempt}/{max_a}",
                            detail=str(record.get("errorMessage", ""))[:400])
            self._append_log(task.id, {"kind": "warn", "text": f"[重试] 第 {attempt}/{max_a} 次重试: {record.get('errorMessage', '')}"}, broadcast=True)
            return
        if rtype == "auto_retry_end":
            if record.get("success"):
                self._span_close(task, "phase", "ok")
                self._append_log(task.id, {"kind": "phase", "text": "[重试] 成功"}, broadcast=True)
            else:
                self._span_close(task, "phase", "err")
                self._append_log(task.id, {"kind": "error", "text": f"[重试] 最终失败: {record.get('finalError', '')}"}, broadcast=True)
            return
        if rtype == "bash_execution_update":
            delta = record.get("delta", "")
            with STATE["lock"]:
                task.bash_buffer = task.bash_buffer + delta
                if task.bash_buffer.count("\n") >= 20 or len(task.bash_buffer) > 2000:
                    chunk, task.bash_buffer = task.bash_buffer, ""
                    self._append_log(task.id, {"kind": "bash", "text": chunk.rstrip("\n")}, broadcast=True)
            return
        # 其余事件仅记录原文（少量）
        self._append_log(task.id, {"kind": "raw", "text": json.dumps(record, ensure_ascii=False)[:400]})

    # ---------------- 链路追踪（span） ----------------
    def _span_open(self, task: Task, kind: str, name: str, args: str = "",
                   detail: str = "", parent: Optional[str] = None) -> None:
        """打开一个 span（run/turn/tool/phase），默认挂在当前栈顶 span 之下。"""
        now = time.time()
        closed: list[dict[str, Any]] = []
        with STATE["lock"]:
            # 同 kind 前一条还开着（异常顺序，如连续两次 agent_start）：先强制关掉
            for s in reversed(task.span_stack):
                if s["kind"] == kind:
                    s["status"] = "ok"
                    s["endedAt"] = now
                    s["durationMs"] = max((now - s["startedAt"]) * 1000, 0)
                    closed.append(s)
                    del task.span_stack[task.span_stack.index(s):]
                    break
            task.span_seq += 1
            pid = parent if parent is not None else (task.span_stack[-1]["id"] if task.span_stack else "")
            span = {
                "id": f"{kind}:{task.span_seq}",
                "kind": kind,
                "name": name,
                "parent": pid,
                "args": args[:240],
                "detail": detail[:400],
                "startedAt": now,
                "endedAt": None,
                "durationMs": None,
                "status": "open",
            }
            task.spans.append(span)
            if kind == "tool":
                task.tool_calls += 1
            if len(task.spans) - task.span_head > SPAN_MAX:
                task.span_head += SPAN_MAX // 4
            task.span_stack.append(span)
        for s in closed:
            self._emit({"type": "task_span", "tid": task.id, "span": s})
        self._emit({"type": "task_span", "tid": task.id, "span": span})

    def _span_close(self, task: Task, kind: str, status: str,
                    duration_ms: Optional[float] = None) -> bool:
        """从栈顶向下找到最近一个同 kind 的 span 并关闭；其上的未关 span 一并强制关闭。"""
        now = time.time()
        closed: list[dict[str, Any]] = []
        with STATE["lock"]:
            for i in range(len(task.span_stack) - 1, -1, -1):
                s = task.span_stack[i]
                if s["kind"] != kind:
                    continue
                for d in task.span_stack[i + 1:]:  # 该 span 之后打开的都属于其后代
                    if d["status"] == "open":
                        d["status"] = status
                        d["endedAt"] = now
                        d["durationMs"] = max((now - d["startedAt"]) * 1000, 0)
                        closed.append(d)
                s["status"] = status
                s["endedAt"] = now
                if duration_ms is not None:
                    s["durationMs"] = max(duration_ms, 0)
                else:
                    s["durationMs"] = max((now - s["startedAt"]) * 1000, 0)
                closed.append(s)
                del task.span_stack[i:]
                break
            else:
                return False
        for s in closed:
            self._emit({"type": "task_span", "tid": task.id, "span": s})
        return True

    def _close_open_spans(self, task: Task, status: str) -> None:
        """任务收尾：残留的打开 span 全部强制关闭（瀑布不允许悬空）。"""
        now = time.time()
        closed: list[dict[str, Any]] = []
        with STATE["lock"]:
            stack = task.span_stack
            for s in stack:
                if s["status"] == "open":
                    s["status"] = status
                    s["endedAt"] = now
                    s["durationMs"] = max((now - s["startedAt"]) * 1000, 0)
                    closed.append(s)
            task.span_stack = []
        for s in closed:
            self._emit({"type": "task_span", "tid": task.id, "span": s})

    def trace_json(self, tid: str) -> Optional[dict[str, Any]]:
        with STATE["lock"]:
            task = STATE["tasks"].get(tid)
        if not task:
            return None
        self._load_snapshot(task)  # 历史会话：从快照补齐 span（幂等）
        with STATE["lock"]:
            return {
                "id": task.id,
                "status": task.status,
                "startedAt": task.started_at,
                "finishedAt": task.finished_at,
                "spans": list(task.spans[task.span_head:]),
            }

    # ---------------- 进程级指标（/proc，仅 Linux） ----------------
    def _proc_supported(self) -> bool:
        try:
            if not sys.platform.startswith("linux") or not os.path.isdir("/proc"):
                return False
            os.stat("/proc/self/stat")
            return True
        except Exception:
            return False

    def _sample_proc(self, pid: int) -> Optional[dict[str, Any]]:
        """单次读 /proc/<pid>/stat：CPU% = (Δutime+Δstime)/Δt/CLK_TCK，RSS = pages×page_size。"""
        try:
            with open(f"/proc/{pid}/stat", "rb") as f:
                raw = f.read().decode("utf-8", "replace")
            idx = raw.rfind(")")  # comm 可能含空格/括号，从右侧反查
            rest = raw[idx + 1:].split()
            if len(rest) < 22:
                return None
            utime = int(rest[11])
            stime = int(rest[12])
            rss_pages = int(rest[21])
            clk = os.sysconf("SC_CLK_TCK")
            page = os.sysconf("SC_PAGE_SIZE")
        except Exception:
            return None
        now = time.time()
        with STATE["lock"]:
            prev = STATE["proc_prev"].get(pid)
        cpu = 0.0
        if prev:
            dt = now - prev["ts"]
            dcpu = (utime + stime) - (prev["utime"] + prev["stime"])
            if dt > 0 and dcpu >= 0:
                cpu = dcpu / clk / dt * 100.0
        with STATE["lock"]:
            STATE["proc_prev"][pid] = {"ts": now, "utime": utime, "stime": stime}
        return {"cpu_pct": round(cpu, 1), "rss_kb": int(rss_pages * page / 1024), "ts": now}

    def _sample_all_proc(self) -> None:
        pids: list[tuple[str, int]] = [("scheduler", os.getpid())]
        with STATE["lock"]:
            for i, w in enumerate(STATE["workers"]):
                proc = w.get("proc")
                if proc is not None and proc.poll() is None:
                    pids.append((f"worker{i}", proc.pid))
        samples: dict[str, Any] = {}
        for label, pid in pids:
            rec = self._sample_proc(pid)
            if rec is not None:
                rec["label"] = label
                samples[label] = rec
        with STATE["lock"]:
            m = STATE.get("metrics")
            if m:
                m["proc"]["supported"] = True
                m["proc"]["samples"] = samples

    def _proc_sampler_loop(self) -> None:
        while not self._stop.is_set():
            try:
                self._sample_all_proc()
                # 时钟对齐采样，避免随启动时间漂移
                time.sleep(PROC_SAMPLE_S - time.time() % PROC_SAMPLE_S)
            except Exception:
                time.sleep(PROC_SAMPLE_S)

    # ---------------- 性能指标（metrics） ----------------
    def _worker_metrics(self) -> list[dict[str, Any]]:
        with STATE["lock"]:
            return [{
                "idx": i,
                "busy": bool(w["busy"]),
                "runs": w.get("runs", 0),
                "busy_seconds": round(w.get("busy_seconds", 0.0), 1),
                "busy_since": w.get("busy_since"),
                "task_id": w.get("task_id"),
            } for i, w in enumerate(STATE["workers"])]

    def metrics_json(self) -> dict[str, Any]:
        with STATE["lock"]:
            m = STATE.get("metrics")
            if not m:
                return {}
            now = time.time()
            hist = list(m["histogram"].items())
            tokens = dict(m["tokens"])
            tasks = dict(m["tasks"])
            queue_state = dict(m["queue"])
            throughput = _throughput_history(m["done_ts"], now)
            proc = {
                "supported": bool(m["proc"]["supported"]),
                "samples": {k: dict(v) for k, v in m["proc"]["samples"].items()},
            }
            # 工具/skill 使用聚合（按调用数降序；avg_ms 使用方透传 0 即无耗时数据）
            tools = sorted(
                ({
                    "name": n,
                    "calls": s["calls"],
                    "errors": s["errors"],
                    "avg_ms": round(s["total_ms"] / s["calls"], 1) if s["calls"] else 0.0,
                    "last_at": s["last_at"],
                    "last_args": s["last_args"],
                } for n, s in STATE["tool_stats"].items()),
                key=lambda x: -x["calls"],
            )
        return {
            "started_at": m["started_at"],
            "uptime": now - m["started_at"],
            "tasks": tasks,
            "queue": queue_state,
            "throughput": throughput,
            "histogram": hist,
            "tokens": tokens,
            "proc": proc,
            "workers": self._worker_metrics(),
            "tools": tools,
        }

    def emit_metrics(self) -> None:
        self._emit({"type": "metrics", "metrics": self.metrics_json()})

    # ---------------- 收尾 ----------------
    def _finish_task(self, task: Task, status: str, error: str = "") -> None:
        with STATE["lock"]:
            task.status = status
            task.finished_at = time.time()
            task.settled = True  # terminal state wins over late RPC records
            if error:
                task.error = error
            task.abort_requested = False
            # 指标记账
            m = STATE.get("metrics")
            if m:
                m["tasks"][status] = m["tasks"].get(status, 0) + 1
                if status == DONE:
                    m["done_ts"].append(task.finished_at)
                if status in (DONE, ABORTED, FAILED) and task.started_at and task.finished_at:
                    m["histogram"][_bucket(task.finished_at - task.started_at)] += 1
                u = task.usage or {}
                for key in ("input", "output", "total"):
                    v = u.get(f"{key}Tokens", u.get(key))
                    if isinstance(v, (int, float)):
                        m["tokens"][key] += v
            # 收尾：若还有未关闭的 span（如 abort 打断），统一补关闭，前端瀑布不断链
            self._close_open_spans(task, status)
            if task.worker is not None:
                self._release_worker(task.worker)
                task.worker = None
            if not task.end_reason:
                task.end_reason = "aborted" if status == ABORTED else (
                    "spawn-error" if status == FAILED else status)
            purge = task.purge_after_finish
        if purge:
            # 强制删除运行中会话：收尾后立即清除（不落快照，直接摘除）
            self._persist(task)
            self._delete_session_dir(task)
            self._forget(task.id)
            return
        self._persist_finish(task, status)
        if error:
            self._append_log(task.id, {"kind": "error", "text": f"[调度器] {error}"}, broadcast=True)
        self._emit({"type": "task_update", "task": self.task_json(task)})
        self._emit({"type": "task_finished", "task": self.task_json(task)})

    def _raw_send(self, proc: Any, task: Task, cmd: dict[str, Any]) -> None:
        """Write one protocol frame; a broken pipe is an observable failure."""
        data = (json.dumps(cmd, ensure_ascii=False) + "\n").encode("utf-8")
        try:
            proc.stdin.write(data)
            proc.stdin.flush()
        except (BrokenPipeError, OSError, ValueError) as exc:
            self._append_log(task.id, {"kind": "error", "text": f"[调度器] 写 stdin 失败: {exc}"}, broadcast=True)
            raise

    def _send_to_worker(self, task: Task, cmd: dict[str, Any]) -> bool:
        """Return whether the command was actually written to the worker pipe."""
        with STATE["lock"]:
            if task.worker is None or task.worker >= len(STATE["workers"]):
                return False
            proc = STATE["workers"][task.worker].get("proc")
        if proc is None or proc.stdin is None:
            return False
        data = (json.dumps(cmd, ensure_ascii=False) + "\n").encode("utf-8")
        try:
            proc.stdin.write(data)
            proc.stdin.flush()
            return True
        except (BrokenPipeError, OSError, ValueError) as exc:
            self._append_log(task.id, {"kind": "error", "text": f"[调度器] 发送 {cmd.get('type')} 失败: {exc}"}, broadcast=True)
            return False

    def _terminate(self, proc: Any, task: Task) -> None:
        """优雅收尾：先关 stdin，短等后 SIGTERM，最后 SIGKILL。"""
        try:
            proc.stdin.close()
        except Exception:
            pass
        try:
            proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            try:
                proc.terminate()
            except Exception:
                pass
            try:
                proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                try:
                    proc.kill()
                except Exception:
                    pass

    def shutdown(self) -> None:
        self._stop.set()
        # 中止所有运行中的任务
        for task in list(STATE["tasks"].values()):
            self.abort(task.id)
        # 触发退出
        try:
            STATE["queue"].put(None)
            self._dispatcher.join(timeout=3)
        except Exception:
            pass
        # 关闭会话索引连接（幂等）；此后 store 读写 fail-fast。
        if self.store is not None and not getattr(self.store, "_closed", False):
            try:
                self.store.checkpoint()
            except Exception as exc:
                sys.stderr.write(f"[scheduler] WAL checkpoint 失败（WAL 仍可自动恢复）: {exc!r}\n")
            try:
                self.store.close()
            except Exception as exc:
                sys.stderr.write(f"[scheduler] 关闭会话索引失败: {exc!r}\n")

    # ---------------- pi-cli-web-bridge 证据管道 ----------------
    def _bridge_evidence(self, kind: str, payload: dict[str, Any],
                         task: Optional[Task] = None, action: str = "",
                         req_id: str = "", status: str = "ok",
                         broadcast: bool = True, task_id: str = "",
                         session_id: str = "") -> Optional[dict[str, Any]]:
        """先持久化，再广播；SSE 队列溢出只影响实时性，不影响证据可重放。"""
        tid = task.id if task is not None else str(task_id or payload.get("taskId", ""))
        session_id = task.session_id if task is not None else str(session_id or payload.get("sessionId", ""))
        if self.store is not None:
            try:
                event = self.store.append_bridge_event(
                    tid, kind, payload, session_id=session_id,
                    action=action, req_id=req_id, status=status)
            except Exception as exc:
                event = {"taskId": tid, "kind": kind, "payload": payload,
                         "status": "persist_failed", "error": repr(exc), "createdAt": time.time()}
                sys.stderr.write(f"[bridge] 证据持久化失败 {tid}/{kind}: {exc!r}\n")
        else:
            event = {"taskId": tid, "kind": kind, "payload": payload,
                     "status": "no_store", "createdAt": time.time()}
        if broadcast:
            self._emit({"type": "bridge_evidence", "event": event})
        return event

    def _bridge_index_update(self, task: Task, index: dict[str, Any]) -> None:
        # RPC entry index 是权威内容；sessionFile/sessionId 是同一采集批次的元数据，
        # 必须在增量更新时保留，避免 JSONL 交叉校验因索引替换而失去路径。
        if task.session_file:
            index["sessionFile"] = task.session_file
        if task.session_id:
            index["sessionId"] = task.session_id
        task.bridge_index = index
        if self.store is not None and index.get("entries"):
            try:
                self.store.upsert_bridge_entries(task.id, index["entries"],
                                                 session_id=task.session_id)
            except Exception as exc:
                sys.stderr.write(f"[bridge] entry 索引持久化失败 {task.id}: {exc!r}\n")

    def _rpc_request(self, task: Task, proc: Any, corr: RpcResponseCorrelation,
                     cmd: dict[str, Any], timeout: float = 5.0) -> tuple[dict[str, Any], Optional[dict[str, Any]]]:
        """注册 → 发送 → 等待响应；失败返回 (record, None)，不伪造成功。"""
        registered = corr.register(str(cmd.get("type", "unknown")), cmd)
        rid = registered["id"]
        payload = dict(cmd)
        payload["id"] = rid
        data = (json.dumps(payload, ensure_ascii=False) + "\n").encode("utf-8")
        try:
            proc.stdin.write(data)
            proc.stdin.flush()
        except (BrokenPipeError, ValueError, OSError) as exc:
            self._append_log(task.id, {"kind": "error", "text": f"[bridge] 发送 {cmd.get('type')} 失败: {exc}"}, broadcast=True)
            return registered, None
        deadline = time.time() + timeout
        while time.time() < deadline:
            with corr.lock:
                if rid in corr.completed:
                    return registered, corr.completed[rid]
            if proc.poll() is not None:
                return registered, None
            time.sleep(0.01)
        return registered, None

    def _collect_bridge_evidence(self, task: Task, proc: Any,
                                 corr: RpcResponseCorrelation) -> None:
        """任务收尾前采集：get_state/get_session_stats/get_entries + JSONL 交叉校验。

        整体预算 BRIDGE_EVIDENCE_BUDGET_S：单次 RPC 超时随剩余预算收缩，
        预算耗尽后跳过剩余采集——绝不能让收尾阶段把 settled 任务卡住十几秒。
        """
        budget_deadline = time.time() + BRIDGE_EVIDENCE_BUDGET_S

        def remaining() -> float:
            return budget_deadline - time.time()

        def budget_exhausted() -> bool:
            if time.time() >= budget_deadline:
                return True
            return False

        req_id = ""
        for command in ("get_state", "get_session_stats"):
            if budget_exhausted():
                self._bridge_evidence(
                    "bridge_collection_skipped",
                    {"reason": "预算耗尽，跳过剩余采集", "skipped": command,
                     "budgetS": BRIDGE_EVIDENCE_BUDGET_S},
                    task=task, status="error")
                return
            try:
                registered, resolved = self._rpc_request(task, proc, corr,
                                                         {"type": command},
                                                         timeout=remaining())
            except Exception as exc:
                self._bridge_evidence("rpc_check_failed", {"command": command, "error": repr(exc)}, task=task)
                continue
            req_id = registered["id"]
            ok = bool(resolved and resolved["status"] == "ok")
            data = ((resolved or {}).get("response") or {}).get("data") or {}
            if ok and isinstance(data.get("sessionId"), str):
                task.session_id = data["sessionId"]
            if ok and command == "get_state":
                session_file = data.get("sessionFile")
                if isinstance(session_file, str) and session_file:
                    candidate = Path(session_file).resolve()
                    allowed = Path(task.session_dir).resolve()
                    resume_parent = Path(task.resume_of_session_dir).resolve() if task.resume_of_session_dir else None
                    if (candidate == allowed or allowed in candidate.parents
                            or (resume_parent is not None
                                and (candidate == resume_parent or resume_parent in candidate.parents))):
                        task.session_file = str(candidate)
                        task.bridge_index["sessionFile"] = task.session_file
                    else:
                        self._bridge_evidence(
                            "jsonl_cross_check", {
                                "ok": False,
                                "error": "sessionFile outside task session directory",
                                "sessionFile": str(candidate),
                            }, task=task, req_id=req_id, status="error")
            context_usage = data.get("contextUsage") if command == "get_session_stats" else None
            self._bridge_evidence(
                "rpc_command", {"command": command, "ok": ok,
                                "sessionId": data.get("sessionId", ""),
                                "contextUsage": context_usage},
                task=task, req_id=req_id, status="ok" if ok else "error")
            # 将真实 RPC 信号写入分类输入；不能等收尾时凭空猜测 trigger。
            if command == "get_session_stats" and ok:
                usage = context_usage if isinstance(context_usage, dict) else {}
                tokens = usage.get("tokens")
                window = usage.get("contextWindow")
                sample = {
                    "kind": "bridge_trigger_sample",
                    "signals": {
                        "context_tokens": tokens,
                        "context_window": window,
                        "turn": getattr(task, "turn_idx", 0),
                        "threshold_turn": max(1, int(getattr(self, "trigger_turn_threshold", 5))),
                        "tool_calls": getattr(task, "tool_calls", 0),
                        "source": "get_session_stats.contextUsage.tokens",
                    },
                }
                self._append_log(task.id, sample)
                task.trigger_log.append(sample)

        cmd = {"type": "get_entries"}
        since = (task.bridge_index or {}).get("cursor")
        if since:
            cmd["since"] = since
        if budget_exhausted():
            self._bridge_evidence(
                "bridge_collection_skipped",
                {"reason": "预算耗尽，跳过 get_entries", "budgetS": BRIDGE_EVIDENCE_BUDGET_S},
                task=task, status="error")
            return
        try:
            registered, resolved = self._rpc_request(task, proc, corr, cmd,
                                                     timeout=remaining())
        except Exception as exc:
            self._bridge_evidence("rpc_check_failed", {"command": "get_entries", "error": repr(exc)}, task=task)
            return
        req_id = registered["id"]
        ok = bool(resolved and resolved["status"] == "ok")
        data = ((resolved or {}).get("response") or {}).get("data") or {}
        entries = data.get("entries") if isinstance(data.get("entries"), list) else []
        index = index_rpc_entries(entries, task_ref=task.id, prior=task.bridge_index or None,
                                  since=since)
        index["sessionId"] = task.session_id
        self._bridge_index_update(task, index)
        # D3：完整身份必须同时包含 action 与 reqId；缺一不可，不能靠同 kind 成功猜测重试链。
        self._bridge_evidence(
            "entry_index_consistency",
            {"source": "rpc:get_entries", "ok": ok, "count": len(entries),
             "cursor": index.get("cursor"), "leafId": index.get("leafId"),
             "errors": index.get("errors", [])[:10]},
            task=task, action="rpc:get_entries", req_id=req_id,
            status="ok" if ok and not index.get("errors") else "error")

        # JSONL 只读交叉校验：不作为第二事实源；路径限定在任务 session_dir 或续接源目录。
        session_file = (task.bridge_index or {}).get("sessionFile") or ""
        if session_file and Path(session_file).is_file():
            allowed_prefixes = [task.session_dir]
            if task.resume_of_session_dir:
                allowed_prefixes.append(task.resume_of_session_dir)
            try:
                check = None
                last_error: Optional[Exception] = None
                for prefix in allowed_prefixes:
                    try:
                        check = index_session_jsonl(session_file, task_ref=task.id,
                                                    allowed_prefix=prefix)
                        break
                    except ValueError as exc:
                        last_error = exc
                if check is None:
                    raise last_error or ValueError("session path outside allowed prefixes")
                mismatches = [eid for eid, item in check["entries"].items()
                              if index["entries"].get(eid, {}).get("text_sha256") != item.get("text_sha256")]
                task.jsonl_check = {"ok": not mismatches and not check["errors"],
                                    "mismatches": mismatches[:20], "errors": check["errors"][:10]}
                self._bridge_evidence("jsonl_cross_check", task.jsonl_check, task=task,
                                      status="ok" if task.jsonl_check["ok"] else "error")
            except Exception as exc:
                self._bridge_evidence("jsonl_cross_check", {"ok": False, "error": repr(exc)},
                                      task=task, status="error")

        # 当前调度器没有独立的 handoff 约束提取器，也没有 pi-spawn 子代理层；
        # 明确记录 N/A，避免证据摘要因缺少事件而永久失败，也不伪造检查已执行。
        self._bridge_evidence(
            "constraint_survival",
            {"status": "N/A", "applicable": False, "reason": "本任务未提供可核验的 handoff 约束列表"},
            task=task, status="ok")
        self._bridge_evidence(
            "spawn_mapping",
            {"used": False, "status": "N/A", "applicable": False, "reason": "本调度器未使用 pi-spawn 子代理"},
            task=task, status="ok")

        # 触发分类日志：显式人工触发优先于收尾时自动写入的 token 采样；
        # 后者只表示上下文大小，不能覆盖用户主动 handoff/steer 的事实。
        samples = [item.get("signals") for item in getattr(task, "trigger_log", [])
                   if item.get("kind") == "bridge_trigger_sample"
                   and isinstance(item.get("signals"), dict)]
        if not samples:
            samples = [item.get("signals") for item in task.log
                       if item.get("kind") == "bridge_trigger_sample"
                       and isinstance(item.get("signals"), dict)]
        manual = next((sig for sig in samples if bool(sig.get("user_manual"))), None)
        stats = manual or (samples[-1] if samples else None)
        signals = dict(stats or {})
        signals.setdefault("attention_limit", self.attention_limit)
        # 若显式人工信号与 token 采样并存，人工触发优先；classify_trigger 本身已按
        # user_manual → token_length → task_progress 的顺序判定，这里只合并来源。
        decision = classify_trigger(signals)
        self._bridge_evidence("trigger_classified", decision, task=task,
                              status="ok" if decision["triggerType"] != "unknown" else "deferred")

        # 分叉证据：只有显式 fork 子任务才写成功证据；普通任务必须记录能力边界，
        # 不能把“没有 fork 操作”伪装成已通过，也不能声称任意 entryId 均可作 parentId。
        if task.fork_entry_id and task.fork_prefix_hash:
            self._bridge_evidence(
                "fork_prefix_check",
                {"ok": True, "status": "ok", "entryId": task.fork_entry_id,
                 "parentTaskId": task.fork_parent_task_id or task.parent_task_id,
                 "prefixHash": task.fork_prefix_hash,
                 "beforeCompaction": True,
                 "literalParentIdRequirement": "met",
                 "acceptedRelaxation": "active-branch user message fork before target",
                 "source": "rpc:fork(entryId)"},
                task=task, action="rpc:fork", status="ok")
        else:
            self._bridge_evidence(
                "fork_prefix_check",
                {"status": "blocked", "reason": "官方 fork(entryId) 只从 active branch 的 user message 分叉，"
                                                "不支持指定任意 entryId 作为 parentId；本任务没有显式 fork 操作",
                 "acceptedRelaxation": "active-branch user message fork before target",
                 "literalParentIdRequirement": "not_met"},
                task=task, status="blocked")

    # ---------------- 事件与日志 ----------------
    def _append_log(self, tid: str, rec: dict[str, Any], broadcast: bool = False) -> None:
        with STATE["lock"]:
            task = STATE["tasks"].get(tid)
            if not task:
                return
            rec.setdefault("ts", time.time())
            if self.store is not None:
                try:
                    rec["seq"] = self.store.append_task_log(tid, rec)["seq"]
                except Exception as exc:
                    sys.stderr.write(f"[scheduler] 全量日志写入失败 {tid}: {exc!r}\n")
            task.log.append(rec)
            if len(task.log) - task.log_head > MAX_LOG:
                task.log_head += MAX_LOG // 4  # 仅内存展示窗口软截断；SQLite full log 不截断
        if broadcast:
            self._emit({"type": "task_log", "tid": tid, "records": [rec]})

    def _emit(self, payload: dict[str, Any]) -> None:
        data = json.dumps(payload, ensure_ascii=False)
        with STATE["lock"]:
            clients = list(STATE["clients"])
        for q in clients:
            try:
                q.put_nowait(data)
            except queue.Full:
                # SSE 队列已满：关键事件已先落库，可通过 /api/tasks/{id}/evidence?after=N 补拉；
                # 这里必须留下本地诊断，不能静默 pass。
                sys.stderr.write(
                    "[scheduler] SSE 客户端队列溢出，实时事件已丢弃；请使用证据 API 补拉: "
                    f"{str(payload.get('type', 'unknown'))[:64]}\n")
                if payload.get("type") == "bridge_evidence":
                    event = payload.get("event") or {}
                    self._bridge_evidence(
                        "sse_overflow",
                        {"droppedType": payload.get("type"),
                         "sourceSeq": event.get("seq"),
                         "sourceKind": event.get("kind"),
                         "sourceTaskId": event.get("taskId"),
                         "recoverable": True},
                        task_id=str(event.get("taskId") or ""),
                        session_id=str(event.get("sessionId") or ""),
                        status="overflow", broadcast=False)

    # ---------------- 序列化 ----------------
    def task_json(self, task: Task) -> dict[str, Any]:
        with STATE["lock"]:
            return {
                "id": task.id,
                "name": task.name,
                "cwd": task.cwd,
                "prompt": task.prompt,
                "status": task.status,
                "worker": task.worker,
                "createdAt": task.created_at,
                "startedAt": task.started_at,
                "finishedAt": task.finished_at,
                "error": task.error,
                "usage": task.usage,
                "exitCode": task.exit_code,
                "sessionDir": task.session_dir,
                "spanCount": (len(task.spans) - task.span_head) if task.spans else task.snapshot_spans,
                "archived": task.archived,
                "archivedAt": task.archived_at,
                "pinned": task.pinned,
                "endReason": task.end_reason,
                "historical": task.historical,
                "workMode": task.work_mode,
                "authorization": task.authorization,
                "verification": task.verification,
                "evidence": task.evidence,
                "authorizationNote": task.authorization_note,
                "effectivePrompt": task.effective_prompt,
                "sessionFile": task.session_file,
                "sessionId": task.session_id,
                "interactionMode": task.interaction_mode if task.interaction_mode in ("chat", "cli") else "chat",
                "parentTaskId": task.parent_task_id,
                "resumeOf": task.resume_of,
                "resumeSessionSha256": task.resume_session_sha256,
                "resumeOfSessionDir": task.resume_of_session_dir,
                "forkEntryId": task.fork_entry_id,
                "forkParentTaskId": task.fork_parent_task_id,
                "forkPrefixHash": task.fork_prefix_hash,
                "taskType": task.task_type,
                "piProvider": task.pi_provider,
                "piModel": task.pi_model,
                "piThinking": task.pi_thinking or getattr(self, "pi_thinking", ""),
                "defaultPiProvider": getattr(self, "pi_provider", ""),
                "defaultPiModel": getattr(self, "pi_model", ""),
                "uiSurfaces": list(task.ui_surfaces),
            }

    def tasks_json(self) -> list[dict[str, Any]]:
        with STATE["lock"]:
            order = list(STATE["order"])
        return [self.task_json(STATE["tasks"][tid]) for tid in order if tid in STATE["tasks"]]

    def log_json(self, tid: str, after: int = 0) -> tuple[list[dict[str, Any]], int]:
        """SQLite full log 是事实源；快照/内存窗口只用于实时补充历史兼容。"""
        after = max(0, int(after))
        if self.store is not None:
            rows = self.store.task_log_rows(tid, after=after)
            if rows:
                total = self.store.task_log_count(tid)
                return rows, total
        with STATE["lock"]:
            task = STATE["tasks"].get(tid)
        if not task:
            return [], 0
        self._load_snapshot(task)  # 历史会话：从快照补齐日志（幂等）
        with STATE["lock"]:
            start = max(task.log_head, after)
            return list(task.log[start:]), len(task.log)

    def bridge_evidence_json(self, tid: str, after: int = 0,
                             limit: int = 500) -> Optional[dict[str, Any]]:
        """返回可重放的桥接证据；SSE 只做实时通知，SQLite 是补拉来源。"""
        with STATE["lock"]:
            task = STATE["tasks"].get(tid)
        events: list[dict[str, Any]] = []
        entries: list[dict[str, Any]] = []
        if self.store is not None:
            events = self.store.bridge_events(tid, after=max(0, int(after)),
                                              limit=max(1, min(int(limit), 5000)))
            entries = self.store.bridge_entry_rows(tid, limit=max(1, min(int(limit), 5000)))
        if task is None and not events and not entries:
            return None
        if task is not None:
            index = dict(task.bridge_index or {})
            jsonl_check = dict(task.jsonl_check or {})
            session_id = task.session_id
            task_view = self.task_json(task)
        else:
            index = {}
            jsonl_check = {}
            session_id = events[0].get("sessionId", "") if events else ""
            task_view = None
        summary = bridge_evidence_summary(events)
        return {
            "taskId": tid,
            "sessionId": session_id,
            "after": int(after),
            "events": events,
            "entries": entries,
            "index": index,
            "jsonlCheck": jsonl_check,
            "summary": summary,
            "task": task_view,
        }


# ---------------------------------------------------------------- 切帧

class LineParser:
    """严格 JSONL 切帧器：只在 LF 处切，剥可选 CR；按 UTF-8 字节输入。"""

    def __init__(self) -> None:
        self._buf = b""

    def feed(self, chunk: bytes) -> list[dict[str, Any]]:
        self._buf += chunk
        records: list[dict[str, Any]] = []
        while True:
            idx = self._buf.find(b"\n")
            if idx < 0:
                break
            line = self._buf[:idx]
            self._buf = self._buf[idx + 1:]
            rec = self._parse_line(line)
            if rec is not None:
                records.append(rec)
        return records

    def finish(self) -> list[dict[str, Any]]:
        if self._buf:
            rec = self._parse_line(self._buf)
            self._buf = b""
            return [rec] if rec is not None else []
        return []

    def _parse_line(self, line: bytes) -> Optional[dict[str, Any]]:
        if line.endswith(b"\r"):
            line = line[:-1]
        if not line.strip():
            return None
        try:
            obj = json.loads(line.decode("utf-8"))
        except (json.JSONDecodeError, UnicodeDecodeError):
            # 半行丢弃：协议要求完整 JSON 记录；解析失败仅诊断，不影响后续
            sys.stderr.write(f"[scheduler] 丢弃无法解析的行: {line[:120]!r}\n")
            return None
        return obj if isinstance(obj, dict) else None


# ---------------------------------------------------------------- 静态服务

STATIC_DIR = Path(__file__).resolve().parent / "static"
INDEX_HTML = "index.html"


def _redact_query_token(text: str) -> str:
    """从 HTTP 访问日志中移除 query token，避免令牌进入 stderr。"""
    return re.sub(r"([?&]token=)[^&#\s]*", r"\1<redacted>", text, flags=re.IGNORECASE)


class HttpHandler(BaseHTTPRequestHandler):
    """HTTP + SSE + REST 控制面。"""

    server_version = "pi-web-ext/1.5.2"
    protocol_version = "HTTP/1.1"

    # ---------------- 底层 ----------------
    def handle(self) -> None:
        try:
            super().handle()
        except (BrokenPipeError, ConnectionResetError):
            # Browser/SSE disconnects are normal; do not mask protocol or store errors.
            return

    def log_message(self, fmt: str, *args: Any) -> None:
        rendered = fmt % args
        try:
            address = self.address_string()
        except AttributeError:
            address = "-"
        sys.stderr.write("[scheduler] %s - %s\n" % (
            address, _redact_query_token(rendered)))

    def _send_json(self, obj: Any, code: int = 200) -> None:
        body = json.dumps(obj, ensure_ascii=False).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)

    def _send_text(self, text: str, code: int = 200) -> None:
        body = text.encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "text/plain; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    # ---------------- 鉴权（可选 token） ----------------
    def _check_auth(self) -> bool:
        # 运行时 host/token 不一致也必须拒绝控制面请求，避免配置漂移造成开放 API。
        token = str(STATE.get("token") or "").strip()
        host = str(STATE.get("host") or "127.0.0.1")
        try:
            is_loopback = ipaddress.ip_address(host).is_loopback
        except ValueError:
            is_loopback = False
        if not is_loopback and not token:
            self._send_json({"error": "unauthorized"}, 401)
            return False
        if is_loopback and not token:
            return True
        parsed = urlparse(self.path)
        # 有 Origin/Referer 的写请求必须同源；无头的本机 curl/脚本保持兼容。
        # scheme 恒为 http：本服务监听明文 HTTP；X-Forwarded-Proto 不可信，忽略。
        # 同源基准来自 listener 地址与端口，不从 Host 头推导；仅通配绑定时
        # 才用 Host 的 hostname 作为访问别名，且端口仍强制等于 listener 端口。
        if getattr(self, "command", "GET") in ("POST", "PUT", "PATCH", "DELETE"):
            def normalize_origin(value: str, *, origin_form: bool) -> tuple[str, str, int] | None:
                value = str(value or "").strip()
                if not value or value.lower() == "null":
                    return None
                try:
                    u = urlparse(value)
                    if not u.scheme or not u.hostname:
                        return None
                    if u.scheme.lower() != "http":
                        return None
                    if origin_form and (u.path or u.params or u.query or u.fragment
                                        or u.username or u.password):
                        return None
                    port = u.port
                    if port is None:
                        port = 80
                    return (u.scheme.lower(), u.hostname.lower(), port)
                except ValueError:
                    return None

            def canonical_origins() -> set[tuple[str, str, int]]:
                server_address = getattr(self.server, "server_address", None)
                if not server_address or len(server_address) < 2:
                    return set()
                try:
                    listen_host = str(server_address[0]).strip().lower()
                    listen_port = int(server_address[1])
                except (TypeError, ValueError):
                    return set()
                if listen_host.startswith("[") and listen_host.endswith("]"):
                    listen_host = listen_host[1:-1]
                hosts: set[str] = set()
                configured_host = str(STATE.get("canonical_host") or "").strip().lower()
                if configured_host:
                    try:
                        h = urlparse("//" + configured_host)
                        if (not h.hostname or h.username or h.password or h.path
                                or h.params or h.query or h.fragment
                                or h.port not in (None, listen_port)):
                            return set()
                        hosts.add(h.hostname.lower())
                    except ValueError:
                        return set()
                if listen_host not in ("0.0.0.0", "::", ""):
                    hosts.add(listen_host)
                    # 回环监听下 localhost / 127.0.0.1 / ::1 视为同一组访问别名。
                    try:
                        if ipaddress.ip_address(listen_host).is_loopback:
                            hosts |= {"localhost", "127.0.0.1", "::1"}
                    except ValueError:
                        pass
                elif not hosts:
                    # 通配绑定且未配置 canonical_host：带 Origin/Referer 的写请求 fail-closed，
                    # 不从客户端可控的 Host 头推导服务端同源基准。
                    return set()
                return {("http", hostname, listen_port) for hostname in hosts}

            expected_origins = canonical_origins()
            if not expected_origins:
                self._send_json({"error": "forbidden", "code": "origin_mismatch"}, 403)
                return False
            headers = self.headers
            has_origin = "Origin" in headers
            has_referer = "Referer" in headers
            if has_origin:
                actual = normalize_origin(headers.get("Origin", ""), origin_form=True)
                if actual is None or actual not in expected_origins:
                    self._send_json({"error": "forbidden", "code": "origin_mismatch"}, 403)
                    return False
            if has_referer:
                actual = normalize_origin(headers.get("Referer", ""), origin_form=False)
                if actual is None or actual not in expected_origins:
                    self._send_json({"error": "forbidden", "code": "origin_mismatch"}, 403)
                    return False
        # query token 仅用于首页一次性 bootstrap；所有 /api/*（含 SSE）必须用 Bearer。
        bootstrap = (getattr(self, "command", "GET") == "GET"
                     and (parsed.path.rstrip("/") or "/") == "/")
        key = parse_qs(parsed.query).get("token", [""])[0] if bootstrap else ""
        auth = self.headers.get("Authorization", "")
        if key == token or auth == f"Bearer {token}":
            return True
        self._send_json({"error": "unauthorized"}, 401)
        return False

    # ---------------- 路由 ----------------
    def do_GET(self) -> None:  # noqa: N802
        if not self._check_auth():
            return
        parsed = urlparse(self.path)
        path = parsed.path.rstrip("/") or "/"
        if path == "/":
            self._serve_index()
        elif path == "/api/tasks":
            sch = STATE.get("scheduler")
            self._send_json({"ok": True, "tasks": sch.tasks_json(),
                             "stats": self.scheduler_stats(),
                             "recentCwds": sch.recent_cwds()})
        elif path == "/api/stats":
            self._send_json({"ok": True, "stats": self.scheduler_stats()})
        elif path == "/api/fs/list":
            # Local scheduler only: enumerate a directory so the browser can pick
            # a workdir instead of hand-typing paths. Loopback/authorized use.
            sch: Scheduler = STATE.get("scheduler")  # type: ignore[assignment]
            q = parse_qs(parsed.query)
            raw = (q.get("path", [""])[0] or "").strip()
            target = raw or (sch.default_workdir if sch else "")
            try:
                base = Path(target).resolve()
                if not base.is_dir():
                    self._send_json({"ok": False, "error": "目录不存在", "path": str(base)}, 400)
                    return
                entries = []
                for child in sorted(base.iterdir(), key=lambda p: (not p.is_dir(), p.name.lower())):
                    if child.name.startswith("."):
                        continue
                    try:
                        entries.append({"name": child.name, "dir": child.is_dir(),
                                        "path": str(child)})
                    except OSError:
                        continue
                parent = str(base.parent) if base.parent != base else ""
                self._send_json({"ok": True, "path": str(base), "parent": parent,
                                 "defaultWorkdir": sch.default_workdir if sch else "",
                                 "entries": entries[:400]})
            except OSError as exc:
                self._send_json({"ok": False, "error": f"无法读取目录: {exc}"}, 400)
        elif path == "/api/events":
            self._serve_sse()
        elif path == "/api/metrics":
            sch: Scheduler = STATE.get("scheduler")  # type: ignore[assignment]
            self._send_json({"ok": True, "metrics": sch.metrics_json()})
        elif path == "/api/models":
            sch: Scheduler = STATE.get("scheduler")  # type: ignore[assignment]
            self._send_json({"ok": True, "models": sch.available_models()})
        elif path == "/api/healthz":
            self._send_json({"ok": True, "mode": STATE.get("mode", MODE_LOCAL),
                             "role": STATE.get("role", "control"),
                             "workers": self.scheduler_stats().get("workers", 0)})
        elif path == "/api/readyz":
            sch: Scheduler = STATE.get("scheduler")  # type: ignore[assignment]
            ready = bool(sch and sch.store and not getattr(sch.store, "_closed", False))
            self._send_json({"ok": ready, "mode": STATE.get("mode", MODE_LOCAL)}, 200 if ready else 503)
        elif path == "/api/cluster/events":
            sch: Scheduler = STATE.get("scheduler")  # type: ignore[assignment]
            q = parse_qs(parsed.query)
            try: after = int(q.get("after", ["0"])[0])
            except ValueError: after = 0
            self._send_json({"ok": True, "events": sch.cluster_events_json(after=after, task_id=q.get("taskId", [""])[0])})
        elif path.startswith("/api/tasks/"):
            rest = path[len("/api/tasks/"):]
            sch = STATE.get("scheduler")
            if rest.endswith("/trace"):
                tid = rest[: -len("/trace")]
                if not _valid_session_id(tid):
                    self._send_json({"ok": False, "error": "bad session id"}, 400)
                    return
                trace = sch.trace_json(tid)
                if trace is None:
                    self._send_json({"ok": False, "error": "task not found"}, 404)
                else:
                    self._send_json({"ok": True, "trace": trace})
            elif rest.endswith("/log"):
                q = parse_qs(parsed.query)
                tid = rest[: -len("/log")]
                if not _valid_session_id(tid):
                    self._send_json({"ok": False, "error": "bad session id"}, 400)
                    return
                try:
                    after = int(q.get("after", ["0"])[0])
                except ValueError:
                    after = 0
                records, total = sch.log_json(tid, after)
                self._send_json({"ok": True, "records": records, "total": total})
            elif rest.endswith("/evidence"):
                q = parse_qs(parsed.query)
                tid = rest[: -len("/evidence")]
                if not _valid_session_id(tid):
                    self._send_json({"ok": False, "error": "bad session id"}, 400)
                    return
                try:
                    after = int(q.get("after", ["0"])[0])
                except ValueError:
                    after = 0
                evidence = sch.bridge_evidence_json(tid, after=after)
                if evidence is None:
                    self._send_json({"ok": False, "error": "task not found"}, 404)
                else:
                    self._send_json({"ok": True, "evidence": evidence})
            else:
                if not _valid_session_id(rest):
                    self._send_json({"ok": False, "error": "bad session id"}, 400)
                    return
                task = STATE["tasks"].get(rest)
                if task is None:
                    self._send_json({"ok": False, "error": "task not found"}, 404)
                else:
                    self._send_json({"ok": True, "task": sch.task_json(task)})
        else:
            self._send_json({"ok": False, "error": "not found"}, 404)

    def do_POST(self) -> None:  # noqa: N802
        if not self._check_auth():
            return
        parsed = urlparse(self.path)
        path = parsed.path.rstrip("/")
        sch: Scheduler = STATE.get("scheduler")  # type: ignore[assignment]
        try:
            if path == "/api/tasks":
                self._post_task(sch)
            elif path == "/api/cluster/workers/register":
                body = self._read_json()
                if body is None:
                    return
                worker_id = str(body.get("workerId") or "")
                caps = body.get("capabilities") if isinstance(body.get("capabilities"), dict) else {}
                result = sch.register_worker(worker_id, caps)
                self._send_json({"ok": True, **result}, 200)
            elif path == "/api/cluster/workers/heartbeat":
                body = self._read_json()
                if body is None:
                    return
                result = sch.heartbeat_worker(str(body.get("workerId") or ""))
                self._send_json(result, 200 if result.get("ok") else 409)
            elif path == "/api/cluster/tasks/claim":
                body = self._read_json()
                if body is None:
                    return
                worker_id = str(body.get("workerId") or "")
                caps = body.get("capabilities") if isinstance(body.get("capabilities"), dict) else {}
                claim = sch.claim_remote_task(worker_id, caps)
                self._send_json({"ok": True, "claim": claim}, 200)
            elif path == "/api/cluster/tasks/renew":
                body = self._read_json()
                if body is None:
                    return
                result = sch.renew_remote_task(str(body.get("workerId") or ""), body)
                self._send_json(result, 200 if result.get("ok") else 409)
            elif path == "/api/cluster/tasks/complete":
                body = self._read_json()
                if body is None:
                    return
                result = sch.complete_remote_task(str(body.get("workerId") or ""), body)
                self._send_json(result, 200 if result.get("ok") else 409)
            elif path == "/api/sessions/prune":
                body = self._read_json()
                if body is None:  # 413 已在 _read_json 内发送
                    return
                days = body.get("days", PRUNE_KEEP_DAYS)
                try:
                    days = int(days)
                except (TypeError, ValueError):
                    days = PRUNE_KEEP_DAYS
                removed = sch.prune(days)
                self._send_json({"ok": True, "removed": removed, "count": len(removed), "days": days})
            elif path.startswith("/api/tasks/"):
                rest = path[len("/api/tasks/"):]
                tid, _, action = rest.partition("/")
                if not _valid_session_id(tid):
                    self._send_json({"ok": False, "error": "bad session id"}, 400)
                    return
                body = self._read_json()
                if body is None:  # 413 已在 _read_json 内发送
                    return
                if action == "interaction-mode":
                    result = sch.set_interaction_mode(tid, body.get("mode", ""))
                    self._send_json(result, 200 if result.get("ok") else 400)
                elif action == "cli-command":
                    result = sch.submit_cli_command(
                        tid, str(body.get("command", body.get("raw", ""))))
                    self._send_json(result, 200 if result.get("ok") else 400)
                elif action == "abort":
                    ok = sch.abort(tid)
                    self._send_json({"ok": ok, "taskId": tid})
                elif action == "steer":
                    msg = body.get("message", "")
                    ok = bool(msg) and sch.steer(tid, msg)
                    self._send_json({"ok": ok, "taskId": tid})
                elif action == "follow_up":
                    msg = body.get("message", "")
                    ok = bool(msg) and sch.follow_up(tid, msg)
                    self._send_json({"ok": ok, "taskId": tid})
                elif action == "ui-action":
                    result = sch.ui_action(tid, body)
                    code = 200 if result.get("ok") else 400
                    self._send_json(result, code)
                elif action == "set_model":
                    ok, error = sch.set_model(tid, body.get("provider", ""), body.get("modelId", body.get("model", "")))
                    self._send_json({"ok": ok, "error": error, "taskId": tid}, 200 if ok else 400)
                elif action == "set_thinking_level":
                    ok, error = sch.set_thinking_level(tid, body.get("level", ""))
                    self._send_json({"ok": ok, "error": error, "taskId": tid}, 200 if ok else 400)
                elif action == "compact":
                    ok, error = sch.compact(tid, body.get("instructions", ""))
                    self._send_json({"ok": ok, "error": error, "taskId": tid}, 200 if ok else 400)
                elif action == "clear_queue":
                    ok, error = sch.clear_queue(tid)
                    self._send_json({"ok": ok, "error": error, "taskId": tid}, 200 if ok else 400)
                elif action == "resume":
                    msg = body.get("message", "")
                    child = sch.resume_task(tid, msg)
                    with STATE["lock"]:
                        source_view = sch.task_json(STATE["tasks"][tid])
                    self._send_json({
                        "ok": True,
                        "task": sch.task_json(child),
                        "source": source_view,
                    }, 201)
                elif action == "archive":
                    task = sch.archive(tid)
                    self._send_json({"ok": task is not None, "task": sch.task_json(task) if task else None})
                elif action == "restore":
                    task = sch.restore(tid)
                    self._send_json({"ok": task is not None, "task": sch.task_json(task) if task else None})
                elif action == "rename":
                    task = sch.rename(tid, body.get("name", ""))
                    self._send_json({"ok": task is not None, "task": sch.task_json(task) if task else None})
                elif action == "pin":
                    pinned = body.get("pinned", True)
                    task = sch.pin(tid, bool(pinned))
                    self._send_json({"ok": task is not None, "task": sch.task_json(task) if task else None})
                elif action == "delete":
                    result = sch.delete_task(tid, force=bool(body.get("force", False)))
                    code = 404 if result == "missing" else (409 if result == "running" else 200)
                    self._send_json({"ok": result in ("deleted", "pending"), "result": result, "taskId": tid}, code)
                else:
                    self._send_json({"ok": False, "error": f"unknown action {action}"}, 400)
            else:
                self._send_json({"ok": False, "error": "not found"}, 404)
        except LookupError as exc:
            # resume 源任务不存在：404 task_not_found，与其他 400 类失败区分。
            sys.stderr.write(f"[scheduler] resume 源任务不存在: {exc!r}\n")
            self._send_json({"ok": False, "error": "task_not_found", "code": "task_not_found"}, 404)
        except ResumeError as exc:
            sys.stderr.write(f"[scheduler] resume 失败: {exc!r}\n")
            reason = str(exc)
            payload: dict[str, Any] = {"ok": False, "error": "resume_failed", "code": "resume_failed"}
            if "没有可恢复的 session" in reason or "session 文件不存在" in reason:
                payload["code"] = "resume_unavailable"
                payload["reason"] = "missing_session"
            elif "仍在运行" in reason:
                payload["code"] = "resume_conflict"
                payload["reason"] = "source_active"
            elif "续接消息不能为空" in reason:
                payload["code"] = "invalid_request"
                payload["reason"] = "empty_message"
            elif "任务不存在" in reason:
                # store 里有行但内存缺失等边缘态；仍按 400 归类为请求层错误。
                payload["code"] = "task_not_found"
                payload["reason"] = "task_missing"
            else:
                payload["reason"] = "invalid_source_session"
            self._send_json(payload, 400)
        except (ValueError, json.JSONDecodeError) as exc:
            sys.stderr.write(f"[scheduler] 非法请求: {exc!r}\n")
            self._send_json({"ok": False, "error": "invalid_request", "code": "invalid_request"}, 400)

    # ---------------- handlers ----------------
    def _serve_index(self) -> None:
        f = STATIC_DIR / INDEX_HTML
        if not f.exists():
            self._send_text("index.html 缺失", 500)
            return
        data = f.read_bytes()
        ctype = "text/html; charset=utf-8"
        self.send_response(200)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(data)

    def _post_task(self, sch: Scheduler) -> None:
        body = self._read_json()
        if body is None:  # 413 已在 _read_json 内发送
            return
        try:
            policy = normalize_task_policy(body)
        except ValueError as exc:
            self._send_json({"ok": False, "error": str(exc)}, 400)
            return
        prompt = str(body.get("prompt") or "").strip()
        name = (body.get("name") or "").strip()
        cwd = (body.get("cwd") or "").strip()
        cwd = cwd or sch.default_workdir
        if not os.path.isdir(cwd):
            self._send_json({"ok": False, "error": f"工作目录不存在: {cwd}"}, 400)
            return
        if not os.access(cwd, os.R_OK | os.X_OK):
            self._send_json({"ok": False, "error": f"工作目录不可读/不可进入: {cwd}"}, 400)
            return
        task = sch.create_task(name, cwd, prompt, policy)
        self._send_json({"ok": True, "task": sch.task_json(task)}, 201)

    def _read_json(self) -> Optional[dict[str, Any]]:
        length = int(self.headers.get("Content-Length") or 0)
        if length < 0:
            self.close_connection = True
            raise ValueError("negative content length")
        if length == 0:
            return {}
        if length > HTTP_BODY_MAX_BYTES:
            # Do not reuse a connection carrying unread request bytes.
            self.close_connection = True
            self._send_json({"ok": False, "error": "payload_too_large",
                             "code": "payload_too_large",
                             "maxBytes": HTTP_BODY_MAX_BYTES}, 413)
            return None
        raw = self.rfile.read(length)
        obj = json.loads(raw.decode("utf-8")) if raw else {}
        if not isinstance(obj, dict):
            raise ValueError("JSON body must be an object")
        return obj

    def _serve_sse(self) -> None:
        # A streaming response ends the connection; do not parse another HTTP request after it.
        self.close_connection = True
        # 长连接 SSE；集群/远程客户端可用 Last-Event-ID 从 SQLite 事件序号补拉。
        last_event = self.headers.get("Last-Event-ID", "0")
        try:
            after = max(0, int(last_event or 0))
        except ValueError:
            after = 0
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.send_header("Cache-Control", "no-store")
        self.send_header("Connection", "keep-alive")
        self.end_headers()
        q: "queue.Queue[str]" = queue.Queue(maxsize=256)
        with STATE["lock"]:
            STATE["clients"].add(q)
        try:
            # 握手数据：任务快照 + durable cluster events after Last-Event-ID。
            sch = STATE.get("scheduler")
            snapshot = {"type": "snapshot", "tasks": sch.tasks_json(), "mode": STATE.get("mode", MODE_LOCAL)}
            self.wfile.write(("id: %d\nevent: snapshot\ndata: %s\n\n" % (after, json.dumps(snapshot, ensure_ascii=False))).encode("utf-8"))
            self.wfile.flush()
            keepalive = 0
            while not sch._stop.is_set():
                # Drain every durable page, including events committed after connection.
                # SQLite is authoritative; queue wakeups are only a latency optimization.
                while True:
                    events = sch.cluster_events_json(after=after)
                    for event in events:
                        after = int(event["seq"])
                        self.wfile.write(("id: %d\nevent: cluster_event\ndata: %s\n\n" %
                                          (after, json.dumps(event, ensure_ascii=False))).encode("utf-8"))
                    if len(events) < 500:
                        break
                self.wfile.flush()
                try:
                    msg = q.get(timeout=1.0)
                    self.wfile.write(("data: %s\n\n" % msg).encode("utf-8"))
                    self.wfile.flush()
                    keepalive = 0
                except queue.Empty:
                    keepalive += 1
                    if keepalive > 60:
                        break
                    if keepalive % 15 == 0:
                        self.wfile.write(b": ping\n\n")
                        self.wfile.flush()
        except (BrokenPipeError, ConnectionResetError):
            pass
        finally:
            with STATE["lock"]:
                STATE["clients"].discard(q)

    def scheduler_stats(self) -> dict[str, Any]:
        with STATE["lock"]:
            stats = {
                "workers": len(STATE["workers"]),
                "busy": sum(1 for w in STATE["workers"] if w["busy"]),
                "queued": sum(1 for t in STATE["tasks"].values() if t.status == QUEUED),
                "running": sum(1 for t in STATE["tasks"].values() if t.status in (RUNNING, STARTING)),
                "done": sum(1 for t in STATE["tasks"].values() if t.status == DONE),
                "aborted": sum(1 for t in STATE["tasks"].values() if t.status == ABORTED),
                "failed": sum(1 for t in STATE["tasks"].values() if t.status == FAILED),
                "uptime": time.time() - STATE["metrics"]["started_at"] if STATE.get("metrics") else 0.0,
                "tokens": STATE["metrics"]["tokens"] if STATE.get("metrics") else {},
                "tool_calls_total": sum(s["calls"] for s in STATE["tool_stats"].values()),
                "tool_count": len(STATE["tool_stats"]),
                "sessions_total": len(STATE["tasks"]),
                "archived": sum(1 for t in STATE["tasks"].values() if t.archived),
                "pinned": sum(1 for t in STATE["tasks"].values() if t.pinned),
            }
            return stats


def run() -> None:
    ap = argparse.ArgumentParser(description="pi-web-ext 本地/远程控制平面与 worker")
    ap.add_argument("--mode", choices=(MODE_LOCAL, MODE_REMOTE, MODE_WORKER),
                    default=os.environ.get("PI_WEB_MODE", MODE_LOCAL),
                    help="local=本地 Pi；remote=HTTP 控制平面；worker=远程拉取任务")
    ap.add_argument("--worker-id", default=os.environ.get("PI_WEB_WORKER_ID", ""), help="worker 模式节点 ID")
    ap.add_argument("--control-url", default=os.environ.get("PI_WEB_CONTROL_URL", ""), help="worker 模式控制平面 URL")
    ap.add_argument("--pi", default=os.environ.get("PI_WEB_PI_PATH", ""), help="pi 可执行文件路径")
    ap.add_argument("--workers", type=int, default=int(os.environ.get("PI_WEB_WORKERS", "4")), help="并行 agent 数")
    ap.add_argument("--host", default=os.environ.get("PI_WEB_HOST", "127.0.0.1"), help="监听地址")
    ap.add_argument("--canonical-host", default=os.environ.get("PI_WEB_CANONICAL_HOST", ""),
                    help="对外 canonical hostname；通配绑定且带 Origin/Referer 的写请求必需")
    ap.add_argument("--port", type=int, default=int(os.environ.get("PI_WEB_PORT", "8199")), help="监听端口")
    ap.add_argument("--state-dir", default=os.environ.get("PI_WEB_STATE", ""), help="会话/状态存放目录")
    ap.add_argument("--workdir", default=os.environ.get("PI_WEB_WORKDIR", ""), help="任务默认工作目录")
    ap.add_argument("--token", default=os.environ.get("PI_WEB_TOKEN", ""), help="可选访问令牌")
    ap.add_argument("--allow-no-isolation", action="store_true",
                    default=os.environ.get("PI_WEB_ALLOW_NO_ISOLATION", "") not in ("", "0", "false"),
                    help="只读审计无 bubblewrap/sandbox-exec 时显式降级运行（默认 fail-closed）")
    ap.add_argument("--allow-net-host", default=os.environ.get("PI_WEB_ALLOW_NET_HOST", ""),
                    help="macOS 沙箱内放行的出站 tcp host:port（如 localhost:8080 模型网关）；默认不放行")
    ap.add_argument("--task-timeout-seconds", type=float,
                    default=float(os.environ.get("PI_WEB_TASK_TIMEOUT", "0")),
                    help="任务总超时（秒）；0=不限。超时按 failed 收尾并释放 worker")
    args = ap.parse_args()

    if args.mode == MODE_WORKER:
        # Transport helpers exist, but CLI Pi execution/abort/artifact bridging is not wired yet.
        # Refuse explicitly rather than silently starting an idle server advertised as a worker.
        ap.error("worker_execution_not_implemented: worker CLI 尚未接入 Pi 执行循环，请勿用于多机部署")
    # Pi 路径：remote 控制平面不需要本机 Pi；local/worker 才需要。
    pi_path = args.pi
    if args.mode in (MODE_LOCAL, MODE_WORKER):
        if not pi_path:
            for cand in (Path.home() / ".local/pi/pi", Path("/opt/pi/pi")):
                if cand.is_file():
                    pi_path = str(cand)
                    break
        if not pi_path or not os.path.isfile(pi_path):
            sys.stderr.write("错误: local/worker 模式找不到 pi 可执行文件。请用 --pi 指定。\n")
            sys.exit(1)
        if not os.access(pi_path, os.X_OK):
            sys.stderr.write(f"错误: {pi_path} 不可执行。\n")
            sys.exit(1)
    else:
        pi_path = pi_path or "remote-control-plane"

    state_dir = args.state_dir or os.environ.get(
        "PI_WEB_STATE", str(Path.home() / ".local" / "state" / "pi-web-ext"))
    workdir = args.workdir or str(Path.cwd())
    workers = max(1, args.workers) if args.mode == MODE_LOCAL else 0

    try:
        validate_bind_security(args.host, args.token)
    except ValueError as exc:
        sys.stderr.write(f"错误: {exc}\n")
        sys.exit(1)

    sch = Scheduler(pi_path, state_dir, workers if args.mode == MODE_LOCAL else 0, workdir, token=args.token,
                    allow_no_isolation=args.allow_no_isolation,
                    allow_net_host=args.allow_net_host,
                    task_timeout_s=args.task_timeout_seconds, mode=args.mode)
    STATE["mode"] = args.mode
    STATE["role"] = "worker" if args.mode == MODE_WORKER else "control"
    STATE["worker_id"] = args.worker_id
    STATE["control_url"] = args.control_url
    STATE["host"] = args.host
    STATE["canonical_host"] = args.canonical_host
    STATE["scheduler"] = sch
    STATE["pi_path"] = pi_path
    if args.mode == MODE_LOCAL:
        sch._dispatcher.start()

    # 指标广播线程：每 5s 向 SSE 客户端推一帧 metrics（时钟对齐，避免漂移）
    def _metrics_loop():
        while not sch._stop.is_set():
            try:
                sch.emit_metrics()
                time.sleep(5 - time.time() % 5)
            except Exception:
                time.sleep(5)

    threading.Thread(target=_metrics_loop, daemon=True, name="metrics-broadcast").start()

    server = ThreadingHTTPServer((args.host, args.port), HttpHandler)

    def _sig(signum, frame):
        sys.stderr.write("\n[scheduler] 收到信号 %s，正在优雅关闭…\n" % signum)
        threading.Thread(target=shutdown_loop, daemon=True).start()

    def shutdown_loop():
        server.shutdown()
        sch.shutdown()

    signal.signal(signal.SIGINT, _sig)
    signal.signal(signal.SIGTERM, _sig)

    print("=" * 68)
    print("[pi-web-ext] 调度器已启动")
    print(f"  pi 路径      : {pi_path}")
    print(f"  并行 agent   : {workers} workers")
    print(f"  监听        : http://{args.host}:{args.port}")
    print(f"  状态/会话目录: {state_dir}")
    print(f"  默认工作目录 : {workdir}")
    print(f"  令牌(鉴权)   : {'已启用' if args.token else '未启用（仅供本机）'}")
    print("  Ctrl+C 停止调度器（运行中的 agent 会被优雅 abort）")
    print("=" * 68)
    sys.stdout.flush()
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        sch.shutdown()
        server.server_close()


if __name__ == "__main__":
    run()