#!/usr/bin/env python3
"""Deterministic RPC fixture for UI acceptance; NEVER a real provider/worker proof."""
import json
import os
from pathlib import Path
import sys
import threading
import time
import uuid

args = sys.argv[1:]
session_dir = Path(args[args.index("--session-dir") + 1])
session_dir.mkdir(parents=True, exist_ok=True)
session_file = Path(args[args.index("--session") + 1]) if "--session" in args else session_dir / "fixture.jsonl"
if not session_file.exists():
    session_file.write_text(json.dumps({"type": "session", "version": 3, "id": str(uuid.uuid4()),
        "timestamp": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), "cwd": os.getcwd()}) + "\n", encoding="utf-8")
header = json.loads(session_file.read_text(encoding="utf-8").splitlines()[0])
session_id = header["id"]
output_lock = threading.Lock()
file_lock = threading.Lock()
stop = threading.Event()
entries = []


def emit(record):
    with output_lock:
        print(json.dumps(record, ensure_ascii=False), flush=True)


def response(command, data=None, success=True):
    if command.get("id"):
        emit({"type": "response", "id": command["id"], "command": command["type"],
              "success": success, "data": data or {}})


def append(role, text):
    entry = {"type": "message", "id": uuid.uuid4().hex[:8],
             "parentId": entries[-1]["id"] if entries else None,
             "timestamp": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
             "message": {"role": role, "content": [{"type": "text", "text": text}]}}
    entries.append(entry)
    with file_lock, session_file.open("a", encoding="utf-8") as handle:
        handle.write(json.dumps(entry, ensure_ascii=False) + "\n")
        handle.flush()
        os.fsync(handle.fileno())


def run_prompt(command):
    text = command.get("message", "")
    append("user", text)
    response(command, {"disposition": "started"})
    emit({"type": "agent_start"})
    emit({"type": "turn_start"})
    if "QA_HOLD" in text:
        stop.wait(45)
    else:
        stop.wait(0.8)
    if stop.is_set():
        emit({"type": "agent_settled", "aborted": True})
        return
    emit({"type": "message_start", "message": {"role": "assistant"}})
    if "QA_ERROR" in text:
        emit({"type": "message_end", "message": {"role": "assistant", "stopReason": "error",
              "errorMessage": "QA injected provider failure (simulated RPC)"}})
    else:
        output = "QA fixture completed (simulated RPC)."
        if "QA_GENUI" in text:
            spec = {"spec": {"surfaces": [{"id": "qa-panel", "title": "QA 模拟预检面板", "root": {"type": "Card",
                "title": "协议桩预检结果", "children": [
                    {"type": "Metric", "label": "模拟检查", "value": "3/3"},
                    {"type": "Table", "columns": ["检查", "结果"], "rows": [["协议", "通过"], ["快照", "通过"]]},
                    {"type": "Chart", "kind": "bar", "labels": ["通过", "失败"], "values": [3, 0]},
                    {"type": "Button", "label": "继续模拟预检", "action": "qa_continue"}]}}]}}
            output += "\n```ui\n" + json.dumps(spec, ensure_ascii=False) + "\n```"
        append("assistant", output)
        emit({"type": "message_update", "assistantMessageEvent": {"type": "text_delta", "delta": output}})
        emit({"type": "message_update", "assistantMessageEvent": {"type": "text_end", "content": output}})
        emit({"type": "message_end", "message": {"role": "assistant", "content": [{"type": "text", "text": output}]}})
    emit({"type": "turn_end"})
    emit({"type": "agent_settled", "aborted": False})


for line in sys.stdin:
    try:
        command = json.loads(line)
    except ValueError:
        continue
    kind = command.get("type")
    if kind == "prompt":
        threading.Thread(target=run_prompt, args=(command,), daemon=True).start()
    elif kind == "abort":
        stop.set()
    elif kind == "get_state":
        response(command, {"sessionId": session_id, "sessionFile": str(session_file)})
    elif kind == "get_session_stats":
        response(command, {"sessionId": session_id, "tokens": 80})
    elif kind == "get_entries":
        response(command, {"entries": entries})
    else:
        response(command, {})
