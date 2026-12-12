#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""pi-web-ext GenUI 端到端系统验证：调度器子进程 + HTTP 全链路。"""
import json
import subprocess
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

REPO = Path("/Users/sun7788/WorkBuddy/2026-12-11-23-56-22/pi-web-ext")
PORT = 8199
BASE = f"http://127.0.0.1:{PORT}"
WORK = Path("/tmp/pi-web-e2e/work")
STATE = Path("/tmp/pi-web-e2e/state")

subprocess.run(["rm", "-rf", str(WORK.parent), str(STATE)], check=False)
WORK.mkdir(parents=True, exist_ok=True)

proc = subprocess.Popen(
    [sys.executable, str(REPO / "runtime" / "scheduler.py"),
     "--pi", "/tmp/fake_pi_genui.py", "--workers", "1", "--port", str(PORT),
     "--state-dir", str(STATE), "--workdir", str(WORK), "--allow-no-isolation"],
    stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)

def api(path, body=None, method=None):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(BASE + path, data=data, method=method or ("POST" if data else "GET"),
                                 headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=10) as r:
        return json.loads(r.read().decode())

results = []
def check(name, ok, detail=""):
    results.append((name, ok, detail))
    print(("PASS " if ok else "FAIL ") + name + (f" | {detail}" if detail else ""))

try:
    # 等待服务就绪
    for _ in range(40):
        try:
            api("/api/stats"); break
        except Exception:
            time.sleep(0.25)
    else:
        raise SystemExit("scheduler did not start")

    # 1. 创建任务
    r = api("/api/tasks", {"prompt": "预检并给我部署面板", "name": "e2e-ui", "cwd": str(WORK)})
    tid = r["task"]["id"]
    check("task_created", r["ok"], tid)

    # 2. 等待完成并校验 UI surface
    for _ in range(40):
        t = api(f"/api/tasks/{tid}")["task"]
        if t["status"] == "done":
            break
        time.sleep(0.25)
    check("task_done", t["status"] == "done", t["endReason"])
    surfaces = t["uiSurfaces"]
    check("surface_extracted", len(surfaces) == 1,
          f"id={surfaces[0]['id'] if surfaces else '-'}")
    if surfaces:
        root = surfaces[0]["root"]
        check("surface_catalog_root", root["type"] == "Card", root.get("title", ""))
        kids = [c["type"] for c in root.get("children", [])]
        check("surface_children", kids == ["Metric", "Text", "Row"], ",".join(kids))

    # 3. 日志含 ui 行
    log = api(f"/api/tasks/{tid}/log")
    kinds = [rec["kind"] for rec in log["records"]]
    check("log_has_ui_kind", "ui" in kinds, f"kinds={sorted(set(kinds))}")

    # 4. 终态 UI action → resume 续接
    r = api(f"/api/tasks/{tid}/ui-action", {
        "surfaceId": "deploy-panel", "action": "deploy", "actionLabel": "开始发布",
        "values": {"note": "低峰发布"}})
    check("ui_action_resume", r.get("ok") and r.get("mode") == "resume", json.dumps(r, ensure_ascii=False)[:120])
    child_id = r.get("childTaskId", "")
    for _ in range(20):
        child = api(f"/api/tasks/{child_id}")["task"]
        if child["status"] in ("queued", "running", "starting", "done"):
            break
        time.sleep(0.25)
    check("child_created", child["parentTaskId"] == tid
          and child["status"] in ("queued", "running", "starting", "done"),
          child["status"])
    check("child_prompt_carries_action", "[界面操作 deploy-panel]" in child["effectivePrompt"]
          and "note=低峰发布" in child["effectivePrompt"])

    # 5. 证据持久化
    ev = api(f"/api/tasks/{tid}/evidence?after=0")["evidence"]
    kinds_ev = [e["kind"] for e in ev["events"]]
    check("evidence_ui_action_persisted", "ui_action" in kinds_ev,
          f"kinds={sorted(set(kinds_ev))}")

    # 6. 非法 action 被拒绝（HTTP 400 + invalid_action）
    try:
        api(f"/api/tasks/{tid}/ui-action", {"surfaceId": "deploy-panel", "action": "x" * 80})
        rejected, detail = False, "200"
    except urllib.error.HTTPError as e:
        payload = json.loads(e.read().decode())
        rejected = payload.get("error") == "invalid_action"
        detail = f"HTTP {e.code} {payload.get('error')}"
    check("ui_action_rejects_long_action", rejected, detail)

    # 7. SSE 快照含 uiSurfaces
    import socket
    sock = socket.create_connection(("127.0.0.1", PORT), timeout=5)
    sock.sendall(b"GET /api/events HTTP/1.1\r\nHost: 127.0.0.1\r\nAccept: text/event-stream\r\n\r\n")
    sock.settimeout(5)
    chunk = b""
    try:
        while b"uiSurfaces" not in chunk and len(chunk) < 262144:
            data = sock.recv(8192)
            if not data:
                break
            chunk += data
    except socket.timeout:
        pass
    sock.close()
    text = chunk.decode("utf-8", "replace")
    check("sse_snapshot_has_ui", '"uiSurfaces"' in text and "deploy-panel" in text,
          f"bytes={len(chunk)}")

finally:
    proc.terminate()
    try:
        proc.wait(timeout=5)
    except Exception:
        proc.kill()

fails = [r for r in results if not r[1]]
print(f"\n=== E2E 结果: {len(results) - len(fails)}/{len(results)} PASS ===")
sys.exit(1 if fails else 0)
