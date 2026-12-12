#!/usr/bin/env python3
import json, sys, os
args = sys.argv[1:]
session_dir = ""
for i, a in enumerate(args):
    if a == "--session-dir" and i + 1 < len(args):
        session_dir = args[i + 1]
if session_dir:
    try:
        os.makedirs(session_dir, exist_ok=True)
        path = os.path.join(session_dir, "session.jsonl")
        with open(path, "w", encoding="utf-8") as f:
            f.write(json.dumps({"type": "session", "version": 3, "id": "sess-e2e",
                                "timestamp": "2026-12-12T00:00:00Z",
                                "cwd": session_dir}, ensure_ascii=False) + "\n")
    except Exception:
        pass
SPEC = {
  "spec": {"surfaces": [{
    "id": "deploy-panel", "title": "部署预检面板",
    "root": {"type": "Card", "title": "预检结果", "children": [
      {"type": "Metric", "label": "检查项", "value": "3/3 通过"},
      {"type": "Text", "text": "所有服务健康，可以发布。"},
      {"type": "Row", "children": [
        {"type": "Button", "label": "开始发布", "action": "deploy"},
        {"type": "Choice", "label": "发布策略", "action": "pick_strategy",
         "options": [{"label": "蓝绿", "value": "blue-green"}, {"label": "滚动", "value": "rolling"}]},
        {"type": "Input", "label": "发布备注", "action": "note", "placeholder": "可选"}
      ]}
    ]}
  }]}
}
fence = "```ui\n" + json.dumps(SPEC, ensure_ascii=False) + "\n```"
text_part = "预检完成。\n\n" + fence + "\n\n等待你的操作。"
def rec(**kw): return kw
def frame(obj): return json.dumps(obj, ensure_ascii=False)
seq = 0
session_file = os.path.join(session_dir, "session.jsonl") if session_dir else ""
for line in sys.stdin:
    try: cmd = json.loads(line)
    except Exception: continue
    ctype = cmd.get("type", "")
    cid = cmd.get("id")
    if ctype == "get_state" and cid:
        seq += 1
        sys.stdout.write(frame(rec(type="response", id=cid, success=True,
            data={"sessionId": "sess-e2e", "sessionFile": session_file,
                  "model": "fake", "mode": "rpc"})) + "\n")
    elif ctype == "get_session_stats" and cid:
        sys.stdout.write(frame(rec(type="response", id=cid, success=True,
            data={"sessionId": "sess-e2e", "tokens": 10})) + "\n")
    elif ctype == "get_entries" and cid:
        sys.stdout.write(frame(rec(type="response", id=cid, success=True,
            data={"entries": {}})) + "\n")
    elif ctype == "prompt":
        out = [
            rec(type="agent_start"),
            rec(type="turn_start"),
            rec(type="message_start", message={"role": "assistant"}),
            rec(type="message_update", assistantMessageEvent={"type": "text_delta", "delta": text_part[:40]}),
            rec(type="message_update", assistantMessageEvent={"type": "text_delta", "delta": text_part[40:]}),
            rec(type="message_update", assistantMessageEvent={"type": "text_end", "content": text_part}),
            rec(type="message_end", message={"role": "assistant"}),
            rec(type="turn_end"),
            rec(type="agent_settled", aborted=False),
        ]
        for r in out: sys.stdout.write(frame(r) + "\n")
    sys.stdout.flush()
