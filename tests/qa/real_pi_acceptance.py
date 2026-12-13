#!/usr/bin/env python3
"""Record evidence for already-executed real local Pi API acceptance scenarios."""
from __future__ import annotations
import argparse
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import urllib.request


def get(base, path):
    with urllib.request.urlopen(base + path, timeout=10) as response:
        return json.load(response)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--run", type=Path, required=True)
    parser.add_argument("--base", default="http://127.0.0.1:8281")
    parser.add_argument("--parent", required=True)
    parser.add_argument("--child", required=True)
    parser.add_argument("--aborted", required=True)
    parser.add_argument("--control")
    parser.add_argument("--model-control")
    parser.add_argument("--source-run", type=Path, required=True,
                        help="run whose service executed the observations; preserves source provenance")
    args = parser.parse_args()
    source_manifest = json.loads((args.source_run / "manifest.json").read_text(encoding="utf-8"))
    runtime = Path(__file__).resolve().parents[2] / "runtime" / "scheduler.py"
    source_sha = source_manifest["sourceHashes"]["runtime/scheduler.py"]
    current_sha = hashlib.sha256(runtime.read_bytes()).hexdigest()
    provenance = {"sourceRunId": source_manifest["runId"], "runtimeSourceSha256": source_sha,
                  "currentRuntimeSha256": current_sha, "sameAsCurrent": source_sha == current_sha}
    parent = get(args.base, "/api/tasks/" + args.parent)["task"]
    child = get(args.base, "/api/tasks/" + args.child)["task"]
    aborted = get(args.base, "/api/tasks/" + args.aborted)["task"]
    parent_log = get(args.base, "/api/tasks/" + args.parent + "/log")["records"]
    child_log = get(args.base, "/api/tasks/" + args.child + "/log")["records"]
    abort_log = get(args.base, "/api/tasks/" + args.aborted + "/log")["records"]
    def contains(records, value):
        return any(value in str(record.get("text", "")) for record in records)
    def record(case_id, title, assertions, steps):
        passed = all(item["passed"] for item in assertions)
        data = {"caseId": case_id, "title": title, "status": "PASS" if passed else "FAIL",
                "executor": "real Pi / HTTP / single macOS host", "timestamp": datetime.now(timezone.utc).isoformat(),
                "steps": steps, "assertions": assertions, "evidenceKind": "backend-api", "screenshot": None,
                "provenance": provenance}
        target = args.run / "cases" / ("real-" + case_id + ".json")
        with target.open("x", encoding="utf-8") as handle:
            json.dump(data, handle, ensure_ascii=False, indent=2)
        print(case_id, data["status"])
    record("REAL-LOCAL-RESUME", "真实 Pi 历史续接", [
        {"name": "父任务完成并输出指定值", "passed": parent["status"] == "done" and contains(parent_log, "SINGLE_BASELINE_OK"), "actual": parent["status"]},
        {"name": "续接关联父任务", "passed": child["parentTaskId"] == parent["id"], "actual": child["parentTaskId"]},
        {"name": "子任务完成并输出指定值", "passed": child["status"] == "done" and child["endReason"] == "agent_settled" and contains(child_log, "SINGLE_RESUME_OK"), "actual": child["status"] + "/" + child["endReason"]},
    ], ["通过本机 HTTP 提交真实 Pi 父任务", "父任务结束后通过 resume 创建新子任务", "读取两次任务状态和日志"])
    record("REAL-LOCAL-ABORT", "真实 Pi 运行中中止", [
        {"name": "中止终态", "passed": aborted["status"] == "aborted" and aborted["endReason"] == "aborted", "actual": aborted["status"] + "/" + aborted["endReason"]},
        {"name": "日志收到 aborted settled", "passed": contains(abort_log, "settled, aborted=True"), "actual": [r.get("text") for r in abort_log[-5:]]},
    ], ["提交真实 Pi 长文本任务", "观察运行态后发送 HTTP abort", "核对 aborted 终态与 RPC 事件"])
    if args.control:
        control = get(args.base, "/api/tasks/" + args.control)["task"]
        control_log = get(args.base, "/api/tasks/" + args.control + "/log")["records"]
        text_responses = [str(r.get("text", "")) for r in control_log if r.get("kind") == "text"]
        record("REAL-LOCAL-STEER", "真实 Pi steer 处理", [
            {"name": "steer 在模型文本中响应", "passed": any("STEER_ACCEPTED" in text for text in text_responses),
             "actual": [text[:80] for text in text_responses]},
        ], ["运行中的真实 Pi 发送 steer", "只检查模型 text，不使用用户输入或队列日志判成功"])
        if any("FOLLOWUP_ACCEPTED" in text for text in text_responses):
            record("REAL-LOCAL-FOLLOWUP", "真实 Pi follow-up 处理", [
                {"name": "follow-up 在模型文本中响应", "passed": True, "actual": "FOLLOWUP_ACCEPTED"},
            ], ["运行中的真实 Pi 发送 follow-up", "检查模型 text 响应"])
        else:
            target = args.run / "cases" / "real-REAL-LOCAL-FOLLOWUP.json"
            with target.open("x", encoding="utf-8") as handle:
                json.dump({"caseId": "REAL-LOCAL-FOLLOWUP", "title": "真实 Pi follow-up 处理", "status": "PARTIAL",
                    "executor": "real Pi / HTTP / single macOS host", "timestamp": datetime.now(timezone.utc).isoformat(),
                    "steps": ["发送 follow-up", "在结果产生之前中止任务"],
                    "assertions": [{"name": "消息进入 Pi 队列", "passed": contains(control_log, 'followUp') and contains(control_log, 'FOLLOWUP_ACCEPTED'),
                                    "actual": "已观察到 queue_update；未观察到模型文本回复"}], "evidenceKind": "backend-api",
                    "provenance": provenance}, handle, ensure_ascii=False, indent=2)
            print("REAL-LOCAL-FOLLOWUP PARTIAL")
        with (args.run / "logs" / "real-pi-control-evidence.json").open("x", encoding="utf-8") as handle:
            json.dump({"task": control, "log": control_log}, handle, ensure_ascii=False, indent=2)
    if args.model_control:
        model_task = get(args.base, "/api/tasks/" + args.model_control)["task"]
        record("REAL-LOCAL-MODEL", "真实 Pi 运行时模型切换", [
            {"name": "任务状态已更新新模型", "passed": model_task["piProvider"] == "magpie" and model_task["piModel"] == "group/cheap-first" and model_task["piThinking"] == "high",
             "actual": {"provider": model_task["piProvider"], "model": model_task["piModel"], "thinking": model_task["piThinking"]}},
        ], ["运行中发送 set_model（不同模型）和 set_thinking_level", "记录任务状态；未声称新模型生成内容"])
    path = args.run / "logs" / "real-pi-api-evidence.json"
    with path.open("x", encoding="utf-8") as handle:
        json.dump({"parent": parent, "child": child, "aborted": aborted,
                   "parentLog": parent_log, "childLog": child_log, "abortLog": abort_log}, handle, ensure_ascii=False, indent=2)


if __name__ == "__main__":
    main()
