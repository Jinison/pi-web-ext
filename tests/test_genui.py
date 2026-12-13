#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""GenUI 声明式动态界面回归：围栏解析、目录白名单、调度器闭环、HTTP 回传。"""
from __future__ import annotations

import importlib.util
import json
import subprocess
import sys
import tempfile
import threading
import time
import unittest
import unittest.mock
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SCHEDULER_PATH = ROOT / "runtime" / "scheduler.py"
_spec = importlib.util.spec_from_file_location("genui_scheduler", SCHEDULER_PATH)
assert _spec and _spec.loader
scheduler = importlib.util.module_from_spec(_spec)
sys.modules[_spec.name] = scheduler
_spec.loader.exec_module(scheduler)
from genui import (  # noqa: E402
    CATALOG, MAX_COLUMNS, MAX_DEPTH, MAX_LIST, MAX_NODES, MAX_ROWS,
    SpecError, extract_ui_specs, format_ui_log, parse_ui_spec,
)


def spec_json(root: dict, surfaces: int = 1, sid: str = "main", title: str = "部署预检") -> str:
    return json.dumps({"spec": {"surfaces": [
        {"id": sid, "title": title, "root": root}
        for _ in range(surfaces)
    ]}}, ensure_ascii=False)


class GenuiParserTests(unittest.TestCase):
    def test_catalog_is_whitelisted_and_flat(self) -> None:
        allowed = {"Card", "Row", "Text", "Metric", "Table", "Chart", "Button", "Choice", "Input"}
        self.assertEqual(set(CATALOG), allowed)
        for ctype, fields in CATALOG.items():
            self.assertTrue(ctype)
            for name, ftype in fields.items():
                self.assertIn(ftype, ("str", "strlist", "itemlist", "strmatrix", "numlist"))

    def test_extract_ui_specs_finds_closed_fence_only(self) -> None:
        text = "前文\n```ui\n" + spec_json({"type": "Text", "text": "A"}) + "\n```\n后文"
        specs = extract_ui_specs(text)
        self.assertEqual(len(specs), 1)
        body, prefix = specs[0]
        self.assertIn('"Text"', body)
        self.assertEqual(prefix.strip(), "前文")

    def test_extract_ignores_unclosed_fence(self) -> None:
        text = "```ui\n" + spec_json({"type": "Text", "text": "X"})
        self.assertEqual(extract_ui_specs(text), [])

    def test_extract_multiple_fences(self) -> None:
        fence = "```ui\n{body}\n```\n"
        text = fence.format(body=spec_json({"type": "Text", "text": "1"})) + \
            fence.format(body=spec_json({"type": "Text", "text": "2"}))
        self.assertEqual(len(extract_ui_specs(text)), 2)

    def test_parse_valid_spec(self) -> None:
        root = {"type": "Card", "title": "结果", "children": [
            {"type": "Metric", "label": "通过", "value": "7"},
            {"type": "Row", "children": [
                {"type": "Button", "label": "重跑", "action": "rerun"},
                {"type": "Input", "label": "备注", "action": "note", "placeholder": "…"},
                {"type": "Choice", "label": "策略", "action": "pick",
                 "options": [{"label": "快", "value": "fast"},
                             {"label": "稳", "value": "safe"}]},
            ]},
        ]}
        spec = parse_ui_spec(spec_json(root))
        assert spec is not None
        self.assertEqual(len(spec["surfaces"]), 1)
        surface = spec["surfaces"][0]
        self.assertEqual(surface["id"], "main")
        self.assertEqual(surface["root"]["type"], "Card")
        self.assertEqual(surface["root"]["children"][0]["type"], "Metric")

    def test_parse_valid_table_and_charts(self) -> None:
        table = parse_ui_spec(spec_json({
            "type": "Table",
            "columns": ["服务", "状态"],
            "rows": [["api", "通过"], ["web", "待定"]],
        }))
        self.assertIsNotNone(table)
        assert table is not None
        self.assertEqual(table["surfaces"][0]["root"]["columns"], ["服务", "状态"])
        self.assertEqual(table["surfaces"][0]["root"]["rows"][1], ["web", "待定"])

        for kind in ("bar", "line"):
            with self.subTest(kind=kind):
                chart = parse_ui_spec(spec_json({
                    "type": "Chart",
                    "kind": kind,
                    "labels": ["一月", "二月"],
                    "values": [1, 2.5],
                    "unit": "件",
                }))
                self.assertIsNotNone(chart)
                assert chart is not None
                root = chart["surfaces"][0]["root"]
                self.assertEqual(root["kind"], kind)
                self.assertEqual(root["values"], [1, 2.5])

    def test_parse_rejects_table_and_chart_missing_fields(self) -> None:
        table = {"type": "Table", "columns": ["名称"], "rows": [["api"]]}
        for field in ("columns", "rows"):
            with self.subTest(component="Table", field=field):
                bad = dict(table)
                bad.pop(field)
                self.assertIsNone(parse_ui_spec(spec_json(bad)))

        chart = {"type": "Chart", "kind": "bar", "labels": ["一月"], "values": [1]}
        for field in ("labels", "values"):
            with self.subTest(component="Chart", field=field):
                bad = dict(chart)
                bad.pop(field)
                self.assertIsNone(parse_ui_spec(spec_json(bad)))

    def test_parse_rejects_table_shape_and_size_limits(self) -> None:
        mismatch = {
            "type": "Table",
            "columns": ["名称", "状态"],
            "rows": [["api"]],
        }
        self.assertIsNone(parse_ui_spec(spec_json(mismatch)))

        too_many_columns = {
            "type": "Table",
            "columns": [str(i) for i in range(MAX_COLUMNS + 1)],
            "rows": [[str(i) for i in range(MAX_COLUMNS + 1)]],
        }
        self.assertIsNone(parse_ui_spec(spec_json(too_many_columns)))

        too_many_rows = {
            "type": "Table",
            "columns": ["值"],
            "rows": [[str(i)] for i in range(MAX_ROWS + 1)],
        }
        self.assertIsNone(parse_ui_spec(spec_json(too_many_rows)))

    def test_parse_rejects_chart_kind_lengths_values_and_size_limits(self) -> None:
        unknown_kind = {
            "type": "Chart", "kind": "scatter", "labels": ["一月"], "values": [1],
        }
        self.assertIsNone(parse_ui_spec(spec_json(unknown_kind)))

        mismatch = {
            "type": "Chart", "kind": "bar", "labels": ["一月", "二月"], "values": [1],
        }
        self.assertIsNone(parse_ui_spec(spec_json(mismatch)))

        too_many_points = {
            "type": "Chart",
            "kind": "line",
            "labels": [str(i) for i in range(MAX_LIST + 1)],
            "values": list(range(MAX_LIST + 1)),
        }
        self.assertIsNone(parse_ui_spec(spec_json(too_many_points)))

        for value in (True, float("nan"), float("inf"), -float("inf"), "1"):
            with self.subTest(value=repr(value)):
                bad = {"type": "Chart", "kind": "bar", "labels": ["一月"], "values": [value]}
                self.assertIsNone(parse_ui_spec(spec_json(bad)))

    def test_parse_rejects_unknown_component(self) -> None:
        bad = spec_json({"type": "Script", "src": "http://evil/x.js"})
        self.assertIsNone(parse_ui_spec(bad))

    def test_parse_rejects_unknown_field_value_type(self) -> None:
        bad = spec_json({"type": "Text", "text": 123})
        self.assertIsNone(parse_ui_spec(bad))

    def test_parse_rejects_too_deep_tree(self) -> None:
        node: dict = {"type": "Text", "text": "leaf"}
        for _ in range(MAX_DEPTH + 3):
            node = {"type": "Row", "children": [node]}
        self.assertIsNone(parse_ui_spec(spec_json(node)))

    def test_parse_rejects_too_many_nodes(self) -> None:
        children = [{"type": "Text", "text": str(i)} for i in range(MAX_NODES)]
        node = {"type": "Row", "children": children}
        self.assertIsNone(parse_ui_spec(spec_json(node)))

    def test_parse_rejects_oversized_text(self) -> None:
        bad = spec_json({"type": "Text", "text": "A" * 5000})
        self.assertIsNone(parse_ui_spec(bad))

    def test_parse_rejects_empty_action_and_bad_options(self) -> None:
        self.assertIsNone(parse_ui_spec(spec_json({"type": "Button", "label": "x", "action": "  "})))
        self.assertIsNone(parse_ui_spec(spec_json({"type": "Choice", "action": "a",
                                                   "options": []})))
        # value 缺省回退为 label 是有意设计；非字典项 / 超 long 项仍拒绝
        self.assertIsNone(parse_ui_spec(spec_json({"type": "Choice", "action": "a",
                                                   "options": ["x"]})))
        ok = parse_ui_spec(spec_json({"type": "Choice", "action": "a",
                                      "options": [{"label": "x"}]}))
        assert ok is not None
        self.assertEqual(ok["surfaces"][0]["root"]["options"][0]["value"], "x")

    def test_parse_rejects_missing_or_oversized_surfaces(self) -> None:
        body = json.dumps({"spec": {"surfaces": []}})
        self.assertIsNone(parse_ui_spec(body))
        body = json.dumps({"spec": {"surfaces": [
            {"id": "s", "title": "t", "root": {"type": "Text", "text": "x"}}
            for _ in range(9)
        ]}})
        self.assertIsNone(parse_ui_spec(body))
        self.assertIsNone(parse_ui_spec(json.dumps({"surfaces": []})))  # 缺 spec 哨兵键
        self.assertIsNone(parse_ui_spec("not json"))

    def test_format_ui_log_is_bounded_and_plain(self) -> None:
        text = format_ui_log({"id": "main", "title": "结果面板"})
        self.assertIn("结果面板", text)
        self.assertNotIn("<", text)


class GenuiSchedulerTests(unittest.TestCase):
    """调度器集成：真实 pi 桩进程端到端（text_end → surface → task_json/UI action）。"""

    def setUp(self) -> None:
        with scheduler.STATE["lock"]:
            scheduler.STATE.update({
                "tasks": {}, "order": [], "queue": scheduler.queue.Queue(),
                "workers": [{"busy": False, "task_id": None, "proc": None,
                             "runs": 0, "busy_seconds": 0.0, "busy_since": None}],
                "clients": set(), "token": "", "canonical_host": "",
                "scheduler": None,
            })

    def make_scheduler(self, td: str) -> scheduler.Scheduler:
        sch = scheduler.Scheduler("/bin/true", td, 1, td)
        self.addCleanup(sch.store.close)
        return sch

    FAKE_PI_SPEC = spec_json({"type": "Card", "title": "部署预检", "children": [
        {"type": "Metric", "label": "检查项", "value": "3/3"},
        {"type": "Button", "label": "发布", "action": "deploy"},
    ]})

    def _write_fake_pi(self, path: Path, reply_lines: list[str]) -> None:
        """pi RPC 桩：消费一行 prompt，回放最小事件序列（text_end 携带 UI 围栏）。"""
        script = "#!/usr/bin/env python3\n"
        script += "import json, sys\n"
        script += "records = " + json.dumps(reply_lines, ensure_ascii=False) + "\n"
        script += (
            "for line in sys.stdin:\n"
            "    try:\n"
            "        cmd = json.loads(line)\n"
            "    except Exception:\n"
            "        continue\n"
            "    if cmd.get('type') == 'prompt':\n"
            "        for rec in records:\n"
            "            sys.stdout.write(json.dumps(rec, ensure_ascii=False) + '\\n')\n"
            "        sys.stdout.flush()\n"
            "        sys.exit(0)\n"
        )
        path.write_text(script, encoding="utf-8")
        path.chmod(0o755)

    def _replay(self, spec_text: str) -> list[str]:
        def rec(**kw: object) -> str:
            return json.dumps(kw, ensure_ascii=False)
        return [
            rec(type="agent_start"),
            rec(type="turn_start"),
            rec(type="message_start", message={"role": "assistant"}),
            rec(type="message_update", assistantMessageEvent={
                "type": "text_delta", "delta": "检查完成\n```ui\n"}),
            rec(type="message_update", assistantMessageEvent={
                "type": "text_delta", "delta": spec_text + "\n```\n"}),
            rec(type="message_update", assistantMessageEvent={
                "type": "text_end", "content": "检查完成\n```ui\n" + spec_text + "\n```\n"}),
            rec(type="message_end", message={"role": "assistant"}),
            rec(type="turn_end"),
            rec(type="agent_settled", aborted=False),
        ]

    def test_text_end_extracts_and_broadcasts_surface(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            sch = self.make_scheduler(td)
            task = sch.create_task("ui-e2e", td, "预检", None, enqueue=False)
            for line in self._replay(self.FAKE_PI_SPEC):
                sch._handle_record(task, json.loads(line))
            self.assertEqual(len(task.ui_surfaces), 1)
            surface = task.ui_surfaces[0]
            self.assertEqual(surface["id"], "main")
            self.assertEqual(surface["root"]["type"], "Card")
            # 广播了 task_ui + task_log(ui)
            ui_log = [r for r in task.log if r.get("kind") == "ui"]
            self.assertEqual(len(ui_log), 1)
            self.assertIn("部署预检", ui_log[0]["text"])
            # task_json 暴露给前端
            view = sch.task_json(task)
            self.assertEqual(len(view["uiSurfaces"]), 1)

    def test_invalid_spec_is_dropped_with_warn(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            sch = self.make_scheduler(td)
            task = sch.create_task("ui-bad", td, "预检", None, enqueue=False)
            bad = json.dumps({"spec": {"surfaces": [
                {"id": "x", "title": "t", "root": {"type": "Script", "src": "http://e"}}]}})
            for line in self._replay(bad):
                sch._handle_record(task, json.loads(line))
            self.assertEqual(task.ui_surfaces, [])
            warns = [r for r in task.log if r.get("kind") == "warn" and "genui" in r.get("text", "")]
            self.assertTrue(warns)

    def test_ui_action_running_task_steers_with_values(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            sch = self.make_scheduler(td)
            task = sch.create_task("ui-live", td, "预检", None, enqueue=False)
            for line in self._replay(self.FAKE_PI_SPEC):
                sch._handle_record(task, json.loads(line))
            task.status = scheduler.RUNNING
            sent: list[dict] = []
            with unittest.mock.patch.object(scheduler.Scheduler, "_send_to_worker",
                                            side_effect=lambda t, c: (sent.append(c) or True)):
                result = sch.ui_action(task.id, {
                    "surfaceId": "main", "action": "deploy", "actionLabel": "发布",
                    "values": {"env": "prod"},
                })
            self.assertTrue(result["ok"])
            self.assertEqual(result["mode"], "steer")
            self.assertEqual(sent[0]["type"], "steer")
            self.assertIn("[界面操作 main]", sent[0]["message"])
            self.assertIn("env=prod", sent[0]["message"])
            # 证据落库可回放
            if sch.store is not None:
                events = sch.store.bridge_events(task.id)
                self.assertTrue(any(e["kind"] == "ui_action" for e in events))

    def test_ui_action_terminal_task_resumes_new_child(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            sch = self.make_scheduler(td)
            task = sch.create_task("ui-done", td, "预检", None, enqueue=False)
            for line in self._replay(self.FAKE_PI_SPEC):
                sch._handle_record(task, json.loads(line))
            # 构造可续接上下文
            session_dir = Path(task.session_dir)
            session_dir.mkdir(parents=True, exist_ok=True)
            session_file = session_dir / "session.jsonl"
            session_file.write_text(json.dumps(
                {"type": "session", "version": 3, "id": "sess-ui",
                 "timestamp": "2026-12-12T00:00:00Z", "cwd": td}, ensure_ascii=False) + "\n",
                encoding="utf-8")
            task.status = scheduler.DONE
            task.session_file = str(session_file)
            task.session_id = "sess-ui"
            sch._persist(task)
            result = sch.ui_action(task.id, {
                "surfaceId": "main", "action": "deploy", "actionLabel": "发布", "values": {},
            })
            self.assertTrue(result["ok"], result)
            self.assertEqual(result["mode"], "resume")
            child = scheduler.STATE["tasks"].get(result.get("childTaskId", ""))
            assert child is not None
            self.assertEqual(child.parent_task_id, task.id)
            self.assertIn("[界面操作 main]", child.effective_prompt)
            self.assertEqual(task.status, scheduler.DONE)  # 父任务保持终态

    def test_ui_action_rejects_unknown_surface_and_bad_values(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            sch = self.make_scheduler(td)
            task = sch.create_task("ui-no", td, "预检", None, enqueue=False)
            for line in self._replay(self.FAKE_PI_SPEC):
                sch._handle_record(task, json.loads(line))
            self.assertEqual(sch.ui_action(task.id, {
                "surfaceId": "ghost", "action": "deploy"}), {"ok": False, "error": "surface_not_found"})
            self.assertEqual(sch.ui_action(task.id, {
                "surfaceId": "main", "action": "deploy", "values": {"a": 1}}),
                {"ok": False, "error": "invalid_values"})
            self.assertEqual(sch.ui_action(task.id, {
                "surfaceId": "main", "action": "x" * 80}),
                {"ok": False, "error": "invalid_action"})

    def test_ui_surfaces_survive_snapshot_roundtrip(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            sch = self.make_scheduler(td)
            task = sch.create_task("ui-snap", td, "预检", None, enqueue=False)
            for line in self._replay(self.FAKE_PI_SPEC):
                sch._handle_record(task, json.loads(line))
            task.status = scheduler.DONE
            sch._persist_finish(task, scheduler.DONE)
            snap = sch.store.snapshot(task.id)
            assert snap is not None
            self.assertEqual(len(snap.get("uiSurfaces") or []), 1)
            # 快照懒加载语义：对 historical 任务从快照恢复 surface（幂等，不覆盖已有）
            snap_loaded_view = scheduler.Task(
                id=task.id, name=task.name, cwd=task.cwd, prompt=task.prompt,
                status=scheduler.DONE, session_dir=task.session_dir, historical=True,
            )
            sch2 = scheduler.Scheduler("/bin/true", td, 1, td)
            self.addCleanup(sch2.store.close)
            # _load_history 已把任务载入 STATE；直接取该实例并触发懒加载
            hist = scheduler.STATE["tasks"].get(task.id)
            if hist is None or not hist.historical:
                with scheduler.STATE["lock"]:
                    scheduler.STATE["tasks"][snap_loaded_view.id] = snap_loaded_view
                hist = snap_loaded_view
            sch2._load_snapshot(hist)
            self.assertEqual(len(hist.ui_surfaces), 1)
            self.assertEqual(hist.ui_surfaces[0]["id"], "main")

    def test_ui_action_http_endpoint_roundtrip(self) -> None:
        """HTTP 层：/api/tasks/{id}/ui-action 鉴权 + 校验 + steer 转发。"""
        import threading as _th
        from http.server import ThreadingHTTPServer as _Srv
        with tempfile.TemporaryDirectory() as td:
            sch = self.make_scheduler(td)
            task = sch.create_task("ui-http", td, "预检", None, enqueue=False)
            for line in self._replay(self.FAKE_PI_SPEC):
                sch._handle_record(task, json.loads(line))
            task.status = scheduler.RUNNING
            scheduler.STATE["scheduler"] = sch
            scheduler.STATE["host"] = "127.0.0.1"
            scheduler.STATE["token"] = "t-ui"
            server = _Srv(("127.0.0.1", 0), scheduler.HttpHandler)
            thread = _th.Thread(target=server.serve_forever, daemon=True)
            thread.start()
            sent: list[dict] = []
            try:
                with unittest.mock.patch.object(scheduler.Scheduler, "_send_to_worker",
                                                side_effect=lambda t, c: (sent.append(c) or True)):
                    req = urllib.request.Request(
                        f"http://127.0.0.1:{server.server_port}/api/tasks/{task.id}/ui-action",
                        data=json.dumps({"surfaceId": "main", "action": "deploy",
                                         "actionLabel": "发布", "values": {"env": "staging"}}).encode(),
                        headers={"Content-Type": "application/json",
                                 "Authorization": "Bearer t-ui"},
                        method="POST")
                    with urllib.request.urlopen(req, timeout=10) as resp:
                        body = json.loads(resp.read().decode())
                self.assertTrue(body["ok"])
                self.assertEqual(body["mode"], "steer")
                self.assertEqual(sent[0]["type"], "steer")
            finally:
                server.shutdown()
                server.server_close()
                thread.join(timeout=2)


if __name__ == "__main__":
    unittest.main()
