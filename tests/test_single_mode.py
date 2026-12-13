#!/usr/bin/env python3
"""Single-host functional checks beyond the large legacy suite."""
from __future__ import annotations

import importlib.util
import json
from pathlib import Path
import queue
import subprocess
import sys
import tempfile
import threading
import time
import unittest
import urllib.error
import urllib.request
from http.server import ThreadingHTTPServer
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
spec = importlib.util.spec_from_file_location("single_scheduler", ROOT / "runtime" / "scheduler.py")
assert spec and spec.loader
scheduler = importlib.util.module_from_spec(spec)
sys.modules[spec.name] = scheduler
spec.loader.exec_module(scheduler)


class SingleModeTests(unittest.TestCase):
    def setUp(self):
        with scheduler.STATE["lock"]:
            scheduler.STATE.update({"tasks": {}, "order": [], "queue": queue.Queue(), "workers": [], "clients": set(),
                                    "host": "127.0.0.1", "canonical_host": "", "mode": scheduler.MODE_LOCAL})

    def test_session_store_init_failure_closes_allocated_connection(self):
        fake = mock.Mock()
        fake.row_factory = None
        with mock.patch.object(scheduler.sqlite3, "connect", return_value=fake), \
                mock.patch.object(scheduler.SessionStore, "_migrate_schema", side_effect=OSError("migration failed")):
            with self.assertRaisesRegex(OSError, "migration failed"):
                scheduler.SessionStore(Path("/not-opened"))
        fake.close.assert_called_once()

    def test_task_type_and_authorization_modes_persist(self):
        with tempfile.TemporaryDirectory() as td:
            sch = scheduler.Scheduler("/bin/true", td, 0, td)
            self.addCleanup(sch.shutdown)
            policy = scheduler.normalize_task_policy({"prompt": "审查", "taskType": "review", "taskTypeExplicit": True,
                "taskContext": "关注安全", "workMode": "engineering", "authorization": scheduler.AUTH_OWNER_WRITE,
                "verification": scheduler.VERIFY_PENDING, "authorizationNote": "owner approved"})
            task = sch.create_task("review", td, "审查", policy, enqueue=False)
            row = sch.store.row(task.id)
            self.assertEqual(row["task_type"], "review")
            self.assertEqual(row["work_mode"], scheduler.WORK_MODE_ENGINEERING)
            self.assertEqual(row["authorization"], scheduler.AUTH_OWNER_WRITE)
            self.assertIn("关注安全", task.effective_prompt)

    def test_single_fixture_session_management_persists_across_restart(self):
        with tempfile.TemporaryDirectory() as td:
            sch = scheduler.Scheduler(sys.executable, td, 1, td, allow_no_isolation=True)
            self.addCleanup(sch.shutdown)
            sch._pi_command = lambda task: [sys.executable, str(ROOT / "tests/qa/fixture_pi.py"),
                                            "--session-dir", task.session_dir]
            sch._dispatcher.start()
            task = sch.create_task("before", td, "QA_BASIC", enqueue=True)
            deadline = time.monotonic() + 12
            while time.monotonic() < deadline and task.status not in (scheduler.DONE, scheduler.FAILED):
                time.sleep(.02)
            self.assertEqual(task.status, scheduler.DONE)
            self.assertEqual(sch.rename(task.id, "after").name, "after")
            self.assertTrue(sch.pin(task.id, True).pinned)
            self.assertTrue(sch.archive(task.id).archived)
            sch.shutdown()
            with scheduler.STATE["lock"]:
                scheduler.STATE.update({"tasks": {}, "order": [], "queue": queue.Queue(), "workers": [], "clients": set()})
            restarted = scheduler.Scheduler(sys.executable, td, 1, td, allow_no_isolation=True)
            self.addCleanup(restarted.shutdown)
            restored = scheduler.STATE["tasks"][task.id]
            self.assertEqual(restored.name, "after")
            self.assertTrue(restored.pinned)
            self.assertTrue(restored.archived)
            self.assertFalse(restarted.restore(task.id).archived)
            records, _ = restarted.log_json(task.id)
            self.assertTrue(any("QA fixture completed" in item.get("text", "") for item in records))

    def test_concurrent_fixture_tasks_observe_worker_limit_and_release(self):
        with tempfile.TemporaryDirectory() as td:
            sch = scheduler.Scheduler(sys.executable, td, 1, td, allow_no_isolation=True)
            self.addCleanup(sch.shutdown)
            sch._pi_command = lambda task: [sys.executable, str(ROOT / "tests/qa/fixture_pi.py"),
                                            "--session-dir", task.session_dir]
            sch._dispatcher.start()
            first = sch.create_task("held", td, "QA_HOLD", enqueue=True)
            deadline = time.monotonic() + 8
            while time.monotonic() < deadline and first.status != scheduler.RUNNING:
                time.sleep(.02)
            self.assertEqual(first.status, scheduler.RUNNING)
            second = sch.create_task("queued", td, "QA_BASIC", enqueue=True)
            self.assertEqual(second.status, scheduler.QUEUED)
            self.assertTrue(sch.abort(first.id))
            deadline = time.monotonic() + 15
            while time.monotonic() < deadline and second.status not in (scheduler.DONE, scheduler.FAILED):
                time.sleep(.02)
            self.assertEqual(first.status, scheduler.ABORTED)
            self.assertEqual(second.status, scheduler.DONE)
            self.assertEqual(second.end_reason, "agent_settled")

    def test_local_http_task_lifecycle_uses_real_product_routes(self):
        with tempfile.TemporaryDirectory() as td:
            sch = scheduler.Scheduler("/bin/true", td, 0, td)
            scheduler.STATE["scheduler"] = sch
            server = ThreadingHTTPServer(("127.0.0.1", 0), scheduler.HttpHandler)
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()
            base = f"http://127.0.0.1:{server.server_port}"
            try:
                body = json.dumps({"name": "single-api", "prompt": "hello", "cwd": td}).encode()
                req = urllib.request.Request(base + "/api/tasks", data=body, headers={"Content-Type": "application/json"}, method="POST")
                with urllib.request.urlopen(req, timeout=3) as response:
                    created = json.loads(response.read())
                tid = created["task"]["id"]
                self.assertEqual(response.status, 201)
                with urllib.request.urlopen(base + "/api/tasks/" + tid, timeout=3) as response:
                    task = json.loads(response.read())["task"]
                self.assertEqual(task["status"], "queued")
                with urllib.request.urlopen(base + "/api/healthz", timeout=3) as response:
                    self.assertEqual(json.loads(response.read())["mode"], scheduler.MODE_LOCAL)
            finally:
                sch.shutdown(); server.shutdown(); server.server_close(); thread.join(timeout=2)

    def test_http_sse_streams_created_update_log_and_finished_events(self):
        with tempfile.TemporaryDirectory() as td:
            sch = scheduler.Scheduler("/bin/true", td, 1, td)
            sch._dispatcher.start()
            scheduler.STATE["scheduler"] = sch
            server = ThreadingHTTPServer(("127.0.0.1", 0), scheduler.HttpHandler)
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()
            stop = threading.Event()
            received = []
            def consume():
                request = urllib.request.Request(f"http://127.0.0.1:{server.server_port}/api/events",
                                                 headers={"Accept": "text/event-stream"})
                try:
                    with urllib.request.urlopen(request, timeout=4) as response:
                        while not stop.is_set():
                            line = response.readline()
                            if not line:
                                break
                            received.append(line.decode("utf-8", "replace"))
                except (OSError, TimeoutError):
                    return
            consumer = threading.Thread(target=consume, daemon=True)
            consumer.start()
            try:
                deadline = time.monotonic() + 4
                while time.monotonic() < deadline and not any("event: snapshot" in line for line in received):
                    time.sleep(.01)
                body = json.dumps({"name": "sse-task", "prompt": "hello", "cwd": td}).encode()
                req = urllib.request.Request(f"http://127.0.0.1:{server.server_port}/api/tasks", data=body,
                                            headers={"Content-Type": "application/json"}, method="POST")
                with urllib.request.urlopen(req, timeout=3) as response:
                    created = json.loads(response.read())["task"]
                tid = created["id"]
                deadline = time.monotonic() + 4
                frame_data = ""
                while time.monotonic() < deadline:
                    frame_data = "".join(received)
                    if "task_finished" in frame_data and tid in frame_data:
                        break
                    time.sleep(.02)
                frame_data = "".join(received)
                self.assertIn("event: snapshot", frame_data)
                self.assertIn('"type": "task_created"', frame_data)
                self.assertIn('"type": "task_update"', frame_data)
                self.assertIn('"type": "task_log"', frame_data)
                self.assertIn('"type": "task_finished"', frame_data)
                self.assertIn(tid, frame_data)
                with urllib.request.urlopen(f"http://127.0.0.1:{server.server_port}/api/tasks/{tid}", timeout=3) as response:
                    final = json.loads(response.read())["task"]
                self.assertEqual(final["status"], scheduler.FAILED)
            finally:
                stop.set()
                server.shutdown(); server.server_close(); thread.join(timeout=2); consumer.join(timeout=2)
                sch.shutdown()

    def test_abort_running_pi_process_reaches_aborted_terminal_state(self):
        """Protocol fixture, not a real model: wait for prompt acceptance before abort."""
        with tempfile.TemporaryDirectory() as td:
            sch = scheduler.Scheduler(sys.executable, td, 1, td, allow_no_isolation=True)
            self.addCleanup(sch.shutdown)
            sch._pi_command = lambda task: [sys.executable, str(ROOT / "tests/qa/fixture_pi.py"),
                                            "--session-dir", task.session_dir]
            sch._dispatcher.start()
            task = sch.create_task("abort", td, "QA_HOLD", scheduler.normalize_task_policy({"prompt": "QA_HOLD"}))
            deadline = time.monotonic() + 8
            while time.monotonic() < deadline and task.status != scheduler.RUNNING:
                time.sleep(.02)
            self.assertEqual(task.status, scheduler.RUNNING)
            self.assertTrue(sch.abort(task.id))
            deadline = time.monotonic() + 12
            while time.monotonic() < deadline and task.status not in (scheduler.ABORTED, scheduler.FAILED):
                time.sleep(.02)
            self.assertEqual(task.status, scheduler.ABORTED)
            self.assertEqual(task.end_reason, "aborted")
            with scheduler.STATE["lock"]:
                worker = scheduler.STATE["workers"][0]
                self.assertFalse(worker["busy"])
                self.assertIsNone(worker["proc"])
            self.assertIsNone(task.worker)

    def test_abort_during_startup_does_not_send_prompt(self):
        with tempfile.TemporaryDirectory() as td:
            sch = scheduler.Scheduler(sys.executable, td, 1, td, allow_no_isolation=True)
            self.addCleanup(sch.shutdown)
            entered, release = threading.Event(), threading.Event()
            fixture = ROOT / "tests/qa/fixture_pi.py"
            def delayed_command(task):
                entered.set()
                if not release.wait(5):
                    raise TimeoutError("startup barrier timed out")
                return [sys.executable, str(fixture), "--session-dir", task.session_dir]
            sch._pi_command = delayed_command
            sch._dispatcher.start()
            task = sch.create_task("startup", td, "do not run", enqueue=True)
            self.assertTrue(entered.wait(5))
            try:
                self.assertEqual(task.status, scheduler.STARTING)
                self.assertTrue(sch.abort(task.id))
            finally:
                release.set()
            deadline = time.monotonic() + 12
            while time.monotonic() < deadline and task.status not in (scheduler.ABORTED, scheduler.FAILED):
                time.sleep(.02)
            self.assertEqual(task.status, scheduler.ABORTED)
            self.assertEqual(task.end_reason, "aborted-before-prompt")
            self.assertFalse(task.prompt_sent)
            session = Path(task.session_dir) / "fixture.jsonl"
            if session.exists():
                self.assertNotIn('"type": "message"', session.read_text())

    def test_live_control_does_not_report_success_without_pipe(self):
        with tempfile.TemporaryDirectory() as td:
            sch = scheduler.Scheduler("/bin/true", td, 1, td)
            self.addCleanup(sch.shutdown)
            task = sch.create_task("no pipe", td, "work", enqueue=False)
            task.status = scheduler.RUNNING
            task.worker = 0
            task.prompt_sent = True
            self.assertFalse(sch.abort(task.id))
            self.assertFalse(sch.steer(task.id, "new direction"))
            self.assertFalse(sch.follow_up(task.id, "more work"))

    def test_terminal_task_rejects_late_rpc_status_update(self):
        with tempfile.TemporaryDirectory() as td:
            sch = scheduler.Scheduler("/bin/true", td, 1, td)
            self.addCleanup(sch.shutdown)
            task = sch.create_task("terminal", td, "work", enqueue=False)
            task.status = scheduler.DONE
            task.end_reason = "agent_settled"
            sch._handle_record(task, {"type": "response", "command": "prompt", "id": task.id + "-1",
                                      "success": True, "data": {"disposition": "started"}})
            self.assertEqual(task.status, scheduler.DONE)
            self.assertEqual(task.end_reason, "agent_settled")

    def test_prompt_pipe_failure_is_not_silently_accepted(self):
        import io
        with tempfile.TemporaryDirectory() as td:
            sch = scheduler.Scheduler("/bin/true", td, 1, td)
            self.addCleanup(sch.shutdown)
            task = sch.create_task("broken pipe", td, "work", enqueue=False)
            class Broken:
                stdin = io.BytesIO()
            Broken.stdin.close()
            with self.assertRaises(ValueError):
                sch._raw_send(Broken(), task, {"type": "prompt", "message": "work"})
            self.assertTrue(any("写 stdin 失败" in row.get("text", "") for row in task.log))

    def test_compact_failure_is_observable_without_state_change(self):
        with tempfile.TemporaryDirectory() as td:
            sch = scheduler.Scheduler("/bin/true", td, 1, td)
            self.addCleanup(sch.shutdown)
            task = sch.create_task("compact", td, "work", enqueue=False)
            task.status = scheduler.RUNNING
            task.worker = 0
            task.prompt_sent = True
            with mock.patch.object(scheduler.Scheduler, "_control_command", return_value=(False, "Nothing to compact (session too small)")):
                ok, error = sch.compact(task.id, "keep facts")
            self.assertFalse(ok)
            self.assertIn("session too small", error)
            self.assertEqual(task.status, scheduler.RUNNING)
            self.assertTrue(any("压缩" in item.get("text", "") and "未执行" in item.get("text", "") for item in task.log))

    def test_abort_after_aborted_settled_is_idempotent_before_finish(self):
        with tempfile.TemporaryDirectory() as td:
            sch = scheduler.Scheduler("/bin/true", td, 1, td)
            self.addCleanup(sch.shutdown)
            task = sch.create_task("aborted settling", td, "work", enqueue=False)
            task.status = scheduler.RUNNING
            task.settled = True
            task.abort_requested = True
            self.assertTrue(sch.abort(task.id))
            task.abort_requested = False
            self.assertFalse(sch.abort(task.id))

    def test_frontend_model_selector_contract(self):
        html = (ROOT / "runtime/static/index.html").read_text(encoding="utf-8")
        self.assertIn('mSel.onchange=function(){refreshSessionThinking(thSel.value);}', html)
        self.assertIn('pSel.onchange=function(){refreshSessionModels("", thSel.value);}', html)
        self.assertIn('if (levels.indexOf(wanted) < 0)', html)
        self.assertIn('if (r.task) upsertTask(r.task);', html)
        self.assertIn('if (result.ok) toast("已发送中止");', html)
        self.assertIn('中止未送达', html)

    def test_frontend_real_js_model_selection_and_level_fallback(self):
        script = r"""
const fs = require('fs'), vm = require('vm');
const html = fs.readFileSync(process.argv[1], 'utf8');
const source = html.slice(html.indexOf('function fillSelect('), html.indexOf('function buildFollowUpRow('));
class Node {
  constructor(tag) { this.tag=tag; this.children=[]; this.options=[]; this._value=''; }
  appendChild(child) { this.children.push(child); if(this.tag==='select') {this.options.push(child); if(this.options.length===1) this._value=child.value;} return child; }
  set textContent(value) { this._text=value; if(this.tag==='select') {this.options=[]; this.children=[]; this._value='';} }
  get textContent() {return this._text||'';}
  set value(value) { if(this.tag!=='select'||this.options.some(o=>o.value===value)) this._value=value; }
  get value(){return this._value;}
}
const sandbox={document:{createElement:tag=>new Node(tag)}, el:(tag)=>new Node(tag),
  webPiModels:{providers:[{id:'p',name:'P',models:[{id:'one',name:'One',thinkingLevels:['high','low']},
  {id:'two',name:'Two',thinkingLevels:['off']}]},{id:'q',name:'Q',models:[{id:'three',name:'Three',thinkingLevels:['low']}]}]},
  typeLabel:()=>'', postJSON(){}, toast(){}, apiFetch(){}, Array, Object};
vm.createContext(sandbox); vm.runInContext(source,sandbox);
const box=sandbox.buildTaskConsole('t',{piProvider:'p',piModel:'one',piThinking:'high'});
const selects=[]; (function walk(node){if(node.tag==='select')selects.push(node); node.children.forEach(walk)})(box);
const [provider,model,thinking]=selects;
if(model.value!=='one'||thinking.value!=='high') throw Error('saved model not initialized');
model.value='two'; model.onchange();
if(model.value!=='two'||thinking.value!=='off') throw Error('new model reset or wrong level fallback');
provider.value='q'; provider.onchange();
if(model.value!=='three'||thinking.value!=='low') throw Error('provider switch invalid');
console.log('OK');
"""
        result = subprocess.run(["node", "-e", script, str(ROOT / "runtime/static/index.html")],
                                capture_output=True, text=True, timeout=10)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(result.stdout.strip(), "OK")


if __name__ == "__main__":
    unittest.main()
