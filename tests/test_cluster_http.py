#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Cluster HTTP endpoint and concurrency tests (over real ThreadingHTTPServer)."""
from __future__ import annotations

import importlib.util
import json
import queue
import subprocess
import sys
import time
import tempfile
import threading
import unittest
import urllib.error
import urllib.request
from http.server import ThreadingHTTPServer
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
spec = importlib.util.spec_from_file_location("cluster_http_scheduler", ROOT / "runtime" / "scheduler.py")
assert spec and spec.loader
scheduler = importlib.util.module_from_spec(spec)
sys.modules[spec.name] = scheduler
spec.loader.exec_module(scheduler)

TOKEN = "cluster-test-token"
POLICY = {"taskType": "code", "taskTypeExplicit": True, "taskContext": "",
          "workMode": "daily", "authorization": scheduler.AUTH_READ_ONLY,
          "verification": scheduler.VERIFY_PENDING, "evidence": "",
          "authorizationNote": "", "effectivePrompt": "hello"}


class ClusterHttpTests(unittest.TestCase):
    def setUp(self) -> None:
        with scheduler.STATE["lock"]:
            scheduler.STATE.update({"tasks": {}, "order": [], "queue": queue.Queue(),
                                    "workers": [], "clients": set(), "mode": scheduler.MODE_LOCAL,
                                    "host": "127.0.0.1", "canonical_host": ""})

    def serve(self, td: str) -> tuple[scheduler.Scheduler, str, ThreadingHTTPServer, threading.Thread]:
        sch = scheduler.Scheduler("/bin/true", td, 1, td, token=TOKEN)
        self.addCleanup(sch.store.close)
        scheduler.STATE["scheduler"] = sch
        server = ThreadingHTTPServer(("127.0.0.1", 0), scheduler.HttpHandler)
        server.daemon_threads = True
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        base = f"http://127.0.0.1:{server.server_port}"
        return sch, base, server, thread

    def post(self, base: str, path: str, body: dict, *, token: str = TOKEN) -> tuple[int, dict]:
        req = urllib.request.Request(base + path, data=json.dumps(body).encode("utf-8"),
                                     headers={"Content-Type": "application/json",
                                              "Authorization": f"Bearer {token}"}, method="POST")
        try:
            with urllib.request.urlopen(req, timeout=3) as resp:
                return resp.status, json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as exc:
            return exc.code, json.loads(exc.read().decode("utf-8"))

    def get(self, base: str, path: str, *, token: str = TOKEN) -> tuple[int, dict]:
        req = urllib.request.Request(base + path, headers={"Authorization": f"Bearer {token}"})
        try:
            with urllib.request.urlopen(req, timeout=3) as resp:
                return resp.status, json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as exc:
            return exc.code, json.loads(exc.read().decode("utf-8"))

    def test_cluster_http_lifecycle(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            sch, base, server, thread = self.serve(td)
            try:
                self.assertEqual(self.get(base, "/api/healthz")[1]["mode"], scheduler.MODE_LOCAL)
                code, payload = self.post(base, "/api/cluster/workers/register", {"workerId": "node-a", "capabilities": {"pi": True}})
                self.assertEqual(code, 200)
                self.assertEqual(payload["heartbeatInterval"], scheduler.CLUSTER_HEARTBEAT_S)
                code, payload = self.post(base, "/api/cluster/tasks/claim", {"workerId": "node-a"})
                self.assertEqual(code, 200)
                self.assertIsNone(payload["claim"])
                sch.create_task("cluster http", td, "hello", POLICY, enqueue=False)
                code, payload = self.post(base, "/api/cluster/tasks/claim", {"workerId": "node-a"})
                claim = payload["claim"]
                self.assertIsNotNone(claim)
                self.assertEqual(claim["attempt"], 1)
                code, payload = self.post(base, "/api/cluster/tasks/renew", {"workerId": "node-a", **claim})
                self.assertEqual(code, 200)
                code, payload = self.post(base, "/api/cluster/tasks/complete", {"workerId": "node-a", **claim, "status": "done", "payload": {"result": "ok"}})
                self.assertEqual(code, 200)
                code, payload = self.get(base, "/api/cluster/events?after=0")
                self.assertEqual(code, 200)
                self.assertEqual([e["eventType"] for e in payload["events"]],
                                 ["task.claimed", "task.heartbeat", "task.completed"])
                code, payload = self.post(base, "/api/cluster/workers/heartbeat", {"workerId": "node-a"})
                self.assertEqual(code, 200)
            finally:
                sch.shutdown()
                server.shutdown()
                server.server_close()
                thread.join(timeout=2)

    def test_cluster_http_validates_worker_id_and_rejects_unknown(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            sch, base, server, thread = self.serve(td)
            try:
                code, payload = self.post(base, "/api/cluster/workers/register", {"workerId": "bad id!"})
                self.assertEqual(code, 400)
                code, payload = self.post(base, "/api/cluster/workers/heartbeat", {"workerId": "ghost"})
                self.assertEqual(code, 409)
                self.assertEqual(payload.get("error"), "worker_not_registered")
                code, payload = self.post(base, "/api/cluster/tasks/claim", {"workerId": "ghost"})
                self.assertEqual(code, 200)
                self.assertIsNone(payload.get("claim"))
            finally:
                sch.shutdown()
                server.shutdown()
                server.server_close()
                thread.join(timeout=2)

    def test_cluster_http_requires_bearer_token(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            sch, base, server, thread = self.serve(td)
            try:
                code, _ = self.post(base, "/api/cluster/tasks/claim", {"workerId": "node-a"}, token="wrong")
                self.assertEqual(code, 401)
                code, _ = self.get(base, "/api/cluster/events?after=0", token="wrong")
                self.assertEqual(code, 401)
            finally:
                sch.shutdown()
                server.shutdown()
                server.server_close()
                thread.join(timeout=2)

    def test_concurrent_claims_are_serialized_by_fencing(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            sch = scheduler.Scheduler("/bin/true", td, 1, td)
            sch.register_worker("node-a", {})
            sch.register_worker("node-b", {})
            policy = dict(POLICY, effectivePrompt="parallel")
            for index in range(6):
                sch.create_task(f"task-{index}", td, "work", policy, enqueue=False)
            results: list[tuple[str, str]] = []
            errors: list[BaseException] = []

            def worker(name: str) -> None:
                try:
                    for _ in range(6):
                        claim = sch.claim_remote_task(name)
                        if claim:
                            results.append((name, claim["taskId"]))
                except BaseException as exc:
                    errors.append(exc)

            threads = [threading.Thread(target=worker, args=(name,)) for name in ("node-a", "node-b")]
            for t in threads:
                t.start()
            for t in threads:
                t.join(timeout=5)
            self.assertEqual(errors, [])
            self.assertEqual(len(results), 6)
            self.assertEqual(len({tid for _, tid in results}), 6)
            claims = sch.store._all("SELECT * FROM task_leases")
            self.assertEqual(len(claims), 6)
            self.assertEqual(len({c["fencing_token"] for c in claims}), 6)
            sch.shutdown()

    def test_cluster_oversized_request_is_rejected_once_without_traceback(self) -> None:
        import io
        from unittest import mock
        with tempfile.TemporaryDirectory() as td:
            sch, base, server, thread = self.serve(td)
            try:
                import http.client
                from urllib.parse import urlparse
                endpoint = urlparse(base)
                with mock.patch.object(scheduler.sys, "stderr", new_callable=io.StringIO) as errors:
                    connection = http.client.HTTPConnection(endpoint.hostname, endpoint.port, timeout=3)
                    try:
                        connection.putrequest("POST", "/api/cluster/tasks/claim")
                        connection.putheader("Authorization", "Bearer " + TOKEN)
                        connection.putheader("Content-Length", str(scheduler.HTTP_BODY_MAX_BYTES + 1))
                        connection.endheaders()
                        response = connection.getresponse()
                        result = json.loads(response.read().decode("utf-8"))
                        self.assertEqual(response.status, 413)
                        self.assertEqual(result.get("error"), "payload_too_large")
                    finally:
                        connection.close()
                    self.assertEqual(self.get(base, "/api/readyz")[0], 200)
                    self.assertNotIn("Traceback", errors.getvalue())
                    self.assertNotIn("AttributeError", errors.getvalue())
            finally:
                server.shutdown(); server.server_close(); thread.join(timeout=2)
                sch.shutdown()

    def test_all_cluster_routes_reject_array_body(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            sch, base, server, thread = self.serve(td)
            try:
                for path in ("workers/register", "workers/heartbeat", "tasks/claim", "tasks/renew", "tasks/complete"):
                    with self.subTest(path=path):
                        code, _ = self.post(base, "/api/cluster/" + path, ["not", "an object"])
                        self.assertEqual(code, 400)
            finally:
                server.shutdown(); server.server_close(); thread.join(timeout=2)
                sch.shutdown()

    def test_sse_replays_beyond_page_limit_and_streams_live_cluster_events(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            sch, base, server, thread = self.serve(td)
            try:
                for index in range(505):
                    sch.store.append_cluster_event("test.event", payload={"index": index})
                req = urllib.request.Request(base + "/api/events", headers={
                    "Authorization": "Bearer " + TOKEN, "Last-Event-ID": "2"})
                with urllib.request.urlopen(req, timeout=5) as stream:
                    def read_frame():
                        data = {}
                        while True:
                            line = stream.readline().decode("utf-8").rstrip("\r\n")
                            if not line:
                                return data
                            if ":" in line:
                                key, value = line.split(":", 1)
                                data[key] = value.lstrip()
                    snapshot = read_frame()
                    self.assertEqual(snapshot.get("event"), "snapshot")
                    self.assertIsInstance(json.loads(snapshot["data"])["tasks"], list)
                    last = 2
                    for expected in range(3, 506):
                        frame = read_frame()
                        self.assertEqual(frame.get("event"), "cluster_event")
                        last = int(frame["id"])
                        self.assertEqual(last, expected)
                    live = sch.store.append_cluster_event("test.live", payload={"saved": True})
                    sch._emit({"type": "test_wakeup"})
                    for _ in range(4):
                        frame = read_frame()
                        if frame.get("event") == "cluster_event":
                            self.assertEqual(int(frame["id"]), live["seq"])
                            self.assertEqual(json.loads(frame["data"])["eventType"], "test.live")
                            break
                    else:
                        self.fail("live durable cluster event was not streamed")
            finally:
                # Wake the SSE handler after closing the reader so it does not hold server shutdown.
                server.daemon_threads = True
                sch._emit({"type": "test_wakeup"})
                server.shutdown(); server.server_close(); thread.join(timeout=2)
                sch.shutdown()

    def test_frontend_reconnect_sends_last_event_id(self) -> None:
        code = r"""
const fs = require("fs"), vm = require("vm");
const html = fs.readFileSync(process.argv[1], "utf8");
const start = html.indexOf("function connectSSE()");
const end = html.indexOf("/* ---------- 数据合并", start);
const source = html.slice(start, end);
const calls = [], timers = [];
let reads = 0;
const frame = new TextEncoder().encode('id: 17\\nevent: cluster_event\\ndata: {"seq":17}\\n\\n'.replace(/\\n/g, "\n"));
const sandbox = {
  AbortController, TextDecoder, Math, Error, es: null,
  setConnState() {}, dispatchSSEFrame() {},
  setTimeout(fn) { timers.push(fn); },
  apiFetch(path, options) {
    calls.push({path, headers:options.headers});
    if (calls.length > 1) return new Promise(() => {});
    return Promise.resolve({ok:true, body:{getReader() {return {read() {
      return Promise.resolve(reads++ === 0 ? {done:false, value:frame} : {done:true});
    }}}}});
  }
};
vm.runInNewContext(source, sandbox);
vm.runInNewContext("connectSSE()", sandbox);
setImmediate(() => {
  if (!timers.length) throw new Error("reconnect was not scheduled");
  timers.shift()();
  if (calls.length !== 2 || calls[1].headers["Last-Event-ID"] !== "17") {
    throw new Error(JSON.stringify(calls));
  }
  console.log("OK");
});
"""
        result = subprocess.run(["node", "-e", code, str(ROOT / "runtime" / "static" / "index.html")],
                                capture_output=True, text=True, timeout=10)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(result.stdout.strip(), "OK")

    def test_remote_cli_starts_without_pi_or_local_workers(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            process = subprocess.Popen(
                [sys.executable, "-u", str(ROOT / "runtime" / "scheduler.py"), "--mode", "remote",
                 "--port", "0", "--token", TOKEN, "--state-dir", td],
                stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
            )
            try:
                startup = []
                for line in process.stdout:
                    startup.append(line)
                    if "Ctrl+C" in line:
                        break
                self.assertTrue(any("调度器已启动" in line for line in startup))
                self.assertTrue(any("remote" in line for line in startup))
                self.assertTrue(any("并行 agent   : 0 workers" in line for line in startup))
                process.terminate()
                _, errors = process.communicate(timeout=8)
                self.assertEqual(process.returncode, 0, errors)
                self.assertNotIn("Traceback", errors)
            finally:
                if process.poll() is None:
                    process.kill()
                process.communicate(timeout=3)

    def test_worker_cli_does_not_silently_pretend_to_execute(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            command = [sys.executable, str(ROOT / "runtime" / "scheduler.py"), "--mode", "worker",
                       "--worker-id", "test-node", "--control-url", "http://127.0.0.1:1",
                       "--pi", "/bin/true", "--state-dir", td, "--port", "0"]
            try:
                result = subprocess.run(command, capture_output=True, text=True, timeout=4)
            except subprocess.TimeoutExpired:
                self.fail("worker CLI started an idle HTTP server without registering or executing Pi")
            self.assertNotEqual(result.returncode, 0)
            self.assertIn("not_implemented", result.stderr)

    def test_worker_lease_renewal_loop_completes_long_task(self) -> None:
        spec = importlib.util.spec_from_file_location("cluster_worker", ROOT / "runtime" / "cluster_worker.py")
        assert spec and spec.loader
        module = importlib.util.module_from_spec(spec)
        sys.modules.setdefault(spec.name, module)
        spec.loader.exec_module(module)
        with tempfile.TemporaryDirectory() as td:
            sch = scheduler.Scheduler("/bin/true", td, 1, td, token=TOKEN)
            scheduler.STATE["scheduler"] = sch
            server = ThreadingHTTPServer(("127.0.0.1", 0), scheduler.HttpHandler)
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()
            base = f"http://127.0.0.1:{server.server_port}"
            client = module.ClusterWorkerClient(base, "node-a", token=TOKEN, timeout=3)
            try:
                policy = dict(POLICY, effectivePrompt="long running")
                task = sch.create_task("long task", td, "work", policy, enqueue=False)
                client.register()
                client.heartbeat_interval = 0.25
                executed: list[str] = []

                def execute(task: dict) -> tuple[str, dict, str]:
                    executed.append(task["id"])
                    time.sleep(1.2)
                    return "done", {"echo": task["id"]}, ""

                ran = client.run_once(execute)
                self.assertTrue(ran)
                self.assertEqual(executed, [task.id])
                events = sch.cluster_events_json()
                self.assertEqual(events[0]["eventType"], "task.claimed")
                self.assertEqual(events[-1]["eventType"], "task.completed")
                renewals = [e for e in events if e["eventType"] == "task.heartbeat"]
                self.assertGreaterEqual(len(renewals), 1)
                self.assertEqual(sch.store.row(task.id)["status"], scheduler.DONE)
            finally:
                sch.shutdown()
                server.shutdown()
                server.server_close()
                thread.join(timeout=2)


if __name__ == "__main__":
    unittest.main()
