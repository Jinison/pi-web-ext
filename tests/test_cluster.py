#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Cluster foundation tests: registration, leases, fencing and replay events."""
from __future__ import annotations

import importlib.util
import json
import queue
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
spec = importlib.util.spec_from_file_location("cluster_scheduler", ROOT / "runtime" / "scheduler.py")
assert spec and spec.loader
scheduler = importlib.util.module_from_spec(spec)
sys.modules[spec.name] = scheduler
spec.loader.exec_module(scheduler)


class ClusterTests(unittest.TestCase):
    def setUp(self) -> None:
        with scheduler.STATE["lock"]:
            scheduler.STATE.update({"tasks": {}, "order": [], "queue": queue.Queue(), "workers": [], "clients": set()})

    def test_claim_renew_fenced_complete_and_replay(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            sch = scheduler.Scheduler("/bin/true", td, 1, td)
            self.addCleanup(sch.store.close)
            self.assertEqual(sch.register_worker("node-a", {"labels": ["linux"]})["status"], "online")
            policy = {"taskType": "code", "taskTypeExplicit": True, "taskContext": "",
                      "workMode": "daily", "authorization": scheduler.AUTH_READ_ONLY,
                      "verification": scheduler.VERIFY_PENDING, "evidence": "",
                      "authorizationNote": "", "effectivePrompt": "hello"}
            task = sch.create_task("cluster task", td, "hello", policy, enqueue=False)
            claim = sch.claim_remote_task("node-a", {"labels": ["linux"]})
            self.assertEqual(claim["task"]["id"], task.id)
            self.assertTrue(sch.renew_remote_task("node-a", claim)["ok"])
            stale = dict(claim, fencingToken="stale")
            self.assertFalse(sch.complete_remote_task("node-a", stale | {"status": "done"})["ok"])
            done = sch.complete_remote_task("node-a", claim | {"status": "done", "payload": {"ok": True}})
            self.assertTrue(done["ok"])
            events = sch.cluster_events_json()
            self.assertEqual([e["eventType"] for e in events], ["task.claimed", "task.heartbeat", "task.completed"])
            sch.shutdown()

    def test_expired_lease_requeues_task(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            sch = scheduler.Scheduler("/bin/true", td, 1, td)
            self.addCleanup(sch.store.close)
            sch.register_worker("node-a", {})
            policy = {"taskType": "code", "taskTypeExplicit": True, "taskContext": "",
                      "workMode": "daily", "authorization": scheduler.AUTH_READ_ONLY,
                      "verification": scheduler.VERIFY_PENDING, "effectivePrompt": "hello"}
            task = sch.create_task("cluster task", td, "hello", policy, enqueue=False)
            claim = sch.claim_remote_task("node-a")
            sch.store._write("UPDATE task_leases SET lease_until=? WHERE task_id=?", (0, task.id))
            self.assertEqual(sch.store.reap_expired_task_leases(), 1)
            self.assertEqual(sch.store.row(task.id)["status"], scheduler.QUEUED)
            self.assertEqual(sch.cluster_events_json()[-1]["eventType"], "task.lease_expired")
            sch.shutdown()

    def test_expired_attempt_is_monotonic_and_old_worker_is_fenced(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            sch = scheduler.Scheduler("/bin/true", td, 1, td)
            self.addCleanup(sch.store.close)
            self.addCleanup(sch.shutdown)
            sch.register_worker("node-a", {})
            sch.register_worker("node-b", {})
            task = sch.create_task("retry", td, "hello", enqueue=False)
            first = sch.claim_remote_task("node-a")
            sch.store._write("UPDATE task_leases SET lease_until=0 WHERE task_id=?", (task.id,))
            second = sch.claim_remote_task("node-b")
            self.assertEqual(second["attempt"], first["attempt"] + 1)
            self.assertNotEqual(first["fencingToken"], second["fencingToken"])
            stale = sch.complete_remote_task("node-a", first | {"status": "done"})
            self.assertEqual(stale.get("error"), "stale_lease")
            self.assertTrue(sch.complete_remote_task("node-b", second | {"status": "done"})["ok"])

    def test_remote_completion_refreshes_task_view(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            sch = scheduler.Scheduler("/bin/true", td, 1, td)
            self.addCleanup(sch.store.close)
            self.addCleanup(sch.shutdown)
            sch.register_worker("node-a", {})
            task = sch.create_task("visible result", td, "hello", enqueue=False)
            claim = sch.claim_remote_task("node-a")
            self.assertEqual(sch.task_json(scheduler.STATE["tasks"][task.id])["status"], scheduler.STARTING)
            self.assertTrue(sch.complete_remote_task("node-a", claim | {"status": "done"})["ok"])
            self.assertEqual(sch.task_json(scheduler.STATE["tasks"][task.id])["status"], scheduler.DONE)

    def test_complete_retry_is_idempotent_without_duplicate_event(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            sch = scheduler.Scheduler("/bin/true", td, 1, td)
            self.addCleanup(sch.store.close)
            self.addCleanup(sch.shutdown)
            sch.register_worker("node-a", {})
            sch.create_task("retry completion", td, "hello", enqueue=False)
            claim = sch.claim_remote_task("node-a")
            body = claim | {"status": "done", "payload": {"result": "saved"}}
            self.assertTrue(sch.complete_remote_task("node-a", body)["ok"])
            self.assertTrue(sch.complete_remote_task("node-a", body)["ok"])
            self.assertEqual(sum(e["eventType"] == "task.completed" for e in sch.cluster_events_json()), 1)
            self.assertFalse(sch.renew_remote_task("node-a", claim)["ok"])

    def test_independent_connections_compete_for_single_task(self) -> None:
        import threading
        with tempfile.TemporaryDirectory() as td:
            sch = scheduler.Scheduler("/bin/true", td, 1, td)
            self.addCleanup(sch.store.close)
            self.addCleanup(sch.shutdown)
            sch.register_worker("node-a", {})
            sch.register_worker("node-b", {})
            task = sch.create_task("single task", td, "hello", enqueue=False)
            other = scheduler.SessionStore(Path(td) / "state.db")
            barrier = threading.Barrier(2)
            results, errors = [], []

            def claim(store, name):
                try:
                    barrier.wait(timeout=3)
                    results.append(store.claim_remote_task(name))
                except Exception as exc:
                    errors.append(exc)

            threads = [threading.Thread(target=claim, args=(store, name)) for store, name in
                       ((sch.store, "node-a"), (other, "node-b"))]
            try:
                for thread in threads:
                    thread.start()
                for thread in threads:
                    thread.join(timeout=5)
                self.assertFalse(any(thread.is_alive() for thread in threads))
                self.assertEqual(errors, [])
                winners = [result for result in results if result]
                self.assertEqual(len(winners), 1)
                self.assertEqual(winners[0]["taskId"], task.id)
            finally:
                other.close()

    def test_separate_processes_claim_only_one_attempt(self) -> None:
        import subprocess
        with tempfile.TemporaryDirectory() as td:
            sch = scheduler.Scheduler("/bin/true", td, 1, td)
            self.addCleanup(sch.store.close)
            self.addCleanup(sch.shutdown)
            sch.register_worker("node-a", {})
            sch.register_worker("node-b", {})
            task = sch.create_task("process race", td, "hello", enqueue=False)
            code = """
import importlib.util, json, sys
from pathlib import Path
spec = importlib.util.spec_from_file_location("claim_process_scheduler", sys.argv[1])
module = importlib.util.module_from_spec(spec)
sys.modules[spec.name] = module
spec.loader.exec_module(module)
store = module.SessionStore(Path(sys.argv[2]))
print("READY", flush=True)
sys.stdin.readline()
try:
    print(json.dumps(store.claim_remote_task(sys.argv[3])), flush=True)
finally:
    store.close()
"""
            processes = [subprocess.Popen(
                [sys.executable, "-c", code, str(ROOT / "runtime" / "scheduler.py"),
                 str(Path(td) / "state.db"), name], stdin=subprocess.PIPE,
                stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
            ) for name in ("node-a", "node-b")]
            try:
                for process in processes:
                    self.assertEqual(process.stdout.readline().strip(), "READY")
                for process in processes:
                    process.stdin.write("\n")
                    process.stdin.flush()
                results = []
                for process in processes:
                    output, error = process.communicate(timeout=10)
                    self.assertEqual(process.returncode, 0, error)
                    results.append(json.loads(output))
                winners = [result for result in results if result]
                self.assertEqual(len(winners), 1)
                self.assertEqual(winners[0]["taskId"], task.id)
                self.assertEqual(winners[0]["attempt"], 1)
            finally:
                for process in processes:
                    if process.poll() is None:
                        process.kill()
                    process.communicate(timeout=3)

    def test_remote_restart_preserves_queue_and_live_lease(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            sch = scheduler.Scheduler("/bin/true", td, 0, td, mode=scheduler.MODE_REMOTE)
            sch.register_worker("node-a", {})
            leased = sch.create_task("leased", td, "hello", enqueue=False)
            claim = sch.claim_remote_task("node-a")
            queued = sch.create_task("waiting", td, "hello", enqueue=False)
            sch.store.close()
            with scheduler.STATE["lock"]:
                scheduler.STATE.update({"tasks": {}, "order": [], "queue": queue.Queue(),
                                        "workers": [], "clients": set()})
            restarted = scheduler.Scheduler("/bin/true", td, 0, td, mode=scheduler.MODE_REMOTE)
            self.addCleanup(restarted.shutdown)
            self.assertEqual(restarted.store.row(queued.id)["status"], scheduler.QUEUED)
            self.assertEqual(restarted.store.row(leased.id)["status"], scheduler.STARTING)
            self.assertTrue(restarted.renew_remote_task("node-a", claim)["ok"])
            self.assertTrue(restarted.complete_remote_task("node-a", claim | {"status": "done"})["ok"])

    def test_remote_restart_requeues_expired_lease(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            sch = scheduler.Scheduler("/bin/true", td, 0, td, mode=scheduler.MODE_REMOTE)
            sch.register_worker("node-a", {})
            task = sch.create_task("expired at restart", td, "hello", enqueue=False)
            first = sch.claim_remote_task("node-a")
            sch.store._write("UPDATE task_leases SET lease_until=0 WHERE task_id=?", (task.id,))
            sch.store.close()
            with scheduler.STATE["lock"]:
                scheduler.STATE.update({"tasks": {}, "order": [], "queue": queue.Queue(),
                                        "workers": [], "clients": set()})
            restarted = scheduler.Scheduler("/bin/true", td, 0, td, mode=scheduler.MODE_REMOTE)
            self.addCleanup(restarted.shutdown)
            self.assertEqual(restarted.store.row(task.id)["status"], scheduler.QUEUED)
            second = restarted.claim_remote_task("node-a")
            self.assertEqual(second["attempt"], first["attempt"] + 1)
            self.assertFalse(restarted.complete_remote_task("node-a", first | {"status": "done"})["ok"])

    def test_worker_client_shapes_control_requests(self) -> None:
        spec = importlib.util.spec_from_file_location("cluster_worker", ROOT / "runtime" / "cluster_worker.py")
        assert spec and spec.loader
        module = importlib.util.module_from_spec(spec)
        sys.modules[spec.name] = module
        spec.loader.exec_module(module)
        client = module.ClusterWorkerClient("http://control", "node-a", token="x")
        calls = []
        client._request = lambda path, payload=None: calls.append((path, payload)) or {"ok": True, "claim": None}
        client.register(); client.heartbeat(); client.claim()
        self.assertEqual([p for p, _ in calls], ["/api/cluster/workers/register", "/api/cluster/workers/heartbeat", "/api/cluster/tasks/claim"])


if __name__ == "__main__":
    unittest.main()
