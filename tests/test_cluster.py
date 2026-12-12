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
