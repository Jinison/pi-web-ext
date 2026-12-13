#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Remote worker protocol client for pi-web-ext.

This module intentionally owns transport and lease mechanics only. Pi execution
is injected by the caller so a future worker can use a local Pi process, a
container, or a microVM without changing the control-plane contract.
"""
from __future__ import annotations

import json
import threading
import time
import urllib.error
import urllib.request
from dataclasses import dataclass
from typing import Any, Callable, Optional


@dataclass
class ClusterWorkerClient:
    control_url: str
    worker_id: str
    token: str = ""
    capabilities: Optional[dict[str, Any]] = None
    timeout: float = 30.0
    heartbeat_interval: float = 10.0

    def _request(self, path: str, payload: Optional[dict[str, Any]] = None) -> dict[str, Any]:
        data = None if payload is None else json.dumps(payload, ensure_ascii=False).encode("utf-8")
        req = urllib.request.Request(self.control_url.rstrip("/") + path, data=data, method="POST")
        req.add_header("Content-Type", "application/json")
        if self.token:
            req.add_header("Authorization", "Bearer " + self.token)
        try:
            with urllib.request.urlopen(req, timeout=self.timeout) as response:
                body = json.loads(response.read().decode("utf-8"))
        except (urllib.error.URLError, TimeoutError, json.JSONDecodeError) as exc:
            raise RuntimeError(f"cluster control request failed: {exc}") from exc
        if not isinstance(body, dict):
            raise RuntimeError("cluster control returned non-object")
        return body

    def register(self) -> dict[str, Any]:
        result = self._request("/api/cluster/workers/register", {
            "workerId": self.worker_id,
            "capabilities": self.capabilities or {},
        })
        if result.get("heartbeatInterval"):
            self.heartbeat_interval = max(1.0, float(result["heartbeatInterval"]))
        return result

    def heartbeat(self) -> dict[str, Any]:
        return self._request("/api/cluster/workers/heartbeat", {"workerId": self.worker_id})

    def claim(self) -> Optional[dict[str, Any]]:
        result = self._request("/api/cluster/tasks/claim", {
            "workerId": self.worker_id,
            "capabilities": self.capabilities or {},
        })
        return result.get("claim")

    def renew(self, claim: dict[str, Any]) -> dict[str, Any]:
        return self._request("/api/cluster/tasks/renew", {
            "workerId": self.worker_id,
            "taskId": claim["taskId"],
            "attempt": claim["attempt"],
            "fencingToken": claim["fencingToken"],
        })

    def complete(self, claim: dict[str, Any], status: str,
                 payload: Optional[dict[str, Any]] = None, error: str = "") -> dict[str, Any]:
        return self._request("/api/cluster/tasks/complete", {
            "workerId": self.worker_id,
            "taskId": claim["taskId"],
            "attempt": claim["attempt"],
            "fencingToken": claim["fencingToken"],
            "status": status,
            "payload": payload or {},
            "error": error,
        })

    def run_once(self, execute: Callable[[dict[str, Any]], tuple[str, dict[str, Any], str]]) -> bool:
        """Pull once, execute with lease renewal, and fenced-complete."""
        claim = self.claim()
        if not claim:
            return False
        stop_renew = threading.Event()
        renewal_error: list[BaseException] = []

        def renew_loop() -> None:
            while not stop_renew.wait(max(0.25, self.heartbeat_interval)):
                try:
                    result = self.renew(claim)
                    if not result.get("ok"):
                        renewal_error.append(RuntimeError(result.get("error", "lease renewal rejected")))
                        return
                except BaseException as exc:
                    renewal_error.append(exc)
                    return

        thread = threading.Thread(target=renew_loop, daemon=True, name=f"lease-{self.worker_id}")
        thread.start()
        try:
            status, payload, error = execute(claim["task"])
        except BaseException as exc:
            status, payload, error = "failed", {}, str(exc)
        finally:
            stop_renew.set()
            thread.join(timeout=1.0)
        if renewal_error:
            raise renewal_error[0]
        result = self.complete(claim, status, payload, error)
        if not result.get("ok"):
            raise RuntimeError(result.get("error", "remote completion rejected"))
        return True

    def serve_forever(self, execute: Callable[[dict[str, Any]], tuple[str, dict[str, Any], str]],
                      stop: Callable[[], bool], idle_s: float = 1.0) -> None:
        self.register()
        last_heartbeat = 0.0
        while not stop():
            now = time.time()
            if now - last_heartbeat >= self.heartbeat_interval:
                self.heartbeat()
                last_heartbeat = now
            if not self.run_once(execute):
                time.sleep(max(0.05, idle_s))
