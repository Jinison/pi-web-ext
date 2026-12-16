#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""历史会话续接 RED 测试：父任务终态只读，子任务 carry session 上下文继续。"""
from __future__ import annotations

import contextlib
import hashlib
import importlib.util
import io
import json
import multiprocessing
import os
import queue
import sqlite3
import stat
import subprocess
import sys
import tempfile
import threading
import time
import unittest
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from http.server import ThreadingHTTPServer
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SCHEDULER_PATH = ROOT / "runtime" / "scheduler.py"
_spec = importlib.util.spec_from_file_location("resume_scheduler", SCHEDULER_PATH)
assert _spec and _spec.loader
scheduler = importlib.util.module_from_spec(_spec)
sys.modules[_spec.name] = scheduler
_spec.loader.exec_module(scheduler)

SOURCE_ID = "20261208_120000_abcdef"


def write_session(path: Path, session_id: str = "sess-1", ok: bool = True) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    header = {"type": "session", "version": 3, "id": session_id,
              "timestamp": "2026-12-08T12:00:00Z", "cwd": str(path.parent)}
    entry = {"type": "message", "id": "e1", "parentId": None,
             "timestamp": "2026-12-08T12:00:01Z",
             "message": {"role": "user", "content": "历史任务"}}
    lines = [json.dumps(header, ensure_ascii=False), json.dumps(entry, ensure_ascii=False)]
    if not ok:
        lines.append("{broken json")
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")


def _claim_in_process(db_path: str, barrier: multiprocessing.Barrier,
                      queue: multiprocessing.Queue, claim_key: str) -> None:
    """子进程入口：独立 SQLite 连接，屏障后同时抢占同一个 claim。"""
    store = None
    try:
        store = scheduler.SessionStore(Path(db_path))
        barrier.wait(timeout=15)
        # 两进程使用同一 child id：一个写 claim，另一个复用并绑定同一 owner。
        claimed = store.claim_resume(claim_key, "child-from-process",
                                     "p1", "parent", "message", "digest",
                                     timeout=scheduler.RESUME_CLAIM_TIMEOUT_S)
        queue.put(("ok", claimed))
    except Exception as exc:  # 子进程异常必须带回主线程，避免静默失败
        queue.put(("error", repr(exc)))
    finally:
        if store is not None:
            store.conn.close()


class HistoryResumeTests(unittest.TestCase):
    def setUp(self) -> None:
        with scheduler.STATE["lock"]:
            scheduler.STATE.update({
                "tasks": {},
                "order": [],
                "queue": queue.Queue(),
                "workers": [{"busy": False, "task_id": None, "proc": None,
                             "runs": 0, "busy_seconds": 0.0, "busy_since": None}],
                "clients": set(),
                "token": "",
                "canonical_host": "",
                "scheduler": None,
            })

    def make_scheduler(self, td: str, token: str = "") -> scheduler.Scheduler:
        sch = scheduler.Scheduler("/bin/cp", td, 1, td, token=token)
        self.addCleanup(sch.store.close)
        return sch

    def make_source(self, sch: scheduler.Scheduler, td: str, *,
                    session_file: str | None = None,
                    session_id: str = "sess-1",
                    status: str = scheduler.DONE) -> tuple[scheduler.Task, Path]:
        root = Path(td)
        sid = SOURCE_ID
        session_dir = root / "sessions" / sid
        path = Path(session_file) if session_file else session_dir / "resume.jsonl"
        if session_file is None:
            write_session(path, session_id=session_id)
        sid_task = scheduler.Task(
            id=sid, name="历史任务", cwd=td, prompt="原始任务",
            status=status, session_dir=str(session_dir),
            session_file=str(path), session_id=session_id,
            historical=True, end_reason="agent_settled" if status == scheduler.DONE else "",
        )
        with scheduler.STATE["lock"]:
            scheduler.STATE["tasks"][sid] = sid_task
            scheduler.STATE["order"].append(sid)
        if sch.store is not None:
            sch.store.insert(sid_task)
        return sid_task, path

    def test_token_is_wired_into_auth_state(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            sch = self.make_scheduler(td, token="secret-token")
            self.assertEqual(scheduler.STATE["token"], "secret-token")
            self.assertEqual(sch.token, "secret-token")

    def test_resume_creates_continuation_child_and_keeps_source_terminal(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            sch = self.make_scheduler(td)
            source, path = self.make_source(sch, td)
            child = sch.resume_task(source.id, "继续做第二步")
            self.assertNotEqual(child.id, source.id)
            self.assertEqual(child.parent_task_id, source.id)
            self.assertEqual(child.resume_of, source.id)
            self.assertTrue(child.session_file.startswith(str(Path(child.session_dir).resolve())))
            self.assertNotEqual(child.session_file, str(path.resolve()))
            self.assertEqual(child.session_id, "sess-1")
            self.assertEqual(child.cwd, source.cwd)
            self.assertEqual(child.prompt, "继续做第二步")
            self.assertEqual(child.status, scheduler.QUEUED)
            self.assertEqual(source.status, scheduler.DONE)
            self.assertEqual(source.end_reason, "agent_settled")
            self.assertEqual(scheduler.STATE["queue"].get_nowait(), child.id)
            self.assertTrue(scheduler.STATE["queue"].empty())

    def test_resume_task_json_and_sqlite_persist_metadata(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            sch = self.make_scheduler(td)
            source, path = self.make_source(sch, td)
            child = sch.resume_task(source.id, "继续做第二步")
            view = sch.task_json(child)
            self.assertEqual(view["parentTaskId"], source.id)
            self.assertEqual(view["resumeOf"], source.id)
            self.assertEqual(view["sessionFile"], child.session_file)
            self.assertEqual(view["sessionId"], "sess-1")
            self.assertEqual(len(view["resumeSessionSha256"]), 64)
            self.assertIsNotNone(sch.store)
            row = sch.store.row(child.id)
            self.assertIsNotNone(row)
            self.assertEqual(row["parent_task_id"], source.id)
            self.assertEqual(row["session_file"], child.session_file)
            self.assertEqual(row["session_id"], "sess-1")

    def test_resume_metadata_survives_restart(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            sch = self.make_scheduler(td, token="secret-token")
            source, _ = self.make_source(sch, td)
            child = sch.resume_task(source.id, "重启后校验")
            sch.store.conn.close()
            reloaded = self.make_scheduler(td, token="secret-token")
            restored = scheduler.STATE["tasks"].get(child.id)
            restored_source = scheduler.STATE["tasks"].get(source.id)
            self.assertIsNotNone(restored)
            self.assertEqual(restored.parent_task_id, source.id)
            self.assertEqual(restored.resume_of, source.id)
            self.assertTrue(restored.session_file)
            self.assertEqual(restored.session_id, "sess-1")
            self.assertEqual(restored.resume_session_sha256, child.resume_session_sha256)
            self.assertEqual(restored_source.status, scheduler.DONE)
            resumed_again = reloaded.resume_task(source.id, "重启后继续")
            self.assertNotEqual(resumed_again.id, source.id)

    def test_pi_command_uses_validated_session_for_continuation(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            sch = self.make_scheduler(td)
            source, path = self.make_source(sch, td)
            child = sch.resume_task(source.id, "继续")
            cmd = sch._pi_command(child)
            self.assertIn("--session", cmd)
            self.assertEqual(cmd[cmd.index("--session") + 1], child.session_file)
            self.assertIn("--mode", cmd)
            self.assertEqual(cmd[cmd.index("--mode") + 1], "rpc")

    def test_resume_enqueues_only_after_session_metadata_is_complete(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            sch = self.make_scheduler(td)
            source, path = self.make_source(sch, td)
            seen = {}
            original = sch._enqueue_task

            def inspect(task, **kwargs):
                seen.update({
                    "parent": task.parent_task_id,
                    "session": task.session_file,
                    "session_id": task.session_id,
                    "digest": task.resume_session_sha256,
                    "command": sch._pi_command(task),
                })
                original(task, **kwargs)

            sch._enqueue_task = inspect
            child = sch.resume_task(source.id, "竞态检查")
            self.assertEqual(child.id, scheduler.STATE["queue"].get_nowait())
            self.assertEqual(seen["parent"], source.id)
            self.assertEqual(seen["session"], child.session_file)
            self.assertEqual(seen["session_id"], "sess-1")
            self.assertEqual(len(seen["digest"]), 64)
            self.assertIn("--session", seen["command"])

    def test_outbox_stays_pending_when_queue_publish_fails(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            sch = self.make_scheduler(td)
            source, _ = self.make_source(sch, td)
            child = sch.create_task(
                "续接", td, "继续", scheduler.normalize_task_policy({"prompt": "继续"}),
                enqueue=False)
            child.parent_task_id = source.id
            sch._persist(child)
            claim_key = "queue-publish-fails"
            sch.store.claim_resume(
                claim_key, child.id, "p1", source.id, "继续", "digest")

            class FailingQueue:
                def put(self, _task_id):
                    raise RuntimeError("queue unavailable")

            original_queue = scheduler.STATE["queue"]
            scheduler.STATE["queue"] = FailingQueue()
            try:
                with self.assertRaisesRegex(RuntimeError, "queue unavailable"):
                    sch._enqueue_task(child, claim_key=claim_key)
            finally:
                scheduler.STATE["queue"] = original_queue
            row = sch.store.conn.execute(
                "SELECT enqueued_at FROM resume_claims WHERE claim_key=?", (claim_key,)
            ).fetchone()
            self.assertIsNone(row[0])

    def test_outbox_mark_failure_leaves_recoverable_pending_child(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            sch = self.make_scheduler(td)
            source, _ = self.make_source(sch, td)
            child = sch.create_task(
                "续接", td, "继续", scheduler.normalize_task_policy({"prompt": "继续"}),
                enqueue=False)
            child.parent_task_id = source.id
            sch._persist(child)
            claim_key = "outbox-mark-fails"
            sch.store.claim_resume(
                claim_key, child.id, "p1", source.id, "继续", "digest")
            original_mark = sch.store.mark_resume_enqueued

            def fail_mark(_claim_key, _child_task_id):
                raise RuntimeError("outbox unavailable")

            sch.store.mark_resume_enqueued = fail_mark
            try:
                sch._enqueue_task(child, claim_key=claim_key)
            finally:
                sch.store.mark_resume_enqueued = original_mark
            self.assertEqual(scheduler.STATE["queue"].get_nowait(), child.id)
            pending = sch.store.pending_resume_children()
            self.assertEqual(
                [(str(row["child_task_id"]), str(row["claim_key"])) for row in pending],
                [(child.id, claim_key)],
            )

    def test_frontend_propagates_auth_and_guards_late_responses(self) -> None:
        html = (Path(__file__).resolve().parents[1] / "runtime" / "static" / "index.html").read_text(encoding="utf-8")
        checks = {
            "token_from_query": 'new URLSearchParams(window.location.search).get("token")' in html,
            "fetch_auth_header": 'if (token) h.Authorization = "Bearer " + token' in html,
            "global_fetch_wrapper": "var fetch = function (path, options)" in html and "return nativeFetch(path, request);" in html,
            "sse_bearer_fetch": 'apiFetch("/api/events"' in html,
            "no_query_token_url": "apiURL(" not in html and "new EventSource" not in html,
            "deep_link_guard": 'current.name === "session" && current.id === id && expandedId !== id' in html,
            "resume_guard": "stillOnSource" in html and "if (!stillOnSource) return;" in html,
            "resume_error_body": "data.reason || data.error" in html and "err.code = data.code" in html,
            "resume_unavailable_message": 'r.code === "resume_unavailable"' in html and "此会话没有可恢复上下文" in html,
            "post_json_raises_code": "err.code = data.code" in html and "throw err;" in html,
            "post_json_preserves_code": ".catch(function (e) { fail(e); })" in html,
            "detail_model_change_preserves_selection": "mSel.onchange=function(){refreshSessionThinking(thSel.value);}" in html,
            "detail_provider_change_rebuilds_models": "pSel.onchange=function(){refreshSessionModels(\"\", thSel.value);}" in html,
            "detail_thinking_level_fallback_is_valid": "if (levels.indexOf(wanted) < 0) wanted = t.piThinking || \"high\";" in html,
            "resume_unavailable_toast": 'x && x.code === "resume_unavailable"' in html and "此会话没有可恢复上下文，无法续接" in html,
            "bridge_evidence_collapsed": "events.slice(-30).forEach" in html and 'var details = document.createElement("details")' in html and "body.appendChild(details)" in html,
        }
        self.assertEqual([name for name, ok in checks.items() if not ok], [])

    def test_frontend_auth_runtime_behavior(self) -> None:
        script = Path(__file__).resolve().parents[1] / "runtime" / "static" / "index.html"
        proc = subprocess.run(
            ["node", "-e", """
const fs=require('fs'),vm=require('vm');
const html=fs.readFileSync(process.argv[1],'utf8');
const code=html.slice(html.indexOf('<script>')+8,html.indexOf('</script>'));
const requests=[];const storage={};const native=(u,o)=>{requests.push({url:String(u),opts:o||{}});return new Promise(()=>{});};
const sandbox={console,setTimeout,clearTimeout,setInterval,clearInterval,URL,URLSearchParams,Date,Math,JSON,Object,Array,String,Number,Boolean,RegExp,Error,AbortController,TextEncoder,TextDecoder,fetch:native,localStorage:{getItem:k=>storage[k]||null,setItem:(k,v)=>{storage[k]=String(v);},removeItem:k=>{delete storage[k];}},location:Object.assign(new URL('http://127.0.0.1:8199/?token=secret-token#/sessions'),{href:'http://127.0.0.1:8199/?token=secret-token#/sessions',search:'?token=secret-token',hash:'#/sessions'}),history:{replaceState:(_a,_b,p)=>{sandbox.location.href='http://127.0.0.1:8199'+p;}},document:{documentElement:{setAttribute(){},removeAttribute(){}},addEventListener(){},removeEventListener(){},getElementById:()=>({style:{},dataset:{},classList:{add(){},remove(){},toggle(){},contains(){return false;}},setAttribute(){},getAttribute(){return null;},appendChild(){},addEventListener(){},querySelectorAll(){return [];},remove(){},focus(){},value:'',textContent:'',innerHTML:''}),querySelectorAll:()=>[],createElement:()=>({style:{},classList:{add(){},remove(){},toggle(){}},setAttribute(){},appendChild(){},addEventListener(){}})},window:null};
sandbox.addEventListener=()=>{};sandbox.removeEventListener=()=>{};sandbox.innerWidth=1200;sandbox.window=sandbox;sandbox.window.location=sandbox.location;
vm.runInNewContext(code,sandbox,{timeout:1000});
for(const c of ['fetch("/api/tasks")','postJSON("/api/tasks/a/resume",{message:"继续"},function(){},function(){})','connectSSE()','fetch("https://example.com/api/x")']){vm.runInContext(c,sandbox,{timeout:1000});}
const api=requests.filter(r=>r.url.includes('/api/')&&!r.sse);
const ok=api.slice(0,3).every(r=>(r.opts.headers||{}).Authorization==='Bearer secret-token')&&requests.some(r=>String(r.url).includes('/api/events')&&(r.opts.headers||{}).Authorization==='Bearer secret-token')&&!requests.some(r=>String(r.url).includes('token=secret-token'))&&!sandbox.location.href.includes('token=secret-token')&&!(requests.find(r=>r.url.startsWith('https://example.com/')).opts.headers||{}).Authorization;
process.stdout.write(ok?'OK':'FAIL '+JSON.stringify(requests));
""", str(script)], capture_output=True, text=True, timeout=20)
        self.assertEqual(proc.stdout.strip(), "OK", proc.stderr or proc.stdout)

    def test_access_log_redacts_query_token(self) -> None:
        request = object.__new__(scheduler.HttpHandler)
        request.client_address = ("127.0.0.1", 12345)
        request.requestline = "GET /api/stats?token=secret-token HTTP/1.1"
        output = io.StringIO()
        with contextlib.redirect_stderr(output):
            request.log_message('"%s" %s %s', request.requestline, 200, 2)
        logged = output.getvalue()
        self.assertNotIn("secret-token", logged)
        self.assertIn("token=<redacted>", logged)

    def test_resume_rejects_live_source_and_empty_message(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            sch = self.make_scheduler(td)
            source, _ = self.make_source(sch, td, status=scheduler.RUNNING)
            with self.assertRaises(scheduler.ResumeError):
                sch.resume_task(source.id, "继续")
            source.status = scheduler.DONE
            with self.assertRaises(scheduler.ResumeError):
                sch.resume_task(source.id, "   ")

    def test_resume_rejects_missing_corrupt_outside_and_id_mismatch(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            sch = self.make_scheduler(td)
            source, path = self.make_source(sch, td)
            other = Path(td).parent / "outside-session.jsonl"
            write_session(other)
            cases = [
                (str(Path(td) / "sessions" / "missing.jsonl"), "sess-1"),
                (str(path), "other-session-id"),
                (str(other), "sess-1"),
            ]
            for session_file, sid in cases:
                source.session_file = session_file
                source.session_id = sid
                with self.assertRaises(scheduler.ResumeError, msg=f"{session_file} / {sid}"):
                    sch.resume_task(source.id, "继续")
            source.session_file = str(path)
            source.session_id = "sess-1"
            write_session(path, ok=False)
            with self.assertRaises(scheduler.ResumeError):
                sch.resume_task(source.id, "继续")

    def test_resume_requires_unique_candidate_without_persisted_path(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            sch = self.make_scheduler(td)
            source, path = self.make_source(sch, td)
            source.session_file = ""
            source.session_id = ""
            write_session(path.parent / "second.jsonl", session_id="sess-2")
            with self.assertRaises(scheduler.ResumeError):
                sch.resume_task(source.id, "继续")
            (path.parent / "second.jsonl").unlink()
            child = sch.resume_task(source.id, "继续")
            self.assertEqual(child.session_id, "sess-1")

    def test_resume_deduplicates_recent_identical_request(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            sch = self.make_scheduler(td)
            source, _ = self.make_source(sch, td)
            first = sch.resume_task(source.id, "继续")
            second = sch.resume_task(source.id, "继续")
            self.assertEqual(first.id, second.id)
            self.assertEqual(scheduler.STATE["queue"].qsize(), 1)
            self.assertEqual(sum(1 for t in scheduler.STATE["tasks"].values() if t.parent_task_id), 1)

    def test_resume_is_safe_under_concurrent_duplicate_calls(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            sch = self.make_scheduler(td)
            source, _ = self.make_source(sch, td)
            with ThreadPoolExecutor(max_workers=6) as pool:
                children = list(pool.map(lambda _: sch.resume_task(source.id, "并发继续"), range(6)))
            self.assertEqual({c.id for c in children}, {children[0].id})
            self.assertEqual(scheduler.STATE["queue"].qsize(), 1)

    def test_cross_process_resume_claims_bind_to_one_child_under_barrier(self) -> None:
        """两个独立 SQLite 连接同时竞争时，第二个请求等待并复用第一个 child。"""
        with tempfile.TemporaryDirectory() as td:
            a = self.make_scheduler(td)
            source, _ = self.make_source(a, td)
            store_b = scheduler.SessionStore(Path(td) / "state.db")
            self.setUp()  # 清空全局内存态，模拟第二个进程首次加载
            b = self.make_scheduler(td)
            b.store.close()
            b.store = store_b
            self.addCleanup(store_b.close)
            barrier = threading.Barrier(2)
            results: dict[str, scheduler.Task] = {}
            errors: list[Exception] = []

            def run(label: str, sch: scheduler.Scheduler) -> None:
                try:
                    barrier.wait(timeout=5)
                    results[label] = sch.resume_task(source.id, "跨进程并发继续")
                except Exception as exc:  # 测试线程内收集，主线程断言
                    errors.append(exc)

            threads = [threading.Thread(target=run, args=(name, sch))
                       for name, sch in (("a", a), ("b", b))]
            for thread in threads:
                thread.start()
            for thread in threads:
                thread.join(timeout=20)
            self.assertFalse(any(t.is_alive() for t in threads), "resume 线程超时")
            self.assertEqual(errors, [])
            self.assertEqual(set(results), {"a", "b"})
            self.assertEqual(results["a"].id, results["b"].id)
            conn = sqlite3.connect(str(Path(td) / "state.db"))
            try:
                children = conn.execute(
                    "SELECT id, parent_task_id, session_file, session_id, resume_session_sha256"
                    " FROM sessions WHERE parent_task_id=?", (source.id,)).fetchall()
            finally:
                conn.close()
            self.assertEqual(len(children), 1)
            self.assertTrue(children[0][2])
            self.assertEqual(children[0][3], "sess-1")
            self.assertTrue(children[0][4])
            claims = store_b.conn.execute(
                "SELECT COUNT(*) FROM resume_claims WHERE parent_task_id=?", (source.id,)).fetchone()[0]
            self.assertEqual(claims, 1)

    def test_claim_resume_is_atomic_across_real_processes(self) -> None:
        """真正跨进程：两个子进程用独立 SQLite 连接同时抢占同一 claim。"""
        try:
            ctx = multiprocessing.get_context("fork")
        except ValueError:
            self.skipTest("平台不支持 fork 启动方式")
        with tempfile.TemporaryDirectory() as td:
            db_path = str(Path(td) / "state.db")
            SessionStoreClass = scheduler.SessionStore
            store = SessionStoreClass(Path(db_path))
            store.conn.close()
            claim_key = "process-shared-key"
            barrier = ctx.Barrier(2)
            result_queue = ctx.Queue()
            processes = [
                ctx.Process(target=_claim_in_process,
                            args=(db_path, barrier, result_queue, claim_key))
                for _ in range(2)
            ]
            try:
                for process in processes:
                    process.start()
                results = [result_queue.get(timeout=20) for _ in processes]
                for process in processes:
                    process.join(timeout=10)
                    self.assertEqual(process.exitcode, 0)
                self.assertEqual([status for status, _ in results], ["ok", "ok"])
                self.assertEqual(len({child for _, child in results}), 1)
                check = SessionStoreClass(Path(db_path))
                try:
                    rows = check.conn.execute(
                        "SELECT child_task_id FROM resume_claims WHERE claim_key=?",
                        (claim_key,)).fetchall()
                    self.assertEqual([row[0] for row in rows], [results[0][1]])
                finally:
                    check.conn.close()
            finally:
                for process in processes:
                    if process.is_alive():
                        process.terminate()
                        process.join(timeout=5)
                result_queue.close()

    def test_claim_resume_reuses_bound_child_after_owner_bind(self) -> None:
        """claim 已绑定 child 时，新连接立即复用，不等待。"""
        with tempfile.TemporaryDirectory() as td:
            store = scheduler.SessionStore(Path(td) / "state.db")
            self.addCleanup(store.close)
            bound = store.claim_resume("bound-key", "", "p1", "parent", "message", "digest")
            self.assertEqual(bound, "")
            store.bind_resume_claim("bound-key", "child-1")
            second = scheduler.SessionStore(Path(td) / "state.db")
            self.addCleanup(second.close)
            self.assertEqual(
                second.claim_resume("bound-key", "", "p1", "parent", "message", "digest"),
                "child-1")

    def test_claim_resume_recovers_stale_unbound_claim(self) -> None:
        """原进程崩溃留下空 claim 时，超过宽限期后可以被新请求占用。"""
        with tempfile.TemporaryDirectory() as td:
            store = scheduler.SessionStore(Path(td) / "state.db")
            self.addCleanup(store.close)
            store.claim_resume("stale-key", "", "p1", "parent", "message", "digest")
            store.conn.execute(
                "UPDATE resume_claims SET created_at=? WHERE claim_key=?",
                (time.time() - scheduler.RESUME_CLAIM_GRACE_S - 1, "stale-key"))
            store.conn.commit()
            self.assertEqual(
                store.claim_resume("stale-key", "child-2", "p1", "parent", "message", "digest"),
                "child-2")

    def test_resume_does_not_inherit_owner_write_authorization(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            sch = self.make_scheduler(td)
            source, _ = self.make_source(sch, td)
            source.work_mode = scheduler.WORK_MODE_ENGINEERING
            source.authorization = scheduler.AUTH_OWNER_WRITE
            source.authorization_note = "旧授权"
            source.verification = scheduler.VERIFY_PASS
            source.evidence = "旧证据"
            child = sch.resume_task(source.id, "继续")
            self.assertEqual(child.work_mode, scheduler.WORK_MODE_ENGINEERING)
            self.assertEqual(child.authorization, scheduler.AUTH_READ_ONLY)
            self.assertEqual(child.authorization_note, "")
            self.assertEqual(child.verification, scheduler.VERIFY_PENDING)
            self.assertEqual(child.evidence, "")
            self.assertIn(scheduler.ENGINEERING_RULES, child.effective_prompt)
            self.assertIn("继续", child.effective_prompt)


    def test_pi_command_rechecks_digest_before_launch(self) -> None:
        """冻结副本在启动前被替换时，必须失败关闭。"""
        with tempfile.TemporaryDirectory() as td:
            sch = self.make_scheduler(td)
            source, _ = self.make_source(sch, td)
            child = sch.resume_task(source.id, "继续")
            frozen = Path(child.session_file)
            os.chmod(frozen, 0o600)
            frozen.write_text(json.dumps({"type": "session", "version": 3, "id": "sess-1",
                                          "cwd": td}) + "\n", encoding="utf-8")
            self.assertNotEqual(hashlib.sha256(frozen.read_bytes()).hexdigest(),
                                child.resume_session_sha256)
            with self.assertRaises(scheduler.ResumeError):
                sch._pi_command(child)

    def test_mutated_frozen_snapshot_fails_task_without_popen(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            sch = self.make_scheduler(td)
            source, _ = self.make_source(sch, td)
            child = sch.resume_task(source.id, "篡改后不启动")
            frozen = Path(child.session_file)
            os.chmod(frozen, 0o600)
            frozen.write_text("mutated\n", encoding="utf-8")
            calls = []
            original_popen = scheduler.subprocess.Popen
            try:
                scheduler.subprocess.Popen = lambda *a, **k: calls.append((a, k))
                sch._run_task_guarded(child, 0)
            finally:
                scheduler.subprocess.Popen = original_popen
            self.assertEqual(calls, [])
            self.assertEqual(child.status, scheduler.FAILED)
            self.assertIn("续接 session", child.error)
            self.assertIsNone(scheduler.STATE["workers"][0]["task_id"])
            self.assertFalse(scheduler.STATE["workers"][0]["busy"])
            self.assertEqual(source.status, scheduler.DONE)

    def test_resume_rejects_invalid_header_shape(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            sch = self.make_scheduler(td)
            source, path = self.make_source(sch, td)
            headers = [
                {"type": "message", "version": 3, "id": "sess-1"},
                {"type": "session", "version": 3, "id": 123},
                {"type": "session", "version": 1, "id": "sess-1"},
                {"type": "session", "version": True, "id": "sess-1"},
                {"type": "session", "version": "3", "id": "sess-1"},
                {"type": "session", "version": 3},
                {"type": "session", "version": 3, "id": ""},
                {"type": "session", "version": 3, "id": "   "},
            ]
            original = path.read_text(encoding="utf-8")
            entry = "\n".join(original.splitlines()[1:]) + "\n"
            for header in headers:
                path.write_text(json.dumps(header) + "\n" + entry, encoding="utf-8")
                with self.assertRaises(scheduler.ResumeError, msg=str(header)):
                    sch.resume_task(source.id, "继续")

    def test_resume_rejects_symlink_outside_state_dir(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            sch = self.make_scheduler(td)
            source, path = self.make_source(sch, td)
            outside = Path(td).parent / "outside-link-target.jsonl"
            write_session(outside, session_id="sess-1")
            path.unlink()
            path.symlink_to(outside)
            with self.assertRaises(scheduler.ResumeError):
                sch.resume_task(source.id, "继续")

    def test_terminal_parent_states_resume(self) -> None:
        for status in (scheduler.DONE, scheduler.ABORTED, scheduler.FAILED):
            with self.subTest(status=status), tempfile.TemporaryDirectory() as td:
                self.setUp()
                sch = self.make_scheduler(td)
                source, _ = self.make_source(sch, td, status=status)
                child = sch.resume_task(source.id, "继续")
                self.assertEqual(child.parent_task_id, source.id)
                self.assertEqual(source.status, status)

    def test_legacy_database_migrates_all_columns_and_loads_history(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            db = Path(td) / "state.db"
            conn = sqlite3.connect(str(db))
            conn.execute(
                "CREATE TABLE sessions (id TEXT PRIMARY KEY, created_at REAL DEFAULT 0,"
                " archived INTEGER DEFAULT 0, status TEXT DEFAULT 'done', session_dir TEXT DEFAULT '')")
            conn.commit()
            conn.close()
            self.setUp()
            sch = self.make_scheduler(td)
            self.assertIsNotNone(sch.store)
            cols = {str(row[1]) for row in sch.store.conn.execute("PRAGMA table_info(sessions)")}
            for col in ("session_file", "session_id", "parent_task_id", "resume_of",
                        "resume_session_sha256", "name", "prompt", "cwd", "tokens_total"):
                self.assertIn(col, cols)
            # 第二次打开必须幂等
            scheduler.SessionStore(db).conn.close()

    def test_concurrent_session_store_init_on_legacy_db(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            db = Path(td) / "state.db"
            conn = sqlite3.connect(str(db))
            conn.execute(
                "CREATE TABLE sessions (id TEXT PRIMARY KEY, created_at REAL DEFAULT 0,"
                " archived INTEGER DEFAULT 0, status TEXT DEFAULT 'done', session_dir TEXT DEFAULT '')")
            conn.commit()
            conn.close()
            errors = []

            def open_store():
                try:
                    scheduler.SessionStore(db).conn.close()
                except Exception as exc:
                    errors.append(exc)

            threads = [threading.Thread(target=open_store) for _ in range(8)]
            for t in threads:
                t.start()
            for t in threads:
                t.join(timeout=10)
            self.assertEqual(errors, [])
            conn = sqlite3.connect(str(db))
            cols = {str(row[1]) for row in conn.execute("PRAGMA table_info(sessions)")}
            conn.close()
            self.assertTrue(set(scheduler.SCHEMA_COLUMNS).issubset(cols))

    def test_frozen_resume_session_is_copied_into_child_dir(self) -> None:
        """源 JSONL 校验后复制到 child.session_dir，后续源文件变化不影响启动。"""
        with tempfile.TemporaryDirectory() as td:
            sch = self.make_scheduler(td)
            source, path = self.make_source(sch, td)
            child = sch.resume_task(source.id, "冻结副本验证")
            frozen = Path(child.session_file)
            self.assertEqual(frozen.parent.resolve(), Path(child.session_dir).resolve())
            self.assertNotEqual(frozen.resolve(), path.resolve())
            self.assertEqual(hashlib.sha256(frozen.read_bytes()).hexdigest(),
                             child.resume_session_sha256)
            path.write_text("not a session\n", encoding="utf-8")
            cmd = sch._pi_command(child)
            self.assertEqual(cmd[cmd.index("--session") + 1], str(frozen.resolve()))

    def test_launch_rejects_mutated_frozen_snapshot(self) -> None:
        """冻结副本被篡改时，启动前校验失败且不创建 Pi 进程。"""
        with tempfile.TemporaryDirectory() as td:
            sch = self.make_scheduler(td)
            source, _ = self.make_source(sch, td)
            child = sch.resume_task(source.id, "冻结副本篡改验证")
            os.chmod(child.session_file, 0o600)
            Path(child.session_file).write_text("mutated\n", encoding="utf-8")
            with self.assertRaises(scheduler.ResumeError):
                sch._pi_command(child)

    def test_session_store_init_failure_is_fatal(self) -> None:
        """持久化初始化失败不得静默降级为 memory-only。"""
        with tempfile.TemporaryDirectory() as td:
            original = scheduler.SessionStore
            try:
                def fail(_path):
                    raise sqlite3.OperationalError("state.db locked")
                scheduler.SessionStore = fail
                with self.assertRaises(sqlite3.OperationalError):
                    self.make_scheduler(td)
            finally:
                scheduler.SessionStore = original

    def test_frozen_resume_session_stays_writable_for_new_prompt(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            sch = self.make_scheduler(td)
            source, _ = self.make_source(sch, td)
            child = sch.resume_task(source.id, "继续执行")
            frozen = Path(child.session_file)
            self.assertTrue(os.access(frozen, os.W_OK))
            self.assertEqual(stat.S_IMODE(frozen.stat().st_mode) & 0o200, 0o200)

    def test_resume_effective_prompt_keeps_new_message_and_logs_reply(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            sch = self.make_scheduler(td)
            source, _ = self.make_source(sch, td)
            source.work_mode = scheduler.WORK_MODE_ENGINEERING
            message = "请仅回答 OK，不要运行工具，不要修改文件。"
            child = sch.resume_task(source.id, message)
            self.assertEqual(child.prompt, message)
            self.assertIn("用户任务：" + message, child.effective_prompt)
            self.assertNotIn("用户任务：继续", child.effective_prompt)

    def test_frontend_shows_resume_message_and_assistant_reply(self) -> None:
        html = (Path(__file__).resolve().parents[1] / "runtime" / "static" / "index.html").read_text(encoding="utf-8")
        for needle in (
            "function renderResumeConversation(id)",
            "rec.kind === \"text\" && rec.text != null",
            "Pi 回复",
            "appendResumeConversation(conversationBox, id)",
        ):
            self.assertIn(needle, html)

    def test_resume_error_http_response_is_stable_and_path_free(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            marker = "SENTINEL_DO_NOT_LEAK"
            sch = self.make_scheduler(td, token="secret-token")
            source, path = self.make_source(sch, td)
            path.unlink()
            scheduler.STATE["scheduler"] = sch
            server = ThreadingHTTPServer(("127.0.0.1", 0), scheduler.HttpHandler)
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()
            try:
                req = urllib.request.Request(
                    f"http://127.0.0.1:{server.server_port}/api/tasks/{source.id}/resume",
                    data=json.dumps({"message": "继续"}).encode(),
                    headers={"Content-Type": "application/json", "Authorization": "Bearer secret-token"},
                    method="POST")
                with self.assertRaises(urllib.error.HTTPError) as ctx:
                    urllib.request.urlopen(req, timeout=2)
                body = ctx.exception.read().decode()
                self.assertEqual(ctx.exception.code, 400)
                self.assertIn("resume_failed", body)
                self.assertIn("resume_unavailable", body)
                self.assertIn("missing_session", body)
                self.assertNotIn(marker, body)
                self.assertNotIn(str(path), body)
                self.assertEqual(source.status, scheduler.DONE)
            finally:
                server.shutdown()
                server.server_close()
                thread.join(timeout=2)

    def _post_resume(self, base: str, tid: str, body: dict) -> tuple[int, dict]:
        req = urllib.request.Request(
            f"{base}/api/tasks/{tid}/resume",
            data=json.dumps(body).encode("utf-8"),
            headers={"Content-Type": "application/json",
                     "Authorization": "Bearer secret-token"},
            method="POST")
        try:
            with urllib.request.urlopen(req, timeout=2) as resp:
                return resp.status, json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as exc:
            return exc.code, json.loads(exc.read().decode("utf-8"))

    def _serve(self, sch: scheduler.Scheduler) -> tuple[ThreadingHTTPServer, threading.Thread]:
        scheduler.STATE["scheduler"] = sch
        server = ThreadingHTTPServer(("127.0.0.1", 0), scheduler.HttpHandler)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        return server, thread

    def test_resume_http_task_not_found_returns_404_task_not_found(self) -> None:
        """tid 合法但不在 STATE：必须 404 + code=task_not_found（当前实现走通用 resume_failed 400，RED）。"""
        with tempfile.TemporaryDirectory() as td:
            sch = self.make_scheduler(td, token="secret-token")
            missing_tid = "20991201_000000_beef00"
            server, thread = self._serve(sch)
            try:
                code, payload = self._post_resume(
                    f"http://127.0.0.1:{server.server_port}", missing_tid, {"message": "继续"})
                self.assertEqual(code, 404)
                self.assertFalse(payload.get("ok"))
                self.assertEqual(payload.get("error"), "task_not_found")
                self.assertEqual(payload.get("code"), "task_not_found")
            finally:
                server.shutdown()
                server.server_close()
                thread.join(timeout=2)

    def test_resume_http_empty_message_maps_invalid_request(self) -> None:
        """空 message：400 + code=invalid_request + reason=empty_message（RED）。"""
        with tempfile.TemporaryDirectory() as td:
            sch = self.make_scheduler(td, token="secret-token")
            source, _ = self.make_source(sch, td)
            server, thread = self._serve(sch)
            try:
                for message in ("", "   "):
                    with self.subTest(message=message):
                        code, payload = self._post_resume(
                            f"http://127.0.0.1:{server.server_port}", source.id,
                            {"message": message})
                        self.assertEqual(code, 400)
                        self.assertEqual(payload.get("code"), "invalid_request")
                        self.assertEqual(payload.get("reason"), "empty_message")
            finally:
                server.shutdown()
                server.server_close()
                thread.join(timeout=2)

    def test_resume_http_active_source_maps_resume_conflict(self) -> None:
        """running/starting/queued 源任务：400 + code=resume_conflict + reason=source_active（RED）。"""
        with tempfile.TemporaryDirectory() as td:
            sch = self.make_scheduler(td, token="secret-token")
            source, _ = self.make_source(sch, td)
            server, thread = self._serve(sch)
            try:
                for status in (scheduler.RUNNING, scheduler.STARTING, scheduler.QUEUED):
                    with self.subTest(status=status):
                        source.status = status
                        code, payload = self._post_resume(
                            f"http://127.0.0.1:{server.server_port}", source.id,
                            {"message": "继续"})
                        self.assertEqual(code, 400)
                        self.assertEqual(payload.get("code"), "resume_conflict")
                        self.assertEqual(payload.get("reason"), "source_active")
            finally:
                server.shutdown()
                server.server_close()
                thread.join(timeout=2)

    def test_resume_http_terminal_source_without_session_maps_resume_unavailable(self) -> None:
        """已结束但无 session：400 + code=resume_unavailable + reason=missing_session。"""
        with tempfile.TemporaryDirectory() as td:
            sch = self.make_scheduler(td, token="secret-token")
            source, path = self.make_source(sch, td)
            path.unlink()
            source.session_file = ""
            source.session_id = ""
            server, thread = self._serve(sch)
            try:
                code, payload = self._post_resume(
                    f"http://127.0.0.1:{server.server_port}", source.id, {"message": "继续"})
                self.assertEqual(code, 400)
                self.assertEqual(payload.get("code"), "resume_unavailable")
                self.assertEqual(payload.get("reason"), "missing_session")
            finally:
                server.shutdown()
                server.server_close()
                thread.join(timeout=2)

    def test_resume_http_other_resume_error_maps_invalid_source_session(self) -> None:
        """其他 ResumeError：400 + code=resume_failed + reason=invalid_source_session（RED）。"""
        with tempfile.TemporaryDirectory() as td:
            sch = self.make_scheduler(td, token="secret-token")
            source, path = self.make_source(sch, td)
            write_session(path, ok=False)  # 损坏的 session → 非 missing/active/empty 类错误
            server, thread = self._serve(sch)
            try:
                code, payload = self._post_resume(
                    f"http://127.0.0.1:{server.server_port}", source.id, {"message": "继续"})
                self.assertEqual(code, 400)
                self.assertEqual(payload.get("code"), "resume_failed")
                self.assertEqual(payload.get("reason"), "invalid_source_session")
            finally:
                server.shutdown()
                server.server_close()
                thread.join(timeout=2)

    def test_session_store_close_is_idempotent_and_fail_fast(self) -> None:
        """close() 关闭连接、幂等可重复调用；closed 后读取方法必须 fail-fast 抛 ProgrammingError。"""
        with tempfile.TemporaryDirectory() as td:
            store = scheduler.SessionStore(Path(td) / "state.db")
            self.addCleanup(store.close)
            store.close()
            with self.assertRaises(sqlite3.ProgrammingError):
                store.conn.execute("SELECT 1")
            # 幂等：重复 close 不得抛异常
            store.close()
            store.close()
            # 读取方法 fail-fast，不允许静默返回
            with self.assertRaises(sqlite3.ProgrammingError):
                store.row("x")
            with self.assertRaises(sqlite3.ProgrammingError):
                store.rows()
            # 写路径同样 fail-fast
            with self.assertRaises(sqlite3.ProgrammingError):
                store.touch_activity("x")

    def test_session_store_read_methods_raise_after_close(self) -> None:
        """close 后 _one/_all 底层路径也必须抛 ProgrammingError（通过 row/rows 触发）。"""
        with tempfile.TemporaryDirectory() as td:
            store = scheduler.SessionStore(Path(td) / "state.db")
            self.addCleanup(store.close)
            self.assertIsNone(store.row("does-not-exist"))
            self.assertEqual(store.rows(), [])
            store.close()
            with self.assertRaisesRegex(sqlite3.ProgrammingError, "store closed"):
                store.row("does-not-exist")
            with self.assertRaisesRegex(sqlite3.ProgrammingError, "store closed"):
                store.rows()

    def test_frontend_sends_token_and_replaces_ops_on_terminal_transition(self) -> None:
        html = (ROOT / "runtime" / "static" / "index.html").read_text(encoding="utf-8")
        self.assertIn('apiFetch("/api/events"', html)
        self.assertIn("fetch(url, {", html)
        self.assertRegex(html, r'apiFetch\("/api/tasks/" \+ id \+ "/log"(?:, logReqOpts)?\)')
        self.assertNotIn("apiURL(", html)
        self.assertNotIn("new EventSource", html)
        self.assertIn("function apiHeaders(extra)", html)
        self.assertIn('name="resume_message"', html)
        self.assertIn("var canResume = !!(t.sessionFile && t.sessionId);", html)
        self.assertIn('resumeInput.disabled = !canResume;', html)
        self.assertIn("resumeBtn.disabled = !canResume || !resumeInput.value.trim();", html)
        self.assertIn('if ((terminal && hasLiveInput) || (live && hasResumeInput))', html)
        self.assertIn("renderDetail(id);", html)
        self.assertIn("function validateResumeResponse(r, sourceId)", html)
        self.assertIn("r.task.parentTaskId !== sourceId || r.task.resumeOf !== sourceId", html)
        self.assertIn("if (!valid) { toast", html)

    def test_frontend_keeps_resume_evidence_and_child_messages_visible(self) -> None:
        html = (ROOT / "runtime" / "static" / "index.html").read_text(encoding="utf-8")
        self.assertIn('document.createElement("details")', html)
        self.assertIn('box.className = "evidence-box bridge-evidence"', html)
        self.assertIn("function appendResumeConversation(parent, id)", html)
        self.assertIn("t.parentTaskId || t.resumeOf", html)
        self.assertIn("function renderResumeConversation(id)", html)
        self.assertIn("function mergeLogRecords(L, records)", html)
        self.assertIn("if (!L || (L.fetched && !force)) return Promise.resolve(L);", html)
        self.assertIn("renderResumeConversation(id);", html)

    def test_resume_claim_is_durable_across_scheduler_restart(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            sch1 = self.make_scheduler(td)
            source, _ = self.make_source(sch1, td)
            first = sch1.resume_task(source.id, "跨进程去重")
            self.setUp()
            sch2 = self.make_scheduler(td)
            second = sch2.resume_task(source.id, "跨进程去重")
            self.assertEqual(second.id, first.id)
            conn = sqlite3.connect(str(Path(td) / "state.db"))
            count = conn.execute(
                "SELECT COUNT(*) FROM sessions WHERE parent_task_id=?", (source.id,)).fetchone()[0]
            conn.close()
            self.assertEqual(count, 1)

    def test_principal_hash_is_derived_from_scheduler_token(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            sch = self.make_scheduler(td, token="secret-token")
            source, _ = self.make_source(sch, td)
            child = sch.resume_task(source.id, "principal hash")
            expected = scheduler.principal_hash_for_token("secret-token")
            self.assertNotEqual(expected, hashlib.sha256(b"secret-token").hexdigest())
            self.assertEqual(scheduler.principal_hash_for_token("secret-token"), expected)
            self.assertEqual(scheduler.principal_hash_for_token(""), "anonymous")
            self.assertNotEqual(expected, scheduler.principal_hash_for_token("other-token"))
            row = sch.store.conn.execute(
                "SELECT principal_hash FROM resume_claims WHERE child_task_id=?", (child.id,)).fetchone()
            self.assertEqual(row[0], expected)

    def test_resume_claim_rechecks_conflict_fields(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            store = scheduler.SessionStore(Path(td) / "state.db")
            self.addCleanup(store.close)
            store.claim_resume("same", "child-1", "p1", "parent", "message", "session")
            with self.assertRaises(scheduler.ResumeError):
                store.claim_resume("same", "child-2", "p2", "other-parent", "other", "other-session")

    def test_claim_resume_rejects_unbound_foreign_fields_without_waiting(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            store = scheduler.SessionStore(Path(td) / "state.db")
            self.addCleanup(store.close)
            store.claim_resume("foreign", "child-1", "p1", "parent", "message", "session")
            with self.assertRaises(scheduler.ResumeError):
                store.claim_resume("foreign", "child-2", "p2", "parent", "message", "session",
                                   timeout=scheduler.RESUME_CLAIM_TIMEOUT_S)

    def test_claim_resume_rejects_each_conflicting_field_without_overwriting(self) -> None:
        """四个字段逐个冲突：已绑定与未绑定 claim 都必须立即拒绝且不覆盖原值。"""
        fields = ("principal_hash", "parent_task_id", "message_hash", "session_digest")
        good = {
            "principal_hash": "p1",
            "parent_task_id": "parent",
            "message_hash": hashlib.sha256(b"message").hexdigest(),
            "session_digest": "session",
        }
        for bound in (False, True):
            for field in fields:
                with self.subTest(bound=bound, field=field), tempfile.TemporaryDirectory() as td:
                    store = scheduler.SessionStore(Path(td) / "state.db")
                    self.addCleanup(store.close)
                    original_child = "child-1" if bound else ""
                    store.claim_resume("key", original_child, good["principal_hash"],
                                       good["parent_task_id"], "message", good["session_digest"])
                    conn = sqlite3.connect(str(Path(td) / "state.db"))
                    conn.execute(f"UPDATE resume_claims SET {field}=? WHERE claim_key=?", ("BAD", "key"))
                    conn.commit()
                    started = time.monotonic()
                    with self.assertRaises(scheduler.ResumeError):
                        store.claim_resume("key", "child-2", good["principal_hash"],
                                           good["parent_task_id"], "message", good["session_digest"],
                                           timeout=scheduler.RESUME_CLAIM_TIMEOUT_S)
                    self.assertLess(time.monotonic() - started, scheduler.RESUME_CLAIM_TIMEOUT_S)
                    row = conn.execute(
                        "SELECT child_task_id, principal_hash, parent_task_id, message_hash,"
                        " session_digest FROM resume_claims WHERE claim_key=?", ("key",)).fetchone()
                    conn.close()
                    self.assertEqual(row[0], original_child)
                    self.assertEqual(dict(zip(fields, row[1:]))[field], "BAD")
                    for other in (f for f in fields if f != field):
                        self.assertEqual(dict(zip(fields, row[1:]))[other], good[other])

    def test_claim_resume_rejects_non_string_metadata_without_overwriting(self) -> None:
        """绕过 schema 写入非字符串 metadata 时，claim 比较必须立即失败且不改原行。"""
        fields = ("principal_hash", "parent_task_id", "message_hash", "session_digest")
        good = {
            "principal_hash": "p1",
            "parent_task_id": "parent",
            "message_hash": hashlib.sha256(b"message").hexdigest(),
            "session_digest": "session",
        }
        for bound in (False, True):
            for field in fields:
                with self.subTest(bound=bound, field=field), tempfile.TemporaryDirectory() as td:
                    store = scheduler.SessionStore(Path(td) / "state.db")
                    self.addCleanup(store.close)
                    original_child = "child-1" if bound else ""
                    store.claim_resume("key", original_child, good["principal_hash"],
                                       good["parent_task_id"], "message", good["session_digest"])
                    conn = sqlite3.connect(str(Path(td) / "state.db"))
                    # 绕过 TEXT affinity：插入时保持 INTEGER 存储类，
                    # 让 claim_resume() 看到真正的非字符串值。
                    conn.execute(
                        f"UPDATE resume_claims SET {field}=CAST(? AS BLOB) WHERE claim_key=?",
                        (12345, "key"))
                    conn.commit()
                    started = time.monotonic()
                    with self.assertRaises(scheduler.ResumeError):
                        store.claim_resume("key", "child-2", good["principal_hash"],
                                           good["parent_task_id"], "message", good["session_digest"],
                                           timeout=scheduler.RESUME_CLAIM_TIMEOUT_S)
                    self.assertLess(time.monotonic() - started, scheduler.RESUME_CLAIM_TIMEOUT_S)
                    row = conn.execute(
                        "SELECT child_task_id, typeof(principal_hash), typeof(parent_task_id),"
                        " typeof(message_hash), typeof(session_digest) FROM resume_claims"
                        " WHERE claim_key=?", ("key",)).fetchone()
                    conn.close()
                    self.assertEqual(row[0], original_child)
                    self.assertEqual(row[fields.index(field) + 1], "blob")
                    for other in (f for f in fields if f != field):
                        self.assertEqual(dict(zip(fields, row[1:]))[other], "text")

    def test_resume_claim_table_is_atomic_under_concurrency(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            store = scheduler.SessionStore(Path(td) / "state.db")
            self.addCleanup(store.close)
            key = "claim-key"
            results = []

            def claim(i):
                results.append(store.claim_resume(
                    key, f"child-{i}", "principal", "parent", "message", "session"))

            threads = [threading.Thread(target=claim, args=(i,)) for i in range(8)]
            for t in threads:
                t.start()
            for t in threads:
                t.join(timeout=10)
            self.assertEqual(len({r for r in results}), 1)
            conn = sqlite3.connect(str(Path(td) / "state.db"))
            count = conn.execute("SELECT COUNT(*) FROM resume_claims WHERE claim_key=?", (key,)).fetchone()[0]
            conn.close()
            self.assertEqual(count, 1)

    def test_http_origin_and_referer_same_origin_matrix(self) -> None:
        """写请求必须同源：Origin/Referer 独立校验，头部存在即生效。"""
        with tempfile.TemporaryDirectory() as td:
            sch = self.make_scheduler(td, token="secret-token")
            source, _ = self.make_source(sch, td)
            scheduler.STATE["scheduler"] = sch
            server = ThreadingHTTPServer(("127.0.0.1", 0), scheduler.HttpHandler)
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()
            base = f"http://127.0.0.1:{server.server_port}"
            same = base
            cases = [
                ({}, 200),
                ({"Origin": same}, 200),
                ({"Referer": same + "/detail?id=1"}, 200),
                ({"Origin": same, "Referer": same + "/detail"}, 200),
                ({"Origin": "http://evil.example"}, 403),
                ({"Referer": "http://evil.example/page"}, 403),
                ({"Origin": same, "Referer": "http://evil.example/page"}, 403),
                ({"Origin": "http://evil.example", "Referer": same + "/detail"}, 403),
                ({"Origin": f"http://127.0.0.1:{server.server_port + 1}"}, 403),
                ({"Origin": "null"}, 403),
                ({"Origin": same + "/path"}, 403),
                ({"Referer": ""}, 403),
                ({"Referer": "not-a-url"}, 403),
                ({"Origin": "https://127.0.0.1:" + str(server.server_port),
                  "X-Forwarded-Proto": "https"}, 403),
            ]
            try:
                for headers, expected in cases:
                    with self.subTest(headers=headers):
                        req = urllib.request.Request(
                            f"{base}/api/tasks/{source.id}/rename",
                            data=json.dumps({"name": "同源"}).encode(),
                            headers={"Content-Type": "application/json",
                                     "Authorization": "Bearer secret-token", **headers},
                            method="POST")
                        try:
                            with urllib.request.urlopen(req, timeout=2) as resp:
                                code = resp.status
                        except urllib.error.HTTPError as exc:
                            code = exc.code
                        self.assertEqual(code, expected)
            finally:
                server.shutdown()
                server.server_close()
                thread.join(timeout=2)

    def test_http_wildcard_bind_requires_configured_canonical_host(self) -> None:
        """通配绑定不得从 Host 推导同源基准；必须显式配置 canonical host。"""
        with tempfile.TemporaryDirectory() as td:
            sch = self.make_scheduler(td, token="secret-token")
            source, _ = self.make_source(sch, td)
            scheduler.STATE["scheduler"] = sch
            scheduler.STATE["host"] = "0.0.0.0"
            scheduler.STATE["canonical_host"] = ""
            server = ThreadingHTTPServer(("0.0.0.0", 0), scheduler.HttpHandler)
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()
            port = server.server_port

            def post(headers: dict[str, str]) -> int:
                req = urllib.request.Request(
                    f"http://127.0.0.1:{port}/api/tasks/{source.id}/rename",
                    data=json.dumps({"name": "同源"}).encode(),
                    headers={"Content-Type": "application/json",
                             "Authorization": "Bearer secret-token", **headers},
                    method="POST")
                try:
                    with urllib.request.urlopen(req, timeout=2) as resp:
                        return resp.status
                except urllib.error.HTTPError as exc:
                    return exc.code

            try:
                # 未配置 canonical host：即使 Host 与 Origin 一致，也不从 Host 推导基准。
                self.assertEqual(post({"Host": "spoofed.example",
                                       "Origin": f"http://spoofed.example:{port}"}), 403)
                scheduler.STATE["canonical_host"] = "allowed.example"
                self.assertEqual(post({"Host": "spoofed.example",
                                       "Origin": f"http://allowed.example:{port}"}), 200)
                self.assertEqual(post({"Host": "allowed.example",
                                       "Origin": f"http://evil.example:{port}"}), 403)
                # X-Forwarded-Proto 不参与判断，https Origin 仍拒绝。
                self.assertEqual(post({"Host": "allowed.example",
                                       "Origin": f"https://allowed.example:{port}",
                                       "X-Forwarded-Proto": "https"}), 403)
            finally:
                server.shutdown()
                server.server_close()
                thread.join(timeout=2)

    def test_http_auth_wiring_and_resume_route(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            sch = self.make_scheduler(td, token="secret-token")
            source, _ = self.make_source(sch, td)
            scheduler.STATE["scheduler"] = sch
            server = ThreadingHTTPServer(("127.0.0.1", 0), scheduler.HttpHandler)
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()
            base = f"http://127.0.0.1:{server.server_port}"
            try:
                def request(path: str, *, body: dict | None = None, headers: dict | None = None, parse_json: bool = True):
                    data = json.dumps(body).encode("utf-8") if body is not None else None
                    req = urllib.request.Request(base + path, data=data, method="POST" if data else "GET",
                                                 headers={"Content-Type": "application/json", **(headers or {})})
                    try:
                        with urllib.request.urlopen(req, timeout=2) as resp:
                            raw = resp.read().decode("utf-8")
                            return resp.status, json.loads(raw) if parse_json else raw
                    except urllib.error.HTTPError as exc:
                        raw = exc.read().decode("utf-8")
                        return exc.code, json.loads(raw) if parse_json else raw

                self.assertEqual(request("/api/stats")[0], 401)
                self.assertEqual(request("/api/stats?token=secret-token")[0], 401)
                self.assertEqual(request("/api/stats", headers={"Authorization": "Bearer secret-token"})[0], 200)
                self.assertEqual(request("/?token=secret-token", parse_json=False)[0], 200)
                self.assertEqual(request(f"/api/tasks/{source.id}/resume", body={"message": "继续"})[0], 401)
                code, payload = request(
                    f"/api/tasks/{source.id}/resume", body={"message": "继续"},
                    headers={"Authorization": "Bearer secret-token"})
                self.assertEqual(code, 201, payload)
                self.assertEqual(payload["task"]["parentTaskId"], source.id)
                self.assertEqual(payload["source"]["status"], scheduler.DONE)
            finally:
                server.shutdown()
                server.server_close()
                thread.join(timeout=2)


if __name__ == "__main__":
    unittest.main()
