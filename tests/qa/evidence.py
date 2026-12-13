#!/usr/bin/env python3
"""Append-only per-run QA evidence: revision, unittest results, screenshots and report."""
from __future__ import annotations

import argparse
import base64
from collections import Counter
from datetime import datetime, timezone
import hashlib
import html
import fnmatch
import json
import os
from pathlib import Path
import platform
import re
import subprocess
import sys
import time
import unittest
import uuid

ROOT = Path(__file__).resolve().parents[2]
QA = Path(__file__).resolve().parent


def now():
    return datetime.now(timezone.utc).isoformat()


def dump(path, data):
    Path(path).write_text(json.dumps(data, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


def load(path):
    return json.loads(Path(path).read_text(encoding="utf-8"))


def sha(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def git(*args):
    result = subprocess.run(["git", "-C", str(ROOT), *args], capture_output=True, text=True)
    return result.stdout.strip() if result.returncode == 0 else "unknown"


def fingerprint():
    paths = list((ROOT / "runtime").glob("*.py")) + list((ROOT / "runtime/static").glob("*.html"))
    paths += list((ROOT / "tests").glob("test_*.py")) + list(QA.glob("*.*"))
    return {str(p.relative_to(ROOT)): sha(p) for p in sorted(paths) if p.is_file()}


def init(label):
    run_id = datetime.now().strftime("%Y%m%d-%H%M%S") + "-" + uuid.uuid4().hex[:8]
    run = ROOT / "tests/artifacts/qa" / run_id
    run.mkdir(parents=True, exist_ok=False)
    for name in ("raw", "annotated", "cases", "logs", "state", "work"):
        (run / name).mkdir()
    dump(run / "manifest.json", {"schema": "pi.qa.run.v1", "runId": run_id, "label": label,
         "startedAt": now(), "gitCommit": git("rev-parse", "HEAD"), "branch": git("branch", "--show-current"),
         "gitStatus": git("status", "--short"), "sourceHashes": fingerprint(),
         "python": sys.version, "platform": platform.platform(),
         "scope": "single host / loopback; browser UI + protocol fixtures + optional real Pi",
         "rule": "screenshots prove UI only; no synthetic product pages count as E2E"})
    return run


class EvidenceResult(unittest.TextTestResult):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.records = []
        self.starts = {}

    def startTest(self, test):
        self.starts[test.id()] = time.monotonic()
        super().startTest(test)

    def record(self, test, status, detail=""):
        self.records.append({"id": test.id(), "status": status, "detail": detail,
                             "durationSeconds": round(time.monotonic() - self.starts.get(test.id(), time.monotonic()), 4),
                             "recordedAt": now()})

    def addSuccess(self, test):
        super().addSuccess(test)
        self.record(test, "PASS")

    def addFailure(self, test, err):
        super().addFailure(test, err)
        self.record(test, "FAIL", self._exc_info_to_string(err, test))

    def addError(self, test, err):
        super().addError(test, err)
        self.record(test, "ERROR", self._exc_info_to_string(err, test))

    def addSkip(self, test, reason):
        super().addSkip(test, reason)
        self.record(test, "SKIP", reason)

    def addExpectedFailure(self, test, err):
        super().addExpectedFailure(test, err)
        self.record(test, "XFAIL", self._exc_info_to_string(err, test))

    def addUnexpectedSuccess(self, test):
        super().addUnexpectedSuccess(test)
        self.record(test, "XPASS")

    def addSubTest(self, test, subtest, err):
        super().addSubTest(test, subtest, err)
        if err is not None:
            self.record(test, "FAIL", self._exc_info_to_string(err, test))


def suite_worker(run):
    import warnings
    warnings.simplefilter("default", ResourceWarning)
    suite = unittest.defaultTestLoader.discover(str(ROOT / "tests"), pattern="test_*.py")
    started = now()
    runner = unittest.TextTestRunner(verbosity=2, resultclass=EvidenceResult)
    result = runner.run(suite)
    dump(run / "unit-results.json", {"startedAt": started, "finishedAt": now(), "testsRun": result.testsRun,
         "successful": result.wasSuccessful(), "records": result.records,
         "failures": len(result.failures), "errors": len(result.errors), "skipped": len(result.skipped)})
    return 0 if result.wasSuccessful() else 1


def run_suite(run):
    target = run / "unit-results.json"
    if target.exists():
        raise ValueError("suite already recorded; create a fresh run instead of overwriting evidence")
    dump(run / "suite-manifest.json", {"startedAt": now(), "sourceHashes": fingerprint(),
         "gitCommit": git("rev-parse", "HEAD"), "gitStatus": git("status", "--short")})
    with (run / "logs/unittest.log").open("x", encoding="utf-8") as log:
        result = subprocess.run([sys.executable, "-W", "default::ResourceWarning", str(__file__), "_suite", "--run", str(run)],
                                stdout=log, stderr=subprocess.STDOUT, cwd=ROOT, timeout=300)
    return result.returncode


def svg_annotation(source, target, record):
    raw = source.read_bytes()
    if raw[:8] != b"\x89PNG\r\n\x1a\n":
        raise ValueError("screenshot must be a real PNG")
    import struct
    width, height = struct.unpack(">II", raw[16:24])
    meta = record.get("viewport", {})
    css_width = float(meta.get("captureWidth") or width)
    css_height = float(meta.get("captureHeight") or height)
    sx, sy = width / css_width, height / css_height
    blocks = []
    for index, item in enumerate(record.get("annotations", []), 1):
        x, y = float(item["x"]) * sx, float(item["y"]) * sy
        w, h = float(item["w"]) * sx, float(item["h"]) * sy
        label = html.escape(str(index) + ". " + item["label"])
        blocks.append(f'<rect x="{x}" y="{y}" width="{w}" height="{h}" fill="none" stroke="#dc2626" stroke-width="4"/>'
                      f'<rect x="{x}" y="{max(0,y-28)}" width="{min(max(160,len(label)*11),width-x)}" height="26" fill="#b91c1c"/>'
                      f'<text x="{x+5}" y="{max(19,y-9)}" fill="white" font-size="17" font-family="sans-serif">{label}</text>')
    title = html.escape(record["caseId"] + " / " + record["status"] + " / " + record.get("title", ""))
    encoded = base64.b64encode(raw).decode("ascii")
    target.write_text(f'<svg xmlns="http://www.w3.org/2000/svg" xmlns:xlink="http://www.w3.org/1999/xlink" viewBox="0 0 {width} {height+48}">'
                      f'<title>{title}</title><image width="{width}" height="{height}" href="data:image/png;base64,{encoded}"/>'
                      + "".join(blocks) + f'<rect y="{height}" width="{width}" height="48" fill="#172033"/>'
                      f'<text x="14" y="{height+30}" fill="white" font-family="sans-serif" font-size="18">{title}</text></svg>', encoding="utf-8")
    return width, height


def build_report(run):
    manifest = load(run / "manifest.json")
    if (run / "suite-manifest.json").is_file():
        suite_manifest = load(run / "suite-manifest.json")
        manifest["suiteSourceHashes"] = suite_manifest["sourceHashes"]
    units = load(run / "unit-results.json") if (run / "unit-results.json").exists() else {"records": [], "successful": False}
    records = [load(p) for p in sorted((run / "cases").glob("*.json"))]
    for record in records:
        source = run / record["screenshot"] if record.get("screenshot") else None
        assertions = record.get("assertions", [])
        if record.get("status") == "PASS" and (not assertions or not all(a.get("passed") is True for a in assertions)):
            record["status"] = "FAIL"
        if (record.get("status") == "PASS" and record.get("evidenceKind") != "backend-api"
                and (source is None or not source.is_file() or not record.get("annotations"))):
            record["assertionStatus"] = "PASS"
            record["status"] = "EVIDENCE_MISSING"
        if source and source.is_file():
            if not record.get("annotations"):
                viewport = record.get("viewport", {})
                record["annotations"] = [{"label": "截图工具重试后的现场，不计通过", "x": 3, "y": 32,
                    "w": max(1, viewport.get("captureWidth", 800) - 6),
                    "h": max(1, viewport.get("captureHeight", 600) - 36)}]
            target = run / "annotated" / (source.stem + ".svg")
            svg_annotation(source, target, record)
            record["annotatedScreenshot"] = str(target.relative_to(run))
            png = target.with_suffix(".png")
            # Rasterize annotations on a separate copy without altering the raw screenshot.
            if sys.platform == "darwin":
                annotations = record.get("annotations", [])
                payload = {"source": str(source), "destination": str(png), "annotations": annotations}
                cache = ROOT / "tests/artifacts/qa-tooling"
                cache.mkdir(parents=True, exist_ok=True)
                binary = cache / "annotate_screenshot"
                swift_source = QA / "annotate_screenshot.swift"
                if not binary.exists() or binary.stat().st_mtime < swift_source.stat().st_mtime:
                    subprocess.run(["swiftc", str(swift_source), "-o", str(binary)], check=True,
                                   capture_output=True, text=True)
                conversion = subprocess.run([str(binary)],
                                            input=json.dumps(payload), capture_output=True, text=True)
                if conversion.returncode == 0 and png.is_file():
                    record["annotatedPng"] = str(png.relative_to(run))
                else:
                    record["annotationPngError"] = conversion.stderr[-1000:]
            record["rawSha256"] = sha(source)
            record["annotationSha256"] = sha(target)
    dump(run / "browser-results.json", records)
    matrix = load(QA / "scenarios.json")
    unit_by_id = {r["id"]: r for r in units["records"]}
    browser_by_id = {r["caseId"]: r for r in records}
    evaluated = []
    for case in matrix:
        result = dict(case)
        if (case["layer"] in ("browser", "external") and case["id"] in browser_by_id
                and not case.get("tests")):
            attempts = [r for r in records if r["caseId"] == case["id"]]
            # Passing a retry cannot erase an earlier failed acceptance step in this run.
            found = next((r for r in attempts if r["status"] in ("FAIL", "ERROR")), browser_by_id[case["id"]])
            result["status"] = found["status"]
            result["attempts"] = len(attempts)
        elif case.get("tests"):
            groups = [[r for key, r in unit_by_id.items() if key.startswith(name) or fnmatch.fnmatch(key, name + "*")] for name in case["tests"]]
            matched = [r for group in groups for r in group]
            result["executedTests"] = [r["id"] for r in matched]
            if not all(groups):
                result["status"] = "MISSING_TEST"
            elif any(r["status"] in ("FAIL", "ERROR", "XPASS") for r in matched):
                result["status"] = "FAIL"
            elif any(r["status"] != "PASS" for r in matched):
                result["status"] = "PARTIAL"
            else:
                result["status"] = "PASS"
            if case.get("layer") == "browser":
                result["layer"] = "unit"
                result["scope"] = "页面模型/渲染或选择器的自动化单测；不是浏览器交互、产品页面截图验收"
        else:
            result["status"] = case.get("plannedStatus", "NOT_RUN")
            if result["status"] == "PASS":
                result["status"] = "NOT_RUN"
        evaluated.append(result)
    dump(run / "coverage.json", evaluated)
    def esc(value):
        return html.escape(str(value))
    counts = Counter(c["status"] for c in evaluated)
    cards = []
    for item in records:
        image = item.get("annotatedPng") or item.get("annotatedScreenshot")
        image_html = f'<a href="{esc(item["screenshot"])}"><img loading="lazy" src="{esc(image)}"></a>' if image else "<p>无页面截图（未伪造）</p>"
        cards.append(f'<article id="{esc(item["caseId"])}"><h3>{esc(item["caseId"])} · {esc(item["title"])} <b>{esc(item["status"])}</b></h3>'
                     f'<p>执行器：{esc(item.get("executor", "browser"))}；时间：{esc(item.get("timestamp", ""))}</p>'
                     + image_html + '<ol>' + ''.join(f'<li>{esc(s)}</li>' for s in item.get("steps", [])) + '</ol>'
                     + '<ul>' + ''.join(f'<li>{"PASS" if a.get("passed") else "FAIL"} — {esc(a["name"])}：{esc(a.get("actual", ""))}</li>' for a in item.get("assertions", [])) + '</ul>'
                     + f'<p>原图 SHA256：<code>{esc(item.get("rawSha256", ""))}</code></p>'
                     + (f'<p>执行服务来源：{esc(item["provenance"]["sourceRunId"])}；运行时 SHA256：<code>{esc(item["provenance"]["runtimeSourceSha256"])}</code>；与报告生成时源码一致：{esc(item["provenance"]["sameAsCurrent"])}</p>' if item.get("provenance") else '')
                     + (f'<pre>{esc(item["error"])}</pre>' if item.get("error") else '') + '</article>')
    rows = ''.join(f'<tr><td>{esc(c["id"])}</td><td>{esc(c["area"])}</td><td>{esc(c["scenario"])}</td><td>{esc(c["status"])}</td><td>{esc(c.get("scope", ""))}</td></tr>' for c in evaluated)
    tests = ''.join(f'<tr><td>{esc(r["id"])}</td><td>{esc(r["status"])}</td><td>{r["durationSeconds"]}</td></tr>' for r in units["records"])
    warnings_text = (run / "logs/unittest.log").read_text(encoding="utf-8", errors="replace") if (run / "logs/unittest.log").exists() else ""
    browser_count = sum(1 for case in evaluated if case.get("layer") == "browser")
    browser_captured = sum(1 for case in evaluated if case.get("layer") == "browser" and case.get("status") == "PASS")
    report = f'''<!doctype html><html lang="zh-CN"><meta charset="utf-8"><title>pi-web-ext 验收证据</title>
<style>body{{font:15px/1.6 system-ui,sans-serif;background:#f4f6fa;color:#172033;margin:0}}main{{max-width:1200px;margin:auto;padding:32px}}h1{{font-size:28px}}h2{{margin-top:36px}}article,section{{background:white;border:1px solid #d8deea;border-radius:10px;padding:20px;margin:16px 0}}article img{{max-width:100%;height:auto;border:1px solid #d8deea}}table{{width:100%;border-collapse:collapse;background:white;font-size:13px}}td,th{{border:1px solid #d8deea;text-align:left;padding:8px;vertical-align:top}}code,pre{{white-space:pre-wrap;overflow-wrap:anywhere}}.notice{{background:#fff5dc;border-left:5px solid #c17b10;padding:16px}}a{{color:#1d4ed8}}b{{color:#9a3412}}</style>
<main><h1>pi-web-ext 验收证据与覆盖缺口</h1><p>{esc(manifest['runId'])} · {esc(manifest['label'])}</p>
<div class="notice">结论：不能据此认定单机或集群能力完整。后端单元/SSE测试、产品页面DOM检查、协议桩RPC和真实Pi API运行明确分层。协议桩不是真实模型；HTTP/DOM检查不代替有截图的浏览器验收。未执行/未实现绝不计入通过。</div>
<section><p>版本：<code>{esc(manifest['gitCommit'])}</code>（{esc(manifest['branch'])}）</p><p>本轮源文件 {len(manifest['sourceHashes'])} 个 SHA256 记录；工作树有未提交修改时以源哈希为准。</p>
<p>自动化：{units.get('testsRun',0)} 项；successful={units.get('successful',False)}。ResourceWarning 出现次数：{warnings_text.count('ResourceWarning:')}（未忽略）。</p><p>场景矩阵：{esc(dict(counts))}。这是已执行测试映射，不是代码行覆盖率或穷举覆盖率。</p><p>浏览器层场景：{browser_captured}/{browser_count} 目前没有产品页面截图 PASS；SSE、DOM/路由或浏览器测试中的 unit PASS 不提升为 browser PASS。</p>
<p><a href="manifest.json">环境与版本</a> · <a href="unit-results.json">逐测试结果</a> · <a href="logs/unittest.log">完整原始日志</a> · <a href="browser-results.json">截图断言记录</a> · <a href="coverage.json">场景矩阵</a></p></section>
<h2>场景覆盖矩阵</h2><table><thead><tr><th>ID</th><th>领域</th><th>场景</th><th>本轮结果</th><th>证据边界</th></tr></thead><tbody>{rows}</tbody></table>
<h2>页面截图与标注</h2><p>点击标注图打开原始截图。红框标注仅表示核验位置，不改写页面内容。原图与标注图分开保存。</p>{''.join(cards)}
<h2>全部自动化测试</h2><table><tr><th>测试 ID</th><th>状态</th><th>秒</th></tr>{tests}</table></main></html>'''
    (run / "report.html").write_text(report, encoding="utf-8")
    current_hashes = fingerprint()
    source_changed = current_hashes != manifest["sourceHashes"]
    changed_files = sorted(key for key in set(current_hashes) | set(manifest["sourceHashes"])
                           if current_hashes.get(key) != manifest["sourceHashes"].get(key))
    dump(run / "summary.json",  {"finishedAt": now(), "testsRun": units.get("testsRun", 0),
         "unitSuccessful": units.get("successful", False),
         "browserStatus": dict(Counter(r["status"] for r in records if r.get("evidenceKind") != "backend-api")),
         "realApiStatus": dict(Counter(r["status"] for r in records if r.get("evidenceKind") == "backend-api")),
         "coverageStatus": dict(counts), "resourceWarningCount": warnings_text.count("ResourceWarning:"),
         "sourceChangedSinceStart": source_changed,
         "changedFilesSinceStart": changed_files,
         "sourceChangedSinceSuite": current_hashes != manifest.get("suiteSourceHashes", manifest["sourceHashes"]),
         "releaseReady": False})
    paths = [p for p in run.rglob("*") if p.is_file() and not any(part in ("state", "work") for part in p.relative_to(run).parts)]
    checksums = {str(p.relative_to(run)): sha(p) for p in sorted(paths) if p.name != "checksums.json"}
    dump(run / "checksums.json", checksums)
    return run / "report.html"


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("action", choices=("init", "suite", "_suite", "report", "serve", "browser", "verify"))
    parser.add_argument("--run", type=Path)
    parser.add_argument("--label", default="UI + protocol acceptance")
    parser.add_argument("--port", type=int, default=8280)
    parser.add_argument("--pi", default=str(Path.home() / ".local/bin/pi"))
    parser.add_argument("--space-id", type=int)
    parser.add_argument("--page-label", default="p3")
    parser.add_argument("--fixture-url")
    parser.add_argument("--real-url")
    parser.add_argument("--no-screenshots", action="store_true", help="DOM-only diagnosis; never counts as visual PASS")
    args = parser.parse_args()
    if args.action == "init":
        print(init(args.label))
        return 0
    if args.run is None or not (args.run / "manifest.json").is_file():
        parser.error("--run must refer to an initialized evidence run")
    if args.action == "verify":
        if not (args.run / "checksums.json").is_file():
            parser.error("report must generate checksums.json first")
        expected = load(args.run / "checksums.json")
        invalid = [name for name, digest in expected.items()
                   if not (args.run / name).is_file() or sha(args.run / name) != digest]
        print(json.dumps({"checkedFiles": len(expected), "invalid": invalid}, ensure_ascii=False))
        return 1 if invalid else 0
    if args.action == "browser":
        if args.space_id is None or not args.fixture_url:
            parser.error("browser needs --space-id and --fixture-url from observed browser/server state")
        data = {"spaceId": args.space_id, "pageLabel": args.page_label, "run": str(args.run),
                "fixtureUrl": args.fixture_url, "realUrl": args.real_url,
                "captureScreenshots": not args.no_screenshots}
        script = "globalThis.__qaInput = " + json.dumps(data) + ";\n" + (QA / "browser_acceptance.mjs").read_text(encoding="utf-8")
        name = datetime.now().strftime("browser-%H%M%S") + "-" + uuid.uuid4().hex[:6]
        with (args.run / "logs" / (name + ".log")).open("x", encoding="utf-8") as log:
            process = subprocess.run(["ego-browser", "nodejs"], input=script, text=True,
                                     stdout=log, stderr=subprocess.STDOUT, timeout=600)
        build_report(args.run)
        print(str(args.run / "logs" / (name + ".log")))
        return process.returncode
    if args.action == "serve":
        env = dict(os.environ)
        fixture = [sys.executable, str(QA / "serve_fixture.py"), "--run", str(args.run), "--port", str(args.port)]
        real = [sys.executable, str(ROOT / "runtime/scheduler.py"), "--mode", "local", "--pi", args.pi,
                "--workers", "1", "--port", str(args.port + 1), "--state-dir", str(args.run / "state/real"),
                "--workdir", str(args.run / "work"), "--allow-no-isolation"]
        processes = []
        handles = []
        try:
            for name, command in (("fixture", fixture), ("real-pi", real)):
                handle = (args.run / "logs" / (name + "-server.log")).open("x", encoding="utf-8")
                handles.append(handle)
                processes.append(subprocess.Popen(command, stdout=handle, stderr=subprocess.STDOUT, env=env))
            dump(args.run / "servers.json", {"fixtureUrl": f"http://127.0.0.1:{args.port}",
                 "realUrl": f"http://127.0.0.1:{args.port+1}", "pids": [p.pid for p in processes]})
            print(json.dumps(load(args.run / "servers.json")), flush=True)
            while all(p.poll() is None for p in processes):
                time.sleep(1)
            return 1
        except KeyboardInterrupt:
            return 0
        finally:
            for process in processes:
                if process.poll() is None:
                    process.terminate()
                try:
                    process.wait(timeout=8)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait()
            for handle in handles:
                handle.close()
    if args.action == "suite":
        code = run_suite(args.run)
        build_report(args.run)
        return code
    if args.action == "_suite":
        return suite_worker(args.run)
    print(build_report(args.run))
    return 0


if __name__ == "__main__":
    sys.exit(main())
