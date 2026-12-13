#!/usr/bin/env python3
"""Isolated QA server: real product HTTP/UI with explicitly labelled simulated RPC."""
import argparse
import importlib.util
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
spec = importlib.util.spec_from_file_location("qa_server_scheduler", ROOT / "runtime/scheduler.py")
module = importlib.util.module_from_spec(spec)
sys.modules[spec.name] = module
spec.loader.exec_module(module)


class FixtureScheduler(module.Scheduler):
    def _pi_command(self, task):
        # The fixture is a protocol test double, not a production sandbox test.
        command = [sys.executable, str(HERE / "fixture_pi.py"), "--session-dir", task.session_dir]
        if task.parent_task_id:
            command += ["--session", task.session_file]
        return command


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--run", type=Path, required=True)
    parser.add_argument("--port", type=int, required=True)
    args = parser.parse_args()
    sch = FixtureScheduler(sys.executable, str(args.run / "state/fixture"), 1,
                           str(args.run / "work"), mode=module.MODE_LOCAL)
    module.STATE.update({"scheduler": sch, "host": "127.0.0.1", "canonical_host": "", "pi_path": sys.executable})
    sch._dispatcher.start()
    server = module.ThreadingHTTPServer(("127.0.0.1", args.port), module.HttpHandler)
    print("QA FIXTURE: simulated RPC; do not count as real Pi E2E", flush=True)
    try:
        server.serve_forever()
    finally:
        sch.shutdown()
        server.server_close()
