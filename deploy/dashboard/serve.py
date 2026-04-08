#!/usr/bin/env python3
"""
zeptort dashboard proxy server.

Serves index.html and proxies /api/* requests to the local zeptort daemon
on 127.0.0.1:9090, eliminating browser CORS issues without needing any
daemon-side changes.

Read-only API mapping:
    GET  /api/ping    -> http://127.0.0.1:9090/ping
    GET  /api/agents  -> http://127.0.0.1:9090/agents/external
    GET  /api/audit   -> http://127.0.0.1:9090/journal/verify

Action API (drives the chaos-monkey demo from UI buttons):
    POST /api/action/spawn        -> `zeptort run` the demo agent
    POST /api/action/kill-child   -> SIGKILL the current supervised child pid
    POST /api/action/rapid-fire   -> SIGKILL 5 times in rapid succession
    POST /api/action/kill-daemon  -> hard-kill zeptort + respawn
    POST /api/action/halt         -> proxy to daemon /agents/external/.../halt

All actions are hardcoded against AGENT_NAME to keep a stray click from
affecting other supervised processes on the host.

Run:
    ./serve.py             # bind 0.0.0.0:8080
    ./serve.py 9999        # custom port
    ./serve.py 9999 .      # custom port + serve dir

Stops cleanly on Ctrl-C.
"""

import http.server
import json
import os
import shutil
import signal
import socketserver
import subprocess
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

DAEMON_BASE = "http://127.0.0.1:9090"
DEFAULT_PORT = 8080

# The demo agent is hardcoded. Action buttons only ever touch this name,
# so a stray click can't kill or halt an unrelated supervised process.
AGENT_NAME = "chaos-monkey-demo"

# Where the daemon config lives on Mac (same default used by chaos-monkey.sh).
# Override with ZEPTORT_CONFIG in the environment.
ZEPTORT_CONFIG = os.environ.get(
    "ZEPTORT_CONFIG",
    str(Path.home() / ".zeptort" / "zeptort.toml"),
)

API_ROUTES = {
    "/api/ping": "/ping",
    "/api/agents": "/agents/external",
    "/api/audit": "/journal/verify",
}


class ReuseAddrThreadingServer(socketserver.ThreadingTCPServer):
    """ThreadingTCPServer with SO_REUSEADDR set BEFORE bind.

    `allow_reuse_address` must be a class attribute, not an instance
    attribute, because `__init__` calls `server_bind` which checks the
    class attribute. Without this, restarting the server after a kill
    fails for ~60s while the previous socket sits in TIME_WAIT.

    `daemon_threads = True` also matters here — each action POST runs in
    a worker thread so a 3-second rapid-fire doesn't block the 250ms
    polling from the dashboard.
    """

    allow_reuse_address = True
    daemon_threads = True


class DashboardHandler(http.server.SimpleHTTPRequestHandler):
    """Static file server with /api/* proxy + action endpoints."""

    # ----- GET: static files + read-only proxy -------------------------

    def do_GET(self):  # noqa: N802 — required name from base class
        if self.path in API_ROUTES:
            self._proxy_get(API_ROUTES[self.path])
            return
        super().do_GET()

    # ----- POST: action endpoints --------------------------------------

    def do_POST(self):  # noqa: N802 — required name from base class
        actions = {
            "/api/action/spawn": self._action_spawn,
            "/api/action/kill-child": self._action_kill_child,
            "/api/action/rapid-fire": self._action_rapid_fire,
            "/api/action/kill-daemon": self._action_kill_daemon,
            "/api/action/halt": self._action_halt,
        }
        handler = actions.get(self.path)
        if handler is None:
            self._respond_json(404, {"error": "unknown action", "path": self.path})
            return
        try:
            result = handler()
        except Exception as e:  # noqa: BLE001 — dashboard is best-effort
            self._respond_json(500, {"error": "handler_failed", "detail": str(e)})
            return
        status = result.pop("_status", 200)
        self._respond_json(status, result)

    # ----- action handlers ---------------------------------------------

    def _action_spawn(self) -> dict:
        """Spawn the demo agent if it isn't already supervised."""
        zeptort = shutil.which("zeptort") or str(Path.home() / ".local" / "bin" / "zeptort")
        if not Path(zeptort).exists():
            return {"_status": 500, "error": "zeptort binary not found"}
        cmd = [
            zeptort, "run",
            "--name", AGENT_NAME,
            "--restart", "always",
            "--max-restarts", "10",
            "--", "/bin/sleep", "300",
        ]
        proc = subprocess.run(cmd, capture_output=True, text=True, timeout=5)
        if proc.returncode != 0:
            # Already-running is the common failure — surface it as 409.
            stderr = (proc.stderr or proc.stdout).strip()
            is_conflict = "already" in stderr.lower() or "conflict" in stderr.lower()
            return {
                "_status": 409 if is_conflict else 500,
                "ok": False,
                "stderr": stderr,
            }
        return {"ok": True, "stdout": proc.stdout.strip()}

    def _action_kill_child(self) -> dict:
        """SIGKILL the current supervised child pid for AGENT_NAME."""
        pid = self._current_child_pid()
        if pid is None:
            return {"_status": 409, "ok": False, "reason": "no live child pid"}
        try:
            os.kill(pid, signal.SIGKILL)
        except ProcessLookupError:
            return {"_status": 410, "ok": False, "reason": f"pid {pid} already gone"}
        except PermissionError:
            return {"_status": 500, "ok": False, "reason": f"cannot kill pid {pid}: permission denied"}
        return {"ok": True, "killed_pid": pid}

    def _action_rapid_fire(self) -> dict:
        """Kill the child 5 times in rapid succession — mirrors Act 3."""
        killed = []
        skipped = []
        for round_num in range(1, 6):
            # Wait for a live pid to appear (supervisor may still be in backoff).
            pid = None
            for _ in range(6):
                pid = self._current_child_pid()
                if pid is not None:
                    break
                time.sleep(0.25)
            if pid is None:
                skipped.append(round_num)
                continue
            try:
                os.kill(pid, signal.SIGKILL)
                killed.append({"round": round_num, "pid": pid})
            except ProcessLookupError:
                skipped.append(round_num)
                continue
            # Same 0.5s delay as chaos-monkey.sh to let the supervisor respawn.
            time.sleep(0.5)
        return {"ok": True, "killed": killed, "skipped": skipped}

    def _action_kill_daemon(self) -> dict:
        """SIGKILL zeptort itself, then relaunch it in the background."""
        try:
            out = subprocess.run(
                ["pgrep", "-x", "zeptort"], capture_output=True, text=True, timeout=3,
            )
        except FileNotFoundError:
            return {"_status": 500, "error": "pgrep not found"}
        pids = [int(p) for p in out.stdout.strip().split() if p.isdigit()]
        if not pids:
            return {"_status": 409, "ok": False, "reason": "no running zeptort daemon"}
        daemon_pid = pids[0]
        try:
            os.kill(daemon_pid, signal.SIGKILL)
        except ProcessLookupError:
            pass

        # Relaunch the daemon detached. Logs go to /tmp so the dashboard
        # process isn't responsible for draining them.
        zeptort = shutil.which("zeptort") or str(Path.home() / ".local" / "bin" / "zeptort")
        if not Path(zeptort).exists():
            return {"_status": 500, "error": "zeptort binary not found for respawn"}
        log_path = "/tmp/zeptort-dashboard-daemon.log"
        log_fd = os.open(log_path, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o644)
        try:
            subprocess.Popen(
                [zeptort, "daemon", "--config", ZEPTORT_CONFIG],
                stdout=log_fd,
                stderr=log_fd,
                stdin=subprocess.DEVNULL,
                start_new_session=True,
            )
        finally:
            os.close(log_fd)

        # Wait up to 30s for the daemon to come back up. Recovery sweep
        # respawns block HTTP startup so this can legitimately take a
        # few seconds on a dirty registry.
        deadline = time.time() + 30
        while time.time() < deadline:
            try:
                with urllib.request.urlopen(DAEMON_BASE + "/ping", timeout=0.5) as resp:
                    if resp.status == 200:
                        return {
                            "ok": True,
                            "killed_daemon_pid": daemon_pid,
                            "ready_after_ms": int((time.time() - (deadline - 30)) * 1000),
                        }
            except Exception:  # noqa: BLE001
                pass
            time.sleep(0.5)
        return {
            "_status": 504,
            "ok": False,
            "reason": "daemon did not return within 30s",
            "log_path": log_path,
        }

    def _action_halt(self) -> dict:
        """Graceful halt — proxies to the daemon's halt endpoint."""
        url = f"{DAEMON_BASE}/agents/external/{AGENT_NAME}/halt"
        req = urllib.request.Request(url, method="POST")
        try:
            with urllib.request.urlopen(req, timeout=3) as resp:
                body = resp.read().decode("utf-8", "replace")
                return {"ok": True, "daemon_response": json.loads(body) if body else {}}
        except urllib.error.HTTPError as e:
            return {"_status": e.code, "ok": False, "reason": e.reason}
        except urllib.error.URLError as e:
            return {"_status": 503, "ok": False, "reason": f"daemon unreachable: {e}"}

    # ----- helpers -----------------------------------------------------

    def _current_child_pid(self) -> int | None:
        """Read the current supervised child pid for AGENT_NAME from the daemon.

        Returns None if the agent isn't in the registry, isn't running,
        or the pid field is missing / zero.
        """
        try:
            with urllib.request.urlopen(DAEMON_BASE + "/agents/external", timeout=1) as resp:
                agents = json.loads(resp.read().decode("utf-8", "replace"))
        except Exception:  # noqa: BLE001
            return None
        for a in agents:
            if a.get("name") != AGENT_NAME:
                continue
            if a.get("state") != "running":
                return None
            pid = a.get("pid")
            if isinstance(pid, int) and pid > 0:
                return pid
            return None
        return None

    def _proxy_get(self, daemon_path: str) -> None:
        url = DAEMON_BASE + daemon_path
        try:
            with urllib.request.urlopen(url, timeout=2) as resp:
                body = resp.read()
                self.send_response(resp.status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Cache-Control", "no-store")
                self.send_header("Access-Control-Allow-Origin", "*")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
        except urllib.error.URLError as e:
            msg = f'{{"error":"daemon unreachable","detail":"{e}"}}'.encode()
            self.send_response(503)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(msg)))
            self.end_headers()
            self.wfile.write(msg)

    def _respond_json(self, status: int, payload: dict) -> None:
        body = json.dumps(payload).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Cache-Control", "no-store")
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, format, *args):  # noqa: A002
        # Quieter than the default — show timestamp + path only on non-200
        # so the demo terminal doesn't get spammed by 250ms polls.
        try:
            code = int(args[1])
            if code >= 400:
                sys.stderr.write(
                    f"{self.log_date_time_string()} {self.command} {self.path} {code}\n"
                )
        except (IndexError, ValueError):
            pass


def main() -> int:
    args = sys.argv[1:]
    port = int(args[0]) if args else DEFAULT_PORT
    serve_dir = Path(args[1]) if len(args) > 1 else Path(__file__).resolve().parent

    os.chdir(serve_dir)

    print(f"zeptort dashboard")
    print(f"  serving:   {serve_dir}")
    print(f"  proxying:  /api/* -> {DAEMON_BASE}")
    print(f"  agent:     {AGENT_NAME} (actions hardcoded to this name)")
    print(f"  config:    {ZEPTORT_CONFIG}")
    print(f"  listening: http://0.0.0.0:{port}/")
    print(f"  open in browser: http://<this-host>:{port}/")
    print()

    with ReuseAddrThreadingServer(("0.0.0.0", port), DashboardHandler) as httpd:
        try:
            httpd.serve_forever()
        except KeyboardInterrupt:
            print("\nbye")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
