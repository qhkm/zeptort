#!/usr/bin/env python3
"""
zeptort dashboard proxy server.

Serves index.html and proxies /api/* requests to the local zeptort daemon
on 127.0.0.1:9090, eliminating browser CORS issues without needing any
daemon-side changes.

API mapping:
    /api/ping    -> http://127.0.0.1:9090/ping
    /api/agents  -> http://127.0.0.1:9090/agents/external
    /api/audit   -> http://127.0.0.1:9090/journal/verify

Run:
    ./serve.py             # bind 0.0.0.0:8080
    ./serve.py 9999        # custom port
    ./serve.py 9999 .      # custom port + serve dir

Stops cleanly on Ctrl-C.
"""

import http.server
import os
import socketserver
import sys
import urllib.error
import urllib.request
from pathlib import Path

DAEMON_BASE = "http://127.0.0.1:9090"
DEFAULT_PORT = 8080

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
    """

    allow_reuse_address = True
    daemon_threads = True


class DashboardHandler(http.server.SimpleHTTPRequestHandler):
    """Static file server with /api/* proxy passthrough to the daemon."""

    def do_GET(self):  # noqa: N802 — required name from base class
        # Proxy any /api/* path to the daemon
        if self.path in API_ROUTES:
            self._proxy(API_ROUTES[self.path])
            return

        # Default: serve files from the directory we were started in
        super().do_GET()

    def _proxy(self, daemon_path: str) -> None:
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
            # Daemon down or unreachable — return 503 so the dashboard's
            # ping path can detect it and trigger the DAEMON DOWN overlay.
            msg = f'{{"error":"daemon unreachable","detail":"{e}"}}'.encode()
            self.send_response(503)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(msg)))
            self.end_headers()
            self.wfile.write(msg)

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
    print(f"  listening: http://0.0.0.0:{port}/")
    print(f"  open in browser: http://<this-host>:{port}/")
    print()

    # ReuseAddrThreadingServer enables SO_REUSEADDR before bind, so a
    # crash-restart cycle isn't blocked by TIME_WAIT.
    with ReuseAddrThreadingServer(("0.0.0.0", port), DashboardHandler) as httpd:
        try:
            httpd.serve_forever()
        except KeyboardInterrupt:
            print("\nbye")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
