"""Minimal HTTP health server for k8s liveness/readiness probes."""
import threading
from http.server import HTTPServer, BaseHTTPRequestHandler

_healthy = threading.Event()
_healthy.set()


def set_unhealthy() -> None:
    _healthy.clear()


class _HealthHandler(BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path == "/healthz":
            if _healthy.is_set():
                self.send_response(200)
            else:
                self.send_response(503)
            self.send_header("Content-Type", "text/plain")
            self.end_headers()
            self.wfile.write(b"ok" if _healthy.is_set() else b"unhealthy")
        else:
            self.send_response(404)
            self.end_headers()

    def log_message(self, *args):  # noqa: ARG002
        pass


def start_health_server(port: int = 8080) -> None:
    srv = HTTPServer(("", port), _HealthHandler)
    t = threading.Thread(target=srv.serve_forever, daemon=True)
    t.start()
