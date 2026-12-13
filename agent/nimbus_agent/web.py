"""Read-only incident and dashboard endpoint secured by mutual TLS."""

import json
import mimetypes
import ssl
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import unquote, urlsplit

from .client import ApiError


class TlsServer(ThreadingHTTPServer):
    daemon_threads = True

    def __init__(self, address, handler, context):
        self.context = context
        super().__init__(address, handler)

    def get_request(self):
        sock, address = super().get_request()
        try:
            sock.settimeout(8)
            return self.context.wrap_socket(sock, server_side=True, do_handshake_on_connect=False), address
        except OSError:
            sock.close()
            raise


def dashboard_server(listen, ca, cert, key, readers, observations, journal, dashboard_dir=None):
    host, port = listen.rsplit(":", 1)
    allowed = frozenset(readers)
    if not allowed:
        raise ValueError("at least one dashboard reader identity is required")
    root = Path(dashboard_dir).resolve() if dashboard_dir else None
    if root and not (root / "index.html").is_file():
        raise ValueError("build the dashboard before starting the agent")
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.minimum_version = ssl.TLSVersion.TLSv1_3
    context.load_verify_locations(cafile=ca)
    context.load_cert_chain(cert, key)
    context.verify_mode = ssl.CERT_REQUIRED

    class Handler(BaseHTTPRequestHandler):
        def handle(self):
            try:
                super().handle()
            except (ConnectionResetError, BrokenPipeError):
                pass

        def log_message(self, format, *args):
            pass

        def do_GET(self):
            names = self.connection.getpeercert().get("subjectAltName", [])
            if not any(kind == "DNS" and name in allowed for kind, name in names):
                self.reply(403, {"error": "Dashboard reader certificate required"})
                return
            target = urlsplit(self.path)
            if target.path == "/v1/incidents":
                self.reply(200, {"items": journal.list()})
            elif target.path in observations.read_paths:
                try:
                    payload = observations.read(target.path + ("?" + target.query if target.query else ""))
                except ApiError as error:
                    self.reply(400 if error.status == 400 else 502, {"error": "Telemetry query unavailable"})
                    return
                self.reply(200, payload)
            elif root and (target.path == "/" or target.path.startswith("/assets/")):
                relative = "index.html" if target.path == "/" else unquote(target.path[1:])
                asset = (root / relative).resolve()
                if not asset.is_relative_to(root) or not asset.is_file():
                    self.reply(404, {"error": "Page not found"})
                    return
                content_type = mimetypes.guess_type(asset.name)[0] or "application/octet-stream"
                self.send(200, asset.read_bytes(), content_type)
            else:
                self.reply(404, {"error": "Page not found"})

        def reply(self, status, payload):
            self.send(status, json.dumps(payload, ensure_ascii=True).encode(), "application/json")

        def send(self, status, payload, content_type):
            self.send_response(status)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(payload)))
            self.send_header("Cache-Control", "no-store")
            self.send_header("X-Content-Type-Options", "nosniff")
            self.send_header("Content-Security-Policy", "default-src 'self'; object-src 'none'; frame-ancestors 'none'")
            self.end_headers()
            try:
                self.wfile.write(payload)
            except OSError:
                pass

    return TlsServer((host, int(port)), Handler, context)
