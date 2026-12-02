from __future__ import annotations

import argparse
import json
import os
import queue
import threading
import time
import webbrowser
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any, Optional
from urllib.parse import urlparse

from .devices import VIRTUAL_DEVICES
from .kernel import CaptureKernel
from .model import RunConfig
from .signals import Signal, SignalBus

WEB_DIR = Path(__file__).resolve().parent / "web"
STATIC_FILES = {
    "/": ("index.html", "text/html; charset=utf-8"),
    "/index.html": ("index.html", "text/html; charset=utf-8"),
    "/app.js": ("app.js", "text/javascript; charset=utf-8"),
    "/styles.css": ("styles.css", "text/css; charset=utf-8"),
}


class PanelServer:
    def __init__(self, host: str = "127.0.0.1", port: int = 8765) -> None:
        self.host = host
        self.port = port
        self.bus = SignalBus()
        self.kernel: Optional[CaptureKernel] = None
        self.kernel_lock = threading.RLock()
        self._clients_lock = threading.Lock()
        self._clients: set[queue.Queue[Signal]] = set()
        self.httpd = ThreadingHTTPServer((host, port), PanelHandler)
        self.httpd.panel = self  # type: ignore[attr-defined]
        self._unsubscribe = self.bus.subscribe(self._broadcast)

    @property
    def actual_port(self) -> int:
        return self.httpd.server_address[1]

    def start_background(self) -> threading.Thread:
        thread = threading.Thread(target=self.httpd.serve_forever, name="vcapture-panel-http", daemon=True)
        thread.start()
        return thread

    def serve_forever(self) -> None:
        self.httpd.serve_forever()

    def shutdown(self) -> None:
        try:
            with self.kernel_lock:
                if self.kernel is not None and self.kernel.state in {"running", "starting", "stopping"}:
                    self.kernel.stop(timeout=5.0)
        finally:
            self._unsubscribe()
            self.httpd.shutdown()
            self.httpd.server_close()

    def add_client(self) -> queue.Queue[Signal]:
        client: queue.Queue[Signal] = queue.Queue(maxsize=256)
        with self._clients_lock:
            self._clients.add(client)
        return client

    def remove_client(self, client: queue.Queue[Signal]) -> None:
        with self._clients_lock:
            self._clients.discard(client)

    def _broadcast(self, signal: Signal) -> None:
        with self._clients_lock:
            clients = list(self._clients)
        for client in clients:
            try:
                client.put_nowait(signal)
            except queue.Full:
                try:
                    client.get_nowait()
                    client.put_nowait(signal)
                except (queue.Empty, queue.Full):
                    pass

    def status(self) -> dict[str, Any]:
        with self.kernel_lock:
            if self.kernel is None:
                return {
                    "state": "idle",
                    "devices": [device.__dict__ for device in VIRTUAL_DEVICES],
                    "kernel": None,
                }
            snapshot = self.kernel.snapshot()
            snapshot["devices"] = [device.__dict__ for device in VIRTUAL_DEVICES]
            return snapshot

    def start_capture(self, body: dict[str, Any]) -> dict[str, Any]:
        allowed = {
            "device_id", "rhythm", "slow_render_ms", "preview_queue_max",
            "drop_budget_per_second", "drop_burst", "max_leases",
            "retention_mode", "enable_recording", "weight_mode",
            "consumer_release_lag_ms", "copy_pool_slots", "device_slots",
            "capture_wait_ms", "stop_after_video", "stop_delay_ms",
        }
        kwargs = {key: value for key, value in body.items() if key in allowed}
        if "device_id" not in kwargs:
            kwargs["device_id"] = "label-320"
        if "rhythm" not in kwargs:
            kwargs["rhythm"] = "jitter"
        if "weight_mode" not in kwargs and "retention_mode" not in kwargs:
            kwargs["weight_mode"] = "auto"
        output_root = body.get("output_root") or str(Path.cwd() / "runtime_outputs" / "panel")
        run_id = body.get("run_id") or f"panel-{time.strftime('%Y%m%d-%H%M%S')}-{os.getpid()}"
        config = RunConfig(output_root=output_root, run_id=run_id, **kwargs)
        kernel = CaptureKernel(config, bus=self.bus)
        with self.kernel_lock:
            if self.kernel is not None and self.kernel.state in {"starting", "running", "stopping"}:
                raise RuntimeError("capture is already active; stop it before starting another session")
            self.kernel = kernel
        kernel.start()
        snapshot = kernel.snapshot()
        if snapshot["device_runtime"].get("head_blocked_total"):
            self.bus.publish(
                "anomaly",
                {
                    "code": "callback_head_blocked",
                    "severity": "warn",
                    "message": "producer crossed into the next callback; device blocks were retained",
                    "detail": snapshot["device_runtime"]["head_blocked"],
                },
            )
        return {"ok": True, "status": snapshot}

    def stop_capture(self) -> dict[str, Any]:
        with self.kernel_lock:
            kernel = self.kernel
        if kernel is None:
            return {"ok": True, "report": None, "status": self.status()}
        report = kernel.stop(timeout=10.0)
        return {"ok": bool(report.get("ok")), "report": report, "status": kernel.snapshot()}


class PanelHandler(BaseHTTPRequestHandler):
    server: ThreadingHTTPServer

    def log_message(self, fmt: str, *args: Any) -> None:
        return

    @property
    def panel(self) -> PanelServer:
        return self.server.panel  # type: ignore[attr-defined]

    def _send_json(self, payload: Any, status: int = 200) -> None:
        body = json.dumps(payload, ensure_ascii=False, default=str).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)

    def _send_file(self, filename: str, content_type: str) -> None:
        path = WEB_DIR / filename
        if not path.exists():
            self._send_json({"ok": False, "error": f"missing web asset {filename}"}, 404)
            return
        body = path.read_bytes()
        self.send_response(200)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-cache")
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self) -> None:  # noqa: N802
        path = urlparse(self.path).path
        if path in STATIC_FILES:
            filename, content_type = STATIC_FILES[path]
            self._send_file(filename, content_type)
            return
        if path == "/api/devices":
            self._send_json({"devices": [device.__dict__ for device in VIRTUAL_DEVICES]})
            return
        if path == "/api/status":
            self._send_json(self.panel.status())
            return
        if path == "/api/preview/latest":
            with self.panel.kernel_lock:
                kernel = self.panel.kernel
                preview = kernel.latest_preview_dict() if kernel else None
            if preview is None:
                self._send_json({"ok": False, "error": "no preview frame yet"}, 404)
            else:
                self._send_json({"ok": True, "preview": preview})
            return
        if path == "/api/events":
            self._serve_sse()
            return
        self._send_json({"ok": False, "error": "not found", "path": path}, 404)

    def do_POST(self) -> None:  # noqa: N802
        path = urlparse(self.path).path
        try:
            length = int(self.headers.get("Content-Length", "0"))
            raw = self.rfile.read(length) if length else b"{}"
            body = json.loads(raw.decode("utf-8") or "{}")
            if not isinstance(body, dict):
                raise ValueError("JSON body must be an object")
        except Exception as exc:
            self._send_json({"ok": False, "error": f"invalid JSON: {exc}"}, 400)
            return

        try:
            if path == "/api/start":
                result = self.panel.start_capture(body)
                self._send_json(result, 200)
            elif path == "/api/stop":
                result = self.panel.stop_capture()
                self._send_json(result, 200)
            else:
                self._send_json({"ok": False, "error": "not found", "path": path}, 404)
        except Exception as exc:
            error = f"{type(exc).__name__}: {exc}"
            self.panel.bus.publish("control_failed", {"endpoint": path, "error": error})
            self._send_json({"ok": False, "error": error}, 500)

    def _serve_sse(self) -> None:
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream; charset=utf-8")
        self.send_header("Cache-Control", "no-cache")
        self.send_header("Connection", "keep-alive")
        self.send_header("X-Accel-Buffering", "no")
        self.end_headers()
        client = self.panel.add_client()
        try:
            self.wfile.write(b"retry: 1000\n\n")
            self.wfile.flush()
            while True:
                try:
                    signal = client.get(timeout=15.0)
                except queue.Empty:
                    self.wfile.write(b": heartbeat\n\n")
                    self.wfile.flush()
                    continue
                payload = json.dumps(
                    {"id": signal.id, "ns": signal.ns, "payload": signal.payload},
                    ensure_ascii=False,
                    default=str,
                )
                event = signal.type.replace("\n", "_")
                self.wfile.write(f"event: {event}\n".encode("utf-8"))
                for line in payload.splitlines() or [payload]:
                    self.wfile.write(f"data: {line}\n".encode("utf-8"))
                self.wfile.write(b"\n")
                self.wfile.flush()
        except (BrokenPipeError, ConnectionResetError, ConnectionAbortedError, OSError):
            pass
        finally:
            self.panel.remove_client(client)


def main(argv: Optional[list[str]] = None) -> int:
    parser = argparse.ArgumentParser(description="Virtual capture broadcast signal panel")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8765)
    parser.add_argument("--no-browser", action="store_true")
    args = parser.parse_args(argv)

    server = PanelServer(args.host, args.port)
    url = f"http://{args.host}:{server.actual_port}/"
    print(f"Virtual capture panel: {url}")
    print("Start capture from the browser; Ctrl+C stops the server and active capture.")
    if not args.no_browser:
        try:
            webbrowser.open(url)
        except Exception:
            pass
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.shutdown()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
