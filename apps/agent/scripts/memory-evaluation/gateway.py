"""In-memory API credentials. No API credentials in Compose, arguments or logs."""
import http.client
import json
import math
import os
import socketserver
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

legacy = os.getenv("GROUP") == "legacy"
lock = threading.Lock()
tokens = {}
counts = {"embedding": 0, "chat": 0}
limit = {"embedding": 40, "chat": 6}
control = "/tmp/credentials.sock"


class Control(socketserver.StreamRequestHandler):
    def handle(self):
        data = json.loads(self.rfile.readline())
        with lock:
            for name in counts:
                if name in data:
                    tokens[name] = data[name]
                if name + "_limit" in data:
                    limit[name] = int(data[name + "_limit"])
            self.wfile.write(json.dumps(dict(calls=counts, limits=limit,
                loaded=[k for k in tokens if tokens[k]])).encode())


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def send(self, status, data):
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        self.send(200 if self.path == "/health" else 404, b'{}')

    def do_POST(self):
        try:
            self.route()
        except Exception as exc:
            print("gateway error", type(exc).__name__, flush=True)
            self.send(502, b'{"error":"Invalid upstream response"}')

    def route(self):
        body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        if self.path == "/v1/embeddings" and body.get("model") == "BAAI/bge-m3":
            kind = "embedding"
            host, path = "api.siliconflow.cn", "/v1/embeddings"
            if body.get("dimensions", 1024) != 1024:
                return self.send(400, b'{}')
            body = dict(model="BAAI/bge-m3", input=body["input"], encoding_format="float")
        elif legacy and self.path == "/v1/chat/completions" and body.get("model") == "deepseek-flash":
            kind = "chat"
            host, path = "api.deepseek.com", "/chat/completions"
            body["thinking"] = {"type": "disabled"}
            body.pop("reasoning_effort", None)
        else:
            return self.send(404, b'{}')
        with lock:
            if not tokens.get(kind) or counts[kind] >= limit[kind]:
                return self.send(403, b'{"error":"Provider not enabled or request budget exhausted"}')
            counts[kind] += 1
            credential = tokens[kind]
        conn = http.client.HTTPSConnection(host, timeout=25 if kind == "embedding" else 90)
        try:
            conn.request("POST", path, json.dumps(body).encode(), {
                "Authorization": "Bearer " + credential, "Content-Type": "application/json",
            })
            response = conn.getresponse()
            print(kind, response.status, flush=True)
            if response.status != 200:
                return self.send(response.status, b'{"error":"Provider rejected request"}')
            if kind == "chat" and body.get("stream"):
                self.send_response(200)
                self.send_header("Content-Type", "text/event-stream")
                self.end_headers()
                for line in response:
                    self.wfile.write(line)
                return
            raw = response.read()
            result = json.loads(raw)
            if kind == "embedding":
                vectors = result["data"]
                if (not vectors or result.get("model", body["model"]) != body["model"]
                        or any(len(x["embedding"]) != 1024 or not all(map(math.isfinite, x["embedding"])) for x in vectors)):
                    return self.send(502, b'{"error":"Unexpected embedding result"}')
            print(kind, "tokens", result.get("usage", {}).get("total_tokens"), flush=True)
            self.send(200, raw)
        finally:
            conn.close()


Path(control).unlink(missing_ok=True)
with socketserver.UnixStreamServer(control, Control) as srv:
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    ThreadingHTTPServer(("0.0.0.0", 8080), Handler).serve_forever()
