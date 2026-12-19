#!/usr/bin/env python3
"""Counting HTTP proxy for bench/commit_growth.sh: forwards to the local stack and counts requests.

:9100 -> RustFS :9300 and :9181 -> iceberg REST :8381. `GET /__counts` on :9100 returns the counts
since the last call as JSON and resets them. Local use only.
"""
import collections
import http.client
import json
import re
import resource
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

COUNTS = collections.Counter()
LOCK = threading.Lock()


def kind(port, method, path):
    path = path.split("?")[0]
    if port == 9181:
        if re.search(r"/tables/[^/]+$", path):
            return {"GET": "catalog load table", "POST": "catalog commit"}.get(method, f"catalog {method}")
        return f"catalog other {method}"
    if path.endswith(".metadata.json"):
        what = "metadata.json"
    elif "/snap-" in path:
        what = "manifest list"
    elif path.endswith(".avro"):
        what = "manifest"
    elif path.endswith(".parquet"):
        what = "parquet"
    else:
        what = "source object"
    return f"s3 {method} {what}"


class Proxy(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    disable_nagle_algorithm = True

    def forward(self):
        port = self.server.server_address[1]
        if self.path == "/__counts":
            with LOCK:
                body = json.dumps(dict(sorted(COUNTS.items()))).encode()
                COUNTS.clear()
            return self.reply(200, [("Content-Type", "application/json")], body)
        assert "chunked" not in self.headers.get("Transfer-Encoding", ""), "chunked upload not supported"
        body = self.rfile.read(int(self.headers.get("Content-Length", 0)))
        with LOCK:
            COUNTS[kind(port, self.command, self.path)] += 1
        # The Host header is forwarded as is: the SigV4 signature covers it.
        conn = http.client.HTTPConnection("127.0.0.1", self.server.backend)
        conn.putrequest(self.command, self.path, skip_host=True, skip_accept_encoding=True)
        for k, v in self.headers.items():
            conn.putheader(k, v)
        conn.endheaders(body or None)
        r = conn.getresponse()
        data = r.read()
        conn.close()
        drop = {"connection", "transfer-encoding"} | (set() if self.command == "HEAD" else {"content-length"})
        self.reply(r.status, [(k, v) for k, v in r.getheaders() if k.lower() not in drop], data)

    def reply(self, status, headers, body):
        self.send_response_only(status)
        for k, v in headers:
            self.send_header(k, v)
        if self.command != "HEAD":
            self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    do_GET = do_PUT = do_POST = do_HEAD = do_DELETE = forward

    def log_message(self, *args):
        pass


class Server(ThreadingHTTPServer):
    request_queue_size = 4096  # The old duplicate check opens one connection per manifest, all at once.


def serve(port, backend):
    s = Server(("127.0.0.1", port), Proxy)
    s.backend = backend
    return s


if __name__ == "__main__":
    _, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
    resource.setrlimit(resource.RLIMIT_NOFILE, (hard, hard))
    threading.Thread(target=serve(9181, 8381).serve_forever, daemon=True).start()
    serve(9100, 9300).serve_forever()
