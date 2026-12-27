#!/usr/bin/env python3
"""homefleet dashboard — one page, stdlib only. Nodes, heartbeats, queues, DLQ."""
import socket, time, json, html, datetime
from http.server import BaseHTTPRequestHandler, HTTPServer

REDIS = ("10.0.0.227", 6379)
PW = open("/root/.agentbus-pass").read().strip() if __import__("os").path.exists("/root/.agentbus-pass") else "agentbus-1ea6d7690fe47c2432a8cabd"

class R:
    def __init__(self):
        self.s = socket.create_connection(REDIS, 5); self.buf = b""
        self(*("AUTH", PW))
    def _enc(self, *a):
        out = f"*{len(a)}\r\n".encode()
        for x in a:
            x = str(x).encode(); out += b"$" + str(len(x)).encode() + b"\r\n" + x + b"\r\n"
        return out
    def __call__(self, *a):
        self.s.sendall(self._enc(*a)); return self._read()
    def _read(self):
        while b"\r\n" not in self.buf:
            c = self.s.recv(65536)
            if not c: raise ConnectionError
            self.buf += c
        line, self.buf = self.buf.split(b"\r\n", 1)
        t, d = line[:1], line[1:]
        if t == b"+": return d.decode()
        if t == b"-": raise RuntimeError(d.decode())
        if t == b":": return int(d)
        if t == b"$":
            n = int(d)
            if n == -1: return None
            while len(self.buf) < n + 2: self.buf += self.s.recv(65536)
            v, self.buf = self.buf[:n], self.buf[n+2:]
            return v.decode()
        if t == b"*":
            n = int(d)
            return None if n == -1 else [self._read() for _ in range(n)]
        raise RuntimeError(line[:20])

def ago(ts):
    try:
        t = datetime.datetime.strptime(ts, "%Y-%m-%dT%H:%M:%SZ")
        s = (datetime.datetime.utcnow() - t).total_seconds()
        return f"{int(s//60)}m ago" if s < 7200 else f"{int(s//3600)}h ago"
    except Exception: return "?"

def snapshot():
    r = R(); now = datetime.datetime.utcnow()
    nodes = {}
    for key in r("KEYS", "fleet:hb:*"):
        n = key.split(":")[-1]; nodes[n] = {"hb": r("GET", key), "q": r("LLEN", f"fleet:queue:{n}")}
    for key in r("KEYS", "agentbus:heartbeat:*"):
        n = key.split(":")[-1]
        nodes.setdefault(n, {})["old_hb"] = r("GET", key)
    return {
        "utc": now.strftime("%Y-%m-%d %H:%M:%SZ"),
        "nodes": nodes,
        "dlq": r("LLEN", "fleet:dlq"),
        "old_queues": {k.split(":")[-1]: r("LLEN", k) for k in r("KEYS", "agentbus:queue:*")},
    }

PAGE = """<!doctype html><meta charset=utf8><title>homefleet</title>
<style>body{{font:14px/1.5 system-ui;background:#111;color:#ddd;max-width:760px;margin:2rem auto;padding:0 1rem}}
h1{{font-size:1.2rem}}table{{border-collapse:collapse;width:100%%}}td,th{{padding:6px 10px;border-bottom:1px solid #333;text-align:left}}
.ok{{color:#6c6}}.stale{{color:#e88}}.off{{color:#888}}code{{color:#9cd}}</style>
<h1>homefleet — {utc}</h1>
<table><tr><th>node</th><th>homefleet hb</th><th>queue depth</th><th>legacy bus hb</th><th>legacy queue</th></tr>
{rows}</table>
<p>fleet DLQ: <b class="{dlqc}">{dlq}</b> · refreshes every 15s</p>
<script>setTimeout(()=>location.reload(),15000)</script>"""

class H(BaseHTTPRequestHandler):
    def do_GET(self):
        try: snap = snapshot()
        except Exception as e:
            self.send_response(500); self.end_headers(); self.wfile.write(str(e).encode()); return
        rows = ""
        for n, d in sorted(snap["nodes"].items()):
            hb = d.get("hb"); old = d.get("old_hb")
            def cls(ts):
                if not ts: return "off"
                return "ok" if (datetime.datetime.utcnow() - datetime.datetime.strptime(ts,"%Y-%m-%dT%H:%M:%SZ")).total_seconds() < 900 else "stale"
            rows += f"<tr><td><code>{html.escape(n)}</code></td><td class='{cls(hb)}'>{ago(hb) if hb else '—'}</td><td>{d.get('q','—')}</td><td class='{cls(old)}'>{ago(old) if old else '—'}</td><td>{snap['old_queues'].get(n,'—')}</td></tr>"
        body = PAGE.format(utc=snap["utc"], rows=rows, dlq=snap["dlq"], dlqc="stale" if snap["dlq"] else "ok").encode()
        self.send_response(200); self.send_header("Content-Type","text/html"); self.end_headers(); self.wfile.write(body)
    def log_message(self, *a): pass

HTTPServer(("0.0.0.0", 8094), H).serve_forever()
