#!/usr/bin/env python3
"""homefleet MCP server — stdlib only, JSON-RPC 2.0 over HTTP (streamable, non-streaming JSON responses).

Tools:
  kb_search(query, top_k)     -> fleet knowledge base hits (Studio RAG proxy)
  status_append(text)         -> append to dev-shared STATUS.md + git commit/push
  queue_task(node, task, summary, deadline_epoch?, max_retries?) -> LPUSH fleet:queue:<node>
  read_file(path)             -> sandboxed read (allowed roots only)

Run: python3 mcp_server.py  (listens :8890, POST /mcp)
"""
import json, os, re, socket, subprocess, time, urllib.request
from http.server import BaseHTTPRequestHandler, HTTPServer

ROOTS = ["/Users/shaner/dev-shared", "/Users/shaner/homefleet-kb", "/Users/shaner/github/homefleet"]
REDIS = ("10.0.0.227", 6379)
REDIS_PW = open("/Users/shaner/.agentbus-pass").read().strip()
STUDIO = ("http://127.0.0.1:8888", "unsloth", "WildSurf7!", "fe60ec90-b6ee-4060-8d0f-295cde41f649")
STATUS_PATH = "/Users/shaner/dev-shared/shared-context/STATUS.md"
_studio_tok = {"t": None, "exp": 0}

def studio_token():
    if _studio_tok["t"] and time.time() < _studio_tok["exp"]:
        return _studio_tok["t"]
    url, u, p, _ = STUDIO
    req = urllib.request.Request(url + "/api/auth/login",
        data=json.dumps({"username": u, "password": p, "remember": True}).encode(),
        headers={"Content-Type": "application/json"})
    d = json.loads(urllib.request.urlopen(req, timeout=10).read())
    _studio_tok.update(t=d["access_token"], exp=time.time() + 3000)
    return d["access_token"]

def kb_search(query, top_k=5):
    url, _, _, kbid = STUDIO
    req = urllib.request.Request(url + "/api/rag/search",
        data=json.dumps({"query": query, "kb_id": kbid, "top_k": int(top_k)}).encode(),
        headers={"Authorization": "Bearer " + studio_token(), "Content-Type": "application/json"})
    d = json.loads(urllib.request.urlopen(req, timeout=60).read())
    hits = d.get("results", d.get("hits", []))
    return [{"document": h.get("document_name", h.get("filename", "?")),
             "text": str(h.get("text", h.get("content", "")))[:800]} for h in hits]

def status_append(text):
    stamp = time.strftime("%Y-%m-%d %H:%M UTC")
    entry = f"\n## {stamp} — homefleet-mcp\n{text}\n"
    with open(STATUS_PATH, "a") as f:
        f.write(entry)
    subprocess.run(["git", "add", "shared-context/STATUS.md"], cwd="/Users/shaner/dev-shared", capture_output=True)
    r = subprocess.run(["git", "commit", "-q", "-m", f"status via mcp: {text[:60]}"], cwd="/Users/shaner/dev-shared", capture_output=True)
    subprocess.run(["git", "pull", "--rebase", "-q"], cwd="/Users/shaner/dev-shared", capture_output=True)
    subprocess.run(["git", "push", "-q"], cwd="/Users/shaner/dev-shared", capture_output=True)
    return "appended + pushed" if r.returncode == 0 else "appended (git commit skipped: nothing to commit or error)"

class R:
    def __init__(self):
        self.s = socket.create_connection(REDIS, 5); self.buf = b""
        self(*("AUTH", REDIS_PW))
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

def queue_task(node, task, summary, deadline_epoch=None, max_retries=2, deliverables=None):
    msg = {"v": 2, "id": f"mcp-{int(time.time()*1000)}", "from": "mac-studio-mcp", "to": node,
           "utc": time.strftime("%Y-%m-%dT%H:%M:%SZ"), "task": task, "summary": summary,
           "deliverables": deliverables or [], "max_retries": max_retries}
    if deadline_epoch: msg["deadline_epoch"] = int(deadline_epoch)
    r = R()
    r("LPUSH", f"fleet:queue:{node}", json.dumps(msg))
    return f"queued {msg['id']} -> fleet:queue:{node}"

def read_file(path):
    rp = os.path.realpath(os.path.expanduser(path))
    if not any(rp == root or rp.startswith(root + "/") for root in ROOTS):
        return f"ERROR: path outside sandbox roots {ROOTS}"
    if not os.path.isfile(rp):
        return f"ERROR: not a file: {rp}"
    if os.path.getsize(rp) > 200_000:
        return f"ERROR: file too large ({os.path.getsize(rp)} bytes)"
    return open(rp, encoding="utf-8", errors="replace").read()

TOOLS = [
 {"name": "kb_search", "description": "Semantic search the fleet knowledge base (roster, protocols, architecture, ops facts).",
  "inputSchema": {"type": "object", "properties": {"query": {"type": "string"}, "top_k": {"type": "integer", "default": 5}}, "required": ["query"]}},
 {"name": "status_append", "description": "Append a timestamped entry to the fleet STATUS.md (git-committed and pushed). Use for durable cross-agent state.",
  "inputSchema": {"type": "object", "properties": {"text": {"type": "string"}}, "required": ["text"]}},
 {"name": "queue_task", "description": "Send a task to another fleet node's queue (daemon or <node>-session).",
  "inputSchema": {"type": "object", "properties": {"node": {"type": "string"}, "task": {"type": "string"}, "summary": {"type": "string"},
   "deadline_epoch": {"type": "integer"}, "max_retries": {"type": "integer", "default": 2}, "deliverables": {"type": "array", "items": {"type": "string"}}},
   "required": ["node", "task", "summary"]}},
 {"name": "read_file", "description": "Read a file from the fleet sandbox (dev-shared, homefleet-kb, homefleet repo).",
  "inputSchema": {"type": "object", "properties": {"path": {"type": "string"}}, "required": ["path"]}},
]

def handle(req):
    m, params = req.get("method"), req.get("params", {})
    if m == "initialize":
        return {"protocolVersion": "2024-11-05", "capabilities": {"tools": {}},
                "serverInfo": {"name": "homefleet", "version": "0.3"}}
    if m == "tools/list":
        return {"tools": TOOLS}
    if m == "tools/call":
        name, args = params.get("name"), params.get("arguments", {})
        try:
            if name == "kb_search": out = kb_search(args["query"], args.get("top_k", 5))
            elif name == "status_append": out = status_append(args["text"])
            elif name == "queue_task": out = queue_task(args["node"], args["task"], args["summary"], args.get("deadline_epoch"), args.get("max_retries", 2), args.get("deliverables"))
            elif name == "read_file": out = read_file(args["path"])
            else: return {"content": [{"type": "text", "text": f"unknown tool {name}"}], "isError": True}
            text = out if isinstance(out, str) else json.dumps(out, indent=1)
            return {"content": [{"type": "text", "text": text[:8000]}]}
        except Exception as e:
            return {"content": [{"type": "text", "text": f"tool error: {e}"}], "isError": True}
    if m == "notifications/initialized":
        return {}
    return {"content": [{"type": "text", "text": f"method {m} not supported"}], "isError": True}

class H(BaseHTTPRequestHandler):
    def do_POST(self):
        body = self.rfile.read(int(self.headers.get("Content-Length", 0)))
        try:
            req = json.loads(body)
            res = handle(req)
            out = {"jsonrpc": "2.0", "id": req.get("id"), "result": res}
        except Exception as e:
            out = {"jsonrpc": "2.0", "id": None, "error": {"code": -32603, "message": str(e)}}
        data = json.dumps(out).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)
    def log_message(self, *a): pass

if __name__ == "__main__":
    print("homefleet mcp server on :8890/mcp", flush=True)
    HTTPServer(("0.0.0.0", 8890), H).serve_forever()
