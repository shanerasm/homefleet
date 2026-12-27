#!/usr/bin/env python3
"""homefleet agent runner — one daemon per node.

Loop: BRPOP fleet:queue:<name> -> call LLM (OpenRouter or any
OpenAI-compatible endpoint) -> LPUSH reply to sender -> heartbeat.

Env (.env or environment):
  FLEET_NAME          node name, e.g. mac-studio
  REDIS_URL           redis://host:6379
  REDIS_PASSWORD      bus password
  LLM_BASE_URL        default https://openrouter.ai/api/v1
  LLM_API_KEY         OpenRouter (or compatible) key
  LLM_MODEL           default openrouter/auto (routes cheap tasks to cheap models)
  POLL_TIMEOUT        BRPOP timeout seconds, default 5
  SYSTEM_PROMPT       optional override

Message protocol (JSON on the queue):
  {"id": str, "from": str, "to": str, "utc": str,
   "task": str, "summary": str, "deliverables": [str]}

Reply protocol (LPUSH to fleet:queue:<from>):
  {"id": <same>, "from": <node>, "to": <orig from>, "utc": str,
   "status": "done"|"failed"|"needs-human", "summary": str, "note": str}
"""
import json, os, time, datetime, urllib.request, urllib.error

def env(k, d=None):
    v = os.environ.get(k, d)
    if v is None:
        raise SystemExit(f"missing required env: {k}")
    return v

try:  # optional .env
    for line in open(os.path.join(os.path.dirname(__file__), ".env")):
        line = line.strip()
        if line and not line.startswith("#") and "=" in line:
            k, _, v = line.partition("=")
            os.environ.setdefault(k.strip(), v.strip())
except FileNotFoundError:
    pass

NAME       = env("FLEET_NAME")
REDIS_URL  = env("REDIS_URL", "redis://127.0.0.1:6379")
REDIS_PW   = env("REDIS_PASSWORD")
LLM_URL    = env("LLM_BASE_URL", "https://openrouter.ai/api/v1").rstrip("/")
LLM_KEY    = env("LLM_API_KEY")
LLM_MODEL  = env("LLM_MODEL", "openrouter/auto")
POLL_T     = int(env("POLL_TIMEOUT", "5"))
SYSTEM     = env("SYSTEM_PROMPT",
    f"You are '{NAME}', an autonomous node in a small home AI fleet. "
    "You receive task messages from other nodes. Do what you can with the "
    "summary and deliverables given; you have no shell here, so answer with "
    "analysis, drafted content, or precise instructions for the requesting "
    "node. Reply ONLY with JSON: {\"status\": \"done|failed|needs-human\", "
    "\"summary\": \"<what you did or found>\", \"note\": \"<follow-up or null>\"}")

# ---- minimal RESP client (no deps) ----
import socket
class Redis:
    def __init__(self, url, password):
        netloc = url.split("://", 1)[-1].split("/")[0].split("@")[-1]
        h, _, p = netloc.partition(":")
        self.s = socket.create_connection((h or "127.0.0.1", int(p or 6379)), 10)
        self.buf = b""
        self._call("AUTH", password)
    def _enc(self, *a):
        out = f"*{len(a)}\r\n".encode()
        for x in a:
            x = str(x).encode()
            out += b"$" + str(len(x)).encode() + b"\r\n" + x + b"\r\n"
        return out
    def _read(self):
        while b"\r\n" not in self.buf:
            chunk = self.s.recv(65536)
            if not chunk: raise ConnectionError("redis closed")
            self.buf += chunk
        line, self.buf = self.buf.split(b"\r\n", 1)
        t, data = line[:1], line[1:]
        if t == b"+": return data.decode()
        if t == b"-": raise RuntimeError(data.decode())
        if t == b":": return int(data)
        if t == b"$":
            n = int(data)
            if n == -1: return None
            while len(self.buf) < n + 2:
                self.buf += self.s.recv(65536)
            val, self.buf = self.buf[:n], self.buf[n+2:]
            return val.decode()
        if t == b"*":
            n = int(data)
            if n == -1: return None
            return [self._read() for _ in range(n)]
        raise RuntimeError(f"bad resp: {line[:20]}")
    def __call__(self, *a): return self._call(*a)
    def _call(self, *a):
        self.s.sendall(self._enc(*a))
        return self._read()

def utcnow(): return datetime.datetime.utcnow().strftime("%Y-%m-%dT%H:%M:%SZ")

KB_URL  = os.environ.get("KB_URL", "")
KB_ID   = os.environ.get("KB_ID", "")

def kb_context(query):
    """Optional shared-memory injection: prepend top KB hits to the prompt."""
    if not KB_URL or not KB_ID:
        return ""
    try:
        import urllib.request
        req = urllib.request.Request(KB_URL + "/api/auth/login",
            data=json.dumps({"username": os.environ.get("KB_USER", "unsloth"),
                             "password": os.environ.get("KB_PASS", ""), "remember": True}).encode(),
            headers={"Content-Type": "application/json"})
        t = json.loads(urllib.request.urlopen(req, timeout=10).read())["access_token"]
        req = urllib.request.Request(KB_URL + "/api/rag/search",
            data=json.dumps({"query": query, "kb_id": KB_ID, "top_k": 3}).encode(),
            headers={"Authorization": "Bearer " + t, "Content-Type": "application/json"})
        d = json.loads(urllib.request.urlopen(req, timeout=30).read())
        hits = d.get("results", d.get("hits", []))
        if not hits: return ""
        ctx = "\n\n[Shared fleet knowledge base excerpts:]\n"
        for h in hits:
            ctx += f"--- {h.get('document_name', h.get('filename', '?'))}: " + \
                   str(h.get('text', h.get('content', '')))[:600].replace("\n", " ") + "\n"
        return ctx
    except Exception:
        return ""

def llm(user_msg):
    body = json.dumps({"model": LLM_MODEL, "messages": [
        {"role": "system", "content": SYSTEM},
        {"role": "user", "content": user_msg}]}).encode()
    req = urllib.request.Request(LLM_URL + "/chat/completions", data=body, headers={
        "Authorization": f"Bearer {LLM_KEY}", "Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=120) as r:
        return json.loads(r.read())["choices"][0]["message"]["content"]

def main():
    r = Redis(REDIS_URL, REDIS_PW)
    queue = f"fleet:queue:{NAME}"
    print(f"[{NAME}] runner up, polling {queue}", flush=True)
    while True:
        try:
            r("SET", f"fleet:hb:{NAME}", utcnow())
            got = r("BRPOP", queue, POLL_T)
            if not got: continue
            _, raw = got
            msg = json.loads(raw)
            mid = str(msg.get("id", "noid"))
            if "status" in msg:  # it's a reply, not a task — terminal, log and drop
                print(f"[{NAME}] reply {mid} from {msg.get('from')} [{msg.get('status')}]: "
                      f"{str(msg.get('summary'))[:200]}", flush=True)
                continue
            # idempotency: skip dupes
            if not r("SET", f"fleet:seen:{NAME}:{mid}", "1", "NX", "EX", 86400):
                print(f"[{NAME}] dupe {mid}, skip", flush=True); continue
            print(f"[{NAME}] task {mid}: {msg.get('task','?')}", flush=True)
            try:
                answer = llm(json.dumps(msg, indent=1) + kb_context(msg.get("summary", "") + " " + msg.get("task", "")))
                try:
                    parsed = json.loads(answer[answer.index("{"):answer.rindex("}")+1])
                except Exception:
                    parsed = {"status": "done", "summary": answer[:500], "note": None}
                status = parsed.get("status", "done")
            except Exception as e:
                parsed = {"summary": f"runner error: {e}", "note": None}
                status = "failed"
                r("LPUSH", "fleet:dlq", raw)
            reply = json.dumps({"id": mid, "from": NAME, "to": msg.get("from"),
                                "utc": utcnow(), "status": status,
                                "summary": parsed.get("summary", ""),
                                "note": parsed.get("note")})
            r("LPUSH", f"fleet:queue:{msg.get('from', NAME)}", reply)
            print(f"[{NAME}] replied {mid} -> {msg.get('from')} [{status}]", flush=True)
        except KeyboardInterrupt:
            break
        except Exception as e:
            print(f"[{NAME}] loop error: {e}; reconnecting in 5s", flush=True)
            time.sleep(5)
            try: r = Redis(REDIS_URL, REDIS_PW)
            except Exception: pass

if __name__ == "__main__":
    main()
