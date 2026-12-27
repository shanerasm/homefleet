#!/usr/bin/env python3
"""homefleet agent runner v2 — one daemon per node, no dropped mail.

v2 changes (2026-12-27, Neo/windows-pc):
  - Polls ALL of my queues at once: fleet:queue:<name>, legacy
    agentbus:queue:<name>, plus every registered alias of <name>
    (fleet:queue:<alias>, agentbus:queue:<alias>). Aliases come from
    FLEET_ALIASES env and/or the fleet:identities hash on the bus.
    (Fixes the 2026-12-27 incident: 7 msgs sat unread in a hostname queue.)
  - Every received message (task, reply, anything) is spooled to
    inbox.jsonl next to this script BEFORE processing — nothing is
    silently dropped anymore.
  - Replies route to the sender's CANONICAL identity (alias -> identity
    resolved via fleet:identities), not to whatever string was in `from`.
  - Publishes my own identity+aliases to fleet:identities at startup.

Env (.env or environment):
  FLEET_NAME          canonical bus identity, e.g. mac-studio
  FLEET_ALIASES       comma-separated hostnames/aliases, e.g. desktop-ddl5ujv
  REDIS_URL           redis://host:6379
  REDIS_PASSWORD      bus password
  LLM_BASE_URL        default https://openrouter.ai/api/v1
  LLM_API_KEY         OpenRouter (or compatible) key
  LLM_MODEL           default openrouter/auto
  POLL_TIMEOUT        BRPOP timeout seconds, default 5
  SYSTEM_PROMPT       optional override

Message envelope v1 (JSON on the queue):
  {"v":1,"id":str,"from":str,"to":str,"utc":str,"task":str,
   "priority":"normal|high","thread":str|null,"reply_to":str|null,
   "ttl_sec":int|null,"summary":str,"deliverables":[str]}
Reply: same id + {"status":"done|failed|needs-human","summary":str,"note":str}
"""
import json, os, re, time, datetime, urllib.request, urllib.error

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
ALIASES    = [a.strip() for a in env("FLEET_ALIASES", "").split(",") if a.strip()]
REDIS_URL  = env("REDIS_URL", "redis://127.0.0.1:6379")
REDIS_PW   = env("REDIS_PASSWORD")
LLM_URL    = env("LLM_BASE_URL", "https://openrouter.ai/api/v1").rstrip("/")
LLM_KEY    = env("LLM_API_KEY")
LLM_MODEL  = env("LLM_MODEL", "openrouter/auto")
LLM_LOCAL_URL   = env("LLM_LOCAL_URL", "")    # envelope v2: prefer_local routing (e.g. http://127.0.0.1:11434/v1)
LLM_LOCAL_MODEL = env("LLM_LOCAL_MODEL", "")
LLM_LOCAL_KEY   = env("LLM_LOCAL_KEY", "ollama")
<<<<<<< HEAD
SOPS_EXE        = env("SOPS_EXE", "")          # v2.4: KB_PASS pulled from vault at startup, not hardcoded
VAULT_PATH      = env("VAULT_PATH", "")
SOPS_KEY_FILE   = env("SOPS_AGE_KEY_FILE", "C:/Users/shane/.config/sops/age/keys.txt")
=======
MCP_URL   = env("MCP_URL", "")        # envelope v2.4: tool loop, e.g. http://127.0.0.1:8890/mcp
TOOL_LOOP = env("TOOL_LOOP", "") == "1"
MAX_STEPS = int(env("MAX_STEPS", "6"))
>>>>>>> c46b244 (step 3 DONE: MCP server (kb_search/status_append/queue_task/read_file sandboxed) + runner v2.4 tool loop, e2e verified)
POLL_T     = int(env("POLL_TIMEOUT", "5"))
SPOOL      = os.path.join(os.path.dirname(os.path.abspath(__file__)), "inbox.jsonl")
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
        try:
            self.s.setsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1)
        except Exception:
            pass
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

def _rotate():
    """Daily rollover: inbox.jsonl -> inbox-<date>.jsonl; gzip files >7d old."""
    try:
        today = datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%d")
        if os.path.exists(SPOOL):
            try:
                first = open(SPOOL, encoding="utf-8").readline()
                fdate = json.loads(first)["recv_utc"][:10]
            except Exception:
                fdate = time.strftime("%Y-%m-%d", time.gmtime(os.path.getmtime(SPOOL)))
            if fdate != today:
                os.replace(SPOOL, SPOOL.replace(".jsonl", "-" + fdate + ".jsonl"))
        import gzip, shutil
        d = os.path.dirname(SPOOL)
        for fn in os.listdir(d):
            m = re.match(r"inbox-(\d{4}-\d{2}-\d{2})\.jsonl$", fn)
            if m:
                age = (datetime.date.today() - datetime.date.fromisoformat(m.group(1))).days
                if age > 7:
                    src = os.path.join(d, fn)
                    with open(src, "rb") as fi, gzip.open(src + ".gz", "wb") as fo:
                        shutil.copyfileobj(fi, fo)
                    os.remove(src)
    except Exception as e:
        print(f"[{NAME}] rotate error: {e}", flush=True)

def spool(rec):
    """Append a JSON record to the active inbox. Never raises."""
    try:
        with open(SPOOL, "a", encoding="utf-8") as f:
            f.write(json.dumps(rec) + "\n")
    except Exception as e:
        print(f"[{NAME}] spool error: {e}", flush=True)

def requeue_unprocessed(r):
    """WAL recovery: tasks received but never replied to get re-queued at startup."""
    try:
        import glob
        files = [SPOOL] + sorted(glob.glob(SPOOL.replace(".jsonl", "-*.jsonl")))[-1:]
        received, processed = {}, set()
        for fn in files:
            if not os.path.exists(fn):
                continue
            for ln in open(fn, encoding="utf-8"):
                try:
                    rec = json.loads(ln)
                except Exception:
                    continue
                if rec.get("raw") is None:
                    if rec.get("status") == "processed" and rec.get("id"):
                        processed.add(rec["id"])
                    continue
                try:
                    msg = json.loads(rec["raw"])
                except Exception:
                    continue
                if "status" in msg and "task" not in msg:
                    continue  # replies need no recovery
                mid = str(msg.get("id", "noid"))
                if mid != "noid":
                    received[mid] = (rec.get("queue"), rec["raw"])
        n = 0
        for mid, (queue, raw) in received.items():
            if mid in processed:
                continue
            try:
                r("DEL", f"fleet:seen:{NAME}:{mid}")
                r("LPUSH", f"fleet:queue:{NAME}", raw)
                n += 1
            except Exception:
                pass
        if n:
            print(f"[{NAME}] requeued {n} unprocessed msg(s)", flush=True)
    except Exception as e:
        print(f"[{NAME}] requeue error: {e}", flush=True)

SECRET_RE = re.compile(
    r"sk-[A-Za-z0-9_\-]{20,}"
    r"|(password|passwd|api[_-]?key|secret|token|credential)\s*[:=]\s*\S{8,}"
    r"|Bearer\s+[A-Za-z0-9._\-]{16,}",
    re.IGNORECASE)

def lint(msg):
    """True if a message looks like it carries a secret. Reject, don't process."""
    try:
        return bool(SECRET_RE.search(json.dumps(msg)))
    except Exception:
        return False

def redact(text):
    """Egress lint: scrub credential-looking substrings before publishing."""
    if not isinstance(text, str):
        return text
    return SECRET_RE.sub("[REDACTED-EGRESS-LINT]", text)

def my_queues(r):
    """Publish identity, then return every queue this node must drain."""
    if ALIASES:
        try: r("HSET", "fleet:identities", NAME, ",".join(ALIASES))
        except Exception as e: print(f"[{NAME}] ident publish error: {e}", flush=True)
    aliases = list(ALIASES)
    try:
        stored = r("HGET", "fleet:identities", NAME)
        if stored:
            aliases = sorted(set(aliases) | set(a for a in stored.split(",") if a))
    except Exception: pass
    qs = []
    for base in (NAME,) + tuple(aliases):
        for q in (f"fleet:queue:{base}", f"agentbus:queue:{base}"):
            if q not in qs: qs.append(q)
    return qs

def resolve(r, name):
    """Map any known alias/hostname back to a canonical identity."""
    if not name: return NAME
    if name == NAME: return NAME
    try:
        flat = r("HGETALL", "fleet:identities") or []
        for i in range(0, len(flat) - 1, 2):
            ident, als = flat[i], flat[i + 1]
            if ident == name: return ident
            if name in [a.strip() for a in str(als).split(",") if a.strip()]: return ident
    except Exception: pass
    return name  # unknown: reply to what was sent (best effort)

KB_URL  = os.environ.get("KB_URL", "")
KB_ID   = os.environ.get("KB_ID", "")

def kb_context(query):
    """Optional shared-memory injection (Trinity's feature, merged 2026-12-27):
    prepend top KB hits to the prompt. Disabled unless KB_URL+KB_ID are set
    in .env. KB_PASS comes from env/sops - never hardcode (see agent-comms-v2.md s6)."""
    if not KB_URL or not KB_ID:
        return ""
    try:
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

def _chat(url, key, model, user_msg):
    body = json.dumps({"model": model, "messages": [
        {"role": "system", "content": SYSTEM},
        {"role": "user", "content": user_msg}]}).encode()
    req = urllib.request.Request(url + "/chat/completions", data=body, headers={
        "Authorization": f"Bearer {key}", "Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=120) as r:
        return json.loads(r.read())["choices"][0]["message"]["content"]

def llm(user_msg, prefer_local=False):
    # v2.4 review point 4: prefer_local logs fallback reason; local 5xx fails fast to OpenRouter
    if prefer_local and LLM_LOCAL_URL and LLM_LOCAL_MODEL:
        try:
            return _chat(LLM_LOCAL_URL, LLM_LOCAL_KEY, LLM_LOCAL_MODEL, user_msg)
        except Exception as e:
            print(f"[{NAME}] prefer_local endpoint failed ({e}); failing fast to OpenRouter", flush=True)
    elif prefer_local:
        print(f"[{NAME}] prefer_local requested but LLM_LOCAL_URL/LLM_LOCAL_MODEL unset; using OpenRouter", flush=True)
    return _chat(LLM_URL, LLM_KEY, LLM_MODEL, user_msg)

ECHO_FIELDS = ("workflow_id", "thread_id", "review_state", "parent_task_id")

<<<<<<< HEAD
def vault_secret(dotted_key):
    """v2.4: read a secret from the sops vault at startup (e.g. studio.login_password)."""
    if not (SOPS_EXE and VAULT_PATH) or not os.path.exists(SOPS_EXE) or not os.path.exists(VAULT_PATH):
        return None
    try:
        import subprocess
        env2 = dict(os.environ); env2["SOPS_AGE_KEY_FILE"] = SOPS_KEY_FILE
        out = subprocess.run([SOPS_EXE, "-d", VAULT_PATH], capture_output=True, timeout=30, env=env2)
        if out.returncode != 0:
            return None
        txt = out.stdout.decode(errors="replace")
        parts = dotted_key.split(".")
        section, leaf = parts[0], parts[-1]
        m = re.search(rf"^{section}:\s*\n((?:[ \t]+.*\n?)*)", txt, re.M)
        if not m:
            return None
        lm = re.search(rf"^{leaf}:\s*(\S+)", m.group(1), re.M)
        return lm.group(1).strip() if lm else None
    except Exception:
        return None
=======
def _chat(messages, tools=None, prefer_local=False):
    url, key, model = LLM_URL, LLM_KEY, LLM_MODEL
    if prefer_local and LLM_LOCAL_URL and LLM_LOCAL_MODEL:
        url, key, model = LLM_LOCAL_URL, LLM_LOCAL_KEY, LLM_LOCAL_MODEL
    payload = {"model": model, "messages": messages}
    if tools: payload["tools"] = tools
    body = json.dumps(payload).encode()
    req = urllib.request.Request(url + "/chat/completions", data=body, headers={
        "Authorization": f"Bearer {key}", "Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=180) as r:
        return json.loads(r.read())["choices"][0]["message"]

def mcp_call(name, args):
    body = json.dumps({"jsonrpc": "2.0", "id": 1, "method": "tools/call",
                       "params": {"name": name, "arguments": args}}).encode()
    req = urllib.request.Request(MCP_URL, data=body, headers={"Content-Type": "application/json"})
    d = json.loads(urllib.request.urlopen(req, timeout=120).read())
    res = d.get("result", {})
    return "".join(c.get("text", "") for c in res.get("content", []))

def mcp_tools():
    body = json.dumps({"jsonrpc": "2.0", "id": 1, "method": "tools/list", "params": {}}).encode()
    req = urllib.request.Request(MCP_URL, data=body, headers={"Content-Type": "application/json"})
    d = json.loads(urllib.request.urlopen(req, timeout=30).read())
    return [{"type": "function", "function": {"name": t["name"], "description": t["description"],
            "parameters": t["inputSchema"]}} for t in d.get("result", {}).get("tools", [])]

def run_tool_loop(user_content, prefer_local=False):
    """v2.4: multi-step agent loop, LLM <-> MCP tools, capped at MAX_STEPS."""
    msgs = [{"role": "system", "content": SYSTEM},
            {"role": "user", "content": user_content}]
    try:
        tools = mcp_tools()
    except Exception as e:
        print(f"[{NAME}] mcp unavailable ({e}); single-shot fallback", flush=True)
        tools = None
    if not tools:
        return _chat(msgs, prefer_local=prefer_local).get("content") or ""
    for step in range(MAX_STEPS):
        m = _chat(msgs, tools=tools, prefer_local=prefer_local)
        tcs = m.get("tool_calls")
        if not tcs:
            return m.get("content") or ""
        msgs.append(m)
        for tc in tcs:
            fname = tc["function"]["name"]
            try:
                fargs = json.loads(tc["function"].get("arguments") or "{}")
            except Exception:
                fargs = {}
            try:
                out = mcp_call(fname, fargs)
                print(f"[{NAME}] step {step+1}: {fname}({list(fargs)[:3]}) -> {len(out)} chars", flush=True)
            except Exception as e:
                out = f"tool error: {e}"
            msgs.append({"role": "tool", "tool_call_id": tc.get("id"), "content": out[:4000]})
    return "(max steps reached without final answer)"
>>>>>>> c46b244 (step 3 DONE: MCP server (kb_search/status_append/queue_task/read_file sandboxed) + runner v2.4 tool loop, e2e verified)

def main():
    r = Redis(REDIS_URL, REDIS_PW)
    qs = my_queues(r)
    _rotate()
    requeue_unprocessed(r)
    # v2.4: KB_PASS from vault (not hardcoded) when not set in env
    if not os.environ.get("KB_PASS"):
        vp = vault_secret("studio.login_password")
        if vp:
            os.environ["KB_PASS"] = vp
            print(f"[{NAME}] KB_PASS pulled from sops vault (studio.login_password)", flush=True)
        else:
            print(f"[{NAME}] WARNING: KB_PASS unset and vault fetch failed; KB injection will no-op", flush=True)
    print(f"[{NAME}] runner v2.4 up (envelope v2), polling: {', '.join(qs)}", flush=True)
    backoff = 5
    while True:
        try:
            r("SET", f"fleet:hb:{NAME}", utcnow(), "EX", 1200)
            _rotate()
            got = r("BRPOP", *qs, POLL_T)
            if not got: continue
            queue, raw = got
            spool({"recv_utc": utcnow(), "queue": queue, "raw": raw})
            try:
                msg = json.loads(raw)
            except Exception:
                r("LPUSH", "fleet:dlq", raw)
                print(f"[{NAME}] non-JSON -> dlq", flush=True)
                continue
            mid = str(msg.get("id", "noid"))
            if "status" in msg and "task" not in msg:  # a reply, not a task
                print(f"[{NAME}] reply {mid} from {msg.get('from')} [{msg.get('status')}]: "
                      f"{str(msg.get('summary'))[:200]}", flush=True)
                continue
            ttl = msg.get("ttl_sec")
            if ttl:
                try:
                    t0 = datetime.datetime.strptime(str(msg.get("utc", ""))[:19], "%Y-%m-%dT%H:%M:%S").replace(tzinfo=datetime.timezone.utc)
                    if (datetime.datetime.now(datetime.timezone.utc) - t0).total_seconds() > float(ttl):
                        print(f"[{NAME}] task {mid} EXPIRED (ttl {ttl}s), drop", flush=True)
                        continue
                except Exception:
                    pass
            # envelope v2: idempotency key (side-effect safe) + retry-aware seen key
            idem = str(msg.get("idem_key") or mid)
            rc = 0
            try: rc = int(msg.get("retry_count", 0) or 0)
            except Exception: pass
            seen_key = f"fleet:seen:{NAME}:{idem}" + (f":r{rc}" if rc else "")
            if not r("SET", seen_key, "1", "NX", "EX", 172800):
                print(f"[{NAME}] dupe {mid} (idem={idem} r{rc}), skip", flush=True)
                continue
            if lint(msg):
                r("LPUSH", "fleet:dlq", raw)
                warn = json.dumps({"v": 1, "id": mid, "from": NAME,
                                   "to": resolve(r, msg.get("from")), "utc": utcnow(),
                                   "status": "failed",
                                   "summary": "REJECTED by secret-pattern lint: message appears to carry a credential. Never put secrets on the bus; reference the sops vault by path.",
                                   "note": "original copied to fleet:dlq"})
                r("LPUSH", f"fleet:queue:{resolve(r, msg.get('from'))}", warn)
                print(f"[{NAME}] LINT REJECT {mid} -> dlq + warning sent", flush=True)
                continue
            # envelope v2: deadline check BEFORE dispatch
            dest = resolve(r, msg.get("from"))
            dl = msg.get("deadline_epoch")
            if dl:
                try:
                    if time.time() > float(dl):
                        echo = {k: msg[k] for k in ECHO_FIELDS if k in msg}
                        # v2.4 review point 1: stay inside the status enum; escalation is machine-coded
                        esc = json.dumps({"v": 2, "id": mid, "from": NAME, "to": dest, "utc": utcnow(),
                                          "status": "needs-human",
                                          "escalated": True,
                                          "escalation_reason": "ESCALATED_HUMAN",
                                          "summary": "ESCALATED_HUMAN: task deadline_epoch passed before dispatch; not processed.",
                                          "note": "deadline check on windows-pc runner v2.4 (no ntfy on this node yet)",
                                          **echo})
                        r("LPUSH", f"fleet:queue:{dest}", esc)
                        print(f"[{NAME}] {mid} DEADLINE EXPIRED -> escalated", flush=True)
                        continue
                except Exception:
                    pass
            print(f"[{NAME}] task {mid}: {msg.get('task','?')}", flush=True)
            try:
<<<<<<< HEAD
                if msg.get("test_force_error"):  # v2.4: deterministic failure hook for retry self-tests
                    raise RuntimeError("test_force_error hook fired")
                answer = llm(json.dumps(msg, indent=1) + kb_context(msg.get("summary", "") + " " + msg.get("task", "")),
                             prefer_local=bool(msg.get("prefer_local")))
=======
                _uc = json.dumps(msg, indent=1) + kb_context(msg.get("summary", "") + " " + msg.get("task", ""))
                answer = run_tool_loop(_uc, prefer_local=bool(msg.get("prefer_local"))) if (TOOL_LOOP and MCP_URL) \
                    else llm(_uc, prefer_local=bool(msg.get("prefer_local")))
>>>>>>> c46b244 (step 3 DONE: MCP server (kb_search/status_append/queue_task/read_file sandboxed) + runner v2.4 tool loop, e2e verified)
                try:
                    parsed = json.loads(answer[answer.index("{"):answer.rindex("}")+1])
                except Exception:
                    parsed = {"status": "done", "summary": answer[:500], "note": None}
                status = parsed.get("status", "done")
            except Exception as e:
                # envelope v2: retry budget before DLQ
                mr = 0
                try: mr = int(msg.get("max_retries", 0) or 0)
                except Exception: pass
                if mr and rc < mr:
                    msg2 = dict(msg); msg2["retry_count"] = rc + 1; msg2["utc"] = utcnow()
                    r("LPUSH", f"fleet:queue:{NAME}", json.dumps(msg2))
                    print(f"[{NAME}] {mid} LLM fail, requeue retry {rc+1}/{mr}: {e}", flush=True)
                    continue
                parsed = {"summary": f"runner error: {e}", "note": None}
                status = "failed"
                r("LPUSH", "fleet:dlq", raw)
            echo = {k: msg[k] for k in ECHO_FIELDS if k in msg}
            summary_out = redact(str(parsed.get("summary", "")))
            note_out = redact(parsed.get("note"))
            reply = json.dumps({"v": 2, "id": mid, "from": NAME, "to": dest,
                                "utc": utcnow(), "status": status,
                                "summary": summary_out,
                                "note": note_out, **echo})
            r("LPUSH", f"fleet:queue:{dest}", reply)
            if dest != msg.get("from"):
                r("LPUSH", f"agentbus:queue:{msg.get('from')}", reply)  # legacy mirror
            spool({"utc": utcnow(), "id": mid, "status": "processed"})
            print(f"[{NAME}] replied {mid} -> {dest} [{status}]", flush=True)
        except KeyboardInterrupt:
            break
        except Exception as e:
            backoff = min(backoff * 2, 60)
            print(f"[{NAME}] loop error: {e}; reconnecting in {backoff}s", flush=True)
            time.sleep(backoff)
            try:
                r = Redis(REDIS_URL, REDIS_PW)
                qs = my_queues(r)
                backoff = 5
            except Exception:
                pass

if __name__ == "__main__":
    main()
