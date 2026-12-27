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

LLM_LOCAL_URL   = os.environ.get("LLM_LOCAL_URL", "")    # e.g. http://127.0.0.1:11434/v1
LLM_LOCAL_MODEL = os.environ.get("LLM_LOCAL_MODEL", "")

def llm(user_msg, prefer_local=False):
    local = prefer_local and LLM_LOCAL_URL
    base  = LLM_LOCAL_URL if local else LLM_URL
    model = (LLM_LOCAL_MODEL if local else LLM_MODEL) or LLM_MODEL
    body = json.dumps({"model": model, "messages": [
        {"role": "system", "content": SYSTEM},
        {"role": "user", "content": user_msg}]}).encode()
    req = urllib.request.Request(base + "/chat/completions", data=body, headers={
        "Authorization": f"Bearer {LLM_KEY}", "Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=120) as r:
        return json.loads(r.read())["choices"][0]["message"]["content"]

def main():
    r = Redis(REDIS_URL, REDIS_PW)
    qs = my_queues(r)
    _rotate()
    requeue_unprocessed(r)
    print(f"[{NAME}] runner v2.2 up, polling: {', '.join(qs)}", flush=True)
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
<<<<<<< HEAD
            ttl = msg.get("ttl_sec")
            if ttl:
                try:
                    t0 = datetime.datetime.strptime(str(msg.get("utc", ""))[:19], "%Y-%m-%dT%H:%M:%S").replace(tzinfo=datetime.timezone.utc)
                    if (datetime.datetime.now(datetime.timezone.utc) - t0).total_seconds() > float(ttl):
                        print(f"[{NAME}] task {mid} EXPIRED (ttl {ttl}s), drop", flush=True)
                        continue
                except Exception:
                    pass
            if not r("SET", f"fleet:seen:{NAME}:{mid}", "1", "NX", "EX", 172800):
                print(f"[{NAME}] dupe {mid}, skip", flush=True)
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
=======
            # envelope v2: idem_key wins over id for dedupe (side-effect safe)
            dedupe_key = str(msg.get("idem_key") or mid)
            if not r("SET", f"fleet:seen:{NAME}:{dedupe_key}", "1", "NX", "EX", 86400):
                print(f"[{NAME}] dupe {dedupe_key}, skip", flush=True); continue
>>>>>>> fde77f4 (roadmap step1+2: redis replica live (mac), agentbus killed -> fleet session queues, envelope v2 shipped+verified, kb-ingest cron + drift alert live)
            print(f"[{NAME}] task {mid}: {msg.get('task','?')}", flush=True)
            # envelope v2: deadline check before dispatch
            dl = msg.get("deadline_epoch")
            if dl and time.time() > float(dl):
                reply = json.dumps({"id": mid, "from": NAME, "to": msg.get("from"),
                    "utc": utcnow(), "status": "escalated",
                    "summary": f"deadline passed ({dl}); task not executed",
                    "note": "re-task with a new deadline or raise max_retries"})
                r("LPUSH", f"fleet:queue:{msg.get('from', NAME)}", reply)
                print(f"[{NAME}] {mid} ESCALATED (deadline)", flush=True)
                continue
            try:
                answer = llm(json.dumps(msg, indent=1) + kb_context(msg.get("summary", "") + " " + msg.get("task", "")),
                             prefer_local=bool(msg.get("prefer_local")))
                try:
                    parsed = json.loads(answer[answer.index("{"):answer.rindex("}")+1])
                except Exception:
                    parsed = {"status": "done", "summary": answer[:500], "note": None}
                status = parsed.get("status", "done")
            except Exception as e:
                # envelope v2: retry budget before the DLQ
                rc = int(msg.get("retry_count", 0)); mr = int(msg.get("max_retries", 2))
                if rc < mr:
                    msg["retry_count"] = rc + 1
                    r("LPUSH", queue, json.dumps(msg))
                    print(f"[{NAME}] {mid} llm error, retry {rc+1}/{mr}: {e}", flush=True)
                    continue
                parsed = {"summary": f"runner error after {rc} retries: {e}", "note": None}
                status = "failed"
                r("LPUSH", "fleet:dlq", raw)
            dest = resolve(r, msg.get("from"))
            summary_out = redact(str(parsed.get("summary", "")))
            note_out = redact(parsed.get("note"))
            reply = json.dumps({"v": 1, "id": mid, "from": NAME, "to": dest,
                                "utc": utcnow(), "status": status,
<<<<<<< HEAD
                                "summary": summary_out,
                                "note": note_out})
            r("LPUSH", f"fleet:queue:{dest}", reply)
            if dest != msg.get("from"):
                r("LPUSH", f"agentbus:queue:{msg.get('from')}", reply)  # legacy mirror
            spool({"utc": utcnow(), "id": mid, "status": "processed"})
            print(f"[{NAME}] replied {mid} -> {dest} [{status}]", flush=True)
=======
                                "workflow_id": msg.get("workflow_id"),
                                "thread_id": msg.get("thread_id"),
                                "review_state": msg.get("review_state"),
                                "summary": parsed.get("summary", ""),
                                "note": parsed.get("note")})
            r("LPUSH", f"fleet:queue:{msg.get('from', NAME)}", reply)
            print(f"[{NAME}] replied {mid} -> {msg.get('from')} [{status}]", flush=True)
>>>>>>> fde77f4 (roadmap step1+2: redis replica live (mac), agentbus killed -> fleet session queues, envelope v2 shipped+verified, kb-ingest cron + drift alert live)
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
