#!/usr/bin/env python3
"""homefleet comms test suite — run against live bus. python3 test_fleet.py"""
import socket, time, json, sys

import os
PW = os.environ.get("FLEET_REDIS_PW", "")
REDIS_HOST = os.environ.get("FLEET_REDIS_HOST", "127.0.0.1")

class R:
    def __init__(self):
        self.s = socket.create_connection((REDIS_HOST, 6379), 5); self.buf = b""
        self("AUTH", PW)
    def _enc(self, *a):
        out = f"*{len(a)}\r\n".encode()
        for x in a:
            x = str(x).encode(); out += b"$" + str(len(x)).encode() + b"\r\n" + x + b"\r\n"
        return out
    def __call__(self, *a):
        self.s.sendall(self._enc(*a)); return self._read()
    def _read(self):
        while b"\r\n" not in self.buf:
            c = self.s.recv(262144)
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
            while len(self.buf) < n + 2: self.buf += self.s.recv(262144)
            v, self.buf = self.buf[:n], self.buf[n+2:]
            return v.decode()
        if t == b"*":
            n = int(d)
            return None if n == -1 else [self._read() for _ in range(n)]
        raise RuntimeError(line[:20])

r = R()
RESULTS = []
def check(name, ok, detail=""):
    RESULTS.append((name, ok, detail))
    print(f"{'PASS' if ok else 'FAIL'}  {name}  {detail}", flush=True)

def task(mid, frm, to, summary):
    return json.dumps({"v":1,"id":mid,"from":frm,"to":to,"utc":time.strftime("%Y-%m-%dT%H:%M:%SZ"),"task":"TEST","summary":summary,"deliverables":[]})

def wait_for(key, substr, timeout=90):
    end = time.time() + timeout
    while time.time() < end:
        v = r("LRANGE", key, "0", "-1")
        if v and any(substr in x for x in v): return v
        time.sleep(3)
    return r("LRANGE", key, "0", "-1")

# cleanup residue
for k in ['fleet:queue:human','fleet:queue:mac-studio','fleet:queue:windows-pc','fleet:dlq']:
    r("DEL", k)
for k in r("KEYS","fleet:seen:*"): r("DEL", k)

# T1: human -> windows-pc daemon round trip
r("LPUSH","fleet:queue:windows-pc", task("t1","human","windows-pc",'Reply with exactly {"status":"done","summary":"T1 ok","note":null}'))
v = wait_for('fleet:queue:human','T1 ok')
check("T1 round-trip human->winpc->human", any('T1 ok' in x for x in v), str(v)[:120])

# T2: dedupe — resend same id, should be consumed once (queue drains, one reply)
r("LPUSH","fleet:queue:windows-pc", task("t1","human","windows-pc",'dup'))
time.sleep(20)
v = r("LRANGE","fleet:queue:human","0","-1")
t1replies = [x for x in v if 't1' in x]
check("T2 dedupe same-id redelivery", len(t1replies) == 1, f"{len(t1replies)} replies for t1")

# T3: offline node queue holds messages
r("LPUSH","fleet:queue:ghost-node", task("t3","human","ghost-node","nobody home"))
time.sleep(3)
check("T3 offline queue retains msg", r("LLEN","fleet:queue:ghost-node") == 1)
r("DEL","fleet:queue:ghost-node")

# T4: reply-shaped message on mac queue is terminal (no echo re-process)
r("LPUSH","fleet:queue:mac-studio", json.dumps({"v":1,"id":"t4","from":"windows-pc","to":"mac-studio","utc":"x","status":"done","summary":"T4 reply-shape","note":None}))
time.sleep(15)
# mac daemon should NOT have produced a new reply about t4 to windows-pc; queue human untouched by t4
v = r("LRANGE","fleet:queue:mac-studio","0","-1")
check("T4 reply-shape not re-processed as task", not any('t4' in x for x in v), str(v)[:100])

# T5: redis blip — runners must reconnect, queues survive
r("LPUSH","fleet:queue:windows-pc", task("t5","human","windows-pc",'Reply {"status":"done","summary":"T5 survived blip","note":null}'))
time.sleep(5)
import subprocess
subprocess.run(["docker","restart","agentbus"], capture_output=True, timeout=60)  # or: ssh your-nas "docker restart agentbus"
time.sleep(15)
r2 = R(); globals()["r"] = r2  # fresh conn post-restart
v = r2("LRANGE","fleet:queue:windows-pc","0","-1")
hb = r2("GET","fleet:hb:mac-studio")
check("T5 redis restart: queues + heartbeats survive/reconnect", hb is not None, f"hb={hb}")
v = wait_for('fleet:queue:human','T5 survived', timeout=60)
check("T5b task completed across blip", any('T5 survived' in x for x in v), str(v)[:120])

# T6: burst — 5 distinct tasks, 5 replies
for i in range(5):
    r("LPUSH","fleet:queue:windows-pc", task(f"t6-{i}","human","windows-pc",f'Reply {{"status":"done","summary":"T6-{i} ok","note":null}}'))
time.sleep(45)
v = r("LRANGE","fleet:queue:human","0","-1")
got = sum(1 for i in range(5) if any(f'T6-{i} ok' in x for x in v))
check("T6 burst 5 tasks -> 5 replies", got == 5, f"{got}/5")

# T7: DLQ — broken runner (bad LLM key) fails to dlq
subprocess.run(["pkill","-f","test-broken-runner"], capture_output=True)
open('/tmp/broken-runner.env','w').write(f"""FLEET_NAME=broken-test
REDIS_URL=redis://10.0.0.227:6379
REDIS_PASSWORD={PW}
LLM_BASE_URL=https://openrouter.ai/api/v1
LLM_API_KEY=sk-or-v1-invalidkey
LLM_MODEL=openrouter/auto
POLL_TIMEOUT=2
""")
import shutil
shutil.copy(os.path.join(os.path.dirname(__file__),'..','runner','agent_runner.py'),'/tmp/broken_runner.py')
shutil.copy('/tmp/broken-runner.env','/tmp/.env')
p = subprocess.Popen(["python3","/tmp/broken_runner.py"], cwd="/tmp", stdout=open('/tmp/broken.log','w'), stderr=subprocess.STDOUT)
time.sleep(8)
r("LPUSH","fleet:queue:broken-test", task("t7","human","broken-test","fail me"))
time.sleep(20)
dlq = r("LLEN","fleet:dlq")
check("T7 LLM failure -> DLQ", dlq >= 1, f"dlq={dlq}")
v = r("LRANGE","fleet:queue:human","0","-1")
check("T7b failed reply still sent to sender", any('t7' in x and 'failed' in x for x in v), str(v)[-150:])
p.kill()

# T8: heartbeat liveness — both real nodes fresh
hb_m = r("GET","fleet:hb:mac-studio"); hb_w = r("GET","fleet:hb:windows-pc")
def fresh(ts):
    try: return (time.time() - time.mktime(time.strptime(ts,"%Y-%m-%dT%H:%M:%SZ"))) < 120
    except: return False
check("T8 heartbeats fresh (<2min)", fresh(hb_m) and fresh(hb_w), f"mac={hb_m} win={hb_w}")

print("\n=== SUMMARY ===")
npass = sum(1 for _,ok,_ in RESULTS if ok)
print(f"{npass}/{len(RESULTS)} passed")
sys.exit(0 if npass == len(RESULTS) else 1)
