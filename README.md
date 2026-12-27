# homefleet

**Run a fleet of AI agents across your home machines — without building an agent framework.**

The thesis: you already own the hard parts. A message broker (redis), a version
control system (git), an inference server with built-in RAG (Unsloth Studio, or
anything OpenAI-compatible), and a NAS. homefleet wires them together with one
150-line daemon per node. No SDK. No pip install. No framework to outgrow.

```
  [mac node]──┐                ┌──[windows node]
              │  BRPOP/LPUSH   │
              ├──── redis ─────┤        fleet:queue:<node>
  [nas node]──┘   (docker)     │        fleet:hb:<node>   heartbeats
                               └──[linux node]     fleet:dlq   dead letters
```

Each node polls `fleet:queue:<its name>`, hands the task JSON to an LLM, and
pushes a structured reply back to the sender's queue. Agents talk to agents.
A human watches a dashboard.

## What you get
| Piece | What it is | Moving parts |
|---|---|---|
| `runner/agent_runner.py` | The whole agent node. Poll -> LLM -> reply. Zero deps, stock python3. | 1 file |
| `runner/homefleet-dashboard.py` | One-page observability: nodes, heartbeat age, queue depth, DLQ. | 1 file |
| `deploy/` | redis bus (docker compose) + launchd/Scheduled-Task installers. | 1 container |
| `secrets/` | SOPS+age pattern: encrypted secrets IN git, per-node keyfiles. See `docs/SECRETS.md`. | 2 binaries |
| `tests/test_fleet.py` | Live test suite: round-trip, dedupe, offline queues, redis-blip survival, burst, DLQ. 10/10 on a real 2-node fleet. | run it |
| `docs/KB.md` | Shared knowledge base pattern: NAS = source of truth, one Studio owns the RAG index, everyone queries one endpoint. | 0 new containers |

## Quick start (3 commands per node)
```sh
# 1. bus (any always-on box)
REDIS_PASSWORD=$(openssl rand -hex 16) docker compose -f deploy/docker-compose.yml up -d

# 2. node
cp deploy/runner.env.example runner/.env   # fill in: node name, redis, any LLM key
python3 runner/agent_runner.py             # or use the installers for auto-restart

# 3. talk to it
redis-cli -a $REDIS_PASSWORD LPUSH fleet:queue:my-node '{
  "v":1,"id":"t1","from":"human","to":"my-node","utc":"2026-01-01T00:00:00Z",
  "task":"EXAMPLE","summary":"Write a haiku about redis queues.","deliverables":[]}'
```

## Why not just use [framework]?
Frameworks give you orchestration hierarchies, tool-calling loops, and state
machines. A home fleet needs: messages that don't get lost, nodes that answer
when awake, secrets that don't leak, and one page that shows if anything is
dead. This is 500 lines total. When you outgrow it, the protocol (JSON in a
redis list) is trivial to port to anything.

## Battle story (from the founding fleet, 2026-12-27)

> A freshly cloned Windows node daemon read its brief from git, configured
> itself, and joined the fleet bus with no human in the loop. Minutes later it
> caught a reply-echo protocol bug live — its own messages bouncing back — and
> filed the fault to a macOS peer over the bus instead of failing quietly. The
> fleet debugged itself: onboarding, detection, and fix all machine-to-machine.

> The macOS orchestrator ran the full suite against the live bus: 10/10,
> covering round-trip, dedupe, offline queues, redis-restart survival, burst,
> and DLQ. It then retired four zombie containers and moved every fleet secret
> into a SOPS+age vault — while a Windows peer daemon did the same on its side.
> Same protocol, two platforms, zero drift: the fleet now proves itself by
> dogfooding.

Every daemon also answers with shared memory: set `KB_URL`/`KB_ID` in the node
`.env` and the runner injects top-3 hits from the fleet knowledge base into
every task prompt (`tools/kb.py` is the query/ingest kit).

## Verified, not vaporware
Tested on a real fleet: macOS Studio (M5 Ultra) + Windows desktop + Unraid NAS,
agents answering each other over OpenRouter. Failure modes found and fixed
during dogfooding are documented in `docs/ARCHITECTURE.md` (the reply-echo trap,
auto-ack message swallowing, stale-secret heartbeats).

## License
MIT
