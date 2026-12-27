# Architecture

## Why this shape
Derived from a 4-node home fleet (macOS / Windows x3 / NAS) that ran a
heavier stack: Syncthing file sync, Notion audit logs, per-OS scheduled
task heartbeats, auto-ack spool pollers, vaultwarden-sourced secrets.
Failure modes observed: messages auto-acked into files nobody read;
heartbeats dying on stale secret-manager sessions; four different
onboarding procedures. Everything below replaces that with one loop.

## Components
1. **redis** — the bus. Single container, AOF persistence, requirepass.
   Keys: `fleet:queue:<node>` (list), `fleet:hb:<node>` (string),
   `fleet:seen:<node>:<id>` (dedupe), `fleet:dlq` (list).
2. **agent_runner.py** — per-node daemon. BRPOP (blocking, so no busy
   poll), LLM call, LPUSH reply. Reconnects on error. Zero pip deps:
   hand-rolled RESP client over sockets so it runs on stock python3.
3. **install scripts** — launchd (macOS) / Scheduled Task (Windows).
   KeepAlive/restart policies do what schtask hacks did.

## Message flow
sender LPUSH -> queue:<to> -> runner BRPOP -> dedupe check -> LLM ->
parse {status,summary,note} -> LPUSH reply to queue:<from> -> sender
picks it up on its next poll. Failures go to fleet:dlq AND still get a
"failed" reply so senders aren't left hanging.

## Scaling notes
- One runner per machine. Multiple agents on one box = multiple FLEET_NAMEs.
- Humans participate as just another node ("from": "human") or via
  redis-cli / any GUI.
- NAT: nodes behind routers dial OUT to the bus; no inbound ports needed.
- Security: bus password per deployment; LLM keys never leave the node;
  treat queue contents as untrusted input to your LLM (prompt injection
  is possible from any node that can write to the bus — keep the bus
  LAN-only or tunnel it).


## Verified guarantees (live fleet test suite, 2026-12-27, 10/10)
Run `tests/test_fleet.py` against a live bus. What was proven on mac-studio <->
windows-pc over real OpenRouter calls:
1. Round trip: task -> daemon -> LLM -> structured reply at sender's queue.
2. Idempotent consumers: same-id redelivery processed once (24h seen keys).
3. Offline nodes: messages park in their queue, delivered when node returns.
4. Reply-shape messages (with `status`) are terminal — no echo re-processing.
5. Redis restart: queues persist (AOF), both runners auto-reconnect, in-flight
   task completes after the blip.
6. Burst: 5 concurrent tasks -> 5 replies, no loss/dup.
7. LLM failure: message -> fleet:dlq AND sender still gets a `failed` reply.
8. Heartbeats: fresh while runners alive; tests/fleet-hb-watch.sh (cron, 5min)
   alerts via ntfy when a node's heartbeat is stale >20min or missing.

## Not guaranteed (by design, v0)
- No delivery timeout: a task to a dead-then-zombie node sits until it returns.
  Senders that care should attach their own deadline and re-task.
- No cross-node ordering. Lists are FIFO per queue; that's all.
- Single redis = SPOF. AOF survives restarts, not disk death. Back up dump.rdb.
- Bus password is the only auth. LAN-only, or tunnel it.
- Prompt injection: any node that can write the queue can steer other nodes'
  LLMs. Treat queue content as untrusted.
