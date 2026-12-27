#!/bin/sh
# alert via ntfy if a homefleet node heartbeat goes stale (>20 min)
PW=$(cat /root/.agentbus-pass 2>/dev/null || echo agentbus-1ea6d7690fe47c2432a8cabd)
STATE=/tmp/fleet-hb-watch.state
NOW=$(date +%s)
for NODE in mac-studio windows-pc; do
  TS=$(redis-cli -h 127.0.0.1 -a "$PW" --no-auth-warning GET fleet:hb:$NODE 2>/dev/null)
  if [ -z "$TS" ]; then
    [ "$(cat $STATE.$NODE 2>/dev/null)" != "missing" ] && {
      curl -s -d "homefleet: $NODE heartbeat MISSING" ntfy.sh/agent-watchdog-rsm-8f2k1d >/dev/null
      echo missing > $STATE.$NODE; }
    continue
  fi
  EPOCH=$(date -d "$TS" +%s 2>/dev/null || echo 0)
  AGE=$(( NOW - EPOCH ))
  if [ $AGE -gt 1200 ]; then
    [ "$(cat $STATE.$NODE 2>/dev/null)" != "stale" ] && {
      curl -s -d "homefleet: $NODE heartbeat stale (${AGE}s)" ntfy.sh/agent-watchdog-rsm-8f2k1d >/dev/null
      echo stale > $STATE.$NODE; }
  else
    [ -f $STATE.$NODE ] && rm -f $STATE.$NODE
  fi
done
