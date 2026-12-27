#!/bin/sh
# install runner as a launchd daemon (macOS)
set -e
DIR="/Users/shaner/homefleet-node"
mkdir -p "$DIR"
cp -r "$(dirname "$0")/../runner" "$DIR/"
[ -f "$DIR/runner/.env" ] || { echo "put runner/.env in place first"; exit 1; }
PLIST="/Users/shaner/Library/LaunchAgents/com.homefleet.runner.plist"
cat > "$PLIST" <<PL
<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0"><dict>
  <key>Label</key><string>com.homefleet.runner</string>
  <key>ProgramArguments</key><array>
    <string>/usr/bin/python3</string><string>$DIR/runner/agent_runner.py</string>
  </array>
  <key>RunAtLoad</key><true/>
  <key>KeepAlive</key><true/>
  <key>StandardOutPath</key><string>$DIR/runner.log</string>
  <key>StandardErrorPath</key><string>$DIR/runner.err</string>
</dict></plist>
PL
launchctl unload "$PLIST" 2>/dev/null || true
launchctl load "$PLIST"
echo "installed. logs: $DIR/runner.log"
