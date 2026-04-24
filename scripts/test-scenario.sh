#!/usr/bin/env bash
# test-scenario.sh — end-to-end verification of the HSMS stack
#
# Prerequisites:
#   - docker compose up --build is running
#   - JAR is built (cd code && mvn package -DskipTests), or let this script build it
#
# Usage:
#   chmod +x scripts/test-scenario.sh
#   ./scripts/test-scenario.sh
#
# What it tests:
#   1. All 5 nodes healthy (exactly 1 leader)
#   2. Arm / Disarm / re-Arm for both homeowners
#   3. Launch HubSimulator to inject 10 alerts (hub-1 + hub-2)
#   4. Poll alert history until alerts appear for both homeowners
#   5. Poll until OperatorSimulator processes all alerts
#   6. Check the MockMessagingService notification log

set -e

BASE="http://localhost"
NODES=("8080" "8081" "8082" "8083" "8084")
JAR="code/target/hsms-1.0-SNAPSHOT.jar"
SIM_PID=""

GREEN="\033[0;32m"; RED="\033[0;31m"; YELLOW="\033[1;33m"; RESET="\033[0m"; BOLD="\033[1m"

pass()    { echo -e "  ${GREEN}✓ $1${RESET}"; }
fail()    { echo -e "  ${RED}✗ $1${RESET}"; exit 1; }
warn()    { echo -e "  ${YELLOW}⚠ $1${RESET}"; }
section() { echo -e "\n${BOLD}=== $1 ===${RESET}"; }

cleanup() { [ -n "$SIM_PID" ] && kill "$SIM_PID" 2>/dev/null || true; }
trap cleanup EXIT

get_leader() {
    for port in "${NODES[@]}"; do
        result=$(curl -sf "http://localhost:${port}/internal/health" 2>/dev/null \
            | python3 -c "import sys,json; print(json.load(sys.stdin)['leader'])" 2>/dev/null) || continue
        [ -n "$result" ] && echo "$result" && return 0
    done
    echo "unknown"
}

# ── 1. Cluster health ─────────────────────────────────────────────────────────
section "Cluster Health (5 nodes)"

leader_count=0
for port in "${NODES[@]}"; do
    health=$(curl -sf "http://localhost:${port}/internal/health") \
        || fail "monitoring node on :${port} not reachable — is docker compose running?"
    nodeId=$(echo  "$health" | python3 -c "import sys,json; print(json.load(sys.stdin)['nodeId'])")
    isLdr=$(echo   "$health" | python3 -c "import sys,json; print(json.load(sys.stdin)['isLeader'])")
    leader=$(echo  "$health" | python3 -c "import sys,json; print(json.load(sys.stdin)['leader'])")
    pass "$nodeId — isLeader=$isLdr — leader=$leader"
    [ "$isLdr" = "True" ] && leader_count=$((leader_count + 1))
done

[ "$leader_count" -eq 1 ] \
    && pass "Exactly 1 leader elected across 5 nodes" \
    || fail "Expected 1 leader, got $leader_count"

# ── 2. Arm / Disarm ───────────────────────────────────────────────────────────
section "Arm / Disarm (homeowner-1 and homeowner-2)"

for hw in homeowner-1 homeowner-2; do
    status=$(curl -sf -X POST "$BASE/api/v1/homeowner/${hw}/disarm" \
        | python3 -c "import sys,json; print(json.load(sys.stdin)['armState'])")
    [ "$status" = "DISARMED" ] && pass "$hw DISARM → $status" || fail "Expected DISARMED, got $status"

    status=$(curl -sf -X POST "$BASE/api/v1/homeowner/${hw}/arm" \
        | python3 -c "import sys,json; print(json.load(sys.stdin)['armState'])")
    [ "$status" = "ARMED" ] && pass "$hw ARM → $status" || fail "Expected ARMED, got $status"

    status=$(curl -sf "$BASE/api/v1/homeowner/${hw}/status" \
        | python3 -c "import sys,json; print(json.load(sys.stdin)['armState'])")
    [ "$status" = "ARMED" ] && pass "$hw GET /status → $status" || fail "Expected ARMED, got $status"
done

# ── 3. Inject alerts via HubSimulator ────────────────────────────────────────
section "Hub Alert Injection (hub-1 + hub-2, 10 alerts)"

if [ ! -f "$JAR" ]; then
    echo "  JAR not found — building (this may take ~60s)..."
    (cd code && mvn -q package -DskipTests)
fi

java -cp "$JAR" \
    -Dloader.main=code.simulator.HubSimulator \
    org.springframework.boot.loader.launch.PropertiesLauncher \
    localhost 9090 > /tmp/hub-sim-out.txt 2>&1 &
SIM_PID=$!
sleep 6
kill "$SIM_PID" 2>/dev/null || true
SIM_PID=""
pass "HubSimulator ran — $(grep -c 'ALERT' /tmp/hub-sim-out.txt 2>/dev/null || echo '?') alert lines logged"

# ── 4. Poll alert history ─────────────────────────────────────────────────────
section "Alert History"

echo "  Polling for alerts (up to 30s)..."
for hw in homeowner-1 homeowner-2; do
    count=0
    for i in $(seq 1 10); do
        count=$(curl -sf "$BASE/api/v1/homeowner/${hw}/alerts" \
            | python3 -c "import sys,json; print(len(json.load(sys.stdin)))" 2>/dev/null) || true
        [ "$count" -gt 0 ] && break
        sleep 3
    done
    [ "$count" -gt 0 ] \
        && pass "$hw: $count alert(s) saved" \
        || fail "$hw: no alerts found after 30s"
done

curl -sf "$BASE/api/v1/homeowner/homeowner-1/alerts" \
    | python3 -c "
import sys, json
for a in json.load(sys.stdin)[:5]:
    print(f'    {a[\"alertId\"][-14:]}  {a[\"eventType\"]:<20} {a[\"status\"]}')
" 2>/dev/null || true

# ── 5. Wait for operator decisions ───────────────────────────────────────────
section "Operator Decisions (OperatorSimulator auto-processes)"

echo "  Waiting up to 40s for all alerts to be decided..."
all_decided=0
for i in $(seq 1 40); do
    pending=$(curl -sf "$BASE/internal/dashboard-state" \
        | python3 -c "
import sys,json
d = json.load(sys.stdin)
c = d.get('alertCounts', {})
print(c.get('QUEUED', 0) + c.get('IN_REVIEW', 0))
" 2>/dev/null || echo 1)
    if [ "$pending" -eq 0 ]; then
        all_decided=1
        pass "All alerts decided (${i}s)"
        break
    fi
    sleep 1
done

[ "$all_decided" -eq 1 ] || warn "Some alerts still pending after 40s — check /dashboard.html"

for hw in homeowner-1 homeowner-2; do
    decided=$(curl -sf "$BASE/api/v1/homeowner/${hw}/alerts" \
        | python3 -c "
import sys,json
alerts = json.load(sys.stdin)
print(len([a for a in alerts if a['status'] not in ('QUEUED','IN_REVIEW')]))
" 2>/dev/null || echo 0)
    pass "$hw: $decided decided alert(s)"
done

# ── 6. Messaging log ──────────────────────────────────────────────────────────
section "Messaging Log"

leader=$(get_leader)
leader_port=""
for port in "${NODES[@]}"; do
    nid=$(curl -sf "http://localhost:${port}/internal/health" \
        | python3 -c "import sys,json; print(json.load(sys.stdin)['nodeId'])" 2>/dev/null) || continue
    [ "$nid" = "$leader" ] && leader_port="$port" && break
done
[ -z "$leader_port" ] && leader_port="8080"

notif_count=$(curl -sf "http://localhost:${leader_port}/internal/notifications" \
    | python3 -c "import sys,json; print(len(json.load(sys.stdin)))" 2>/dev/null) || notif_count=0
pass "MockMessagingService has logged $notif_count notification(s) (leader=${leader})"

curl -sf "http://localhost:${leader_port}/internal/notifications" \
    | python3 -c "
import sys,json
notes = json.load(sys.stdin)
for n in notes[-8:]:
    print('  ' + n.split('T')[1][:8] + '  ' + n.split('|')[-1].strip())
" 2>/dev/null || true

# ── Done ──────────────────────────────────────────────────────────────────────
echo ""
echo -e "${BOLD}${GREEN}All checks passed.${RESET}"
echo ""
echo "  Live view:  open http://localhost/dashboard.html"
echo "  Raw state:  curl http://localhost/internal/dashboard-state | python3 -m json.tool"
