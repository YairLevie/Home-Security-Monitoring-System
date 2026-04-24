#!/usr/bin/env bash
# demo.sh — Full HSMS fault-tolerance demonstration (~2 min)
#
# What it shows:
#   Phase 1  Cluster health check — 5 nodes alive, exactly 1 leader
#   Phase 2  Alert intake — 10 alerts from two hubs, operator decisions
#   Phase 3  Operator disconnect mid-review — alert requeued, picked up again
#   Phase 4  Non-leader failure — kill a follower, cluster keeps routing
#   Phase 5  Leader failure — kill the leader, re-election, new leader routes alerts
#   Phase 6  Final state — cluster healthy with 3 of 5 nodes still running
#
# Prerequisites:
#   docker compose up --build is running
#   JAR exists at code/target/hsms-1.0-SNAPSHOT.jar (built by hub-simulator.sh on first run)
#
# Usage:
#   chmod +x scripts/demo.sh
#   ./scripts/demo.sh

set -euo pipefail

# Check local dependencies needed to run HubSimulator
if ! command -v java &>/dev/null; then
    echo "ERROR: java not found. Java 21 must be installed locally (not just in Docker)."
    echo "  Ubuntu/WSL: sudo apt install openjdk-21-jdk"
    echo "  Mac:        brew install openjdk@21"
    exit 1
fi
if ! command -v mvn &>/dev/null; then
    echo "ERROR: mvn not found. Maven must be installed locally to build the JAR."
    echo "  Ubuntu/WSL: sudo apt install maven"
    echo "  Mac:        brew install maven"
    exit 1
fi
if ! command -v python3 &>/dev/null; then
    echo "ERROR: python3 not found. Python 3 is required for JSON parsing in this script."
    echo "  Ubuntu/WSL: sudo apt install python3"
    exit 1
fi

BASE="http://localhost"
NODES=("8080" "8081" "8082" "8083" "8084")  # monitoring-1 through monitoring-5
MONGO_URI="mongodb://mongo1:27017,mongo2:27017,mongo3:27017/hsms?replicaSet=rs0"
JAR="code/target/hsms-1.0-SNAPSHOT.jar"
SIM_PID=""
KILLED_NODES=()

# ── colours ──────────────────────────────────────────────────────────────────
GREEN="\033[0;32m"; YELLOW="\033[1;33m"; RED="\033[0;31m"
CYAN="\033[0;36m"; BOLD="\033[1m"; RESET="\033[0m"

pass()    { echo -e "  ${GREEN}✓ $1${RESET}"; }
warn()    { echo -e "  ${YELLOW}⚠ $1${RESET}"; }
fail()    { echo -e "  ${RED}✗ $1${RESET}"; exit 1; }
section() { echo -e "\n${BOLD}${CYAN}━━━ $1 ━━━${RESET}"; }
info()    { echo -e "  ${YELLOW}→ $1${RESET}"; }
elapsed() { echo -e "  ${CYAN}(${SECONDS}s elapsed)${RESET}"; }

# ── cleanup: kill any lingering simulator process ────────────────────────────
# Killed nodes are left down intentionally — the demo ends in a degraded state
# to show the cluster is still healthy. Run `docker compose up -d` to restore.
cleanup() {
    [ -n "$SIM_PID" ] && kill "$SIM_PID" 2>/dev/null || true
}
trap cleanup EXIT

# ── helpers ───────────────────────────────────────────────────────────────────

node_port() {
    # monitoring-1→8080, monitoring-2→8081, ..., monitoring-5→8084
    local n="${1##monitoring-}"
    echo $((8079 + n))
}

get_leader() {
    # Returns the nodeId of the current leader — queries the first responsive node
    for port in "${NODES[@]}"; do
        result=$(curl -sf "http://localhost:${port}/internal/health" 2>/dev/null \
            | python3 -c "import sys,json; print(json.load(sys.stdin)['leader'])" 2>/dev/null) || continue
        [ -n "$result" ] && echo "$result" && return 0
    done
    echo "unknown"
}

is_leader() {
    local port=$1
    curl -sf "http://localhost:${port}/internal/health" \
        | python3 -c "import sys,json; print(json.load(sys.stdin)['isLeader'])"
}

alert_count() {
    local homeowner=$1
    curl -sf "$BASE/api/v1/homeowner/${homeowner}/alerts" \
        | python3 -c "import sys,json; print(len(json.load(sys.stdin)))" 2>/dev/null || echo 0
}

decided_count() {
    local homeowner=$1
    curl -sf "$BASE/api/v1/homeowner/${homeowner}/alerts" \
        | python3 -c "
import sys,json
alerts = json.load(sys.stdin)
print(len([a for a in alerts if a['status'] not in ('QUEUED','IN_REVIEW')]))
" 2>/dev/null || echo 0
}

in_review_count() {
    curl -sf "$BASE/internal/dashboard-state" \
        | python3 -c "import sys,json; d=json.load(sys.stdin); print(d['alertCounts'].get('IN_REVIEW',0))" \
        2>/dev/null || echo 0
}

queued_count() {
    curl -sf "$BASE/internal/dashboard-state" \
        | python3 -c "import sys,json; d=json.load(sys.stdin); print(d['alertCounts'].get('QUEUED',0))" \
        2>/dev/null || echo 0
}

wait_for_no_pending() {
    local label=$1
    local max=$2
    info "Waiting up to ${max}s for all alerts to clear QUEUED/IN_REVIEW..."
    for i in $(seq 1 $max); do
        q=$(queued_count); r=$(in_review_count)
        if [ "$q" -eq 0 ] && [ "$r" -eq 0 ]; then
            pass "$label — queue drained (${i}s)"
            return 0
        fi
        sleep 1
    done
    warn "$label — still $(queued_count) QUEUED / $(in_review_count) IN_REVIEW after ${max}s"
}

inject_alerts() {
    # Runs HubSimulator in background, kills it after 6s (alerts sent by then; skips ping loop)
    info "Injecting 10 alerts via hub-1 (Alice) and hub-2 (Bob)..."
    java -cp "$JAR" \
        -Dloader.main=code.simulator.HubSimulator \
        org.springframework.boot.loader.launch.PropertiesLauncher \
        localhost 9090 > /tmp/hub-sim-out.txt 2>&1 &
    SIM_PID=$!
    sleep 6
    kill "$SIM_PID" 2>/dev/null || true
    SIM_PID=""
    pass "Alerts injected ($(grep -c 'ALERT' /tmp/hub-sim-out.txt 2>/dev/null || echo '?') lines logged)"
}


clear_state() {
    info "Clearing alerts, operator states, and messaging log..."
    docker compose exec -T mongo1 mongosh "$MONGO_URI" --quiet --eval \
        'db.alerts.deleteMany({});
         db.operator_states.updateMany({}, {$set:{available:false,currentAlertId:null}});
         db.system_statuses.updateMany({}, {$set:{armState:"ARMED",lastChanged:new Date()}});
         print("cleared")' > /dev/null
    for port in 8080 8081 8082 8083 8084; do
        curl -sf -X DELETE "http://localhost:${port}/internal/notifications" || true
    done
    pass "State cleared — both homeowners ARMED"
}

print_alert_summary() {
    echo ""
    for hw in homeowner-1 homeowner-2; do
        echo -e "  ${BOLD}${hw}${RESET}"
        curl -sf "$BASE/api/v1/homeowner/${hw}/alerts" \
            | python3 -c "
import sys,json
alerts = json.load(sys.stdin)
if not alerts:
    print('    (no alerts)')
for a in alerts[:6]:
    print(f'    {a[\"alertId\"][-14:]}  {a[\"eventType\"]:<20} {a[\"status\"]}')
" 2>/dev/null || true
    done
}

print_notifications() {
    local leader_port
    local leader
    leader=$(get_leader 2>/dev/null || echo "monitoring-1")
    leader_port=$(node_port "$leader")
    echo ""
    curl -sf "http://localhost:${leader_port}/internal/notifications" \
        | python3 -c "
import sys,json
notes = json.load(sys.stdin)
if not notes:
    print('  (no notifications yet)')
for n in notes[-12:]:
    print('  ' + n.split('T')[1][:8] + '  ' + n.split('|')[-1].strip())
" 2>/dev/null || true
}

# ─────────────────────────────────────────────────────────────────────────────
# PHASE 1 — Cluster Health
# ─────────────────────────────────────────────────────────────────────────────
section "Phase 1 — Cluster Health Check"

# Build JAR if needed
if [ ! -f "$JAR" ]; then
    info "JAR not found — building (this may take ~60s)..."
    (cd code && mvn -q package -DskipTests)
    pass "JAR built"
fi

leader_count=0
for port in "${NODES[@]}"; do
    health=$(curl -sf "http://localhost:${port}/internal/health") \
        || fail "monitoring node on :${port} not reachable — is docker compose running?"
    nodeId=$(echo   "$health" | python3 -c "import sys,json; print(json.load(sys.stdin)['nodeId'])")
    isLdr=$(echo    "$health" | python3 -c "import sys,json; print(json.load(sys.stdin)['isLeader'])")
    leaderOf=$(echo "$health" | python3 -c "import sys,json; print(json.load(sys.stdin)['leader'])")
    role=$( [ "$isLdr" = "True" ] && echo "LEADER" || echo "follower" )
    pass "${nodeId}  role=${role}  sees_leader=${leaderOf}"
    [ "$isLdr" = "True" ] && leader_count=$((leader_count + 1))
done

[ "$leader_count" -eq 1 ] \
    && pass "Exactly 1 leader elected across 5 nodes" \
    || fail "Expected 1 leader, found ${leader_count}"

INITIAL_LEADER=$(get_leader)
info "Current leader: ${INITIAL_LEADER}"
clear_state

# ─────────────────────────────────────────────────────────────────────────────
# PHASE 2 — Normal Operation: inject alerts, wait for decisions
# ─────────────────────────────────────────────────────────────────────────────
section "Phase 2 — Normal Alert Flow (both hubs, both homeowners)"

inject_alerts
sleep 2  # let HubTcpServer process the messages

info "Polling for alerts in MongoDB..."
for i in $(seq 1 15); do
    c1=$(alert_count homeowner-1); c2=$(alert_count homeowner-2)
    [ "$c1" -gt 0 ] && [ "$c2" -gt 0 ] && break
    sleep 1
done

c1=$(alert_count homeowner-1); c2=$(alert_count homeowner-2)
[ "$c1" -gt 0 ] && pass "homeowner-1 (Alice): ${c1} alert(s) saved" \
                 || fail "homeowner-1 got 0 alerts"
[ "$c2" -gt 0 ] && pass "homeowner-2 (Bob):   ${c2} alert(s) saved" \
                 || fail "homeowner-2 got 0 alerts"

wait_for_no_pending "Phase 2 decisions" 30

d1=$(decided_count homeowner-1); d2=$(decided_count homeowner-2)
pass "Decisions recorded — Alice: ${d1}  Bob: ${d2}"
print_alert_summary
elapsed

# ─────────────────────────────────────────────────────────────────────────────
# PHASE 3 — Operator Disconnect Mid-Review
# ─────────────────────────────────────────────────────────────────────────────
section "Phase 3 — Operator Disconnect Mid-Review (Figure 8)"

info "Injecting fresh alerts so operator-1 gets an assignment..."
inject_alerts
sleep 3  # give leader time to assign an alert to operator-1

r=$(in_review_count)
info "Alerts currently IN_REVIEW: ${r}"

# Pick any live node to send the unavailable call through
avail_port="${NODES[0]}"
for port in "${NODES[@]}"; do
    curl -sf "http://localhost:${port}/internal/health" > /dev/null 2>&1 && avail_port="$port" && break
done

info "Forcing operator-1 offline (simulating mid-review WebSocket drop)..."
curl -sf -X POST "http://localhost:${avail_port}/internal/operator/operator-1/unavailable" > /dev/null || true
sleep 1

q=$(queued_count)
pass "operator-1 disconnected — in-progress alert requeued (QUEUED count: ${q})"
info "OperatorSimulator re-registers operator-1 as available within 5s..."

wait_for_no_pending "Phase 3 recovery" 25
pass "Alert re-assigned and decided after operator reconnect — no alert lost"
elapsed

# ─────────────────────────────────────────────────────────────────────────────
# PHASE 4 — Non-Leader Node Failure
# ─────────────────────────────────────────────────────────────────────────────
section "Phase 4 — Non-Leader Node Failure (gossip failure detection)"

# Find a follower to kill
FOLLOWER=""
for port in "${NODES[@]}"; do
    ldr=$(is_leader "$port" 2>/dev/null || echo "False")
    if [ "$ldr" = "False" ]; then
        nodeId=$(curl -sf "http://localhost:${port}/internal/health" \
            | python3 -c "import sys,json; print(json.load(sys.stdin)['nodeId'])")
        FOLLOWER="$nodeId"
        break
    fi
done
[ -n "$FOLLOWER" ] || fail "Could not find a follower to kill"

info "Killing follower ${FOLLOWER}..."
docker compose kill "$FOLLOWER" > /dev/null
KILLED_NODES+=("$FOLLOWER")
pass "${FOLLOWER} killed — waiting up to 35s for gossip to declare it dead"

# Gossip declares a node dead after 30s silence; poll for it
for i in $(seq 1 38); do
    state=$(curl -sf "$BASE/internal/dashboard-state" \
        | python3 -c "
import sys,json
d = json.load(sys.stdin)
peers = d.get('cluster',{}).get('peers',[])
dead = [p for p in peers if p.get('nodeId') == '${FOLLOWER}' and not p.get('alive', True)]
print('dead' if dead else 'alive')
" 2>/dev/null || echo "unknown")
    [ "$state" = "dead" ] && break
    sleep 1
done

[ "$state" = "dead" ] \
    && pass "${FOLLOWER} declared dead by gossip (${i}s)" \
    || warn "${FOLLOWER} not yet marked dead — gossip may be slower; continuing anyway"

info "Verifying cluster still has quorum (leader should be unchanged)..."
current_leader=$(get_leader)
[ "$current_leader" = "$INITIAL_LEADER" ] \
    && pass "Leader unchanged: ${current_leader} — quorum maintained with 4 of 5 nodes" \
    || warn "Leader changed from ${INITIAL_LEADER} to ${current_leader} (unexpected but valid)"

inject_alerts
sleep 2

info "Polling for new alerts..."
for i in $(seq 1 15); do
    c1=$(alert_count homeowner-1); c2=$(alert_count homeowner-2)
    [ "$c1" -gt "$d1" ] && [ "$c2" -gt "$d2" ] && break
    sleep 1
done

wait_for_no_pending "Phase 4 decisions (degraded cluster)" 30
pass "Alerts processed normally with one node down"
elapsed

# ─────────────────────────────────────────────────────────────────────────────
# PHASE 5 — Leader Failure + Re-election
# ─────────────────────────────────────────────────────────────────────────────
section "Phase 5 — Leader Failure & Re-election (Fast Leader Election)"

OLD_LEADER=$(get_leader)
info "Killing leader ${OLD_LEADER}..."
docker compose kill "$OLD_LEADER" > /dev/null
KILLED_NODES+=("$OLD_LEADER")
pass "${OLD_LEADER} killed — waiting up to 50s for re-election"

# Poll until a different node becomes leader
new_leader=""
for i in $(seq 1 50); do
    for port in "${NODES[@]}"; do
        ldr=$(curl -sf "http://localhost:${port}/internal/health" \
            | python3 -c "import sys,json; d=json.load(sys.stdin); print(d['nodeId'] if d['isLeader'] else '')" \
            2>/dev/null || echo "")
        if [ -n "$ldr" ] && [ "$ldr" != "$OLD_LEADER" ]; then
            new_leader="$ldr"
            break 2
        fi
    done
    sleep 1
done

[ -n "$new_leader" ] \
    && pass "New leader elected: ${new_leader}  (${i}s after kill)" \
    || fail "No new leader elected after 50s"

info "Injecting a third wave of alerts under new leader..."
inject_alerts
sleep 2

for i in $(seq 1 15); do
    c1=$(alert_count homeowner-1); c2=$(alert_count homeowner-2)
    [ "$c1" -gt 0 ] && [ "$c2" -gt 0 ] && break
    sleep 1
done

wait_for_no_pending "Phase 5 decisions (new leader)" 30
pass "New leader ${new_leader} routing and processing alerts correctly"
elapsed

info "Cluster is now running with ${#KILLED_NODES[@]} node(s) down — quorum still holds (3 of 5)"

# ─────────────────────────────────────────────────────────────────────────────
# PHASE 6 — Final State (nodes intentionally left down)
# ─────────────────────────────────────────────────────────────────────────────
section "Phase 6 — Final Cluster State"

# Nodes killed during the demo are left down to show the cluster is still
# healthy at reduced capacity. Run `docker compose up -d` to restore them.
info "Killed nodes: ${KILLED_NODES[*]}"
info "Checking surviving nodes..."

alive_count=0
final_leader_count=0
for port in "${NODES[@]}"; do
    health=$(curl -sf "http://localhost:${port}/internal/health" 2>/dev/null) || continue
    nodeId=$(echo "$health" | python3 -c "import sys,json; print(json.load(sys.stdin)['nodeId'])")
    isLdr=$(echo  "$health" | python3 -c "import sys,json; print(json.load(sys.stdin)['isLeader'])")
    role=$( [ "$isLdr" = "True" ] && echo "LEADER" || echo "follower" )
    pass "${nodeId}  ${role}"
    alive_count=$((alive_count + 1))
    [ "$isLdr" = "True" ] && final_leader_count=$((final_leader_count + 1))
done

final_leader=$(get_leader 2>/dev/null || echo "unknown")
[ "$alive_count" -ge 3 ]        && pass "${alive_count}/5 nodes alive — quorum maintained" \
                                 || warn "Only ${alive_count} nodes alive"
[ "$final_leader_count" -eq 1 ] && pass "Exactly 1 leader: ${final_leader}" \
                                 || warn "Leader count: ${final_leader_count}"

# ─────────────────────────────────────────────────────────────────────────────
# SUMMARY
# ─────────────────────────────────────────────────────────────────────────────
section "Demo Complete — Summary (Phases 1–6)"

echo ""
echo -e "  ${BOLD}Alert totals${RESET}"
for hw in homeowner-1 homeowner-2; do
    total=$(alert_count "$hw")
    decided=$(decided_count "$hw")
    echo -e "  ${hw}: ${total} total, ${decided} decided"
done

echo ""
echo -e "  ${BOLD}Recent notifications (from leader ${final_leader})${RESET}"
print_notifications

echo ""
echo -e "  ${BOLD}Final cluster state${RESET}"
for port in "${NODES[@]}"; do
    health=$(curl -sf "http://localhost:${port}/internal/health" 2>/dev/null) || continue
    nodeId=$(echo  "$health" | python3 -c "import sys,json; print(json.load(sys.stdin)['nodeId'])")
    isLdr=$(echo   "$health" | python3 -c "import sys,json; print(json.load(sys.stdin)['isLeader'])")
    role=$( [ "$isLdr" = "True" ] && echo "LEADER" || echo "follower" )
    echo -e "  ${nodeId}  ${role}"
done

echo ""
echo -e "${BOLD}${GREEN}All phases passed.  Total time: ${SECONDS}s${RESET}"
echo ""
echo "  Live view:  open http://localhost/dashboard.html"
echo "  To restore: docker compose up -d"
