#!/usr/bin/env bash
# ============================================================================
# zeptort chaos-monkey demo
# ============================================================================
#
# A ~60-second live demo showing the Agent VM Phase 1 supervision story:
# spawn → kill -9 → auto-restart → backoff → daemon crash → recovery sweep.
#
# Requirements:
#   - zeptort installed at /usr/local/bin/zeptort (or in PATH)
#   - systemd unit `zeptort.service` running (see deploy/systemd/)
#   - A config with [external_agents] — see deploy/systemd/zeptort.service
#     Environment= lines for the zeptoclaw routing workaround
#
# Usage:
#   ./chaos-monkey.sh           # full demo with pauses for audience reactions
#   PAUSE=0 ./chaos-monkey.sh   # skip pauses (for CI / dry-run testing)
#   FAST=1 ./chaos-monkey.sh    # short pauses (for rehearsal)
#
# The demo is idempotent — you can re-run it and it will clean up prior state.
# ============================================================================

set -euo pipefail

# ----- styling ---------------------------------------------------------------
if [[ -t 1 ]]; then
    BOLD=$'\033[1m'
    DIM=$'\033[2m'
    RED=$'\033[31m'
    GREEN=$'\033[32m'
    YELLOW=$'\033[33m'
    BLUE=$'\033[34m'
    MAGENTA=$'\033[35m'
    CYAN=$'\033[36m'
    RESET=$'\033[0m'
else
    BOLD= DIM= RED= GREEN= YELLOW= BLUE= MAGENTA= CYAN= RESET=
fi

banner() {
    echo
    echo "${BOLD}${CYAN}━━━ $* ━━━${RESET}"
}

narrate() {
    echo "${BOLD}${BLUE}>>${RESET} $*"
}

cmd() {
    echo "${DIM}\$${RESET} ${YELLOW}$*${RESET}"
}

ok() {
    echo "${GREEN}✓${RESET} $*"
}

fail() {
    echo "${RED}✗${RESET} $*" >&2
}

pause() {
    local secs="${1:-2}"
    if [[ "${PAUSE:-1}" == "0" ]]; then
        return
    fi
    if [[ "${FAST:-0}" == "1" ]]; then
        secs=1
    fi
    sleep "$secs"
}

# Strip ANSI color + cursor codes from `zeptort status` output and cap
# line count. zeptoclaw emits a "Thinking..." spinner which lands in the
# Recent-output section of zeptort status — useless during narration.
show_status() {
    local name="$1"
    local lines="${2:-12}"
    zeptort status "$name" 2>&1 \
        | sed -E 's/\x1b\[[0-9;]*[mGKHJA-Za-z]//g; s/\r//g; s/  +/ /g' \
        | grep -v 'Thinking\.\.\.' \
        | head -"$lines"
}

# Read the State: line from `zeptort status`. Returns "missing" if no record.
get_state() {
    local name="$1"
    if ! zeptort status "$name" >/dev/null 2>&1; then
        echo "missing"
        return
    fi
    zeptort status "$name" 2>/dev/null \
        | awk -F: '/^State:/ {gsub(/ /,""); print $2; exit}'
}

# Block until the named agent's state is "exited" (or missing). Halt is
# fire-and-forget — the watcher needs a moment to reap the child and
# remove it from the in-memory live map. Without this wait, the next
# `zeptort run` with the same name fails with HTTP 409 conflict.
wait_for_exit() {
    local name="$1"
    local timeout="${2:-15}"
    local i
    for ((i = 0; i < timeout * 2; i++)); do
        local state
        state=$(get_state "$name")
        if [[ "$state" == "exited" || "$state" == "missing" ]]; then
            return 0
        fi
        sleep 0.5
    done
    return 1
}

# ----- pre-flight ------------------------------------------------------------

if ! command -v zeptort >/dev/null 2>&1; then
    fail "zeptort not in PATH. Install to /usr/local/bin and retry."
    exit 1
fi

if ! command -v zeptoclaw >/dev/null 2>&1; then
    fail "zeptoclaw not in PATH. Install via https://zeptoclaw.com/setup.sh and retry."
    exit 1
fi

AGENT_NAME="chaos-monkey-demo"

# Config path: on Pi/Linux the systemd unit uses /home/zeptoclaw/zeptort.toml,
# on Mac the default is ~/.zeptort/zeptort.toml. Override with ZEPTORT_CONFIG
# if you want to run the demo against a config elsewhere.
ZEPTORT_CONFIG="${ZEPTORT_CONFIG:-$HOME/.zeptort/zeptort.toml}"

banner "PRE-FLIGHT"
cmd "zeptort ping"
if zeptort ping; then
    ok "daemon reachable"
else
    fail "daemon not reachable. Start it with: sudo systemctl start zeptort"
    exit 1
fi

# Clean any stale agent from a previous run so the demo is idempotent.
# Halt is fire-and-forget; the next spawn fails with HTTP 409 if the
# watcher hasn't reaped the child yet, so block until exited.
existing_state=$(get_state "$AGENT_NAME")
if [[ "$existing_state" != "missing" && "$existing_state" != "exited" ]]; then
    cmd "zeptort halt $AGENT_NAME  # cleanup from previous run"
    zeptort halt "$AGENT_NAME" 2>/dev/null || true
    if wait_for_exit "$AGENT_NAME" 10; then
        ok "prior agent reaped"
    else
        fail "prior agent did not exit within 10s — aborting"
        exit 1
    fi
fi

# ----- Act 1: spawn & verify -------------------------------------------------

banner "ACT 1 — SPAWN ZEPTOCLAW UNDER SUPERVISION"
narrate "Launch a real AI agent (zeptoclaw) with restart=always. The daemon"
narrate "becomes its supervisor — like systemd, but with a durable journal."
pause 3

# We supervise /bin/sleep 300 rather than `zeptoclaw agent -m ...` on purpose:
#   - sleep is long-running, so the child is guaranteed alive during Acts 2-4
#     when we're killing it. A zeptoclaw agent call completes in 6-10s and
#     leaves nothing to kill for the rest of the script.
#   - sleep has no LLM dependency — the demo is about the SUPERVISOR's
#     behavior, not about whether the LLM gateway is up that day.
#   - no respawn storm: `--restart always` on a command that exits naturally
#     every few seconds leads to an unkillable respawn loop that burns the
#     restart budget between the script's final halt and the next run.
#
# Narration: "In production, this would be `zeptoclaw agent` or
# `zeptoclaw daemon`. We're using sleep so you can see what the supervisor
# does without the noise of an in-flight LLM call."
cmd "zeptort run --name $AGENT_NAME --restart always --max-restarts 10 -- /bin/sleep 300"
zeptort run --name "$AGENT_NAME" \
    --restart always \
    --max-restarts 10 \
    -- /bin/sleep 300
pause 2

cmd "zeptort status $AGENT_NAME"
show_status "$AGENT_NAME" 10
pause 3

# ----- Act 2: kill -9 once, watch it respawn ---------------------------------

banner "ACT 2 — CHAOS MONKEY PULL #1 (SIGKILL -9)"
narrate "Kill the agent with SIGKILL. No chance for cleanup. The supervisor"
narrate "should notice within 100ms and restart it."
pause 3

get_pid() {
    zeptort status "$AGENT_NAME" 2>/dev/null \
        | awk -F: '/^PID:/ {gsub(/ /,""); print $2; exit}' \
        | tr -d '-'
}

PID_BEFORE=$(get_pid)
narrate "current supervised pid = ${BOLD}${PID_BEFORE:-<none>}${RESET}"
pause 1

if [[ -n "${PID_BEFORE}" && "${PID_BEFORE}" != "0" ]]; then
    cmd "kill -9 ${PID_BEFORE}"
    kill -9 "${PID_BEFORE}" 2>/dev/null || true
    ok "child process killed"
fi
pause 2

cmd "zeptort status $AGENT_NAME"
show_status "$AGENT_NAME" 10
PID_AFTER=$(get_pid)
if [[ -n "${PID_AFTER}" && "${PID_AFTER}" != "${PID_BEFORE}" ]]; then
    ok "supervisor respawned the agent with new pid = ${BOLD}${PID_AFTER}${RESET}"
else
    narrate "(respawn may still be in flight — check restart counter above)"
fi
pause 3

# ----- Act 3: kill -9 again, watch backoff -----------------------------------

banner "ACT 3 — RAPID-FIRE CHAOS (BACKOFF KICKS IN)"
narrate "Keep killing. The counter should climb relentlessly — and you'll"
narrate "see the exponential backoff kick in (100ms, 200ms, 400ms, 800ms)"
narrate "between each restart. The supervisor doesn't thrash in a tight loop."
pause 3

# Five rapid kills. Between each kill we need a short delay to let the
# supervisor actually respawn the child (otherwise get_pid returns the
# stale pid of a process we already killed). 0.6s is enough for exponential
# backoff rounds 1-5 (100 + 200 + 400 + 800 + 1600 = 3.1s cumulative).
for i in 1 2 3 4 5; do
    # Wait for a live pid to appear — the supervisor's backoff sleep may
    # still be in progress from the prior round.
    for wait in 1 2 3 4 5 6; do
        PID=$(get_pid)
        [[ -n "${PID}" && "${PID}" != "0" && "${PID}" != "-" ]] && break
        sleep 0.25
    done
    if [[ -n "${PID}" && "${PID}" != "0" && "${PID}" != "-" ]]; then
        cmd "kill -9 ${PID}  # round ${i}/5"
        kill -9 "${PID}" 2>/dev/null || true
        sleep 0.5
    else
        narrate "(round ${i}: no live pid — supervisor in backoff)"
    fi
done
pause 1

cmd "zeptort status $AGENT_NAME"
show_status "$AGENT_NAME" 10
pause 3

# ----- Act 4: kill the daemon itself -----------------------------------------

banner "ACT 4 — KILL THE SUPERVISOR ITSELF"
narrate "Now the big one: kill the zeptort daemon. Its supervised child"
narrate "becomes an orphan. When the daemon restarts, the recovery sweep"
narrate "finds the orphan in the SQLite registry and resurrects it."
pause 3

DAEMON_PID=$(pgrep -x zeptort | head -1 || true)
narrate "daemon pid = ${BOLD}${DAEMON_PID:-<unknown>}${RESET}"
pause 1

if command -v systemctl >/dev/null 2>&1 && systemctl is-active --quiet zeptort 2>/dev/null; then
    # systemd path (Pi / Linux): systemd auto-restarts after the kill.
    cmd "sudo systemctl kill -s SIGKILL zeptort"
    sudo systemctl kill -s SIGKILL zeptort
    ok "daemon hard-killed via systemd"
    pause 2

    cmd "sudo systemctl start zeptort    # (systemd also auto-restarts)"
    sudo systemctl start zeptort || true
else
    # Manual/Mac path: kill by pid, then respawn the daemon ourselves so
    # the recovery-sweep narrative still works. This is the "stand-in for
    # systemd" when running the demo on a laptop without a service manager.
    if [[ -n "${DAEMON_PID}" ]]; then
        cmd "kill -9 ${DAEMON_PID}"
        kill -9 "${DAEMON_PID}" 2>/dev/null || true
        ok "daemon hard-killed"
        pause 2

        cmd "zeptort daemon --config $ZEPTORT_CONFIG &  # respawning (stand-in for systemd)"
        nohup zeptort daemon --config "$ZEPTORT_CONFIG" \
            > /tmp/zeptort-chaos-daemon.log 2>&1 &
        disown
        ok "daemon respawning"
    else
        fail "could not find daemon pid — is zeptort actually running?"
    fi
fi

# Wait for daemon to come back up. Recovery-sweep respawns block HTTP
# server startup: each orphan in `running` state triggers an awaited
# respawn_recovered() before `run()` gets to the HTTP bind. Backoff
# accumulates (100ms → 200ms → 400ms...), so we give it up to 30s
# rather than 10 to survive a registry with a few stale orphans.
DAEMON_READY=0
for i in $(seq 1 30); do
    if zeptort ping >/dev/null 2>&1; then
        ok "daemon is back (after ${i}s)"
        DAEMON_READY=1
        break
    fi
    sleep 1
done
if [[ "${DAEMON_READY}" != "1" ]]; then
    fail "daemon did not come back within 30s — Act 4 cannot continue"
    fail "  check /tmp/zeptort-chaos-daemon.log for startup errors"
    exit 1
fi
# Give the supervisor a beat to resurrect the orphaned child before we
# query status — otherwise we catch it mid-respawn and see stale data.
pause 2

cmd "zeptort status $AGENT_NAME"
show_status "$AGENT_NAME" 10
pause 2

# ----- Act 5: audit chain ----------------------------------------------------

banner "ACT 5 — HASH-CHAINED AUDIT TRAIL"
narrate "Every lifecycle event survived the crash. The journal is a"
narrate "SHA-256 hash chain — tamper with any entry and the chain breaks."
pause 3

cmd "zeptort audit"
zeptort audit
pause 3

# ----- outro -----------------------------------------------------------------

banner "DEMO COMPLETE"
narrate "What you just saw:"
echo "  ${GREEN}•${RESET} ${BOLD}Agent VM Phase 1${RESET} — tokio-supervised external processes"
echo "  ${GREEN}•${RESET} ${BOLD}Instant restart${RESET} on SIGKILL, with exponential backoff"
echo "  ${GREEN}•${RESET} ${BOLD}Recovery sweep${RESET} — survives a daemon crash"
echo "  ${GREEN}•${RESET} ${BOLD}Hash-chained audit${RESET} — tamper-evident event log"
echo
narrate "${DIM}$ zeptort halt ${AGENT_NAME}${RESET}  ${DIM}# cleanup${RESET}"
zeptort halt "$AGENT_NAME" 2>/dev/null || true
wait_for_exit "$AGENT_NAME" 8 || fail "agent did not exit cleanly after halt"
ok "done"
