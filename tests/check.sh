#!/usr/bin/env bash
# Self-check: runs rows 1-13 (Details 1 §5.4 + Details 2 §4) unattended
# on one machine over 127.0.0.1. Run from the repository root:
#     tests/check.sh            (port 5000)
#     PORT=5055 tests/check.sh  (another port)
# Every row prints PASS or FAIL; the exit code is the number of failures.

PORT=${PORT:-5000}
C="./client 127.0.0.1 $PORT"
PASS=0
FAIL=0
LOG=tests/logs
mkdir -p "$LOG"

pass() { echo "  PASS  row $1: $2"; PASS=$((PASS + 1)); }
fail() { echo "  FAIL  row $1: $2"; FAIL=$((FAIL + 1)); }
check() { # row, description, condition-result(0/1)
    if [ "$3" -eq 0 ]; then pass "$1" "$2"; else fail "$1" "$2"; fi
}
first() { "$@" 2>/dev/null | head -n 1; }

fdcount() { # number of open descriptors of a pid
    if [ -d "/proc/$1/fd" ]; then ls "/proc/$1/fd" | wc -l | tr -d ' '
    else lsof -p "$1" 2>/dev/null | tail -n +2 | grep -vE ' (txt|cwd|rtd|mem) ' | wc -l | tr -d ' '; fi
}
zombies_of() { # zombie children of a pid
    ps -o stat=,ppid= -A 2>/dev/null | awk -v p="$1" '$2 == p && $1 ~ /^Z/' | wc -l | tr -d ' '
}
wait_state() { # id, wanted first-line, max seconds
    local i=0
    while [ $i -lt $(($3 * 10)) ]; do
        [ "$(first $C status "$1")" = "$1 $2" ] && return 0
        sleep 0.1; i=$((i + 1))
    done
    return 1
}
start_server() { ./server "$PORT" >>"$LOG/server.log" 2>&1 & SERVER=$!; sleep 0.5; }
start_worker() { ./worker 127.0.0.1 "$PORT" "${1:-1}" >>"$LOG/worker.log" 2>&1 & WORKER=$!; sleep 0.5; }
cleanup() { kill -TERM $WORKER $SERVER 2>/dev/null; wait 2>/dev/null; }
trap cleanup EXIT

rm -rf jobs.log out "$LOG"/*.log
pkill -x server 2>/dev/null; pkill -x worker 2>/dev/null; sleep 0.3

echo "== row 1: build and start"
make >"$LOG/make.log" 2>&1
start_server; start_worker 1
grep -q "^server: listening on port $PORT" "$LOG/server.log" &&
grep -q "^worker: connected to 127.0.0.1:$PORT, K=1" "$LOG/worker.log"
check 1 "three executables, start lines printed" $?

echo "== row 2: echo hello"
ID=$(first $C submit "echo hello" 10); sleep 2
[ -n "$ID" ] && [ "$(first $C status "$ID")" = "$ID DONE 0" ] && [ "$(first $C fetch "$ID")" = "hello" ]
check 2 "id, DONE 0, hello ($ID)" $?

echo "== row 3: exit codes"
A=$(first $C submit "exit 3" 10); B=$(first $C submit "ls /nonexistent" 10); sleep 2
SA=$(first $C status "$A"); SB=$(first $C status "$B")
[ "$SA" = "$A DONE 3" ] && { [ "$SB" = "$B DONE 2" ] || [ "$SB" = "$B DONE 1" ]; } &&
$C fetch "$B" 2>/dev/null | grep -q "No such file"
check 3 "$SA / $SB, output has 'No such file'" $?

echo "== row 4: timeout"
ID=$(first $C submit "sleep 100" 2); sleep 4
[ "$(first $C status "$ID")" = "$ID KILLED TIMEOUT" ] && ! pgrep -xf "sleep 100" >/dev/null
check 4 "KILLED TIMEOUT, pgrep finds nothing" $?

echo "== row 5: cancel"
ID=$(first $C submit "sleep 30" 60); sleep 1
S1=$(first $C status "$ID"); S2=$(first $C cancel "$ID"); sleep 0.5; S3=$(first $C status "$ID")
[ "$S1" = "$ID RUNNING" ] && [ "$S2" = "$ID CANCELLED" ] && [ "$S3" = "$ID CANCELLED" ] &&
! pgrep -xf "sleep 30" >/dev/null
check 5 "RUNNING; CANCELLED; CANCELLED; nothing running" $?

echo "== row 6: K=1, three sleep 3"
I1=$(first $C submit "sleep 3" 10); I2=$(first $C submit "sleep 3" 10); I3=$(first $C submit "sleep 3" 10)
MAX=0; T=0
while [ $T -lt 24 ]; do
    N=$(pgrep -xfc "sleep 3" 2>/dev/null || pgrep -xf "sleep 3" | wc -l); N=$(echo $N | tr -d ' ')
    [ "$N" -gt "$MAX" ] && MAX=$N
    [ "$(first $C status $I3)" = "$I3 DONE 0" ] && [ "$(first $C status $I1)" = "$I1 DONE 0" ] &&
        [ "$(first $C status $I2)" = "$I2 DONE 0" ] && break
    sleep 0.5; T=$((T + 1))
done
[ "$MAX" -le 1 ] && [ $T -lt 24 ]
check 6 "never more than 1 running (max=$MAX), all DONE 0 within 12 s" $?

echo "== row 7: eight clients at once"
rm -f "$LOG"/ids.*
for i in 1 2 3 4 5 6 7 8; do (first $C submit "sleep 2" 10 >"$LOG/ids.$i") & done
wait_ids_start=$(date +%s); sleep 2
IDS=$(cat "$LOG"/ids.* | sort -u)
NIDS=$(echo "$IDS" | grep -c .)
OK=1
for i in $(seq 1 50); do
    ALL=1; for id in $IDS; do [ "$(first $C status $id)" = "$id DONE 0" ] || ALL=0; done
    [ $ALL -eq 1 ] && { OK=0; break; }; sleep 0.5
done
[ "$NIDS" -eq 8 ] && [ $OK -eq 0 ]
check 7 "8 different ids, all DONE 0 within 25 s" $?

echo "== row 8: a silent client does not block others"
if command -v nc >/dev/null; then
    (sleep 15 | nc 127.0.0.1 "$PORT" >/dev/null 2>&1) & NC=$!
    sleep 0.5
    T0=$(date +%s); ID=$(first $C submit "echo x" 10); T1=$(date +%s)
    kill $NC 2>/dev/null; pkill -f "nc 127.0.0.1 $PORT" 2>/dev/null
    [ -n "$ID" ] && [ $((T1 - T0)) -le 2 ]
    check 8 "submit got its id within 2 s ($ID)" $?
else fail 8 "nc not installed (apt install netcat-openbsd)"; fi

echo "== row 9: unknown id"
U="${ID%%-*}-99999"                     # e.g. T12-99999
OUT=$(first $C status "$U"); $C status "$U" >/dev/null 2>&1; RC=$?
[ "$OUT" = "$U UNKNOWN" ] && [ $RC -eq 2 ]
check 9 "'$OUT', exit $RC" $?

echo "== row 10: no zombies"
sleep 1
Z=$(zombies_of $WORKER)
[ "$Z" -eq 0 ]
check 10 "zombies under worker: $Z" $?

echo "== row 11: no descriptor leaks over 100 jobs"
sleep 1
S0=$(fdcount $SERVER); W0=$(fdcount $WORKER)
LAST=""
for i in $(seq 1 100); do LAST=$(first $C submit "echo hi" 10); done
wait_state "$LAST" "DONE 0" 30
sleep 1
S1=$(fdcount $SERVER); W1=$(fdcount $WORKER)
[ "$S0" = "$S1" ] && [ "$W0" = "$W1" ]
check 11 "server fds $S0 -> $S1, worker fds $W0 -> $W1" $?

echo "== row 12: SIGTERM"
ID=$(first $C submit "sleep 30" 60); sleep 1
kill -TERM $WORKER; sleep 2
ST=$(first $C status "$ID")
WGONE=0; kill -0 $WORKER 2>/dev/null && WGONE=1
kill -TERM $SERVER; sleep 2
SGONE=0; kill -0 $SERVER 2>/dev/null && SGONE=1
wait $SERVER $WORKER 2>/dev/null
start_server
SNEW=0; kill -0 $SERVER 2>/dev/null || SNEW=1
grep -q "Address already in use" "$LOG/server.log" && SNEW=1
[ "$ST" = "$ID KILLED SIGNAL 9" ] && [ $WGONE -eq 0 ] && [ $SGONE -eq 0 ] && [ $SNEW -eq 0 ] &&
! pgrep -xf "sleep 30" >/dev/null
check 12 "$ST; worker exited; server exited; new server started" $?

echo "== row 13: kill -9 the server, nothing lost"
start_worker 1
A=$(first $C submit "echo alpha" 10); sleep 1                 # A finishes
B=$(first $C submit "sleep 3; echo beta" 20); sleep 0.5       # B is RUNNING
Cq=$(first $C submit "echo gamma" 10)                         # C waits (K=1)
SB=$(first $C status "$B"); SC=$(first $C status "$Cq")
kill -9 $SERVER; wait $SERVER 2>/dev/null
kill -TERM $WORKER; wait $WORKER 2>/dev/null
start_server; start_worker 1
SA=$(first $C status "$A"); FA=$(first $C fetch "$A")
D=$(first $C submit "echo delta" 10)
wait_state "$B" "DONE 0" 15; wait_state "$Cq" "DONE 0" 10; wait_state "$D" "DONE 0" 10
FB=$($C fetch "$B" 2>/dev/null | head -1); FC=$(first $C fetch "$Cq")
NA=${A##*-}; ND=${D##*-}
[ "$SB" = "$B RUNNING" ] && [ "$SC" = "$Cq QUEUED" ] &&
[ "$SA" = "$A DONE 0" ] && [ "$FA" = "alpha" ] &&
[ "$(first $C status $B)" = "$B DONE 0" ] && [ "$FB" = "beta" ] &&
[ "$(first $C status $Cq)" = "$Cq DONE 0" ] && [ "$FC" = "gamma" ] &&
[ "$ND" -eq $((NA + 3)) ]
check 13 "A=$SA/$FA, B ran again -> $FB, C -> $FC, D=$D continues" $?

echo
echo "passed $PASS, failed $FAIL   (logs in $LOG/)"
exit $FAIL
