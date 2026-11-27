#!/bin/bash
# Rotation-safety test for siastats (v2): appends really go to the file,
# checks spaced around the 5s commit interval.
rm -rf /tmp/rot && mkdir -p /tmp/rot && cd /tmp/rot

mklines() { # $1=count, $2=start_index, $3=file
  for i in $(seq $2 $(( $2 + $1 - 1 ))); do
    printf '{"level":"info","ts":"2026-11-27T%02d:%02d:00Z","logger":"rhp4.siamux","caller":"v4/server.go:1344","msg":"RPC success","peerAddress":"10.0.0.1:555","streamID":"a","rpc":"ReadSector","elapsed":0.1}\n' $(( ($i/60) % 24 )) $(( $i % 60 )) >> "$3"
  done
}

count() {
  curl -s localhost:8788/api/summary | python3 -c 'import json,sys; d=json.load(sys.stdin); print(d["status"]["lines_total"])'
}

mklines 100 0 test.log
SIASTATS_LOG=/tmp/rot/test.log SIASTATS_DB=/tmp/rot/test.db SIASTATS_PORT=8788 \
  python3 /opt/siastats/siastats.py >/tmp/rot/mon.log 2>&1 &
MON=$!
sleep 7
A=$(count); echo "A initial 100:            $A (want 100)"

mklines 100 100 test.log; sleep 7
B=$(count); echo "B +100 pre-roll:          $B (want 200)"

# roll style 1: copytruncate
cp test.log test.log.1 && truncate -s 0 test.log
mklines 100 200 test.log; sleep 7
C=$(count); echo "C after copytruncate+100: $C (want 300)"

# roll style 2: mv + recreate
mv test.log test.log.2 && : > test.log
mklines 100 300 test.log; sleep 7
D=$(count); echo "D after mv+recreate+100:  $D (want 400)"

# restart: kill monitor, add lines, restart, add more
kill $MON; sleep 1
mklines 50 400 test.log
SIASTATS_LOG=/tmp/rot/test.log SIASTATS_DB=/tmp/rot/test.db SIASTATS_PORT=8788 \
  python3 /opt/siastats/siastats.py >/tmp/rot/mon2.log 2>&1 &
MON2=$!
sleep 7
mklines 50 450 test.log; sleep 7
E=$(count); echo "E after restart+100:      $E (want 500)"
kill $MON2 2>/dev/null
echo "----"
python3 - << EOF
vals = dict(A=$A, B=$B, C=$C, D=$D, E=$E)
want = dict(A=100, B=200, C=300, D=400, E=500)
bad = {k: (vals[k], want[k]) for k in want if vals[k] != want[k]}
print("RESULT:", "PASS - exact counts across copytruncate, mv+recreate, restart" if not bad else "FAIL %s" % bad)
EOF
grep -c . /tmp/rot/test.log test.log.1 test.log.2 2>/dev/null | sed 's/^/lines in /'
