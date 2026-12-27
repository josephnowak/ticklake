#!/bin/bash
# QUESTDB=RELEASE_DIRECTORY run.sh BINARY WORK_DIRECTORY < cases
#
# A line of the cases is one of
#   node local|s3 FLUSH_MS FLUSH_MB tls|plain [log]
#                                             start a node of ticklake, on a new directory or below $LAKE
#                                             (s3://BUCKET/testing/ticklake-RUN), maybe with a log on the disk
#   server nosync|adaptive [KEY=VALUE …]      start QuestDB with this commit mode and more settings
#   ticklake SHAPE PRODUCERS BATCH SECONDS [RATE WINDOW_MS]
#   questdb  SHAPE PRODUCERS BATCH SECONDS [RATE WINDOW_MS]
#   read ROWS                                 ask the server that runs
#   bulk ticklake|questdb ROWS_IN_MILLIONS DAYS sorted|mixed MEMORY_MB|SENDERS
#   idle                                      the CPU that the server uses when nothing happens
# One server runs at a time, and its data is deleted when it stops.
set -u
binary=$1; work=$2; node=; server=; url=; connection=; runs=0
mkdir -p "$work"
stop() {
    if [ -n "$node" ]; then kill "$node" 2>/dev/null; wait "$node" 2>/dev/null; fi
    if [[ $url == s3* ]]; then "$binary" delete "$url"; fi
    if [ -n "$server" ]; then "$QUESTDB/bin/questdb.sh" stop -d "$work/questdb" > /dev/null 2>&1; fi
    node=; server=; url=; rm -rf "$work/questdb" "$work/lake" "$work/log"
}
trap stop EXIT
while read -r what a b c d rest; do
    case $what in
    '' | '#'*) ;;
    node)
        stop
        if [ "$a" = s3 ]; then runs=$((runs + 1)); url=$LAKE/$runs; else url="file://$work/lake"; fi
        "$binary" node "$url" "$b" "$c" "$d" ${rest:+"$work/log"} > "$work/node.log" 2>&1 & node=$!
        for _ in $(seq 300); do grep -q ready "$work/node.log" && break; sleep 0.2; done
        echo "{\"server\": \"ticklake\", \"store\": \"${url%%:*}\", \"flush_ms\": $b, \"flush_mb\": $c, \"net\": \"$d\", \"log\": \"$rest\"}";;
    server)
        stop; mkdir -p "$work/questdb/conf"
        connection="ws::addr=127.0.0.1:9000"
        [ "$a" = adaptive ] && connection="$connection;request_durable_ack=local;durable_ack_keepalive_interval_millis=10"
        # shellcheck disable=SC2086
        printf '%s\n' http.net.bind.to=127.0.0.1:9000 http.min.enabled=false pg.enabled=false line.tcp.enabled=false \
            telemetry.enabled=false "cairo.commit.mode=$a" $b $c $d $rest > "$work/questdb/conf/server.conf"
        "$QUESTDB/bin/questdb.sh" start -d "$work/questdb" > "$work/server.log" 2>&1 < /dev/null
        for _ in $(seq 300); do curl -s "http://127.0.0.1:9000/exec?query=select%201" | grep -q dataset && break; sleep 0.2; done
        server=$(pgrep -f 'QuestDB-Runtime' | head -1)
        echo "{\"server\": \"questdb\", \"mode\": \"$a\", \"settings\": \"$b $c $d $rest\"}";;
    read)
        if [ -n "$node" ]; then timeout 300 "$binary" read ticklake "$url" "$a" 2>&1 < /dev/null | tail -40
        else timeout 300 "$binary" read questdb "$connection" "$a" 2>&1 < /dev/null | tail -40; fi;;
    bulk)
        # No server of ours takes part in it.
        if [ "$a" = ticklake ]; then stop; mkdir -p "$work"; to=${LAKE:-file://$work/lake}; pid=self
        else to=$connection; pid=$server; rest="$rest $work/questdb/db"; fi
        # shellcheck disable=SC2086
        SERVER_PID=$pid timeout 500 "$binary" bulk "$a" "$to" "$b" "$c" "$d" $rest 2>&1 < /dev/null | tail -4
        [ "$a" = ticklake ] && [ -n "${LAKE:-}" ] && "$binary" delete "$LAKE"; rm -rf "$work/lake";;
    idle)
        used() { awk '{print $14 + $15}' "/proc/${node:-$server}/stat"; }
        before=$(used); sleep 4
        echo "{\"idle_cores\": $(( $(used) - before ))e-2, \"seconds\": 4}" | sed 's/$/ (divide by the seconds)/' ;;
    ticklake)
        # shellcheck disable=SC2086
        SERVER_PID=$node timeout 240 "$binary" ticklake "$url" "$a" "$b" "$c" "$d" $rest 2>&1 < /dev/null | tail -4;;
    questdb)
        # shellcheck disable=SC2086
        SERVER_PID=$server timeout 240 "$binary" questdb "$connection" "$a" "$b" "$c" "$d" $rest 2>&1 < /dev/null | tail -4;;
    esac
done
