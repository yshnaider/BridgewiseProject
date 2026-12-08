#!/bin/bash
# One-time init: create the StockPulse topics. Safe to re-run (--if-not-exists).
set -euo pipefail

BOOTSTRAP="${BOOTSTRAP:-kafka:9092}"
TOPICS=/opt/kafka/bin/kafka-topics.sh

log() { echo "[kafka-init] $*"; }

log "waiting for broker at $BOOTSTRAP"
for i in $(seq 1 60); do
  if "$TOPICS" --bootstrap-server "$BOOTSTRAP" --list >/dev/null 2>&1; then
    break
  fi
  if [ "$i" -eq 60 ]; then
    log "broker not reachable, giving up"
    exit 1
  fi
  sleep 2
done

log "creating topics"
"$TOPICS" --bootstrap-server "$BOOTSTRAP" --create --if-not-exists --topic prices     --partitions 3 --replication-factor 1
"$TOPICS" --bootstrap-server "$BOOTSTRAP" --create --if-not-exists --topic prices.dlq --partitions 1 --replication-factor 1

for t in prices prices.dlq; do
  "$TOPICS" --bootstrap-server "$BOOTSTRAP" --describe --topic "$t"
done
log "done"
