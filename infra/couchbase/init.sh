#!/bin/bash
# One-time init for Couchbase CE: cluster, bucket, alternate address, index.
# Idempotent: every step checks whether it is already done.
set -euo pipefail

HOST="${CB_HOST:-couchbase}"                           # where this script reaches the REST API
NODE_NAME="${CB_NODE_NAME:-couchbase.stockpulse.internal}" # node name in the cluster map (must be an FQDN)
BUCKET="${CB_BUCKET:-stockpulse}"
REST="http://$HOST:8091"
QUERY="http://$HOST:8093/query/service"
CLI=/opt/couchbase/bin/couchbase-cli
AUTH=(-u "$CB_USER" -p "$CB_PASS")
INDEX=idx_analysis_score

log() { echo "[couchbase-init] $*"; }

# retry <attempts> <command...>: run until it succeeds, sleeping 2s between tries.
retry() {
  local attempts=$1; shift
  for i in $(seq 1 "$attempts"); do
    if "$@"; then return 0; fi
    sleep 2
  done
  log "gave up after $attempts attempts: $*"
  return 1
}

query() {
  curl -s -u "$CB_USER:$CB_PASS" "$QUERY" --data-urlencode "statement=$1"
}

log "waiting for REST API at $REST"
# No -f: any HTTP answer counts (an initialized cluster answers 401 without credentials).
retry 90 curl -s -o /dev/null "$REST/pools"

# 1. Cluster
if curl -sf -o /dev/null -u "$CB_USER:$CB_PASS" "$REST/pools/default"; then
  log "cluster already initialized"
else
  # Give the node a resolvable name (not 127.0.0.1) so other containers can reach
  # the addresses the cluster map hands out.
  log "naming node '$NODE_NAME'"
  "$CLI" node-init -c "$HOST" "${AUTH[@]}" --node-init-hostname "$NODE_NAME"
  log "cluster-init"
  "$CLI" cluster-init -c "$HOST" \
    --cluster-username "$CB_USER" --cluster-password "$CB_PASS" \
    --cluster-name stockpulse \
    --services data,index,query \
    --cluster-ramsize 512 --cluster-index-ramsize 256 \
    --index-storage-setting default
fi

# 2. Bucket
if curl -sf -o /dev/null -u "$CB_USER:$CB_PASS" "$REST/pools/default/buckets/$BUCKET"; then
  log "bucket '$BUCKET' already exists"
else
  log "creating bucket '$BUCKET'"
  "$CLI" bucket-create -c "$HOST" "${AUTH[@]}" \
    --bucket "$BUCKET" --bucket-type couchbase \
    --bucket-ramsize 256 --bucket-replica 0 --enable-flush 1 --wait
fi

# 3. Alternate address for the host. Ports are published 1:1, so only the
#    hostname differs. An SDK that bootstraps with couchbase://localhost sees
#    that it matches the alternate address and uses the "external" network.
log "setting alternate address hostname=localhost"
"$CLI" setting-alternate-address -c "$HOST" "${AUTH[@]}" --set --node "$NODE_NAME" --hostname localhost

# 4. Index for GET /v1/analysis (filter + sort by score, ties by ticker).
create_index() {
  query "CREATE INDEX $INDEX IF NOT EXISTS ON \`$BUCKET\`(score DESC, ticker) WHERE META().id LIKE 'analysis::%'" \
    | grep -q '"status": *"success"'
}
index_online() {
  query "SELECT RAW state FROM system:indexes WHERE name = '$INDEX'" | grep -q '"online"'
}
log "creating index $INDEX"
retry 60 create_index
log "waiting for index to be online"
retry 60 index_online

log "done"
