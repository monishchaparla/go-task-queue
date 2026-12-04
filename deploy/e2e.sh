#!/usr/bin/env bash
# End-to-end check of the Compose stack (run by CI, works locally with Docker):
# 1,000 jobs through the real API, then the dashboard API, Prometheus and the
# database must all agree on the done count.
set -euo pipefail
cd "$(dirname "$0")"
N=${N:-1000}
compose() { docker compose -f docker-compose.yml "$@"; }

compose up -d --build --wait
trap 'compose logs --tail=50 queued; compose down -v' EXIT

go run ../cmd/queuectl -addr 127.0.0.1:7070 enqueue -queue default -n "$N"
go run ../cmd/queuectl -addr 127.0.0.1:7070 wait -http http://127.0.0.1:7071 -queue default -done "$N" -timeout 3m

db=$(compose exec -T postgres psql -U queue -tAc "SELECT count(*) FROM jobs WHERE queue='default' AND state='done'")
api=$(curl -fsS http://127.0.0.1:7071/v1/stats | python3 -c 'import json,sys; print([q["done"] for q in json.load(sys.stdin)["queues"] if q["queue"]=="default"][0])')
echo "db=$db api=$api"
[ "$db" = "$N" ] && [ "$api" = "$N" ]

# Prometheus scrapes every 5s; give it a few scrapes to see the final value.
for i in $(seq 1 30); do
  prom=$(curl -fsS 'http://127.0.0.1:9090/api/v1/query' --data-urlencode 'query=queue_jobs{queue="default",state="done"}' \
    | python3 -c 'import json,sys; r=json.load(sys.stdin)["data"]["result"]; print(r[0]["value"][1] if r else "")')
  [ "$prom" = "$N" ] && break
  sleep 2
done
echo "prometheus=$prom"
[ "$prom" = "$N" ]
curl -fsS -o /dev/null http://127.0.0.1:7071/dashboard
echo "compose e2e OK: $N jobs done; database, API and Prometheus agree"
