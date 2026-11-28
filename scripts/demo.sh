#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
mkdir -p evidence
wait_count() {
  for i in $(seq 1 90); do
    result=$(docker compose exec -T trino trino --output-format TSV --execute "$1" 2>/dev/null || true)
    if [[ "$result" == "$2" ]]; then return 0; fi
    sleep 5
  done
  echo "Timeout: $1; inspect docker compose logs spark trino connect" >&2
  return 1
}
docker compose up -d
wait_count 'SELECT count(*) FROM iceberg.silver.robot_history' 2
docker compose exec -T postgres psql -U factory -d factory -v ON_ERROR_STOP=1 < postgres/demo.sql
wait_count 'SELECT count(*) FROM iceberg.silver.robot_history' 6
docker ps | tee evidence/docker-ps.txt
docker compose ps -a | tee evidence/compose-ps.txt
docker compose logs --no-color --tail 100 spark | tee evidence/spark-log.txt
docker compose exec -T trino trino --execute "$(cat sql/analytics.sql)" | tee evidence/analytics.txt
docker compose exec -T trino trino --execute "$(cat sql/verify.sql)" | tee evidence/verify.txt
echo 'Check that all six verification columns are true.'
