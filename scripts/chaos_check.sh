#!/usr/bin/env bash
# Verify the pipeline's defences after `make chaos`. Prints PASS/FAIL for each check.
set -uo pipefail
cd "$(dirname "$0")/.."
set -a; . ./.env; set +a

sql() { docker exec -e PGPASSWORD="$POSTGRES_PASSWORD" postgres psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -tAc "$1"; }
failures=0
check() {  # check <description> <actual> <expected>
  if [ "$2" = "$3" ]; then echo "PASS  $1 ($2)"; else echo "FAIL  $1 (got $2, expected $3)"; failures=$((failures + 1)); fi
}

dlq=$(docker exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 \
        --topic grid.dlq --from-beginning --timeout-ms 10000 --formatter-property print.key=true 2>/dev/null)
malformed=$(grep -c '^CHAOS-MALFORMED' <<< "$dlq")
schema=$(grep -c '^CHAOS-SCHEMA' <<< "$dlq")
# Each chaos run adds 3 + 2 DLQ messages, so check the ratio rather than an absolute count
check "malformed messages reached the DLQ (multiple of 3)" "$(( malformed > 0 && malformed % 3 == 0 ))" 1
check "schema violations reached the DLQ (multiple of 2)"  "$(( schema > 0 && schema % 2 == 0 ))" 1
check "malformed messages labelled malformed_json" \
      "$(grep '^CHAOS-MALFORMED' <<< "$dlq" | grep -vc 'malformed_json')" 0

check "late reading dropped by the watermark (rows with 999999 MW)" \
      "$(sql "SELECT count(*) FROM generation_readings WHERE generation_mw = 999999")" 0
check "no duplicate readings in Postgres (rows - unique keys)" \
      "$(sql "SELECT count(*) - count(DISTINCT (fuel_type, start_time)) FROM generation_readings")" 0
check "no CHAOS rows leaked into Postgres" \
      "$(sql "SELECT count(*) FROM generation_readings WHERE fuel_type LIKE 'CHAOS%'")" 0

echo
if [ "$failures" -eq 0 ]; then echo "All defences held."; else echo "$failures check(s) failed."; exit 1; fi
