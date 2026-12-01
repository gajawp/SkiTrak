#!/usr/bin/env bash
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
root=$(cd "$here/../.." && pwd)
cd "$root"
py="$root/consumer-v3/.venv/bin/python"
"$py" -c 'import psycopg,pika,psycopg_pool'
for file in client-part2/target/classes/LoadClient.class server-v2/output/ski-servlet.war consumer/target/consumer-1.0-SNAPSHOT.jar; do
  [[ -f "$file" ]] || { echo "Missing Part 4 build: $file" >&2; exit 1; }
done
export SCALING_PASSWORD API_PORT
SCALING_PASSWORD=$("$py" -c 'import secrets;print(secrets.token_hex(24))')
API_PORT=$("$py" -c 'import socket; s=socket.socket(); s.bind(("127.0.0.1",0)); print(s.getsockname()[1]); s.close()')
project="skitrak-e2e-$("$py" -c 'import secrets;print(secrets.token_hex(6))')"
compose=(docker compose -p "$project" -f "$here/compose.yaml")
cleanup() { "${compose[@]}" down -v --remove-orphans; }
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
"${compose[@]}" up -d --wait
port() { "${compose[@]}" port "$1" "$2" | awk -F: 'NR==1 {print $NF}'; }
export SCALING_PORT_A SCALING_PORT_B SCALING_PORT_C RABBITMQ_PORT E2E_BASE E2E_HOT E2E_MGMT E2E_CONTAINER_IDS
SCALING_PORT_A=$(port shard-a 5432)
SCALING_PORT_B=$(port shard-b 5432)
SCALING_PORT_C=$(port shard-c 5432)
RABBITMQ_PORT=$(port broker 5672)
E2E_BASE="http://127.0.0.1:$(port ingest 8080)/ski-servlet"
E2E_HOT="http://127.0.0.1:$(port leaderboard 9090)"
E2E_MGMT="http://127.0.0.1:$(port broker 15672)"
E2E_CONTAINER_IDS=$("${compose[@]}" ps -q)
export RABBITMQ_HOST=127.0.0.1 RABBITMQ_USER=skitrak RABBITMQ_VHOST=/ RABBITMQ_PASSWORD="$SCALING_PASSWORD"
"$py" "$here/measure.py" "$@"
