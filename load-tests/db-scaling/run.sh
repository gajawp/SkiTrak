#!/usr/bin/env bash
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
root=$(cd "$here/../.." && pwd)
py="$root/consumer-v3/.venv/bin/python"
"$py" -c 'import psycopg'
export SCALING_PASSWORD
SCALING_PASSWORD=$("$py" -c 'import secrets; print(secrets.token_hex(24))')
project="skitrak-scale-$("$py" -c 'import secrets; print(secrets.token_hex(6))')"
compose=(docker compose -p "$project" -f "$here/compose.yaml")
cleanup() { "${compose[@]}" down -v --remove-orphans; }
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
"${compose[@]}" up -d
for service in shard-a shard-b shard-c; do
  ready=0
  for ((i=0; i<120; i++)); do
    if "${compose[@]}" exec -T "$service" pg_isready -h 127.0.0.1 -U postgres >/dev/null 2>&1; then
      ready=1; break
    fi
    sleep 1
  done
  if ((ready == 0)); then
    "${compose[@]}" logs --tail=12 "$service" >&2
    exit 1
  fi
done
port() { "${compose[@]}" port "$1" 5432 | awk -F: 'NR==1 {print $NF}'; }
export SCALING_PORT_A SCALING_PORT_B SCALING_PORT_C
SCALING_PORT_A=$(port shard-a)
SCALING_PORT_B=$(port shard-b)
SCALING_PORT_C=$(port shard-c)
"$py" "$here/benchmark.py" "$@"
