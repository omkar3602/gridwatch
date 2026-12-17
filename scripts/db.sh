#!/bin/bash
# GridWatch's own Postgres on port 5434, kept in .local/pg. It never touches the server on 5432.
set -euo pipefail
cd "$(dirname "$0")/.."
BIN=${PG_BIN:-/opt/homebrew/opt/postgresql@17/bin}; D="$PWD/.local/pg"
case "${1:-}" in
  start) [ -d "$D" ] || { mkdir -p .local; "$BIN/initdb" -D "$D" -U gridwatch -A trust -E UTF8 >/dev/null; }
         "$BIN/pg_ctl" -D "$D" -l "$PWD/.local/pg.log" -w \
           -o "-p 5434 -c listen_addresses=127.0.0.1 -c unix_socket_directories='' -c shared_buffers=256MB" start ;;
  stop)  "$BIN/pg_ctl" -D "$D" stop ;;
  load)  DB=${2:-gridwatch}; "$BIN/createdb" -h 127.0.0.1 -p 5434 -U gridwatch "$DB"
         "$BIN/psql" -h 127.0.0.1 -p 5434 -U gridwatch -d "$DB" -v ON_ERROR_STOP=1 -q -f pipeline/schema.sql ;;
  psql)  shift; exec "$BIN/psql" -h 127.0.0.1 -p 5434 -U gridwatch "$@" ;;
  *) echo "usage: $0 start|stop|load [db]|psql ..."; exit 1 ;;
esac
