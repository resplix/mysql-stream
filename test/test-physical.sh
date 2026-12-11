#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/.."
bin="${MYSQL_STREAM_BIN:-./target/debug/mysql-stream}"
image="${MYSQL_IMAGE:-mysql:8.4}"
password=local-test-password
work="$(mktemp -d)"
containers=()
cleanup() {
  if (("${#containers[@]}")); then docker rm -fv "${containers[@]}" >/dev/null 2>&1 || true; fi
  rm -rf "$work"
}
trap cleanup EXIT

sql() { docker exec "$1" env MYSQL_PWD="$password" mysql -uroot -Nse "$2"; }
ready() {
  for _ in {1..60}; do
    if [[ "$(sql "$1" 'select @@skip_networking' 2>/dev/null || true)" == 0 ]]; then return; fi
    sleep 1
  done
  docker logs --tail 30 "$1"
  return 1
}

source="$(docker run -d --network none -e "MYSQL_ROOT_PASSWORD=$password" "$image")"
containers+=("$source")
ready "$source"
sql "$source" 'create database relaytest; create table relaytest.items(id int primary key, payload varchar(32)) engine=InnoDB; insert into relaytest.items values (1,"retained"), (2,"restored"); set global innodb_fast_shutdown=0;'
docker stop --time 60 "$source" >/dev/null
test "$(docker inspect -f '{{.State.ExitCode}}' "$source")" = 0
docker cp "$source:/var/lib/mysql/." - > "$work/source.tar"

"$bin" backup-transfer --source "$work/source.tar" --state-dir "$work/archive" --output "$work/archive.tar"
"$bin" backup-transfer --source "$work/source.tar" --state-dir "$work/archive" --output "$work/archive.tar"
cmp "$work/source.tar" "$work/archive.tar"
identity="$("$bin" verify-backup --source "$work/source.tar")"
read -r bytes digest < <(python3 -c 'import json,sys; value=json.load(sys.stdin); print(value["bytes"],value["blake3"])' <<< "$identity")
"$bin" verify-backup --source "$work/archive.tar" --bytes "$bytes" --blake3 "$digest"
cp "$work/archive.tar" "$work/changed.tar"
python3 - "$work/changed.tar" <<'PYTHON'
import sys
with open(sys.argv[1], "r+b") as file:
    byte = file.read(1)
    file.seek(0)
    file.write(bytes([byte[0] ^ 1]))
PYTHON
if "$bin" verify-backup --source "$work/changed.tar" --bytes "$bytes" --blake3 "$digest"; then
  echo "same-length archive corruption was accepted" >&2
  exit 1
fi
relay=(backup-transfer --mode relay --source "$work/source.tar"
  --state-dir "$work/relay" --destination-state-dir "$work/destination"
  --output "$work/relay.tar" --relay-max-bytes 2097232 --destination-max-bytes 2097232)
"$bin" "${relay[@]}"
"$bin" "${relay[@]}"
cmp "$work/source.tar" "$work/relay.tar"

for mode in archive relay; do
  restored="$(docker create --network none -e "MYSQL_ROOT_PASSWORD=$password" "$image")"
  containers+=("$restored")
  docker cp - "$restored:/var/lib/mysql" < "$work/$mode.tar"
  docker start "$restored" >/dev/null
  ready "$restored"
  test "$(sql "$restored" 'select group_concat(payload order by id) from relaytest.items')" = retained,restored
done
echo 'Verified archive and bounded relay transfers and independently restored the InnoDB rows from each.'
