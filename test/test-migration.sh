#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."
image="${MYSQL_IMAGE:-mysql:8.4}"
password=mysql-stream-test
containers=()
cleanup() {
  if (("${#containers[@]}")); then docker rm -fv "${containers[@]}" >/dev/null 2>&1 || true; fi
}
trap cleanup EXIT
for server_id in 5101 5102; do
  id="$(docker run -d -p 127.0.0.1::3306 -e "MYSQL_ROOT_PASSWORD=$password" -e 'MYSQL_ROOT_HOST=%' "$image"     --server-id="$server_id" --gtid-mode=ON --enforce-gtid-consistency=ON     --log-bin=binlog --binlog-row-image=FULL --binlog-row-metadata=FULL)"
  containers+=("$id")
  ready=0
  for _ in {1..60}; do
    if [[ "$(docker exec "$id" env MYSQL_PWD="$password" mysql -uroot -Nse 'select @@skip_networking' 2>/dev/null || true)" == 0 ]]; then
      ready=1
      break
    fi
    sleep 1
  done
  if [[ "$ready" != 1 ]]; then docker logs "$id"; exit 1; fi
done
export MYSQL_TEST_SOURCE="mysql://root:$password@$(docker port "${containers[0]}" 3306/tcp)"
export MYSQL_TEST_TARGET="mysql://root:$password@$(docker port "${containers[1]}" 3306/tcp)"
cargo test --locked -p mysql-stream --features chaos --test mysql_pipeline -- --ignored --nocapture --test-threads=1
