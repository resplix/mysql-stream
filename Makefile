.PHONY: db-start dataset plan migrate verify binlog-stream db-reset e2e test-fault

MYSQL_SOURCE_PORT ?= 33306
MYSQL_TARGET_PORT ?= 33307
MYSQL_SOURCE ?= mysql://root:mysql-stream-local@127.0.0.1:$(MYSQL_SOURCE_PORT)
MYSQL_TARGET ?= mysql://root:mysql-stream-local@127.0.0.1:$(MYSQL_TARGET_PORT)
SCHEMA ?= stream_demo
STATE_DIR ?= ./checkpoints/demo
SNAPSHOT_MODE ?= live
SERVER_ID ?= 5103
MYSQL_STREAM = cargo run --locked -p mysql-stream --
COMPOSE = docker compose -p mysql-stream-dev -f docker/compose.yml
export MYSQL_SOURCE_PORT MYSQL_TARGET_PORT MYSQL_SOURCE MYSQL_TARGET SCHEMA STATE_DIR SNAPSHOT_MODE SERVER_ID

db-start:
	$(COMPOSE) up -d --wait

SEED_SIZE ?= 16MB
SEED_PROFILE ?= ledger

dataset:
	$(MYSQL_STREAM) seed --target "$$MYSQL_SOURCE" --schema "$$SCHEMA" --size "$(SEED_SIZE)" --profile "$(SEED_PROFILE)" --workers 4 --reset

plan:
	$(MYSQL_STREAM) plan --source "$$MYSQL_SOURCE" --schema "$$SCHEMA" --snapshot-mode "$$SNAPSHOT_MODE"

migrate:
	$(MYSQL_STREAM) migrate --source "$$MYSQL_SOURCE" --target "$$MYSQL_TARGET" --schema "$$SCHEMA" --snapshot-mode "$$SNAPSHOT_MODE" --state-dir "$$STATE_DIR"

verify:
	$(MYSQL_STREAM) verify --source "$$MYSQL_SOURCE" --target "$$MYSQL_TARGET" --schema "$$SCHEMA" --snapshot-mode "$$SNAPSHOT_MODE"

binlog-stream:
	$(MYSQL_STREAM) binlog-stream --source "$$MYSQL_SOURCE" --target "$$MYSQL_TARGET" --schema "$$SCHEMA" --state-dir "$$STATE_DIR" --server-id "$$SERVER_ID"

db-reset:
	$(COMPOSE) down -v

e2e:
	cargo build --locked
	bash test/test-physical.sh
	bash test/test-migration.sh

test-fault:
	cargo build --locked -p mysql-stream --example mysql_fault_proxy --bin mysql-stream
	python3 test/test-fault-resume.py
