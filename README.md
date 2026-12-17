# mysql-stream

[![Resplix Engine](https://img.shields.io/badge/Resplix-Ecosystem-0A84FF?style=flat-square&logo=data:image/svg+xml;base64,PHN2ZyB4bWxucz0iaHR0cDovL3d3dy53My5vcmcvMjAwMC9zdmciIHZpZXdCb3g9IjAgMCAyNCAyNCIgZmlsbD0id2hpdGUiPjxwYXRoIGQ9Ik0xMiAyTDIgN3YxMGwxMCA1IDEwLTVWN0wxMiAybTggMTQuNWwtOCA0LTgtNHYtOC41bDgtNCA4IDR2OC41eiIvPjwvc3ZnPg==)](https://resplix.com)
[![MySQL Sibling: mysql-stream](https://img.shields.io/badge/MySQL-mysql--stream-4479A1?style=flat-square&logo=mysql&logoColor=white)](https://github.com/resplix/mysql-stream)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](https://opensource.org/licenses/MIT)
[![Built with Rust](https://img.shields.io/badge/Built%20with-Rust-orange?style=flat-square&logo=rust&logoColor=white)](https://www.rust-lang.org)

> Verifiable Change Data Capture and physical backup relay for MySQL 8.4 — physical backup transfer with bounded WAL spools, concurrent InnoDB snapshot migration, GTID catch-up, and Merkle range verification. Built in Rust.

> **Part of the [Resplix](https://resplix.com) verifiable data ecosystem.**  
> Moving data across MySQL? Use `mysql-stream`. Moving data across PostgreSQL, MongoDB, or Cassandra? Check out [`pg-stream`](https://github.com/resplix/pg-stream), [`mongo-stream`](https://github.com/resplix/mongo-stream), or [`cassandra-stream`](https://github.com/resplix/cassandra-stream).

## Build and run

```sh
cargo build --locked
make db-start
make dataset
make plan
make migrate
make verify
make binlog-stream
```

The Make targets use two disposable MySQL 8.4 instances on loopback. `make dataset` prepares `stream_demo.resplix_orders` on the source using `mysql-stream seed --size 16MB --workers 4 --reset` (supporting `--size`, `--profile ledger|wide|skewed`, and `chaos-cdc` live mutations). `make db-reset` removes the development containers and their data volumes. Use a new spool/state directory for a new migration.

The CLI delegates to `mysql-stream-core`. Its public operations are `fingerprint_backup`, `verify_backup`, `transfer_backup`, `plan_snapshot`, `migrate`, `stream_binlog`, `verify_snapshot`, and `verify_catchup`. The library uses the Rust MySQL driver for SQL and binlog I/O. MySQL shell commands in the tests provide fixtures and independently check physical restores.

## Physical backups

Transfer an immutable archive from a cleanly stopped MySQL instance. Include all required data, redo, and configuration files, and restore into a compatible stopped instance. [MySQL InnoDB backup documentation](https://dev.mysql.com/doc/refman/8.4/en/innodb-backup.html).

```sh
mysql-stream transfer --source /snapshots/mysql.tar \
  --spool-dir ./archive-spool --output /restore/mysql.tar

mysql-stream transfer --mode relay --source /snapshots/mysql.tar \
  --spool-dir ./relay-spool --dest-spool-dir /restore/dest-spool \
  --output /restore/relayed-mysql.tar

mysql-stream verify --source /snapshots/mysql.tar
mysql-stream verify --source /restore/mysql.tar --bytes "$SIZE" --blake3 "$DIGEST"
```

Archive mode publishes a verified artifact using a hard link in the output filesystem. Relay mode writes into a private restore file (or streams verified chunks to stdout from a fresh checkpoint via `--output -` using `RestoreReader`) while bounded WAL spools track progress. Keep the source and job paths unchanged on restart. Use `--spool-max-bytes`, `--dest-spool-max-bytes`, and `--min-free-bytes` to tune storage (legacy aliases `backup-transfer`, `verify-backup`, `binlog-stream`, `--state-dir`, `--destination-state-dir`, `--relay-max-bytes`, `--destination-max-bytes`, and `--minimum-free-bytes` remain supported). Use the restore file after verification succeeds. Physical backup creation and database activation follow the deployment’s own procedures.

#### Spool directory roles

`--spool-dir` (alias `--state-dir`) is the **relay WAL spool**. It journals chunks received from the immutable source archive while they await handoff. `--dest-spool-dir` (alias `--destination-state-dir`) is the **destination WAL spool**. It journals handed-off chunks while the restore worker writes and syncs them to the output file; the directory's `RESTORE` checkpoint tracks the durable output offset. Each spool has its own `chunks/` WAL and job binding state. A full destination spool backpressures the relay, and a full relay spool pauses source reads.

`--output` is a separate restore artifact and needs enough space for the entire backup; the spool limits bound only their respective WAL buffers. Keep the source, both spool directories, output path, and chunk size stable across retries. The relay verifies the final byte count and BLAKE3 digest before restore. `make e2e` runs the bounded-relay transfer and independently starts MySQL from its output file; `make test-fault` covers the separate live row-migration path. The optional `--output -` reader mode streams to stdout only from a fresh checkpoint and cannot resume after a nonzero durable offset; it is not a direct MySQL import adapter.

### Restore a physical archive

`restore` relays and verifies the immutable TAR, extracts it into a new private
MySQL data directory, and refuses to overwrite an existing target. The MySQL
server must be stopped while preparing the directory. Use a compatible MySQL
version and activate the restored data directory through your service
configuration:

```sh
mysql-stream restore --source /snapshots/mysql.tar \
  --target-dir /restore/mysql-data \
  --spool-dir /restore/state/relay \
  --dest-spool-dir /restore/state/destination

mysqld --datadir=/restore/mysql-data
```

The extracted data directory needs capacity for the full backup in addition to
the independently bounded relay spools.

## Snapshot migration and verification

Supply a user schema with matching, precreated InnoDB tables and an empty target for new jobs. Keep target application writes paused. Target tables require durable commits and a loading schema without triggers or foreign keys.

- **Frozen mode** is the CLI default. Use an immutable, `super_read_only` MySQL copy with stopped replication appliers. The library binds the job to the source, GTID set, target, and original shard plan. Rerun with the same state directory to recover committed batches and unfinished ranges.
- **Live mode** uses a global read lock while starting worker read views and recording the source GTID set. Workers scan after releasing the lock. A process crash or lost worker read view requires a new state directory and empty target tables. The CLI reports that restart requirement and preserves the previous state.
- **Ranges** are typed primary-key intervals sampled by row count. Prepared keyset queries support sparse, composite, and noninteger keys. Tables without a primary key use one serial transaction and restart at the table boundary. Worker count, range rows, and batch rows are configurable.
- **Verification** hashes canonical typed rows with SHA-256, then compares Merkle roots and row counts per range. The CLI returns a nonzero status for a mismatch. After catch-up, pass `verify --at-gtid "$GTID_SET" --state-dir "$STATE_DIR"` with source writes paused at that boundary and the target held there.

## GTID catch-up

```sh
mysql-stream binlog-stream --source "$MYSQL_SOURCE" --target "$MYSQL_TARGET" \\
  --schema "$SCHEMA" --state-dir "$STATE_DIR" --server-id 5103 \\
  --until-gtid "$GTID_SET"
```

Use a unique replication client ID. Omit `--until-gtid` to follow the source continuously. The baseline comes from the completed local migration. For a physical restore, provide the exact backup GTID set with `--baseline-gtid` and keep it unchanged across runs.

The source must use GTID mode, row-based binlogging, full row images and metadata, and uncompressed binlog transactions. The core journals a commit before applying its rows, and inserts the GTID receipt in the same target transaction as those rows. It replays a pending commit before reconnecting. A required GTID purged from the source and absent from local state requires a new baseline. The initial decoder stops at tagged GTIDs, DDL or other unsupported statements, partial row images, and ambiguous keyless updates or deletes. [MySQL GTID auto-positioning](https://dev.mysql.com/doc/refman/8.4/en/replication-gtids-auto-positioning.html).

## Live cutover

1. Start `migrate --snapshot-mode live` with a new state directory and keep target application writes paused. Retain the migration report's source GTID anchor.
2. Run `binlog-stream` with the same state directory. To catch up in stages, record `SELECT @@GLOBAL.gtid_executed` on the source and pass the result to `--until-gtid`.
3. Pause source application writes and replication appliers, enable `super_read_only` for frozen verification, then record the final source GTID set. Run `binlog-stream --until-gtid "$GTID_SET"` and `verify --at-gtid "$GTID_SET" --state-dir "$STATE_DIR"`. Use the same source, target, and schema throughout. Switch traffic only after verification reports zero mismatches.
4. If the live snapshot fails before completion, restart with a fresh state directory and empty prepared target tables. If catch-up fails because required GTIDs were purged and the journal lacks them, take a new baseline and restart catch-up from that baseline. Keep the failed job's state for diagnosis.

## Tests and release

`cargo test --workspace --locked` runs local Rust tests. `make e2e` requires Docker and Python 3, then restores a cold backup and runs snapshot and binlog crash recovery against disposable instances. `make test-fault` runs `fault-harness` midstream proxy latency/outage and `SIGKILL` resumption against a live InnoDB migration.

GitHub Actions runs Rust checks, packaged builds, physical restore, crash recovery, and live cutover on pull requests, pushes to `main`, and release tags. Manual dispatch runs the same jobs for verification. A pushed tag matching both Cargo versions, such as `v0.1.0`, publishes both crates using `CARGO_REGISTRY_TOKEN` after both jobs pass and creates a GitHub release. The workflow marks v0 and SemVer prerelease tags as GitHub prereleases.

## License

MIT
