# mysql-stream

Rust library and CLI for MySQL 8.4 physical backup transfer, concurrent InnoDB snapshot migration, GTID catch-up, and range verification.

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

The Make targets use two disposable MySQL 8.4 instances on loopback. The dataset target prepares the schema in both and seeds only the source. `make db-reset` removes the development containers and their data volumes. Use a new state directory for a new migration.

The CLI delegates to `mysql-stream-core`. Its public operations are `fingerprint_backup`, `verify_backup`, `transfer_backup`, `plan_snapshot`, `migrate`, `stream_binlog`, `verify_snapshot`, and `verify_catchup`. The library uses the Rust MySQL driver for SQL and binlog I/O. MySQL shell commands in the tests provide fixtures and independently check physical restores.

## Physical backups

Transfer an immutable archive from a cleanly stopped MySQL instance. Include all required data, redo, and configuration files, and restore into a compatible stopped instance. [MySQL InnoDB backup documentation](https://dev.mysql.com/doc/refman/8.4/en/innodb-backup.html).

```sh
mysql-stream backup-transfer --source /snapshots/mysql.tar \\
  --state-dir ./archive-state --output /restore/mysql.tar

mysql-stream backup-transfer --mode relay --source /snapshots/mysql.tar \\
  --state-dir ./relay-state --destination-state-dir /restore/state \\
  --output /restore/relayed-mysql.tar

mysql-stream verify-backup --source /snapshots/mysql.tar
mysql-stream verify-backup --source /restore/mysql.tar --bytes "$SIZE" --blake3 "$DIGEST"
```

Archive mode publishes a verified artifact using a hard link in the output filesystem. Relay mode writes into a private restore file while bounded WAL spools track progress. Keep the source and job paths unchanged on restart. Use `--relay-max-bytes`, `--destination-max-bytes`, and `--minimum-free-bytes` to tune storage. Use the restore file after verification succeeds. Physical backup creation and database activation follow the deployment’s own procedures.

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

`cargo test --workspace --locked` runs local Rust tests. `make e2e` requires Docker and Python 3, then restores a cold backup and runs snapshot and binlog crash recovery against disposable instances.

GitHub Actions runs Rust checks, packaged builds, physical restore, crash recovery, and live cutover on pull requests, pushes to `main`, and release tags. Manual dispatch runs the same jobs for verification. A pushed tag matching both Cargo versions, such as `v0.1.0`, publishes both crates using `CARGO_REGISTRY_TOKEN` after both jobs pass and creates a GitHub release. The workflow marks v0 and SemVer prerelease tags as GitHub prereleases.

## License

MIT
