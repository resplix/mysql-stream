# mysql-stream

**Verifiable Change Data Capture for MySQL — InnoDB-aware parallel extraction, GTID-based recovery, atomic shard checkpoints, and Merkle integrity verification.**

## Physical backup transfer

The Rust CLI transfers a completed, immutable physical backup archive. For a cold backup, cleanly stop MySQL and include its complete data and redo files and the matching configuration. Use a compatible stopped restore instance with an empty data area. The CLI runs the transfer and verifies the bytes. Use MySQL's documented procedures to create and activate the backup. [MySQL 8.4 InnoDB backup documentation](https://dev.mysql.com/doc/refman/8.4/en/innodb-backup.html).

```bash
cargo build --locked

target/debug/mysql-stream backup-transfer --source /snapshots/mysql.tar \
  --state-dir ./archive-state --output /restore/mysql.tar

target/debug/mysql-stream backup-transfer --mode relay --source /snapshots/mysql.tar \
  --state-dir ./relay-state --destination-state-dir /restore/state \
  --output /restore/relayed-mysql.tar
```

Archive mode publishes the verified backup file after transfer. Relay mode writes into a private restore file while the shared relay bounds both WAL spools. Rerun the same command with the same immutable source and job paths after an interruption. The restore area must have room for the completed data. Archive publication requires hard-link support on the target filesystem. Adjust the spool limits with `--relay-max-bytes` and `--destination-max-bytes`, and the free-space reserve with `--minimum-free-bytes`. These commands cover the physical backup stage. The GTID and binlog design below describes later work.

Run `bash test/test-physical.sh` after building to verify both modes and restore the cold backup in disposable MySQL 8.4 containers.

## Overview

`mysql-stream` is an experimental data movement and change data capture (CDC) engine built around MySQL and InnoDB storage and replication primitives.

It explores how InnoDB clustered indexes, consistent transaction snapshots, and row-based binary logs can be combined into a parallel, crash-resumable data extraction and replication pipeline.

Rather than treating a database export as a single long-running operation, `mysql-stream` decomposes extraction into independently executable ranges, persists progress at shard boundaries, and tracks subsequent changes through MySQL's binary log and Global Transaction Identifiers (GTIDs).

The objective is to make large-scale MySQL data movement parallelizable, resumable, and independently verifiable.

## Motivation

Large MySQL deployments introduce several challenges during data movement:

- **Export bottlenecks:** Large logical exports can become constrained by limited extraction parallelism.
- **Interrupted transfers:** A failed worker should not require restarting an entire multi-terabyte export.
- **Consistency:** Parallel extraction must preserve a coherent snapshot while transactions continue modifying the source database.
- **Incremental synchronization:** Changes occurring during extraction must be captured and replayed without gaps or duplication.
- **Integrity verification:** Successful writes do not independently establish that source and destination data are identical.

`mysql-stream` investigates a pipeline that addresses these problems through database-aware partitioning, durable checkpoints, transaction coordinates, and cryptographic verification.

## Architecture

The proposed pipeline consists of five major stages:

1. **Snapshot coordination:** Establish a consistent InnoDB read view and capture the corresponding binlog/GTID replication coordinates.
2. **Range planning:** Partition tables into bounded primary-key ranges aligned with InnoDB clustered-index ordering where possible.
3. **Parallel extraction:** Execute independent range scans using coordinated snapshot semantics.
4. **Incremental CDC:** Capture row-based binary log events from the established replication boundary.
5. **Integrity verification:** Generate and verify batch-level hashes and Merkle proofs against destination data.

## Core Design

| Component | Responsibility |
|---|---|
| Range planner | Partition tables into independently executable primary-key ranges. |
| Snapshot coordinator | Coordinate consistent reads and replication coordinates. |
| Shard workers | Execute parallel extraction and persist progress. |
| Checkpoint manager | Atomically persist per-shard recovery state. |
| Binlog processor | Consume row-based events and track GTID progress. |
| Integrity engine | Generate batch hashes and Merkle proofs. |

## Key Design Decisions

### InnoDB-Aware Range Sharding

InnoDB stores clustered-index records according to primary-key ordering. `mysql-stream` uses this property to investigate bounded range extraction.

The planner should account for:

- Primary-key distribution and skew.
- Non-integer and composite primary keys.
- Secondary-index access patterns.
- Tables without explicit primary keys.
- Buffer pool pressure and concurrent OLTP workloads.

### Consistent Snapshot and GTID Coordinates

Parallel extraction requires a coherent snapshot boundary.

The snapshot coordinator establishes the transaction read view and associates it with the corresponding binary log position and GTID state.

Workers must share compatible snapshot semantics; independently opening transactions does not automatically guarantee that every worker observes the same database state.

The captured replication boundary subsequently provides the starting point for incremental CDC.

### Crash-Resumable Checkpoints

Each shard maintains independent progress information.

Checkpoint state may include:

- Table and shard identifiers.
- Lower and upper extraction boundaries.
- Last committed extraction position.
- Snapshot identifier.
- Batch sequence number.
- Integrity metadata.

Checkpoint updates use atomic persistence techniques, such as temporary-file writes followed by rename, to avoid exposing partially written checkpoint state.

### Row-Based Binary Log CDC

The engine investigates MySQL row-based binary logging (`binlog_format=ROW`) and GTID tracking for incremental synchronization.

The CDC processor must handle:

- Transaction boundaries.
- GTID progression.
- Duplicate event delivery.
- Binlog rotation.
- Purged binary logs.
- Recovery from previously committed positions.

### Merkle Integrity Verification

The integrity engine computes hashes over extracted batches and organizes them into Merkle trees.

This enables verification of individual batches and proofs of inclusion without requiring every verification operation to compare an entire dataset.

SHA-256 is the proposed initial hashing algorithm.

## Repository Structure

```text
mysql-stream/
├── README.md
├── docker/
│   └── docker-compose.yml
├── rust/
│   ├── cmd/
│   │   ├── coordinator/
│   │   └── mysql-stream/
│   └── internal/
│       ├── range/
│       ├── shard/
│       ├── snapshot/
│       ├── migrate/
│       ├── binlog/
│       └── checkpoint/
├── test/
│   └── test-migration.sh
└── Makefile
```

## Quickstart

### Prerequisites

- Latest version of Rust Stable
- Docker and Docker Compose
- MySQL client tools

### Start the infrastructure

```bash
make db-start
make dataset
```

### Run the end-to-end pipeline

```bash
make e2e
```

### Individual operations

```bash
make migrate
make verify
make binlog-stream
make db-reset
```

The commands above describe the intended development interface and depend on their corresponding implementations being available.

## Research Questions

1. How should range planning handle skewed, composite, UUID, and non-integer primary keys?
2. How can parallel workers share consistent snapshot semantics without introducing excessive coordination overhead?
3. What concurrency levels maximize extraction throughput without degrading OLTP performance?
4. How should the engine recover when required binary log segments have been purged?
5. How should transaction boundaries be preserved across snapshot extraction and incremental CDC?
6. How does this architecture compare with `mysqldump`, MySQL Shell parallel utilities, and physical backup workflows?

## Project Status

Experimental engineering project. The repository investigates database-aware extraction, crash recovery, CDC, and verifiable data movement.

## License

MIT