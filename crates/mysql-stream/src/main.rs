use std::path::PathBuf;

use anyhow::{Context, Result, ensure};
use clap::{Args, Parser, Subcommand, ValueEnum};
use mysql_stream_core::{
    BackupIdentity, BinlogOptions, MigrationOptions, RelayConfig, SnapshotMode, SnapshotOptions,
    TransferMode, dataset, fingerprint_backup, migrate, plan_snapshot, stream_backup_to_stdout,
    stream_binlog, transfer_backup, verify_backup, verify_catchup, verify_snapshot,
};

mod restore;

#[derive(Parser)]
#[command(about = "MySQL physical backups, snapshot migration, and GTID catch-up")]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Transfer an immutable physical MySQL backup archive in archive or bounded relay mode.
    /// Use `--output -` in relay mode to stream verified bytes from `RestoreReader` (`io::Read`) to stdout.
    #[command(alias = "backup-transfer")]
    Transfer {
        /// Completed archive from a cleanly stopped MySQL server
        #[arg(long)]
        source: PathBuf,
        /// Durable transfer spool directory
        #[arg(long = "spool-dir", alias = "state-dir")]
        state_dir: PathBuf,
        /// Verified archive or private restore file (`-` in relay mode streams via `RestoreReader` to stdout)
        #[arg(long)]
        output: PathBuf,
        #[arg(long, value_enum, default_value = "archive")]
        mode: Mode,
        /// Destination spool for relay mode
        #[arg(long = "dest-spool-dir", alias = "destination-state-dir", required_if_eq("mode", "relay"))]
        destination_state_dir: Option<PathBuf>,
        /// Chunk payload size in bytes for bounded relay mode
        #[arg(long)]
        chunk_bytes: Option<u32>,
        /// Encoded byte limit for the source-side WAL spool
        #[arg(long = "spool-max-bytes", alias = "relay-max-bytes")]
        relay_max_bytes: Option<u64>,
        /// Encoded byte limit for the destination spool
        #[arg(long = "dest-spool-max-bytes", alias = "destination-max-bytes")]
        destination_max_bytes: Option<u64>,
        /// Minimum free filesystem space to reserve at each spool
        #[arg(long = "min-free-bytes", alias = "minimum-free-bytes")]
        minimum_free_bytes: Option<u64>,
    },
    /// Restore a physical MySQL archive into a new private data directory.
    Restore {
        #[arg(long)]
        source: PathBuf,
        #[arg(long)]
        target_dir: PathBuf,
        #[arg(long = "spool-dir", alias = "state-dir")]
        state_dir: PathBuf,
        #[arg(long = "dest-spool-dir", alias = "destination-state-dir")]
        destination_state_dir: PathBuf,
        #[arg(long)]
        chunk_bytes: Option<u32>,
        #[arg(long = "spool-max-bytes", alias = "relay-max-bytes")]
        relay_max_bytes: Option<u64>,
        #[arg(long = "dest-spool-max-bytes", alias = "destination-max-bytes")]
        destination_max_bytes: Option<u64>,
        #[arg(long = "min-free-bytes", alias = "minimum-free-bytes")]
        minimum_free_bytes: Option<u64>,
    },
    /// Apply row-based binlog transactions after a verified snapshot.
    #[command(alias = "binlog-stream")]
    Cdc {
        #[arg(long)]
        source: String,
        #[arg(long)]
        target: String,
        #[arg(long)]
        schema: String,
        #[arg(long = "spool-dir", alias = "state-dir")]
        state_dir: PathBuf,
        /// Exact source GTIDs included in a physical restore. Omit for a local migration.
        #[arg(long)]
        baseline_gtid: Option<String>,
        #[arg(long)]
        until_gtid: Option<String>,
        /// A unique, nonzero replication client ID.
        #[arg(long)]
        server_id: u32,
    },
    /// Verify a backup file (when --target is omitted) or compare aligned source/target InnoDB ranges.
    Verify {
        #[arg(long)]
        source: String,
        #[arg(long)]
        schema: Option<String>,
        #[arg(long)]
        target: Option<String>,
        #[arg(long, value_enum, default_value = "frozen")]
        snapshot_mode: SourceMode,
        #[arg(long, default_value_t = 4)]
        workers: usize,
        #[arg(long, default_value_t = 50_000)]
        range_rows: usize,
        #[arg(long, default_value_t = 1_000)]
        batch_rows: usize,
        #[arg(long)]
        at_gtid: Option<String>,
        /// CDC state used to verify the target's applied position
        #[arg(long = "spool-dir", alias = "state-dir", requires = "at_gtid")]
        state_dir: Option<PathBuf>,
        #[arg(long, requires = "blake3")]
        bytes: Option<u64>,
        #[arg(long, requires = "bytes")]
        blake3: Option<String>,
    },
    /// Legacy alias for backup file verification (`verify --source <FILE>`).
    #[command(hide = true, name = "verify-backup")]
    VerifyBackup {
        #[arg(long)]
        source: PathBuf,
        #[arg(long, requires = "blake3")]
        bytes: Option<u64>,
        #[arg(long, requires = "bytes")]
        blake3: Option<String>,
    },
    /// Plan typed InnoDB primary-key ranges at one consistent snapshot.
    Plan {
        #[command(flatten)]
        snapshot: SnapshotArgs,
    },
    /// Copy an InnoDB snapshot into prepared target tables.
    Migrate {
        #[command(flatten)]
        snapshot: SnapshotArgs,
        #[arg(long)]
        target: String,
        #[arg(long = "spool-dir", alias = "state-dir")]
        state_dir: PathBuf,
    },
    /// Seed the embedded deterministic chaotic InnoDB ledger dataset in parallel batches.
    Seed {
        #[arg(long)]
        target: String,
        #[arg(long, default_value = "stream_demo")]
        schema: String,
        #[arg(long, default_value_t = 42)]
        seed: u64,
        #[arg(long, default_value_t = 500)]
        rows: usize,
        #[arg(
            long,
            help = "Target dataset size (e.g. 16MB, 1GiB, 20GB); overrides --rows"
        )]
        size: Option<String>,
        #[arg(long, default_value = "ledger", help = "Shape profile: ledger|wide|skewed")]
        profile: String,
        #[arg(long, default_value_t = 4, help = "Concurrent MySQL batch writer connections")]
        workers: usize,
        #[arg(long)]
        reset: bool,
    },
    /// Simulate live INSERT/UPDATE/DELETE transactions to exercise MySQL GTID binlog CDC.
    ChaosCdc {
        #[arg(long)]
        source: String,
        #[arg(long, default_value = "stream_demo")]
        schema: String,
        #[arg(long, default_value_t = 7)]
        seed: u64,
        #[arg(long, default_value_t = 60)]
        rounds: usize,
    },
}

#[derive(Clone, Copy, ValueEnum)]
enum Mode {
    Archive,
    Relay,
}

#[derive(Clone, Copy, ValueEnum)]
enum SourceMode {
    Frozen,
    Live,
}

#[derive(Args)]
struct SnapshotArgs {
    #[arg(long)]
    source: String,
    #[arg(long)]
    schema: String,
    #[arg(long, value_enum, default_value = "frozen")]
    snapshot_mode: SourceMode,
    #[arg(long, default_value_t = 4)]
    workers: usize,
    #[arg(long, default_value_t = 50_000)]
    range_rows: usize,
    #[arg(long, default_value_t = 1_000)]
    batch_rows: usize,
}

impl From<SnapshotArgs> for SnapshotOptions {
    fn from(args: SnapshotArgs) -> Self {
        Self {
            source: args.source,
            schema: args.schema,
            mode: match args.snapshot_mode {
                SourceMode::Frozen => SnapshotMode::Frozen,
                SourceMode::Live => SnapshotMode::Live,
            },
            workers: args.workers,
            range_rows: args.range_rows,
            batch_rows: args.batch_rows,
        }
    }
}

fn print_report(report: impl serde::Serialize) -> Result<()> {
    println!("{}", serde_json::to_string_pretty(&report)?);
    Ok(())
}

fn verify_backup_file(source: &PathBuf, bytes: Option<u64>, blake3: Option<String>) -> Result<()> {
    let identity = if let (Some(bytes), Some(blake3)) = (bytes, blake3) {
        let mut digest = [0; 32];
        hex::decode_to_slice(blake3, &mut digest)
            .context("BLAKE3 requires 64 hexadecimal digits")?;
        let expected = BackupIdentity {
            bytes,
            blake3: digest,
        };
        verify_backup(source, expected)?;
        expected
    } else {
        fingerprint_backup(source)?
    };
    print_report(
        serde_json::json!({ "bytes": identity.bytes, "blake3": hex::encode(identity.blake3) }),
    )
}

fn main() -> Result<()> {
    match Cli::parse().command {
        Command::Transfer {
            source,
            state_dir,
            output,
            mode,
            destination_state_dir,
            chunk_bytes,
            relay_max_bytes,
            destination_max_bytes,
            minimum_free_bytes,
        } => {
            let defaults = RelayConfig::default();
            let config = RelayConfig {
                chunk_bytes: chunk_bytes.unwrap_or(defaults.chunk_bytes),
                relay_bytes: relay_max_bytes.unwrap_or(defaults.relay_bytes),
                destination_bytes: destination_max_bytes.unwrap_or(defaults.destination_bytes),
                minimum_free_bytes: minimum_free_bytes.unwrap_or(defaults.minimum_free_bytes),
            };
            match mode {
                Mode::Archive => {
                    ensure!(
                        destination_state_dir.is_none(),
                        "--dest-spool-dir is available in relay mode"
                    );
                    let identity =
                        transfer_backup(&source, &state_dir, &output, TransferMode::Archive, config)?;
                    println!("backup_bytes={}", identity.bytes);
                }
                Mode::Relay => {
                    let destination =
                        destination_state_dir.context("relay requires --dest-spool-dir")?;
                    if output.as_os_str() == "-" {
                        stream_backup_to_stdout(&source, &state_dir, &destination, config)?;
                    } else {
                        let identity = transfer_backup(
                            &source,
                            &state_dir,
                            &output,
                            TransferMode::Relay {
                                destination_state_dir: destination,
                            },
                            config,
                        )?;
                        println!("backup_bytes={}", identity.bytes);
                    }
                }
            }
        }
        Command::Restore {
            source,
            target_dir,
            state_dir,
            destination_state_dir,
            chunk_bytes,
            relay_max_bytes,
            destination_max_bytes,
            minimum_free_bytes,
        } => {
            let defaults = RelayConfig::default();
            let config = RelayConfig {
                chunk_bytes: chunk_bytes.unwrap_or(defaults.chunk_bytes),
                relay_bytes: relay_max_bytes.unwrap_or(defaults.relay_bytes),
                destination_bytes: destination_max_bytes.unwrap_or(defaults.destination_bytes),
                minimum_free_bytes: minimum_free_bytes.unwrap_or(defaults.minimum_free_bytes),
            };
            let identity = restore::restore_archive(
                &source,
                &target_dir,
                &state_dir,
                &destination_state_dir,
                config,
            )?;
            println!(
                "restore_bytes={} target={}",
                identity.bytes,
                target_dir.display()
            );
        }
        Command::VerifyBackup {
            source,
            bytes,
            blake3,
        } => verify_backup_file(&source, bytes, blake3)?,
        Command::Plan { snapshot } => print_report(plan_snapshot(&snapshot.into())?)?,
        Command::Migrate {
            snapshot,
            target,
            state_dir,
        } => {
            print_report(migrate(&MigrationOptions {
                snapshot: snapshot.into(),
                target,
                state_dir,
            })?)?;
        }
        Command::Verify {
            source,
            schema,
            target,
            snapshot_mode,
            workers,
            range_rows,
            batch_rows,
            at_gtid,
            state_dir,
            bytes,
            blake3,
        } => {
            if let Some(target) = target {
                let schema = schema.context("--schema is required when verifying a target database")?;
                let snapshot = SnapshotOptions {
                    source,
                    schema,
                    mode: match snapshot_mode {
                        SourceMode::Frozen => SnapshotMode::Frozen,
                        SourceMode::Live => SnapshotMode::Live,
                    },
                    workers,
                    range_rows,
                    batch_rows,
                };
                let report = match (at_gtid.as_deref(), state_dir.as_deref()) {
                    (Some(gtid), Some(state)) => verify_catchup(&snapshot, &target, gtid, state)?,
                    _ => verify_snapshot(&snapshot, &target, at_gtid.as_deref())?,
                };
                let verified = report.mismatches.is_empty();
                print_report(report)?;
                ensure!(verified, "source and target ranges differ");
            } else {
                verify_backup_file(&PathBuf::from(source), bytes, blake3)?;
            }
        }
        Command::Cdc {
            source,
            target,
            schema,
            state_dir,
            baseline_gtid,
            until_gtid,
            server_id,
        } => {
            print_report(stream_binlog(&BinlogOptions {
                source,
                target,
                schema,
                state_dir,
                baseline_gtid,
                until_gtid,
                server_id,
            })?)?;
        }
        Command::Seed {
            target,
            schema,
            seed,
            rows,
            size,
            profile,
            workers,
            reset,
        } => {
            let profile: dataset::DatasetProfile = profile.parse()?;
            let seed_target = match size {
                Some(ref raw) => dataset::SeedTarget::Bytes(dataset::parse_byte_size(raw)?),
                None => dataset::SeedTarget::Rows(rows),
            };
            let stats = dataset::seed_orders_batched(
                &target,
                &schema,
                seed,
                seed_target,
                workers,
                reset,
                profile,
            )?;
            let mb_s = if stats.elapsed_secs > 0.0 {
                (stats.approx_bytes as f64 / 1_000_000.0) / stats.elapsed_secs
            } else {
                0.0
            };
            println!(
                "seeded_rows={} approx_bytes={} elapsed_secs={:.2} throughput_mb_s={:.2}",
                stats.rows_inserted, stats.approx_bytes, stats.elapsed_secs, mb_s
            );
        }
        Command::ChaosCdc {
            source,
            schema,
            seed,
            rounds,
        } => {
            let (ins, upd, del) = dataset::run_cdc_mutations(&source, &schema, seed, rounds)?;
            println!("cdc_mutations inserts={ins} updates={upd} deletes={del}");
        }
    }
    Ok(())
}
