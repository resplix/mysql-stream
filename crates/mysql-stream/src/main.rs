use std::path::PathBuf;

use anyhow::{Context, Result, ensure};
use clap::{Parser, Subcommand, ValueEnum};
use mysql_stream_core::{RelayConfig, TransferMode, transfer_backup};

#[derive(Parser)]
#[command(about = "Resumable physical backup transfer for MySQL")]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Transfer an immutable physical MySQL backup archive.
    BackupTransfer {
        /// Completed archive from a cleanly stopped MySQL server
        #[arg(long)]
        source: PathBuf,
        /// Durable transfer state
        #[arg(long)]
        state_dir: PathBuf,
        /// Verified archive or private restore file
        #[arg(long)]
        output: PathBuf,
        #[arg(long, value_enum, default_value = "archive")]
        mode: Mode,
        /// Destination spool for relay mode
        #[arg(long, required_if_eq("mode", "relay"))]
        destination_state_dir: Option<PathBuf>,
        /// Encoded byte limit for the source-side WAL spool
        #[arg(long)]
        relay_max_bytes: Option<u64>,
        /// Encoded byte limit for the destination spool
        #[arg(long)]
        destination_max_bytes: Option<u64>,
        /// Minimum free filesystem space to reserve at each spool
        #[arg(long)]
        minimum_free_bytes: Option<u64>,
    },
}

#[derive(Clone, Copy, ValueEnum)]
enum Mode {
    Archive,
    Relay,
}

fn main() -> Result<()> {
    let Command::BackupTransfer {
        source,
        state_dir,
        output,
        mode,
        destination_state_dir,
        relay_max_bytes,
        destination_max_bytes,
        minimum_free_bytes,
    } = Cli::parse().command;

    let mode = match mode {
        Mode::Archive => {
            ensure!(
                destination_state_dir.is_none(),
                "--destination-state-dir is available in relay mode"
            );
            TransferMode::Archive
        }
        Mode::Relay => TransferMode::Relay {
            destination_state_dir: destination_state_dir
                .context("relay requires destination state")?,
        },
    };
    let defaults = RelayConfig::default();
    let config = RelayConfig {
        relay_bytes: relay_max_bytes.unwrap_or(defaults.relay_bytes),
        destination_bytes: destination_max_bytes.unwrap_or(defaults.destination_bytes),
        minimum_free_bytes: minimum_free_bytes.unwrap_or(defaults.minimum_free_bytes),
        ..defaults
    };
    let identity = transfer_backup(&source, &state_dir, &output, mode, config)?;
    println!("backup_bytes={}", identity.bytes);
    Ok(())
}
