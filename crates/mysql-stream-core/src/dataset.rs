//! Deterministic, human-readable "Resplix Commerce Ledger" dataset and
//! live CDC mutation generator for MySQL 8.4 testing without external SQL files.

use std::str::FromStr;
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicU64, Ordering},
    mpsc,
};
use std::time::Instant;

use anyhow::Result;
use mysql::{Params, prelude::Queryable};
use serde_json::json;

use crate::database::{connect, qualified, quote, validate_schema};

/// Row shape profile used when seeding synthetic chaotic datasets.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum DatasetProfile {
    #[default]
    Ledger,
    WideBlob,
    Skewed,
}

impl FromStr for DatasetProfile {
    type Err = anyhow::Error;

    fn from_str(s: &str) -> Result<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "ledger" => Ok(Self::Ledger),
            "wide" | "wide-blob" | "toast" => Ok(Self::WideBlob),
            "skew" | "skewed" => Ok(Self::Skewed),
            other => anyhow::bail!("unknown dataset profile '{other}' (expected ledger|wide|skewed)"),
        }
    }
}

/// Target size or row count for seeding.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SeedTarget {
    Rows(usize),
    Bytes(u64),
}

/// Summary statistics from a parallel multi-row seeding run.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct SeedStats {
    pub rows_inserted: u64,
    pub approx_bytes: u64,
    pub elapsed_secs: f64,
}

/// Parses human byte sizes such as `16MB`, `2GiB`, `512K`, or plain integer byte counts.
pub fn parse_byte_size(raw: &str) -> Result<u64> {
    let trimmed = raw.trim();
    anyhow::ensure!(!trimmed.is_empty(), "size string cannot be empty");
    let split_idx = trimmed
        .find(|c: char| !c.is_ascii_digit())
        .unwrap_or(trimmed.len());
    let (num_part, unit_part) = trimmed.split_at(split_idx);
    let value: u64 = num_part
        .parse()
        .map_err(|_| anyhow::anyhow!("invalid numeric prefix in size '{raw}'"))?;
    let unit = unit_part.trim().to_ascii_uppercase();
    let mult: u64 = match unit.as_str() {
        "" | "B" => 1,
        "K" | "KB" => 1_000,
        "KI" | "KIB" => 1_024,
        "M" | "MB" => 1_000_000,
        "MI" | "MIB" => 1_048_576,
        "G" | "GB" => 1_000_000_000,
        "GI" | "GIB" => 1_073_741_824,
        "T" | "TB" => 1_000_000_000_000,
        "TI" | "TIB" => 1_099_511_627_776,
        _ => anyhow::bail!("unknown byte suffix '{unit_part}' in '{raw}'"),
    };
    value
        .checked_mul(mult)
        .ok_or_else(|| anyhow::anyhow!("byte size '{raw}' overflows u64"))
}

/// One generated ledger order row covering Unicode, NULLs, JSON, BLOB, and skewed keys.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChaoticOrder {
    pub order_id: i64,
    pub customer_id: String,
    pub status: String,
    pub amount_cents: i64,
    pub currency: String,
    pub note: Option<String>,
    pub metadata_json: String,
    pub payload_blob: Vec<u8>,
}

/// Generates one deterministic chaotic ledger row at index `seq`.
pub fn generate_order_at(seed: u64, seq: usize, profile: DatasetProfile) -> ChaoticOrder {
    generate_order_with_id(seed, seq as i64 + 1, seq, profile)
}

fn generate_order_with_id(
    seed: u64,
    order_id: i64,
    seq: usize,
    profile: DatasetProfile,
) -> ChaoticOrder {
    let statuses = ["PENDING", "SETTLED", "DISPUTED", "CANCELLED"];
    let currencies = ["USD", "EUR", "KES", "JPY"];
    let notes = [
        Some("Standard settlement — José García 📦"),
        None,
        Some("Quote \"test\" \\ slash\nmultiline entry — 東京物流"),
        Some("Łukasz Żółć priority wire"),
    ];

    let state = splitmix64(seed ^ (seq as u64).wrapping_add(1).wrapping_mul(0x9E37_79B9_7F4A_7C15));
    let customer_num = match profile {
        DatasetProfile::Skewed => {
            if seq % 4 < 3 {
                0
            } else {
                (state % 64) as usize + 1
            }
        }
        _ => {
            if seq % 5 < 2 {
                0
            } else {
                (state % 64) as usize + 1
            }
        }
    };
    let status = statuses[(state as usize) % statuses.len()].to_owned();
    let currency = currencies[((state >> 8) as usize) % currencies.len()].to_owned();
    let note = notes[((state >> 16) as usize) % notes.len()].map(str::to_owned);
    let amount_cents = match seq % 7 {
        0 => 0,
        1 => -((state % 50_000) as i64 + 1),
        _ => (state % 10_000_000) as i64 + 100,
    };
    let blob_len = match profile {
        DatasetProfile::WideBlob => {
            if seq % 8 == 0 {
                32_768
            } else {
                4_096
            }
        }
        _ => {
            if seq % 13 == 0 {
                4_096
            } else {
                24
            }
        }
    };
    let payload_blob = vec![((state >> 24) & 0xFF) as u8; blob_len];
    let metadata_json = json!({
        "source": "resplix-sim",
        "seq": seq,
        "tags": ["ledger", status.to_lowercase(), "📦"],
        "nested": { "skew_bucket": customer_num == 0, "attempt": (seq % 3) + 1 },
    })
    .to_string();

    ChaoticOrder {
        order_id,
        customer_id: format!("cust-{customer_num:03}"),
        status,
        amount_cents,
        currency,
        note,
        metadata_json,
        payload_blob,
    }
}

/// Estimates logical InnoDB row payload + scalar column footprint in bytes.
pub fn estimate_order_bytes(row: &ChaoticOrder) -> u64 {
    32 + row.customer_id.len() as u64
        + row.status.len() as u64
        + row.currency.len() as u64
        + row.note.as_ref().map_or(0, |n| n.len() as u64)
        + row.metadata_json.len() as u64
        + row.payload_blob.len() as u64
}

/// Generates deterministic chaotic ledger rows from `seed`.
pub fn generate_orders(seed: u64, count: usize) -> Vec<ChaoticOrder> {
    (0..count)
        .map(|seq| generate_order_at(seed, seq, DatasetProfile::Ledger))
        .collect()
}

/// Generates deterministic rows until cumulative estimated bytes meet or exceed `target_bytes`.
pub fn generate_orders_for_bytes(
    seed: u64,
    target_bytes: u64,
    profile: DatasetProfile,
) -> Vec<ChaoticOrder> {
    let mut rows = Vec::new();
    let mut total = 0u64;
    let mut seq = 0usize;
    while total < target_bytes {
        let row = generate_order_at(seed, seq, profile);
        total = total.saturating_add(estimate_order_bytes(&row));
        rows.push(row);
        seq += 1;
    }
    rows
}

/// Ensures `schema.resplix_orders` exists and seeds rows in parallel multi-row batches.
pub fn seed_orders_batched(
    url: &str,
    schema: &str,
    seed: u64,
    target: SeedTarget,
    workers: usize,
    reset: bool,
    profile: DatasetProfile,
) -> Result<SeedStats> {
    let started = Instant::now();
    let workers = workers.max(1);
    validate_schema(schema)?;
    let mut setup_conn = connect(url)?;
    let q_schema = quote(schema);
    let q_table = qualified(schema, "resplix_orders");
    setup_conn.query_drop(format!("CREATE DATABASE IF NOT EXISTS {q_schema}"))?;
    if reset {
        setup_conn.query_drop(format!("DROP TABLE IF EXISTS {q_table}"))?;
    }
    setup_conn.query_drop(format!(
        "CREATE TABLE IF NOT EXISTS {q_table} (
            order_id BIGINT NOT NULL PRIMARY KEY,
            customer_id VARCHAR(64) NOT NULL,
            status VARCHAR(32) NOT NULL,
            amount_cents BIGINT NOT NULL,
            currency CHAR(8) NOT NULL,
            note TEXT NULL,
            metadata JSON NOT NULL,
            payload LONGBLOB NOT NULL
        ) ENGINE=InnoDB"
    ))?;
    let base_id: i64 = setup_conn
        .query_first(format!("SELECT COALESCE(MAX(order_id), 0) FROM {q_table}"))?
        .unwrap_or(0);
    drop(setup_conn);

    let (tx, rx) = mpsc::sync_channel::<Vec<ChaoticOrder>>(workers * 2);
    let rx = Arc::new(Mutex::new(rx));
    let inserted_rows = Arc::new(AtomicU64::new(0));
    let inserted_bytes = Arc::new(AtomicU64::new(0));

    std::thread::scope(|scope| -> Result<()> {
        let rows_ref = &inserted_rows;
        let bytes_ref = &inserted_bytes;
        let producer = scope.spawn(move || {
            let mut seq = 0usize;
            let mut total_bytes = 0u64;
            let mut batch = Vec::with_capacity(256);
            let mut batch_est = 0u64;
            const MAX_BATCH_ROWS: usize = 250;
            const MAX_BATCH_BYTES: u64 = 512 * 1024;

            loop {
                let done = match target {
                    SeedTarget::Rows(max_rows) => seq >= max_rows,
                    SeedTarget::Bytes(max_bytes) => total_bytes >= max_bytes,
                };
                if done {
                    break;
                }
                let row = generate_order_with_id(seed, base_id + seq as i64 + 1, seq, profile);
                let est = estimate_order_bytes(&row);
                total_bytes = total_bytes.saturating_add(est);
                batch_est = batch_est.saturating_add(est);
                batch.push(row);
                seq += 1;

                if batch.len() >= MAX_BATCH_ROWS || batch_est >= MAX_BATCH_BYTES {
                    rows_ref.fetch_add(batch.len() as u64, Ordering::Relaxed);
                    bytes_ref.fetch_add(batch_est, Ordering::Relaxed);
                    batch_est = 0;
                    let chunk = std::mem::replace(&mut batch, Vec::with_capacity(256));
                    if tx.send(chunk).is_err() {
                        break;
                    }
                }
            }
            if !batch.is_empty() {
                rows_ref.fetch_add(batch.len() as u64, Ordering::Relaxed);
                bytes_ref.fetch_add(batch_est, Ordering::Relaxed);
                let _ = tx.send(batch);
            }
        });

        let mut worker_handles = Vec::with_capacity(workers);
        for _ in 0..workers {
            let rx = Arc::clone(&rx);
            let table_sql = q_table.clone();
            worker_handles.push(scope.spawn(move || -> Result<()> {
                let mut conn = connect(url)?;
                loop {
                    let chunk = {
                        let guard = rx.lock().expect("batch receiver lock poisoned");
                        guard.recv()
                    };
                    let Ok(rows) = chunk else {
                        break;
                    };
                    if rows.is_empty() {
                        continue;
                    }
                    let mut sql = format!(
                        "INSERT IGNORE INTO {table_sql} \
                         (order_id, customer_id, status, amount_cents, currency, note, metadata, payload) VALUES "
                    );
                    let mut params = Vec::with_capacity(rows.len() * 8);
                    for (idx, row) in rows.into_iter().enumerate() {
                        if idx > 0 {
                            sql.push(',');
                        }
                        sql.push_str("(?,?,?,?,?,?,CAST(? AS JSON),?)");
                        params.push(row.order_id.into());
                        params.push(row.customer_id.into());
                        params.push(row.status.into());
                        params.push(row.amount_cents.into());
                        params.push(row.currency.into());
                        params.push(row.note.into());
                        params.push(row.metadata_json.into());
                        params.push(row.payload_blob.into());
                    }
                    conn.exec_drop(sql, Params::Positional(params))?;
                }
                Ok(())
            }));
        }

        let _ = producer.join();
        for handle in worker_handles {
            handle
                .join()
                .map_err(|_| anyhow::anyhow!("mysql seed worker panicked"))??;
        }
        Ok(())
    })?;

    Ok(SeedStats {
        rows_inserted: inserted_rows.load(Ordering::Relaxed),
        approx_bytes: inserted_bytes.load(Ordering::Relaxed),
        elapsed_secs: started.elapsed().as_secs_f64(),
    })
}

/// Ensures `schema.resplix_orders` exists (InnoDB) and seeds `count` deterministic rows.
pub fn seed_orders(
    url: &str,
    schema: &str,
    seed: u64,
    count: usize,
    reset: bool,
) -> Result<usize> {
    validate_schema(schema)?;
    let mut conn = connect(url)?;
    let q_schema = quote(schema);
    let q_table = qualified(schema, "resplix_orders");
    conn.query_drop(format!("CREATE DATABASE IF NOT EXISTS {q_schema}"))?;
    if reset {
        conn.query_drop(format!("DROP TABLE IF EXISTS {q_table}"))?;
    }
    conn.query_drop(format!(
        "CREATE TABLE IF NOT EXISTS {q_table} (
            order_id BIGINT NOT NULL PRIMARY KEY,
            customer_id VARCHAR(64) NOT NULL,
            status VARCHAR(32) NOT NULL,
            amount_cents BIGINT NOT NULL,
            currency CHAR(8) NOT NULL,
            note TEXT NULL,
            metadata JSON NOT NULL,
            payload LONGBLOB NOT NULL
        ) ENGINE=InnoDB"
    ))?;

    let rows = generate_orders(seed, count);
    let sql = format!(
        "INSERT IGNORE INTO {q_table}
         (order_id, customer_id, status, amount_cents, currency, note, metadata, payload)
         VALUES (?,?,?,?,?,?,CAST(? AS JSON),?)"
    );
    conn.exec_batch(
        sql,
        rows.iter().map(|row| {
            Params::Positional(vec![
                row.order_id.into(),
                row.customer_id.clone().into(),
                row.status.clone().into(),
                row.amount_cents.into(),
                row.currency.clone().into(),
                row.note.clone().into(),
                row.metadata_json.clone().into(),
                row.payload_blob.clone().into(),
            ])
        }),
    )?;
    Ok(rows.len())
}

/// Runs a deterministic mix of INSERT, UPDATE, and DELETE transactions to exercise MySQL binlog CDC.
pub fn run_cdc_mutations(
    url: &str,
    schema: &str,
    seed: u64,
    rounds: usize,
) -> Result<(usize, usize, usize)> {
    validate_schema(schema)?;
    let mut conn = connect(url)?;
    let q_table = qualified(schema, "resplix_orders");
    let base_id: i64 = conn
        .query_first(format!("SELECT COALESCE(MAX(order_id), 0) FROM {q_table}"))?
        .unwrap_or(0);

    let (mut inserts, mut updates, mut deletes) = (0usize, 0usize, 0usize);
    let mut state = seed ^ 0xD1B5_4A32_D192_ED03;
    for step in 0..rounds {
        state = splitmix64(state);
        match step % 3 {
            0 => {
                let id = base_id + (inserts as i64) + 1;
                let note = format!("CDC insert #{step} — café 🚀");
                let meta = json!({"cdc_step": step, "op": "insert"}).to_string();
                conn.exec_drop(
                    format!(
                        "INSERT INTO {q_table}
                         (order_id, customer_id, status, amount_cents, currency, note, metadata, payload)
                         VALUES (?, 'cust-cdc', 'PENDING', ?, 'USD', ?, CAST(? AS JSON), ?)"
                    ),
                    (
                        id,
                        (state % 50_000) as i64 + 1,
                        note,
                        meta,
                        vec![0xABu8; 32],
                    ),
                )?;
                inserts += 1;
            }
            1 if base_id > 0 => {
                let target_id = ((state % base_id as u64) as i64) + 1;
                conn.exec_drop(
                    format!(
                        "UPDATE {q_table}
                         SET status = 'SETTLED', metadata = JSON_SET(metadata, '$.cdc_step', ?)
                         WHERE order_id = ?"
                    ),
                    (step as u64, target_id),
                )?;
                updates += 1;
            }
            _ if base_id > 1 => {
                let target_id = ((state % base_id as u64) as i64) + 1;
                conn.exec_drop(
                    format!("DELETE FROM {q_table} WHERE order_id = ?"),
                    (target_id,),
                )?;
                deletes += 1;
            }
            _ => {}
        }
    }
    Ok((inserts, updates, deletes))
}

fn splitmix64(mut x: u64) -> u64 {
    x = x.wrapping_add(0x9E37_79B9_7F4A_7C15);
    x = (x ^ (x >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    x ^ (x >> 31)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn generates_deterministic_chaotic_mysql_orders() {
        let a = generate_orders(42, 32);
        let b = generate_orders(42, 32);
        assert_eq!(a, b);
        assert_ne!(a, generate_orders(43, 32));
        assert!(a.iter().any(|row| row.note.is_none()));
        assert!(a.iter().any(|row| row.amount_cents <= 0));
        assert!(a.iter().any(|row| row.payload_blob.len() == 4096));
        assert!(a.iter().filter(|row| row.customer_id == "cust-000").count() >= 12);
    }

    #[test]
    fn parses_human_byte_sizes_and_reaches_target_bytes() {
        assert_eq!(parse_byte_size("16MB").unwrap(), 16_000_000);
        assert_eq!(parse_byte_size("1GiB").unwrap(), 1_073_741_824);
        assert!(parse_byte_size("bad").is_err());

        let sized = generate_orders_for_bytes(11, 64 * 1024, DatasetProfile::WideBlob);
        let total: u64 = sized.iter().map(estimate_order_bytes).sum();
        assert!(total >= 64 * 1024);
        assert!(!sized.is_empty());
    }
}
