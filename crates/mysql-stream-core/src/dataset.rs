//! Deterministic, human-readable "Resplix Commerce Ledger" dataset and
//! live CDC mutation generator for MySQL 8.4 testing without external SQL files.

use anyhow::Result;
use mysql::{Params, prelude::Queryable};
use serde_json::json;

use crate::database::{connect, qualified, quote, validate_schema};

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

/// Generates deterministic chaotic ledger rows from `seed`.
pub fn generate_orders(seed: u64, count: usize) -> Vec<ChaoticOrder> {
    let mut state = seed ^ 0x9E37_79B9_7F4A_7C15;
    let statuses = ["PENDING", "SETTLED", "DISPUTED", "CANCELLED"];
    let currencies = ["USD", "EUR", "KES", "JPY"];
    let notes = [
        Some("Standard settlement — José García 📦"),
        None,
        Some("Quote \"test\" \\ slash\nmultiline entry — 東京物流"),
        Some("Łukasz Żółć priority wire"),
    ];

    let mut orders = Vec::with_capacity(count);
    for idx in 0..count {
        state = splitmix64(state);
        let customer_num = if idx % 5 < 2 { 0 } else { (state % 64) + 1 };
        let status = statuses[(state as usize) % statuses.len()].to_owned();
        let currency = currencies[((state >> 8) as usize) % currencies.len()].to_owned();
        let note = notes[((state >> 16) as usize) % notes.len()].map(str::to_owned);
        let amount_cents = match idx % 7 {
            0 => 0,
            1 => -((state % 50_000) as i64 + 1),
            _ => (state % 10_000_000) as i64 + 100,
        };
        let blob_len = if idx % 13 == 0 { 4096 } else { 24 };
        let payload_blob = vec![((state >> 24) & 0xFF) as u8; blob_len];
        let metadata_json = json!({
            "source": "resplix-sim",
            "seq": idx,
            "tags": ["ledger", status.to_lowercase(), "📦"],
            "nested": { "skew_bucket": customer_num == 0, "attempt": (idx % 3) + 1 },
        })
        .to_string();

        orders.push(ChaoticOrder {
            order_id: idx as i64 + 1,
            customer_id: format!("cust-{customer_num:03}"),
            status,
            amount_cents,
            currency,
            note,
            metadata_json,
            payload_blob,
        });
    }
    orders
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
}
