use anyhow::{Context, Result, ensure};
use mysql::{Conn, Opts, OptsBuilder, Row, Value, prelude::Queryable};
use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha256};
use std::time::Duration;

pub(crate) const INTERNAL: &str = "`_mysql_stream`";

pub(crate) fn connect(url: &str) -> Result<Conn> {
    let opts = Opts::from_url(url).map_err(|_| anyhow::anyhow!("invalid MySQL connection URL"))?;
    let mut connection = Conn::new(
        OptsBuilder::from_opts(opts)
            .tcp_connect_timeout(Some(Duration::from_secs(10)))
            .read_timeout(Some(Duration::from_secs(30)))
            .write_timeout(Some(Duration::from_secs(30))),
    )?;
    connection.query_drop("SET SESSION time_zone = '+00:00'")?;
    let version: String = connection
        .query_first("SELECT VERSION()")?
        .context("server version missing")?;
    ensure!(
        version.starts_with("8.4.") && !version.contains("MariaDB"),
        "MySQL 8.4 is required"
    );
    Ok(connection)
}

pub(crate) fn quote(name: &str) -> String {
    format!("`{}`", name.replace('`', "``"))
}

pub(crate) fn qualified(schema: &str, table: &str) -> String {
    format!("{}.{}", quote(schema), quote(table))
}

pub(crate) fn identity(conn: &mut Conn) -> Result<(String, String)> {
    conn.query_first("SELECT @@GLOBAL.server_uuid, @@GLOBAL.gtid_executed")?
        .context("source identity missing")
}

pub(crate) fn validate_schema(schema: &str) -> Result<()> {
    ensure!(
        !schema.is_empty()
            && ![
                "_mysql_stream",
                "mysql",
                "sys",
                "information_schema",
                "performance_schema"
            ]
            .iter()
            .any(|reserved| schema.eq_ignore_ascii_case(reserved)),
        "select a user schema"
    );
    Ok(())
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub(crate) struct Column {
    pub name: String,
    pub sql_type: String,
    pub collation: Option<String>,
    pub nullable: String,
    pub extra: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub(crate) struct Table {
    pub name: String,
    pub columns: Vec<Column>,
    pub keys: Vec<usize>,
}

impl Table {
    pub fn names(&self) -> String {
        self.columns
            .iter()
            .map(|column| quote(&column.name))
            .collect::<Vec<_>>()
            .join(",")
    }

    pub fn keys(&self) -> String {
        self.keys
            .iter()
            .map(|&index| quote(&self.columns[index].name))
            .collect::<Vec<_>>()
            .join(",")
    }

    pub fn order(&self) -> String {
        if self.keys.is_empty() {
            // A bytewise ordering preserves duplicates and avoids collation ties.
            self.columns
                .iter()
                .map(|column| format!("CAST({} AS BINARY)", quote(&column.name)))
                .collect::<Vec<_>>()
                .join(",")
        } else {
            self.keys()
        }
    }

    pub fn insert(&self, schema: &str) -> String {
        format!(
            "INSERT INTO {} ({}) VALUES ({})",
            qualified(schema, &self.name),
            self.names(),
            placeholders(self.columns.len())
        )
    }
}

pub(crate) fn placeholders(count: usize) -> String {
    vec!["?"; count].join(",")
}

pub(crate) fn tables(conn: &mut Conn, schema: &str) -> Result<Vec<Table>> {
    validate_schema(schema)?;
    let objects: Vec<(String, String)> = conn.exec(
        "SELECT TABLE_NAME, ENGINE FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA=? AND TABLE_TYPE='BASE TABLE' ORDER BY BINARY TABLE_NAME", (schema,))?;
    ensure!(
        !objects.is_empty(),
        "schema {schema} contains no base tables"
    );
    let mut result = Vec::with_capacity(objects.len());
    for (name, engine) in objects {
        ensure!(
            engine.eq_ignore_ascii_case("InnoDB"),
            "table {name} must use InnoDB"
        );
        let columns = conn.exec_map(
            "SELECT COLUMN_NAME, COLUMN_TYPE, COLLATION_NAME, IS_NULLABLE, EXTRA FROM INFORMATION_SCHEMA.COLUMNS WHERE TABLE_SCHEMA=? AND TABLE_NAME=? ORDER BY ORDINAL_POSITION",
            (schema, &name),
            |(name, sql_type, collation, nullable, extra)| Column { name, sql_type, collation, nullable, extra })?;
        let keys: Vec<Option<String>> = conn.exec(
            "SELECT COLUMN_NAME FROM INFORMATION_SCHEMA.STATISTICS WHERE TABLE_SCHEMA=? AND TABLE_NAME=? AND INDEX_NAME='PRIMARY' ORDER BY SEQ_IN_INDEX",
            (schema, &name))?;
        let columns: Vec<Column> = columns;
        ensure!(!columns.is_empty(), "missing columns in table {name}");
        for column in &columns {
            ensure!(
                !column.extra.contains("VIRTUAL GENERATED")
                    && !column.extra.contains("STORED GENERATED"),
                "generated column {} in {name} is unsupported",
                column.name
            );
        }
        let keys = keys
            .iter()
            .map(|key| {
                columns
                    .iter()
                    .position(|col| Some(&col.name) == key.as_ref())
                    .context("primary key column missing")
            })
            .collect::<Result<Vec<_>>>()?;
        result.push(Table {
            name,
            columns,
            keys,
        });
    }
    Ok(result)
}

pub(crate) fn durable_target(conn: &mut Conn) -> Result<()> {
    let (flush, binlog, sync): (u64, u8, u64) = conn.query_first(
        "SELECT @@GLOBAL.innodb_flush_log_at_trx_commit, @@GLOBAL.log_bin, @@GLOBAL.sync_binlog",
    )?.context("target durability settings missing")?;
    ensure!(
        flush == 1 && (binlog == 0 || sync == 1),
        "target requires innodb_flush_log_at_trx_commit=1 and sync_binlog=1 when binary logging is enabled"
    );
    Ok(())
}

pub(crate) fn target_matches(conn: &mut Conn, schema: &str, source: &[Table]) -> Result<()> {
    ensure!(
        tables(conn, schema)? == source,
        "source and target table definitions differ"
    );
    let triggers: u64 = conn
        .exec_first(
            "SELECT COUNT(*) FROM INFORMATION_SCHEMA.TRIGGERS WHERE TRIGGER_SCHEMA=?",
            (schema,),
        )?
        .unwrap_or_default();
    let foreign_keys: u64 = conn.exec_first("SELECT COUNT(*) FROM INFORMATION_SCHEMA.REFERENTIAL_CONSTRAINTS WHERE CONSTRAINT_SCHEMA=? OR UNIQUE_CONSTRAINT_SCHEMA=?", (schema, schema))?.unwrap_or_default();
    ensure!(
        triggers == 0 && foreign_keys == 0,
        "target schema must be prepared without triggers or foreign keys"
    );
    Ok(())
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub enum KeyValue {
    Null,
    Bytes(Vec<u8>),
    Int(i64),
    UInt(u64),
    Float(u32),
    Double(u64),
    Date(u16, u8, u8, u8, u8, u8, u32),
    Time(bool, u32, u8, u8, u8, u32),
}

impl From<Value> for KeyValue {
    fn from(value: Value) -> Self {
        match value {
            Value::NULL => Self::Null,
            Value::Bytes(value) => Self::Bytes(value),
            Value::Int(value) => Self::Int(value),
            Value::UInt(value) => Self::UInt(value),
            Value::Float(value) => Self::Float(value.to_bits()),
            Value::Double(value) => Self::Double(value.to_bits()),
            Value::Date(y, m, d, h, min, s, us) => Self::Date(y, m, d, h, min, s, us),
            Value::Time(n, d, h, min, s, us) => Self::Time(n, d, h, min, s, us),
        }
    }
}

impl From<&KeyValue> for Value {
    fn from(value: &KeyValue) -> Self {
        match value {
            KeyValue::Null => Self::NULL,
            KeyValue::Bytes(value) => Self::Bytes(value.clone()),
            KeyValue::Int(value) => Self::Int(*value),
            KeyValue::UInt(value) => Self::UInt(*value),
            KeyValue::Float(value) => Self::Float(f32::from_bits(*value)),
            KeyValue::Double(value) => Self::Double(f64::from_bits(*value)),
            KeyValue::Date(y, m, d, h, min, s, us) => Self::Date(*y, *m, *d, *h, *min, *s, *us),
            KeyValue::Time(n, d, h, min, s, us) => Self::Time(*n, *d, *h, *min, *s, *us),
        }
    }
}

pub(crate) type Hash = [u8; 32];

#[derive(Default)]
pub(crate) struct Merkle {
    nodes: Vec<Option<Hash>>,
}

impl Merkle {
    pub fn row(&mut self, row: &Row) -> Result<()> {
        let mut hash = Sha256::new();
        hash.update([0]);
        serde_json::to_writer(
            &mut hash,
            &row.clone()
                .unwrap()
                .into_iter()
                .map(KeyValue::from)
                .collect::<Vec<_>>(),
        )?;
        self.push(hash.finalize().into());
        Ok(())
    }

    pub fn push(&mut self, mut root: Hash) {
        for node in &mut self.nodes {
            if let Some(left) = node.take() {
                root = parent(left, root);
            } else {
                *node = Some(root);
                return;
            }
        }
        self.nodes.push(Some(root));
    }

    pub fn root(self) -> Hash {
        self.nodes
            .into_iter()
            .flatten()
            .reduce(|right, left| parent(left, right))
            .unwrap_or_else(|| Sha256::digest([2]).into())
    }
}

fn parent(left: Hash, right: Hash) -> Hash {
    let mut h = Sha256::new();
    h.update([1]);
    h.update(left);
    h.update(right);
    h.finalize().into()
}
