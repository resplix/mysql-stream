#![cfg(feature = "chaos")]

use std::{
    io::{BufRead, BufReader, Write},
    path::Path,
    process::{Child, Command, Stdio},
    sync::mpsc,
    thread,
    time::Duration,
};

use mysql::{Conn, prelude::Queryable};
use mysql_stream_core::{
    SnapshotMode, SnapshotOptions, plan_snapshot, verify_catchup, verify_snapshot,
};

const BIN: &str = env!("CARGO_BIN_EXE_mysql-stream");

fn fixture(conn: &mut Conn, schema: &str) {
    conn.query_drop(format!("CREATE DATABASE {schema}"))
        .unwrap();
    conn.query_drop(format!("CREATE TABLE {schema}.items (group_id VARCHAR(40), serial BIGINT UNSIGNED, value_ VARCHAR(40), PRIMARY KEY (group_id,serial)) ENGINE=InnoDB")).unwrap();
    conn.query_drop(format!(
        "CREATE TABLE {schema}.keyless (label VARCHAR(20)) ENGINE=InnoDB"
    ))
    .unwrap();
}

fn barrier(args: &[&str], phase: &str) -> Child {
    let mut child = Command::new(BIN)
        .args(args)
        .env("MYSQL_STREAM_CRASH_BARRIER", phase)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let stdout = child.stdout.take().unwrap();
    let (send, receive) = mpsc::channel();
    thread::spawn(move || {
        let mut line = String::new();
        let mut stdout = BufReader::new(stdout);
        let _ = stdout.read_line(&mut line);
        let _ = send.send(line);
        let _ = std::io::copy(&mut stdout, &mut std::io::sink());
    });
    let line = receive
        .recv_timeout(Duration::from_secs(30))
        .unwrap_or_default();
    if line.trim() != format!("barrier={phase}") {
        let _ = child.kill();
        let _ = child.wait();
        panic!("missing {phase} barrier: {line}");
    }
    child
}

fn kill(mut child: Child) {
    child.kill().unwrap();
    assert!(!child.wait().unwrap().success());
}

fn invoke(args: &[&str]) -> serde_json::Value {
    let out = Command::new(BIN).args(args).output().unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    serde_json::from_slice(&out.stdout).unwrap()
}

fn gtid(conn: &mut Conn) -> String {
    conn.query_first("SELECT @@GLOBAL.gtid_executed")
        .unwrap()
        .unwrap()
}

#[test]
#[ignore = "requires the two disposable MySQL instances from test/test-migration.sh"]
fn snapshot_and_cdc_resume_and_verify() {
    let root = tempfile::tempdir().unwrap();
    let src = std::env::var("MYSQL_TEST_SOURCE").unwrap();
    let dst = std::env::var("MYSQL_TEST_TARGET").unwrap();
    let mut source = Conn::new(src.as_str()).unwrap();
    let mut target = Conn::new(dst.as_str()).unwrap();
    let schema = "migration_fixture";
    fixture(&mut source, schema);
    fixture(&mut target, schema);
    source.query_drop("INSERT INTO migration_fixture.items VALUES ('z',18446744073709551610,'large'),('a',2,'two'),('a',19,'nineteen'),('é',5,'text'),('a',9523,'sparse')").unwrap();
    source.query_drop("INSERT INTO migration_fixture.keyless VALUES (NULL),('duplicate'),('duplicate'),(''),('é')").unwrap();
    source.query_drop("SET GLOBAL super_read_only=ON").unwrap();

    let options = SnapshotOptions {
        source: src.clone(),
        schema: schema.into(),
        mode: SnapshotMode::Frozen,
        workers: 3,
        range_rows: 2,
        batch_rows: 1,
    };
    let plan = plan_snapshot(&options).unwrap();
    assert_eq!(plan.ranges.len(), 4);
    let state = root.path().to_str().unwrap();
    let base = [
        "migrate",
        "--source",
        &src,
        "--target",
        &dst,
        "--schema",
        schema,
        "--state-dir",
        state,
        "--range-rows",
        "2",
        "--batch-rows",
        "1",
        "--workers",
        "1",
    ];
    kill(barrier(&base, "snapshot_after_target_commit"));
    let mut resume = base;
    *resume.last_mut().unwrap() = "3";
    let migrated = invoke(&resume);
    assert_eq!(migrated["shards"].as_array().unwrap().len(), 4);
    assert_eq!(invoke(&resume), migrated);
    assert!(
        verify_snapshot(&options, &dst, Some(&plan.anchor.gtid))
            .unwrap()
            .mismatches
            .is_empty()
    );
    target
        .query_drop(
            "UPDATE migration_fixture.items SET value_='bad' WHERE group_id='a' AND serial=2",
        )
        .unwrap();
    assert_eq!(
        verify_snapshot(&options, &dst, None)
            .unwrap()
            .mismatches
            .len(),
        1
    );
    target
        .query_drop(
            "UPDATE migration_fixture.items SET value_='two' WHERE group_id='a' AND serial=2",
        )
        .unwrap();

    source.query_drop("SET GLOBAL super_read_only=OFF").unwrap();
    let mut mutation = source.start_transaction(mysql::TxOpts::default()).unwrap();
    mutation.query_drop("UPDATE migration_fixture.items SET serial=3,value_='three' WHERE group_id='a' AND serial=2").unwrap();
    mutation
        .query_drop("DELETE FROM migration_fixture.items WHERE group_id='a' AND serial=19")
        .unwrap();
    mutation
        .query_drop("INSERT INTO migration_fixture.items VALUES ('bb',7,'new')")
        .unwrap();
    mutation.commit().unwrap();
    source.query_drop("FLUSH BINARY LOGS").unwrap();
    source
        .query_drop("INSERT INTO migration_fixture.items VALUES ('c',9,'rotated')")
        .unwrap();
    let checkpoint = gtid(&mut source);
    let cdc = [
        "binlog-stream",
        "--source",
        &src,
        "--target",
        &dst,
        "--schema",
        schema,
        "--state-dir",
        state,
        "--server-id",
        "401",
        "--until-gtid",
        &checkpoint,
    ];
    kill(barrier(&cdc, "binlog_after_capture"));
    let updated = |target: &mut Conn| {
        target
            .query_first::<u64, _>(
                "SELECT COUNT(*) FROM migration_fixture.items WHERE group_id='a' AND serial=3",
            )
            .unwrap()
            .unwrap()
    };
    assert_eq!(updated(&mut target), 0);
    kill(barrier(&cdc, "binlog_after_apply"));
    assert_eq!(updated(&mut target), 1);
    assert_eq!(invoke(&cdc)["applied_gtid"], checkpoint);
    assert_eq!(updated(&mut target), 1);
    assert_eq!(invoke(&cdc)["transactions"], 2);
    source.query_drop("SET GLOBAL super_read_only=ON").unwrap();
    assert!(
        verify_catchup(&options, &dst, &checkpoint, root.path())
            .unwrap()
            .mismatches
            .is_empty()
    );

    source.query_drop("SET GLOBAL super_read_only=OFF").unwrap();
    source
        .query_drop("INSERT INTO migration_fixture.items VALUES ('missing',10,'purged')")
        .unwrap();
    source.query_drop("FLUSH BINARY LOGS").unwrap();
    let row: mysql::Row = source
        .query_first("SHOW BINARY LOG STATUS")
        .unwrap()
        .unwrap();
    let file: String = row.get(0).unwrap();
    assert!(
        file.bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'-'))
    );
    source
        .query_drop(format!("PURGE BINARY LOGS TO '{file}'"))
        .unwrap();
    let current = gtid(&mut source);
    let mut purged = cdc;
    *purged.last_mut().unwrap() = &current;
    let out = Command::new(BIN).args(purged).output().unwrap();
    assert!(!out.status.success() && String::from_utf8_lossy(&out.stderr).contains("purged"));

    live_snapshot(
        &root.path().join("live"),
        &src,
        &dst,
        &mut source,
        &mut target,
    );
}

fn live_snapshot(state: &Path, src: &str, dst: &str, source: &mut Conn, target: &mut Conn) {
    fixture(source, "live_fixture");
    fixture(target, "live_fixture");
    source
        .query_drop("INSERT INTO live_fixture.items VALUES ('a',1,'before'),('z',100,'before')")
        .unwrap();
    let state = state.to_str().unwrap();
    let args = [
        "migrate",
        "--source",
        src,
        "--target",
        dst,
        "--schema",
        "live_fixture",
        "--state-dir",
        state,
        "--snapshot-mode",
        "live",
        "--range-rows",
        "1",
        "--workers",
        "2",
    ];
    let mut child = barrier(&args, "live_snapshot_open");
    source
        .query_drop("UPDATE live_fixture.items SET value_='after'")
        .unwrap();
    child
        .stdin
        .take()
        .unwrap()
        .write_all(b"continue\n")
        .unwrap();
    assert!(child.wait().unwrap().success());
    let rows: Vec<String> = target
        .query("SELECT value_ FROM live_fixture.items ORDER BY group_id")
        .unwrap();
    assert_eq!(rows, ["before", "before"]);
}
