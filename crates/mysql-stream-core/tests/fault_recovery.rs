use std::{
    fs::{self, OpenOptions},
    io::{self, Write},
    net::Ipv4Addr,
    time::Duration,
};

use fault_harness::proxy::TcpProxy;
use resplix_backup_relay::{BackupFile, Config as RelayConfig, RestoreFile, relay_backup};
use tempfile::tempdir;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    time::timeout,
};
use wal_rs::{AppendOutcome, Writer, WriterOptions};

#[tokio::test]
async fn tcp_proxy_disconnects_binlog_stream_and_adds_latency() -> io::Result<()> {
    timeout(Duration::from_secs(5), async {
        let upstream = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
        let proxy = TcpProxy::start(upstream.local_addr()?).await?;

        let mut client = TcpStream::connect(proxy.local_addr()).await?;
        let (mut srv, _) = upstream.accept().await?;
        client.write_all(b"gtid-1").await?;
        let mut buf = [0u8; 6];
        srv.read_exact(&mut buf).await?;
        assert_eq!(&buf, b"gtid-1");

        proxy.set_available(false).await?;
        assert_eq!(client.read(&mut [0]).await.unwrap_or(0), 0);
        assert_eq!(srv.read(&mut [0]).await.unwrap_or(0), 0);

        proxy.set_available(true).await?;
        proxy.set_delay(Duration::from_millis(20)).await?;
        let mut recovered = TcpStream::connect(proxy.local_addr()).await?;
        let (mut srv2, _) = upstream.accept().await?;
        let started = tokio::time::Instant::now();
        recovered.write_all(b"gtid-2").await?;
        srv2.read_exact(&mut buf).await?;
        assert_eq!(&buf, b"gtid-2");
        assert!(started.elapsed() >= Duration::from_millis(15));

        proxy.shutdown().await?;
        Ok(())
    })
    .await?
}

#[test]
fn binlog_wal_repairs_torn_tail_and_resumes_relay() -> Result<(), Box<dyn std::error::Error>> {
    let wal_dir = tempdir()?;
    let options = WriterOptions {
        max_segment_bytes: 128,
        max_payload_bytes: 64,
    };

    let retained_from = {
        let mut writer = Writer::open_bounded(wal_dir.path(), options, 256)?;
        for seq in 0..4u64 {
            assert!(matches!(
                writer.append(format!("gtid-evt-{seq:04}").into_bytes())?,
                AppendOutcome::WrittenNotSynced
            ));
        }
        assert!(matches!(writer.sync()?, AppendOutcome::Durable));
        writer.reclaim_before(2)?;
        let retained = writer.first_sequence_id();
        writer.append(b"gtid-evt-0004".to_vec())?;
        assert!(matches!(writer.sync()?, AppendOutcome::Durable));
        retained
    };

    let mut segs: Vec<_> = fs::read_dir(wal_dir.path())?
        .filter_map(|e| e.ok().map(|entry| entry.path()))
        .filter(|p| p.extension().and_then(|e| e.to_str()) == Some("wal"))
        .collect();
    segs.sort();
    let tail = segs.last().expect("expected active wal segment");
    let mut file = OpenOptions::new().append(true).open(tail)?;
    file.write_all(&[0xFA, 0x11, 0x00, 0x99])?;
    file.sync_all()?;
    drop(file);

    let mut reopened = Writer::open_bounded(wal_dir.path(), options, 256)?;
    assert_eq!(reopened.first_sequence_id(), retained_from);
    let seqs: Vec<u64> = reopened
        .replay()
        .map(|r| r.map(|f| f.sequence_id))
        .collect::<Result<_, _>>()?;
    assert_eq!(seqs, (retained_from..=4).collect::<Vec<_>>());

    // Verify bounded backup relay completes idempotently on restart.
    let relay_root = tempdir()?;
    let src = relay_root.path().join("ibdata.tar");
    fs::write(&src, vec![0x5Au8; 64 * 1024])?;
    let relay_dir = relay_root.path().join("spool");
    let dst_dir = relay_root.path().join("dest-spool");
    let out = relay_root.path().join("restored.tar");
    let cfg = RelayConfig {
        chunk_bytes: 8192,
        relay_bytes: 32768,
        destination_bytes: 32768,
        minimum_free_bytes: 0,
    };

    let mut sink = RestoreFile::open(&out)?;
    let first = relay_backup(&BackupFile(&src), &relay_dir, &dst_dir, cfg, &mut sink)?;
    let mut sink2 = RestoreFile::open(&out)?;
    let second = relay_backup(&BackupFile(&src), &relay_dir, &dst_dir, cfg, &mut sink2)?;
    assert_eq!(first, second);
    assert_eq!(fs::read(&src)?, fs::read(&out)?);
    Ok(())
}
