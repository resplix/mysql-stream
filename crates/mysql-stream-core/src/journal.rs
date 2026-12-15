use std::{marker::PhantomData, path::Path, time::Duration};

use anyhow::{Result, bail};
use serde::{Serialize, de::DeserializeOwned};
use wal_rs::{
    AppendOutcome, Writer,
    sentinel::{ShutdownSignal, ShutdownSignals, StorageProbe},
};

const SLOW_SYNC_THRESHOLD: Duration = Duration::from_millis(250);

pub(crate) struct Journal<T> {
    writer: Writer,
    probe: StorageProbe,
    record: PhantomData<T>,
}

impl<T: Serialize + DeserializeOwned> Journal<T> {
    pub fn open(path: &Path) -> Result<Self> {
        let mut writer = Writer::open(path)?;
        let probe = StorageProbe::new(SLOW_SYNC_THRESHOLD);
        // A complete frame can survive even when the process died before sync.
        // Each caller validates the record sequence as part of its recovery.
        let observation = writer.sync_observed(&probe)?;
        if let Some(event) = observation.event {
            eprintln!("mysql-stream WAL sync telemetry: {event:?}");
        }
        committed(observation.outcome)?;
        Ok(Self {
            writer,
            probe,
            record: PhantomData,
        })
    }

    pub fn watch_shutdown(&mut self, signals: ShutdownSignals) {
        self.writer.watch_shutdown(signals);
    }

    pub fn shutdown_requested(&self) -> Option<ShutdownSignal> {
        self.writer.shutdown_requested()
    }

    pub fn read(&self) -> impl Iterator<Item = Result<T>> + '_ {
        self.writer
            .replay()
            .map(|frame| Ok(serde_json::from_slice(&frame?.payload)?))
    }

    pub fn position(&self) -> u64 {
        self.writer.next_sequence_id()
    }

    pub fn read_from(&self, sequence: u64) -> Result<impl Iterator<Item = Result<T>> + '_> {
        Ok(self
            .writer
            .replay_from(sequence)?
            .map(|frame| Ok(serde_json::from_slice(&frame?.payload)?)))
    }

    pub fn append(&mut self, record: &T) -> Result<()> {
        match self.writer.append(serde_json::to_vec(record)?)? {
            AppendOutcome::WrittenNotSynced => Ok(()),
            AppendOutcome::PartialWrite { source, .. } | AppendOutcome::SyncFailed { source } => {
                Err(source.into())
            }
            AppendOutcome::Durable => bail!("unexpected WAL append outcome"),
        }
    }

    pub fn sync(&mut self) -> Result<()> {
        let observation = self.writer.sync_observed(&self.probe)?;
        if let Some(event) = observation.event {
            eprintln!("mysql-stream WAL sync telemetry: {event:?}");
        }
        committed(observation.outcome)
    }

    pub fn commit(&mut self, record: &T) -> Result<()> {
        self.append(record)?;
        self.sync()
    }
}

fn committed(outcome: AppendOutcome) -> Result<()> {
    match outcome {
        AppendOutcome::Durable => Ok(()),
        AppendOutcome::PartialWrite { source, .. } | AppendOutcome::SyncFailed { source } => {
            Err(source.into())
        }
        AppendOutcome::WrittenNotSynced => bail!("WAL sync did not commit"),
    }
}
