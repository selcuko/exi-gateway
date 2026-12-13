//! The overflow evidence every private source keeps across restarts.

use super::*;
use serde::{Deserialize, Serialize};
use std::io::Write;
use std::path::{Path, PathBuf};

/// The file under EXI's state root that holds the evidence.
const OVERFLOW_FILE: &str = "private-overflow.json";

/// The format version this EXI writes and reads. A field an earlier EXI can
/// ignore keeps the version, and an earlier EXI reads past it; a change an
/// earlier EXI would misread takes a new version, which that EXI refuses.
const OVERFLOW_FILE_VERSION: u32 = 1;

/// The overflow evidence of every private source in this process: each
/// instrument with a fill or native execution entry no queue held, or one its
/// queue still held when the source wrote the file, and where its read starts.
/// The store that did not answer is Postgres, so the evidence lives in a file.
/// Each change is written through a temporary file that is synced and renamed
/// over the file before the source drops the fact or relies on the change, so
/// a restart reads what the stopped process held.
pub(crate) struct OverflowFile {
    path: PathBuf,
    entries: SyncMutex<Vec<StoredOverflow>>,
}

/// The file's version; a file without one is version 1.
#[derive(Deserialize)]
struct StoredVersion {
    #[serde(default = "first_version")]
    version: u32,
}

fn first_version() -> u32 {
    1
}

#[derive(Deserialize)]
struct StoredEntries {
    entries: Vec<StoredOverflow>,
}

#[derive(Serialize)]
struct StoredFile<'a> {
    version: u32,
    entries: &'a [StoredOverflow],
}

#[derive(Serialize, Deserialize)]
struct StoredOverflow {
    selection: StoredSelection,
    oldest: String,
    oldest_time: Option<StoredTime>,
    earliest: Option<StoredTime>,
    /// The evidence includes facts the store did not answer for that were
    /// still queued when the source wrote the file. A file an earlier EXI
    /// wrote has no such field, and its evidence is of facts no queue held.
    #[serde(default, skip_serializing_if = "is_false")]
    queued: bool,
    /// A field an earlier EXI does not know and ignores. An earlier file
    /// without it reads as evidence of either kind, which waits for a window
    /// that proves the ordinary fills were read.
    #[serde(default)]
    native_entries_only: bool,
}

fn is_false(value: &bool) -> bool {
    !*value
}

#[derive(PartialEq, Serialize, Deserialize)]
struct StoredSelection {
    account: Option<StoredAccount>,
    wallet: i32,
    instrument: StoredInstrument,
}

#[derive(PartialEq, Serialize, Deserialize)]
struct StoredAccount {
    venue: i32,
    account_uid: String,
}

#[derive(PartialEq, Serialize, Deserialize)]
struct StoredInstrument {
    venue: i32,
    market_type: i32,
    venue_symbol: String,
    instrument_id: String,
}

#[derive(Serialize, Deserialize)]
struct StoredTime {
    epoch_value: i64,
    unit: i32,
    kind: i32,
}

impl From<&CorrectionInstrument> for StoredSelection {
    fn from(selection: &CorrectionInstrument) -> Self {
        let instrument = &selection.instrument;
        Self {
            account: selection
                .scope
                .account
                .as_ref()
                .map(|account| StoredAccount {
                    venue: account.venue,
                    account_uid: account.account_uid.clone(),
                }),
            wallet: selection.scope.wallet,
            instrument: StoredInstrument {
                venue: instrument.venue,
                market_type: instrument.market_type,
                venue_symbol: instrument.venue_symbol.clone(),
                instrument_id: instrument.instrument_id.clone(),
            },
        }
    }
}

impl From<&StoredSelection> for CorrectionInstrument {
    fn from(stored: &StoredSelection) -> Self {
        let instrument = &stored.instrument;
        Self {
            scope: v1::ExecutionAccountScope {
                account: stored.account.as_ref().map(|account| v1::AccountIdentity {
                    venue: account.venue,
                    account_uid: account.account_uid.clone(),
                }),
                wallet: stored.wallet,
            },
            instrument: v1::InstrumentIdentity {
                venue: instrument.venue,
                market_type: instrument.market_type,
                venue_symbol: instrument.venue_symbol.clone(),
                instrument_id: instrument.instrument_id.clone(),
            },
        }
    }
}

impl From<&v1::Timestamp> for StoredTime {
    fn from(time: &v1::Timestamp) -> Self {
        Self {
            epoch_value: time.epoch_value,
            unit: time.unit,
            kind: time.kind,
        }
    }
}

impl From<&StoredTime> for v1::Timestamp {
    fn from(stored: &StoredTime) -> Self {
        Self {
            epoch_value: stored.epoch_value,
            unit: stored.unit,
            kind: stored.kind,
        }
    }
}

impl From<&OverflowInstrument> for StoredOverflow {
    fn from(instrument: &OverflowInstrument) -> Self {
        Self {
            selection: StoredSelection::from(&instrument.selection),
            oldest: instrument.oldest.clone(),
            oldest_time: instrument.oldest_time.as_ref().map(StoredTime::from),
            earliest: instrument.earliest.as_ref().map(StoredTime::from),
            queued: instrument.from_queue,
            native_entries_only: instrument.native_entries_only,
        }
    }
}

impl OverflowFile {
    /// Read the evidence under `state_root`. No file holds no evidence. A file
    /// that does not parse whole, or of a format version this EXI does not
    /// read, is refused, never read as empty: that would lose the evidence it
    /// holds.
    pub(crate) fn load(state_root: &Path) -> Result<Self, crate::ExecutionRuntimeError> {
        let path = state_root.join(OVERFLOW_FILE);
        let refused = |detail: String| crate::ExecutionRuntimeError::OverflowEvidence {
            path: path.display().to_string(),
            detail,
        };
        let bytes = match std::fs::read(&path) {
            Ok(bytes) => bytes,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                return Ok(Self {
                    path,
                    entries: SyncMutex::new(Vec::new()),
                })
            }
            Err(error) => return Err(refused(error.to_string())),
        };
        let version = serde_json::from_slice::<StoredVersion>(&bytes)
            .map_err(|error| refused(error.to_string()))?
            .version;
        if version != OVERFLOW_FILE_VERSION {
            return Err(refused(format!(
                "it is format version {version}, and this EXI reads only version \
                 {OVERFLOW_FILE_VERSION}"
            )));
        }
        let stored = serde_json::from_slice::<StoredEntries>(&bytes)
            .map_err(|error| refused(error.to_string()))?;
        Ok(Self {
            path,
            entries: SyncMutex::new(stored.entries),
        })
    }

    /// The evidence of the instruments `owns` selects, as a source takes it up
    /// when it starts. Every correction round of this process starts after
    /// those facts arrived.
    pub(super) fn restore(
        &self,
        owns: impl Fn(&CorrectionInstrument) -> bool,
    ) -> Vec<OverflowInstrument> {
        self.entries
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .iter()
            .map(|stored| OverflowInstrument {
                selection: CorrectionInstrument::from(&stored.selection),
                last_ms: 0,
                oldest_time: stored.oldest_time.as_ref().map(v1::Timestamp::from),
                oldest: stored.oldest.clone(),
                earliest: stored.earliest.as_ref().map(v1::Timestamp::from),
                native_entries_only: stored.native_entries_only,
                restored: true,
                from_queue: stored.queued,
            })
            .filter(|instrument| owns(&instrument.selection))
            .collect()
    }

    /// Log each entry no running source took up, such as one of an account
    /// whose key is gone. It stays in the file, and no correction reads it.
    pub(crate) fn log_unclaimed(&self, claimed: impl Fn(&CorrectionInstrument) -> bool) {
        for stored in self
            .entries
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .iter()
        {
            let selection = CorrectionInstrument::from(&stored.selection);
            if !claimed(&selection) {
                tracing::warn!(
                    path = %self.path.display(),
                    account_uid = selection.scope.account.as_ref().map_or("", |account| account.account_uid.as_str()),
                    wallet = selection.scope.wallet,
                    instrument = %selection.instrument.instrument_id,
                    oldest = %stored.oldest,
                    read_from = %time_text(stored.earliest.as_ref().map(v1::Timestamp::from).as_ref()),
                    "private overflow evidence names an instrument no running source carries; no correction reads it"
                );
            }
        }
    }

    /// Keep the evidence of `current`, drop that of `cleared`, and write the
    /// file. A write that fails is logged and answers why; the source keeps
    /// the evidence and writes the file whole again until a write succeeds.
    pub(super) fn write(
        &self,
        current: &[OverflowInstrument],
        cleared: &[CorrectionInstrument],
    ) -> Result<(), String> {
        let mut entries = self.entries.lock().unwrap_or_else(PoisonError::into_inner);
        let cleared: Vec<StoredSelection> = cleared.iter().map(StoredSelection::from).collect();
        entries.retain(|entry| !cleared.contains(&entry.selection));
        for instrument in current {
            let stored = StoredOverflow::from(instrument);
            match entries
                .iter_mut()
                .find(|entry| entry.selection == stored.selection)
            {
                Some(entry) => *entry = stored,
                None => entries.push(stored),
            }
        }
        self.persist(&entries).map_err(|error| {
            tracing::error!(
                path = %self.path.display(),
                %error,
                "the private overflow evidence was not written; a restart before its correction loses it"
            );
            error.to_string()
        })
    }

    fn persist(&self, entries: &[StoredOverflow]) -> std::io::Result<()> {
        let temporary = self
            .path
            .with_extension(format!("tmp-{}", std::process::id()));
        let written = (|| {
            let mut file = std::fs::File::create(&temporary)?;
            file.write_all(&serde_json::to_vec(&StoredFile {
                version: OVERFLOW_FILE_VERSION,
                entries,
            })?)?;
            file.sync_all()?;
            std::fs::rename(&temporary, &self.path)
        })();
        if written.is_err() {
            let _ = std::fs::remove_file(&temporary);
        }
        written?;
        // The rename itself lasts once the directory is synced.
        if let Some(directory) = self.path.parent() {
            std::fs::File::open(directory)?.sync_all()?;
        }
        Ok(())
    }
}

/// A venue time as a log names it.
pub(super) fn time_text(time: Option<&v1::Timestamp>) -> String {
    time.map_or_else(
        || "no venue time".to_owned(),
        |time| {
            let unit = v1::TimeUnit::try_from(time.unit)
                .map_or("TIME_UNIT_UNKNOWN", |unit| unit.as_str_name());
            format!("{} {unit}", time.epoch_value)
        },
    )
}
