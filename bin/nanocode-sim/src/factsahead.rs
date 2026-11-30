use std::{collections::BTreeMap, sync::Arc};

use nanocode_durability_core::{
    Digest, Fact, FactSink, Marker, Snapshot, StoredFact, VALUE_INLINE_BYTES, Values,
};
use nanocode_sync::FutureExt;
use nanocode_turnlog::{APPEND_BYTES_MAX, LogHost, Point, TurnLog};
use serde_json::value::{RawValue, to_raw_value};

use crate::{
    aheadfaults::{AheadFaults, Fault},
    facts::writing,
    rng::Rng,
};

const SCOPE: &str = "facts-ahead";
const CACHED_STATE: &str = "ahead";
const CACHED_FAMILY: &str = "sim-ahead";
const STEPS_MIN: u64 = 6;
const STEPS_MAX: u64 = 14;
const SNAPSHOT_ROWS_MIN: u64 = 2;
const SNAPSHOT_ROWS_MAX: u64 = 6;
const SMALL_BLOB_BYTES_MAX: u64 = 1 << 16;
const BIG_BLOB_BYTES: usize = APPEND_BYTES_MAX / 4 * 5;
const CACHE_PPM: u64 = 300_000;
const REOPEN_PPM: u64 = 250_000;
const FAULT_PPM: u64 = 250_000;
const LANDED_PPM: u64 = 500_000;
const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
const CHAR_BITS: u32 = 6;

#[derive(Clone, Copy, Debug, Default)]
pub struct AheadStats {
    pub blobs: u64,
    pub big: u64,
    pub cached: u64,
    pub faults: u64,
    pub reopens: u64,
    pub appended_max: u64,
}

pub struct Phase<'a> {
    pub rng: &'a mut Rng,
    pub faults: &'a Arc<AheadFaults>,
    pub big: bool,
    pub always_fault: bool,
}

struct World<'a> {
    phase: Phase<'a>,
    log: TurnLog,
    rows: usize,
    blobs: BTreeMap<Digest, Box<RawValue>>,
    cached: Option<Box<RawValue>>,
    stats: AheadStats,
}

fn ready<T>(future: impl Future<Output = T>) -> T {
    future
        .now_or_never()
        .expect("the simulated log answers without waiting")
}

fn text(rng: &mut Rng, bytes: usize) -> String {
    let mut text = String::with_capacity(bytes + 16);
    let per_draw = u64::BITS / CHAR_BITS;
    while text.len() < bytes {
        let mut draw = rng.draw();
        for _ in 0..per_draw {
            text.push(char::from(ALPHABET[(draw % 64) as usize]));
            draw >>= CHAR_BITS;
        }
    }
    assert!(text.len() >= bytes, "a drawn text holds the bytes asked");
    text
}

fn open(host: &Arc<AheadFaults>, rows: usize) -> Result<TurnLog, String> {
    let host: Arc<dyn LogHost> = host.clone();
    ready(nanocode_turnlog::sim::open(host, SCOPE))
        .map(|log| log.snapshot_rows(Some(rows)))
        .map_err(|error| format!("open the log written ahead: {error}"))
}

impl World<'_> {
    fn arm(&mut self) -> u64 {
        if self.phase.always_fault || self.phase.rng.chance(FAULT_PPM) {
            self.phase.faults.arm(if self.phase.rng.chance(LANDED_PPM) {
                Fault::Landed
            } else {
                Fault::Dropped
            });
        }
        self.phase.faults.injected()
    }

    fn commit(
        &mut self,
        write: impl FnOnce(&mut nanocode_turnlog::Writing) -> Result<(), String> + Send + 'static,
    ) -> Result<(), String> {
        let before = self.arm();
        let faults = Arc::clone(self.phase.faults);
        writing(&self.log, move |writing| {
            write(writing)?;
            match ready(writing.commit(Point::Progress)) {
                Err(error) if faults.injected() == before => {
                    Err(format!("commit a blob written ahead: {error}"))
                }
                Err(_) => ready(writing.commit(Point::Progress))
                    .map(drop)
                    .map_err(|error| format!("retry a commit after its append failed: {error}")),
                Ok(_) => Ok(()),
            }
        })?;
        self.phase.faults.disarm();
        let appended = nanocode_turnlog::sim::appended_max();
        self.stats.appended_max = self.stats.appended_max.max(appended);
        if appended > APPEND_BYTES_MAX as u64 {
            return Err(format!(
                "a host append wrote {appended} bytes, past the {APPEND_BYTES_MAX} one append may hold"
            ));
        }
        if self.phase.faults.injected() > before {
            self.stats.faults += 1;
            self.reopen()?;
        }
        Ok(())
    }

    fn blob(&mut self, bytes: usize) -> Result<(), String> {
        let json = to_raw_value(&text(self.phase.rng, bytes)).map_err(|error| error.to_string())?;
        let digest = Digest::of(json.get().as_bytes());
        self.blobs.insert(digest, json.clone());
        self.stats.blobs += 1;
        self.commit(move |writing| {
            writing
                .put_blob(&digest, &json)
                .map_err(|error| format!("put a blob: {error}"))?;
            let marker: StoredFact = Fact::Marker(Marker::Blob {
                digest,
                bytes: json.get().len() as u64,
            });
            writing
                .append(marker)
                .map(drop)
                .map_err(|error| format!("place a blob: {error}"))
        })
    }

    fn cache(&mut self, bytes: usize) -> Result<(), String> {
        let state =
            to_raw_value(&text(self.phase.rng, bytes)).map_err(|error| error.to_string())?;
        self.cached = Some(state.clone());
        self.stats.cached += 1;
        self.commit(move |writing| {
            let seq = writing.fold().next_fact() - 1;
            let snapshot = Snapshot {
                family: CACHED_FAMILY.to_owned(),
                format: 1,
                seq,
                applied: seq,
                values: Values::default(),
                state,
            };
            writing
                .cache_state(CACHED_STATE, &snapshot)
                .map(drop)
                .map_err(|error| format!("cache a fold: {error}"))
        })
    }

    fn reopen(&mut self) -> Result<(), String> {
        self.stats.reopens += 1;
        self.log = open(self.phase.faults, self.rows)?;
        self.check()
    }

    fn check(&self) -> Result<(), String> {
        let digests = self.blobs.keys().copied().collect::<Vec<_>>();
        let read = ready(self.log.blobs(&digests))
            .map_err(|error| format!("read the blobs written ahead: {error}"))?;
        for (digest, json) in &self.blobs {
            if read.get(digest).map(|held| held.get()) != Some(json.get()) {
                return Err(format!("blob {digest:?} reads back changed or missing"));
            }
        }
        let facts = writing(&self.log, crate::facts::logged)?;
        let markers = facts
            .iter()
            .filter(|(_, fact)| matches!(fact, Fact::Marker(Marker::Blob { .. })))
            .count() as u64;
        if markers != self.stats.blobs + self.stats.cached {
            return Err(format!(
                "the log places {markers} blobs after {} were committed",
                self.stats.blobs + self.stats.cached
            ));
        }
        if let Some(cached) = &self.cached {
            let held = ready(self.log.cached_state(CACHED_STATE))
                .map_err(|error| format!("read the cached fold: {error}"))?;
            if held.as_ref().map(|snapshot| snapshot.state.get()) != Some(cached.get()) {
                return Err("the cached fold written ahead reads back changed".to_owned());
            }
        }
        Ok(())
    }
}

pub fn run(phase: Phase<'_>) -> Result<AheadStats, String> {
    let rows = usize::try_from(phase.rng.range(SNAPSHOT_ROWS_MIN, SNAPSHOT_ROWS_MAX))
        .expect("a row count fits");
    let log = open(phase.faults, rows)?;
    let mut world = World {
        phase,
        log,
        rows,
        blobs: BTreeMap::new(),
        cached: None,
        stats: AheadStats::default(),
    };
    let steps = world.phase.rng.range(STEPS_MIN, STEPS_MAX);
    let big = world.phase.big.then(|| world.phase.rng.below(steps));
    let small = || VALUE_INLINE_BYTES as u64..=SMALL_BLOB_BYTES_MAX;
    for step in 0..steps {
        let bytes = if big == Some(step) {
            world.stats.big += 1;
            BIG_BLOB_BYTES
        } else {
            let range = small();
            usize::try_from(world.phase.rng.range(*range.start(), *range.end()))
                .expect("a blob size fits")
        };
        if world.stats.blobs > 0 && world.phase.rng.chance(CACHE_PPM) {
            world.cache(bytes)?;
        } else {
            world.blob(bytes)?;
        }
        if world.phase.rng.chance(REOPEN_PPM) {
            world.reopen()?;
        } else {
            world.check()?;
        }
    }
    world.reopen()?;
    Ok(world.stats)
}
