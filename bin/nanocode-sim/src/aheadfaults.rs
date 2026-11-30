use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicU8, AtomicU64, Ordering},
};

use nanocode_durability_core::{StoreError, StoreFuture};
use nanocode_turnlog::{Compaction, Extension, LogHost, MemoryLog, ScopeRows, StoredCheckpoint};

const SECTION_TAG: char = 'p';
const PART_TAG: char = '+';

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(u8)]
pub enum Fault {
    None,
    Dropped,
    Landed,
}

pub struct AheadFaults {
    inner: Arc<MemoryLog>,
    armed: AtomicU8,
    ahead: AtomicBool,
    injected: AtomicU64,
}

fn written_ahead(rows: &[(u64, String)]) -> bool {
    !rows.is_empty()
        && rows
            .iter()
            .all(|(_, body)| body.starts_with(SECTION_TAG) || body.starts_with(PART_TAG))
}

fn injected(fault: Fault) -> StoreError {
    StoreError::Backend(format!(
        "the append after the rows written ahead failed ({fault:?})"
    ))
}

impl AheadFaults {
    pub fn new(inner: Arc<MemoryLog>) -> Self {
        Self {
            inner,
            armed: AtomicU8::new(Fault::None as u8),
            ahead: AtomicBool::new(false),
            injected: AtomicU64::new(0),
        }
    }

    pub fn arm(&self, fault: Fault) {
        self.armed.store(fault as u8, Ordering::SeqCst);
        self.ahead.store(false, Ordering::SeqCst);
        assert_eq!(
            self.armed.load(Ordering::SeqCst),
            fault as u8,
            "a fault arms"
        );
    }

    pub fn disarm(&self) {
        self.arm(Fault::None);
    }

    pub fn injected(&self) -> u64 {
        self.injected.load(Ordering::SeqCst)
    }

    fn fault(&self, rows: &[(u64, String)]) -> Fault {
        if written_ahead(rows) {
            self.ahead.store(true, Ordering::SeqCst);
            return Fault::None;
        }
        if !self.ahead.swap(false, Ordering::SeqCst) {
            return Fault::None;
        }
        let fault = match self.armed.swap(Fault::None as u8, Ordering::SeqCst) {
            1 => Fault::Dropped,
            2 => Fault::Landed,
            _ => Fault::None,
        };
        if fault != Fault::None {
            self.injected.fetch_add(1, Ordering::SeqCst);
        }
        fault
    }

    fn faulted<'a>(
        fault: Fault,
        append: StoreFuture<'a, Result<(), StoreError>>,
    ) -> StoreFuture<'a, Result<(), StoreError>> {
        match fault {
            Fault::None => append,
            Fault::Dropped => {
                drop(append);
                Box::pin(std::future::ready(Err(injected(fault))))
            }
            Fault::Landed => Box::pin(async move {
                append.await?;
                Err(injected(fault))
            }),
        }
    }
}

impl LogHost for AheadFaults {
    fn call_bound(&self) -> Option<std::time::Duration> {
        self.inner.call_bound()
    }

    fn scan<'a>(
        &'a self,
        scope: &'a str,
        from: u64,
        to: u64,
    ) -> StoreFuture<'a, Result<Vec<(u64, String)>, StoreError>> {
        self.inner.scan(scope, from, to)
    }

    fn scan_ranges<'a>(
        &'a self,
        scope: &'a str,
        ranges: &'a [std::ops::Range<u64>],
    ) -> StoreFuture<'a, Result<Vec<ScopeRows>, StoreError>> {
        self.inner.scan_ranges(scope, ranges)
    }

    fn load<'a>(
        &'a self,
        scope: &'a str,
    ) -> StoreFuture<'a, Result<Vec<(u64, String)>, StoreError>> {
        self.inner.load(scope)
    }

    fn append<'a>(
        &'a self,
        scope: &'a str,
        rows: &'a [(u64, String)],
    ) -> StoreFuture<'a, Result<(), StoreError>> {
        let fault = self.fault(rows);
        if fault == Fault::Dropped {
            return Self::faulted(fault, Box::pin(std::future::ready(Ok(()))));
        }
        Self::faulted(fault, self.inner.append(scope, rows))
    }

    fn append_compacting<'a>(
        &'a self,
        scope: &'a str,
        rows: &'a [(u64, String)],
        compaction: Compaction<'a>,
    ) -> StoreFuture<'a, Result<(), StoreError>> {
        let fault = self.fault(rows);
        if fault == Fault::Dropped {
            return Self::faulted(fault, Box::pin(std::future::ready(Ok(()))));
        }
        Self::faulted(fault, self.inner.append_compacting(scope, rows, compaction))
    }

    fn extend<'a>(
        &'a self,
        scope: &'a str,
        extension: Extension<'a>,
    ) -> Option<StoreFuture<'a, Result<(), StoreError>>> {
        self.inner.extend(scope, extension)
    }

    fn checkpoint<'a>(
        &'a self,
        scope: &'a str,
    ) -> Option<StoreFuture<'a, Result<Option<StoredCheckpoint>, StoreError>>> {
        self.inner.checkpoint(scope)
    }

    fn save_checkpoint<'a>(
        &'a self,
        scope: &'a str,
        checkpoint: &'a StoredCheckpoint,
    ) -> Option<StoreFuture<'a, Result<(), StoreError>>> {
        self.inner.save_checkpoint(scope, checkpoint)
    }
}
