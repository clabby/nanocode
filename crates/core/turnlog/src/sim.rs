use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU8, Ordering};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum Mutation {
    None,
    HoldForgetsAnswer,
    HoldPrunesUnsettled,
    PlacedInline,
    FencedServesReads,
    CellRootsSkipped,
    HostUnbounded,
    HostBoundIgnored,
    ReadsUnbounded,
    AnswersUnbounded,
    ChainMemberDropped,
    ResidentUntilSnapshot,
    UnindexedPinsPages,
    PlacedStayResident,
    FinishedKeepsPrompt,
    SealedRelowered,
    FactsResident,
    CacheNeverDue,
    ScopedInputLowered,
    BlobsResident,
    CacheInline,
    OpenMigrates,
    PrepareMigrates,
    ConflictSkipsReadBack,
    RetrySkipsReadBack,
    ScansUnbatched,
    SnapshotResetsRecovery,
    AbandonRunningJob,
    WritesUnreleasedFormat,
    OwnRowFences,
    GroupCommitOff,
    QueueDeadlineFixed,
    QueueRunsDropped,
    QueuedUntyped,
    FactsScanOnWriter,
    QueueDepthUncounted,
    SettleReloadsLog,
    ChildScopeIrreversible,
    AdoptionRescans,
    AdoptionRaceFails,
    ChildKeyFullPath,
    LegacyOpenRaceFails,
    LegacyOpenUnbounded,
    WarmLoadsHistory,
    ReadKeepsWarm,
    StoredKeySectionsAccumulate,
    StoredKeyReadsOldSections,
    DeclinedTrialWarms,
    CompactionSkipsDrop,
    CompactionDropsRetired,
    CompactedReadsEmpty,
    EstimatedTrialWrites,
    SegmentEndsIgnored,
    ReadsPerJob,
    ArchiveKeepsHead,
    RangesPerStatement,
    RetiredInline,
    RootUnpaged,
    InteriorUnshared,
    RetiredRunsUnmerged,
    RetiredMergeDrops,
    GroupsUnpaged,
    GroupLeavesUnread,
    RangesChunked,
    SectionLeavesUnread,
    RangesTextOrder,
    PlainsUnkept,
    PlainsKeptAfterLoad,
    DecodedKeptIdle,
    CachesUncounted,
    OptInIgnored,
    CheckpointPlainInsert,
    HostUntyped,
    UnwrittenLayoutAccepted,
    BlobsUnpaged,
    RespondedUnsnapshotted,
    SealUnverified,
    PartsSnapshotted,
    ContentRefUngated,
    IndexRunsUnmerged,
    IndexRunsWhole,
    IndexRunsOldestWins,
    SnapshotCostIgnored,
    ReadRowsHeld,
    PlainsUnshared,
    AheadInline,
    AheadUnskipped,
}

static MUTATION: AtomicU8 = AtomicU8::new(Mutation::None as u8);
thread_local! {
    static FORCED: std::cell::Cell<Option<crate::Format>> = const { std::cell::Cell::new(None) };
    static RELEASED: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static COMPACTING: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static ENDING: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static PAGING: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static INDEXING: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static BLOBBING: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static RUNNING: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static RESPONDING: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static REFERRING: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static AHEAD: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static APPENDED_MAX: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    static SEGMENT_ROWS_PAST_END: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    static FETCHES: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    static ARCHIVED_PAST: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    static ARCHIVES: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    static ACCUMULATED: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static LINKED_DECODES: std::cell::RefCell<BTreeMap<u64, u64>> = const { std::cell::RefCell::new(BTreeMap::new()) };
}

pub fn mutate(mutation: Mutation) {
    MUTATION.store(mutation as u8, Ordering::SeqCst);
}

pub fn mutated(mutation: Mutation) -> bool {
    MUTATION.load(Ordering::Relaxed) == mutation as u8
}

pub fn force(format: Option<crate::Format>) {
    FORCED.set(format);
    assert_eq!(
        FORCED.get(),
        format,
        "a seed's thread holds the format it forced"
    );
}

pub(crate) fn forced() -> Option<crate::Format> {
    FORCED.get()
}

pub fn accumulate_stored_keys(accumulated: bool) {
    ACCUMULATED.set(accumulated);
    assert_eq!(
        ACCUMULATED.get(),
        accumulated,
        "a seed's thread holds the stored key writes it chose"
    );
}

pub(crate) fn accumulated() -> bool {
    ACCUMULATED.get()
}

#[must_use]
pub fn stored_key_sections_max(fold: &crate::Fold) -> usize {
    fold.stored_key_sections_max()
}

pub fn release_layouts(released: bool) {
    RELEASED.set(released);
    assert_eq!(
        RELEASED.get(),
        released,
        "a seed's thread holds the layouts it released"
    );
}

pub fn release_compaction(released: bool) {
    COMPACTING.set(released);
    assert_eq!(
        COMPACTING.get(),
        released,
        "a seed's thread holds the compaction it released"
    );
}

pub fn release_paged_root(released: bool) {
    PAGING.set(released);
    assert_eq!(
        PAGING.get(),
        released,
        "a seed's thread holds the paged root it released"
    );
}

#[must_use]
pub fn root_bytes(stored: &[(u64, String)]) -> u64 {
    let Some(start) = stored
        .iter()
        .rposition(|(_, body)| body.starts_with(crate::codec::SNAPSHOT))
    else {
        return 0;
    };
    let end = stored[start + 1..]
        .iter()
        .take_while(|(_, body)| body.starts_with(crate::codec::PART))
        .count()
        + start
        + 1;
    let records = |rows: &[(u64, String)]| {
        crate::rows(rows)
            .unwrap_or_else(|error| panic!("a turn log row does not decode: {error}"))
            .iter()
            .flat_map(|row| {
                row.records()
                    .unwrap_or_else(|error| panic!("a turn log row does not decode: {error}"))
            })
            .collect::<Vec<_>>()
    };
    let Some((row, rows)) =
        records(&stored[start..end])
            .into_iter()
            .find_map(|record| match record {
                crate::Record::Root { row, rows } => Some((row, rows)),
                _ => None,
            })
    else {
        return 0;
    };
    let root = stored
        .iter()
        .filter(|(seq, _)| (row..row + rows).contains(seq))
        .cloned()
        .collect::<Vec<_>>();
    records(&root)
        .iter()
        .map(|record| serde_json::to_string(record).map_or(0, |line| line.len() as u64 + 1))
        .sum()
}

pub fn release_segment_ends(released: bool) {
    ENDING.set(released);
    assert_eq!(
        ENDING.get(),
        released,
        "a seed's thread holds the segment ends it released"
    );
}

#[must_use]
pub fn segment_rows_past_ends() -> u64 {
    SEGMENT_ROWS_PAST_END.get()
}

pub(crate) fn segment_rows_past_end(rows: u64) {
    SEGMENT_ROWS_PAST_END.set(SEGMENT_ROWS_PAST_END.get() + rows);
}

#[must_use]
pub fn linked_decodes() -> (u64, u64) {
    LINKED_DECODES.with_borrow_mut(|decodes| {
        let counted = (decodes.values().sum(), decodes.len() as u64);
        decodes.clear();
        counted
    })
}

pub(crate) fn decoded_linked(seq: u64) {
    LINKED_DECODES.with_borrow_mut(|decodes| *decodes.entry(seq).or_default() += 1);
}

pub(crate) fn archived(suffix_bytes: usize, bound_bytes: usize) {
    ARCHIVES.set(ARCHIVES.get() + 1);
    let past = suffix_bytes.saturating_sub(bound_bytes) as u64;
    ARCHIVED_PAST.set(ARCHIVED_PAST.get().max(past));
}

#[must_use]
pub fn archived_past() -> (u64, u64) {
    (ARCHIVES.replace(0), ARCHIVED_PAST.replace(0))
}

#[must_use]
pub fn fetches() -> u64 {
    FETCHES.get()
}

pub(crate) fn fetched() {
    FETCHES.set(FETCHES.get() + 1);
}

pub fn release_finished_index(released: bool) {
    INDEXING.set(released);
    assert_eq!(
        INDEXING.get(),
        released,
        "a seed's thread holds the finished turn index it released"
    );
}

pub fn release_paged_blobs(released: bool) {
    BLOBBING.set(released);
    assert_eq!(
        BLOBBING.get(),
        released,
        "a seed's thread holds the paged blob index it released"
    );
}

pub fn release_model_out_refs(released: bool) {
    REFERRING.set(released);
    assert_eq!(
        REFERRING.get(),
        released,
        "a seed's thread holds the model output references it released"
    );
}

pub fn release_written_ahead(released: bool) {
    AHEAD.set(released);
    assert_eq!(
        AHEAD.get(),
        released,
        "a seed's thread holds the rows written ahead it released"
    );
}

#[must_use]
pub fn appended_max() -> u64 {
    APPENDED_MAX.replace(0)
}

pub(crate) fn appended(bytes: usize) {
    let bytes = bytes as u64;
    APPENDED_MAX.set(APPENDED_MAX.get().max(bytes));
    assert!(
        APPENDED_MAX.get() >= bytes,
        "the largest append covers this one"
    );
}

pub fn release_response_parts(released: bool) {
    RESPONDING.set(released);
    assert_eq!(
        RESPONDING.get(),
        released,
        "a seed's thread holds the response parts it released"
    );
}

pub fn release_index_runs(released: bool) {
    RUNNING.set(released);
    assert_eq!(
        RUNNING.get(),
        released,
        "a seed's thread holds the index runs it released"
    );
}

pub(crate) fn released(layout: crate::Layout) -> bool {
    assert!(
        crate::Layout::ALL.contains(&layout),
        "a released layout is registered"
    );
    match layout {
        crate::Layout::ChildScopes => RELEASED.get(),
        crate::Layout::Compacted => COMPACTING.get(),
        crate::Layout::SegmentEnds => ENDING.get(),
        crate::Layout::PagedRoot => PAGING.get(),
        crate::Layout::FinishedIndex => INDEXING.get(),
        crate::Layout::PagedBlobs => BLOBBING.get(),
        crate::Layout::ResponseParts => RESPONDING.get(),
        crate::Layout::ModelOutRefs => REFERRING.get(),
        crate::Layout::IndexRuns => RUNNING.get(),
        crate::Layout::WrittenAhead => AHEAD.get(),
    }
}

pub async fn open(
    host: std::sync::Arc<dyn crate::LogHost>,
    scope: impl Into<std::sync::Arc<str>>,
) -> Result<crate::TurnLog, nanocode_durability_core::StoreError> {
    crate::TurnLog::open(host, scope).await
}

pub async fn follow(
    host: std::sync::Arc<dyn crate::LogHost>,
    scope: impl Into<std::sync::Arc<str>>,
) -> Result<crate::Follower, nanocode_durability_core::StoreError> {
    crate::TurnLog::follow(host, scope).await
}

pub async fn claim(
    follower: crate::Follower,
) -> Result<crate::TurnLog, nanocode_durability_core::StoreError> {
    follower.claim().await
}

#[must_use]
pub fn stamped(stamp: crate::Stamp, body: &str) -> String {
    crate::formats::stamp_row(stamp, body)
}
