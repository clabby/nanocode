use std::{cell::RefCell, collections::HashSet, rc::Rc};

use nanocode_durability::MemoryStore;
use nanocode_durability_core::{
    EncodedPayload, JournalState, OwnerId, OwnerToken, RetainedCheckpoint, StateStore, Transition,
    sim as durability_sim,
};

use super::FormatsStats;
use crate::{
    executor::{Clock, Ended, Executor, Task},
    rng::Rng,
};

const STATE: &str = "sealed-head";
const POINTS: [u64; 3] = [40, 220, 1_000];
const ADVANCES: u64 = 3;
const WINDOW: u64 = 16;
const GROWTH_MAX: u64 = 2;
const STEER_PPM: u64 = 200_000;
const FANOUT: u64 = 16;

struct Live {
    store: MemoryStore,
    owner: OwnerToken,
    journal: JournalState,
    steers: Vec<String>,
}

#[derive(Clone, Copy)]
struct Point {
    sealed: u64,
    head: u64,
    digits: u64,
    per_write: u64,
}

fn digits(value: u64) -> u64 {
    u64::from(value.checked_ilog10().unwrap_or(0)) + 1
}

fn levels(sealed: u64) -> u64 {
    u64::from(sealed.ilog(FANOUT)) + 1
}

fn encoded(text: String) -> Result<EncodedPayload, String> {
    EncodedPayload::encode(&text)
        .map_err(|error| format!("sealed head: a payload encodes: {error}"))
}

async fn write(live: &mut Live, transition: Transition) -> Result<(u64, u64), String> {
    let held = live.journal.revision();
    let revision = held + 1;
    live.journal
        .apply_transition(revision, transition)
        .map_err(|error| format!("sealed head: a transition applies: {error}"))?;
    live.journal
        .seal_receipts()
        .map_err(|error| format!("sealed head: receipts seal: {error}"))?;
    let records = live.journal.stage_records();
    let payload = live
        .journal
        .checkpoint_payload::<()>(None)
        .map_err(|error| format!("sealed head: the head encodes: {error}"))?;
    let bytes = payload.len()
        + records
            .iter()
            .map(|record| record.key.len() + record.value.len())
            .sum::<usize>();
    let landed = live
        .store
        .replace(STATE, &live.owner, held, &payload, &records)
        .await
        .map_err(|error| format!("sealed head: the head is replaced: {error}"))?;
    if landed != revision {
        return Err(format!(
            "sealed head: a replace at revision {held} lands at {landed}"
        ));
    }
    Ok((payload.len() as u64, bytes as u64))
}

async fn turn(rng: &mut Rng, live: &mut Live, number: u64) -> Result<(u64, u64), String> {
    let operation_id = format!("op-{number}");
    let mut written = 0;
    let (_, bytes) = write(
        live,
        Transition::OperationAccepted {
            operation_id: operation_id.clone(),
            input: encoded(format!("input {number}"))?,
        },
    )
    .await?;
    written += bytes;
    if rng.chance(STEER_PPM) {
        let message_id = format!("steer-{number}");
        let (_, bytes) = write(
            live,
            Transition::SteerAccepted {
                message_id: Some(message_id.clone()),
                operation_id: operation_id.clone(),
                steer_index: 1,
                accepted_after_model_call_index: 0,
                input: encoded(format!("steer {number}"))?,
                input_key: Some(format!("steer-input-{number}")),
            },
        )
        .await?;
        written += bytes;
        let (_, bytes) = write(
            live,
            Transition::SteerWithdrawn {
                operation_id: operation_id.clone(),
                steer_index: 1,
            },
        )
        .await?;
        written += bytes;
        live.steers.push(message_id);
    }
    for step in 0..ADVANCES {
        let (_, bytes) = write(
            live,
            Transition::ExecutionAdvanced {
                operation_id: operation_id.clone(),
                continuation: encoded(format!("continuation {number} {step}"))?,
            },
        )
        .await?;
        written += bytes;
    }
    let (head, bytes) = write(
        live,
        Transition::OperationCompleted {
            operation_id,
            checkpoint: encoded(format!("checkpoint {number}"))?,
            output: encoded(format!("output {number}"))?,
        },
    )
    .await?;
    Ok((head, written + bytes))
}

async fn cold(live: &mut Live) -> Result<JournalState, String> {
    let stored = live
        .store
        .peek(STATE)
        .await
        .map_err(|error| format!("sealed head: the head is read: {error}"))?;
    let payload = stored
        .payload
        .ok_or("sealed head: the stored head has no payload")?;
    let retained: RetainedCheckpoint<serde_json::Value> = serde_json::from_str(&payload)
        .map_err(|error| format!("sealed head: the stored head decodes: {error}"))?;
    JournalState::from_checkpoint(stored.revision, retained.nanocode_durable_state)
        .map_err(|error| format!("sealed head: the stored head opens: {error}"))
}

async fn probe(live: &mut Live, id: &str) -> Result<(JournalState, u64), String> {
    let mut state = cold(live).await?;
    let pages = state
        .probe_receipts(&mut live.store, STATE, &mut HashSet::new(), id)
        .await
        .map_err(|error| format!("sealed head: a probe for {id} reads: {error}"))?;
    Ok((state, pages))
}

async fn dedupes(
    rng: &mut Rng,
    live: &mut Live,
    sealed: u64,
    stats: &mut FormatsStats,
) -> Result<(), String> {
    let bound = 2 * levels(sealed);
    let sampled = format!("op-{}", rng.below(sealed));
    for operation_id in ["op-0".to_owned(), sampled] {
        let (state, pages) = probe(live, &operation_id).await?;
        stats.paged_probe_pages = stats.paged_probe_pages.max(pages);
        if pages > bound {
            return Err(format!(
                "sealed head: a cold probe for {operation_id} after {sealed} sealed operations reads {pages} pages, over {bound}"
            ));
        }
        if state.operation(&operation_id).is_none() || !state.receipts_exclude(&operation_id) {
            return Err(format!(
                "sealed head: a cold probe after {sealed} sealed operations does not find sealed operation {operation_id}"
            ));
        }
        let mut again = state;
        let refused = again.apply_transition(
            again.revision() + 1,
            Transition::OperationAccepted {
                operation_id: operation_id.clone(),
                input: encoded(format!("again {operation_id}"))?,
            },
        );
        if refused.is_ok() {
            return Err(format!(
                "sealed head: sealed operation {operation_id} is admitted again after {sealed} sealed operations"
            ));
        }
    }
    if let Some(message_id) = live.steers.first().cloned() {
        let (state, pages) = probe(live, &message_id).await?;
        let found = state
            .operations()
            .values()
            .any(|operation| operation.steer_receipts.contains_key(&message_id));
        if pages > bound || !found || !state.receipts_exclude_steer(&message_id) {
            return Err(format!(
                "sealed head: a cold probe for steer {message_id} after {sealed} sealed operations reads {pages} pages and finds it: {found}"
            ));
        }
    }
    let fresh = format!("fresh-{sealed}");
    let (state, pages) = probe(live, &fresh).await?;
    if pages > levels(sealed)
        || !state.receipts_exclude(&fresh)
        || state.operation(&fresh).is_some()
    {
        return Err(format!(
            "sealed head: a cold probe for new operation {fresh} after {sealed} sealed operations reads {pages} pages and is not excluded"
        ));
    }
    let mut reopened = cold(live).await?;
    reopened
        .read_receipt_spine(&mut live.store, STATE, &mut HashSet::new())
        .await
        .map_err(|error| format!("sealed head: the receipt spine is read: {error}"))?;
    live.journal = reopened;
    Ok(())
}

async fn paged(rng: &mut Rng, stats: &mut FormatsStats) -> Result<(), String> {
    let mut store =
        MemoryStore::new().map_err(|error| format!("sealed head: a store opens: {error}"))?;
    let owner = store
        .acquire(STATE, OwnerId::new())
        .await
        .map_err(|error| format!("sealed head: the state is acquired: {error}"))?
        .owner;
    let mut live = Live {
        store,
        owner,
        journal: JournalState::default(),
        steers: Vec::new(),
    };
    let (head, _) = turn(rng, &mut live, 0).await?;
    let mut sealed = 1;
    let base = Point {
        sealed,
        head,
        digits: digits(sealed) + digits(live.journal.revision()),
        per_write: 0,
    };
    let mut first: Option<Point> = None;
    for point in POINTS {
        let mut head = base.head;
        let mut window = (0, 0);
        while sealed < point {
            let (bytes, written) = turn(rng, &mut live, sealed).await?;
            head = bytes;
            sealed += 1;
            if point - sealed < WINDOW {
                window = (window.0 + written, window.1 + 1);
            }
        }
        let at = Point {
            sealed,
            head,
            digits: digits(sealed) + digits(live.journal.revision()),
            per_write: window.0 / window.1.max(1),
        };
        stats.paged_head_bytes = stats.paged_head_bytes.max(head);
        let grown = base.head + at.digits - base.digits;
        if at.head > grown {
            return Err(format!(
                "sealed head: the head holds {} bytes after {} sealed operations where {} after {} bound it to {grown}",
                at.head, at.sealed, base.head, base.sealed
            ));
        }
        if let Some(first) = first {
            if at.per_write > first.per_write * GROWTH_MAX {
                return Err(format!(
                    "sealed head: a turn writes {} bytes after {} sealed operations, {} after {}",
                    at.per_write, at.sealed, first.per_write, first.sealed
                ));
            }
        } else {
            first = Some(at);
        }
        dedupes(rng, &mut live, sealed, stats).await?;
    }
    Ok(())
}

pub(super) fn sealed_head(
    seed: u64,
    rng: &mut Rng,
    stats: &mut FormatsStats,
) -> Result<(), String> {
    durability_sim::release_state_formats(true);
    let slot = Rc::new(RefCell::new(None));
    let task: Task<'_> = {
        let slot = Rc::clone(&slot);
        Box::pin(async move {
            *slot.borrow_mut() = Some(paged(rng, stats).await);
        })
    };
    let run =
        Executor::new(Clock::new(), Rng::derive(seed, "formats sealed head")).run(vec![task], None);
    durability_sim::release_state_formats(false);
    if run != Ended::Finished {
        return Err(format!("sealed head: the check did not finish: {run:?}"));
    }
    slot.borrow_mut()
        .take()
        .ok_or_else(|| "sealed head: the check never answered".to_owned())?
}
