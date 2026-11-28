use std::{
    ops::Range,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use nanocode::{
    ClaudeClient, CodeModeExecutors, HarnessFamily, HostFuture, ModelSelection, Nanocode,
    PromptRequest, Tools,
    claude::transport::{HttpError, HttpFuture, HttpRequest, HttpResponse, HttpTransport},
    durability::{SessionRecord, SessionStore},
    session_host::{Delivery, Driven, InboxHost, LoggedEvent, Next, PassEnd, TurnInbox, TurnState},
    turnlog::OneLog,
};
use nanocode_code_mode::code_mode::LocalCells;
use nanocode_durability_core::StateStore;
use nanocode_turnlog::Fold;
use serde_json::{Map, Value, json};

use super::{Host, Reopen, Shape, opened, queued, row_bytes_max, submitted};
use crate::{memory, rng::Rng};

const TOOL: &str = "lookup";
const EXECUTOR: &str = "local";
const CELL_CALLS: u64 = 3;
const STORED_KEYS: u64 = 20;
const STORED_BYTES: Range<u64> = 256..4_097;
const SOURCE_BYTES: Range<u64> = 128..1_025;
const TEXT_BYTES: Range<u64> = 128..1_025;

#[derive(Clone, Copy)]
struct Sizes {
    stored: u64,
    source: u64,
    text: u64,
}

struct Wire {
    sizes: Sizes,
    compact_turns: u64,
    turn: AtomicU64,
    round: AtomicU64,
}

impl Wire {
    fn code(&self, at: u64) -> String {
        let sizes = self.sizes;
        format!(
            "const big = '{}'; for (let j = 0; j < {CELL_CALLS}; j++) await tools.{TOOL}({{ key: 'k' + j }}); \
             store('s' + ({at} % {STORED_KEYS}), 'x'.repeat({}) + {at}); text('r'.repeat({}) + big.length)",
            "L".repeat(usize::try_from(sizes.source).expect("a source length fits")),
            sizes.stored,
            sizes.text
        )
    }

    fn begin(&self, at: u64) {
        self.turn.store(at, Ordering::Release);
        self.round.store(0, Ordering::Release);
    }
}

struct Wired(Arc<Wire>);

impl HttpTransport for Wired {
    fn post(&self, request: HttpRequest) -> HttpFuture<'_, Result<HttpResponse, HttpError>> {
        Box::pin(async move {
            let compacting = request.body.contains(memory::COMPACT_MARK);
            drop(request);
            let at = self.0.turn.load(Ordering::Acquire);
            if compacting {
                let id = format!("cells{at}c");
                let block = json!({"type": "text", "text": ""});
                let delta =
                    json!({"type": "text_delta", "text": format!("summary before turn {at}")});
                let sse = crate::server::events(
                    memory::CLAUDE_MODEL,
                    &id,
                    &block,
                    Some(delta),
                    "end_turn",
                );
                return Ok(memory::sse_response(sse));
            }
            let round = self.0.round.fetch_add(1, Ordering::AcqRel);
            let id = format!("cells{at}r{round}");
            let full = round > 0 && (at + 1) % self.0.compact_turns == 0;
            let input_tokens = if full {
                nanocode::claude::default_context_window_tokens(memory::CLAUDE_MODEL)
            } else {
                1
            };
            let (block, delta, stop) = if round == 0 {
                (
                    json!({"type": "tool_use", "id": format!("toolu_{id}"), "name": "exec", "input": {}}),
                    json!({"type": "input_json_delta", "partial_json": json!({"code": self.0.code(at)}).to_string()}),
                    "tool_use",
                )
            } else {
                (
                    json!({"type": "text", "text": ""}),
                    json!({"type": "text_delta", "text": "ok"}),
                    "end_turn",
                )
            };
            let sse = crate::server::events_after(
                memory::CLAUDE_MODEL,
                &id,
                (&block, Some(delta)),
                stop,
                input_tokens,
            );
            Ok(memory::sse_response(sse))
        })
    }
}

struct Quiet;

impl InboxHost for Quiet {
    fn publish(&self, _events: Vec<LoggedEvent>) -> HostFuture<'_, Result<(), String>> {
        Box::pin(async { Ok(()) })
    }

    fn next<'a>(
        &'a self,
        _request_id: &'a str,
        _end: PassEnd,
        _delivery: &'a Delivery,
    ) -> HostFuture<'a, Next> {
        Box::pin(async { Next::Done })
    }
}

struct Lookup;

impl nanocode::FunctionHandler for Lookup {
    fn call<'a>(
        &'a self,
        _name: &'a str,
        input: Value,
        _context: nanocode::tools::ToolContext<'a>,
    ) -> nanocode::HostFuture<'a, Result<Value, String>> {
        Box::pin(async move { Ok(json!({"key": input.get("key"), "value": 1})) })
    }
}

async fn runtime(
    log: &Arc<OneLog>,
    wire: &Arc<Wire>,
    store: SessionStore,
) -> Result<Nanocode, String> {
    let journals = log
        .journals()
        .await
        .map_err(|error| format!("the cell journals do not open: {error}"))?;
    let executors = CodeModeExecutors::new();
    executors.insert(EXECUTOR, Arc::new(LocalCells::new().journals(journals)));
    executors.set_default(Some(Arc::from(EXECUTOR)));
    let tools = Tools::builder()
        .without_defaults()
        .tool(nanocode::FunctionTool::new(
            TOOL,
            "Look up a key.",
            json!({"type": "object", "properties": {"key": {"type": "string"}}, "required": ["key"]}),
            Arc::new(Lookup),
        ))
        .code_mode_host(executors)
        .build()
        .map_err(|error| format!("the cell tools build: {error}"))?;
    let client = ClaudeClient::messages_api(
        memory::BASE_URL,
        "sk-sim",
        memory::CONNECT_TIMEOUT,
        memory::IDLE_TIMEOUT,
    )
    .map_err(|error| format!("claude client: {error}"))?
    .with_transport(Wired(Arc::clone(wire)));
    Nanocode::builder()
        .tools(tools)
        .runner_management(false)
        .workspace(std::env::temp_dir())
        .durability(store)
        .claude(nanocode::ClaudeHarness::new(client))
        .build()
        .map_err(|error| format!("runtime build: {error}"))
}

fn session_store(log: &Arc<OneLog>) -> Result<SessionStore, String> {
    nanocode::session_store(log.store()).map_err(|error| error.to_string())
}

async fn cell_turn(
    log: &OneLog,
    agent: &nanocode::Agent,
    wire: &Wire,
    rng: &mut Rng,
    at: u64,
) -> Result<(), String> {
    let request = submitted(log, rng, at).await?;
    wire.begin(at);
    let running = agent
        .prompt(
            PromptRequest::new(format!("turn {at}: run a cell")).request_id(format!("cells-{at}")),
        )
        .await
        .map_err(|error| format!("turn {at}: {error}"))?;
    running
        .result()
        .await
        .map_err(|error| format!("turn {at} result: {error}"))?;
    if wire.round.load(Ordering::Acquire) < 2 {
        return Err(format!("turn {at} ran no cell"));
    }
    let result = Map::from_iter([("text".to_owned(), Value::String(format!("answer {at}")))]);
    match log.finish(&request, TurnState::Completed, &result).await {
        Ok(Some(_)) => Ok(()),
        answer => Err(format!("turn {at} finishes as {answer:?}")),
    }
}

async fn written(host: &Host, rng: &mut Rng, shape: Shape, wire: &Arc<Wire>) -> Result<(), String> {
    let log = opened(host, shape).await?;
    let runtime = runtime(&log, wire, session_store(&log)?).await?;
    let agent = memory::claude_spawn(&runtime, true).await?;
    for at in 0..shape.turns {
        cell_turn(&log, &agent, wire, rng, at).await?;
    }
    memory::close(Some(agent)).await;
    drop(runtime.shutdown().await);
    let mut store = log.store();
    store
        .flush()
        .await
        .map_err(|error| format!("the log does not flush: {error}"))
}

pub(super) async fn reopen(seed: u64, shape: Shape) -> Result<(Reopen, u64), String> {
    let host = Host::new();
    let mut rng = Rng::derive(seed, "warm-cells");
    let wire = Arc::new(Wire {
        sizes: Sizes {
            stored: rng.range(STORED_BYTES.start, STORED_BYTES.end),
            source: rng.range(SOURCE_BYTES.start, SOURCE_BYTES.end),
            text: rng.range(TEXT_BYTES.start, TEXT_BYTES.end),
        },
        compact_turns: shape.compact,
        turn: AtomicU64::new(0),
        round: AtomicU64::new(0),
    });
    written(&host, &mut rng, shape, &wire).await?;
    let before = host.meter.cost();
    let log = opened(&host, shape).await?;
    let open = host
        .meter
        .cost()
        .since(before, log.read(Fold::resident_bytes).await);
    let before = host.meter.cost();
    let store = session_store(&log)?;
    let runtime = runtime(&log, &wire, store.clone()).await?;
    let record = SessionRecord::root(
        memory::SESSION,
        ModelSelection::new(HarnessFamily::Claude, memory::CLAUDE_MODEL),
        None,
    );
    let (inbox, mut pump) = TurnInbox::open(
        (*runtime).clone(),
        &store,
        record,
        Arc::clone(&log),
        Arc::new(Quiet),
        Duration::ZERO,
    )
    .await
    .map_err(|error| format!("the inbox does not open: {error}"))?;
    let restore = host
        .meter
        .cost()
        .since(before, log.read(Fold::resident_bytes).await);
    let request = queued(&log, &mut rng, shape.turns).await?;
    wire.begin(shape.turns);
    let before = host.meter.cost();
    let live = memory::Heap::reset_peak();
    let pages = nanocode_durability::sim::hydrated_receipt_pages();
    let driven = crate::inboxstress::pumped(&mut pump, inbox.drive(Some(&request)))
        .await
        .map_err(|error| format!("the first turn after the reopen: {error}"))?;
    let heap = memory::Heap::count().peak.saturating_sub(live) as u64;
    let receipts = nanocode_durability::sim::hydrated_receipt_pages() - pages;
    let first = host
        .meter
        .cost()
        .since(before, log.read(Fold::resident_bytes).await);
    if !matches!(driven, Driven::Finished(_)) || wire.round.load(Ordering::Acquire) < 2 {
        return Err(format!("the first turn after the reopen ran as {driven:?}"));
    }
    drop(inbox);
    drop(pump);
    drop(runtime.shutdown().await);
    let reopen = Reopen {
        open,
        restore,
        read_all: restore.resident,
        first,
        heap,
        receipts,
    };
    Ok((reopen, row_bytes_max(&host).await?))
}
