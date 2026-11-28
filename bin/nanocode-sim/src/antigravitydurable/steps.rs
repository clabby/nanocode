use super::*;

const GATE: &str = "gate";
const LOOPED: usize = 6;
const GATED: usize = 2;
const CRON: &str = "0 0 1 1 *";
const SCHEDULE: &str =
    "await tools.schedule({Prompt: 'steps', CronExpression: '0 0 1 1 *', IsDaemon: true});";

#[derive(Default)]
struct StepsWire {
    calls: AtomicU64,
    released: Signal,
    logs: Atom<Vec<String>>,
}

impl StepsWire {
    fn logged(&self) -> usize {
        self.logs.read(Vec::len)
    }
}

struct StepsSender(Arc<StepsWire>);

fn exec(code: String) -> Vec<Value> {
    vec![json!({"functionCall": {"name": "exec", "args": {"code": code}}})]
}

impl nanocode_http::layer::Sender for StepsSender {
    fn send(
        &self,
        _request: nanocode_http::layer::Request,
    ) -> nanocode_http::layer::BoxFuture<
        '_,
        Result<nanocode_http::layer::Response, nanocode_http::layer::Error>,
    > {
        Box::pin(async move {
            let wire = &self.0;
            let parts = match wire.calls.fetch_add(1, Ordering::AcqRel) {
                0 => vec![json!({"functionCall": {"name": "exec", "args": {
                    "code": format!("await tools.{GATE}({{}}); {}", SCHEDULE.repeat(GATED)),
                    "yield_time_ms": 1
                }}})],
                1 => {
                    wire.released.fire();
                    while wire.logged() < GATED {
                        nanocode_platform::sleep(POLL).await;
                    }
                    vec![json!({"functionCall": {"name": "schedule", "args": {
                        "Prompt": "steps", "CronExpression": CRON, "IsDaemon": true
                    }}})]
                }
                2 => exec(format!(
                    "for (let i = 0; i < {LOOPED}; i++) {{ {SCHEDULE} }} text('looped');"
                )),
                4 => exec(SCHEDULE.to_owned()),
                _ => vec![json!({"text": DONE})],
            };
            Ok(model_response(parts, true))
        })
    }
}

struct Gate(Arc<StepsWire>);

impl nanocode::FunctionHandler for Gate {
    fn call<'a>(
        &'a self,
        _name: &'a str,
        _input: Value,
        _context: nanocode::tools::ToolContext<'a>,
    ) -> nanocode::HostFuture<'a, Result<Value, String>> {
        Box::pin(async move {
            self.0.released.wait().await;
            Ok(Value::Null)
        })
    }
}

struct Logs(Arc<StepsWire>);

impl nanocode::process::FileHost for Logs {
    fn read<'a>(
        &'a self,
        _path: &'a std::path::Path,
    ) -> nanocode::process::ProcessFuture<'a, Result<Option<String>, String>> {
        Box::pin(async { Ok(None) })
    }

    fn write<'a>(
        &'a self,
        path: &'a std::path::Path,
        _contents: &'a str,
    ) -> nanocode::process::ProcessFuture<'a, Result<(), String>> {
        Box::pin(async move {
            let path = path.to_string_lossy().into_owned();
            if path.ends_with(".log") {
                self.0.logs.update(|logs| logs.push(path.clone()));
            }
            Ok(())
        })
    }

    fn remove<'a>(
        &'a self,
        _path: &'a std::path::Path,
    ) -> nanocode::process::ProcessFuture<'a, Result<(), String>> {
        Box::pin(async { Ok(()) })
    }
}

fn steps_runtime(wire: &Arc<StepsWire>, store: SessionStore) -> Result<Nanocode, String> {
    let tools = Tools::builder()
        .without_defaults()
        .tool(nanocode::FunctionTool::new(
            GATE,
            "Wait for the simulated model to release the cell",
            json!({"type": "object", "properties": {}}),
            Arc::new(Gate(Arc::clone(wire))),
        ))
        .exposure(nanocode_tool_provider::ToolExposure::DirectAndCodeMode)
        .build()
        .map_err(|error| error.to_string())?;
    Nanocode::builder()
        .tools(tools)
        .runner_management(false)
        .thinking(Thinking::Low)
        .workspace(std::env::temp_dir())
        .durability(store)
        .google(
            harness(Arc::new(StepsSender(Arc::clone(wire))), false)
                .files(Arc::new(Logs(Arc::clone(wire)))),
        )
        .for_backend::<Gemini>()
        .model(MODEL)
        .build()
        .map_err(|error| format!("runtime build: {error}"))
}

async fn turn(wire: &Arc<StepsWire>, media: &Media, fresh: bool) -> Result<(), String> {
    let (store, _) = media.open(Store::Kv).await?;
    let runtime = steps_runtime(wire, store)?;
    let (agent, events) = match fresh {
        true => runtime.spawn().session_id(SESSION).build().await,
        false => runtime.open_session(SESSION).await,
    }
    .map_err(|error| format!("open: {error}"))?;
    drop(events);
    let done = agent
        .prompt(PromptRequest::new(PROMPT))
        .await
        .map_err(|error| format!("admit: {error}"))?
        .result()
        .await
        .map_err(|error| format!("turn: {error}"))?;
    if done.final_message != DONE {
        return Err(format!("the turn ended with {:?}", done.final_message));
    }
    Ok(())
}

pub(super) fn simulate(seed: u64) -> (u64, Vec<String>) {
    let clock = Clock::new();
    crate::host::enter(seed, &clock);
    let media = media(seed, &clock);
    let wire = Arc::new(StepsWire::default());
    let mut wrong = Vec::new();
    for (label, fresh) in [("first", true), ("restored", false)] {
        match epoch(
            seed,
            &clock,
            &format!("antigravity steps {label}"),
            turn(&wire, &media, fresh),
        ) {
            (Ended::Finished, Some(Ok(()))) => {}
            (Ended::Finished, Some(Err(error))) => wrong.push(format!("{label} turn: {error}")),
            (ended, _) => wrong.push(format!("the {label} turn ended {ended:?} without a result")),
        }
    }
    let logs = wire.logs.get();
    let mut unique = logs.as_ref().clone();
    unique.sort_unstable();
    unique.dedup();
    let expected = LOOPED + GATED + 2;
    if logs.len() != expected {
        wrong.push(format!(
            "the schedule calls wrote {} task logs, not {expected}",
            logs.len()
        ));
    }
    if unique.len() != logs.len() {
        wrong.push(format!(
            "antigravity_task_step_reused: two schedule calls shared a step and its task log: {logs:?}"
        ));
    }
    (wire.calls.load(Ordering::Acquire), wrong)
}
