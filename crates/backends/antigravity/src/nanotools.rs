use nanocode_agent_core::events::{AgentEventKind, AgentEventPublisher};
use nanocode_backend_antigravity_client::Json;
use nanocode_backend_antigravity_tools::{Engine, NAMES, Outcome, READ_FILE_CLAUDE, with_header};
use nanocode_http::layer::origin::Origin;
use nanocode_tool_contracts::Tool;
use nanocode_tool_host::contract::{ToolOutputBody, ToolOutputContent};
use nanocode_tool_host::embedded::{
    CodeModeObserver, CodeModeUpdate, HostFuture, OwnedToolContext,
};
use nanocode_tool_host::runtime::ToolRuntime;
use nanocode_tool_host::{ToolContext, ToolDefinition, ToolInput, ToolOutput, ToolResult};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

pub struct NanoTools {
    runtime: ToolRuntime,
    routes: BTreeMap<String, Route>,
    builtins: Vec<&'static str>,
    pub declarations: Vec<String>,
}

#[derive(Clone)]
enum Route {
    Function(String),
    Exec,
    Wait,
}

struct Observer<'a> {
    events: &'a AgentEventPublisher,
    parent_call_id: &'a str,
    model_call_index: u64,
}

impl<'a> Observer<'a> {
    fn parent<'b>(&self, call_id: &'b str) -> &'b str
    where
        'a: 'b,
    {
        call_id
            .rsplit_once("/code-")
            .map_or(self.parent_call_id, |(parent, _)| parent)
    }
}

impl CodeModeObserver for Observer<'_> {
    fn update(&mut self, update: CodeModeUpdate<'_>) {
        match update {
            CodeModeUpdate::NestedCallStarted {
                call_id,
                name,
                input,
            } => {
                let parent = self.parent(call_id);
                crate::driver::emit(
                    self.events,
                    AgentEventKind::ToolCall,
                    json!({
                        "call_id": call_id,
                        "parent_call_id": parent,
                        "tool": name,
                        "arguments": input,
                        "model_call_index": self.model_call_index,
                    }),
                );
            }
            CodeModeUpdate::NestedCallCompleted(call) => {
                let mut payload = json!({
                    "call_id": call.call_id,
                    "tool": call.name,
                    "status": if call.success { "completed" } else { "failed" },
                    "duration_ns": call.duration_ns,
                    "started_after_ns": call.started_after_ns,
                    "result": call.output,
                });
                if !crate::sim::mutated(crate::sim::Mutation::NestedResultUnparented) {
                    payload["parent_call_id"] = json!(self.parent(&call.call_id));
                }
                if !call.structured_result.is_null() {
                    payload["structured_result"] = call.structured_result.clone();
                }
                crate::driver::emit(self.events, AgentEventKind::ToolResult, payload);
            }
            CodeModeUpdate::Notification(notification) => {
                crate::driver::emit(
                    self.events,
                    AgentEventKind::ToolNotification,
                    json!({
                        "call_id": notification.call_id,
                        "text": notification.text,
                    }),
                );
            }
        }
    }
}

#[derive(Clone, Default)]
pub struct Steps(Arc<AtomicU64>);

impl Steps {
    pub fn next_after(&self, floor: u64) -> u64 {
        let (Ok(previous) | Err(previous)) =
            self.0
                .try_update(Ordering::AcqRel, Ordering::Acquire, |current| {
                    Some(current.max(floor) + 1)
                });
        previous.max(floor) + 1
    }

    pub fn raise(&self, step: u64) {
        self.0.fetch_max(step, Ordering::AcqRel);
    }

    pub fn current(&self) -> u64 {
        self.0.load(Ordering::Acquire)
    }
}

pub struct EngineTool {
    name: &'static str,
    definition: ToolDefinition,
    engine: Engine,
    steps: Steps,
}

impl Tool for EngineTool {
    fn definition(&self) -> ToolDefinition {
        self.definition.clone()
    }

    fn execute<'life0, 'life1, 'async_trait>(
        &'life0 self,
        input: ToolInput,
        context: ToolContext<'life1>,
    ) -> HostFuture<'async_trait, ToolResult>
    where
        'life0: 'async_trait,
        'life1: 'async_trait,
        Self: 'async_trait,
    {
        Box::pin(async move {
            let args: Value = input.decode_json()?;
            let step = self.steps.next_after(0);
            let origin = Origin {
                context: context
                    .host_context()
                    .map(Arc::from)
                    .or_else(nanocode_http::layer::origin::current),
                session: Some(Arc::from(context.session_id())),
            };
            let created = nanocode_platform::system_time();
            let output = origin
                .scope(async {
                    match self.engine.call(self.name, &args, step).await {
                        Outcome::Output(body) => {
                            let full =
                                with_header(created, nanocode_platform::system_time(), &body);
                            ToolOutput::text(
                                self.engine.finish_output(self.name, step, &full).await,
                            )
                        }
                        Outcome::Background(text) => {
                            let _ = self.engine.finish_output("read_file", step, &text).await;
                            ToolOutput::text(text)
                        }
                        Outcome::Error(error) => ToolOutput::error(error),
                    }
                })
                .await;
            Ok(output)
        })
    }
}

pub fn builtin_tools(
    names: impl IntoIterator<Item = &'static str>,
    engine: &Engine,
    steps: &Steps,
    claude_read_file: bool,
) -> Result<Vec<EngineTool>, String> {
    names
        .into_iter()
        .map(|name| {
            let raw = builtin_declaration(name, claude_read_file)
                .ok_or_else(|| format!("no pinned declaration for the built-in tool {name:?}"))?;
            let parsed: Value = serde_json::from_str(raw).map_err(|error| {
                format!("the pinned declaration of {name:?} is unreadable: {error}")
            })?;
            let description = parsed["description"].as_str().unwrap_or_default();
            let parameters = normalize_schema(parsed["parameters"].clone());
            Ok(EngineTool {
                name,
                definition: ToolDefinition::function(name, description, parameters),
                engine: engine.clone(),
                steps: steps.clone(),
            })
        })
        .collect()
}

fn builtin_declaration(name: &str, claude_read_file: bool) -> Option<&'static str> {
    if name == "read_file" && claude_read_file {
        Some(READ_FILE_CLAUDE.trim_end())
    } else {
        nanocode_backend_antigravity_tools::declaration(name)
    }
}

fn normalize_schema(value: Value) -> Value {
    let Value::Object(mut map) = value else {
        return value;
    };
    if let Some(Value::String(kind)) = map.get_mut("type") {
        *kind = kind.to_ascii_lowercase();
    }
    for keyword in ["minLength", "maxLength", "minItems", "maxItems"] {
        if let Some(Value::String(text)) = map.get(keyword)
            && let Ok(number) = text.parse::<u64>()
        {
            map.insert(keyword.to_owned(), json!(number));
        }
    }
    if let Some(Value::Object(properties)) = map.get_mut("properties") {
        for property in properties.values_mut() {
            let taken = std::mem::replace(property, Value::Null);
            *property = normalize_schema(taken);
        }
    }
    if let Some(items) = map.get_mut("items") {
        let taken = std::mem::replace(items, Value::Null);
        *items = normalize_schema(taken);
    }
    Value::Object(map)
}

fn declaration(name: &str, description: &str, schema: Value) -> String {
    Json::object([
        ("name", Json::str(name)),
        ("description", Json::str(description)),
        ("parametersJsonSchema", Json::sorted(&schema)),
    ])
    .encode()
}

fn exec_schema() -> Value {
    json!({
        "type": "object",
        "properties": {
            "code": {"type": "string", "description": "JavaScript source to evaluate."},
            "yield_time_ms": {"type": "number", "description": "How long to wait before a script that is still running yields."},
            "max_output_tokens": {"type": "number", "description": "Token budget for this call's direct results."}
        },
        "required": ["code"]
    })
}

impl NanoTools {
    pub fn new(
        runtime: ToolRuntime,
        session: &str,
        direct_builtins: impl IntoIterator<Item = &'static str>,
        claude_read_file: bool,
    ) -> Self {
        let mut routes = BTreeMap::new();
        let mut builtins = Vec::new();
        let mut declarations = Vec::new();
        for name in direct_builtins {
            if let Some(schema) = builtin_declaration(name, claude_read_file) {
                builtins.push(name);
                declarations.push(schema.to_owned());
            }
        }
        let mut add = |name: String, description: &str, schema: Value, route: Route| {
            if NAMES.contains(&name.as_str()) || routes.contains_key(&name) {
                return;
            }
            declarations.push(declaration(&name, description, schema));
            routes.insert(name, route);
        };
        for definition in flatten(runtime.model_specs(session)) {
            match definition {
                ToolDefinition::Function {
                    name,
                    description,
                    parameters,
                    ..
                } => {
                    let schema =
                        serde_json::to_value(&parameters).unwrap_or(json!({"type": "object"}));
                    let route = match &*name {
                        "wait" => Route::Wait,
                        _ => Route::Function(name.to_string()),
                    };
                    add(name.to_string(), &description, schema, route);
                }
                ToolDefinition::Custom {
                    name, description, ..
                } => {
                    add(name.to_string(), &description, exec_schema(), Route::Exec);
                }
                _ => {}
            }
        }
        Self {
            runtime,
            routes,
            builtins,
            declarations,
        }
    }

    pub fn handles_builtin(&self, name: &str) -> bool {
        self.builtins.contains(&name)
    }

    pub fn handles(&self, name: &str) -> bool {
        self.routes.contains_key(name)
    }

    pub fn is_code_mode(&self, name: &str) -> bool {
        matches!(self.routes.get(name), Some(Route::Exec | Route::Wait))
    }

    pub async fn call(
        &self,
        name: &str,
        args: &Value,
        context: ToolContext<'_>,
        events: &AgentEventPublisher,
        model_call_index: u64,
    ) -> std::result::Result<String, String> {
        let route = self
            .routes
            .get(name)
            .cloned()
            .ok_or_else(|| format!("unknown tool {name:?}"))?;
        let mut observer = Observer {
            events,
            parent_call_id: context.call_id(),
            model_call_index,
        };
        match route {
            Route::Exec => {
                let source = args.get("code").and_then(Value::as_str).unwrap_or_default();
                let code = nanocode_tool_host::code_mode::source_with_options(
                    source,
                    args.get("yield_time_ms"),
                    args.get("max_output_tokens"),
                )?;
                let execution = self
                    .runtime
                    .execute_code_owned_with_updates(
                        &code,
                        OwnedToolContext::from_context(context),
                        &mut observer,
                    )
                    .await
                    .map_err(|error| error.to_string())?;
                let mut text = body_text(&execution.output);
                for notification in execution.notifications {
                    text.push_str("\n\n");
                    text.push_str(&notification.text);
                }
                match execution.success {
                    true => Ok(text),
                    false => Err(text),
                }
            }
            Route::Wait => {
                let execution = self
                    .runtime
                    .wait_for_code_with_updates(&args.to_string(), context, &mut observer)
                    .await
                    .map_err(|error| error.to_string())?;
                let text = body_text(&execution.output);
                match execution.success {
                    true => Ok(text),
                    false => Err(text),
                }
            }
            Route::Function(target) => {
                let raw =
                    serde_json::value::to_raw_value(args).map_err(|error| error.to_string())?;
                let output = self
                    .runtime
                    .execute_tool(&target, ToolInput::Function(raw), context)
                    .await
                    .map_err(|error| error.to_string())?;
                let text = body_text(&output.output);
                match output.success {
                    true => Ok(text),
                    false => Err(text),
                }
            }
        }
    }
}

impl NanoTools {
    pub fn begin_turn(&self) {
        self.runtime.control().begin_turn();
    }

    pub async fn cancel_turn(&self) {
        self.runtime.control().cancel_turn().await;
    }

    pub async fn shutdown(&self) {
        self.runtime.control().cancel().await;
    }

    pub async fn abandon(
        &self,
        call_id: &str,
    ) -> std::result::Result<Option<nanocode_tool_host::ToolOutput>, String> {
        self.runtime.abandon(call_id).await
    }

    pub async fn recover(
        &self,
        name: &str,
        context: ToolContext<'_>,
    ) -> Option<std::result::Result<String, String>> {
        match self.routes.get(name)? {
            Route::Exec | Route::Wait => {
                let execution = self.runtime.recover_code(context).await.ok()??;
                let text = body_text(&execution.output);
                Some(match execution.success {
                    true => Ok(text),
                    false => Err(text),
                })
            }
            Route::Function(target) => {
                let output = self.runtime.recover_tool(target, context).await?;
                let text = body_text(&output.output);
                Some(match output.success {
                    true => Ok(text),
                    false => Err(text),
                })
            }
        }
    }
}

fn flatten(definitions: Vec<ToolDefinition>) -> Vec<ToolDefinition> {
    let mut flat = Vec::new();
    for definition in definitions {
        match definition {
            ToolDefinition::Namespace {
                name: namespace,
                tools,
                ..
            } => {
                for mut tool in tools {
                    match &mut tool {
                        ToolDefinition::Function { name, .. }
                        | ToolDefinition::Custom { name, .. } => {
                            *name = format!("{namespace}__{name}").into();
                        }
                        _ => continue,
                    }
                    flat.push(tool);
                }
            }
            definition => flat.push(definition),
        }
    }
    flat
}

pub(crate) fn body_text(body: &ToolOutputBody) -> String {
    match body {
        ToolOutputBody::Text(text) => text.clone(),
        ToolOutputBody::Content(items) => items
            .iter()
            .filter_map(|item| match item {
                ToolOutputContent::InputText { text } => Some(text.clone()),
                _ => None,
            })
            .collect::<Vec<_>>()
            .join("\n"),
    }
}
