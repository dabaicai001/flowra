use flowra_plugin_sdk::{
    API_VERSION, EXPORT_ALLOC, EXPORT_ENTRY, EXPORT_MEMORY, HOST_CLOCK_MS, HOST_MODULE,
    MAX_REQUEST_BYTES, MAX_RESPONSE_BYTES, PERMISSION_CLOCK, PluginError, Request, Response,
};
use serde_json::{Map, Value};
use std::time::{Instant, SystemTime, UNIX_EPOCH};
use wasmi::core::{TrapCode, ValType};
use wasmi::{
    Caller, Config, Engine, ExternType, Linker, Module, Store, StoreLimits, StoreLimitsBuilder,
};

pub(crate) const FUEL_PER_CALL: u64 = 60_000_000;
pub(crate) const MAX_MEMORY_BYTES: usize = 16 * 1024 * 1024;
const MAX_TABLE_ELEMENTS: u32 = 16_384;

/// Timing observed while loading one plugin artifact for a task. Module load
/// (compile + static validation) is separate from instantiating it in a
/// bounded store. Both are surfaced by the T12 runtime registry.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct ModuleTiming {
    pub(crate) load_us: u64,
    pub(crate) wasm_bytes: usize,
}

/// A validated, compiled WASM module. It is immutable and has no instance
/// state. The T12 runtime registry keeps it only while at least one task
/// references the owning artifact; every invocation still gets a fresh store
/// (memory, table and fuel) so jobs can never share guest state.
pub(crate) struct CompiledModule {
    engine: Engine,
    module: Module,
    permissions: Vec<String>,
    timing: ModuleTiming,
}

impl CompiledModule {
    pub(crate) fn compile(wasm: &[u8], permissions: &[String]) -> Result<Self, PluginError> {
        let started = Instant::now();
        let engine = engine();
        let module =
            Module::new(&engine, wasm).map_err(|_| PluginError::new("invalid_artifact"))?;
        check_module(&module, permissions)?;
        Ok(Self {
            engine,
            module,
            permissions: permissions.to_vec(),
            timing: ModuleTiming {
                load_us: elapsed_us(started),
                wasm_bytes: wasm.len(),
            },
        })
    }

    pub(crate) fn timing(&self) -> ModuleTiming {
        self.timing
    }
}

fn elapsed_us(started: Instant) -> u64 {
    started.elapsed().as_micros().min(u64::MAX as u128) as u64
}

#[derive(Default)]
struct HostState {
    limits: StoreLimits,
    now_ms: i64,
}

fn engine() -> Engine {
    let mut config = Config::default();
    config.consume_fuel(true);
    Engine::new(&config)
}

fn func_type_is(ty: &ExternType, params: &[ValType], results: &[ValType]) -> bool {
    ty.func()
        .is_some_and(|func| func.params() == params && func.results() == results)
}

/// Statically validate a WebAssembly artifact before it enters the catalog.
///
/// The only import that can ever be granted by SDK v1 is `flowra_host.clock_ms`
/// with the `clock` permission. Everything else, including WASI, is denied at
/// install time and never registered by the host linker.
pub(crate) fn validate_artifact(wasm: &[u8], permissions: &[String]) -> Result<(), PluginError> {
    let engine = engine();
    let module = Module::new(&engine, wasm).map_err(|_| PluginError::new("invalid_artifact"))?;
    check_module(&module, permissions)
}

fn check_module(module: &Module, permissions: &[String]) -> Result<(), PluginError> {
    for import in module.imports() {
        let clock = import.module() == HOST_MODULE
            && import.name() == HOST_CLOCK_MS
            && func_type_is(import.ty(), &[], &[ValType::I64])
            && permissions
                .iter()
                .any(|permission| permission == PERMISSION_CLOCK);
        if !clock {
            return Err(PluginError::new("import_denied"));
        }
    }
    for (name, params, results) in [
        (EXPORT_MEMORY, Vec::<ValType>::new(), Vec::<ValType>::new()),
        (EXPORT_ALLOC, vec![ValType::I32], vec![ValType::I32]),
        (
            EXPORT_ENTRY,
            vec![ValType::I32, ValType::I32],
            vec![ValType::I64],
        ),
    ] {
        let Some(export) = module.get_export(name) else {
            return Err(PluginError::at(
                "missing_export",
                format!("/artifact/{name}"),
            ));
        };
        let matches = if name == EXPORT_MEMORY {
            export.memory().is_some()
        } else {
            func_type_is(&export, &params, &results)
        };
        if !matches {
            return Err(PluginError::at(
                "invalid_export",
                format!("/artifact/{name}"),
            ));
        }
    }
    Ok(())
}

fn trap_code(error: &wasmi::Error) -> Option<TrapCode> {
    error.as_trap_code()
}

fn map_error(error: wasmi::Error) -> PluginError {
    match trap_code(&error) {
        Some(TrapCode::OutOfFuel) => PluginError::new("fuel_exhausted"),
        _ => PluginError::new("plugin_trap"),
    }
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_millis().min(i64::MAX as u128) as i64)
        .unwrap_or(0)
}

/// Invoke a statically validated plugin artifact in a fresh store. The store
/// is dropped after every call, releasing all guest memory and table state.
#[cfg(test)]
pub(crate) fn invoke(
    wasm: &[u8],
    permissions: &[String],
    request: &Request,
) -> Result<Value, PluginError> {
    let compiled = CompiledModule::compile(wasm, permissions)?;
    invoke_compiled(&compiled, request, &mut |_| {})
}

/// Invoke a compiled module in a fresh store. `on_ready` runs after the guest
/// instance started but before any request bytes are written, which lets the
/// runtime registry record the real instance lifetime.
pub(crate) fn invoke_compiled(
    compiled: &CompiledModule,
    request: &Request,
    on_ready: &mut dyn FnMut(u64),
) -> Result<Value, PluginError> {
    let payload = serde_json::to_vec(request).map_err(|_| PluginError::new("invalid_request"))?;
    if payload.len() > MAX_REQUEST_BYTES {
        return Err(PluginError::new("request_too_large"));
    }
    let started = Instant::now();
    let mut store = Store::new(
        &compiled.engine,
        HostState {
            limits: StoreLimitsBuilder::new()
                .memory_size(MAX_MEMORY_BYTES)
                .instances(1)
                .memories(1)
                .tables(1)
                .table_elements(MAX_TABLE_ELEMENTS)
                .build(),
            now_ms: now_ms(),
        },
    );
    store.limiter(|state| &mut state.limits);
    store
        .set_fuel(FUEL_PER_CALL)
        .map_err(|_| PluginError::new("runtime_unavailable"))?;
    let mut linker = <Linker<HostState>>::new(&compiled.engine);
    if compiled
        .permissions
        .iter()
        .any(|permission| permission == PERMISSION_CLOCK)
    {
        linker
            .func_wrap(
                HOST_MODULE,
                HOST_CLOCK_MS,
                |caller: Caller<'_, HostState>| -> i64 { caller.data().now_ms },
            )
            .map_err(|_| PluginError::new("runtime_unavailable"))?;
    }
    let instance = linker
        .instantiate(&mut store, &compiled.module)
        .map_err(map_error)?
        .start(&mut store)
        .map_err(map_error)?;
    on_ready(elapsed_us(started));
    let memory = instance
        .get_memory(&store, EXPORT_MEMORY)
        .ok_or_else(|| PluginError::new("invalid_artifact"))?;
    let alloc = instance
        .get_typed_func::<i32, i32>(&store, EXPORT_ALLOC)
        .map_err(|_| PluginError::new("invalid_artifact"))?;
    let entry = instance
        .get_typed_func::<(i32, i32), i64>(&store, EXPORT_ENTRY)
        .map_err(|_| PluginError::new("invalid_artifact"))?;

    let pointer = alloc
        .call(&mut store, payload.len() as i32)
        .map_err(map_error)?;
    let pointer = u32::try_from(pointer).map_err(|_| PluginError::new("invalid_response"))?;
    memory
        .write(&mut store, pointer as usize, &payload)
        .map_err(|_| PluginError::new("invalid_response"))?;
    let packed = entry
        .call(&mut store, (pointer as i32, payload.len() as i32))
        .map_err(map_error)?;
    let pointer = ((packed as u64) >> 32) as u32;
    let length = (packed as u64 & 0xffff_ffff) as u32;
    if length as usize > MAX_RESPONSE_BYTES {
        return Err(PluginError::new("response_too_large"));
    }
    if length == 0 {
        return Err(PluginError::new("invalid_response"));
    }
    let end = (pointer as usize)
        .checked_add(length as usize)
        .ok_or_else(|| PluginError::new("invalid_response"))?;
    if end > memory.data_size(&store) {
        return Err(PluginError::new("invalid_response"));
    }
    let mut bytes = vec![0; length as usize];
    memory
        .read(&store, pointer as usize, &mut bytes)
        .map_err(|_| PluginError::new("invalid_response"))?;
    decode_response(&bytes)
}

pub(super) fn decode_response(bytes: &[u8]) -> Result<Value, PluginError> {
    let response: Response =
        serde_json::from_slice(bytes).map_err(|_| PluginError::new("invalid_response"))?;
    if response.api_version != API_VERSION {
        return Err(PluginError::new("invalid_response"));
    }
    match (response.ok, response.result, response.error) {
        (true, Some(result), None) => Ok(result),
        (false, None, Some(error)) => Err(guest_error(error)),
        _ => Err(PluginError::new("invalid_response")),
    }
}

fn bounded_text(text: &str, max_chars: usize) -> String {
    text.chars()
        .map(|c| if c.is_control() { ' ' } else { c })
        .take(max_chars)
        .collect()
}

fn guest_error(error: PluginError) -> PluginError {
    let code: String = error
        .code
        .chars()
        .filter(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || *c == '_')
        .take(40)
        .collect();
    let code = if code.is_empty() {
        "unknown".to_owned()
    } else {
        code
    };
    let message = match error.message {
        Some(message) => format!("{code}: {}", bounded_text(&message, 240)),
        None => code,
    };
    let path = error.path.map(|path| bounded_text(&path, 240));
    PluginError::detail("plugin_error", path, message)
}

pub(crate) fn validate_operation(
    kind: super::PluginKind,
    operation: &str,
) -> Result<(), PluginError> {
    let valid = match kind {
        super::PluginKind::Transform => operation == "transform",
        super::PluginKind::Source => matches!(operation, "discover" | "read"),
        super::PluginKind::Sink => matches!(operation, "apply" | "inspect" | "test" | "rebase"),
    };
    if valid {
        Ok(())
    } else {
        Err(PluginError::at("unsupported_operation", "/operation"))
    }
}

fn valid_batch_input(input: &Value, operation: &str) -> bool {
    input.as_object().is_some_and(|object| {
        (object.len() == 1
            || (operation == "apply" && object.len() == 2 && input["requireEmpty"] == true))
            && object
                .get("batch")
                .and_then(Value::as_str)
                .is_some_and(|batch| {
                    batch.len() == 32
                        && batch
                            .bytes()
                            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
                })
    })
}

fn valid_range_plan(input: &Value) -> bool {
    let Some(obj) = input.as_object() else {
        return false;
    };
    if input["version"] != 1 {
        return false;
    }
    if input["stage"] == "plan" {
        return obj.len() == 3
            && input["count"]
                .as_u64()
                .is_some_and(|n| (1..=16).contains(&n));
    }
    let count = input["plan"]["count"].as_u64().unwrap_or(0);
    if obj.len() != 4
        || !(1..=16).contains(&count)
        || input["plan"]["version"] != 1
        || input["plan"].to_string().len() > 8192
    {
        return false;
    }
    match input["stage"].as_str() {
        Some("read") => input["index"].as_u64().is_some_and(|i| i < count),
        Some("merge") => input["parts"].as_array().is_some_and(|parts| {
            parts.len() == count as usize
                && parts.iter().all(|p| {
                    p.as_str()
                        .is_some_and(|s| s.len() == 64 && s.bytes().all(|b| b.is_ascii_hexdigit()))
                })
        }),
        _ => false,
    }
}

fn valid_test_input(input: &Value) -> bool {
    input.as_object().is_some_and(|object| {
        object.is_empty()
            || (object.len() == 1
                && object
                    .get("table")
                    .and_then(Value::as_str)
                    .is_some_and(|table| {
                        (1..=64).contains(&table.len())
                            && table.bytes().all(|byte| {
                                byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'$')
                            })
                    }))
    })
}

/// Validate a run request against the installed form and the role contract.
/// Returns the operation (after the role default) and config with defaults.
pub(crate) fn validate_request(
    kind: super::PluginKind,
    trusted_source: bool,
    form: &super::PluginForm,
    operation: Option<&str>,
    config: &Value,
    input: &Value,
) -> Result<(String, Value), PluginError> {
    let operation = match (operation, kind) {
        (Some(operation), _) => operation.to_owned(),
        (None, super::PluginKind::Transform) => "transform".to_owned(),
        (None, super::PluginKind::Source) => {
            return Err(PluginError::at("required_field", "/operation"));
        }
        (None, super::PluginKind::Sink) => {
            return Err(PluginError::at("required_field", "/operation"));
        }
    };
    if kind == super::PluginKind::Sink {
        validate_operation(kind, &operation)?;
        if operation == "test" {
            if !valid_test_input(input) {
                return Err(PluginError::at("invalid_input", "/input"));
            }
        } else if !valid_batch_input(input, &operation) {
            return Err(PluginError::at("invalid_batch_handle", "/input/batch"));
        }
    } else if trusted_source && operation == "snapshot" {
        if !input.as_object().is_some_and(|obj| {
            (obj.len() == 1 || (obj.len() == 2 && valid_range_plan(&input["rangePlan"])))
                && obj
                    .get("snapshotId")
                    .and_then(Value::as_str)
                    .is_some_and(crate::config::valid_id)
        }) {
            return Err(PluginError::at("invalid_snapshot_id", "/input/snapshotId"));
        }
    } else {
        validate_operation(kind, &operation)?;
    }
    let config = form.validate(config)?;
    if kind == super::PluginKind::Sink {
        match config.get("schema_policy").and_then(Value::as_str) {
            Some("block" | "additive") => {}
            _ => {
                return Err(PluginError::at(
                    "invalid_schema_policy",
                    "/config/schema_policy",
                ));
            }
        }
    }
    match kind {
        super::PluginKind::Transform => {
            let object = input
                .as_object()
                .ok_or_else(|| PluginError::at("invalid_input", "/input"))?;
            if let Some(extra) = object.keys().find(|key| key.as_str() != "records") {
                return Err(PluginError::at(
                    "unknown_field",
                    format!("/input/{}", escape_pointer(extra)),
                ));
            }
            let records = object
                .get("records")
                .and_then(Value::as_array)
                .ok_or_else(|| PluginError::at("invalid_input", "/input/records"))?;
            if records.len() > 1024 {
                return Err(PluginError::at("too_many_records", "/input/records"));
            }
            for (index, record) in records.iter().enumerate() {
                let Some(record) = record.as_object() else {
                    return Err(PluginError::at(
                        "invalid_record",
                        format!("/input/records/{index}"),
                    ));
                };
                for field in form
                    .fields
                    .iter()
                    .filter(|field| field.component == super::manifest::Component::ColumnSelect)
                {
                    let Some(column) = config.get(&field.key).and_then(Value::as_str) else {
                        continue;
                    };
                    let path = format!("/input/records/{index}/{}", escape_pointer(column));
                    match record.get(column) {
                        None => return Err(PluginError::at("unknown_column", path)),
                        Some(Value::String(_)) => {}
                        Some(_) => return Err(PluginError::at("invalid_column", path)),
                    }
                }
            }
        }
        super::PluginKind::Source => {
            if !input.is_null() && !input.is_object() {
                return Err(PluginError::at("invalid_input", "/input"));
            }
        }
        super::PluginKind::Sink => {}
    }
    Ok((operation, config))
}

fn escape_pointer(key: &str) -> String {
    key.replace('~', "~0").replace('/', "~1")
}

fn invalid_result(path: &str, code: &str) -> PluginError {
    PluginError::at(code, path)
}

fn object_records(result: &Value, path: &str) -> Result<Vec<Map<String, Value>>, PluginError> {
    let object = result
        .as_object()
        .ok_or_else(|| invalid_result(path, "invalid_response"))?;
    let records = object
        .get("records")
        .and_then(Value::as_array)
        .ok_or_else(|| invalid_result(&format!("{path}/records"), "invalid_response"))?;
    if records.len() > 1024 {
        return Err(invalid_result(
            &format!("{path}/records"),
            "invalid_response",
        ));
    }
    let mut output = Vec::with_capacity(records.len());
    for (index, record) in records.iter().enumerate() {
        let record = record.as_object().ok_or_else(|| {
            invalid_result(&format!("{path}/records/{index}"), "invalid_response")
        })?;
        output.push(record.clone());
    }
    Ok(output)
}

/// Check the bounded result shape of each operation before exposing it to the
/// control plane. Extra result fields are preserved for forward compatibility.
pub(crate) fn validate_result(
    kind: super::PluginKind,
    operation: &str,
    result: &Value,
) -> Result<(), PluginError> {
    match (kind, operation) {
        (super::PluginKind::Transform, "transform") => {
            object_records(result, "/result")?;
        }
        (super::PluginKind::Source, "discover") => {
            let Some(schema) = result
                .as_object()
                .and_then(|object| object.get("schema"))
                .and_then(Value::as_array)
            else {
                return Err(invalid_result("/result/schema", "invalid_response"));
            };
            if !(1..=256).contains(&schema.len()) {
                return Err(invalid_result("/result/schema", "invalid_response"));
            }
            let mut names = std::collections::BTreeSet::new();
            for (index, column) in schema.iter().enumerate() {
                let Some(column) = column.as_object() else {
                    return Err(invalid_result(
                        &format!("/result/schema/{index}"),
                        "invalid_response",
                    ));
                };
                let Some(name) = column.get("name").and_then(Value::as_str) else {
                    return Err(invalid_result(
                        &format!("/result/schema/{index}/name"),
                        "invalid_response",
                    ));
                };
                if name.is_empty() || name.len() > 128 || !names.insert(name.to_owned()) {
                    return Err(invalid_result(
                        &format!("/result/schema/{index}/name"),
                        "invalid_response",
                    ));
                }
                let valid_type = column
                    .get("type")
                    .and_then(Value::as_str)
                    .is_some_and(|ty| {
                        matches!(
                            ty,
                            "string"
                                | "integer"
                                | "number"
                                | "boolean"
                                | "object"
                                | "array"
                                | "timestamp"
                        )
                    });
                if !valid_type {
                    return Err(invalid_result(
                        &format!("/result/schema/{index}/type"),
                        "invalid_response",
                    ));
                }
                if let Some(nullable) = column.get("nullable")
                    && !nullable.is_boolean()
                {
                    return Err(invalid_result(
                        &format!("/result/schema/{index}/nullable"),
                        "invalid_response",
                    ));
                }
            }
        }
        (super::PluginKind::Source, "snapshot") => {
            if !result.get("snapshot").is_some_and(Value::is_object) {
                return Err(invalid_result("/result/snapshot", "invalid_response"));
            }
        }
        (super::PluginKind::Source, "read") => {
            object_records(result, "/result")?;
            let Some(object) = result.as_object() else {
                return Err(invalid_result("/result", "invalid_response"));
            };
            let done = object
                .get("done")
                .and_then(Value::as_bool)
                .ok_or_else(|| invalid_result("/result/done", "invalid_response"))?;
            let next = object
                .get("next")
                .ok_or_else(|| invalid_result("/result/next", "invalid_response"))?;
            if !(next.is_null() || next.is_string() || next.is_number()) {
                return Err(invalid_result("/result/next", "invalid_response"));
            }
            if done && !next.is_null() {
                return Err(invalid_result("/result/next", "invalid_response"));
            }
        }
        (super::PluginKind::Sink, "apply" | "rebase") => {
            let sink = result
                .get("sink")
                .and_then(Value::as_object)
                .ok_or_else(|| invalid_result("/result/sink", "invalid_response"))?;
            for field in ["applied", "alreadyApplied"] {
                if !sink.get(field).is_some_and(Value::is_boolean) {
                    return Err(invalid_result(
                        &format!("/result/sink/{field}"),
                        "invalid_response",
                    ));
                }
            }
            if sink.get("handle").and_then(Value::as_str).is_none() {
                return Err(invalid_result("/result/sink/handle", "invalid_response"));
            }
            let level = sink
                .get("output")
                .and_then(|output| output.get("level"))
                .and_then(Value::as_str)
                .ok_or_else(|| invalid_result("/result/sink/output", "invalid_response"))?;
            if level.parse::<crate::output::OutputLevel>().is_err() {
                return Err(invalid_result(
                    "/result/sink/output/level",
                    "invalid_response",
                ));
            }
        }
        (super::PluginKind::Sink, "inspect") => {
            let sink = result
                .get("sink")
                .and_then(Value::as_object)
                .ok_or_else(|| invalid_result("/result/sink", "invalid_response"))?;
            if sink.get("schemaStatus").and_then(Value::as_str).is_none() {
                return Err(invalid_result(
                    "/result/sink/schemaStatus",
                    "invalid_response",
                ));
            }
            let level = sink
                .get("output")
                .and_then(|output| output.get("level"))
                .and_then(Value::as_str)
                .ok_or_else(|| invalid_result("/result/sink/output", "invalid_response"))?;
            if level.parse::<crate::output::OutputLevel>().is_err() {
                return Err(invalid_result(
                    "/result/sink/output/level",
                    "invalid_response",
                ));
            }
        }
        (super::PluginKind::Sink, "test") => {
            let sink = result
                .get("sink")
                .and_then(Value::as_object)
                .ok_or_else(|| invalid_result("/result/sink", "invalid_response"))?;
            if !sink.get("connected").is_some_and(Value::is_boolean) {
                return Err(invalid_result("/result/sink/connected", "invalid_response"));
            }
            if !sink.get("tableExists").is_some_and(Value::is_boolean) {
                return Err(invalid_result(
                    "/result/sink/tableExists",
                    "invalid_response",
                ));
            }
            if let Some(columns) = sink.get("columns") {
                let Some(columns) = columns.as_array() else {
                    return Err(invalid_result("/result/sink/columns", "invalid_response"));
                };
                if columns.len() > 256
                    || columns
                        .iter()
                        .any(|column| !column.get("name").is_some_and(Value::is_string))
                {
                    return Err(invalid_result("/result/sink/columns", "invalid_response"));
                }
            }
            let level = sink
                .get("output")
                .and_then(|output| output.get("level"))
                .and_then(Value::as_str)
                .ok_or_else(|| invalid_result("/result/sink/output", "invalid_response"))?;
            if level.parse::<crate::output::OutputLevel>().is_err() {
                return Err(invalid_result(
                    "/result/sink/output/level",
                    "invalid_response",
                ));
            }
        }
        _ => return Err(PluginError::at("unsupported_operation", "/operation")),
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn request() -> Request {
        Request {
            api_version: API_VERSION.into(),
            operation: "transform".into(),
            config: json!({"column": "name", "output": "clean_name"}),
            input: json!({"records": [{"name": "  Ada  "}]}),
        }
    }

    fn normalize() -> &'static [u8] {
        include_bytes!("../../../../examples/plugins/normalize/plugin.wasm")
    }

    #[test]
    fn normalized_example_runs_and_returns_records() {
        let result = invoke(normalize(), &[], &request()).unwrap();
        assert_eq!(
            result,
            json!({"records": [{"name": "  Ada  ", "clean_name": "Ada"}]})
        );
    }

    #[test]
    fn invalid_import_and_exports_are_rejected_statically() {
        let wasi = wat::parse_str(
            r#"(module
                (import "wasi_snapshot_preview1" "fd_write" (func (param i32 i32 i32 i32) (result i32)))
                (memory (export "memory") 1)
                (func (export "flowra_alloc") (param i32) (result i32) i32.const 0)
                (func (export "flowra_entry") (param i32 i32) (result i64) i64.const 0))"#,
        )
        .unwrap();
        assert_eq!(
            validate_artifact(&wasi, &[]).unwrap_err().code,
            "import_denied"
        );

        let clock = wat::parse_str(
            r#"(module
                (import "flowra_host" "clock_ms" (func $clock (result i64)))
                (memory (export "memory") 1)
                (func (export "flowra_alloc") (param i32) (result i32) i32.const 0)
                (func (export "flowra_entry") (param i32 i32) (result i64) call $clock))"#,
        )
        .unwrap();
        assert_eq!(
            validate_artifact(&clock, &[]).unwrap_err().code,
            "import_denied"
        );
        assert!(validate_artifact(&clock, &["clock".into()]).is_ok());

        let missing = wat::parse_str(r#"(module (memory (export "memory") 1))"#).unwrap();
        assert_eq!(
            validate_artifact(&missing, &[]).unwrap_err().code,
            "missing_export"
        );
    }

    #[test]
    fn infinite_loop_exhausts_fuel_and_traps_stay_contained() {
        let spin = wat::parse_str(
            r#"(module
                (memory (export "memory") 1)
                (func (export "flowra_alloc") (param i32) (result i32) i32.const 0)
                (func (export "flowra_entry") (param i32 i32) (result i64)
                    (loop $again br $again) i64.const 0))"#,
        )
        .unwrap();
        assert!(validate_artifact(&spin, &[]).is_ok());
        assert_eq!(
            invoke(&spin, &[], &request()).unwrap_err().code,
            "fuel_exhausted"
        );
        let trap = wat::parse_str(
            r#"(module
                (memory (export "memory") 1)
                (func (export "flowra_alloc") (param i32) (result i32) i32.const 0)
                (func (export "flowra_entry") (param i32 i32) (result i64) unreachable))"#,
        )
        .unwrap();
        assert_eq!(
            invoke(&trap, &[], &request()).unwrap_err().code,
            "plugin_trap"
        );
        // The interpreter remains usable after a trapped module.
        assert!(invoke(normalize(), &[], &request()).is_ok());
    }

    #[test]
    fn clock_is_available_only_with_permission() {
        let body = r#"{"apiVersion":"v1","ok":true,"result":{"records":[]}}"#;
        let escaped = body.replace('"', "\\\"");
        let clock = wat::parse_str(format!(
            r#"(module
                (import "flowra_host" "clock_ms" (func $clock (result i64)))
                (memory (export "memory") 1 1)
                (data (i32.const 4096) "{escaped}")
                (func (export "flowra_alloc") (param i32) (result i32) i32.const 0)
                (func (export "flowra_entry") (param i32 i32) (result i64)
                    call $clock drop
                    (i64.or (i64.shl (i64.const 4096) (i64.const 32)) (i64.const {}))))"#,
            body.len()
        ))
        .unwrap();
        let result = invoke(&clock, &["clock".into()], &request()).unwrap();
        assert_eq!(result, json!({"records": []}));
        // Without the linker definition even a statically allowed import fails.
        assert_eq!(
            invoke(&clock, &[], &request()).unwrap_err().code,
            "import_denied"
        );
    }

    #[test]
    fn result_shapes_are_checked() {
        assert!(
            validate_result(
                super::super::PluginKind::Transform,
                "transform",
                &json!({"records": [{"id": 1}]})
            )
            .is_ok()
        );
        assert_eq!(
            validate_result(
                super::super::PluginKind::Transform,
                "transform",
                &json!({"records": [1]})
            )
            .unwrap_err()
            .code,
            "invalid_response"
        );
        assert!(
            validate_result(
                super::super::PluginKind::Source,
                "discover",
                &json!({"schema": [{"name": "id", "type": "integer"}]})
            )
            .is_ok()
        );
        assert_eq!(
            validate_result(
                super::super::PluginKind::Source,
                "discover",
                &json!({"schema": [{"name": "id", "type": "money"}]})
            )
            .unwrap_err()
            .code,
            "invalid_response"
        );
        assert!(
            validate_result(
                super::super::PluginKind::Source,
                "read",
                &json!({"records": [], "next": null, "done": true})
            )
            .is_ok()
        );
        assert_eq!(
            validate_result(
                super::super::PluginKind::Source,
                "read",
                &json!({"records": [], "next": 4, "done": true})
            )
            .unwrap_err()
            .code,
            "invalid_response"
        );
    }

    #[test]
    fn request_validation_applies_defaults_and_column_checks() {
        let form = super::super::PluginForm::parse(
            r#"{"fields":[
                {"key":"column","label":"输入","component":"column-select","required":true},
                {"key":"output","label":"输出","component":"text","default":"clean"}
            ]}"#,
        )
        .unwrap();
        let (operation, config) = validate_request(
            super::super::PluginKind::Transform,
            false,
            &form,
            None,
            &json!({"column": "name"}),
            &json!({"records": [{"name": "Ada"}]}),
        )
        .unwrap();
        assert_eq!(operation, "transform");
        assert_eq!(config, json!({"column": "name", "output": "clean"}));
        for (input, code, path) in [
            (
                json!({"records": [{"id": 1}]}),
                "unknown_column",
                "/input/records/0/name",
            ),
            (
                json!({"records": [{"name": 1}]}),
                "invalid_column",
                "/input/records/0/name",
            ),
            (
                json!({"records": ["x"]}),
                "invalid_record",
                "/input/records/0",
            ),
            (
                json!({"records": [], "extra": 1}),
                "unknown_field",
                "/input/extra",
            ),
            (json!({}), "invalid_input", "/input/records"),
        ] {
            let error = validate_request(
                super::super::PluginKind::Transform,
                false,
                &form,
                None,
                &json!({"column": "name"}),
                &input,
            )
            .unwrap_err();
            assert_eq!(
                (error.code.as_str(), error.path.as_deref()),
                (code, Some(path))
            );
        }
    }

    #[test]
    fn event_target_accepts_managed_operations_and_format_defaults() {
        let form = super::super::PluginForm::parse(include_str!(
            "../../../../connectors/kafka-sink-rust/schema.json"
        ))
        .unwrap();
        for op in ["test", "apply", "inspect"] {
            let input = if op == "test" {
                json!({"table":"orders"})
            } else {
                json!({"batch":"a".repeat(32)})
            };
            let (_, cfg) = validate_request(
                super::super::PluginKind::Sink,
                true,
                &form,
                Some(op),
                &json!({"profile":"writer"}),
                &input,
            )
            .unwrap();
            assert_eq!(
                cfg,
                json!({"profile":"writer","schema_policy":"block","format":"flowra","batch_rows":500,"batch_bytes":524288})
            );
        }
    }

    #[test]
    fn sink_requests_and_results_use_bounded_batch_contract() {
        let form = super::super::PluginForm::parse(
            r#"{"fields":[
                {"key":"profile","label":"目标","component":"text","required":true},
                {"key":"schema_policy","label":"策略","component":"text","default":"block"}
            ]}"#,
        )
        .unwrap();
        let handle = "a".repeat(32);
        let (operation, config) = validate_request(
            super::super::PluginKind::Sink,
            true,
            &form,
            Some("apply"),
            &json!({"profile":"writer"}),
            &json!({"batch": handle}),
        )
        .unwrap();
        assert_eq!(operation, "apply");
        assert_eq!(config, json!({"profile":"writer","schema_policy":"block"}));
        for (operation, input, code, path) in [
            (
                None,
                json!({"batch": handle}),
                "required_field",
                "/operation",
            ),
            (
                Some("discover"),
                json!({"batch": handle}),
                "unsupported_operation",
                "/operation",
            ),
            (
                Some("apply"),
                json!({}),
                "invalid_batch_handle",
                "/input/batch",
            ),
            (
                Some("inspect"),
                json!({"batch": "A".repeat(32)}),
                "invalid_batch_handle",
                "/input/batch",
            ),
            (
                Some("apply"),
                json!({"batch": handle, "extra": 1}),
                "invalid_batch_handle",
                "/input/batch",
            ),
        ] {
            let error = validate_request(
                super::super::PluginKind::Sink,
                true,
                &form,
                operation,
                &json!({"profile":"writer"}),
                &input,
            )
            .unwrap_err();
            assert_eq!(
                (error.code.as_str(), error.path.as_deref()),
                (code, Some(path))
            );
        }
        let error = validate_request(
            super::super::PluginKind::Sink,
            true,
            &form,
            Some("apply"),
            &json!({"profile":"writer","schema_policy":"auto"}),
            &json!({"batch": handle}),
        )
        .unwrap_err();
        assert_eq!(
            (error.code.as_str(), error.path.as_deref()),
            ("invalid_schema_policy", Some("/config/schema_policy"))
        );
        assert!(
            validate_result(
                super::super::PluginKind::Sink,
                "apply",
                &json!({"sink":{"handle":handle,"applied":true,"alreadyApplied":false,
                    "output":{"level":"end_to_end_exactly_once"}}})
            )
            .is_ok()
        );
        assert!(
            validate_result(
                super::super::PluginKind::Sink,
                "inspect",
                &json!({"sink":{"schemaStatus":"in_sync",
                    "output":{"level":"end_to_end_exactly_once"}}})
            )
            .is_ok()
        );
        for (operation, result) in [
            (
                "apply",
                json!({"sink":{"handle":handle,"applied":true,"alreadyApplied":false,
                    "output":{"level":"maybe"}}}),
            ),
            (
                "apply",
                json!({"sink":{"handle":handle,"applied":"yes","alreadyApplied":false,
                    "output":{"level":"at_least_once"}}}),
            ),
            (
                "inspect",
                json!({"sink":{"output":{"level":"at_least_once"}}}),
            ),
        ] {
            assert_eq!(
                validate_result(super::super::PluginKind::Sink, operation, &result)
                    .unwrap_err()
                    .code,
                "invalid_response"
            );
        }
    }
}
