use crate::config::valid_id;
use crate::dispatch::{
    AlgorithmRef, DEFAULT_POOL, MAX_UNITS, PLUGIN, Placement, PlacementMode, Priority,
    UnitResources,
};
use crate::plugin::{PluginRun, valid_plugin_id, valid_version};
use std::collections::{BTreeMap, BTreeSet};
use std::io::{self, BufRead, Read};
use std::path::PathBuf;
use std::sync::mpsc::SyncSender;

const MAX_LINE_BYTES: u64 = 1024;
const MAX_WORKER_IDS: usize = 64;
const MAX_LABELS: usize = 8;
const MAX_PATH_BYTES: usize = 512;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PluginRef {
    pub id: String,
    pub version: String,
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct PluginSubmit {
    pub id: String,
    pub units: u8,
    pub pool: String,
    pub placement: Placement,
    pub per_unit: UnitResources,
    pub priority: Priority,
    pub algorithm: AlgorithmRef,
    pub timeout_ms: u64,
    pub plugin: PluginRef,
    pub payload: PathBuf,
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Submit {
    pub id: String,
    pub units: u8,
    pub capability: String,
    pub pool: String,
    pub placement: Placement,
    pub per_unit: UnitResources,
    pub priority: Priority,
    pub algorithm: AlgorithmRef,
    pub timeout_ms: u64,
    pub plugin: Option<PluginRun>,
    pub sync_id: Option<String>,
}

#[derive(Debug, PartialEq)]
pub(crate) enum Command {
    Submit(Submit),
    PluginSubmit(PluginSubmit),
    PluginList,
    PluginShow(PluginRef),
    PluginInstall(PathBuf),
    PluginEnable(PluginRef),
    PluginDisable(PluginRef),
    Cancel(String),
    Status(String),
    Health,
    Reload,
    Stop(&'static str),
    Invalid(&'static str),
    ReadError,
}

fn parse_labels(value: &str) -> Option<BTreeMap<String, String>> {
    let mut labels = BTreeMap::new();
    for pair in value.split(',') {
        let (key, value) = pair.split_once(':')?;
        if !valid_id(key)
            || !valid_id(value)
            || labels.insert(key.to_owned(), value.to_owned()).is_some()
        {
            return None;
        }
    }
    (labels.len() <= MAX_LABELS).then_some(labels)
}

fn parse_unit(value: &str) -> Option<UnitResources> {
    let mut parts = value.split(',');
    let slots = parts.next()?.parse::<u16>().ok()?;
    let cpu_millis = parts.next()?.parse::<u32>().ok()?;
    let memory_mib = parts.next()?.parse::<u64>().ok()?;
    if parts.next().is_some() {
        return None;
    }
    let per_unit = UnitResources {
        slots,
        cpu_millis,
        memory_mib,
    };
    per_unit.valid().then_some(per_unit)
}

fn parse_plugin_ref(value: &str) -> Option<PluginRef> {
    let (id, version) = value.rsplit_once('@')?;
    (valid_plugin_id(id) && valid_version(version)).then(|| PluginRef {
        id: id.to_owned(),
        version: version.to_owned(),
    })
}

fn valid_path_token(value: &str) -> bool {
    !value.is_empty() && value.len() <= MAX_PATH_BYTES && !value.chars().any(|c| c.is_control())
}

fn parse_submit(id: &str, rest: &[&str]) -> Result<Command, &'static str> {
    let mut positional = Vec::new();
    let mut options = Vec::new();
    for token in rest {
        if token.contains('=') {
            options.push(*token);
        } else {
            positional.push(*token);
        }
    }
    if positional.len() > 2 {
        return Err("invalid_command");
    }
    let units = match positional.first() {
        Some(text) => text.parse::<u8>().map_err(|_| "invalid_units")?,
        None => 1,
    };
    if !(1..=MAX_UNITS).contains(&units) {
        return Err("invalid_units");
    }
    let capability = positional.get(1).copied().unwrap_or("probe");
    if !valid_id(capability) {
        return Err("invalid_capability");
    }

    let mut pool: Option<String> = None;
    let mut mode: Option<PlacementMode> = None;
    let mut workers: Option<Vec<String>> = None;
    let mut labels: Option<BTreeMap<String, String>> = None;
    let mut per_unit: Option<UnitResources> = None;
    let mut priority: Option<Priority> = None;
    let mut algorithm: Option<AlgorithmRef> = None;
    let mut plugin: Option<PluginRef> = None;
    let mut payload: Option<PathBuf> = None;
    let mut timeout_ms: Option<u64> = None;
    for token in options {
        let (key, value) = token.split_once('=').ok_or("invalid_option")?;
        match key {
            "pool" => {
                if pool.is_some() {
                    return Err("invalid_option");
                }
                if !valid_id(value) {
                    return Err("invalid_pool");
                }
                pool = Some(value.to_owned());
            }
            "mode" => {
                if mode.is_some() {
                    return Err("invalid_option");
                }
                mode = Some(match value {
                    "auto" => PlacementMode::Auto,
                    "required" => PlacementMode::Required,
                    "preferred" => PlacementMode::Preferred,
                    _ => return Err("invalid_placement"),
                });
            }
            "workers" => {
                if workers.is_some() {
                    return Err("invalid_option");
                }
                let mut list = Vec::new();
                let mut seen = BTreeSet::new();
                for worker in value.split(',') {
                    if !valid_id(worker) || !seen.insert(worker) {
                        return Err("invalid_workers");
                    }
                    list.push(worker.to_owned());
                }
                if list.len() > MAX_WORKER_IDS {
                    return Err("invalid_workers");
                }
                list.sort();
                workers = Some(list);
            }
            "labels" => {
                if labels.is_some() {
                    return Err("invalid_option");
                }
                labels = Some(parse_labels(value).ok_or("invalid_labels")?);
            }
            "unit" => {
                if per_unit.is_some() {
                    return Err("invalid_option");
                }
                per_unit = Some(parse_unit(value).ok_or("invalid_unit")?);
            }
            "priority" => {
                if priority.is_some() {
                    return Err("invalid_option");
                }
                priority = Some(Priority::parse(value).ok_or("invalid_priority")?);
            }
            "algorithm" => {
                if algorithm.is_some() {
                    return Err("invalid_option");
                }
                algorithm = Some(AlgorithmRef::parse(value).ok_or("invalid_algorithm")?);
            }
            "plugin" => {
                if plugin.is_some() {
                    return Err("invalid_option");
                }
                plugin = Some(parse_plugin_ref(value).ok_or("invalid_plugin")?);
            }
            "payload" => {
                if payload.is_some() || !valid_path_token(value) {
                    return Err("invalid_option");
                }
                payload = Some(PathBuf::from(value));
            }
            "timeoutMs" => {
                if timeout_ms.is_some() {
                    return Err("invalid_option");
                }
                let parsed = value.parse::<u64>().map_err(|_| "invalid_timeout")?;
                if !crate::dispatch::valid_plugin_timeout(parsed) {
                    return Err("invalid_timeout");
                }
                timeout_ms = Some(parsed);
            }
            _ => return Err("invalid_option"),
        }
    }
    let placement = Placement {
        mode: mode.unwrap_or_default(),
        worker_ids: workers.unwrap_or_default(),
        labels: labels.unwrap_or_default(),
    };
    if !placement.valid() {
        return Err("invalid_placement");
    }
    let per_unit = per_unit.unwrap_or_default();
    let priority = priority.unwrap_or_default();
    let algorithm = algorithm.unwrap_or_default();
    let timeout_ms = timeout_ms.unwrap_or(crate::dispatch::DEFAULT_PLUGIN_TIMEOUT_MS);
    let pool = pool.unwrap_or_else(|| DEFAULT_POOL.to_owned());
    if plugin.is_some() || payload.is_some() {
        let (Some(plugin), Some(payload)) = (plugin, payload) else {
            return Err("invalid_option");
        };
        let named_capability = positional.get(1).copied();
        if named_capability.is_some_and(|capability| capability != PLUGIN) {
            return Err("invalid_capability");
        }
        if units != 1 {
            return Err("invalid_units");
        }
        return Ok(Command::PluginSubmit(PluginSubmit {
            id: id.to_owned(),
            units,
            pool,
            placement,
            per_unit,
            priority,
            algorithm,
            timeout_ms,
            plugin,
            payload,
        }));
    }
    let capability = positional.get(1).copied().unwrap_or("probe");
    if capability == PLUGIN {
        return Err("invalid_plugin");
    }
    Ok(Command::Submit(Submit {
        id: id.to_owned(),
        units,
        capability: capability.to_owned(),
        pool,
        placement,
        per_unit,
        priority,
        algorithm,
        timeout_ms,
        plugin: None,
        sync_id: None,
    }))
}

fn parse(line: &[u8]) -> Command {
    let Ok(line) = std::str::from_utf8(line) else {
        return Command::Invalid("invalid_utf8");
    };
    let Ok(tokens) = tokenize(line) else {
        return Command::Invalid("invalid_command");
    };
    let parts: Vec<&str> = tokens.iter().map(String::as_str).collect();
    match parts.as_slice() {
        ["submit" | "status" | "cancel", id, ..] if !valid_id(id) => {
            Command::Invalid("invalid_job_id")
        }
        ["submit", id, rest @ ..] => match parse_submit(id, rest) {
            Ok(command) => command,
            Err(reason) => Command::Invalid(reason),
        },
        ["status", id] => Command::Status((*id).into()),
        ["cancel", id] => Command::Cancel((*id).into()),
        ["health"] => Command::Health,
        ["reload"] => Command::Reload,
        ["plugin", "list"] => Command::PluginList,
        ["plugin", "show", spec] => {
            parse_plugin_ref(spec).map_or(Command::Invalid("invalid_plugin"), Command::PluginShow)
        }
        ["plugin", "enable", spec] => {
            parse_plugin_ref(spec).map_or(Command::Invalid("invalid_plugin"), Command::PluginEnable)
        }
        ["plugin", "disable", spec] => parse_plugin_ref(spec)
            .map_or(Command::Invalid("invalid_plugin"), Command::PluginDisable),
        ["plugin", "install", path] => {
            if valid_path_token(path) {
                Command::PluginInstall(PathBuf::from(path))
            } else {
                Command::Invalid("invalid_path")
            }
        }
        ["shutdown"] => Command::Stop("shutdown"),
        _ => Command::Invalid("invalid_command"),
    }
}

/// Split a console line into whitespace-delimited tokens. Double quotes group
/// a token (for example a Windows payload path with spaces); there are no
/// escape sequences inside a quoted token.
fn tokenize(line: &str) -> Result<Vec<String>, &'static str> {
    let mut tokens = Vec::new();
    let mut chars = line.chars().peekable();
    loop {
        while chars.peek().is_some_and(|c| c.is_ascii_whitespace()) {
            chars.next();
        }
        if chars.peek().is_none() {
            return Ok(tokens);
        }
        let mut token = String::new();
        let mut quoted = false;
        while let Some(&c) = chars.peek() {
            if !quoted && c.is_ascii_whitespace() {
                break;
            }
            chars.next();
            if c == '"' {
                quoted = !quoted;
            } else {
                token.push(c);
            }
        }
        if quoted {
            return Err("unclosed_quote");
        }
        tokens.push(token);
    }
}

fn read_command(input: &mut impl BufRead) -> io::Result<Command> {
    let mut line = Vec::new();
    input
        .take(MAX_LINE_BYTES + 1)
        .read_until(b'\n', &mut line)?;
    if line.is_empty() {
        return Ok(Command::Stop("eof"));
    }
    if line.last() == Some(&b'\n') {
        line.pop();
    } else if line.len() as u64 > MAX_LINE_BYTES {
        // Consume the whole rejected line so its tail cannot become a command.
        input.skip_until(b'\n')?;
        return Ok(Command::Invalid("line_too_long"));
    }
    Ok(parse(&line))
}

pub(crate) fn listen(tx: SyncSender<Command>) {
    let mut input = io::stdin().lock();
    loop {
        let command = read_command(&mut input).unwrap_or(Command::ReadError);
        let done = matches!(command, Command::Stop(_) | Command::ReadError);
        if tx.send(command).is_err() || done {
            break;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn oversized_command_cannot_inject_a_second_command() {
        let text = format!("{:1024}\n{:1025}shutdown\nhealth\r\n", "health", "");
        let mut input = text.as_bytes();
        assert_eq!(read_command(&mut input).unwrap(), Command::Health);
        assert_eq!(
            read_command(&mut input).unwrap(),
            Command::Invalid("line_too_long")
        );
        assert_eq!(read_command(&mut input).unwrap(), Command::Health);
        assert_eq!(read_command(&mut input).unwrap(), Command::Stop("eof"));
    }

    #[test]
    fn invalid_input_is_not_echoed() {
        assert_eq!(parse(b"\xff"), Command::Invalid("invalid_utf8"));
        assert_eq!(parse(b"submit a/b"), Command::Invalid("invalid_job_id"));
        assert_eq!(
            parse(b"shutdown extra"),
            Command::Invalid("invalid_command")
        );
    }

    #[test]
    fn submit_options_parse_into_a_bounded_spec() {
        let Command::Submit(request) = parse(
            b"submit orders 2 probe mode=required workers=worker-a,worker-b labels=zone:east,tier:dev unit=2,1500,2048",
        ) else {
            panic!("expected submit");
        };
        assert_eq!(request.id, "orders");
        assert_eq!(request.units, 2);
        assert_eq!(request.capability, "probe");
        assert_eq!(request.pool, DEFAULT_POOL);
        assert_eq!(request.priority, Priority::Normal);
        assert_eq!(request.algorithm, AlgorithmRef::default());
        assert_eq!(request.placement.mode, PlacementMode::Required);
        assert_eq!(request.placement.worker_ids, ["worker-a", "worker-b"]);
        assert_eq!(
            request.placement.labels,
            BTreeMap::from([
                ("tier".to_owned(), "dev".to_owned()),
                ("zone".to_owned(), "east".to_owned()),
            ])
        );
        assert_eq!(
            request.per_unit,
            UnitResources {
                slots: 2,
                cpu_millis: 1500,
                memory_mib: 2048,
            }
        );

        let Command::Submit(defaults) = parse(b"submit orders") else {
            panic!("expected submit");
        };
        assert_eq!(defaults.units, 1);
        assert_eq!(defaults.capability, "probe");
        assert_eq!(defaults.pool, DEFAULT_POOL);
        assert_eq!(defaults.placement, Placement::default());
        assert_eq!(defaults.per_unit, UnitResources::default());
        assert_eq!(defaults.priority, Priority::Normal);
        assert_eq!(defaults.algorithm, AlgorithmRef::default());

        let Command::Submit(tuned) =
            parse(b"submit tuned 1 probe priority=high algorithm=spread@1")
        else {
            panic!("expected submit");
        };
        assert_eq!(tuned.priority, Priority::High);
        assert_eq!(
            tuned.algorithm,
            AlgorithmRef {
                id: "spread".into(),
                version: "1".into(),
            }
        );

        for (line, reason) in [
            ("submit orders 0", "invalid_units"),
            ("submit orders 9", "invalid_units"),
            ("submit orders 1 probe mode=required", "invalid_placement"),
            (
                "submit orders 1 probe workers=worker-a",
                "invalid_placement",
            ),
            (
                "submit orders 1 probe mode=preferred workers=worker-a,worker-a",
                "invalid_workers",
            ),
            ("submit orders 1 probe labels=zone", "invalid_labels"),
            (
                "submit orders 1 probe labels=zone:east,zone:west",
                "invalid_labels",
            ),
            ("submit orders 1 probe unit=1,0,1024", "invalid_unit"),
            ("submit orders 1 probe pool=no/slash", "invalid_pool"),
            ("submit orders 1 probe priority=urgent", "invalid_priority"),
            (
                "submit orders 1 probe algorithm=bad/id",
                "invalid_algorithm",
            ),
            ("submit orders 1 probe unknown=1", "invalid_option"),
            (
                "submit orders 1 probe pool=default pool=again",
                "invalid_option",
            ),
        ] {
            assert_eq!(
                parse(line.as_bytes()),
                Command::Invalid(reason),
                "unexpected result for {line}"
            );
        }
    }

    #[test]
    fn plugin_commands_and_submission_are_bounded() {
        assert_eq!(parse(b"plugin list"), Command::PluginList);
        assert_eq!(
            parse(b"plugin show org.flowra.example.normalize@0.1.0"),
            Command::PluginShow(PluginRef {
                id: "org.flowra.example.normalize".into(),
                version: "0.1.0".into(),
            })
        );
        assert_eq!(
            parse(b"plugin install examples/plugins/normalize"),
            Command::PluginInstall(PathBuf::from("examples/plugins/normalize"))
        );
        assert_eq!(
            parse(b"plugin disable org.flowra.example.normalize@0.1.0"),
            Command::PluginDisable(PluginRef {
                id: "org.flowra.example.normalize".into(),
                version: "0.1.0".into(),
            })
        );
        let Command::PluginSubmit(request) = parse(
            b"submit trim 1 plugin=org.flowra.example.normalize@0.1.0 payload=payload.json priority=high",
        ) else {
            panic!("expected a plugin submission");
        };
        assert_eq!(request.id, "trim");
        assert_eq!(request.plugin.id, "org.flowra.example.normalize");
        assert_eq!(request.plugin.version, "0.1.0");
        assert_eq!(request.payload, PathBuf::from("payload.json"));
        assert_eq!(request.priority, Priority::High);
        let Command::PluginSubmit(explicit) = parse(
            b"submit trim 1 plugin plugin=org.flowra.example.normalize@0.1.0 payload=payload.json",
        ) else {
            panic!("expected an explicit plugin capability");
        };
        assert_eq!(explicit.units, 1);
        for (line, reason) in [
            ("plugin show bad@0.1.0", "invalid_plugin"),
            ("plugin show org.example.x@bad", "invalid_plugin"),
            ("plugin show org.example.x@0.1.0 extra", "invalid_command"),
            ("plugin enable", "invalid_command"),
            ("plugin install", "invalid_command"),
            (
                "submit trim plugin=org.flowra.example.normalize@0.1.0",
                "invalid_option",
            ),
            (
                "submit trim 1 plugin=org.flowra.example.normalize@0.1.0 payload=a payload=b",
                "invalid_option",
            ),
            (
                "submit trim 2 plugin=org.flowra.example.normalize@0.1.0 payload=a",
                "invalid_units",
            ),
            (
                "submit trim 1 probe plugin=org.flowra.example.normalize@0.1.0 payload=a",
                "invalid_capability",
            ),
            ("submit trim 1 payload=a", "invalid_option"),
            ("submit trim 1 plugin", "invalid_plugin"),
            ("submit trim 1 plugin=bad@0.1.0 payload=a", "invalid_plugin"),
        ] {
            assert_eq!(
                parse(line.as_bytes()),
                Command::Invalid(reason),
                "unexpected result for {line}"
            );
        }
    }
}
