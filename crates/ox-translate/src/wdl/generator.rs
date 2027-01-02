//! Generate WDL 1.0 from an OxyMake workflow, or refuse.
//!
//! What comes out is valid WDL 1.0 that means the same workflow, or nothing
//! at all: the export no longer writes a draft to adapt by hand (#109). Every
//! rule it cannot express is named, with the reason.
//!
//! The generator reads the parsed [`Workflow`] rather than the translation
//! IR: the IR drops or rewrites several of the things that decide whether a
//! rule is expressible (`when`, gates, `uv`/`nix` environments, `call`
//! execution, `timeout`, `retries`, environment variables, output lifecycle).

use std::collections::{BTreeMap, BTreeSet};

use ox_core::model::{
    EnvSpec, ErrorStrategy, ExecutionBlock, OutputLifecycle, ResourceValue, Rule,
};
use ox_core::resource::{CanonicalResource, canonicalize_resource_key};
use ox_format::parse::{ConfigValue, Workflow};
use regex::Regex;

/// Something the WDL export cannot express.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WdlRefusal {
    /// The rule concerned, when the reason belongs to one.
    pub rule: Option<String>,
    /// Why it cannot be expressed.
    pub reason: String,
}

impl std::fmt::Display for WdlRefusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match &self.rule {
            Some(rule) => write!(f, "rule '{rule}': {}", self.reason),
            None => write!(f, "{}", self.reason),
        }
    }
}

/// The name of the generated workflow block.
const WORKFLOW_NAME: &str = "generated_workflow";

/// Reserved words of WDL 1.0, from the grammar of the reference
/// implementation. An identifier that collides with one is renamed.
const WDL_KEYWORDS: &[&str] = &[
    "Array",
    "Boolean",
    "Directory",
    "File",
    "Float",
    "Int",
    "Map",
    "None",
    "Object",
    "Pair",
    "String",
    "alias",
    "as",
    "call",
    "command",
    "else",
    "false",
    "if",
    "import",
    "input",
    "left",
    "meta",
    "object",
    "output",
    "parameter_meta",
    "right",
    "runtime",
    "scatter",
    "struct",
    "task",
    "then",
    "true",
    "workflow",
];

/// A declared input or output of a task.
#[derive(Clone)]
struct Decl {
    /// The WDL identifier it is declared under.
    ident: String,
    /// The literal path it stands for.
    path: String,
    /// The `name =` of the OxyMake port, when it has one.
    port_name: Option<String>,
}

/// A task ready to be written.
struct Task {
    name: String,
    inputs: Vec<Decl>,
    outputs: Vec<Decl>,
    command: String,
    notes: Vec<String>,
    runtime: Vec<String>,
}

/// Generate a WDL 1.0 document for `workflow`.
///
/// Returns every reason the workflow cannot be expressed, so one run names
/// them all instead of stopping at the first.
pub fn generate_wdl(workflow: &Workflow) -> Result<String, Vec<WdlRefusal>> {
    let mut refusals = Vec::new();

    // `ox_format::parse` expands an include before this point: the included
    // rules are already in `workflow.rules`, so the export writes them rather
    // than an `import` of a file that holds no WDL.
    let header: Vec<String> = workflow
        .includes
        .iter()
        .map(|inc| format!("rules of the included {} are written here", inc.display()))
        .collect();
    for gate in &workflow.gates {
        refusals.push(WdlRefusal {
            rule: None,
            reason: format!("gate '{}' has no WDL equivalent", gate.name),
        });
    }

    let config_scalars = scalar_config(&workflow.config);

    // Task names first: a call refers to them, and they share the workflow's
    // namespace with the workflow inputs and the workflow block itself.
    let mut workflow_names: BTreeSet<String> = BTreeSet::new();
    workflow_names.insert(WORKFLOW_NAME.to_string());
    let task_names: Vec<String> = workflow
        .rules
        .iter()
        .map(|rule| unique_ident(rule.name.as_str(), "task", &mut workflow_names))
        .collect();

    // Literal output path -> (task index, output identifier).
    let mut producers: BTreeMap<String, (usize, String)> = BTreeMap::new();
    let mut declared: Vec<(Vec<Decl>, Vec<Decl>)> = Vec::new();
    for (index, rule) in workflow.rules.iter().enumerate() {
        let mut taken: BTreeSet<String> = BTreeSet::new();
        let mut inputs = Vec::new();
        for (i, port) in rule.inputs.iter().enumerate() {
            let path = port.pattern.as_str().to_string();
            check_path(&path, rule.name.as_str(), "input", &mut refusals);
            let base = port.name.clone().unwrap_or_else(|| format!("input_{i}"));
            inputs.push(Decl {
                ident: unique_ident(&base, "input", &mut taken),
                path,
                port_name: port.name.clone(),
            });
        }
        let mut outputs = Vec::new();
        for (i, port) in rule.outputs.iter().enumerate() {
            let path = port.pattern.as_str().to_string();
            check_path(&path, rule.name.as_str(), "output", &mut refusals);
            if path.starts_with('/') || path.split('/').any(|part| part == "..") {
                refusals.push(WdlRefusal {
                    rule: Some(rule.name.to_string()),
                    reason: format!(
                        "output '{path}' leaves the task directory; WDL resolves outputs inside it"
                    ),
                });
            }
            let base = port.name.clone().unwrap_or_else(|| format!("output_{i}"));
            let ident = unique_ident(&base, "output", &mut taken);
            if producers
                .insert(path.clone(), (index, ident.clone()))
                .is_some()
            {
                refusals.push(WdlRefusal {
                    rule: Some(rule.name.to_string()),
                    reason: format!("output '{path}' is produced by more than one rule"),
                });
            }
            outputs.push(Decl {
                ident,
                path,
                port_name: port.name.clone(),
            });
        }
        declared.push((inputs, outputs));
    }

    // Every input nobody produces becomes one workflow input, reused by each
    // call that reads the path.
    let mut workflow_inputs: BTreeMap<String, String> = BTreeMap::new();
    for (inputs, _) in &declared {
        for decl in inputs {
            if producers.contains_key(&decl.path) || workflow_inputs.contains_key(&decl.path) {
                continue;
            }
            let ident = unique_ident(&decl.path, "input", &mut workflow_names);
            workflow_inputs.insert(decl.path.clone(), ident);
        }
    }

    let mut tasks = Vec::new();
    for (index, rule) in workflow.rules.iter().enumerate() {
        let (inputs, outputs) = &declared[index];
        let mut notes = Vec::new();
        let runtime = runtime_lines(
            rule,
            workflow.global_environment.as_ref(),
            &workflow.global_env,
            &mut notes,
            &mut refusals,
        );
        let command = command_body(rule, inputs, outputs, &config_scalars, &mut refusals);
        tasks.push(Task {
            name: task_names[index].clone(),
            inputs: inputs.clone(),
            outputs: outputs.clone(),
            command: command.unwrap_or_default(),
            notes,
            runtime,
        });
    }

    let order = match call_order(workflow, &declared, &producers) {
        Some(order) => order,
        None => {
            refusals.push(WdlRefusal {
                rule: None,
                reason: "the rules form a cycle; WDL calls cannot be ordered".to_string(),
            });
            Vec::new()
        }
    };

    if !refusals.is_empty() {
        return Err(refusals);
    }

    Ok(render(
        &header,
        &tasks,
        &declared,
        &producers,
        &workflow_inputs,
        &order,
        &task_names,
    ))
}

/// The scalar entries of the config section — the only ones `{config.x}` can
/// stand for in a command.
fn scalar_config(config: &BTreeMap<String, ConfigValue>) -> BTreeMap<String, String> {
    config
        .iter()
        .filter_map(|(key, value)| match value {
            ConfigValue::Scalar(s) => Some((key.clone(), s.clone())),
            _ => None,
        })
        .collect()
}

/// Refuse a path WDL cannot carry as a literal string.
fn check_path(path: &str, rule: &str, kind: &str, refusals: &mut Vec<WdlRefusal>) {
    if path.contains('{') || path.contains('}') {
        refusals.push(WdlRefusal {
            rule: Some(rule.to_string()),
            reason: format!("{kind} '{path}' uses a wildcard; WDL needs a literal path"),
        });
        return;
    }
    if path.is_empty()
        || !path
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || "._/+-=@".contains(c))
    {
        refusals.push(WdlRefusal {
            rule: Some(rule.to_string()),
            reason: format!(
                "{kind} '{path}' holds a character the export cannot quote for both WDL and the shell"
            ),
        });
    }
}

/// Make `base` a WDL identifier that is not a keyword and not already taken.
fn unique_ident(base: &str, fallback: &str, taken: &mut BTreeSet<String>) -> String {
    let mut ident: String = base
        .chars()
        .map(|c| if c.is_ascii_alphanumeric() { c } else { '_' })
        .collect();
    while ident.starts_with('_') {
        ident.remove(0);
    }
    if ident.is_empty() || ident.starts_with(|c: char| c.is_ascii_digit()) {
        ident = format!("{fallback}_{ident}");
    }
    if WDL_KEYWORDS.contains(&ident.as_str()) {
        ident = format!("{ident}_");
    }
    if taken.insert(ident.clone()) {
        return ident;
    }
    for n in 2.. {
        let candidate = format!("{ident}_{n}");
        if taken.insert(candidate.clone()) {
            return candidate;
        }
    }
    unreachable!("an unused suffix always exists")
}

// ---------------------------------------------------------------------------
// Runtime
// ---------------------------------------------------------------------------

fn runtime_lines(
    rule: &Rule,
    global_env: Option<&EnvSpec>,
    global_vars: &BTreeMap<String, String>,
    notes: &mut Vec<String>,
    refusals: &mut Vec<WdlRefusal>,
) -> Vec<String> {
    let mut lines = Vec::new();
    let name = rule.name.to_string();

    match rule.environment.as_ref().or(global_env) {
        Some(EnvSpec::Docker { image }) => {
            lines.push(format!("docker: \"{image}\""));
        }
        Some(EnvSpec::Apptainer { image }) => {
            // An apptainer image is named on the `docker:` line, as it has
            // been since the first WDL export: WDL 1.0 declares no other
            // container field.
            notes.push(format!("apptainer image '{image}' declared as docker"));
            lines.push(format!("docker: \"{image}\""));
        }
        Some(other @ (EnvSpec::Uv { .. } | EnvSpec::Conda { .. } | EnvSpec::Nix { .. })) => {
            refusals.push(WdlRefusal {
                rule: Some(name.clone()),
                reason: format!(
                    "{} environment has no WDL runtime field; the command would run \
                     in a different environment",
                    env_kind(other)
                ),
            });
        }
        Some(EnvSpec::System) | None => {}
    }

    if !rule.env.is_empty() || !global_vars.is_empty() {
        let mut keys: Vec<&str> = rule.env.keys().map(String::as_str).collect();
        keys.extend(global_vars.keys().map(String::as_str));
        keys.sort_unstable();
        keys.dedup();
        refusals.push(WdlRefusal {
            rule: Some(name.clone()),
            reason: format!(
                "environment variables ({}) have no WDL 1.0 declaration; the command \
                 would run without them",
                keys.join(", ")
            ),
        });
    }

    if let Some(shell) = &rule.shell_executable
        && shell != "/bin/bash"
    {
        refusals.push(WdlRefusal {
            rule: Some(name.clone()),
            reason: format!("shell '{shell}' cannot be selected in WDL 1.0"),
        });
    }

    if rule.when.is_some() {
        refusals.push(WdlRefusal {
            rule: Some(name.clone()),
            reason: "a 'when' guard decides at run time whether the rule runs; \
                     the export writes no conditional"
                .to_string(),
        });
    }

    for (key, value) in &rule.resources {
        match canonicalize_resource_key(key) {
            Ok(CanonicalResource::Cpu) => match whole_number(value) {
                Some(n) => lines.push(format!("cpu: {n}")),
                None => refusals.push(WdlRefusal {
                    rule: Some(name.clone()),
                    reason: format!(
                        "{key} = {} is not a whole number of CPUs; WDL declares an integer",
                        value_text(value)
                    ),
                }),
            },
            Ok(CanonicalResource::Gpu) => match whole_number(value) {
                Some(n) => lines.push(format!("gpuCount: {n}")),
                None => refusals.push(WdlRefusal {
                    rule: Some(name.clone()),
                    reason: format!(
                        "{key} = {} is not a whole number of GPUs",
                        value_text(value)
                    ),
                }),
            },
            Ok(CanonicalResource::Memory) => match memory_bytes(key, value) {
                Some(bytes) => lines.push(format!("memory: \"{}\"", binary_size(bytes))),
                None => refusals.push(WdlRefusal {
                    rule: Some(name.clone()),
                    reason: format!("{key} = {} is not a memory size", value_text(value)),
                }),
            },
            Ok(CanonicalResource::Custom(custom)) if custom == "disk" => match disk_gib(value) {
                Some(gib) => lines.push(format!("disks: \"local-disk {gib} SSD\"")),
                None => notes.push(format!(
                    "disk = {} is not a size WDL can carry",
                    value_text(value)
                )),
            },
            _ => notes.push(format!(
                "resource {key} = {} is not scheduled by WDL",
                value_text(value)
            )),
        }
    }

    if let Some(timeout) = rule.timeout {
        notes.push(format!(
            "timeout of {}s is not enforced: WDL 1.0 declares none",
            timeout.as_secs()
        ));
    }
    if let Some(retries) = rule.retries {
        notes.push(format!(
            "{retries} retries are not declared: WDL 1.0 leaves retry to the engine"
        ));
    }
    if rule.error_strategy == ErrorStrategy::Ignore {
        notes.push("a failure of this rule is not ignored: it fails the workflow".to_string());
    }
    if let Some(executor) = &rule.executor {
        notes.push(format!("executor '{executor}' is chosen by the WDL engine"));
    }
    if rule.log.stdout.is_some() || rule.log.stderr.is_some() {
        notes
            .push("the declared log paths are not written: a WDL engine keeps its own".to_string());
    }
    if rule.benchmark.is_some() {
        notes.push("the benchmark file is not written".to_string());
    }
    for output in &rule.outputs {
        if output.lifecycle != OutputLifecycle::Permanent {
            notes.push(format!(
                "output '{}' keeps no {:?} lifecycle in WDL",
                output.pattern.as_str(),
                output.lifecycle
            ));
        }
    }

    lines
}

fn env_kind(env: &EnvSpec) -> &'static str {
    match env {
        EnvSpec::System => "system",
        EnvSpec::Uv { .. } => "uv",
        EnvSpec::Conda { .. } => "conda",
        EnvSpec::Docker { .. } => "docker",
        EnvSpec::Nix { .. } => "nix",
        EnvSpec::Apptainer { .. } => "apptainer",
    }
}

fn value_text(value: &ResourceValue) -> String {
    match value {
        ResourceValue::Int(n) => n.to_string(),
        ResourceValue::Float(f) => f.to_string(),
        ResourceValue::Str(s) => s.clone(),
    }
}

/// A resource value that is a whole, non-negative number.
fn whole_number(value: &ResourceValue) -> Option<u64> {
    match value {
        ResourceValue::Int(n) => u64::try_from(*n).ok(),
        ResourceValue::Float(f) => {
            let v = f.into_inner();
            (v >= 0.0 && v.fract() == 0.0).then_some(v as u64)
        }
        ResourceValue::Str(s) => s.trim().parse::<u64>().ok(),
    }
}

/// Read a size in bytes the way `ox_core::resource::parse_memory_string`
/// does: every unit is binary, `GB` and `GiB` alike, and a bare number is
/// bytes. `mem_mb` and `mem_gb` carry their unit in the key.
fn memory_bytes(key: &str, value: &ResourceValue) -> Option<u64> {
    let scale = match key {
        "mem_mb" => Some(1_u64 << 20),
        "mem_gb" => Some(1_u64 << 30),
        _ => None,
    };
    if let Some(scale) = scale {
        return whole_number(value)?.checked_mul(scale);
    }
    let text = match value {
        ResourceValue::Str(s) => s.trim().to_string(),
        other => return whole_number(other),
    };
    let upper = text.to_ascii_uppercase();
    for (suffix, multiplier) in [
        ("KIB", 1_u64 << 10),
        ("MIB", 1_u64 << 20),
        ("GIB", 1_u64 << 30),
        ("TIB", 1_u64 << 40),
        ("KB", 1_u64 << 10),
        ("MB", 1_u64 << 20),
        ("GB", 1_u64 << 30),
        ("TB", 1_u64 << 40),
        ("K", 1_u64 << 10),
        ("M", 1_u64 << 20),
        ("G", 1_u64 << 30),
        ("T", 1_u64 << 40),
        ("B", 1),
    ] {
        if upper.ends_with(suffix) {
            let number = text[..text.len() - suffix.len()].trim();
            return number.parse::<u64>().ok()?.checked_mul(multiplier);
        }
    }
    text.parse::<u64>().ok()
}

/// `disks: "local-disk N SSD"` counts whole GiB. A bare number is already
/// that count; a size written with a unit is converted, rounding up.
fn disk_gib(value: &ResourceValue) -> Option<u64> {
    if let ResourceValue::Str(text) = value
        && text.trim().chars().any(|c| c.is_ascii_alphabetic())
    {
        return Some(memory_bytes("disk", value)?.div_ceil(1 << 30).max(1));
    }
    whole_number(value)
}

/// Render a byte count in the largest binary unit that divides it exactly,
/// so the size WDL reads is the size the rule asked for.
fn binary_size(bytes: u64) -> String {
    for (suffix, unit) in [
        ("TiB", 1_u64 << 40),
        ("GiB", 1_u64 << 30),
        ("MiB", 1_u64 << 20),
        ("KiB", 1_u64 << 10),
    ] {
        if bytes >= unit && bytes.is_multiple_of(unit) {
            return format!("{} {suffix}", bytes / unit);
        }
    }
    format!("{bytes} B")
}

// ---------------------------------------------------------------------------
// Command
// ---------------------------------------------------------------------------

/// A byte pair no shell text holds, standing for a declared input until the
/// WDL escapes have been applied.
const SENTINEL_OPEN: char = '\u{1}';
const SENTINEL_CLOSE: char = '\u{2}';

fn sentinel(index: usize) -> String {
    format!("{SENTINEL_OPEN}{index}{SENTINEL_CLOSE}")
}

/// Build the body of the `command` block, or record why the rule's command
/// cannot be expressed.
///
/// The placeholders are read exactly as `ox_core::resolver::interpolate_full`
/// reads them, in the same order, so the export and a run agree on what a
/// command means. Inputs are substituted as sentinels first: that keeps an
/// input named `threads` or `log` from being read a second time, and leaves
/// the shell's own `~{`, `${VAR}`, `{{…}}` and `awk '{…}'` untouched.
fn command_body(
    rule: &Rule,
    inputs: &[Decl],
    outputs: &[Decl],
    config_scalars: &BTreeMap<String, String>,
    refusals: &mut Vec<WdlRefusal>,
) -> Option<String> {
    let name = rule.name.to_string();
    let command = match &rule.execution {
        ExecutionBlock::Shell { command } => command.clone(),
        ExecutionBlock::Run { .. } => {
            refusals.push(WdlRefusal {
                rule: Some(name),
                reason: "a 'run' block is inline Python, not a shell command".to_string(),
            });
            return None;
        }
        ExecutionBlock::Script { path, .. } => {
            refusals.push(WdlRefusal {
                rule: Some(name),
                reason: format!(
                    "a 'script' rule runs {} with an interpreter the export cannot declare",
                    path.display()
                ),
            });
            return None;
        }
        ExecutionBlock::Call { function, lang } => {
            refusals.push(WdlRefusal {
                rule: Some(name),
                reason: format!("a 'call' rule runs {lang}.{function} in process"),
            });
            return None;
        }
    };

    let mut text = command;

    // 1. {input.name} / {output.name}, grouped by name as ox-core groups them.
    for (decls, prefix, as_sentinel) in [(inputs, "input", true), (outputs, "output", false)] {
        let mut by_name: BTreeMap<&str, Vec<String>> = BTreeMap::new();
        for (i, decl) in decls.iter().enumerate() {
            if let Some(port) = &decl.port_name {
                by_name
                    .entry(port.as_str())
                    .or_default()
                    .push(if as_sentinel {
                        sentinel(i)
                    } else {
                        decl.path.clone()
                    });
            }
        }
        for (port, values) in by_name {
            text = text.replace(&format!("{{{prefix}.{port}}}"), &values.join(" "));
        }
    }

    // 2. {input[N]} / {output[N]}.
    for (i, _) in inputs.iter().enumerate() {
        text = text.replace(&format!("{{input[{i}]}}"), &sentinel(i));
    }
    for (i, decl) in outputs.iter().enumerate() {
        text = text.replace(&format!("{{output[{i}]}}"), &decl.path);
    }

    // 3. {config.X} — scalar entries only.
    text = substitute_config(&text, config_scalars, &rule.name.to_string(), refusals);

    // 4. {threads} — the canonically identified cpu resource.
    if let Some(cpu) = rule.resources.iter().find_map(|(key, value)| {
        matches!(canonicalize_resource_key(key), Ok(CanonicalResource::Cpu))
            .then(|| value_text(value))
    }) {
        text = text.replace("{threads}", &cpu);
    }

    // 5. {input} / {output}.
    let all_inputs: Vec<String> = (0..inputs.len()).map(sentinel).collect();
    let all_outputs: Vec<&str> = outputs.iter().map(|d| d.path.as_str()).collect();
    text = text.replace("{input}", &all_inputs.join(" "));
    text = text.replace("{output}", &all_outputs.join(" "));

    // Anything left that ox-core would still read is a placeholder this
    // export does not map.
    for left in remaining_placeholders(&text) {
        refusals.push(WdlRefusal {
            rule: Some(rule.name.to_string()),
            reason: format!("the command uses '{{{left}}}', which the export cannot resolve"),
        });
    }

    // WDL reads `~{…}` inside a heredoc command and ends it at `>>>`: give
    // back the shell's own characters as escapes. The `~{` pass runs first,
    // so the `~{">"}` the second pass writes stays a placeholder.
    let mut text = text.replace("~{", "~{\"~\"}{").replace(">>>", ">>~{\">\"}");
    for (i, decl) in inputs.iter().enumerate() {
        text = text.replace(&sentinel(i), &format!("~{{{}}}", decl.ident));
    }

    // A command may name a declared input by its path instead of `{input}`.
    // The engine puts the file elsewhere, so it is linked under that path.
    let mut linked: Vec<&Decl> = Vec::new();
    for decl in inputs.iter().filter(|decl| mentions(&text, &decl.path)) {
        if decl.path.starts_with('/') || decl.path.split('/').any(|part| part == "..") {
            refusals.push(WdlRefusal {
                rule: Some(rule.name.to_string()),
                reason: format!(
                    "the command names the input '{}' by a path outside the task directory; \
                     write {{input}} instead",
                    decl.path
                ),
            });
        } else if !linked.iter().any(|other| other.path == decl.path) {
            linked.push(decl);
        }
    }

    // A WDL task runs in a directory of its own: a nested output needs its
    // parent to exist before the command writes there, and so does a link.
    let mut dirs: Vec<&str> = outputs
        .iter()
        .chain(linked.iter().copied())
        .filter_map(|decl| decl.path.rsplit_once('/').map(|(dir, _)| dir))
        .collect();
    dirs.sort_unstable();
    dirs.dedup();
    let mut body = String::new();
    for dir in dirs {
        body.push_str(&format!("mkdir -p {dir}\n"));
    }
    for decl in linked {
        body.push_str(&format!("ln -s ~{{{}}} {}\n", decl.ident, decl.path));
    }
    body.push_str(&text);
    Some(body)
}

/// Whether `text` names `path` itself, not a longer path that contains it.
fn mentions(text: &str, path: &str) -> bool {
    let in_a_path = |c: char| c.is_alphanumeric() || "._-/".contains(c);
    text.match_indices(path).any(|(at, _)| {
        let before = &text[..at];
        let before = before.strip_suffix("./").unwrap_or(before);
        let mut after = text[at + path.len()..].chars();
        let ends = match after.next() {
            // The full stop that ends a sentence, or an extension.
            Some('.') => !after.next().is_some_and(in_a_path),
            Some(c) => !in_a_path(c),
            None => true,
        };
        ends && !before.ends_with(in_a_path)
    })
}

fn substitute_config(
    text: &str,
    scalars: &BTreeMap<String, String>,
    rule: &str,
    refusals: &mut Vec<WdlRefusal>,
) -> String {
    if !text.contains("{config.") {
        return text.to_string();
    }
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(start) = rest.find("{config.") {
        out.push_str(&rest[..start]);
        let after_open = &rest[start + 1..];
        let Some(close) = after_open.find('}') else {
            out.push_str(&rest[start..]);
            return out;
        };
        let key = &after_open["config.".len()..close];
        match scalars.get(key) {
            Some(value) => out.push_str(value),
            None => {
                refusals.push(WdlRefusal {
                    rule: Some(rule.to_string()),
                    reason: format!("'{{config.{key}}}' is not a scalar config value"),
                });
            }
        }
        rest = &rest[start + 1 + close + 1..];
    }
    out.push_str(rest);
    out
}

/// The `{…}` spans ox-core would still read as a placeholder.
///
/// A `${VAR}` belongs to the shell, and a span that is not an identifier —
/// `awk '{print $1}'`, `grep -E '{1,3}'` — is shell text that ox-core leaves
/// alone too.
fn remaining_placeholders(text: &str) -> Vec<String> {
    let candidate =
        Regex::new(r"^[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_.]*|\[[0-9]+\])?$").unwrap();
    let mut found = Vec::new();
    let bytes = text.as_bytes();
    let mut pos = 0;
    while let Some(off) = text[pos..].find('{') {
        let open = pos + off;
        if open > 0 && bytes[open - 1] == b'$' {
            pos = open + 1;
            continue;
        }
        let Some(rel) = text[open + 1..].find('}') else {
            break;
        };
        let inner = &text[open + 1..open + 1 + rel];
        if candidate.is_match(inner) && !found.iter().any(|f| f == inner) {
            found.push(inner.to_string());
        }
        pos = open + 1 + rel + 1;
    }
    found
}

// ---------------------------------------------------------------------------
// Workflow block
// ---------------------------------------------------------------------------

/// Order the calls so a call comes after the calls producing its inputs.
fn call_order(
    workflow: &Workflow,
    declared: &[(Vec<Decl>, Vec<Decl>)],
    producers: &BTreeMap<String, (usize, String)>,
) -> Option<Vec<usize>> {
    let n = workflow.rules.len();
    let mut order = Vec::with_capacity(n);
    let mut done = vec![false; n];
    while order.len() < n {
        let mut progressed = false;
        for index in 0..n {
            if done[index] {
                continue;
            }
            let ready = declared[index].0.iter().all(|decl| {
                producers
                    .get(&decl.path)
                    .is_none_or(|(producer, _)| *producer == index || done[*producer])
            });
            if ready {
                done[index] = true;
                order.push(index);
                progressed = true;
            }
        }
        if !progressed {
            return None;
        }
    }
    Some(order)
}

fn render(
    header: &[String],
    tasks: &[Task],
    declared: &[(Vec<Decl>, Vec<Decl>)],
    producers: &BTreeMap<String, (usize, String)>,
    workflow_inputs: &BTreeMap<String, String>,
    order: &[usize],
    task_names: &[String],
) -> String {
    let mut out = String::new();
    out.push_str("version 1.0\n\n");
    out.push_str("# Generated by ox export wdl\n");
    for note in header {
        out.push_str(&format!("# {note}\n"));
    }

    for task in tasks {
        out.push('\n');
        out.push_str(&format!("task {} {{\n", task.name));
        for note in &task.notes {
            out.push_str(&format!("    # {note}\n"));
        }
        if !task.inputs.is_empty() {
            out.push_str("    input {\n");
            for decl in &task.inputs {
                out.push_str(&format!("        File {}\n", decl.ident));
            }
            out.push_str("    }\n\n");
        }
        out.push_str("    command <<<\n");
        for line in task.command.lines() {
            if line.trim().is_empty() {
                out.push('\n');
            } else {
                out.push_str(&format!("        {line}\n"));
            }
        }
        out.push_str("    >>>\n");
        if !task.outputs.is_empty() {
            out.push_str("\n    output {\n");
            for decl in &task.outputs {
                out.push_str(&format!(
                    "        File {} = \"{}\"\n",
                    decl.ident, decl.path
                ));
            }
            out.push_str("    }\n");
        }
        if !task.runtime.is_empty() {
            out.push_str("\n    runtime {\n");
            for line in &task.runtime {
                out.push_str(&format!("        {line}\n"));
            }
            out.push_str("    }\n");
        }
        out.push_str("}\n");
    }

    out.push_str(&format!("\nworkflow {WORKFLOW_NAME} {{\n"));
    if !workflow_inputs.is_empty() {
        out.push_str("    input {\n");
        for (path, ident) in workflow_inputs {
            out.push_str(&format!("        File {ident} = \"{path}\"\n"));
        }
        out.push_str("    }\n\n");
    }
    for index in order {
        let bindings: Vec<String> = declared[*index]
            .0
            .iter()
            .map(|decl| match producers.get(&decl.path) {
                Some((producer, ident)) => {
                    format!("{} = {}.{}", decl.ident, task_names[*producer], ident)
                }
                None => format!(
                    "{} = {}",
                    decl.ident,
                    workflow_inputs.get(&decl.path).expect("workflow input")
                ),
            })
            .collect();
        if bindings.is_empty() {
            out.push_str(&format!("    call {}\n", task_names[*index]));
        } else {
            out.push_str(&format!("    call {} {{\n", task_names[*index]));
            out.push_str("        input:\n");
            out.push_str(&format!(
                "            {}\n",
                bindings.join(",\n            ")
            ));
            out.push_str("    }\n");
        }
    }
    out.push_str("}\n");

    out
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::Path;

    fn workflow(toml: &str) -> Workflow {
        ox_format::parse::parse_workflow(toml, Path::new("Oxymakefile.toml")).expect("parse")
    }

    fn refusals(toml: &str) -> Vec<String> {
        match generate_wdl(&workflow(toml)) {
            Ok(text) => panic!("expected a refusal, got:\n{text}"),
            Err(refusals) => refusals.iter().map(ToString::to_string).collect(),
        }
    }

    const TWO_RULES: &str = r#"
[rule.a]
output = ["a.txt"]
shell = "echo a > {output}"

[rule.b]
input = ["a.txt"]
output = ["b.txt"]
shell = "cat {input} > {output}"
"#;

    #[test]
    fn the_example_of_issue_109_names_its_declarations_and_links_its_calls() {
        let wdl = generate_wdl(&workflow(TWO_RULES)).expect("expressible");
        // The command uses the declared input and the literal output path;
        // `~{input}` and `~{output}` named nothing.
        assert!(wdl.contains("cat ~{input_0} > b.txt"), "{wdl}");
        assert!(!wdl.contains("~{input}"), "{wdl}");
        assert!(!wdl.contains("~{output}"), "{wdl}");
        assert!(wdl.contains("File input_0"), "{wdl}");
        assert!(wdl.contains("File output_0 = \"b.txt\""), "{wdl}");
        // The call of `b` receives the output of `a`.
        assert!(wdl.contains("input_0 = a.output_0"), "{wdl}");
    }

    #[test]
    fn an_input_nobody_produces_becomes_one_workflow_input() {
        let wdl = generate_wdl(&workflow(
            r#"
[rule.one]
input = ["shared.csv"]
output = ["one.txt"]
shell = "cat {input} > {output}"

[rule.two]
input = ["shared.csv"]
output = ["two.txt"]
shell = "wc -l {input} > {output}"
"#,
        ))
        .expect("expressible");
        assert_eq!(
            wdl.matches("File shared_csv = \"shared.csv\"").count(),
            1,
            "one workflow input for the path:\n{wdl}"
        );
        assert_eq!(
            wdl.matches("input_0 = shared_csv").count(),
            2,
            "passed to both calls:\n{wdl}"
        );
    }

    #[test]
    fn a_nested_output_gets_its_directory() {
        let wdl = generate_wdl(&workflow(
            "[rule.a]\noutput = [\"out/a.txt\"]\nshell = \"echo a > {output}\"\n",
        ))
        .expect("expressible");
        assert!(wdl.contains("mkdir -p out"), "{wdl}");
    }

    /// `cat a.txt` works in a run, where the file is in the project. A WDL
    /// engine puts an input elsewhere: without the link the task finds nothing.
    #[test]
    fn an_input_the_command_names_by_its_path_is_linked_there() {
        let wdl = generate_wdl(&workflow(
            "[rule.a]\ninput = [\"in/a.txt\", \"in/b.txt\"]\noutput = [\"c.txt\"]\n\
             shell = \"cat ./in/a.txt {input[1]} in/a.txt > {output}\"\n",
        ))
        .expect("expressible");
        assert_eq!(wdl.matches("ln -s ~{input_0} in/a.txt").count(), 1, "{wdl}");
        assert!(wdl.contains("mkdir -p in\n"), "{wdl}");
        assert!(!wdl.contains("ln -s ~{input_1}"), "{wdl}");

        let refused = refusals(
            "[rule.a]\ninput = [\"/data/a.txt\"]\noutput = [\"c.txt\"]\n\
             shell = \"cat /data/a.txt > {output}\"\n",
        );
        assert!(refused[0].contains("rule 'a'"), "{refused:?}");
        assert!(refused[0].contains("/data/a.txt"), "{refused:?}");
    }

    #[test]
    fn a_longer_path_is_not_a_mention_of_a_shorter_one() {
        for named in [
            "cat a.txt",
            "cat ./a.txt",
            "cat 'a.txt'; x",
            "a.txt",
            "see a.txt.",
        ] {
            assert!(mentions(named, "a.txt"), "{named}");
        }
        for other in [
            "cat out/a.txt",
            "cat data.txt",
            "cat a.txt.gz",
            "cat a.txt/b",
            "",
        ] {
            assert!(!mentions(other, "a.txt"), "{other}");
        }
    }

    #[test]
    fn a_keyword_rule_name_is_renamed_without_collision() {
        let wdl = generate_wdl(&workflow(
            "[rule.task]\noutput = [\"t.txt\"]\nshell = \"echo > {output}\"\n\
             [rule.task_]\noutput = [\"u.txt\"]\nshell = \"echo > {output}\"\n",
        ))
        .expect("expressible");
        assert!(wdl.contains("task task_ {"), "{wdl}");
        assert!(wdl.contains("task task__2 {"), "{wdl}");
    }

    #[test]
    fn shell_text_that_looks_like_a_placeholder_is_kept() {
        let wdl = generate_wdl(&workflow(
            "[rule.a]\noutput = [\"a.txt\"]\n\
             shell = \"awk '{print $1}' x | sed -E 's/a{1,3}/b/' > {output}; echo ${HOME}\"\n",
        ))
        .expect("expressible");
        assert!(wdl.contains("awk '{print $1}'"), "{wdl}");
        assert!(wdl.contains("a{1,3}"), "{wdl}");
        assert!(wdl.contains("${HOME}"), "{wdl}");
    }

    #[test]
    fn a_tilde_brace_in_shell_text_is_escaped() {
        let wdl = generate_wdl(&workflow(
            "[rule.a]\noutput = [\"a.txt\"]\nshell = \"echo '~{print $1}' >>> {output}\"\n",
        ))
        .expect("expressible");
        // The heredoc would end at `>>>` and read `~{` as a placeholder.
        assert!(wdl.contains("~{\"~\"}{print $1}"), "{wdl}");
        assert!(wdl.contains(">>~{\">\"}"), "{wdl}");
    }

    #[test]
    fn a_bare_brace_word_the_export_cannot_resolve_is_refused() {
        let reasons =
            refusals("[rule.a]\noutput = [\"a.txt\"]\nshell = \"echo {keep} > {output}\"\n");
        assert!(
            reasons
                .iter()
                .any(|r| r.contains("rule 'a'") && r.contains("{keep}")),
            "{reasons:?}"
        );
    }

    #[test]
    fn an_unmapped_placeholder_is_refused() {
        let reasons = refusals(
            "[rule.a]\noutput = [\"a.txt\"]\nshell = \"echo {params.n} > {output}\"\n\
             [rule.a.params]\nn = \"1\"\n",
        );
        assert!(
            reasons
                .iter()
                .any(|r| r.contains("rule 'a'") && r.contains("{params.n}")),
            "{reasons:?}"
        );
    }

    #[test]
    fn a_wildcard_and_a_run_block_are_refused_by_name() {
        let reasons = refusals(
            "[rule.w]\noutput = [\"{sample}.txt\"]\nshell = \"echo > {output}\"\n\
             [rule.r]\noutput = [\"r.txt\"]\nrun = \"print(1)\"\n",
        );
        assert!(
            reasons
                .iter()
                .any(|r| r.contains("rule 'w'") && r.contains("wildcard")),
            "{reasons:?}"
        );
        assert!(
            reasons
                .iter()
                .any(|r| r.contains("rule 'r'") && r.contains("run")),
            "{reasons:?}"
        );
    }

    #[test]
    fn a_conda_environment_is_refused() {
        let reasons = refusals(
            "[rule.a]\noutput = [\"a.txt\"]\nshell = \"echo > {output}\"\n\
             environment = { conda = \"envs/tools.yaml\" }\n",
        );
        assert!(
            reasons
                .iter()
                .any(|r| r.contains("rule 'a'") && r.contains("conda")),
            "{reasons:?}"
        );
    }

    #[test]
    fn mem_mb_keeps_its_unit() {
        let wdl = generate_wdl(&workflow(
            "[rule.a]\noutput = [\"a.txt\"]\nshell = \"echo > {output}\"\n\
             [rule.a.resources]\nmem_mb = 4000\n",
        ))
        .expect("expressible");
        assert!(wdl.contains("memory: \"4000 MiB\""), "{wdl}");
    }

    #[test]
    fn the_runtime_keeps_docker_cpu_and_memory() {
        let wdl = generate_wdl(&workflow(
            "[rule.a]\noutput = [\"a.txt\"]\nshell = \"echo -j {threads} > {output}\"\n\
             environment = { docker = \"img:1\" }\n\
             [rule.a.resources]\ncpu = 4\nmem = \"16G\"\ngpu = 1\ndisk = 100\n",
        ))
        .expect("expressible");
        assert!(wdl.contains("docker: \"img:1\""), "{wdl}");
        assert!(wdl.contains("cpu: 4"), "{wdl}");
        assert!(wdl.contains("memory: \"16 GiB\""), "{wdl}");
        assert!(wdl.contains("gpuCount: 1"), "{wdl}");
        assert!(wdl.contains("disks: \"local-disk 100 SSD\""), "{wdl}");
        assert!(
            wdl.contains("echo -j 4 >"),
            "the threads placeholder resolved:\n{wdl}"
        );
    }
}
