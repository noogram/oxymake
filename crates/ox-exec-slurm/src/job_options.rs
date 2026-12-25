//! The SLURM options of one job: computed once from the configuration and the
//! rule, then written to the job script and to the `slurmrestd` request from
//! the same values.
//!
//! `slurmrestd` does not read the `#SBATCH` lines of the script it is given
//! (it hands the script to the controller unchanged), so an option that only
//! the script carries is lost on that path. Both renderers below destructure
//! [`JobOptions`] field by field: a field the script writes and the request
//! does not would not compile.
//!
//! Not here: the job name, the log path and the nodes the run excludes. They
//! are not configuration and not a rule's resources, both paths already carry
//! them, and `omit_flags` must not be able to drop them.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::time::Duration;

use ox_core::model::ResourceValue;

use crate::error::SlurmError;
use crate::executor::SlurmConfig;

/// A single SLURM option, as `sbatch` spells it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SlurmDirective {
    /// The long option name, `--constraint` for instance.
    pub flag: String,
    /// Its value, unquoted.
    pub value: String,
}

impl std::fmt::Display for SlurmDirective {
    /// The `#SBATCH` line, with the value quoted so `sbatch` reads it back
    /// unchanged. See [`quote`].
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "#SBATCH {}={}", self.flag, quote(&self.value))
    }
}

/// Quote `value` for the right-hand side of a `#SBATCH` directive.
///
/// `sbatch` reads a directive line with `get_argument` (`src/sbatch/opt.c`):
/// an argument ends at unquoted whitespace or at an unescaped `#`, `"` and
/// `'` open a quoted run in which both are literal, and `\` escapes the next
/// character. Double quotes with `\` and `"` escaped therefore round-trip any
/// value that holds no line break — and a line break cannot be written at all,
/// since the reader splits the script on newlines first.
pub fn quote(value: &str) -> String {
    let needs_quotes = value.is_empty()
        || value
            .chars()
            .any(|c| c.is_whitespace() || c.is_control() || matches!(c, '#' | '"' | '\'' | '\\'));
    if !needs_quotes {
        return value.to_string();
    }
    let mut quoted = String::with_capacity(value.len() + 2);
    quoted.push('"');
    for c in value.chars() {
        if c == '"' || c == '\\' {
            quoted.push('\\');
        }
        quoted.push(c);
    }
    quoted.push('"');
    quoted
}

/// Every SLURM option one job is submitted with, whatever the path.
///
/// Built by [`compute`] from the configuration and then the rule, so that a
/// rule overrides the configuration — including `extra_flags`, which is
/// configuration as well.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct JobOptions {
    /// `--partition`.
    pub partition: Option<String>,
    /// `--account`.
    pub account: Option<String>,
    /// `--qos`.
    pub qos: Option<String>,
    /// `--constraint`.
    pub constraint: Option<String>,
    /// `--nodes`, a count or a range such as `1-4`.
    pub nodes: Option<String>,
    /// `--cpus-per-task`.
    pub cpus_per_task: Option<u32>,
    /// `--ntasks`.
    pub tasks: Option<u32>,
    /// `--ntasks-per-node`.
    pub tasks_per_node: Option<u32>,
    /// `--mem`, in megabytes.
    pub memory_per_node_mb: Option<u64>,
    /// `--mem-per-cpu`, in megabytes.
    pub memory_per_cpu_mb: Option<u64>,
    /// `--time`, in minutes.
    pub time_limit_minutes: Option<u64>,
    /// `--gpus`: a count for the whole job.
    pub gpus: Option<String>,
    /// `--gres`: a resource list per node, `gpu:2` for instance.
    pub gres: Option<String>,
    /// `--hint`. The REST path has no such field and sends what the hint
    /// means instead; only `nomultithread` can be expressed, so [`compute`]
    /// refuses any other value.
    pub hint: Option<String>,
    /// `extra_flags` entries with no option of their own here. The script
    /// carries them verbatim; `slurmrestd` cannot be told about them.
    pub unmapped_flags: Vec<String>,
}

/// What [`compute`] found: the options, and the resource keys left over.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ComputedOptions {
    /// The options of the job.
    pub options: JobOptions,
    /// Keys of the rule's `resources` that no SLURM option carries. A key
    /// only the local scheduler counts is legitimate; it is reported so that
    /// it is not mistaken for a request SLURM honours.
    pub unused_keys: Vec<String>,
}

/// Compute the options of one job.
///
/// `resources` is the rule's resource map, `timeout` its timeout, and
/// `config` the `[executor.slurm]` section. Configuration comes first, then
/// `extra_flags`, then the rule; the last writer wins, so a rule overrides
/// both. `omit_flags` is applied at the end, to the long option names.
///
/// # Errors
///
/// - `ResourceConflict` when `mem` and `mem_per_cpu` are both set, or when a
///   memory or time value cannot be read, or when a value holds a line break.
/// - `ResourceConflict` for a `hint` other than `nomultithread`, which
///   `slurmrestd` has no way to express.
pub fn compute(
    resources: &BTreeMap<String, ResourceValue>,
    timeout: Option<Duration>,
    config: &SlurmConfig,
) -> Result<ComputedOptions, SlurmError> {
    let mut options = JobOptions {
        partition: config.partition.clone(),
        account: config.account.clone(),
        qos: config.qos.clone(),
        ..JobOptions::default()
    };

    // `extra_flags` is configuration: a rule overrides it. Today sbatch kept
    // the last directive of the script, so the flag won (#70).
    for flag in &config.extra_flags {
        match split_flag(flag) {
            Some((name, value)) => set_option(&mut options, name, &value, flag)?,
            None => options.unmapped_flags.push(flag.clone()),
        }
    }

    let mut unused_keys = Vec::new();
    let mut has_mem = false;
    let mut has_mem_per_cpu = false;
    for (key, value) in resources {
        let text = resource_to_string(value);
        let flag = match key.as_str() {
            "cpu" | "cpus" | "cpus_per_task" => "--cpus-per-task",
            "mem" | "memory" => "--mem",
            // A bare number of megabytes; `--mem` reads a plain number as
            // megabytes as well, so the suffix is only for the reader.
            "mem_mb" => "--mem",
            "mem_per_cpu" => "--mem-per-cpu",
            "gpu" | "gpus" => "--gpus",
            "gres" => "--gres",
            "nodes" => "--nodes",
            "tasks" | "ntasks" => "--ntasks",
            "ntasks_per_node" => "--ntasks-per-node",
            "partition" => "--partition",
            "account" => "--account",
            "qos" => "--qos",
            "constraint" => "--constraint",
            "hint" => "--hint",
            "time" => "--time",
            // A resource SLURM does not use. It may still be a real one:
            // the local scheduler counts named tokens of its own.
            _ => {
                unused_keys.push(key.clone());
                continue;
            }
        };
        if flag == "--mem" {
            if has_mem {
                return Err(SlurmError::ResourceConflict(
                    "multiple memory resources (mem, memory, mem_mb) are mutually exclusive".into(),
                ));
            }
            has_mem = true;
        }
        if flag == "--mem-per-cpu" {
            has_mem_per_cpu = true;
        }
        set_option(&mut options, flag, &text, key)?;
    }

    if has_mem && has_mem_per_cpu {
        return Err(SlurmError::ResourceConflict(
            "--mem and --mem-per-cpu are mutually exclusive in SLURM".into(),
        ));
    }
    if options.memory_per_node_mb.is_some() && options.memory_per_cpu_mb.is_some() {
        return Err(SlurmError::ResourceConflict(
            "--mem and --mem-per-cpu are mutually exclusive in SLURM".into(),
        ));
    }

    // Without a time of its own, the job's timeout gives one, with a tenth
    // more. SLURM counts a limit in whole minutes, so the seconds round up.
    if options.time_limit_minutes.is_none()
        && let Some(t) = timeout
    {
        let secs = t.as_secs();
        options.time_limit_minutes = Some((secs + secs / 10).div_ceil(60).max(1));
    }

    for flag in &config.omit_flags {
        clear_option(&mut options, flag);
    }

    Ok(ComputedOptions {
        options,
        unused_keys,
    })
}

/// Split one `extra_flags` entry into a long option name and its value.
///
/// Accepts every spelling `sbatch` does — `-C x`, `-Cx`, `--constraint x`,
/// `--constraint=x`. Returns `None` for an entry with no option this module
/// carries, including one with no value at all (`--exclusive`): the script
/// keeps it verbatim.
fn split_flag(entry: &str) -> Option<(&'static str, String)> {
    let entry = entry.trim();
    let (name, value) = if let Some(rest) = entry.strip_prefix("--") {
        let end = rest.find(['=', ' ', '\t']).unwrap_or(rest.len());
        let (name, value) = rest.split_at(end);
        (
            format!("--{name}"),
            value.trim_start_matches(['=', ' ', '\t']).to_string(),
        )
    } else if entry.starts_with('-') && entry.len() > 1 && entry.is_char_boundary(2) {
        let (name, value) = entry.split_at(2);
        (
            name.to_string(),
            value.trim_start_matches(['=', ' ', '\t']).to_string(),
        )
    } else {
        return None;
    };
    if value.is_empty() {
        return None;
    }
    // One entry used to be one `#SBATCH` line, so it may hold several options
    // or a quoted value. Unwrap a value quoted as a whole, and leave anything
    // still holding a separator to the script, where it has always gone.
    let quoted = value.len() > 1
        && ((value.starts_with('"') && value.ends_with('"'))
            || (value.starts_with('\'') && value.ends_with('\'')));
    let value = if quoted {
        value[1..value.len() - 1].to_string()
    } else if value.contains([' ', '\t', '"', '\'']) {
        return None;
    } else {
        value
    };
    long_name(&name).map(|long| (long, value))
}

/// The long name of an option this module carries, short spelling included.
fn long_name(name: &str) -> Option<&'static str> {
    Some(match name {
        "-p" | "--partition" => "--partition",
        "-A" | "--account" => "--account",
        "-q" | "--qos" => "--qos",
        "-C" | "--constraint" => "--constraint",
        "-N" | "--nodes" => "--nodes",
        "-c" | "--cpus-per-task" => "--cpus-per-task",
        "-n" | "--ntasks" => "--ntasks",
        "--ntasks-per-node" => "--ntasks-per-node",
        "--mem" => "--mem",
        "--mem-per-cpu" => "--mem-per-cpu",
        "-G" | "--gpus" => "--gpus",
        "--gres" => "--gres",
        "--hint" => "--hint",
        "-t" | "--time" => "--time",
        _ => return None,
    })
}

/// Set the option `flag` names. `origin` names what asked for it, for the
/// error message: a resource key or an `extra_flags` entry.
fn set_option(
    options: &mut JobOptions,
    flag: &str,
    value: &str,
    origin: &str,
) -> Result<(), SlurmError> {
    if value.contains('\n') || value.contains('\r') {
        return Err(SlurmError::ResourceConflict(format!(
            "{origin}: a SLURM option cannot hold a line break"
        )));
    }
    match flag {
        "--partition" => options.partition = Some(value.to_string()),
        "--account" => options.account = Some(value.to_string()),
        "--qos" => options.qos = Some(value.to_string()),
        "--constraint" => options.constraint = Some(value.to_string()),
        "--nodes" => options.nodes = Some(value.to_string()),
        "--cpus-per-task" => options.cpus_per_task = Some(count(value, origin)?),
        "--ntasks" => options.tasks = Some(count(value, origin)?),
        "--ntasks-per-node" => options.tasks_per_node = Some(count(value, origin)?),
        "--mem" => options.memory_per_node_mb = Some(memory_mb(value, origin)?),
        "--mem-per-cpu" => options.memory_per_cpu_mb = Some(memory_mb(value, origin)?),
        "--gpus" => options.gpus = Some(value.to_string()),
        "--gres" => options.gres = Some(value.to_string()),
        "--time" => options.time_limit_minutes = Some(time_minutes(value, origin)?),
        "--hint" => {
            if value != "nomultithread" {
                return Err(SlurmError::ResourceConflict(format!(
                    "{origin}: hint = \"{value}\" cannot be submitted through slurmrestd, which \
                     has no hint field; only \"nomultithread\" can, as threads_per_core = 1"
                )));
            }
            options.hint = Some(value.to_string());
        }
        other => {
            return Err(SlurmError::ResourceConflict(format!(
                "{origin}: {other} is not an option this executor carries"
            )));
        }
    }
    Ok(())
}

/// Drop the option `flag` names, for `omit_flags`. An unknown name does
/// nothing: the configuration was checked when the file was read.
fn clear_option(options: &mut JobOptions, flag: &str) {
    match flag {
        "--partition" => options.partition = None,
        "--account" => options.account = None,
        "--qos" => options.qos = None,
        "--constraint" => options.constraint = None,
        "--nodes" => options.nodes = None,
        "--cpus-per-task" => options.cpus_per_task = None,
        "--ntasks" => options.tasks = None,
        "--ntasks-per-node" => options.tasks_per_node = None,
        "--mem" => options.memory_per_node_mb = None,
        "--mem-per-cpu" => options.memory_per_cpu_mb = None,
        "--gpus" => options.gpus = None,
        "--gres" => options.gres = None,
        "--time" => options.time_limit_minutes = None,
        "--hint" => options.hint = None,
        _ => {}
    }
    options
        .unmapped_flags
        .retain(|entry| !names_option(entry, flag));
}

/// Whether an `extra_flags` entry spells the option `flag` names.
fn names_option(entry: &str, flag: &str) -> bool {
    let entry = entry.trim();
    let name = entry.split(['=', ' ', '\t']).next().unwrap_or(entry);
    name == flag
}

/// A whole number of CPUs, tasks or nodes.
fn count(value: &str, origin: &str) -> Result<u32, SlurmError> {
    value.trim().parse::<u32>().map_err(|_| {
        SlurmError::ResourceConflict(format!("{origin}: {value:?} is not a whole number"))
    })
}

/// Read a memory size as megabytes.
///
/// A bare number is megabytes, as `--mem` reads it. The suffixes are those
/// `ox_core::resource` already accepts for the same declaration, so a value
/// that works for `--resource-budget` works here too: `K`, `M`, `G`, `T`,
/// their `B` and `iB` spellings, and `B` itself, in any case. A fraction is
/// allowed as long as it comes out whole in megabytes.
pub fn memory_mb(value: &str, origin: &str) -> Result<u64, SlurmError> {
    let text = value.trim();
    let refuse = || {
        SlurmError::ResourceConflict(format!(
            "{origin}: {value:?} is not a memory size SLURM reads (512M, 8G, 1.5G, 90)"
        ))
    };
    let upper = text.to_ascii_uppercase();
    const KIB: f64 = 1.0 / 1024.0;
    let mut digits = text;
    let mut per_mb = 1.0;
    for (suffix, factor) in [
        ("KIB", KIB),
        ("MIB", 1.0),
        ("GIB", 1024.0),
        ("TIB", 1024.0 * 1024.0),
        ("KB", KIB),
        ("MB", 1.0),
        ("GB", 1024.0),
        ("TB", 1024.0 * 1024.0),
        ("K", KIB),
        ("M", 1.0),
        ("G", 1024.0),
        ("T", 1024.0 * 1024.0),
        ("B", KIB / 1024.0),
    ] {
        if upper.ends_with(suffix) {
            digits = &text[..text.len() - suffix.len()];
            per_mb = factor;
            break;
        }
    }
    let amount: f64 = digits.trim().parse().map_err(|_| refuse())?;
    if !amount.is_finite() || amount < 0.0 {
        return Err(refuse());
    }
    let mb = amount * per_mb;
    if (mb.fract()).abs() > f64::EPSILON {
        return Err(SlurmError::ResourceConflict(format!(
            "{origin}: {value:?} is not a whole number of megabytes"
        )));
    }
    Ok(mb as u64)
}

/// Read a SLURM time limit as minutes. The accepted spellings are those of
/// `--time`: `minutes`, `minutes:seconds`, `hours:minutes:seconds`,
/// `days-hours`, `days-hours:minutes` and `days-hours:minutes:seconds`.
/// Seconds round up, as SLURM's own limit counts whole minutes.
pub fn time_minutes(value: &str, origin: &str) -> Result<u64, SlurmError> {
    let text = value.trim();
    let refuse = || {
        SlurmError::ResourceConflict(format!(
            "{origin}: {value:?} is not a time limit SLURM reads \
             (90, 4:00, 2:00:00, 1-00:00:00)"
        ))
    };
    let number = |s: &str| -> Result<u64, SlurmError> { s.parse::<u64>().map_err(|_| refuse()) };

    let (days, rest, dashed) = match text.split_once('-') {
        Some((d, rest)) => (number(d)?, rest, true),
        None => (0, text, false),
    };
    let parts: Vec<&str> = rest.split(':').collect();
    let (hours, minutes, seconds) = match (dashed, parts.as_slice()) {
        // days-hours
        (true, [h]) => (number(h)?, 0, 0),
        // minutes
        (false, [m]) => (0, number(m)?, 0),
        // days-hours:minutes
        (true, [h, m]) => (number(h)?, number(m)?, 0),
        // minutes:seconds
        (false, [m, s]) => (0, number(m)?, number(s)?),
        (_, [h, m, s]) => (number(h)?, number(m)?, number(s)?),
        _ => return Err(refuse()),
    };
    if seconds >= 60 && parts.len() > 1 {
        return Err(refuse());
    }
    let total = days * 24 * 60 + hours * 60 + minutes + seconds.div_ceil(60);
    if total == 0 {
        return Err(refuse());
    }
    Ok(total)
}

/// Write `minutes` the way `--time` reads it back: `HH:MM:00`, or
/// `D-HH:MM:00` past a day.
fn time_directive(minutes: u64) -> String {
    let days = minutes / (24 * 60);
    let hours = (minutes % (24 * 60)) / 60;
    let mins = minutes % 60;
    if days > 0 {
        format!("{days}-{hours:02}:{mins:02}:00")
    } else {
        format!("{hours:02}:{mins:02}:00")
    }
}

/// The value of `--gpus` as `tres_per_job`.
///
/// `sbatch` prefixes every element of the list with `gres/gpu:` (`xfmt_tres`,
/// `src/common/proc_args.c`), so `2` becomes `gres/gpu:2` and a typed request
/// `a100:2` becomes `gres/gpu:a100:2`.
fn gpus_tres(value: &str) -> String {
    let mut out = String::new();
    for (i, element) in value.split(',').enumerate() {
        if i > 0 {
            out.push(',');
        }
        let _ = write!(out, "gres/gpu:{element}");
    }
    out
}

/// The value of `--gres` as `tres_per_node`.
///
/// `sbatch` prefixes every element with `gres/` and does not double a prefix
/// already there (`gres_prepend_tres_type`, `src/interfaces/gres.c`), so
/// `gpu:2` becomes `gres/gpu:2`. `none` is left alone: the controller reads it
/// as "give the step no GRES" (`arg_set_gres`, `src/common/slurm_opt.c`).
fn gres_tres(value: &str) -> String {
    if value.eq_ignore_ascii_case("none") {
        return value.to_string();
    }
    let mut out = String::new();
    for (i, element) in value.split(',').enumerate() {
        if i > 0 {
            out.push(',');
        }
        if element.starts_with("gres/") {
            out.push_str(element);
        } else {
            let _ = write!(out, "gres/{element}");
        }
    }
    out
}

impl JobOptions {
    /// The `#SBATCH` directives of these options, in a fixed order.
    pub fn directives(&self) -> Vec<SlurmDirective> {
        let JobOptions {
            partition,
            account,
            qos,
            constraint,
            nodes,
            cpus_per_task,
            tasks,
            tasks_per_node,
            memory_per_node_mb,
            memory_per_cpu_mb,
            time_limit_minutes,
            gpus,
            gres,
            hint,
            unmapped_flags,
        } = self;

        let mut directives = Vec::new();
        let mut push = |flag: &str, value: String| {
            directives.push(SlurmDirective {
                flag: flag.to_string(),
                value,
            });
        };
        if let Some(v) = partition {
            push("--partition", v.clone());
        }
        if let Some(v) = account {
            push("--account", v.clone());
        }
        if let Some(v) = qos {
            push("--qos", v.clone());
        }
        if let Some(v) = constraint {
            push("--constraint", v.clone());
        }
        if let Some(v) = nodes {
            push("--nodes", v.clone());
        }
        if let Some(v) = cpus_per_task {
            push("--cpus-per-task", v.to_string());
        }
        if let Some(v) = tasks {
            push("--ntasks", v.to_string());
        }
        if let Some(v) = tasks_per_node {
            push("--ntasks-per-node", v.to_string());
        }
        if let Some(v) = memory_per_node_mb {
            push("--mem", format!("{v}M"));
        }
        if let Some(v) = memory_per_cpu_mb {
            push("--mem-per-cpu", format!("{v}M"));
        }
        if let Some(v) = gpus {
            push("--gpus", v.clone());
        }
        if let Some(v) = gres {
            push("--gres", v.clone());
        }
        if let Some(v) = hint {
            push("--hint", v.clone());
        }
        if let Some(v) = time_limit_minutes {
            push("--time", time_directive(*v));
        }
        // Not a directive of its own: an entry here names no option of this
        // struct, so `as_flags` writes it verbatim and nothing of the rule
        // can be overridden by it.
        let _unmapped: &Vec<String> = unmapped_flags;
        directives
    }

    /// The same options as `slurmrestd` fields. Destructured field by field,
    /// so an option the script writes cannot be forgotten here.
    pub fn apply(&self, job: &mut crate::slurm_rest::JobDescription) {
        let JobOptions {
            partition,
            account,
            qos,
            constraint,
            nodes,
            cpus_per_task,
            tasks,
            tasks_per_node,
            memory_per_node_mb,
            memory_per_cpu_mb,
            time_limit_minutes,
            gpus,
            gres,
            hint,
            // No field: the caller says so once per run (#70).
            unmapped_flags: _,
        } = self;

        job.partition = partition.clone();
        job.account = account.clone();
        job.qos = qos.clone();
        job.constraints = constraint.clone();
        job.nodes = nodes.clone();
        job.cpus_per_task = *cpus_per_task;
        job.tasks = *tasks;
        job.tasks_per_node = *tasks_per_node;
        job.memory_per_node = memory_per_node_mb.map(crate::slurm_rest::MemorySpec::megabytes);
        job.memory_per_cpu = memory_per_cpu_mb.map(crate::slurm_rest::MemorySpec::megabytes);
        job.time_limit = time_limit_minutes.map(crate::slurm_rest::TimeLimit::minutes);
        job.tres_per_job = gpus.as_deref().map(gpus_tres);
        job.tres_per_node = gres.as_deref().map(gres_tres);
        // `--hint=nomultithread` asks for one thread per core; `compute`
        // refuses every other hint, which has no REST field at all.
        job.threads_per_core = hint.as_ref().map(|_| 1);
    }

    /// The options as `sbatch` arguments: every directive of
    /// [`JobOptions::directives`], then the `extra_flags` entries this module
    /// carries no option for, verbatim — the script is all they reach. Used
    /// for the `#SBATCH` lines and for `ox run --dry-run`.
    pub fn as_flags(&self) -> Vec<String> {
        let mut flags: Vec<String> = self
            .directives()
            .iter()
            .map(|d| format!("{}={}", d.flag, quote(&d.value)))
            .collect();
        flags.extend(self.unmapped_flags.iter().cloned());
        flags
    }
}

fn resource_to_string(value: &ResourceValue) -> String {
    match value {
        ResourceValue::Int(n) => n.to_string(),
        ResourceValue::Float(f) => format!("{f}"),
        ResourceValue::Str(s) => s.clone(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn resources(pairs: &[(&str, ResourceValue)]) -> BTreeMap<String, ResourceValue> {
        pairs
            .iter()
            .map(|(k, v)| ((*k).to_string(), v.clone()))
            .collect()
    }

    fn options(
        pairs: &[(&str, ResourceValue)],
        config: &SlurmConfig,
    ) -> Result<ComputedOptions, SlurmError> {
        compute(&resources(pairs), None, config)
    }

    #[test]
    fn memory_sizes() {
        for (text, mb) in [
            ("512M", 512),
            ("8G", 8192),
            ("1.5G", 1536),
            ("90", 90),
            ("2048K", 2),
            ("1T", 1024 * 1024),
            // The spellings ox-core accepts for the same declaration.
            ("1GiB", 1024),
            ("512MB", 512),
            ("2097152B", 2),
            ("8g", 8192),
        ] {
            assert_eq!(memory_mb(text, "mem").unwrap(), mb, "{text}");
        }
        for bad in ["", "eight", "8Z", "1.5M", "-4G", "1B"] {
            assert!(memory_mb(bad, "mem").is_err(), "{bad} must be refused");
        }
    }

    #[test]
    fn time_limits() {
        for (text, minutes) in [
            ("90", 90),
            ("4:00", 4),
            ("4:30", 5),
            ("2:00:00", 120),
            ("0:05:00", 5),
            ("1-00:00:00", 1440),
            ("1-12", 2160),
            ("1-12:30", 2190),
            // The days are what a dash means, not a number that must be there.
            ("0-12:30", 750),
            ("0-0:0:30", 1),
        ] {
            assert_eq!(time_minutes(text, "time").unwrap(), minutes, "{text}");
        }
        for bad in ["", "soon", "1:2:3:4", "0", "2:90"] {
            assert!(time_minutes(bad, "time").is_err(), "{bad} must be refused");
        }
    }

    #[test]
    fn a_time_written_back_reads_the_same() {
        for minutes in [1u64, 4, 90, 120, 1440, 2190] {
            let written = time_directive(minutes);
            assert_eq!(
                time_minutes(&written, "time").unwrap(),
                minutes,
                "{minutes} written as {written}"
            );
        }
    }

    #[test]
    fn the_rule_wins_over_the_configuration_and_over_extra_flags() {
        let config = SlurmConfig {
            account: Some("site@cpu".into()),
            extra_flags: vec!["--constraint=generic".into()],
            ..SlurmConfig::default()
        };
        let computed = options(
            &[
                ("account", ResourceValue::Str("proj@h100".into())),
                ("constraint", ResourceValue::Str("h100".into())),
            ],
            &config,
        )
        .unwrap();
        assert_eq!(computed.options.account.as_deref(), Some("proj@h100"));
        assert_eq!(computed.options.constraint.as_deref(), Some("h100"));
        let flags = computed.options.as_flags();
        assert_eq!(
            flags
                .iter()
                .filter(|f| f.starts_with("--constraint"))
                .count(),
            1,
            "{flags:?}"
        );
    }

    #[test]
    fn every_spelling_of_an_extra_flag_is_the_same_option() {
        for spelling in [
            "-C generic",
            "-Cgeneric",
            "--constraint generic",
            "--constraint=generic",
        ] {
            let config = SlurmConfig {
                extra_flags: vec![spelling.into()],
                ..SlurmConfig::default()
            };
            let computed = options(&[], &config).unwrap();
            assert_eq!(
                computed.options.constraint.as_deref(),
                Some("generic"),
                "{spelling}"
            );
            assert!(computed.options.unmapped_flags.is_empty(), "{spelling}");
        }
    }

    /// An entry used to be one `#SBATCH` line and may hold several options or
    /// a quoted value. A quoted value is one argument and is read; anything
    /// else that still holds a separator keeps going to the script alone.
    #[test]
    fn an_extra_flag_holding_more_than_one_option_is_not_read() {
        let config = SlurmConfig {
            extra_flags: vec![
                "--constraint=a --exclusive".into(),
                "--comment=two words".into(),
            ],
            ..SlurmConfig::default()
        };
        let computed = options(&[], &config).unwrap();
        assert_eq!(computed.options.constraint, None);
        assert_eq!(
            computed.options.unmapped_flags,
            vec![
                "--constraint=a --exclusive".to_string(),
                "--comment=two words".to_string()
            ]
        );

        let config = SlurmConfig {
            extra_flags: vec!["--constraint=\"a&b\"".into()],
            ..SlurmConfig::default()
        };
        let computed = options(&[], &config).unwrap();
        assert_eq!(computed.options.constraint.as_deref(), Some("a&b"));
        assert!(computed.options.unmapped_flags.is_empty());
    }

    #[test]
    fn an_extra_flag_with_no_option_here_stays_in_the_script() {
        let config = SlurmConfig {
            extra_flags: vec!["--exclusive".into(), "--no-requeue".into()],
            ..SlurmConfig::default()
        };
        let computed = options(&[], &config).unwrap();
        assert_eq!(
            computed.options.unmapped_flags,
            vec!["--exclusive".to_string(), "--no-requeue".to_string()]
        );
        let flags = computed.options.as_flags();
        assert_eq!(
            flags,
            vec!["--exclusive".to_string(), "--no-requeue".to_string()],
            "a verbatim entry keeps its spelling and gains no empty value"
        );
    }

    #[test]
    fn a_resource_slurm_does_not_use_is_reported_not_dropped_in_silence() {
        let computed = options(
            &[
                ("cpu", ResourceValue::Int(2)),
                ("api_slots", ResourceValue::Int(1)),
            ],
            &SlurmConfig::default(),
        )
        .unwrap();
        assert_eq!(computed.unused_keys, vec!["api_slots".to_string()]);
        assert_eq!(computed.options.cpus_per_task, Some(2));
    }

    #[test]
    fn a_hint_slurmrestd_cannot_express_is_refused() {
        let error = options(
            &[("hint", ResourceValue::Str("compute_bound".into()))],
            &SlurmConfig::default(),
        )
        .unwrap_err()
        .to_string();
        assert!(error.contains("compute_bound"), "{error}");
        assert!(error.contains("nomultithread"), "{error}");
    }

    #[test]
    fn a_value_with_a_line_break_is_refused() {
        let error = options(
            &[("constraint", ResourceValue::Str("h100\n--uid=0".into()))],
            &SlurmConfig::default(),
        )
        .unwrap_err()
        .to_string();
        assert!(error.contains("line break"), "{error}");
    }

    #[test]
    fn memory_and_memory_per_cpu_stay_exclusive() {
        let error = options(
            &[
                ("mem", ResourceValue::Str("8G".into())),
                ("mem_per_cpu", ResourceValue::Str("2G".into())),
            ],
            &SlurmConfig::default(),
        )
        .unwrap_err()
        .to_string();
        assert!(error.contains("mutually exclusive"), "{error}");
    }

    #[test]
    fn omit_flags_drops_the_option_whatever_asked_for_it() {
        let config = SlurmConfig {
            extra_flags: vec!["--mem=4G".into()],
            omit_flags: vec!["--mem".into(), "--mem-per-cpu".into()],
            ..SlurmConfig::default()
        };
        let computed = options(
            &[
                ("mem_mb", ResourceValue::Int(512)),
                ("cpu", ResourceValue::Int(2)),
            ],
            &config,
        )
        .unwrap();
        assert_eq!(computed.options.memory_per_node_mb, None);
        assert_eq!(computed.options.cpus_per_task, Some(2));
        assert!(
            computed.unused_keys.is_empty(),
            "an omitted option is not an unused key: {:?}",
            computed.unused_keys
        );
    }

    #[test]
    fn a_quoted_value_reads_back_unchanged() {
        assert_eq!(quote("h100"), "h100");
        assert_eq!(quote("a b"), "\"a b\"");
        assert_eq!(quote("gpu#1"), "\"gpu#1\"");
        assert_eq!(quote("say \"x\""), "\"say \\\"x\\\"\"");
        assert_eq!(quote("back\\slash"), "\"back\\\\slash\"");
        assert_eq!(quote(""), "\"\"");
        // Only what the reader treats as a delimiter is quoted: a name in
        // another script is left as it is.
        assert_eq!(quote("ox_a\u{65e5}"), "ox_a\u{65e5}");
        assert_eq!(quote("tab\there"), "\"tab\there\"");
        assert_eq!(
            SlurmDirective {
                flag: "--constraint".into(),
                value: "a b".into(),
            }
            .to_string(),
            "#SBATCH --constraint=\"a b\""
        );
    }

    /// What `sbatch` itself sends, read on branch `slurm-25.11`: `xfmt_tres`
    /// for `--gpus`, `gres_prepend_tres_type` for `--gres`.
    #[test]
    fn gpus_and_gres_become_the_tres_lists_sbatch_sends() {
        assert_eq!(gpus_tres("2"), "gres/gpu:2");
        assert_eq!(gpus_tres("a100:2"), "gres/gpu:a100:2");
        assert_eq!(gpus_tres("2,4"), "gres/gpu:2,gres/gpu:4");
        assert_eq!(gres_tres("gpu:2"), "gres/gpu:2");
        assert_eq!(gres_tres("gpu:2,mps:100"), "gres/gpu:2,gres/mps:100");
        assert_eq!(gres_tres("gres/gpu:2"), "gres/gpu:2");
        assert_eq!(gres_tres("none"), "none");

        let mut job = crate::slurm_rest::JobDescription::default();
        let computed = options(
            &[
                ("gpu", ResourceValue::Int(2)),
                ("gres", ResourceValue::Str("gpu:2".into())),
            ],
            &SlurmConfig::default(),
        )
        .unwrap();
        computed.options.apply(&mut job);
        assert_eq!(job.tres_per_job.as_deref(), Some("gres/gpu:2"));
        assert_eq!(job.tres_per_node.as_deref(), Some("gres/gpu:2"));
    }

    #[test]
    fn the_timeout_gives_a_limit_in_whole_minutes() {
        let computed = compute(
            &BTreeMap::new(),
            Some(Duration::from_secs(3600)),
            &SlurmConfig::default(),
        )
        .unwrap();
        assert_eq!(computed.options.time_limit_minutes, Some(66));
        let computed = compute(
            &resources(&[("time", ResourceValue::Str("2:00:00".into()))]),
            Some(Duration::from_secs(60)),
            &SlurmConfig::default(),
        )
        .unwrap();
        assert_eq!(computed.options.time_limit_minutes, Some(120));
    }
}
