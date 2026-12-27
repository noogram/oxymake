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

use ox_core::model::{ResourceValue, Resume};

use crate::error::SlurmError;
use crate::executor::SlurmConfig;

/// A single SLURM option, as `sbatch` spells it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SlurmDirective {
    /// The long option name, `--constraint` for instance.
    pub flag: String,
    /// Its value, unquoted, or `None` for an option that takes none
    /// (`--requeue`).
    pub value: Option<String>,
}

impl std::fmt::Display for SlurmDirective {
    /// The `#SBATCH` line, with the value quoted so `sbatch` reads it back
    /// unchanged. See [`quote`].
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match &self.value {
            Some(value) => write!(f, "#SBATCH {}={}", self.flag, quote(value)),
            None => write!(f, "#SBATCH {}", self.flag),
        }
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
    /// `--time`, in minutes. `Some(0)` is no limit at all, which is what
    /// `--time=0`, `UNLIMITED` and `INFINITE` all mean to `sbatch`
    /// (`arg_set_time_limit`, `src/common/slurm_opt.c`).
    pub time_limit_minutes: Option<u64>,
    /// `--gpus`: a count for the whole job.
    pub gpus: Option<String>,
    /// `--gres`: a resource list per node, `gpu:2` for instance.
    pub gres: Option<String>,
    /// `--hint`. The script carries any value `sbatch` takes. The REST path
    /// has no such field and sends what the hint means instead; only
    /// `nomultithread` can be expressed, so [`compute`] refuses another value
    /// when, and only when, the run submits through `slurmrestd`.
    pub hint: Option<String>,
    /// `--requeue`, or `--no-requeue` for `false`: whether SLURM may put the
    /// job back in its queue — after a node failure, a preemption, or a
    /// `scontrol requeue` the job itself calls before its time limit.
    pub requeue: Option<bool>,
    /// `--open-mode`: `append`, so that an execution of a requeued job adds
    /// to the log of the earlier ones instead of truncating it.
    pub open_mode: Option<String>,
    /// `--signal`: the notice a job is given before its time limit.
    pub kill_warning: Option<KillWarning>,
    /// `--exclusive`: whether the job has the nodes it is given to itself.
    pub exclusive: Option<Exclusive>,
    /// The options of `extra_flags` this module carries no field for, each
    /// with the words that follow it, written so `sbatch` reads them back
    /// unchanged. The script carries them; `slurmrestd` cannot be told about
    /// them, and the run says so once.
    pub unmapped_flags: Vec<String>,
}

/// How a job shares the nodes it is given: what `--exclusive` asks for.
///
/// A site may require it — Jean Zay does for CUDA MPS — and it is charged as a
/// whole node, so it belongs to a rule and not to the whole workflow (#89).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Exclusive {
    /// `--exclusive`: no other job on the nodes of this one.
    Node,
    /// `--exclusive=user`: only another job of the same user.
    User,
    /// `--exclusive=mcs`: only another job of the same MCS label.
    Mcs,
    /// `--exclusive=topo`: only another job in the same place of the topology.
    Topo,
}

impl Exclusive {
    /// The value `sbatch` reads, and `None` for the bare option: `sbatch`
    /// takes a value only as `--exclusive=<value>`, so the word after a bare
    /// `--exclusive` is not its value.
    fn value(self) -> Option<&'static str> {
        match self {
            Self::Node => None,
            Self::User => Some("user"),
            Self::Mcs => Some("mcs"),
            Self::Topo => Some("topo"),
        }
    }

    /// The flag `slurmrestd` carries in the `shared` list of `JOB_DESC_MSG`,
    /// read in SLURM 25.11's `JOB_SHARED`
    /// (`src/plugins/data_parser/v0.0.44/parsers.c`).
    fn shared(self) -> &'static str {
        match self {
            Self::Node => "none",
            Self::User => "user",
            Self::Mcs => "mcs",
            Self::Topo => "topo",
        }
    }

    /// What a value asked for: the option, or `Some(None)` for `false`, which
    /// removes it. `None` for a value `--exclusive` does not take.
    fn read(value: &str) -> Option<Option<Self>> {
        Some(match value.trim() {
            // A bare `--exclusive` in `extra_flags` carries no value.
            "" | "true" => Some(Self::Node),
            "false" => None,
            "user" => Some(Self::User),
            "mcs" => Some(Self::Mcs),
            "topo" => Some(Self::Topo),
            _ => return None,
        })
    }
}

/// `--signal=[{R|B}:]<signal>[@<seconds>]`: what is signalled, with what, and
/// how long before the time limit.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KillWarning {
    /// `B:` — the batch shell alone, and not every process of the job. This
    /// is what the job script's relay needs, which tells the programs that
    /// have decided what to do with the signal (#72).
    pub batch_only: bool,
    /// `R:` — what `sbatch` documents as letting the job overlap a
    /// reservation that has `MaxStartDelay`. It combines with `B:`, as `RB:`,
    /// so it is a flag of its own and not the opposite of one, and its REST
    /// name is `RESERVATION_JOB`, beside `BATCH_JOB`.
    pub reservation: bool,
    /// The signal, as `sbatch` spells it: `USR1`.
    pub signal: String,
    /// How long before the limit, in seconds. SLURM may send it up to a
    /// minute earlier than asked.
    pub delay_secs: Option<u64>,
}

impl KillWarning {
    /// The value of `--signal`.
    fn value(&self) -> String {
        let mut flag = String::new();
        if self.reservation {
            flag.push('R');
        }
        if self.batch_only {
            flag.push('B');
        }
        if !flag.is_empty() {
            flag.push(':');
        }
        match self.delay_secs {
            Some(secs) => format!("{flag}{}@{secs}", self.signal),
            None => format!("{flag}{}", self.signal),
        }
    }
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
/// - `ResourceConflict` when a rule asks for `mem` and `mem_per_cpu` at once,
///   or when `extra_flags` does.
/// - `InvalidOption` when a value cannot be read, when it holds a line break,
///   and — only when `api_url` is set — for a `hint` other than
///   `nomultithread`, which `slurmrestd` has no way to express.
pub fn compute(
    resources: &BTreeMap<String, ResourceValue>,
    timeout: Option<Duration>,
    resume: Option<Resume>,
    config: &SlurmConfig,
) -> Result<ComputedOptions, SlurmError> {
    let mut options = JobOptions {
        partition: config.partition.clone(),
        account: config.account.clone(),
        qos: config.qos.clone(),
        ..JobOptions::default()
    };

    // `extra_flags` is configuration: a rule overrides it.
    for entry in &config.extra_flags {
        read_flags(entry, &mut options)?;
    }
    let config_mem = options.memory_per_node_mb.is_some();
    let config_mem_per_cpu = options.memory_per_cpu_mb.is_some();
    if config_mem && config_mem_per_cpu {
        return Err(SlurmError::ResourceConflict(
            "[executor.slurm] extra_flags ask for both --mem and --mem-per-cpu, which SLURM \
             cannot take together"
                .into(),
        ));
    }

    let mut unused_keys = Vec::new();
    let mut rule_mem = false;
    let mut rule_mem_per_cpu = false;
    for (key, value) in resources {
        let mut text = resource_to_string(value);
        let flag = match key.as_str() {
            "cpu" | "cpus" | "cpus_per_task" => "--cpus-per-task",
            "mem" | "memory" => "--mem",
            // A plain number of megabytes, which is what `--mem` reads a
            // plain number as.
            "mem_mb" => "--mem",
            // Gibibytes, a fraction allowed, as the format reference says.
            // Written as a suffixed size so one reader covers both keys.
            "mem_gb" => {
                text.push('G');
                "--mem"
            }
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
            "exclusive" => "--exclusive",
            // A resource SLURM does not use. It may still be a real one:
            // the local scheduler counts named tokens of its own.
            _ => {
                unused_keys.push(key.clone());
                continue;
            }
        };
        if flag == "--mem" {
            if rule_mem {
                return Err(SlurmError::ResourceConflict(
                    "multiple memory resources (mem, memory, mem_mb, mem_gb) are mutually \
                     exclusive"
                        .into(),
                ));
            }
            rule_mem = true;
        }
        if flag == "--mem-per-cpu" {
            rule_mem_per_cpu = true;
        }
        set_option(&mut options, flag, &text, key)?;
    }

    if rule_mem && rule_mem_per_cpu {
        return Err(SlurmError::ResourceConflict(
            "--mem and --mem-per-cpu are mutually exclusive in SLURM".into(),
        ));
    }
    // Across precedence levels there is no conflict: the memory a rule asks
    // for replaces the other spelling, as it replaces any other option the
    // configuration set.
    if rule_mem && config_mem_per_cpu {
        options.memory_per_cpu_mb = None;
    }
    if rule_mem_per_cpu && config_mem {
        options.memory_per_node_mb = None;
    }

    // Without a time of its own, the job's timeout gives one, with a tenth
    // more. SLURM counts a limit in whole minutes, so the seconds round up.
    if options.time_limit_minutes.is_none()
        && let Some(t) = timeout
    {
        let secs = t.as_secs();
        options.time_limit_minutes = Some((secs + secs / 10).div_ceil(60).max(1));
    }

    // What a rule's `resume` needs, before `omit_flags` so that a site which
    // drops one of them is an error rather than a job SLURM holds for hours.
    if let Some(resume) = resume {
        options.requeue = Some(true);
        options.open_mode = Some("append".into());
        options.kill_warning = Some(KillWarning {
            batch_only: true,
            reservation: options
                .kill_warning
                .as_ref()
                .is_some_and(|warning| warning.reservation),
            signal: "USR1".into(),
            delay_secs: Some(resume.notice.as_secs()),
        });
    }

    for flag in &config.omit_flags {
        clear_option(&mut options, flag);
    }
    if resume.is_some() {
        for (flag, missing) in [
            ("--requeue", options.requeue.is_none()),
            ("--open-mode", options.open_mode.is_none()),
            ("--signal", options.kill_warning.is_none()),
        ] {
            if missing {
                return Err(SlurmError::InvalidOption(format!(
                    "[executor.slurm] omit_flags drops {flag}, which a rule that declares \
                     `resume` needs: SLURM would never resume the job. Remove the entry, or \
                     the rule's `resume`"
                )));
            }
        }
    }

    // The hint is checked last: `slurmrestd` has no field for it, and
    // `omit_flags` may have dropped it already.
    if config.api_url.is_some()
        && let Some(hint) = &options.hint
        && hint != "nomultithread"
    {
        return Err(SlurmError::InvalidOption(format!(
            "hint = {hint:?} cannot be submitted through slurmrestd, which has no hint field; \
             only \"nomultithread\" can, as threads_per_core = 1"
        )));
    }

    Ok(ComputedOptions {
        options,
        unused_keys,
    })
}

/// Split one `extra_flags` entry into words, the way `sbatch` reads a
/// `#SBATCH` line (`get_argument`, `src/sbatch/opt.c`): a word ends at
/// unquoted whitespace, `"` and `'` open a quoted run in which the other
/// quote is literal, `\` escapes the next character, and an unescaped `#`
/// ends the line. A quote that is never closed is an error.
fn words(entry: &str) -> Result<Vec<String>, SlurmError> {
    let mut words = Vec::new();
    let mut word = String::new();
    let mut started = false;
    let mut quoted: Option<char> = None;
    let mut chars = entry.chars();
    while let Some(c) = chars.next() {
        match c {
            '\\' => {
                started = true;
                match chars.next() {
                    Some(next) => word.push(next),
                    None => {
                        return Err(SlurmError::InvalidOption(format!(
                            "[executor.slurm] extra_flags {entry:?}: it ends on a backslash"
                        )));
                    }
                }
            }
            '"' | '\'' if quoted.is_none() => {
                started = true;
                quoted = Some(c);
            }
            c if Some(c) == quoted => quoted = None,
            '#' if quoted.is_none() => break,
            c if c.is_whitespace() && quoted.is_none() => {
                if started {
                    words.push(std::mem::take(&mut word));
                    started = false;
                }
            }
            c => {
                started = true;
                word.push(c);
            }
        }
    }
    if quoted.is_some() {
        return Err(SlurmError::InvalidOption(format!(
            "[executor.slurm] extra_flags {entry:?}: a quote is never closed"
        )));
    }
    if started {
        words.push(word);
    }
    Ok(words)
}

/// Read one `extra_flags` entry into `options`.
///
/// The entry is split into words by [`words`], then walked as `getopt` walks
/// them: `--name=value`, `--name value`, `-Xvalue`, `-X value`. An option of
/// [`long_name`] is read wherever it stands, so a rule can override it. Any
/// other option keeps going to the script, together with the words that
/// follow it up to the next one, as a single `unmapped_flags` entry written
/// so `sbatch` reads it back unchanged.
fn read_flags(entry: &str, options: &mut JobOptions) -> Result<(), SlurmError> {
    let words = words(entry)?;
    let mut i = 0;
    while i < words.len() {
        let word = words[i].clone();
        i += 1;
        let (name, inline, long) = if word.starts_with("--") {
            match word.split_once('=') {
                Some((n, v)) => (n.to_string(), Some(v.to_string()), true),
                None => (word.clone(), None, true),
            }
        } else if word.starts_with('-') && word.chars().count() > 1 {
            let mut rest = word.chars();
            let name: String = rest.by_ref().take(2).collect();
            let value: String = rest.collect();
            let inline = (!value.is_empty()).then_some(value);
            (name, inline, false)
        } else {
            // Not an option at all. The script keeps it where it was.
            options.unmapped_flags.push(quote(&word));
            continue;
        };

        if let Some(flag) = long_name(&name) {
            // `--requeue`, `--no-requeue` and `--exclusive` take no value
            // from a following word: `sbatch` reads one only as `--name=value`.
            if matches!(flag, "--requeue" | "--no-requeue" | "--exclusive") {
                let origin = format!("[executor.slurm] extra_flags {entry:?}");
                set_option(
                    options,
                    flag,
                    inline.as_deref().unwrap_or_default(),
                    &origin,
                )?;
                continue;
            }
            let value = match inline {
                Some(value) => value,
                None => match words.get(i) {
                    Some(value) if !value.starts_with('-') => {
                        i += 1;
                        value.clone()
                    }
                    _ => {
                        return Err(SlurmError::InvalidOption(format!(
                            "[executor.slurm] extra_flags {entry:?}: {name} is given no value"
                        )));
                    }
                },
            };
            let origin = format!("[executor.slurm] extra_flags {entry:?}");
            set_option(options, flag, &value, &origin)?;
            continue;
        }

        // No option of this module: this one, and the words that follow it
        // up to the next option, go to the script as they stand.
        let mut kept = match &inline {
            Some(value) if long => format!("{name}={}", quote(value)),
            Some(value) => format!("{name}{}", quote(value)),
            None => quote(&word),
        };
        while let Some(next) = words.get(i) {
            if next.starts_with('-') {
                break;
            }
            kept.push(' ');
            kept.push_str(&quote(next));
            i += 1;
        }
        options.unmapped_flags.push(kept);
    }
    Ok(())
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
        "--requeue" => "--requeue",
        "--no-requeue" => "--no-requeue",
        "--open-mode" => "--open-mode",
        "--signal" => "--signal",
        "--exclusive" => "--exclusive",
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
        return Err(SlurmError::InvalidOption(format!(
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
        "--requeue" => options.requeue = Some(true),
        "--no-requeue" => options.requeue = Some(false),
        "--open-mode" => options.open_mode = Some(open_mode(value, origin)?),
        "--signal" => options.kill_warning = Some(kill_warning(value, origin)?),
        "--exclusive" => {
            options.exclusive = Exclusive::read(value).ok_or_else(|| {
                SlurmError::InvalidOption(format!(
                    "{origin}: {value:?} is not a value --exclusive takes; use true, false, \
                     \"user\", \"mcs\" or \"topo\""
                ))
            })?;
        }
        // Every value `sbatch` takes is written; `compute` refuses what
        // `slurmrestd` cannot be told, and only on that path.
        "--hint" => options.hint = Some(value.to_string()),
        other => {
            return Err(SlurmError::InvalidOption(format!(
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
        // Either spelling drops the option itself.
        "--requeue" | "--no-requeue" => options.requeue = None,
        "--open-mode" => options.open_mode = None,
        "--signal" => options.kill_warning = None,
        "--exclusive" => options.exclusive = None,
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
        SlurmError::InvalidOption(format!("{origin}: {value:?} is not a whole number"))
    })
}

/// Read a memory size as megabytes.
///
/// A bare number is megabytes, as `--mem` reads it. The suffixes are those
/// `ox_core::resource` already accepts for the same declaration, so a value
/// that works for `--resource-budget` works here too: `K`, `M`, `G`, `T`,
/// their `B` and `iB` spellings, and `B` itself, in any case.
///
/// What is not a whole number of megabytes is rounded up, as `sbatch` rounds
/// up a size in kibibytes (`str_to_mbytes`, `src/common/proc_args.c`): `512K`
/// asks for one megabyte, not for none. `0` is not rounded: on both paths it
/// keeps its meaning, all the memory of the node.
pub fn memory_mb(value: &str, origin: &str) -> Result<u64, SlurmError> {
    let text = value.trim();
    let refuse = || {
        SlurmError::InvalidOption(format!(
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
    let mb = (amount * per_mb).ceil();
    if mb > u64::MAX as f64 {
        return Err(refuse());
    }
    Ok(mb as u64)
}

/// Read a SLURM time limit as minutes, through the one reader every command
/// uses ([`ox_core::resource::time_limit_minutes`]), and name what asked for
/// a value it refuses.
pub fn time_minutes(value: &str, origin: &str) -> Result<u64, SlurmError> {
    ox_core::resource::time_limit_minutes(value).ok_or_else(|| {
        SlurmError::InvalidOption(format!(
            "{origin}: {value:?} is not a time limit SLURM reads \
             (90, 4:00, 2:00:00, 1-00:00:00, UNLIMITED)"
        ))
    })
}

/// Read `--open-mode`: `append` or `truncate`, the only two `sbatch` takes.
fn open_mode(value: &str, origin: &str) -> Result<String, SlurmError> {
    match value.trim().to_ascii_lowercase().as_str() {
        "append" | "a" => Ok("append".into()),
        "truncate" | "t" => Ok("truncate".into()),
        other => Err(SlurmError::InvalidOption(format!(
            "{origin}: {other:?} is not an open mode SLURM reads (append, truncate)"
        ))),
    }
}

/// Read `--signal=[{R|B}:]<signal>[@<seconds>]` as `sbatch` documents it: an
/// optional prefix of `R`, `B` or both, a signal by name or by number, and an
/// optional delay in seconds.
fn kill_warning(value: &str, origin: &str) -> Result<KillWarning, SlurmError> {
    let refuse = || {
        SlurmError::InvalidOption(format!(
            "{origin}: {value:?} is not a signal SLURM reads (USR1, B:USR1@300, 10@60)"
        ))
    };
    let text = value.trim();
    let (mut batch_only, mut reservation) = (false, false);
    let rest = match text.split_once(':') {
        Some((prefix, rest)) => {
            for flag in prefix.chars() {
                match flag.to_ascii_uppercase() {
                    'B' => batch_only = true,
                    'R' => reservation = true,
                    _ => return Err(refuse()),
                }
            }
            rest
        }
        None => text,
    };
    let (signal, delay) = match rest.split_once('@') {
        Some((signal, delay)) => (signal, Some(delay.parse::<u64>().map_err(|_| refuse())?)),
        None => (rest, None),
    };
    if signal.is_empty() {
        return Err(refuse());
    }
    if delay.is_some_and(|secs| secs > Resume::LONGEST_NOTICE_SECS) {
        return Err(SlurmError::InvalidOption(format!(
            "{origin}: {value:?} asks for a notice longer than the {} s SLURM takes",
            Resume::LONGEST_NOTICE_SECS
        )));
    }
    Ok(KillWarning {
        batch_only,
        reservation,
        signal: signal.to_ascii_uppercase(),
        delay_secs: delay,
    })
}

/// Write `minutes` the way `--time` reads it back: `HH:MM:00`, or
/// `D-HH:MM:00` past a day. Zero is no limit, written `UNLIMITED`.
fn time_directive(minutes: u64) -> String {
    if minutes == 0 {
        return "UNLIMITED".to_string();
    }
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
            requeue,
            open_mode,
            kill_warning,
            exclusive,
            unmapped_flags,
        } = self;

        let mut directives = Vec::new();
        let mut push = |flag: &str, value: Option<String>| {
            directives.push(SlurmDirective {
                flag: flag.to_string(),
                value,
            });
        };
        if let Some(v) = partition {
            push("--partition", Some(v.clone()));
        }
        if let Some(v) = account {
            push("--account", Some(v.clone()));
        }
        if let Some(v) = qos {
            push("--qos", Some(v.clone()));
        }
        if let Some(v) = constraint {
            push("--constraint", Some(v.clone()));
        }
        if let Some(v) = nodes {
            push("--nodes", Some(v.clone()));
        }
        if let Some(v) = cpus_per_task {
            push("--cpus-per-task", Some(v.to_string()));
        }
        if let Some(v) = tasks {
            push("--ntasks", Some(v.to_string()));
        }
        if let Some(v) = tasks_per_node {
            push("--ntasks-per-node", Some(v.to_string()));
        }
        if let Some(v) = memory_per_node_mb {
            push("--mem", Some(format!("{v}M")));
        }
        if let Some(v) = memory_per_cpu_mb {
            push("--mem-per-cpu", Some(format!("{v}M")));
        }
        if let Some(v) = gpus {
            push("--gpus", Some(v.clone()));
        }
        if let Some(v) = gres {
            push("--gres", Some(v.clone()));
        }
        if let Some(v) = hint {
            push("--hint", Some(v.clone()));
        }
        if let Some(v) = time_limit_minutes {
            push("--time", Some(time_directive(*v)));
        }
        // What a rule's `resume` asks for (#72). `--requeue` takes no value.
        if let Some(allowed) = requeue {
            push(
                if *allowed {
                    "--requeue"
                } else {
                    "--no-requeue"
                },
                None,
            );
        }
        if let Some(v) = open_mode {
            push("--open-mode", Some(v.clone()));
        }
        if let Some(v) = kill_warning {
            push("--signal", Some(v.value()));
        }
        // A node of the rule's own (#89). `--exclusive` carries a value only
        // as `--exclusive=<value>`.
        if let Some(v) = exclusive {
            push("--exclusive", v.value().map(str::to_string));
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
            requeue,
            open_mode,
            kill_warning,
            exclusive,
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
        // The parser reads `infinite` before the number, so a zero is no
        // limit on this path as well.
        job.time_limit = time_limit_minutes.map(|minutes| crate::slurm_rest::TimeLimit {
            set: true,
            infinite: minutes == 0,
            number: minutes,
        });
        // Read in SLURM 25.11's source for v0.0.44: `requeue`, `open_mode` as a
        // list of flag names, and the three fields of `--signal`.
        job.requeue = *requeue;
        job.open_mode = open_mode
            .as_deref()
            .map(|mode| vec![mode.to_ascii_uppercase()]);
        job.kill_warning_flags = kill_warning.as_ref().map(|warning| {
            let mut flags = Vec::new();
            if warning.batch_only {
                flags.push("BATCH_JOB".to_string());
            }
            if warning.reservation {
                flags.push("RESERVATION_JOB".to_string());
            }
            flags
        });
        job.kill_warning_signal = kill_warning.as_ref().map(|warning| warning.signal.clone());
        job.kill_warning_delay = kill_warning
            .as_ref()
            .and_then(|warning| warning.delay_secs)
            .map(crate::slurm_rest::Seconds::new);
        job.shared = exclusive.map(|how| vec![how.shared().to_string()]);
        job.tres_per_job = gpus.as_deref().map(gpus_tres);
        job.tres_per_node = gres.as_deref().map(gres_tres);
        // `--hint=nomultithread` asks for one thread per core. No other
        // hint has a field here, and `compute` refuses it before a run
        // reaches this path at all.
        job.threads_per_core = hint
            .as_deref()
            .and_then(|hint| (hint == "nomultithread").then_some(1));
    }

    /// The options as `sbatch` arguments: every directive of
    /// [`JobOptions::directives`], then [`JobOptions::unmapped_flags`] — the
    /// script is all those reach. Used for the `#SBATCH` lines and for
    /// `ox run --dry-run`.
    pub fn as_flags(&self) -> Vec<String> {
        let mut flags: Vec<String> = self
            .directives()
            .iter()
            .map(|d| match &d.value {
                Some(value) => format!("{}={}", d.flag, quote(value)),
                None => d.flag.clone(),
            })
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
        compute(&resources(pairs), None, None, config)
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
            // Rounded up, as `str_to_mbytes` rounds up a size in kibibytes.
            ("512K", 1),
            ("1.3G", 1332),
            ("1.5M", 2),
            ("512.5", 513),
            ("1B", 1),
            // Not rounded: all the memory of the node.
            ("0", 0),
        ] {
            assert_eq!(memory_mb(text, "mem").unwrap(), mb, "{text}");
        }
        for bad in ["", "eight", "8Z", "-4G"] {
            assert!(memory_mb(bad, "mem").is_err(), "{bad} must be refused");
        }
    }

    /// `mem_gb` is the key the format reference recommends, so it must reach
    /// SLURM and draw no warning (#70).
    #[test]
    fn mem_gb_asks_for_gibibytes() {
        let computed = options(
            &[("mem_gb", ResourceValue::Int(2))],
            &SlurmConfig::default(),
        )
        .unwrap();
        assert_eq!(computed.options.memory_per_node_mb, Some(2048));
        assert!(
            computed.unused_keys.is_empty(),
            "{:?}",
            computed.unused_keys
        );

        let computed = options(
            &[("mem_gb", ResourceValue::Float(1.5.into()))],
            &SlurmConfig::default(),
        )
        .unwrap();
        assert_eq!(computed.options.memory_per_node_mb, Some(1536));

        // It is one of the exclusive memory keys.
        let error = options(
            &[
                ("mem_gb", ResourceValue::Int(2)),
                ("mem", ResourceValue::Str("8G".into())),
            ],
            &SlurmConfig::default(),
        )
        .unwrap_err()
        .to_string();
        assert!(error.contains("mem_gb"), "{error}");
    }

    /// A rule asking for memory one way clears the other spelling the
    /// configuration used; only one level asking for both is a conflict.
    #[test]
    fn a_rule_replaces_the_memory_spelling_of_the_configuration() {
        let config = SlurmConfig {
            extra_flags: vec!["--mem-per-cpu=4G".into()],
            ..SlurmConfig::default()
        };
        let computed = options(&[("mem", ResourceValue::Str("8G".into()))], &config).unwrap();
        assert_eq!(computed.options.memory_per_node_mb, Some(8192));
        assert_eq!(computed.options.memory_per_cpu_mb, None);

        let config = SlurmConfig {
            extra_flags: vec!["--mem=16G".into()],
            ..SlurmConfig::default()
        };
        let computed =
            options(&[("mem_per_cpu", ResourceValue::Str("2G".into()))], &config).unwrap();
        assert_eq!(computed.options.memory_per_cpu_mb, Some(2048));
        assert_eq!(computed.options.memory_per_node_mb, None);

        // Both in the rule, and both in the configuration, still conflict.
        assert!(
            options(
                &[
                    ("mem", ResourceValue::Str("8G".into())),
                    ("mem_per_cpu", ResourceValue::Str("2G".into())),
                ],
                &SlurmConfig::default(),
            )
            .is_err()
        );
        let config = SlurmConfig {
            extra_flags: vec!["--mem=16G".into(), "--mem-per-cpu=2G".into()],
            ..SlurmConfig::default()
        };
        assert!(options(&[], &config).is_err());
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
            // The days are what a dash means, not a number that must be
            // there: `time_str2secs` in `src/common/parse_time.c` splits on
            // the dash before anything else.
            ("0-12:30", 750),
            ("0-12:00", 720),
            ("0-04:30", 270),
            ("0-0:0:30", 1),
        ] {
            assert_eq!(time_minutes(text, "time").unwrap(), minutes, "{text}");
        }
        // No limit at all, which is what `sbatch` makes of all three.
        for text in ["0", "UNLIMITED", "unlimited", "INFINITE", "infinite"] {
            assert_eq!(time_minutes(text, "time").unwrap(), 0, "{text}");
        }
        for bad in ["", "soon", "1:2:3:4", "2:90"] {
            // Refusing an option's value is not a resource conflict (#70).
            assert!(
                matches!(time_minutes(bad, "time"), Err(SlurmError::InvalidOption(_))),
                "{bad} must be refused as an invalid option"
            );
        }
    }

    /// A job with no time limit reaches `sbatch` and `slurmrestd` alike.
    #[test]
    fn no_time_limit_is_carried_on_both_paths() {
        let computed = options(
            &[("time", ResourceValue::Str("UNLIMITED".into()))],
            &SlurmConfig::default(),
        )
        .unwrap();
        assert_eq!(computed.options.time_limit_minutes, Some(0));
        let directive = computed
            .options
            .directives()
            .into_iter()
            .find(|d| d.flag == "--time")
            .expect("a --time directive");
        assert_eq!(directive.value.as_deref(), Some("UNLIMITED"));
        assert_eq!(directive.to_string(), "#SBATCH --time=UNLIMITED");

        let mut job = crate::slurm_rest::JobDescription::default();
        computed.options.apply(&mut job);
        let limit = job.time_limit.expect("a time_limit field");
        assert!(limit.set && limit.infinite, "{limit:?}");
        assert_eq!(limit.number, 0);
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

    /// A rule asks for a node of its own, and what `sbatch` and `slurmrestd`
    /// are then given. `sbatch` takes the value only as `--exclusive=<value>`,
    /// so the word after a bare `--exclusive` is not its value and a rule
    /// still overrides the configuration (#89).
    #[test]
    fn a_rule_asks_for_a_whole_node() {
        for (value, flag, shared) in [
            ("true", "--exclusive", "none"),
            ("user", "--exclusive=user", "user"),
            ("mcs", "--exclusive=mcs", "mcs"),
            ("topo", "--exclusive=topo", "topo"),
        ] {
            let computed = options(
                &[("exclusive", ResourceValue::Str(value.into()))],
                &SlurmConfig::default(),
            )
            .unwrap_or_else(|e| panic!("{value}: {e}"));
            assert!(computed.unused_keys.is_empty(), "{value}");
            assert_eq!(
                computed.options.as_flags(),
                vec![flag.to_string()],
                "{value}"
            );
            let mut job = crate::slurm_rest::JobDescription::default();
            computed.options.apply(&mut job);
            assert_eq!(job.shared, Some(vec![shared.to_string()]), "{value}");
        }

        // `false` removes the option the configuration set, and sends no field.
        let config = SlurmConfig {
            extra_flags: vec!["--exclusive".into()],
            ..SlurmConfig::default()
        };
        let computed = options(
            &[("exclusive", ResourceValue::Str("false".into()))],
            &config,
        )
        .unwrap();
        assert_eq!(computed.options.exclusive, None);
        assert!(computed.options.as_flags().is_empty());
        let mut job = crate::slurm_rest::JobDescription::default();
        computed.options.apply(&mut job);
        assert_eq!(job.shared, None);

        // The rule overrides the value the configuration set, and the option
        // that follows a bare `--exclusive` is read as an option of its own.
        let config = SlurmConfig {
            extra_flags: vec!["--exclusive --constraint h100".into()],
            ..SlurmConfig::default()
        };
        let computed =
            options(&[("exclusive", ResourceValue::Str("user".into()))], &config).unwrap();
        assert_eq!(computed.options.exclusive, Some(Exclusive::User));
        assert_eq!(computed.options.constraint.as_deref(), Some("h100"));

        // A value `--exclusive` does not take stops the command by name. The
        // format refuses it in a rule, so this is the `extra_flags` way in.
        let config = SlurmConfig {
            extra_flags: vec!["--exclusive=weekly".into()],
            ..SlurmConfig::default()
        };
        let error = options(&[], &config).unwrap_err().to_string();
        assert!(error.contains("--exclusive"), "{error}");
        assert!(error.contains("weekly"), "{error}");

        // `omit_flags` drops it, whoever asked for it.
        let config = SlurmConfig {
            omit_flags: vec!["--exclusive".into()],
            ..SlurmConfig::default()
        };
        let computed =
            options(&[("exclusive", ResourceValue::Str("true".into()))], &config).unwrap();
        assert_eq!(computed.options.exclusive, None);
        assert!(computed.options.as_flags().is_empty());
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

    /// An entry is one `#SBATCH` line: it is split into words the way
    /// `sbatch` splits them, and walked the way `getopt` walks them, so an
    /// option of the table is read wherever it stands and a rule overrides
    /// it. Nothing is left that this reader cannot take apart.
    #[test]
    fn an_extra_flag_entry_is_read_the_way_sbatch_reads_the_line() {
        let config = SlurmConfig {
            extra_flags: vec!["--constraint=a --contiguous".into()],
            ..SlurmConfig::default()
        };
        let computed = options(
            &[("constraint", ResourceValue::Str("h100".into()))],
            &config,
        )
        .unwrap();
        assert_eq!(
            computed.options.constraint.as_deref(),
            Some("h100"),
            "the rule wins over an option standing first in the entry"
        );
        assert_eq!(
            computed.options.unmapped_flags,
            vec!["--contiguous".to_string()]
        );

        // `sbatch` removes the quotes of a value quoted as a whole, so they
        // must not survive into the value here either.
        let config = SlurmConfig {
            extra_flags: vec![
                "--constraint=\"gpu&ssd\"".into(),
                "-C ssd".into(),
                "--comment=\"two words\" --contiguous".into(),
                "--time 4:00 # the rest is a comment".into(),
            ],
            ..SlurmConfig::default()
        };
        let computed = options(&[], &config).unwrap();
        assert_eq!(computed.options.constraint.as_deref(), Some("ssd"));
        assert_eq!(computed.options.time_limit_minutes, Some(4));
        assert_eq!(
            computed.options.unmapped_flags,
            vec![
                "--comment=\"two words\"".to_string(),
                "--contiguous".to_string()
            ],
            "a value with a space is written back quoted"
        );

        // A quote that is never closed cannot be read at all.
        let config = SlurmConfig {
            extra_flags: vec!["--constraint=\"gpu".into()],
            ..SlurmConfig::default()
        };
        let error = options(&[], &config).unwrap_err().to_string();
        assert!(error.contains("quote"), "{error}");

        // An option this module carries, with nothing to give it.
        let config = SlurmConfig {
            extra_flags: vec!["--constraint --contiguous".into()],
            ..SlurmConfig::default()
        };
        assert!(options(&[], &config).is_err());
    }

    #[test]
    fn an_extra_flag_with_no_option_here_stays_in_the_script() {
        let config = SlurmConfig {
            extra_flags: vec!["--contiguous".into(), "--no-kill".into()],
            ..SlurmConfig::default()
        };
        let computed = options(&[], &config).unwrap();
        assert_eq!(
            computed.options.unmapped_flags,
            vec!["--contiguous".to_string(), "--no-kill".to_string()]
        );
        let flags = computed.options.as_flags();
        assert_eq!(
            flags,
            vec!["--contiguous".to_string(), "--no-kill".to_string()],
            "a verbatim entry keeps its spelling and gains no empty value"
        );
    }

    /// The three options a rule's `resume` needs are options this module
    /// carries, so a site that spells one of them is read and not copied
    /// through, and a rule that declares `resume` wins over it (#72).
    #[test]
    fn the_options_of_a_resume_are_read_from_extra_flags_and_the_rule_wins() {
        let config = SlurmConfig {
            extra_flags: vec![
                "--no-requeue".into(),
                "--open-mode truncate".into(),
                "--signal=RB:TERM@120".into(),
            ],
            ..SlurmConfig::default()
        };
        let site = options(&[], &config).unwrap().options;
        assert!(site.unmapped_flags.is_empty(), "{:?}", site.unmapped_flags);
        assert_eq!(site.requeue, Some(false));
        assert_eq!(site.open_mode.as_deref(), Some("truncate"));
        assert_eq!(
            site.kill_warning,
            Some(KillWarning {
                batch_only: true,
                reservation: true,
                signal: "TERM".into(),
                delay_secs: Some(120),
            })
        );
        assert!(
            site.as_flags()
                .contains(&"--signal=RB:TERM@120".to_string())
        );

        let resume = Resume {
            attempts: 4,
            notice: Duration::from_secs(300),
        };
        let ruled = compute(
            &resources(&[("time", ResourceValue::Str("2:00:00".into()))]),
            None,
            Some(resume),
            &config,
        )
        .unwrap()
        .options;
        assert_eq!(ruled.requeue, Some(true));
        assert_eq!(ruled.open_mode.as_deref(), Some("append"));
        assert_eq!(
            ruled.kill_warning,
            Some(KillWarning {
                batch_only: true,
                // The site's own `R:` is kept: it is not ours to drop.
                reservation: true,
                signal: "USR1".into(),
                delay_secs: Some(300),
            })
        );
        let flags = ruled.as_flags();
        assert!(flags.contains(&"--requeue".to_string()), "{flags:?}");
        assert!(
            flags.contains(&"--open-mode=append".to_string()),
            "{flags:?}"
        );
        assert!(
            flags.contains(&"--signal=RB:USR1@300".to_string()),
            "{flags:?}"
        );
    }

    /// A `slurmrestd` submission carries the same three options as the script,
    /// in the fields the REST schema gives them (#72).
    #[test]
    fn a_resume_reaches_slurmrestd_as_its_own_fields() {
        let options = compute(
            &resources(&[("time", ResourceValue::Str("20:00:00".into()))]),
            None,
            Some(Resume {
                attempts: 10,
                notice: Resume::DEFAULT_NOTICE,
            }),
            &SlurmConfig::default(),
        )
        .unwrap()
        .options;
        let mut job = crate::slurm_rest::JobDescription::default();
        options.apply(&mut job);

        assert_eq!(job.requeue, Some(true));
        assert_eq!(
            job.open_mode.as_deref(),
            Some(["APPEND".to_string()].as_slice())
        );
        assert_eq!(
            job.kill_warning_flags.as_deref(),
            Some(["BATCH_JOB".to_string()].as_slice())
        );
        assert_eq!(job.kill_warning_signal.as_deref(), Some("USR1"));
        let delay = job
            .kill_warning_delay
            .as_ref()
            .expect("the notice has a delay");
        assert_eq!(
            (delay.set, delay.infinite, delay.number),
            (true, false, 300)
        );

        let body = serde_json::to_value(&job).unwrap();
        assert_eq!(body["requeue"], serde_json::json!(true));
        assert_eq!(body["open_mode"], serde_json::json!(["APPEND"]));
        assert_eq!(body["kill_warning_flags"], serde_json::json!(["BATCH_JOB"]));
        assert_eq!(body["kill_warning_signal"], serde_json::json!("USR1"));
        assert_eq!(body["kill_warning_delay"]["number"], serde_json::json!(300));
    }

    /// A site that drops one of them makes a `resume` rule impossible, and
    /// says so by name rather than submit a job SLURM would never resume.
    #[test]
    fn omitting_an_option_a_resume_needs_is_refused_by_name() {
        let config = SlurmConfig {
            omit_flags: vec!["--requeue".into()],
            ..SlurmConfig::default()
        };
        let error = compute(
            &resources(&[("time", ResourceValue::Str("2:00:00".into()))]),
            None,
            Some(Resume {
                attempts: 2,
                notice: Duration::from_secs(60),
            }),
            &config,
        )
        .unwrap_err()
        .to_string();
        assert!(error.contains("omit_flags drops --requeue"), "{error}");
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

    /// Every hint `sbatch` takes reaches the script. The REST path has no
    /// field for any but `nomultithread`, and only there is it refused.
    #[test]
    fn a_hint_is_refused_only_where_it_cannot_be_sent() {
        for hint in ["multithread", "compute_bound", "memory_bound"] {
            let computed = options(
                &[("hint", ResourceValue::Str(hint.into()))],
                &SlurmConfig::default(),
            )
            .unwrap();
            assert_eq!(computed.options.hint.as_deref(), Some(hint));
            assert!(
                computed
                    .options
                    .as_flags()
                    .contains(&format!("--hint={hint}")),
                "{hint}"
            );
            let mut job = crate::slurm_rest::JobDescription::default();
            computed.options.apply(&mut job);
            assert_eq!(job.threads_per_core, None, "{hint}");
        }

        let config = SlurmConfig {
            api_url: Some("http://slurmrestd".into()),
            ..SlurmConfig::default()
        };
        let error = options(
            &[("hint", ResourceValue::Str("compute_bound".into()))],
            &config,
        )
        .unwrap_err()
        .to_string();
        assert!(error.contains("compute_bound"), "{error}");
        assert!(error.contains("nomultithread"), "{error}");
        // The same run with the hint SLURM can be told goes through.
        assert!(
            options(
                &[("hint", ResourceValue::Str("nomultithread".into()))],
                &config
            )
            .is_ok()
        );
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
                value: Some("a b".into()),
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
            None,
            &SlurmConfig::default(),
        )
        .unwrap();
        assert_eq!(computed.options.time_limit_minutes, Some(66));
        let computed = compute(
            &resources(&[("time", ResourceValue::Str("2:00:00".into()))]),
            Some(Duration::from_secs(60)),
            None,
            &SlurmConfig::default(),
        )
        .unwrap();
        assert_eq!(computed.options.time_limit_minutes, Some(120));
    }
}
