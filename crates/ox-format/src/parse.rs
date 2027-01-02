//! TOML parser for Oxymakefile format.
//!
//! Reads an `Oxymakefile.toml` and produces a [`Workflow`] containing
//! parsed rules, gates, configuration, and metadata.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::time::Duration;

use serde::Deserialize;

use ox_core::error::ParseError;
use ox_core::model::{
    Backoff, CleanOutputs, EnvSpec, ErrorStrategy, ExecutionBlock, ExpandMode, GuardExpr,
    InputPattern, LogConfig, MaterializePolicy, OutputLifecycle, OutputPattern, PlatformScope,
    ReproducibilityClass, ResourceValue, Resume, Rule, RuleMeta, RuleName,
};
use ox_core::resource::canonicalize_resource_key;

// ---------------------------------------------------------------------------
// Public types
// ---------------------------------------------------------------------------

/// The default `format_version` used when an Oxymakefile omits the field.
///
/// Files written before `format_version` existed are treated as `"1"`.
/// See `STATUS.md` §2 for the migration policy.
pub const DEFAULT_FORMAT_VERSION: &str = "1";

/// A parsed workflow — rules + config + metadata.
#[derive(Debug, Clone)]
pub struct Workflow {
    /// Compatibility diagnostics for every legacy file in the include graph.
    pub warnings: Vec<String>,
    /// The `ox_version` declared at the top of the file.
    pub ox_version: Option<String>,
    /// The `format_version` declared at the top of the file.
    ///
    /// This versions the **Oxymakefile schema** independently of the
    /// `ox` binary version. Files without `format_version` are read as
    /// [`DEFAULT_FORMAT_VERSION`] (`"1"`). See `STATUS.md` §2 for the
    /// stability contract and migration policy.
    pub format_version: String,
    /// Config section key-value pairs (used for wildcard expansion).
    pub config: BTreeMap<String, ConfigValue>,
    /// Parsed rules.
    pub rules: Vec<Rule>,
    /// Parsed gates (human-in-the-loop checkpoints).
    pub gates: Vec<Gate>,
    /// Include directives (paths to other Oxymakefiles).
    pub includes: Vec<PathBuf>,
    /// Global default environment for all rules.
    pub global_environment: Option<EnvSpec>,
    /// Workflow-level environment variables, merged into each rule.
    pub global_env: BTreeMap<String, String>,
    /// Named profiles — bundles of CLI flag overrides.
    pub profiles: BTreeMap<String, Profile>,
    /// Executor-specific configuration from `[executor.*]` sections.
    pub executor_config: ExecutorConfig,
    /// Named resource bundles available to rules in this workflow.
    pub resource_classes: BTreeMap<String, BTreeMap<String, ResourceValue>>,
    /// Definition origins retained for include-graph diagnostics.
    #[doc(hidden)]
    pub resource_class_origins: BTreeMap<String, PathBuf>,
    /// Rule-to-class references retained after effective resources are resolved.
    #[doc(hidden)]
    pub rule_resource_classes: BTreeMap<String, String>,
    /// The file each rule is written in, and the schema that file declares.
    /// A rule of an included file is named by that file, and keeps its own
    /// schema: a schema 1 include still only warns (#107).
    #[doc(hidden)]
    pub rule_origins: BTreeMap<String, RuleOrigin>,
    /// Mistakes in a `when` that the parser found and could not keep in the
    /// [`GuardExpr`]: an element of `values` that is not a string is dropped
    /// before the rule exists (#107).
    #[doc(hidden)]
    pub guard_defects: Vec<crate::guards::Defect>,
}

/// Where a rule is written, for the messages about it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RuleOrigin {
    /// The file that declares the rule.
    pub file: PathBuf,
    /// The `format_version` that file declares.
    pub format_version: String,
}

impl Workflow {
    /// The file the named rule is written in — empty when the rule has no
    /// recorded origin (a workflow built in memory).
    pub fn rule_file(&self, rule: &str) -> PathBuf {
        self.rule_origins
            .get(rule)
            .map(|origin| origin.file.clone())
            .unwrap_or_default()
    }

    /// The schema of the file the named rule is written in, which decides
    /// whether a defect refuses the file or only warns.
    pub fn rule_format_version(&self, rule: &str) -> &str {
        self.rule_origins
            .get(rule)
            .map(|origin| origin.format_version.as_str())
            .unwrap_or(&self.format_version)
    }
}

/// Executor-specific configuration sections from the Oxymakefile.
///
/// ```toml
/// [executor.slurm]
/// api_url = "http://localhost:6820"
/// token_cmd = "scontrol token lifespan=3600"
/// partition = "gpu"
/// ```
#[derive(Debug, Clone, Default, PartialEq)]
pub struct ExecutorConfig {
    /// SLURM executor configuration from `[executor.slurm]`.
    pub slurm: Option<SlurmExecutorToml>,
}

/// SLURM executor configuration from `[executor.slurm]`.
///
/// When present, `ox run --executor slurm` reads defaults from here
/// instead of requiring CLI flags or environment variables.
///
/// Mode auto-detection: if `api_url` is set → REST mode, otherwise → CLI mode.
#[derive(Debug, Clone, PartialEq)]
pub struct SlurmExecutorToml {
    /// Parsed and then dropped: the executor has no mode of its own.
    pub mode: Option<String>,
    /// slurmrestd API URL (e.g., `http://localhost:6820`).
    /// Setting this selects REST mode, with or without `mode`.
    pub api_url: Option<String>,
    /// Command to execute to obtain a JWT token before each submission.
    /// The command's stdout (trimmed) is used as the token value.
    /// Example: `"scontrol token lifespan=3600"` or `"gcloud auth print-access-token"`.
    pub token_cmd: Option<String>,
    /// Default SLURM partition.
    pub partition: Option<String>,
    /// Default SLURM account.
    pub account: Option<String>,
    /// Default QoS.
    pub qos: Option<String>,
    /// Base staging directory for job scripts/logs.
    pub staging_dir: Option<String>,
    /// Extra sbatch flags passed through verbatim.
    pub extra_flags: Vec<String>,
    /// SLURM options this site refuses, never sent on either submission
    /// path. Long option names, as in `["--mem", "--mem-per-cpu"]`.
    pub omit_flags: Vec<String>,
    /// Shortest time, in seconds, between two questions one `ox` process asks
    /// SLURM about the jobs of a run.
    pub poll_interval: Option<u64>,
    /// `[executor.slurm.job_array]`.
    pub job_array: Option<SlurmJobArrayToml>,
}

/// `[executor.slurm.job_array]`: how a sweep of one rule reaches SLURM.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SlurmJobArrayToml {
    /// Whether the instances of one rule are submitted as one job array.
    /// Absent is on.
    pub enabled: Option<bool>,
    /// How many tasks of one array may run at once (`--array=0-N%max`).
    pub max_concurrent: Option<u32>,
}

/// The `[executor.slurm]` keys the guide once documented and the executor
/// never read, with what replaces each. A workflow in format 1 is warned
/// about them; format 2 refuses them by name.
pub(crate) const REPLACED_SLURM_KEYS: [(&str, &str); 3] = [
    ("max_submit", "job_array.max_concurrent"),
    ("poll_interval_min", "poll_interval"),
    ("poll_interval_max", "poll_interval"),
];

/// A named profile — a bundle of CLI-equivalent flag overrides.
///
/// Profiles are defined in the Oxymakefile under `[profile.NAME]`:
/// ```toml
/// [profile.ci]
/// cache_validation = "hash"
/// jobs = 4
///
/// [profile.dev]
/// cache_validation = "mtime"
/// jobs = 1
/// verbose = true
/// ```
///
/// Usage: `ox run --profile ci`
#[derive(Debug, Clone, PartialEq)]
pub struct Profile {
    /// Maximum concurrent jobs (`-j`).
    pub jobs: Option<usize>,
    /// Cache validation strategy (`--cache-validation`).
    pub cache_validation: Option<String>,
    /// Verbose output level (bool = 1, integer = exact level).
    pub verbose: Option<u8>,
    /// Executor backend (`--executor`).
    pub executor: Option<String>,
    /// Disable the content-addressable cache (`--no-cache`).
    pub no_cache: Option<bool>,
    /// Continue on independent branches after failure (`-k`).
    pub keep_going: Option<bool>,
    /// SLURM partition.
    pub partition: Option<String>,
    /// SLURM account.
    pub account: Option<String>,
    /// SLURM QoS.
    pub qos: Option<String>,
    /// Open dashboard in browser after DAG submission (`--open-dashboard`).
    pub open_dashboard: Option<bool>,
    /// Skip Ray live-node feasibility inspection (`--ray-allow-pending`).
    pub ray_allow_pending: Option<bool>,
    /// Config overrides (equivalent to `--set KEY=VALUE`).
    pub set: BTreeMap<String, String>,
}

/// A configuration value — either a list of strings, a file source, or a scalar.
#[derive(Debug, Clone, PartialEq)]
pub enum ConfigValue {
    /// A list of string values, e.g. `samples = ["A", "B", "C"]`.
    List(Vec<String>),
    /// A file-based config source, e.g. `{ source = "file.csv", key = "column" }`.
    /// If `columns` is set, multiple columns create multiple config lists.
    FileSource {
        source: PathBuf,
        key: String,
        columns: Vec<String>,
    },
    /// A scalar string value.
    Scalar(String),
}

/// A gate definition — a human-in-the-loop checkpoint in the workflow.
#[derive(Debug, Clone, PartialEq)]
pub struct Gate {
    /// Gate name.
    pub name: String,
    /// Rules that must complete before this gate.
    pub after: Vec<String>,
    /// Rules that are blocked until this gate is approved.
    pub before: Vec<String>,
    /// Human-readable message displayed when the gate is reached.
    pub message: String,
}

// ---------------------------------------------------------------------------
// Serde intermediate types
// ---------------------------------------------------------------------------

/// Top-level TOML structure.
#[derive(Debug, Deserialize)]
struct RawOxymakefile {
    ox_version: Option<String>,
    /// Schema version of the Oxymakefile itself (independent of `ox_version`,
    /// which is the binary version). Optional today; missing values default
    /// to [`DEFAULT_FORMAT_VERSION`].
    format_version: Option<String>,
    #[serde(default)]
    config: BTreeMap<String, toml::Value>,
    #[serde(default)]
    rule: BTreeMap<String, RawRule>,
    #[serde(default)]
    gate: BTreeMap<String, RawGate>,
    #[serde(default)]
    profile: BTreeMap<String, RawProfile>,
    #[serde(default)]
    include: Vec<String>,
    /// Global default environment for all rules.
    #[serde(default)]
    environment: Option<BTreeMap<String, String>>,
    /// Environment variables inherited by every rule in this file.
    #[serde(default)]
    env: Option<toml::Value>,
    /// Executor-specific configuration sections.
    #[serde(default)]
    executor: Option<RawExecutorTable>,
    resource_classes: Option<toml::Value>,
}

/// Raw `[executor]` table containing per-backend sub-tables.
#[derive(Debug, Deserialize, Default)]
struct RawExecutorTable {
    #[serde(default)]
    slurm: Option<RawSlurmExecutor>,
}

/// Raw `[executor.slurm]` section as it appears in TOML.
#[derive(Debug, Deserialize)]
struct RawSlurmExecutor {
    mode: Option<String>,
    api_url: Option<String>,
    token_cmd: Option<String>,
    partition: Option<String>,
    account: Option<String>,
    qos: Option<String>,
    staging_dir: Option<String>,
    #[serde(default)]
    extra_flags: Vec<String>,
    #[serde(default)]
    omit_flags: Vec<String>,
    poll_interval: Option<toml::Value>,
    job_array: Option<RawJobArray>,
    // Read only to say what replaces them; see `REPLACED_SLURM_KEYS`.
    max_submit: Option<toml::Value>,
    poll_interval_min: Option<toml::Value>,
    poll_interval_max: Option<toml::Value>,
}

/// A raw `[executor.slurm.job_array]` as it appears in TOML.
#[derive(Debug, Deserialize)]
struct RawJobArray {
    enabled: Option<bool>,
    max_concurrent: Option<toml::Value>,
}

/// A raw profile as it appears in TOML.
#[derive(Debug, Deserialize)]
struct RawProfile {
    jobs: Option<usize>,
    cache_validation: Option<String>,
    verbose: Option<toml::Value>,
    executor: Option<String>,
    no_cache: Option<bool>,
    keep_going: Option<bool>,
    partition: Option<String>,
    account: Option<String>,
    qos: Option<String>,
    open_dashboard: Option<bool>,
    ray_allow_pending: Option<bool>,
    #[serde(default)]
    set: BTreeMap<String, String>,
}

/// A raw rule as it appears in TOML, before validation.
#[derive(Debug, Deserialize)]
struct RawRule {
    #[serde(default)]
    input: Option<toml::Value>,
    #[serde(default)]
    output: Option<toml::Value>,

    // Execution modes (at most one should be present)
    shell: Option<String>,
    run: Option<String>,
    script: Option<String>,
    call: Option<String>,
    lang: Option<String>,

    // Optional fields
    #[serde(default)]
    tags: BTreeMap<String, String>,
    #[serde(default)]
    resources: BTreeMap<String, toml::Value>,
    resource_class: Option<toml::Value>,
    #[serde(default)]
    environment: Option<BTreeMap<String, String>>,
    #[serde(default)]
    env: Option<toml::Value>,
    when: Option<toml::Value>,
    expand: Option<String>,
    error_strategy: Option<toml::Value>,
    timeout: Option<String>,
    executor: Option<String>,
    priority: Option<u32>,
    description: Option<String>,
    benchmark: Option<String>,
    retries: Option<u32>,
    resume: Option<RawResume>,

    #[serde(default)]
    wildcard_constraints: BTreeMap<String, String>,

    // Params (named parameters)
    #[serde(default)]
    params: BTreeMap<String, toml::Value>,

    // Parameter files tracked as cache inputs
    #[serde(default)]
    param_files: Vec<String>,

    // Log config
    #[serde(default)]
    log: Option<RawLogConfig>,

    // Shell executable override (e.g., "/bin/sh", "/usr/bin/zsh")
    shell_executable: Option<String>,

    // Reproducibility classification for outputs
    reproducibility: Option<String>,
    clean_outputs: Option<String>,
    cache_platform: Option<String>,

    // 1-based line in the source file (Snakefile, .wdl) when this Oxymakefile
    // was produced by `ox translate`. Surfaced by ox-plan errors so failures
    // can cite the original source location.
    source_line: Option<usize>,
}

/// `resume = { attempts = 10, notice = "5m" }`. `attempts` is mandatory, so
/// serde refuses a table without it and names the field.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawResume {
    attempts: u32,
    notice: Option<String>,
}

#[derive(Debug, Deserialize)]
struct RawLogConfig {
    stdout: Option<String>,
    stderr: Option<String>,
}

#[derive(Debug, Deserialize)]
struct RawGate {
    #[serde(default)]
    after: Vec<String>,
    #[serde(default)]
    before: Vec<String>,
    #[serde(default)]
    message: String,
}

// ---------------------------------------------------------------------------
// Tilde expansion
// ---------------------------------------------------------------------------

/// Expand a leading `~` or `~/` in a path string to the user's home directory.
///
/// - `~/foo` → `/home/user/foo`
/// - `~` → `/home/user`
/// - Paths not starting with `~` are returned unchanged.
/// - If `HOME` is not set, the path is returned unchanged.
pub(crate) fn expand_tilde(path: &str) -> String {
    if path == "~" {
        std::env::var("HOME").unwrap_or_else(|_| path.to_string())
    } else if let Some(rest) = path.strip_prefix("~/") {
        match std::env::var("HOME") {
            Ok(home) => format!("{home}/{rest}"),
            Err(_) => path.to_string(),
        }
    } else {
        path.to_string()
    }
}

/// Expand tildes in a [`PathBuf`] if the path starts with `~`.
fn expand_tilde_path(p: &PathBuf) -> PathBuf {
    let s = p.to_string_lossy();
    if s.starts_with('~') {
        PathBuf::from(expand_tilde(&s))
    } else {
        p.clone()
    }
}

// ---------------------------------------------------------------------------
// Public API
// ---------------------------------------------------------------------------

/// Parse an Oxymakefile from a TOML string.
///
/// `include` directives are expanded transitively: rules, config keys, and
/// gates from each included file are merged into the returned [`Workflow`].
/// The including file wins on config-key conflicts; a duplicate rule name
/// is an error, as are missing files and include cycles (H29).
pub fn parse_workflow(content: &str, file_path: &Path) -> Result<Workflow, ParseError> {
    let sources = crate::schema::collect_sources(content, file_path)?;
    parse_sources(content, file_path, &sources)
}

pub(crate) fn parse_sources(
    content: &str,
    file_path: &Path,
    sources: &BTreeMap<PathBuf, String>,
) -> Result<Workflow, ParseError> {
    // Seed cycle detection with the root file. Canonicalization may fail
    // for in-memory parses (tests pass paths that don't exist) — fall back
    // to the literal path; includes themselves must exist on disk.
    let root_id = file_path
        .canonicalize()
        .unwrap_or_else(|_| file_path.to_path_buf());
    let mut visited = vec![root_id];
    let mut workflow = parse_workflow_inner(content, file_path, &mut visited, sources)?;
    resolve_resource_classes(&mut workflow)?;
    check_resume_against_time(&workflow)?;
    Ok(workflow)
}

fn parse_workflow_inner(
    content: &str,
    file_path: &Path,
    visited: &mut Vec<PathBuf>,
    sources: &BTreeMap<PathBuf, String>,
) -> Result<Workflow, ParseError> {
    let raw: RawOxymakefile = toml::from_str(content).map_err(|e| ParseError::Toml {
        file: file_path.to_path_buf(),
        message: e.to_string(),
    })?;

    let format_version = raw
        .format_version
        .clone()
        .unwrap_or_else(|| DEFAULT_FORMAT_VERSION.to_string());

    let mut config = parse_config(&raw.config);

    // Resolve file-based config sources (read_csv/read_tsv at parse time).
    let base_dir = file_path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    resolve_file_sources(&mut config, base_dir)?;

    // Parse global environment default.
    let global_environment = parse_environment(&raw.environment, "[environment]")?;
    let global_env = parse_env_vars(&raw.env, "[env]", format_version == "2", file_path)?;

    let mut rules = Vec::new();
    let mut rule_resource_classes = BTreeMap::new();
    let mut rule_origins = BTreeMap::new();
    let mut guard_defects = Vec::new();
    for (name, raw_rule) in &raw.rule {
        if format_version == "2" {
            validate_resource_aliases(
                &raw_rule.resources,
                &format!("rule.{name}.resources"),
                file_path,
            )?;
            if let Some(class) = &raw_rule.resource_class {
                let class = class.as_str().ok_or_else(|| ParseError::InvalidField {
                    field: format!("rule.{name}.resource_class"),
                    reason: "expected a resource class name as a string".into(),
                })?;
                rule_resource_classes.insert(name.clone(), class.to_owned());
            }
        }
        let mut rule = parse_rule(
            name,
            raw_rule,
            file_path,
            &format_version,
            &mut guard_defects,
        )?;
        rule_origins.insert(
            name.clone(),
            RuleOrigin {
                file: file_path.to_path_buf(),
                format_version: format_version.clone(),
            },
        );
        // Inherit global environment if rule doesn't specify one.
        if rule.environment.is_none() {
            rule.environment = global_environment.clone();
        }
        let mut env = global_env.clone();
        env.extend(rule.env);
        rule.env = env;
        rules.push(rule);
    }

    let gates = raw
        .gate
        .into_iter()
        .map(|(name, g)| Gate {
            name,
            after: g.after,
            before: g.before,
            message: g.message,
        })
        .collect();

    let profiles = parse_profiles(raw.profile);
    let (executor_config, replaced_keys) = parse_executor_config(raw.executor)?;

    let includes: Vec<PathBuf> = raw
        .include
        .into_iter()
        .map(|s| PathBuf::from(expand_tilde(&s)))
        .collect();

    // Expand ~ in config values.
    for cv in config.values_mut() {
        match cv {
            ConfigValue::Scalar(s) => *s = expand_tilde(s),
            ConfigValue::List(items) => {
                for item in items.iter_mut() {
                    *item = expand_tilde(item);
                }
            }
            ConfigValue::FileSource { source, .. } => {
                *source = expand_tilde_path(source);
            }
        }
    }

    // Expand ~ in rule paths.
    for rule in &mut rules {
        for inp in &mut rule.inputs {
            inp.pattern = expand_tilde(&inp.pattern).into();
        }
        for out in &mut rule.outputs {
            out.pattern = expand_tilde(&out.pattern).into();
        }
        if let ExecutionBlock::Script { path, .. } = &mut rule.execution {
            *path = expand_tilde_path(path);
        }
        if let Some(ref mut stdout) = rule.log.stdout {
            *stdout = expand_tilde(stdout);
        }
        if let Some(ref mut stderr) = rule.log.stderr {
            *stderr = expand_tilde(stderr);
        }
        if let Some(ref mut bench) = rule.benchmark {
            *bench = expand_tilde(bench);
        }
    }

    let mut resource_classes = BTreeMap::new();
    let mut resource_class_origins = BTreeMap::new();
    if format_version == "2" {
        let classes = raw.resource_classes.as_ref().map_or(Ok(None), |value| {
            value
                .as_table()
                .map(Some)
                .ok_or_else(|| ParseError::InvalidField {
                    field: "resource_classes".into(),
                    reason: "expected a table of named resource classes".into(),
                })
        })?;
        for (name, value) in classes.into_iter().flatten() {
            let values = value.as_table().ok_or_else(|| ParseError::InvalidField {
                field: format!("resource_classes.{name}"),
                reason: "expected a table containing resource values".into(),
            })?;
            let values: BTreeMap<_, _> = values
                .iter()
                .map(|(key, value)| (key.clone(), value.clone()))
                .collect();
            validate_resource_aliases(&values, &format!("resource_classes.{name}"), file_path)?;
            resource_classes.insert(
                name.clone(),
                parse_resources(&values, &format!("resource_classes.{name}"))?,
            );
            resource_class_origins.insert(name.clone(), file_path.to_path_buf());
        }
    }

    let warnings = if format_version == "1" {
        // The declaration as the file writes it: a Rust debug value
        // (`None`, `Some("0.1")`) is not what the operator typed (#110).
        let declared = match &raw.ox_version {
            None => "no `ox_version` declared".to_owned(),
            Some(version) => format!("`ox_version = \"{version}\"`"),
        };
        let warning = format!(
            "{}: legacy schema 1: {declared}; it is informational, and no binary requirement is enforced for this file. Resource identity is unchanged. Use ox migrate --to-format 2 to review an upgrade.",
            file_path.display(),
        );
        tracing::warn!("{warning}");
        let mut warnings = vec![warning];
        for warning in ignored_keys(content, file_path)? {
            tracing::warn!("{warning}");
            warnings.push(warning);
        }
        let mut ignored = Vec::new();
        if raw.resource_classes.is_some() {
            ignored.push("resource_classes".to_owned());
        }
        for (name, rule) in &raw.rule {
            if rule.resource_class.is_some() {
                ignored.push(format!("rule.{name}.resource_class"));
            }
        }
        if !ignored.is_empty() {
            let warning = format!(
                "{}: format_version = 1: {} ignored; resource classes require format_version = 2 in this file",
                file_path.display(),
                ignored.join(", ")
            );
            tracing::warn!("{warning}");
            warnings.push(warning);
        }
        // Keys the guide once documented and the executor never read. They
        // were ignored in silence; now they say what replaces them.
        for key in &replaced_keys {
            let (_, replacement) = REPLACED_SLURM_KEYS
                .iter()
                .find(|(name, _)| name == key)
                .expect("a replaced key has a replacement");
            let warning = format!(
                "{}: [executor.slurm] {key} is not read; use {replacement} instead",
                file_path.display()
            );
            tracing::warn!("{warning}");
            warnings.push(warning);
        }
        warnings
    } else {
        Vec::new()
    };
    // The same for every schema: the value is read, and the file is written all the same.
    let mut warnings = warnings;
    for warning in materialize_saves_no_write(&rules, file_path) {
        tracing::warn!("{warning}");
        warnings.push(warning);
    }
    let mut workflow = Workflow {
        warnings,
        ox_version: raw.ox_version,
        format_version,
        config,
        rules,
        gates,
        includes,
        global_environment,
        global_env,
        profiles,
        executor_config,
        resource_classes,
        resource_class_origins,
        rule_resource_classes,
        rule_origins,
        guard_defects,
    };

    expand_includes(&mut workflow, base_dir, file_path, visited, sources)?;

    Ok(workflow)
}

/// Merge each `include` directive into `workflow` (H29).
///
/// - Rules and gates are appended; a duplicate rule name is an error.
/// - Config keys from included files are merged; the including file wins.
/// - `[profile.*]` and `[executor.*]` are root-only: an included file that
///   defines them is rejected so nothing is silently dropped.
/// - Cycles and missing files are errors (`CircularInclude`, `IncludeNotFound`).
fn expand_includes(
    workflow: &mut Workflow,
    base_dir: &Path,
    file_path: &Path,
    visited: &mut Vec<PathBuf>,
    sources: &BTreeMap<PathBuf, String>,
) -> Result<(), ParseError> {
    if workflow.includes.is_empty() {
        return Ok(());
    }

    for inc in workflow.includes.clone() {
        let inc_path = if inc.is_absolute() {
            inc.clone()
        } else {
            base_dir.join(&inc)
        };
        let canon = inc_path
            .canonicalize()
            .map_err(|_| ParseError::IncludeNotFound {
                path: inc_path.clone(),
            })?;
        if visited.contains(&canon) {
            let mut chain = visited.clone();
            chain.push(canon);
            return Err(ParseError::CircularInclude { chain });
        }
        visited.push(canon.clone());

        let inc_content = sources
            .get(&canon)
            .ok_or_else(|| ParseError::IncludeNotFound {
                path: inc_path.clone(),
            })?;
        let inc_wf = parse_workflow_inner(inc_content, &inc_path, visited, sources)?;
        visited.pop();
        workflow.warnings.extend(inc_wf.warnings.iter().cloned());
        workflow
            .guard_defects
            .extend(inc_wf.guard_defects.iter().cloned());
        for (name, origin) in &inc_wf.rule_origins {
            workflow.rule_origins.insert(name.clone(), origin.clone());
        }

        // Root-only sections: reject rather than silently drop.
        if !inc_wf.profiles.is_empty() {
            return Err(ParseError::InvalidField {
                field: "include".into(),
                reason: format!(
                    "included file {} defines [profile.*] — profiles are only \
                     allowed in the root Oxymakefile",
                    inc_path.display()
                ),
            });
        }
        if inc_wf.executor_config != ExecutorConfig::default() {
            return Err(ParseError::InvalidField {
                field: "include".into(),
                reason: format!(
                    "included file {} defines [executor.*] — executor config is \
                     only allowed in the root Oxymakefile",
                    inc_path.display()
                ),
            });
        }

        // Rules: append, duplicate names are an error.
        for mut rule in inc_wf.rules {
            if workflow.rules.iter().any(|r| r.name == rule.name) {
                return Err(ParseError::DuplicateRule {
                    name: rule.name.as_str().to_string(),
                    first: file_path.to_path_buf(),
                    second: inc_path.clone(),
                });
            }
            let mut env = workflow.global_env.clone();
            env.extend(rule.env);
            rule.env = env;
            workflow.rules.push(rule);
        }

        // Config: the including file wins on conflicts.
        for (key, value) in inc_wf.config {
            workflow.config.entry(key).or_insert(value);
        }

        // Resource classes share one workflow namespace and never shadow.
        for (name, resources) in inc_wf.resource_classes {
            let second = inc_wf
                .resource_class_origins
                .get(&name)
                .cloned()
                .unwrap_or_else(|| inc_path.clone());
            if let Some(first) = workflow.resource_class_origins.get(&name) {
                return Err(ParseError::DuplicateResourceClass {
                    name,
                    first: first.clone(),
                    second,
                });
            }
            workflow.resource_class_origins.insert(name.clone(), second);
            workflow.resource_classes.insert(name, resources);
        }
        workflow
            .rule_resource_classes
            .extend(inc_wf.rule_resource_classes);

        // Gates: append.
        workflow.gates.extend(inc_wf.gates);
    }

    Ok(())
}

fn validate_resource_aliases(
    resources: &BTreeMap<String, toml::Value>,
    context: &str,
    file_path: &Path,
) -> Result<(), ParseError> {
    let mut seen = BTreeMap::new();
    for key in resources.keys() {
        let canonical = canonicalize_resource_key(key)
            .map_err(|error| crate::schema::error(file_path, format!("{context}: {error}")))?;
        if let Some(first) = seen.insert(canonical, key) {
            return Err(crate::schema::error(
                file_path,
                format!(
                    "{context}: resource is declared more than once via {first:?} and {key:?} in the same table"
                ),
            ));
        }
    }
    Ok(())
}

fn resolve_resource_classes(workflow: &mut Workflow) -> Result<(), ParseError> {
    for rule in &mut workflow.rules {
        let Some(class_name) = workflow.rule_resource_classes.get(rule.name.as_str()) else {
            continue;
        };
        let class =
            workflow
                .resource_classes
                .get(class_name)
                .ok_or_else(|| ParseError::InvalidField {
                    field: format!("rule.{}.resource_class", rule.name.as_str()),
                    reason: {
                        let mut reason = format!(
                            "rule `{}` references unknown resource class `{class_name}`",
                            rule.name.as_str()
                        );
                        // Parsing errors otherwise discard collected warnings, including
                        // the origin of class definitions ignored under schema 1.
                        for warning in &workflow.warnings {
                            reason.push('\n');
                            reason.push_str(warning);
                        }
                        reason
                    },
                })?;
        let mut effective = class.clone();
        for (key, value) in &rule.resources {
            let canonical =
                canonicalize_resource_key(key).map_err(|error| ParseError::InvalidField {
                    field: format!("rule.{}.resources", rule.name.as_str()),
                    reason: error.to_string(),
                })?;
            let inherited = effective
                .keys()
                .find(|candidate| {
                    canonicalize_resource_key(candidate).ok().as_ref() == Some(&canonical)
                })
                .cloned();
            // Keep inherited spelling so existing interpolation names remain valid.
            effective.insert(inherited.unwrap_or_else(|| key.clone()), value.clone());
        }
        rule.resources = effective;
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Config parsing
// ---------------------------------------------------------------------------

/// The executor configuration, and the keys of `REPLACED_SLURM_KEYS` the
/// file holds: the caller says what replaces them.
fn parse_executor_config(
    raw: Option<RawExecutorTable>,
) -> Result<(ExecutorConfig, Vec<&'static str>), ParseError> {
    let raw = match raw {
        Some(r) => r,
        None => return Ok((ExecutorConfig::default(), Vec::new())),
    };
    let mut replaced = Vec::new();
    let slurm = match raw.slurm {
        None => None,
        Some(rs) => {
            for entry in &rs.omit_flags {
                validate_omit_flag(entry)?;
            }
            for (key, present) in [
                ("max_submit", rs.max_submit.is_some()),
                ("poll_interval_min", rs.poll_interval_min.is_some()),
                ("poll_interval_max", rs.poll_interval_max.is_some()),
            ] {
                if present {
                    replaced.push(key);
                }
            }
            Some(SlurmExecutorToml {
                mode: rs.mode,
                api_url: rs.api_url,
                token_cmd: rs.token_cmd,
                partition: rs.partition,
                account: rs.account,
                qos: rs.qos,
                staging_dir: rs.staging_dir,
                extra_flags: rs.extra_flags,
                omit_flags: rs.omit_flags,
                poll_interval: parse_poll_interval(rs.poll_interval)?,
                job_array: parse_job_array(rs.job_array)?,
            })
        }
    };
    Ok((ExecutorConfig { slurm }, replaced))
}

/// `max_concurrent` is a whole number of tasks, at least one: a cap of none
/// would let no task of the array run at all.
fn parse_job_array(raw: Option<RawJobArray>) -> Result<Option<SlurmJobArrayToml>, ParseError> {
    let Some(raw) = raw else {
        return Ok(None);
    };
    let invalid = |reason: String| ParseError::InvalidField {
        field: "executor.slurm.job_array.max_concurrent".into(),
        reason,
    };
    let max_concurrent = match raw.max_concurrent {
        None => None,
        Some(value) => {
            let tasks = value
                .as_integer()
                .ok_or_else(|| invalid(format!("expected a whole number of tasks, got {value}")))?;
            match u32::try_from(tasks) {
                Ok(tasks) if tasks >= 1 => Some(tasks),
                _ => return Err(invalid(format!("expected at least 1 task, got {tasks}"))),
            }
        }
    };
    Ok(Some(SlurmJobArrayToml {
        enabled: raw.enabled,
        max_concurrent,
    }))
}

/// A day. Beyond it the backoff ceiling and the deadlines computed from it
/// overflow, and no cluster is asked about that rarely.
const MAX_POLL_INTERVAL: u64 = 86_400;

/// `poll_interval` is a whole number of seconds, between one and a day: it is
/// the time between two questions to SLURM, and no time at all would mean
/// asking without pause.
fn parse_poll_interval(value: Option<toml::Value>) -> Result<Option<u64>, ParseError> {
    let Some(value) = value else {
        return Ok(None);
    };
    let invalid = |reason: String| ParseError::InvalidField {
        field: "executor.slurm.poll_interval".into(),
        reason,
    };
    let seconds = value
        .as_integer()
        .ok_or_else(|| invalid(format!("expected a whole number of seconds, got {value}")))?;
    match u64::try_from(seconds) {
        Ok(seconds) if (1..=MAX_POLL_INTERVAL).contains(&seconds) => Ok(Some(seconds)),
        _ => Err(invalid(format!(
            "expected between 1 and {MAX_POLL_INTERVAL} seconds, got {seconds}"
        ))),
    }
}

/// An `omit_flags` entry names one SLURM option and nothing else: a long
/// name, no value. A value would say which memory to drop rather than that
/// memory is never sent, and a short name would not match what the executor
/// computes, which uses long names throughout.
fn validate_omit_flag(entry: &str) -> Result<(), ParseError> {
    let reason = if !entry.starts_with("--") {
        "expected a long option name such as \"--mem\""
    } else if entry.contains('=') {
        "expected an option name alone, without a value"
    } else if entry.len() <= 2 || entry.contains(char::is_whitespace) {
        "expected a long option name such as \"--mem\""
    } else {
        return Ok(());
    };
    Err(ParseError::InvalidField {
        field: "executor.slurm.omit_flags".into(),
        reason: format!("{entry:?}: {reason}"),
    })
}

fn parse_profiles(raw: BTreeMap<String, RawProfile>) -> BTreeMap<String, Profile> {
    raw.into_iter()
        .map(|(name, rp)| {
            let verbose = rp.verbose.and_then(|v| match v {
                toml::Value::Boolean(true) => Some(1),
                toml::Value::Boolean(false) => Some(0),
                toml::Value::Integer(n) => Some(n as u8),
                _ => None,
            });
            let profile = Profile {
                jobs: rp.jobs,
                cache_validation: rp.cache_validation,
                verbose,
                executor: rp.executor,
                no_cache: rp.no_cache,
                keep_going: rp.keep_going,
                partition: rp.partition,
                account: rp.account,
                qos: rp.qos,
                open_dashboard: rp.open_dashboard,
                ray_allow_pending: rp.ray_allow_pending,
                set: rp.set,
            };
            (name, profile)
        })
        .collect()
}

fn parse_config(raw: &BTreeMap<String, toml::Value>) -> BTreeMap<String, ConfigValue> {
    let mut config = BTreeMap::new();
    for (key, value) in raw {
        let cv = match value {
            toml::Value::Array(arr) => {
                let items: Vec<String> = arr
                    .iter()
                    .map(|v| match v {
                        toml::Value::String(s) => s.clone(),
                        toml::Value::Integer(i) => i.to_string(),
                        toml::Value::Float(f) => f.to_string(),
                        other => other.to_string(),
                    })
                    .collect();
                ConfigValue::List(items)
            }
            toml::Value::Table(tbl) => {
                if let (Some(toml::Value::String(source)), Some(toml::Value::String(k))) =
                    (tbl.get("source"), tbl.get("key"))
                {
                    let columns = tbl
                        .get("columns")
                        .and_then(|v| v.as_array())
                        .map(|arr| {
                            arr.iter()
                                .filter_map(|v| v.as_str().map(String::from))
                                .collect()
                        })
                        .unwrap_or_default();
                    ConfigValue::FileSource {
                        source: PathBuf::from(source),
                        key: k.clone(),
                        columns,
                    }
                } else {
                    // Fallback: serialize as string
                    ConfigValue::Scalar(value.to_string())
                }
            }
            toml::Value::String(s) => ConfigValue::Scalar(s.clone()),
            toml::Value::Integer(i) => ConfigValue::Scalar(i.to_string()),
            toml::Value::Float(f) => ConfigValue::Scalar(f.to_string()),
            toml::Value::Boolean(b) => ConfigValue::Scalar(b.to_string()),
            toml::Value::Datetime(dt) => ConfigValue::Scalar(dt.to_string()),
        };
        config.insert(key.clone(), cv);
    }
    config
}

/// Resolve file-based config sources by reading CSV/TSV files at parse time.
///
/// For each `FileSource` config entry, read the file and extract unique values
/// from the key column, converting to a `List`. If `columns` are specified,
/// create a list entry for each column.
///
/// Returns an error if a source file cannot be read or a key column is missing.
fn resolve_file_sources(
    config: &mut BTreeMap<String, ConfigValue>,
    base_dir: &Path,
) -> Result<(), ParseError> {
    let sources: Vec<(String, PathBuf, PathBuf, String, Vec<String>)> = config
        .iter()
        .filter_map(|(name, cv)| match cv {
            ConfigValue::FileSource {
                source,
                key,
                columns,
            } => Some((
                name.clone(),
                source.clone(),
                base_dir.join(source),
                key.clone(),
                columns.clone(),
            )),
            _ => None,
        })
        .collect();

    for (name, source_path, path, key_col, extra_columns) in sources {
        let content = std::fs::read_to_string(&path).map_err(|e| ParseError::ConfigFileRead {
            key: name.clone(),
            path: source_path.clone(),
            reason: e.to_string(),
        })?;

        let mut lines = content.lines();
        let header_line = match lines.next() {
            Some(h) if !h.trim().is_empty() => h,
            _ => {
                return Err(ParseError::ConfigFileRead {
                    key: name,
                    path: source_path,
                    reason: "file is empty".into(),
                });
            }
        };

        // Detect delimiter (tab or comma).
        let delim = if header_line.contains('\t') {
            '\t'
        } else {
            ','
        };
        let headers: Vec<&str> = header_line.split(delim).map(|s| s.trim()).collect();

        // Find the key column index.
        let key_idx = headers.iter().position(|h| *h == key_col).ok_or_else(|| {
            ParseError::ConfigColumnNotFound {
                key: name.clone(),
                path: source_path.clone(),
                column: key_col.clone(),
                available: headers.join(", "),
            }
        })?;

        // Validate extra columns exist.
        let col_indices: Vec<(String, usize)> = extra_columns
            .iter()
            .map(|c| {
                headers
                    .iter()
                    .position(|h| *h == c.as_str())
                    .map(|idx| (c.clone(), idx))
                    .ok_or_else(|| ParseError::ConfigColumnNotFound {
                        key: name.clone(),
                        path: source_path.clone(),
                        column: c.clone(),
                        available: headers.join(", "),
                    })
            })
            .collect::<Result<Vec<_>, _>>()?;

        let mut key_values: Vec<String> = Vec::new();
        let mut col_values: BTreeMap<String, Vec<String>> = BTreeMap::new();
        for col_name in &extra_columns {
            col_values.insert(col_name.clone(), Vec::new());
        }

        for line in lines {
            if line.trim().is_empty() {
                continue;
            }
            let fields: Vec<&str> = line.split(delim).map(|s| s.trim()).collect();
            if let Some(val) = fields.get(key_idx) {
                let v = val.to_string();
                if !v.is_empty() && !key_values.contains(&v) {
                    key_values.push(v);
                }
            }
            for (col_name, col_idx) in &col_indices {
                if let Some(val) = fields.get(*col_idx) {
                    let v = val.to_string();
                    if let Some(vals) = col_values.get_mut(col_name)
                        && !v.is_empty()
                        && !vals.contains(&v)
                    {
                        vals.push(v);
                    }
                }
            }
        }

        // Replace the FileSource with a List of unique values from the key column.
        config.insert(name, ConfigValue::List(key_values));

        // Add extra column lists to config.
        for (col_name, values) in col_values {
            config.insert(col_name, ConfigValue::List(values));
        }
    }

    Ok(())
}

// ---------------------------------------------------------------------------
// Rule parsing
// ---------------------------------------------------------------------------

fn parse_rule(
    name: &str,
    raw: &RawRule,
    file_path: &Path,
    format_version: &str,
    defects: &mut Vec<crate::guards::Defect>,
) -> Result<Rule, ParseError> {
    if let Some(value) = &raw.executor
        && value != "local"
    {
        return Err(ParseError::InvalidField {
            field: format!("rule.{name}.executor"),
            reason: format!(
                "unsupported value {value:?}; accepted value: \"local\". Choosing a backend is a property of the run (ox run --executor), not of a rule"
            ),
        });
    }
    let inputs = parse_inputs(&raw.input);
    let outputs = parse_outputs(&raw.output)?;
    let execution = parse_execution(name, raw, file_path)?;
    let resources = parse_resources(&raw.resources, &format!("rule.{name}.resources"))?;
    let environment = parse_environment(&raw.environment, &format!("[rule.{name}.environment]"))?;
    let env = parse_env_vars(
        &raw.env,
        &format!("rule.{name}.env"),
        format_version == "2",
        file_path,
    )?;
    let expand_mode = parse_expand_mode(&raw.expand);
    let error_strategy = if let Some(n) = raw.retries {
        // `retries = N` is shorthand for error_strategy = retry with defaults.
        // Explicit error_strategy takes precedence if both are set.
        if raw.error_strategy.is_some() {
            parse_error_strategy(&raw.error_strategy)?
        } else {
            ErrorStrategy::Retry {
                count: n,
                backoff: Backoff::Exponential,
            }
        }
    } else {
        parse_error_strategy(&raw.error_strategy)?
    };
    let timeout = raw.timeout.as_deref().and_then(parse_duration);
    let when = raw
        .when
        .as_ref()
        .map(|value| parse_guard_expr(value, name, file_path, defects))
        .transpose()?;
    let log = raw
        .log
        .as_ref()
        .map(|l| LogConfig {
            stdout: l.stdout.clone(),
            stderr: l.stderr.clone(),
        })
        .unwrap_or_default();

    let platform_scope = match raw.cache_platform.as_deref() {
        None | Some("exact") => PlatformScope::Exact,
        Some("any") => PlatformScope::Any,
        Some(value) => {
            return Err(ParseError::InvalidField {
                field: "cache_platform".into(),
                reason: format!("unknown value {value:?}; expected one of: exact, any"),
            });
        }
    };
    let reproducibility = match raw.reproducibility.as_deref() {
        Some("deterministic") => ReproducibilityClass::Deterministic,
        Some("seed_deterministic") => ReproducibilityClass::SeedDeterministic,
        Some("approximate") => ReproducibilityClass::Approximate,
        Some("non_reproducible") => ReproducibilityClass::NonReproducible,
        _ => ReproducibilityClass::default(),
    };
    if platform_scope == PlatformScope::Any
        && reproducibility == ReproducibilityClass::NonReproducible
    {
        return Err(ParseError::InvalidField {
            field: "cache_platform".into(),
            reason: "value \"any\" cannot be combined with reproducibility = \"non_reproducible\""
                .into(),
        });
    }

    Ok(Rule {
        name: RuleName(name.to_string()),
        priority: raw.priority,
        inputs,
        outputs,
        execution,
        resources,
        env,
        environment,
        tags: raw.tags.clone(),
        meta: RuleMeta {
            description: raw.description.clone(),
        },
        wildcard_constraints: raw.wildcard_constraints.clone(),
        when,
        expand_mode,
        error_strategy,
        timeout,
        executor: raw.executor.clone(),
        log,
        benchmark: raw.benchmark.clone(),
        retries: raw.retries,
        resume: parse_resume(name, raw)?,
        params: parse_params(&raw.params),
        param_files: raw.param_files.clone(),
        shell_executable: raw.shell_executable.clone(),
        clean_outputs: match raw.clean_outputs.as_deref() {
            None | Some("always") => CleanOutputs::Always,
            Some("on-failure") => CleanOutputs::OnFailure,
            Some("never") => CleanOutputs::Never,
            Some(value) => {
                return Err(ParseError::InvalidField {
                    field: "clean_outputs".into(),
                    reason: format!(
                        "unknown value {value:?}; expected one of: always, on-failure, never"
                    ),
                });
            }
        },
        platform_scope,
        reproducibility,
        source_line: raw.source_line,
    })
}

// ---------------------------------------------------------------------------
// A `materialize` that saves no disk write (#106)
// ---------------------------------------------------------------------------

/// One warning per rule that declares an output with a `materialize` other
/// than `always`.
///
/// No executor keeps a declared file off the disk: a `call` rule's wrapper
/// writes each output with its codec, and a `shell`, `run` or `script` rule
/// writes its own files. `auto`, `never` and `final` therefore save no disk
/// write and lose no result. The value is not inert for all that: the local
/// scheduler keeps a `never` output in memory beside its file, and the other
/// two under `--memory-budget`, so the warning speaks of the disk only.
/// It is said once per rule, whatever the schema and whatever executor the
/// run will use, because it is a property of the file (#105, #106).
fn materialize_saves_no_write(rules: &[Rule], file_path: &Path) -> Vec<String> {
    let mut warnings = Vec::new();
    for rule in rules {
        let named: Vec<String> = rule
            .outputs
            .iter()
            .filter(|output| output.materialize != MaterializePolicy::Always)
            .map(|output| {
                format!(
                    "`materialize = \"{}\"` on output `{}`",
                    output.materialize, output.pattern
                )
            })
            .collect();
        let Some(last) = named.len().checked_sub(1) else {
            continue;
        };
        warnings.push(format!(
            "{}: rule `{}`: {} {} no disk write; the output{} written to disk on every executor",
            file_path.display(),
            rule.name,
            named.join(", "),
            if last == 0 { "saves" } else { "save" },
            if last == 0 { " is" } else { "s are" },
        ));
    }
    warnings
}

// ---------------------------------------------------------------------------
// Keys schema 1 ignores (#110)
// ---------------------------------------------------------------------------

/// One warning per table that holds keys the reader does not know.
///
/// Schema 2 refuses them; schema 1 must keep accepting the files it accepts,
/// so it says what it is about to ignore instead. The accepted names are the
/// ones `schema.rs` already holds: there is no second list here.
fn ignored_keys(content: &str, file_path: &Path) -> Result<Vec<String>, ParseError> {
    let document = crate::schema::document(content, file_path)?;
    let Some(table) = document.as_table() else {
        return Ok(Vec::new());
    };
    let mut warnings = Vec::new();
    if let Some(line) = ignored_in(table.keys(), crate::schema::ROOT_KEYS) {
        warnings.push(format!("{}: {line}", file_path.display()));
    }
    if let Some(rules) = table.get("rule").and_then(toml::Value::as_table) {
        for (name, rule) in rules {
            let Some(rule) = rule.as_table() else {
                continue;
            };
            if let Some(line) = ignored_in(rule.keys(), crate::schema::RULE_KEYS) {
                warnings.push(format!("{}: rule `{name}`: {line}", file_path.display()));
            }
        }
    }
    Ok(warnings)
}

/// The one line that names every unknown key of a table, or none.
fn ignored_in<'a>(keys: impl Iterator<Item = &'a String>, accepted: &[&str]) -> Option<String> {
    let unknown: Vec<String> = keys
        .filter(|key| !accepted.contains(&key.as_str()))
        .map(|key| match closest(key, accepted) {
            Some(name) => format!("`{key}` (did you mean `{name}`?)"),
            None => format!("`{key}`"),
        })
        .collect();
    (!unknown.is_empty()).then(|| format!("schema 1 ignores {}", unknown.join(", ")))
}

/// The accepted name a misspelling is close enough to, or none.
///
/// The budget grows with the length of what was written, so a short name
/// cannot reach an unrelated one: `outputs` finds `output`, `command` finds
/// nothing — it is no closer to `shell` than to any other key. Ties go to
/// the first accepted name in alphabetical order, so the message never
/// depends on the order of the list.
fn closest(written: &str, accepted: &[&str]) -> Option<String> {
    let budget = (written.chars().count() / 3).clamp(1, 2);
    let mut names = accepted.to_vec();
    names.sort_unstable();
    names
        .into_iter()
        .map(|name| (distance(written, name), name))
        .filter(|(found, _)| *found <= budget)
        .min_by_key(|(found, _)| *found)
        .map(|(_, name)| name.to_owned())
}

/// Levenshtein distance between two names, in characters.
fn distance(a: &str, b: &str) -> usize {
    let b: Vec<char> = b.chars().collect();
    let mut previous: Vec<usize> = (0..=b.len()).collect();
    let mut current = vec![0usize; b.len() + 1];
    for (i, left) in a.chars().enumerate() {
        current[0] = i + 1;
        for (j, right) in b.iter().enumerate() {
            let cost = usize::from(left != *right);
            current[j + 1] = (previous[j] + cost)
                .min(previous[j + 1] + 1)
                .min(current[j] + 1);
        }
        std::mem::swap(&mut previous, &mut current);
    }
    previous[b.len()]
}

// ---------------------------------------------------------------------------
// Guard expression parsing
// ---------------------------------------------------------------------------

/// Parse a TOML value into a [`GuardExpr`].
///
/// Supported formats:
///
/// ```toml
/// when = { op = "eq", field = "sample", value = "A" }
/// when = { op = "in", field = "sample", values = ["A", "B"] }
/// when = { op = "not_in", field = "sample", values = ["X"] }
/// when = { op = "not_eq", field = "sample", value = "X" }
/// when = { op = "regex", field = "sample", pattern = "^patient_.*" }
/// when = { op = "config_eq", key = "mode", value = "production" }
/// when = { op = "env_set", var = "CI" }
/// when = { op = "env_eq", var = "STAGE", value = "prod" }
/// when = { op = "file_exists", path = "data/override.csv" }
/// when = { op = "and", conditions = [{ op = "env_set", var = "CI" }, ...] }
/// when = { op = "or", conditions = [...] }
/// when = { op = "not", condition = { op = "env_set", var = "CI" } }
/// ```
fn parse_guard_expr(
    value: &toml::Value,
    rule: &str,
    file_path: &Path,
    defects: &mut Vec<crate::guards::Defect>,
) -> Result<GuardExpr, ParseError> {
    let tbl = value.as_table().ok_or_else(|| ParseError::InvalidField {
        field: "when".into(),
        reason: "expected a table with an 'op' key".into(),
    })?;

    let op = tbl
        .get("op")
        .and_then(|v| v.as_str())
        .ok_or_else(|| ParseError::InvalidField {
            field: "when.op".into(),
            reason: "missing or non-string 'op' key".into(),
        })?;

    match op {
        "eq" => {
            let field = require_str(tbl, "field", "when")?;
            let value = require_str(tbl, "value", "when")?;
            Ok(GuardExpr::Eq { field, value })
        }
        "not_eq" => {
            let field = require_str(tbl, "field", "when")?;
            let value = require_str(tbl, "value", "when")?;
            Ok(GuardExpr::NotEq { field, value })
        }
        "in" => {
            let field = require_str(tbl, "field", "when")?;
            let values = require_str_array(tbl, "values", "when", rule, file_path, defects)?;
            Ok(GuardExpr::In { field, values })
        }
        "not_in" => {
            let field = require_str(tbl, "field", "when")?;
            let values = require_str_array(tbl, "values", "when", rule, file_path, defects)?;
            Ok(GuardExpr::NotIn { field, values })
        }
        "regex" => {
            let field = require_str(tbl, "field", "when")?;
            let pattern = require_str(tbl, "pattern", "when")?;
            Ok(GuardExpr::Regex { field, pattern })
        }
        "config_eq" => {
            let key = require_str(tbl, "key", "when")?;
            let value = require_str(tbl, "value", "when")?;
            Ok(GuardExpr::ConfigEq { key, value })
        }
        "env_set" => {
            let var = require_str(tbl, "var", "when")?;
            Ok(GuardExpr::EnvSet { var })
        }
        "env_eq" => {
            let var = require_str(tbl, "var", "when")?;
            let value = require_str(tbl, "value", "when")?;
            Ok(GuardExpr::EnvEq { var, value })
        }
        "file_exists" => {
            let path = require_str(tbl, "path", "when")?;
            Ok(GuardExpr::FileExists { path })
        }
        "and" => {
            let conditions =
                require_guard_array(tbl, "conditions", "when", rule, file_path, defects)?;
            Ok(GuardExpr::And { conditions })
        }
        "or" => {
            let conditions =
                require_guard_array(tbl, "conditions", "when", rule, file_path, defects)?;
            Ok(GuardExpr::Or { conditions })
        }
        "not" => {
            let inner = tbl
                .get("condition")
                .ok_or_else(|| ParseError::InvalidField {
                    field: "when.condition".into(),
                    reason: "missing 'condition' for 'not' op".into(),
                })?;
            let condition = parse_guard_expr(inner, rule, file_path, defects)?;
            Ok(GuardExpr::Not {
                condition: Box::new(condition),
            })
        }
        other => Err(ParseError::InvalidField {
            field: "when.op".into(),
            reason: format!("unknown guard op: {other:?}"),
        }),
    }
}

fn require_str(
    tbl: &toml::map::Map<String, toml::Value>,
    key: &str,
    context: &str,
) -> Result<String, ParseError> {
    tbl.get(key)
        .and_then(|v| v.as_str())
        .map(String::from)
        .ok_or_else(|| ParseError::InvalidField {
            field: format!("{context}.{key}"),
            reason: format!("missing or non-string '{key}'"),
        })
}

/// An element that is not a string is dropped, as it always was, and
/// recorded: a `values = [1, 3]` left the guard with an empty list, so the
/// rule matched nothing and said nothing (#107).
fn require_str_array(
    tbl: &toml::map::Map<String, toml::Value>,
    key: &str,
    context: &str,
    rule: &str,
    file_path: &Path,
    defects: &mut Vec<crate::guards::Defect>,
) -> Result<Vec<String>, ParseError> {
    let arr = tbl
        .get(key)
        .and_then(|v| v.as_array())
        .ok_or_else(|| ParseError::InvalidField {
            field: format!("{context}.{key}"),
            reason: format!("missing or non-array '{key}'"),
        })?;
    let mut values = Vec::with_capacity(arr.len());
    for item in arr {
        match item.as_str() {
            Some(text) => values.push(text.to_owned()),
            None => defects.push(crate::guards::Defect {
                file: file_path.to_path_buf(),
                rule: rule.to_owned(),
                key: format!("{context}.{key}"),
                value: item.to_string(),
                reason: "not a string; a condition compares wildcard values, which are strings"
                    .to_owned(),
                missing_list: None,
            }),
        }
    }
    Ok(values)
}

fn require_guard_array(
    tbl: &toml::map::Map<String, toml::Value>,
    key: &str,
    context: &str,
    rule: &str,
    file_path: &Path,
    defects: &mut Vec<crate::guards::Defect>,
) -> Result<Vec<GuardExpr>, ParseError> {
    let arr = tbl
        .get(key)
        .and_then(|v| v.as_array())
        .ok_or_else(|| ParseError::InvalidField {
            field: format!("{context}.{key}"),
            reason: format!("missing or non-array '{key}'"),
        })?;
    arr.iter()
        .map(|item| parse_guard_expr(item, rule, file_path, defects))
        .collect()
}

// ---------------------------------------------------------------------------
// Input parsing
// ---------------------------------------------------------------------------

fn parse_inputs(value: &Option<toml::Value>) -> Vec<InputPattern> {
    let Some(value) = value else {
        return Vec::new();
    };

    match value {
        // Simple array: input = ["path/{wc}.ext", ...]
        toml::Value::Array(arr) => arr
            .iter()
            .filter_map(|item| match item {
                toml::Value::String(s) => Some(InputPattern {
                    pattern: s.clone().into(),
                    name: None,
                    format: None,
                }),
                toml::Value::Table(tbl) => {
                    let path = tbl
                        .get("path")
                        .and_then(|v| v.as_str())
                        .unwrap_or_default()
                        .to_string();
                    let format = tbl.get("format").and_then(|v| v.as_str()).map(String::from);
                    let name = tbl.get("name").and_then(|v| v.as_str()).map(String::from);
                    Some(InputPattern {
                        pattern: path.into(),
                        name,
                        format,
                    })
                }
                _ => None,
            })
            .collect(),

        // Named map: input = { features = "path/{wc}.ext", ... }
        toml::Value::Table(tbl) => tbl
            .iter()
            .map(|(k, v)| InputPattern {
                pattern: v.as_str().unwrap_or_default().to_string().into(),
                name: Some(k.clone()),
                format: None,
            })
            .collect(),

        // Single string: input = "path/{wc}.ext"
        toml::Value::String(s) => vec![InputPattern {
            pattern: s.clone().into(),
            name: None,
            format: None,
        }],

        _ => Vec::new(),
    }
}

// ---------------------------------------------------------------------------
// Output parsing
// ---------------------------------------------------------------------------

fn parse_outputs(value: &Option<toml::Value>) -> Result<Vec<OutputPattern>, ParseError> {
    let Some(value) = value else {
        return Ok(Vec::new());
    };

    match value {
        toml::Value::Array(arr) => {
            let mut outputs = Vec::new();
            for item in arr {
                match item {
                    toml::Value::String(s) => {
                        outputs.push(OutputPattern {
                            pattern: s.clone().into(),
                            name: None,
                            format: None,
                            lifecycle: OutputLifecycle::default(),
                            materialize: MaterializePolicy::default(),
                        });
                    }
                    toml::Value::Table(tbl) => {
                        let path = tbl
                            .get("path")
                            .and_then(|v| v.as_str())
                            .unwrap_or_default()
                            .to_string();
                        let format = tbl.get("format").and_then(|v| v.as_str()).map(String::from);
                        let name = tbl.get("name").and_then(|v| v.as_str()).map(String::from);
                        let lifecycle = match tbl.get("lifecycle").and_then(|v| v.as_str()) {
                            Some(s) => parse_lifecycle(s)?,
                            None => OutputLifecycle::default(),
                        };
                        let materialize = match tbl.get("materialize").and_then(|v| v.as_str()) {
                            Some(s) => parse_materialize_policy(s)?,
                            None => MaterializePolicy::default(),
                        };
                        outputs.push(OutputPattern {
                            pattern: path.into(),
                            name,
                            format,
                            lifecycle,
                            materialize,
                        });
                    }
                    _ => {}
                }
            }
            Ok(outputs)
        }

        // Named map: output = { counts = "results/{sample}_counts.txt", ... }
        toml::Value::Table(tbl) => Ok(tbl
            .iter()
            .map(|(k, v)| OutputPattern {
                pattern: v.as_str().unwrap_or_default().to_string().into(),
                name: Some(k.clone()),
                format: None,
                lifecycle: OutputLifecycle::default(),
                materialize: MaterializePolicy::default(),
            })
            .collect()),

        toml::Value::String(s) => Ok(vec![OutputPattern {
            pattern: s.clone().into(),
            name: None,
            format: None,
            lifecycle: OutputLifecycle::default(),
            materialize: MaterializePolicy::default(),
        }]),

        _ => Ok(Vec::new()),
    }
}

fn parse_lifecycle(s: &str) -> Result<OutputLifecycle, ParseError> {
    match s {
        "temporary" => Ok(OutputLifecycle::Temporary),
        "protected" => Ok(OutputLifecycle::Protected),
        "permanent" => Ok(OutputLifecycle::Permanent),
        other => Err(ParseError::InvalidField {
            field: "lifecycle".to_string(),
            reason: format!(
                "unknown lifecycle value `{other}`, expected one of: temporary, protected, permanent"
            ),
        }),
    }
}

fn parse_materialize_policy(s: &str) -> Result<MaterializePolicy, ParseError> {
    match s {
        "auto" => Ok(MaterializePolicy::Auto),
        "never" => Ok(MaterializePolicy::Never),
        "final" => Ok(MaterializePolicy::Final),
        "always" => Ok(MaterializePolicy::Always),
        other => Err(ParseError::InvalidField {
            field: "materialize".to_string(),
            reason: format!(
                "unknown materialize value `{other}`, expected one of: auto, never, final, always"
            ),
        }),
    }
}

// ---------------------------------------------------------------------------
// Execution mode parsing
// ---------------------------------------------------------------------------

fn parse_execution(
    rule_name: &str,
    raw: &RawRule,
    _file_path: &Path,
) -> Result<ExecutionBlock, ParseError> {
    let modes: Vec<(&str, bool)> = vec![
        ("shell", raw.shell.is_some()),
        ("run", raw.run.is_some()),
        ("script", raw.script.is_some()),
        ("call", raw.call.is_some()),
    ];

    let present: Vec<&str> = modes.iter().filter(|(_, p)| *p).map(|(n, _)| *n).collect();

    match present.len() {
        0 => {
            // Rules with only inputs (like "all") are valid — they act as
            // aggregation targets. Use a no-op shell command.
            if !raw.inputs_only() {
                return Err(ParseError::MissingExecution {
                    rule: rule_name.to_string(),
                });
            }
            // Default: phony/aggregation rule
            Ok(ExecutionBlock::Shell {
                command: String::new(),
            })
        }
        1 => {
            if let Some(shell) = raw.shell.clone() {
                Ok(ExecutionBlock::Shell { command: shell })
            } else if let Some(run) = raw.run.clone() {
                Ok(ExecutionBlock::Run {
                    code: run,
                    lang: raw.lang.clone().unwrap_or_else(|| "python".to_string()),
                })
            } else if let Some(script) = raw.script.clone() {
                Ok(ExecutionBlock::Script {
                    path: PathBuf::from(script),
                    lang: raw.lang.clone(),
                })
            } else if let Some(call) = raw.call.clone() {
                Ok(ExecutionBlock::Call {
                    function: call,
                    lang: raw.lang.clone().unwrap_or_else(|| "python".to_string()),
                })
            } else {
                unreachable!("present.len() == 1 but no execution field matched")
            }
        }
        _ => {
            let a = present[0].to_string();
            let b = present[1].to_string();
            Err(ParseError::ConflictingExecution {
                rule: rule_name.to_string(),
                a,
                b,
            })
        }
    }
}

impl RawRule {
    /// Returns true if this rule has only inputs and no outputs or execution fields.
    /// Such rules serve as aggregation targets (like "all").
    fn inputs_only(&self) -> bool {
        self.output.is_none()
            && self.shell.is_none()
            && self.run.is_none()
            && self.script.is_none()
            && self.call.is_none()
    }
}

// ---------------------------------------------------------------------------
// Resource parsing
// ---------------------------------------------------------------------------

/// The resource key that asks SLURM for a node of the rule's own.
pub(crate) const EXCLUSIVE: &str = "exclusive";

/// How `exclusive` may be shared, beside `true` and `false`: with another job
/// of the same user, of the same MCS label, or of the same place in the
/// topology, as `sbatch` spells them.
const EXCLUSIVE_WORDS: [&str; 3] = ["user", "mcs", "topo"];

/// Read the rule's or the class's `resources` table.
///
/// `exclusive` is the one key that takes a boolean, and the only other values
/// it takes are [`EXCLUSIVE_WORDS`]. Any other, a number included, stops the
/// command by name: the format used to accept `exclusive = 1`, which the SLURM
/// backend then reported as a resource it does not use and dropped (#89). What
/// a `{config.X}` stands for is not known yet: the backend reads it.
///
/// # Errors
///
/// [`ParseError::InvalidField`] for a value `exclusive` does not take.
fn parse_resources(
    raw: &BTreeMap<String, toml::Value>,
    context: &str,
) -> Result<BTreeMap<String, ResourceValue>, ParseError> {
    let mut out = BTreeMap::new();
    for (k, v) in raw {
        if k == EXCLUSIVE {
            let accepted = match v {
                toml::Value::Boolean(_) => true,
                toml::Value::String(word) => {
                    EXCLUSIVE_WORDS.contains(&word.as_str()) || word.contains("{config.")
                }
                _ => false,
            };
            if !accepted {
                return Err(ParseError::InvalidField {
                    field: format!("{context}.{EXCLUSIVE}"),
                    reason: format!(
                        "invalid value {v}; expected true, false, or one of: {}",
                        EXCLUSIVE_WORDS.join(", ")
                    ),
                });
            }
        }
        let rv = match v {
            toml::Value::Integer(i) => ResourceValue::Int(*i),
            toml::Value::Float(f) => ResourceValue::Float((*f).into()),
            toml::Value::String(s) => ResourceValue::Str(s.clone()),
            // A boolean becomes its word, which the SLURM backend reads back.
            _ => ResourceValue::Str(v.to_string()),
        };
        out.insert(k.clone(), rv);
    }
    Ok(out)
}

// ---------------------------------------------------------------------------
// Environment parsing
// ---------------------------------------------------------------------------

/// The backend keys an `environment` table may carry.
///
/// A table that names none of these, or that carries any other key
/// alongside one of them, is a hard parse error: silently dropping it
/// would run the rule on the host with no environment in its cache key.
const ENV_BACKENDS: [&str; 5] = ["uv", "conda", "docker", "nix", "apptainer"];

fn parse_environment(
    raw: &Option<BTreeMap<String, String>>,
    context: &str,
) -> Result<Option<EnvSpec>, ParseError> {
    let Some(env) = raw.as_ref() else {
        return Ok(None);
    };

    let unknown: Vec<&str> = env
        .keys()
        .map(String::as_str)
        .filter(|k| !ENV_BACKENDS.contains(k))
        .collect();
    if !unknown.is_empty() {
        let accepted = ENV_BACKENDS.join(", ");
        let found = unknown.join("`, `");
        return Err(ParseError::InvalidField {
            field: context.to_string(),
            reason: format!(
                "unknown environment key(s) `{found}` — accepted keys: {accepted} (an environment backend is named by its key, e.g. `environment = {{ uv = \"requirements.txt\" }}`)"
            ),
        });
    }

    if let Some(req) = env.get("uv") {
        // A project file (`*.toml`, in practice `pyproject.toml`) is not a
        // requirements file: uv discovers it on its own and
        // `--with-requirements` does not accept it. Keep the reference in
        // `project` so the cache key can hash it — dropping it made
        // dependency edits invisible to the cache (issue #8).
        let (project, requirements) = if req.is_empty() {
            (None, None)
        } else if req.ends_with(".toml") {
            (Some(req.clone()), None)
        } else {
            (None, Some(req.clone()))
        };
        return Ok(Some(EnvSpec::Uv {
            project,
            requirements,
        }));
    }
    if let Some(e) = env.get("conda") {
        return Ok(Some(EnvSpec::Conda { env: e.clone() }));
    }
    if let Some(img) = env.get("docker") {
        return Ok(Some(EnvSpec::Docker { image: img.clone() }));
    }
    if let Some(expr) = env.get("nix") {
        return Ok(Some(EnvSpec::Nix { expr: expr.clone() }));
    }
    if let Some(img) = env.get("apptainer") {
        return Ok(Some(EnvSpec::Apptainer { image: img.clone() }));
    }

    let accepted = ENV_BACKENDS.join(", ");
    Err(ParseError::InvalidField {
        field: context.to_string(),
        reason: format!("empty environment table — accepted keys: {accepted}"),
    })
}

/// Validate environment-variable names that must work on every executor.
fn parse_env_vars(
    raw: &Option<toml::Value>,
    context: &str,
    strict: bool,
    file_path: &Path,
) -> Result<BTreeMap<String, String>, ParseError> {
    let Some(raw) = raw else {
        return Ok(BTreeMap::new());
    };
    let Some(table) = raw.as_table() else {
        if strict {
            return Err(crate::schema::error(
                file_path,
                format!("{context}: expected a table of string environment variables"),
            ));
        }
        return Ok(BTreeMap::new());
    };
    let mut parsed = BTreeMap::new();
    for (name, value) in table {
        let Some(value) = value.as_str() else {
            return Err(crate::schema::error(
                file_path,
                format!("{context}.{name}: environment variable values must be strings"),
            ));
        };
        let mut chars = name.chars();
        let valid = chars
            .next()
            .is_some_and(|c| c == '_' || c.is_ascii_alphabetic())
            && chars.all(|c| c == '_' || c.is_ascii_alphanumeric());
        if !valid {
            return Err(crate::schema::error(
                file_path,
                format!(
                    "{context}.{name}: environment variable names must match [A-Za-z_][A-Za-z0-9_]*"
                ),
            ));
        }
        parsed.insert(name.clone(), value.to_owned());
    }
    Ok(parsed)
}

// ---------------------------------------------------------------------------
// Params parsing
// ---------------------------------------------------------------------------

/// Parse params table: `params = { key = "value", key2 = 42 }`.
fn parse_params(raw: &BTreeMap<String, toml::Value>) -> BTreeMap<String, String> {
    raw.iter()
        .map(|(k, v)| {
            let s = match v {
                toml::Value::String(s) => s.clone(),
                toml::Value::Float(f) => f.to_string(),
                _ => v.to_string(),
            };
            (k.clone(), s)
        })
        .collect()
}

// ---------------------------------------------------------------------------
// Expand mode parsing
// ---------------------------------------------------------------------------

fn parse_expand_mode(raw: &Option<String>) -> ExpandMode {
    match raw.as_deref() {
        Some("zip") => ExpandMode::Zip,
        _ => ExpandMode::Product,
    }
}

// ---------------------------------------------------------------------------
// Error strategy parsing
// ---------------------------------------------------------------------------

fn parse_error_strategy(raw: &Option<toml::Value>) -> Result<ErrorStrategy, ParseError> {
    let Some(value) = raw else {
        return Ok(ErrorStrategy::default());
    };

    match value {
        toml::Value::String(s) => Ok(match s.as_str() {
            "terminate" => ErrorStrategy::Terminate,
            "ignore" => ErrorStrategy::Ignore,
            "finish" => ErrorStrategy::Finish,
            _ => ErrorStrategy::default(),
        }),
        toml::Value::Table(tbl) => {
            if tbl.contains_key("jitter") {
                return Err(ParseError::InvalidField {
                    field: "error_strategy.jitter".into(),
                    reason: "the `jitter` option is not supported; remove it from your Oxymakefile"
                        .into(),
                });
            }
            let count = tbl.get("retry").and_then(|v| v.as_integer()).unwrap_or(1) as u32;
            let backoff = tbl
                .get("backoff")
                .and_then(|v| v.as_str())
                .map(|s| match s {
                    "constant" => Backoff::Constant,
                    "linear" => Backoff::Linear,
                    _ => Backoff::Exponential,
                })
                .unwrap_or_default();
            Ok(ErrorStrategy::Retry { count, backoff })
        }
        _ => Ok(ErrorStrategy::default()),
    }
}

// ---------------------------------------------------------------------------
// Duration parsing
// ---------------------------------------------------------------------------

/// Read `resume = { attempts = 10, notice = "5m" }`.
///
/// Every refusal names the field, so that a run stops before it submits
/// anything rather than sending a job SLURM would hold for hours (#72).
fn parse_resume(name: &str, raw: &RawRule) -> Result<Option<Resume>, ParseError> {
    let Some(resume) = &raw.resume else {
        return Ok(None);
    };
    let field = |what: &str| format!("rule.{name}.resume.{what}");
    // The cap is what bounds the hours one job may use, so one execution is
    // not a resume at all.
    if resume.attempts < 2 {
        return Err(ParseError::InvalidField {
            field: field("attempts"),
            reason: format!(
                "{} is not a number of executions to resume from; it counts the first \
                 execution too, so it must be at least 2",
                resume.attempts
            ),
        });
    }
    let notice = match &resume.notice {
        None => Resume::DEFAULT_NOTICE,
        Some(text) => parse_duration(text).ok_or_else(|| ParseError::InvalidField {
            field: field("notice"),
            reason: format!("{text:?} is not a duration (30s, 5m, 2h)"),
        })?,
    };
    if notice.as_secs() > Resume::LONGEST_NOTICE_SECS {
        return Err(ParseError::InvalidField {
            field: field("notice"),
            reason: format!(
                "{} s is longer than the {} s SLURM takes for the notice before a time limit",
                notice.as_secs(),
                Resume::LONGEST_NOTICE_SECS
            ),
        });
    }
    Ok(Some(Resume {
        attempts: resume.attempts,
        notice,
    }))
}

/// Check a rule's `resume` against its time limit, once the resource classes
/// it inherits from have been merged into its own resources.
///
/// Without a time limit nothing ever sends the notice, so the job would be
/// killed and never resumed; with a notice as long as the limit the notice
/// arrives before the job starts, or not at all.
fn check_resume_against_time(workflow: &Workflow) -> Result<(), ParseError> {
    for rule in &workflow.rules {
        let Some(resume) = rule.resume else {
            continue;
        };
        let name = rule.name.as_str();
        let Some(limit) = rule.resources.get("time") else {
            return Err(ParseError::InvalidField {
                field: format!("rule.{name}.resume"),
                reason: "the rule asks for no `time` resource, so SLURM would never warn it \
                         before its limit; declare resources = { time = \"20:00:00\" }"
                    .into(),
            });
        };
        let limit = match limit {
            ResourceValue::Str(text) => text.clone(),
            other => format!("{other}"),
        };
        let minutes = ox_core::resource::time_limit_minutes(&limit).ok_or_else(|| {
            ParseError::InvalidField {
                field: format!("rule.{name}.resources.time"),
                reason: format!(
                    "{limit:?} is not a time limit SLURM reads (90, 4:00, 2:00:00, 1-00:00:00)"
                ),
            }
        })?;
        // `0` is `UNLIMITED` or `INFINITE`: nothing would ever send the
        // notice, and nothing would bound the hours either.
        if minutes == 0 {
            return Err(ParseError::InvalidField {
                field: format!("rule.{name}.resources.time"),
                reason: format!(
                    "{limit:?} is no limit at all, so SLURM would never warn the job before \
                     one, and `resume` would bound no hours; give a time limit"
                ),
            });
        }
        // SLURM looks at the job every 30 s and sends the notice once
        // `notice + 30 s` of the limit is left, so it may arrive up to a
        // minute early — before the script has its traps, if the margin is
        // thin, and then nothing resumes the job.
        if resume.notice.as_secs() + 60 >= minutes * 60 {
            return Err(ParseError::InvalidField {
                field: format!("rule.{name}.resume.notice"),
                reason: format!(
                    "{} s leaves less than a minute of the {limit:?} time limit of the rule, \
                     and SLURM may send the notice up to a minute early: give a longer limit \
                     or a shorter notice",
                    resume.notice.as_secs()
                ),
            });
        }
    }
    Ok(())
}

/// Parse a human-friendly duration string like "30m", "2h", "90s".
fn parse_duration(s: &str) -> Option<Duration> {
    let s = s.trim();
    if s.is_empty() {
        return None;
    }

    // Split into numeric part and multiplier
    let (num_str, multiplier) = if s.ends_with('s') {
        (&s[..s.len() - 1], 1)
    } else if s.ends_with('m') {
        (&s[..s.len() - 1], 60)
    } else if s.ends_with('h') {
        (&s[..s.len() - 1], 3600)
    } else if s.ends_with('d') {
        (&s[..s.len() - 1], 86400)
    } else {
        // Assume seconds
        (s, 1)
    };

    let num: u64 = num_str.parse().ok()?;
    Some(Duration::from_secs(num * multiplier))
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use insta::assert_debug_snapshot;
    use std::path::Path;

    fn fixture_path(name: &str) -> PathBuf {
        let manifest_dir = env!("CARGO_MANIFEST_DIR");
        PathBuf::from(manifest_dir)
            .join("../../tests/fixtures")
            .join(name)
            .join("Oxymakefile.toml")
    }

    fn parse_fixture(name: &str) -> Workflow {
        let path = fixture_path(name);
        let content = std::fs::read_to_string(&path)
            .unwrap_or_else(|e| panic!("Failed to read {}: {}", path.display(), e));
        let mut workflow =
            parse_workflow(&content, &path).unwrap_or_else(|e| panic!("Parse failed: {e}"));
        for warning in &mut workflow.warnings {
            *warning = warning.replace(
                path.to_str().unwrap(),
                &format!("tests/fixtures/{name}/Oxymakefile.toml"),
            );
        }
        let root = path.parent().unwrap().to_str().unwrap().to_owned();
        for origin in workflow.rule_origins.values_mut() {
            let file = origin.file.to_str().unwrap();
            origin.file = PathBuf::from(file.replace(&root, &format!("tests/fixtures/{name}")));
        }
        workflow
    }

    #[test]
    fn workflow_v1_ignores_non_table_env() {
        let workflow = parse_workflow(
            "format_version = \"1\"\nenv = \"ignored\"\n",
            Path::new("test.toml"),
        )
        .unwrap();
        assert!(workflow.global_env.is_empty());
    }

    #[test]
    fn workflow_v2_rejects_non_table_env() {
        let error = parse_workflow(
            "format_version = \"2\"\nox_version = \">=0.7.0\"\nenv = \"python\"\n",
            Path::new("test.toml"),
        )
        .unwrap_err();
        assert!(
            error.to_string().contains("[env]: expected a table"),
            "{error}"
        );
    }

    #[test]
    fn workflow_env_accepts_leading_underscore() {
        let workflow = parse_workflow("[env]\n_PRIVATE = \"1\"\n", Path::new("test.toml")).unwrap();
        assert_eq!(
            workflow.global_env,
            BTreeMap::from([("_PRIVATE".into(), "1".into())])
        );
    }

    #[test]
    fn workflow_env_rejects_invalid_names() {
        for name in ["BAD-NAME", "1ABC"] {
            let error = parse_workflow(
                &format!("[env]\n\"{name}\" = \"1\"\n"),
                Path::new("test.toml"),
            )
            .unwrap_err();
            assert!(
                error
                    .to_string()
                    .contains("environment variable names must match"),
                "{name}: {error}"
            );
        }
    }

    #[test]
    fn workflow_env_merges_with_rule_override() {
        let workflow = parse_workflow(
            r#"
[env]
SHARED = "workflow"
OVERRIDE = "workflow"

[rule.demo]
output = ["out.txt"]
shell = "true"
env = { OVERRIDE = "rule" }
"#,
            Path::new("Oxymakefile.toml"),
        )
        .unwrap();

        assert_eq!(workflow.rules[0].env["SHARED"], "workflow");
        assert_eq!(workflow.rules[0].env["OVERRIDE"], "rule");
    }

    #[test]
    fn root_environment_variables_apply_to_included_rules() {
        let dir = tempfile::tempdir().unwrap();
        let child = dir.path().join("child.toml");
        std::fs::write(
            &child,
            "[rule.child]\noutput=['out.txt']\nshell='true'\nenv={LOCAL='child'}\n",
        )
        .unwrap();
        let root = dir.path().join("Oxymakefile.toml");
        let workflow =
            parse_workflow("include=['child.toml']\n[env]\nSHARED='root'\n", &root).unwrap();

        assert_eq!(workflow.rules[0].env["SHARED"], "root");
        assert_eq!(workflow.rules[0].env["LOCAL"], "child");
    }

    #[test]
    fn parse_simple_fixture() {
        let wf = parse_fixture("simple");
        assert_debug_snapshot!(wf);
    }

    #[test]
    fn parse_genomics_fixture() {
        let wf = parse_fixture("genomics");
        assert_debug_snapshot!(wf);
    }

    /// `resume` and what it refuses, before anything is submitted (#72).
    #[test]
    fn a_resume_is_read_with_its_default_notice() {
        let toml = r#"
[rule.train]
output = ["model.pt"]
resources = { time = "20:00:00" }
resume = { attempts = 10 }
shell = "python train.py"
"#;
        let wf = parse_workflow(toml, Path::new("test.toml")).unwrap();
        assert_eq!(
            wf.rules[0].resume,
            Some(Resume {
                attempts: 10,
                notice: Resume::DEFAULT_NOTICE,
            })
        );
    }

    /// The bounds themselves are accepted: two executions, the longest notice
    /// SLURM takes, one second more than a minute between notice and limit.
    #[test]
    fn a_resume_is_accepted_up_to_its_bounds_and_no_further() {
        let parse = |time: &str, notice: &str| {
            let toml = format!(
                "[rule.train]\noutput = [\"model.pt\"]\nshell = \"python train.py\"\n\
                 resources = {{ time = \"{time}\" }}\n\
                 resume = {{ attempts = 2, notice = \"{notice}\" }}\n"
            );
            parse_workflow(&toml, Path::new("test.toml"))
                .map(|workflow| workflow.rules[0].resume.unwrap())
        };
        assert_eq!(
            parse("0:10:00", "539s").unwrap(),
            Resume {
                attempts: 2,
                notice: Duration::from_secs(539),
            }
        );
        assert!(parse("0:10:00", "540s").is_err());
        assert_eq!(
            parse("100:00:00", "65535s").unwrap().notice,
            Duration::from_secs(65_535)
        );
        assert!(parse("100:00:00", "65536s").is_err());
    }

    #[test]
    fn a_rule_inherits_the_time_limit_its_resume_needs_from_its_class() {
        let toml = r#"
format_version = "2"
ox_version = ">=0.7.0"

[resource_classes.gpu]
time = "20:00:00"

[rule.train]
output = ["model.pt"]
resource_class = "gpu"
resume = { attempts = 3, notice = "10m" }
shell = "python train.py"
"#;
        let wf = parse_workflow(toml, Path::new("test.toml")).unwrap();
        assert_eq!(wf.rules[0].resume.unwrap().attempts, 3);
    }

    #[test]
    fn a_resume_that_could_never_work_is_refused_by_name() {
        let cases: [(&str, &str, &str); 6] = [
            (
                "one execution is not a resume",
                r#"resources = { time = "2:00:00" }
resume = { attempts = 1 }"#,
                "rule.train.resume.attempts",
            ),
            (
                "nothing would send the notice",
                "resume = { attempts = 3 }",
                "rule.train.resume",
            ),
            (
                "the notice is as long as the limit",
                r#"resources = { time = "0:10:00" }
resume = { attempts = 3, notice = "10m" }"#,
                "rule.train.resume.notice",
            ),
            (
                "the notice leaves less than the minute SLURM may send it early in",
                r#"resources = { time = "0:02:00" }
resume = { attempts = 3, notice = "90s" }"#,
                "rule.train.resume.notice",
            ),
            (
                "no limit at all is no limit to bound",
                r#"resources = { time = "UNLIMITED" }
resume = { attempts = 3 }"#,
                "rule.train.resources.time",
            ),
            (
                "SLURM takes no notice that long",
                r#"resources = { time = "100:00:00" }
resume = { attempts = 3, notice = "20h" }"#,
                "rule.train.resume.notice",
            ),
        ];
        for (why, lines, field) in cases {
            let toml = format!(
                "[rule.train]\noutput = [\"model.pt\"]\n{lines}\nshell = \"python train.py\"\n"
            );
            let error = parse_workflow(&toml, Path::new("test.toml")).unwrap_err();
            match &error {
                ParseError::InvalidField { field: named, .. } => {
                    assert_eq!(named, field, "{why}: {error}")
                }
                other => panic!("{why}: {other}"),
            }
        }
    }

    #[test]
    fn format_version_defaults_to_1_when_absent() {
        let toml = r#"
ox_version = "0.1"

[rule.noop]
input = ["a.txt"]
output = ["b.txt"]
shell = "cp {input} {output}"
"#;
        let wf = parse_workflow(toml, Path::new("test.toml")).unwrap();
        assert_eq!(wf.format_version, "1");
    }

    #[test]
    fn format_version_is_read_from_toml_when_present() {
        let toml = r#"
ox_version = "0.1"
format_version = "1"

[rule.noop]
input = ["a.txt"]
output = ["b.txt"]
shell = "cp {input} {output}"
"#;
        let wf = parse_workflow(toml, Path::new("test.toml")).unwrap();
        assert_eq!(wf.format_version, "1");
    }

    #[test]
    fn format_version_rejects_unknown_schema() {
        let toml = r#"
format_version = "2-rc"

[rule.noop]
input = ["a.txt"]
output = ["b.txt"]
shell = "cp {input} {output}"
"#;
        let error = parse_workflow(toml, Path::new("test.toml")).unwrap_err();
        assert!(
            error
                .to_string()
                .contains("unsupported format_version 2-rc")
        );
    }

    #[test]
    fn parse_minimal_rule() {
        let toml = r#"
ox_version = "0.1"

[rule.build]
input = ["src/main.rs"]
output = ["target/main"]
shell = "rustc {input} -o {output}"
"#;
        let wf = parse_workflow(toml, Path::new("test.toml")).unwrap();
        assert_eq!(wf.rules.len(), 1);
        assert_eq!(wf.rules[0].name.as_str(), "build");
        assert!(matches!(
            wf.rules[0].execution,
            ExecutionBlock::Shell { .. }
        ));
    }

    #[test]
    fn parse_call_mode() {
        let toml = r#"
[rule.transform]
input = ["data.csv"]
output = ["out.parquet"]
lang = "python"
call = "my_module:transform"
"#;
        let wf = parse_workflow(toml, Path::new("test.toml")).unwrap();
        assert!(matches!(wf.rules[0].execution, ExecutionBlock::Call { .. }));
    }

    #[test]
    fn parse_run_mode() {
        let toml = r#"
[rule.inline]
input = ["data.csv"]
output = ["out.csv"]
lang = "python"
run = "import pandas; pandas.read_csv('data.csv').to_csv('out.csv')"
"#;
        let wf = parse_workflow(toml, Path::new("test.toml")).unwrap();
        assert!(matches!(wf.rules[0].execution, ExecutionBlock::Run { .. }));
    }

    #[test]
    fn parse_script_mode() {
        let toml = r#"
[rule.run_script]
input = ["data.csv"]
output = ["out.csv"]
script = "scripts/process.py"
"#;
        let wf = parse_workflow(toml, Path::new("test.toml")).unwrap();
        assert!(matches!(
            wf.rules[0].execution,
            ExecutionBlock::Script { .. }
        ));
    }

    #[test]
    fn error_conflicting_execution() {
        let toml = r#"
[rule.bad]
input = ["a.txt"]
output = ["b.txt"]
shell = "echo hi"
call = "mod:func"
lang = "python"
"#;
        let err = parse_workflow(toml, Path::new("test.toml")).unwrap_err();
        assert!(matches!(err, ParseError::ConflictingExecution { .. }));
    }

    #[test]
    fn error_invalid_toml() {
        let toml = "this is not valid toml [[[";
        let err = parse_workflow(toml, Path::new("test.toml")).unwrap_err();
        assert!(matches!(err, ParseError::Toml { .. }));
    }

    #[test]
    fn parse_input_string_array() {
        let toml = r#"
[rule.test]
input = ["a.txt", "b.txt"]
output = ["c.txt"]
shell = "cat {input} > {output}"
"#;
        let wf = parse_workflow(toml, Path::new("test.toml")).unwrap();
        assert_eq!(wf.rules[0].inputs.len(), 2);
        assert_eq!(wf.rules[0].inputs[0].pattern, "a.txt");
        assert!(wf.rules[0].inputs[0].name.is_none());
    }

    #[test]
    fn parse_input_object_array() {
        let toml = r#"
[rule.test]
input = [{ path = "data.parquet", format = "parquet", name = "features" }]
output = ["out.csv"]
shell = "process {input}"
"#;
        let wf = parse_workflow(toml, Path::new("test.toml")).unwrap();
        assert_eq!(wf.rules[0].inputs.len(), 1);
        assert_eq!(wf.rules[0].inputs[0].pattern, "data.parquet");
        assert_eq!(wf.rules[0].inputs[0].format.as_deref(), Some("parquet"));
        assert_eq!(wf.rules[0].inputs[0].name.as_deref(), Some("features"));
    }

    #[test]
    fn parse_input_named_map() {
        let toml = r#"
[rule.test]
output = ["out.csv"]
lang = "python"
call = "mod:func"

[rule.test.input]
features = "features/{sample}.parquet"
labels = "labels/{sample}.csv"
"#;
        let wf = parse_workflow(toml, Path::new("test.toml")).unwrap();
        assert_eq!(wf.rules[0].inputs.len(), 2);
        let names: Vec<_> = wf.rules[0]
            .inputs
            .iter()
            .filter_map(|i| i.name.as_deref())
            .collect();
        assert!(names.contains(&"features"));
        assert!(names.contains(&"labels"));
    }

    #[test]
    fn parse_error_strategy_string() {
        let toml = r#"
[rule.test]
input = ["a.txt"]
output = ["b.txt"]
shell = "cp {input} {output}"
error_strategy = "ignore"
"#;
        let wf = parse_workflow(toml, Path::new("test.toml")).unwrap();
        assert_eq!(wf.rules[0].error_strategy, ErrorStrategy::Ignore);
    }

    #[test]
    fn parse_error_strategy_object() {
        let toml = r#"
[rule.test]
input = ["a.txt"]
output = ["b.txt"]
shell = "cp {input} {output}"

[rule.test.error_strategy]
retry = 3
backoff = "exponential"
"#;
        let wf = parse_workflow(toml, Path::new("test.toml")).unwrap();
        assert_eq!(
            wf.rules[0].error_strategy,
            ErrorStrategy::Retry {
                count: 3,
                backoff: Backoff::Exponential,
            }
        );
    }

    #[test]
    fn parse_error_strategy_jitter_rejected() {
        let toml = r#"
[rule.test]
input = ["a.txt"]
output = ["b.txt"]
shell = "cp {input} {output}"

[rule.test.error_strategy]
retry = 3
backoff = "exponential"
jitter = true
"#;
        let err = parse_workflow(toml, Path::new("test.toml")).unwrap_err();
        let msg = err.to_string();
        assert!(
            msg.contains("jitter"),
            "error should mention jitter, got: {msg}"
        );
    }

    #[test]
    fn parse_aggregation_rule_no_execution() {
        let toml = r#"
[rule.all]
input = ["results/{sample}.txt"]
"#;
        let wf = parse_workflow(toml, Path::new("test.toml")).unwrap();
        assert_eq!(wf.rules.len(), 1);
        // Aggregation rules get a no-op shell
        assert!(matches!(
            wf.rules[0].execution,
            ExecutionBlock::Shell { ref command } if command.is_empty()
        ));
    }

    #[test]
    fn parse_config_values() {
        let toml = r#"
ox_version = "0.1"

[config]
samples = ["A", "B", "C"]
lookbacks = [5, 10, 20]
"#;
        let wf = parse_workflow(toml, Path::new("test.toml")).unwrap();
        assert!(matches!(
            wf.config.get("samples"),
            Some(ConfigValue::List(v)) if v == &["A", "B", "C"]
        ));
        assert!(matches!(
            wf.config.get("lookbacks"),
            Some(ConfigValue::List(v)) if v == &["5", "10", "20"]
        ));
    }

    #[test]
    fn parse_config_file_source_missing_file_errors() {
        let toml = r#"
[config]
symbols = { source = "symbols.csv", key = "ticker" }
"#;
        let err = parse_workflow(toml, Path::new("test.toml"));
        assert!(err.is_err(), "should error when source file doesn't exist");
        let msg = err.unwrap_err().to_string();
        assert!(msg.contains("symbols"), "error should mention config key");
        assert!(
            msg.contains("symbols.csv"),
            "error should mention file path"
        );
    }

    #[test]
    fn parse_config_file_source_tsv() {
        let dir = tempfile::tempdir().unwrap();
        let tsv = dir.path().join("units.tsv");
        std::fs::write(
            &tsv,
            "sample_name\tgroup\nA\tcontrol\nB\ttreatment\nC\tcontrol\n",
        )
        .unwrap();
        let oxf = dir.path().join("Oxymakefile.toml");
        let toml = r#"
[config]
samples = { source = "units.tsv", key = "sample_name" }
"#;
        let wf = parse_workflow(toml, &oxf).unwrap();
        assert_eq!(
            wf.config.get("samples"),
            Some(&ConfigValue::List(vec!["A".into(), "B".into(), "C".into()]))
        );
    }

    #[test]
    fn parse_config_file_source_csv_with_columns() {
        let dir = tempfile::tempdir().unwrap();
        let csv = dir.path().join("data.csv");
        std::fs::write(
            &csv,
            "name,color,size\nalpha,red,10\nbeta,blue,20\nalpha,green,30\n",
        )
        .unwrap();
        let oxf = dir.path().join("Oxymakefile.toml");
        let toml = r#"
[config]
items = { source = "data.csv", key = "name", columns = ["color"] }
"#;
        let wf = parse_workflow(toml, &oxf).unwrap();
        assert_eq!(
            wf.config.get("items"),
            Some(&ConfigValue::List(vec!["alpha".into(), "beta".into()]))
        );
        assert_eq!(
            wf.config.get("color"),
            Some(&ConfigValue::List(vec![
                "red".into(),
                "blue".into(),
                "green".into()
            ]))
        );
    }

    #[test]
    fn parse_config_file_source_missing_column_errors() {
        let dir = tempfile::tempdir().unwrap();
        let tsv = dir.path().join("units.tsv");
        std::fs::write(&tsv, "sample_name\tgroup\nA\tcontrol\n").unwrap();
        let oxf = dir.path().join("Oxymakefile.toml");
        let toml = r#"
[config]
samples = { source = "units.tsv", key = "nonexistent" }
"#;
        let err = parse_workflow(toml, &oxf);
        assert!(err.is_err(), "should error when key column not found");
        let msg = err.unwrap_err().to_string();
        assert!(
            msg.contains("nonexistent"),
            "error should mention column name"
        );
        assert!(
            msg.contains("sample_name"),
            "error should list available columns"
        );
    }

    #[test]
    fn parse_config_file_source_empty_rows_skipped() {
        let dir = tempfile::tempdir().unwrap();
        let tsv = dir.path().join("units.tsv");
        std::fs::write(&tsv, "id\n\nA\n\nB\n\n").unwrap();
        let oxf = dir.path().join("Oxymakefile.toml");
        let toml = r#"
[config]
ids = { source = "units.tsv", key = "id" }
"#;
        let wf = parse_workflow(toml, &oxf).unwrap();
        assert_eq!(
            wf.config.get("ids"),
            Some(&ConfigValue::List(vec!["A".into(), "B".into()]))
        );
    }

    #[test]
    fn parse_config_file_source_rejects_blank_header_and_skips_empty_values() {
        let dir = tempfile::tempdir().unwrap();
        let blank_header = dir.path().join("blank.csv");
        std::fs::write(&blank_header, "   \nA\n").unwrap();
        let oxf = dir.path().join("Oxymakefile.toml");
        let err = parse_workflow(
            "[config]\nitems = { source = \"blank.csv\", key = \"id\" }\n",
            &oxf,
        )
        .unwrap_err();
        assert!(matches!(err, ParseError::ConfigFileRead { .. }));
        assert!(err.to_string().contains("file is empty"));

        let csv = dir.path().join("items.csv");
        std::fs::write(&csv, "id,color\nA,red\n,\nA,red\nB,blue\n").unwrap();
        let wf = parse_workflow(
            "[config]\nitems = { source = \"items.csv\", key = \"id\", columns = [\"color\"] }\n",
            &oxf,
        )
        .unwrap();
        assert_eq!(
            wf.config.get("items"),
            Some(&ConfigValue::List(vec!["A".into(), "B".into()]))
        );
        assert_eq!(
            wf.config.get("color"),
            Some(&ConfigValue::List(vec!["red".into(), "blue".into()]))
        );
    }

    #[test]
    fn parse_executor_slurm_config_preserves_all_fields() {
        let toml = r#"
[executor.slurm]
mode = "rest"
api_url = "http://slurm.example:6820"
token_cmd = "scontrol token lifespan=3600"
partition = "gpu"
account = "research"
qos = "high"
staging_dir = "/scratch/ox"
extra_flags = ["--exclusive", "--gres=gpu:1"]
omit_flags = ["--mem", "--mem-per-cpu"]
poll_interval = 15
"#;
        let wf = parse_workflow(toml, Path::new("test.toml")).unwrap();
        assert_eq!(
            wf.executor_config.slurm,
            Some(SlurmExecutorToml {
                mode: Some("rest".into()),
                api_url: Some("http://slurm.example:6820".into()),
                token_cmd: Some("scontrol token lifespan=3600".into()),
                partition: Some("gpu".into()),
                account: Some("research".into()),
                qos: Some("high".into()),
                staging_dir: Some("/scratch/ox".into()),
                extra_flags: vec!["--exclusive".into(), "--gres=gpu:1".into()],
                omit_flags: vec!["--mem".into(), "--mem-per-cpu".into()],
                poll_interval: Some(15),
                job_array: None,
            })
        );
    }

    /// `poll_interval` is seconds, a whole number of at least one. Anything
    /// else is a mistake the operator must see when the file is read (#70).
    #[test]
    fn poll_interval_is_a_whole_number_of_seconds_between_one_and_a_day() {
        for entry in [
            "0",
            "-1",
            "1.5",
            "\"30\"",
            "true",
            "86401",
            "9223372036854775807",
        ] {
            let toml = format!("[executor.slurm]\npoll_interval = {entry}\n");
            let error = parse_workflow(&toml, Path::new("test.toml"))
                .expect_err(&format!("{entry} was accepted"))
                .to_string();
            assert!(error.contains("poll_interval"), "{entry}: {error}");
        }
        for entry in [1, 86_400] {
            let toml = format!("[executor.slurm]\npoll_interval = {entry}\n");
            let wf = parse_workflow(&toml, Path::new("test.toml")).unwrap();
            assert_eq!(wf.executor_config.slurm.unwrap().poll_interval, Some(entry));
        }
    }

    /// An `omit_flags` entry names one SLURM option: a long name, no value.
    /// Anything else is a mistake the operator must see when the file is read,
    /// not an option silently kept (#70).
    #[test]
    fn omit_flags_rejects_what_is_not_an_option_name() {
        for (entry, expected) in [
            ("mem", "long option name"),
            ("-C", "long option name"),
            ("--", "long option name"),
            ("--mem 512", "long option name"),
            ("--mem=512M", "without a value"),
        ] {
            let toml = format!("[executor.slurm]\nomit_flags = [{entry:?}]\n");
            let error = parse_workflow(&toml, Path::new("test.toml"))
                .expect_err(&format!("{entry:?} must be refused"))
                .to_string();
            assert!(error.contains("omit_flags"), "{entry:?}: {error}");
            assert!(error.contains(expected), "{entry:?}: {error}");
        }
        let toml = "[executor.slurm]\nomit_flags = [\"--mem-per-gpu\"]\n";
        assert!(
            parse_workflow(toml, Path::new("test.toml")).is_ok(),
            "a long option name alone is accepted"
        );
    }

    /// `[executor.slurm.job_array]`: whether a sweep of one rule becomes one
    /// job array, and how many of its tasks may run at once (#75).
    #[test]
    fn a_job_array_is_on_by_default_and_may_cap_its_tasks() {
        let toml = "[executor.slurm.job_array]\nenabled = false\nmax_concurrent = 4\n";
        let wf = parse_workflow(toml, Path::new("test.toml")).unwrap();
        assert_eq!(
            wf.executor_config.slurm.unwrap().job_array,
            Some(SlurmJobArrayToml {
                enabled: Some(false),
                max_concurrent: Some(4),
            })
        );
        // Neither key is required, and the table may be left out whole.
        let toml = "[executor.slurm.job_array]\n";
        let wf = parse_workflow(toml, Path::new("test.toml")).unwrap();
        assert_eq!(
            wf.executor_config.slurm.unwrap().job_array,
            Some(SlurmJobArrayToml {
                enabled: None,
                max_concurrent: None,
            })
        );
    }

    /// `max_concurrent` is a whole number of tasks, at least one. Anything
    /// else is a mistake the operator must see when the file is read (#75).
    #[test]
    fn the_cap_on_an_array_is_a_whole_number_of_tasks() {
        for entry in ["0", "-1", "1.5", "\"4\"", "true"] {
            let toml = format!("[executor.slurm.job_array]\nmax_concurrent = {entry}\n");
            let error = parse_workflow(&toml, Path::new("test.toml"))
                .expect_err(&format!("{entry} was accepted"))
                .to_string();
            assert!(error.contains("max_concurrent"), "{entry}: {error}");
        }
        let toml = "[executor.slurm.job_array]\nmax_concurrent = 1\n";
        let wf = parse_workflow(toml, Path::new("test.toml")).unwrap();
        assert_eq!(
            wf.executor_config
                .slurm
                .unwrap()
                .job_array
                .unwrap()
                .max_concurrent,
            Some(1)
        );
    }

    /// In format 2 the same keys are refused, by the name of what replaces
    /// them rather than as unknown ones (#75).
    #[test]
    fn a_key_that_is_not_read_is_refused_by_the_name_of_its_replacement() {
        for (key, replacement) in REPLACED_SLURM_KEYS {
            let toml = format!(
                "format_version = \"2\"\nox_version = \">=0.7.0\"\n\n[executor.slurm]\n{key} = 4\n"
            );
            let error = parse_workflow(&toml, Path::new("test.toml"))
                .expect_err(&format!("{key} was accepted"))
                .to_string();
            assert!(error.contains(key), "{key}: {error}");
            assert!(error.contains(replacement), "{key}: {error}");
        }
        // The table that replaces `max_submit` is itself a key of the schema.
        let toml = "format_version = \"2\"\nox_version = \">=0.7.0\"\n\n\
                    [executor.slurm.job_array]\nenabled = true\nmax_concurrent = 2\n";
        assert!(parse_workflow(toml, Path::new("test.toml")).is_ok());
    }

    /// The keys the guide documented and the executor never read say what
    /// replaces them. In format 1 that is a warning, and the value is still
    /// ignored (#75).
    #[test]
    fn a_key_that_is_not_read_warns_and_names_its_replacement() {
        let toml =
            "[executor.slurm]\nmax_submit = 4\npoll_interval_min = 2\npoll_interval_max = 9\n";
        let wf = parse_workflow(toml, Path::new("test.toml")).unwrap();
        let said = wf.warnings.join("\n");
        for (key, replacement) in REPLACED_SLURM_KEYS {
            let warning = format!("[executor.slurm] {key} is not read; use {replacement} instead");
            assert!(said.contains(&warning), "{key}: {said}");
        }
        // None of them reaches the executor.
        let slurm = wf.executor_config.slurm.unwrap();
        assert_eq!(slurm.poll_interval, None);
        assert_eq!(slurm.job_array, None);
    }

    #[test]
    fn parse_gate() {
        let toml = r#"
[gate.review]
after = ["build"]
before = ["deploy"]
message = "Review the build before deploying"
"#;
        let wf = parse_workflow(toml, Path::new("test.toml")).unwrap();
        assert_eq!(wf.gates.len(), 1);
        assert_eq!(wf.gates[0].name, "review");
        assert_eq!(wf.gates[0].after, vec!["build"]);
        assert_eq!(wf.gates[0].before, vec!["deploy"]);
    }

    /// `exclusive` is the one resource key that takes a boolean, in a rule and
    /// in a resource class, under either schema. The words `sbatch` takes come
    /// through as themselves, and anything else — a number included — stops the
    /// command by name (#89).
    #[test]
    fn a_rule_asks_for_a_node_of_its_own() {
        let body = |value: &str| {
            format!(
                r#"
format_version = "2"
ox_version = ">=0.7.0"

[rule.heavy]
input = ["a.txt"]
output = ["b.txt"]
resources = {{ exclusive = {value} }}
shell = "process {{input}} > {{output}}"
"#
            )
        };
        for (value, expected) in [
            ("true", "true"),
            ("false", "false"),
            ("\"user\"", "user"),
            ("\"mcs\"", "mcs"),
            ("\"topo\"", "topo"),
            ("\"{config.sharing}\"", "{config.sharing}"),
        ] {
            let wf = parse_workflow(&body(value), Path::new("test.toml"))
                .unwrap_or_else(|e| panic!("{value}: {e}"));
            assert_eq!(
                wf.rules[0].resources.get("exclusive"),
                Some(&ResourceValue::Str(expected.into())),
                "{value}"
            );
        }

        // A number is the value the format used to accept and the SLURM
        // backend then dropped with a warning.
        for value in ["1", "0", "\"yes\"", "\"NO\"", "[]"] {
            let error = parse_workflow(&body(value), Path::new("test.toml"))
                .unwrap_err()
                .to_string();
            assert!(error.contains("exclusive"), "{value}: {error}");
        }

        // A resource class can hold it too, and the rule that uses the class
        // asks for the same thing.
        let toml = r#"
format_version = "2"
ox_version = ">=0.7.0"

[resource_classes.whole_node]
cpu = 24
exclusive = true

[rule.heavy]
input = ["a.txt"]
output = ["b.txt"]
resource_class = "whole_node"
shell = "process {input} > {output}"
"#;
        let wf = parse_workflow(toml, Path::new("test.toml")).unwrap();
        assert_eq!(
            wf.rules[0].resources.get("exclusive"),
            Some(&ResourceValue::Str("true".into()))
        );
        let bad = toml.replace("exclusive = true", "exclusive = 2");
        let error = parse_workflow(&bad, Path::new("test.toml"))
            .unwrap_err()
            .to_string();
        assert!(
            error.contains("resource_classes.whole_node.exclusive"),
            "{error}"
        );

        // Schema 1 never reaches the structural check, and is held to the same
        // values by the rule's own parsing.
        let legacy = body("true").replace("format_version = \"2\"", "format_version = \"1\"");
        assert!(parse_workflow(&legacy, Path::new("test.toml")).is_ok());
        let legacy = body("3").replace("format_version = \"2\"", "format_version = \"1\"");
        let error = parse_workflow(&legacy, Path::new("test.toml"))
            .unwrap_err()
            .to_string();
        assert!(error.contains("rule.heavy.resources.exclusive"), "{error}");

        // Every other key still refuses a boolean.
        let other = body("true").replace("exclusive =", "cpu =");
        let error = parse_workflow(&other, Path::new("test.toml"))
            .unwrap_err()
            .to_string();
        assert!(error.contains("invalid resource value"), "{error}");
        assert!(error.contains("rule.heavy.resources.cpu"), "{error}");
    }

    #[test]
    fn parse_resources() {
        let toml = r#"
[rule.heavy]
input = ["a.txt"]
output = ["b.txt"]
shell = "process {input} > {output}"

[rule.heavy.resources]
cpu = 4
mem = "8G"
"#;
        let wf = parse_workflow(toml, Path::new("test.toml")).unwrap();
        assert_eq!(
            wf.rules[0].resources.get("cpu"),
            Some(&ResourceValue::Int(4))
        );
        assert_eq!(
            wf.rules[0].resources.get("mem"),
            Some(&ResourceValue::Str("8G".into()))
        );
    }

    #[test]
    fn schema2_resource_classes_resolve_forward_references_and_overrides() {
        let toml = r#"
format_version = "2"
ox_version = ">=0.7.0"

[rule.one]
output = ["one"]
shell = "echo {threads} {resources.mem} > {output}"
resource_class = "standard"

[rule.two]
output = ["two"]
shell = "echo two > {output}"
resource_class = "standard"
resources = { cpus = 3 }

[rule.three]
output = ["three"]
shell = "echo three > {output}"
resource_class = "standard"

[resource_classes.standard]
cpu = 2
mem = "4G"
"#;
        let wf = parse_workflow(toml, Path::new("test.toml")).unwrap();
        assert_eq!(wf.rules.len(), 3);
        let rule = |name: &str| {
            wf.rules
                .iter()
                .find(|rule| rule.name.as_str() == name)
                .unwrap()
        };
        for rule in [rule("one"), rule("three")] {
            assert_eq!(rule.resources.get("cpu"), Some(&ResourceValue::Int(2)));
            assert_eq!(
                rule.resources.get("mem"),
                Some(&ResourceValue::Str("4G".into()))
            );
        }
        assert_eq!(
            rule("two").resources.get("cpu"),
            Some(&ResourceValue::Int(3))
        );
        assert!(!rule("two").resources.contains_key("cpus"));
        assert_eq!(
            rule("two").resources.get("mem"),
            Some(&ResourceValue::Str("4G".into()))
        );

        let result = ox_core::resolver::resolve(
            &wf.rules,
            &ox_core::resolver::ResolveRequest {
                targets: vec!["one".into()],
                config: Default::default(),
                existing_files: vec![],
            },
        )
        .unwrap();
        assert!(matches!(
            &result.jobs[0].execution,
            ExecutionBlock::Shell { command } if command == "echo 2 4G > one"
        ));
    }

    #[test]
    fn schema2_resource_class_can_be_defined_in_an_include() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("Oxymakefile.toml");
        std::fs::write(
            dir.path().join("classes.toml"),
            "format_version='2'\nox_version='>=0.7.0'\n[resource_classes.shared]\ncpu=6\n",
        )
        .unwrap();
        let toml = "format_version='2'\nox_version='>=0.7.0'\ninclude=['classes.toml']\n[rule.a]\noutput=['a']\nshell='echo {threads} > {output}'\nresource_class='shared'\n";
        let wf = parse_workflow(toml, &root).unwrap();
        assert_eq!(
            wf.rules[0].resources.get("cpu"),
            Some(&ResourceValue::Int(6))
        );
    }

    #[test]
    fn schema2_resource_class_errors_are_specific() {
        let unknown = "format_version='2'\nox_version='>=0.7.0'\n[rule.build]\noutput=['x']\nshell='touch x'\nresource_class='missing'\n";
        let err = parse_workflow(unknown, Path::new("root.toml")).unwrap_err();
        let message = err.to_string();
        assert!(
            message.contains("build") && message.contains("missing"),
            "{message}"
        );

        let aliases = "format_version='2'\nox_version='>=0.7.0'\n[rule.build]\noutput=['x']\nshell='touch x'\nresources={cpu=1,cpus=2}\n";
        let err = parse_workflow(aliases, Path::new("root.toml")).unwrap_err();
        let message = err.to_string();
        assert!(
            message.contains("build") && message.contains("cpu") && message.contains("cpus"),
            "{message}"
        );

        let invalid = "format_version='2'\nox_version='>=0.7.0'\n[resource_classes.bad]\nparent='base'\ncpu=1\n";
        let err = parse_workflow(invalid, Path::new("root.toml")).unwrap_err();
        let message = err.to_string();
        assert!(
            message.contains("bad") && message.contains("parent"),
            "{message}"
        );
    }

    #[test]
    fn duplicate_resource_classes_name_both_origins() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("Oxymakefile.toml");
        for name in ["first.toml", "second.toml"] {
            std::fs::write(
                dir.path().join(name),
                "format_version='2'\nox_version='>=0.7.0'\n[resource_classes.shared]\ncpu=2\n",
            )
            .unwrap();
        }
        let toml =
            "format_version='2'\nox_version='>=0.7.0'\ninclude=['first.toml','second.toml']\n";
        let err = parse_workflow(toml, &root).unwrap_err();
        let message = err.to_string();
        assert!(
            message.contains("shared")
                && message.contains("first.toml")
                && message.contains("second.toml"),
            "{message}"
        );
    }

    #[test]
    fn schema1_resource_class_keys_keep_legacy_unknown_field_behaviour() {
        let toml = "format_version='1'\n[resource_classes.shared]\ncpu=8\n[rule.a]\noutput=['a']\nshell='touch a'\nresource_class='shared'\n";
        let wf = parse_workflow(toml, Path::new("legacy.toml")).unwrap();
        assert!(wf.rules[0].resources.is_empty());

        let malformed_unknowns = "format_version='1'\nresource_classes='ignored'\n[rule.a]\noutput=['a']\nshell='touch a'\nresource_class=42\n";
        let wf = parse_workflow(malformed_unknowns, Path::new("legacy.toml")).unwrap();
        assert!(wf.rules[0].resources.is_empty());
    }

    #[test]
    fn parse_environment_uv() {
        let toml = r#"
[rule.py]
input = ["a.csv"]
output = ["b.csv"]
lang = "python"
call = "mod:func"

[rule.py.environment]
uv = "requirements.txt"
"#;
        let wf = parse_workflow(toml, Path::new("test.toml")).unwrap();
        assert_eq!(
            wf.rules[0].environment,
            Some(EnvSpec::Uv {
                project: None,
                requirements: Some("requirements.txt".into()),
            })
        );
    }

    #[test]
    fn parse_environment_uv_empty_string() {
        let toml = r#"
[rule.py]
input = ["a.csv"]
output = ["b.csv"]
lang = "python"
call = "mod:func"

[rule.py.environment]
uv = ""
"#;
        let wf = parse_workflow(toml, Path::new("test.toml")).unwrap();
        assert_eq!(
            wf.rules[0].environment,
            Some(EnvSpec::Uv {
                project: None,
                requirements: None,
            })
        );
    }

    #[test]
    fn parse_environment_uv_pyproject_toml() {
        let toml = r#"
[rule.py]
input = ["a.csv"]
output = ["b.csv"]
lang = "python"
call = "mod:func"

[rule.py.environment]
uv = "pyproject.toml"
"#;
        let wf = parse_workflow(toml, Path::new("test.toml")).unwrap();
        // Regression (#8): the project file must be kept in the spec so the
        // cache key can hash it; it is still not passed as a requirements
        // flag.
        assert_eq!(
            wf.rules[0].environment,
            Some(EnvSpec::Uv {
                project: Some("pyproject.toml".into()),
                requirements: None,
            })
        );
    }

    #[test]
    fn parse_timeout() {
        let toml = r#"
[rule.slow]
input = ["a.txt"]
output = ["b.txt"]
shell = "sleep 100 && cp {input} {output}"
timeout = "30m"
"#;
        let wf = parse_workflow(toml, Path::new("test.toml")).unwrap();
        assert_eq!(wf.rules[0].timeout, Some(Duration::from_secs(1800)));
    }

    #[test]
    fn parse_wildcard_constraints() {
        let toml = r#"
[rule.test]
input = ["data/{sample}.csv"]
output = ["out/{sample}.txt"]
shell = "process {input} > {output}"

[rule.test.wildcard_constraints]
sample = "[A-Z]+"
"#;
        let wf = parse_workflow(toml, Path::new("test.toml")).unwrap();
        assert_eq!(
            wf.rules[0].wildcard_constraints.get("sample"),
            Some(&"[A-Z]+".to_string())
        );
    }

    #[test]
    fn parse_duration_variants() {
        assert_eq!(parse_duration("30s"), Some(Duration::from_secs(30)));
        assert_eq!(parse_duration("5m"), Some(Duration::from_secs(300)));
        assert_eq!(parse_duration("2h"), Some(Duration::from_secs(7200)));
        assert_eq!(parse_duration("1d"), Some(Duration::from_secs(86400)));
        assert_eq!(parse_duration(""), None);
    }

    // -----------------------------------------------------------------------
    // Additional tests for 100% line coverage
    // -----------------------------------------------------------------------

    #[test]
    fn parse_duration_bare_number() {
        // No suffix => assumes seconds
        assert_eq!(parse_duration("42"), Some(Duration::from_secs(42)));
    }

    #[test]
    fn parse_duration_invalid_number() {
        assert_eq!(parse_duration("notanumber_s"), None);
    }

    #[test]
    fn parse_config_scalar_string() {
        let toml = r#"
[config]
name = "hello"
"#;
        let wf = parse_workflow(toml, Path::new("test.toml")).unwrap();
        assert_eq!(
            wf.config.get("name"),
            Some(&ConfigValue::Scalar("hello".to_string()))
        );
    }

    #[test]
    fn parse_config_scalar_integer() {
        let toml = r#"
[config]
count = 42
"#;
        let wf = parse_workflow(toml, Path::new("test.toml")).unwrap();
        assert_eq!(
            wf.config.get("count"),
            Some(&ConfigValue::Scalar("42".to_string()))
        );
    }

    #[test]
    fn parse_config_scalar_float() {
        let toml = r#"
[config]
ratio = 3.14
"#;
        let wf = parse_workflow(toml, Path::new("test.toml")).unwrap();
        assert_eq!(
            wf.config.get("ratio"),
            Some(&ConfigValue::Scalar("3.14".to_string()))
        );
    }

    #[test]
    fn parse_config_scalar_boolean() {
        let toml = r#"
[config]
flag = true
"#;
        let wf = parse_workflow(toml, Path::new("test.toml")).unwrap();
        assert_eq!(
            wf.config.get("flag"),
            Some(&ConfigValue::Scalar("true".to_string()))
        );
    }

    #[test]
    fn parse_config_scalar_datetime() {
        let toml = r#"
[config]
date = 2024-01-15
"#;
        let wf = parse_workflow(toml, Path::new("test.toml")).unwrap();
        assert_eq!(
            wf.config.get("date"),
            Some(&ConfigValue::Scalar("2024-01-15".to_string()))
        );
    }

    #[test]
    fn parse_config_table_fallback() {
        // Table without source/key fields falls back to Scalar serialization
        let toml = r#"
[config]
[config.nested]
x = "y"
"#;
        let wf = parse_workflow(toml, Path::new("test.toml")).unwrap();
        assert!(matches!(
            wf.config.get("nested"),
            Some(ConfigValue::Scalar(_))
        ));
    }

    #[test]
    fn parse_config_array_with_floats() {
        let toml = r#"
[config]
thresholds = [1.5, 2.5]
"#;
        let wf = parse_workflow(toml, Path::new("test.toml")).unwrap();
        assert!(matches!(
            wf.config.get("thresholds"),
            Some(ConfigValue::List(v)) if v == &["1.5", "2.5"]
        ));
    }

    #[test]
    fn parse_config_array_with_booleans() {
        // Boolean in array hits the `other => other.to_string()` branch
        let toml = r#"
[config]
flags = [true, false]
"#;
        let wf = parse_workflow(toml, Path::new("test.toml")).unwrap();
        assert!(matches!(
            wf.config.get("flags"),
            Some(ConfigValue::List(v)) if v == &["true", "false"]
        ));
    }

    #[test]
    fn parse_log_config() {
        let toml = r#"
[rule.test]
input = ["a.txt"]
output = ["b.txt"]
shell = "cat a.txt > b.txt"

[rule.test.log]
stdout = "logs/out.log"
stderr = "logs/err.log"
"#;
        let wf = parse_workflow(toml, Path::new("test.toml")).unwrap();
        assert_eq!(wf.rules[0].log.stdout.as_deref(), Some("logs/out.log"));
        assert_eq!(wf.rules[0].log.stderr.as_deref(), Some("logs/err.log"));
    }

    #[test]
    fn parse_input_single_string() {
        let toml = r#"
[rule.test]
input = "single.txt"
output = ["b.txt"]
shell = "cat single.txt > b.txt"
"#;
        let wf = parse_workflow(toml, Path::new("test.toml")).unwrap();
        assert_eq!(wf.rules[0].inputs.len(), 1);
        assert_eq!(wf.rules[0].inputs[0].pattern, "single.txt");
        assert!(wf.rules[0].inputs[0].name.is_none());
        assert!(wf.rules[0].inputs[0].format.is_none());
    }

    #[test]
    fn parse_input_array_with_non_string_item() {
        // An integer in the input array hits the `_ => None` branch
        // We test via the internal function directly for the edge case
        let val = toml::Value::Array(vec![
            toml::Value::String("a.txt".into()),
            toml::Value::Integer(42),
        ]);
        let inputs = parse_inputs(&Some(val));
        assert_eq!(inputs.len(), 1);
        assert_eq!(inputs[0].pattern, "a.txt");
    }

    #[test]
    fn parse_input_unexpected_type() {
        // Integer value for input hits the `_ => Vec::new()` fallback
        let val = toml::Value::Integer(99);
        let inputs = parse_inputs(&Some(val));
        assert!(inputs.is_empty());
    }

    #[test]
    fn parse_output_single_string() {
        let toml = r#"
[rule.test]
input = ["a.txt"]
output = "result.txt"
shell = "cat a.txt > result.txt"
"#;
        let wf = parse_workflow(toml, Path::new("test.toml")).unwrap();
        assert_eq!(wf.rules[0].outputs.len(), 1);
        assert_eq!(wf.rules[0].outputs[0].pattern, "result.txt");
        assert!(wf.rules[0].outputs[0].name.is_none());
    }

    #[test]
    fn parse_output_unexpected_type() {
        // Integer value for output hits the `_ => Ok(Vec::new())` fallback
        let val = toml::Value::Integer(99);
        let outputs = parse_outputs(&Some(val)).unwrap();
        assert!(outputs.is_empty());
    }

    #[test]
    fn parse_output_array_with_non_string_item() {
        // Non-string/non-table item in output array
        let val = toml::Value::Array(vec![
            toml::Value::String("a.txt".into()),
            toml::Value::Integer(42),
        ]);
        let outputs = parse_outputs(&Some(val)).unwrap();
        assert_eq!(outputs.len(), 1);
        assert_eq!(outputs[0].pattern, "a.txt");
    }

    #[test]
    fn parse_output_table_item_with_all_fields() {
        let toml = r#"
[rule.test]
input = ["a.txt"]
shell = "process a.txt"
output = [
    { path = "out.parquet", format = "parquet", name = "features", lifecycle = "temporary", materialize = "never" },
    { path = "report.csv", lifecycle = "protected", materialize = "final" },
    { path = "data.json", materialize = "auto" },
]
"#;
        let wf = parse_workflow(toml, Path::new("test.toml")).unwrap();
        assert_eq!(wf.rules[0].outputs.len(), 3);

        let o0 = &wf.rules[0].outputs[0];
        assert_eq!(o0.pattern, "out.parquet");
        assert_eq!(o0.format.as_deref(), Some("parquet"));
        assert_eq!(o0.name.as_deref(), Some("features"));
        assert_eq!(o0.lifecycle, OutputLifecycle::Temporary);
        assert_eq!(o0.materialize, MaterializePolicy::Never);

        let o1 = &wf.rules[0].outputs[1];
        assert_eq!(o1.pattern, "report.csv");
        assert_eq!(o1.lifecycle, OutputLifecycle::Protected);
        assert_eq!(o1.materialize, MaterializePolicy::Final);

        let o2 = &wf.rules[0].outputs[2];
        assert_eq!(o2.materialize, MaterializePolicy::Auto);
    }

    #[test]
    fn parse_output_named_table_preserves_names_and_patterns() {
        let toml = r#"
[rule.test]
shell = "process"

[rule.test.output]
counts = "results/{sample}.counts"
report = "results/{sample}.html"
"#;
        let wf = parse_workflow(toml, Path::new("test.toml")).unwrap();
        assert_eq!(wf.rules[0].outputs.len(), 2);
        assert!(wf.rules[0].outputs.iter().any(|output| {
            output.name.as_deref() == Some("counts") && output.pattern == "results/{sample}.counts"
        }));
        assert!(wf.rules[0].outputs.iter().any(|output| {
            output.name.as_deref() == Some("report") && output.pattern == "results/{sample}.html"
        }));
    }

    #[test]
    fn parse_lifecycle_variants() {
        assert_eq!(
            parse_lifecycle("temporary").unwrap(),
            OutputLifecycle::Temporary
        );
        assert_eq!(
            parse_lifecycle("protected").unwrap(),
            OutputLifecycle::Protected
        );
        assert_eq!(
            parse_lifecycle("permanent").unwrap(),
            OutputLifecycle::Permanent
        );
    }

    #[test]
    fn parse_lifecycle_rejects_unknown() {
        let err = parse_lifecycle("temporarry").unwrap_err();
        assert!(matches!(err, ParseError::InvalidField { .. }));
        let msg = err.to_string();
        assert!(
            msg.contains("temporarry"),
            "error should contain the invalid value"
        );
        assert!(
            msg.contains("lifecycle"),
            "error should mention the field name"
        );
    }

    #[test]
    fn parse_materialize_policy_variants() {
        assert_eq!(
            parse_materialize_policy("auto").unwrap(),
            MaterializePolicy::Auto
        );
        assert_eq!(
            parse_materialize_policy("never").unwrap(),
            MaterializePolicy::Never
        );
        assert_eq!(
            parse_materialize_policy("final").unwrap(),
            MaterializePolicy::Final
        );
        assert_eq!(
            parse_materialize_policy("always").unwrap(),
            MaterializePolicy::Always
        );
    }

    #[test]
    fn parse_materialize_policy_rejects_unknown() {
        let err = parse_materialize_policy("alwayz").unwrap_err();
        assert!(matches!(err, ParseError::InvalidField { .. }));
        let msg = err.to_string();
        assert!(
            msg.contains("alwayz"),
            "error should contain the invalid value"
        );
        assert!(
            msg.contains("materialize"),
            "error should mention the field name"
        );
    }

    #[test]
    fn error_invalid_lifecycle_in_workflow() {
        let toml = r#"
[rule.test]
input = ["a.txt"]
shell = "cat a.txt"
output = [
    { path = "out.txt", lifecycle = "temporarry" },
]
"#;
        let err = parse_workflow(toml, Path::new("test.toml")).unwrap_err();
        assert!(matches!(err, ParseError::InvalidField { .. }));
        assert!(err.to_string().contains("temporarry"));
    }

    #[test]
    fn error_invalid_materialize_in_workflow() {
        let toml = r#"
[rule.test]
input = ["a.txt"]
shell = "cat a.txt"
output = [
    { path = "out.txt", materialize = "alwayz" },
]
"#;
        let err = parse_workflow(toml, Path::new("test.toml")).unwrap_err();
        assert!(matches!(err, ParseError::InvalidField { .. }));
        assert!(err.to_string().contains("alwayz"));
    }

    #[test]
    fn error_missing_execution() {
        // Rule with output but no execution mode
        let toml = r#"
[rule.bad]
output = ["b.txt"]
"#;
        let err = parse_workflow(toml, Path::new("test.toml")).unwrap_err();
        assert!(matches!(err, ParseError::MissingExecution { .. }));
    }

    #[test]
    fn parse_resource_float() {
        let toml = r#"
[rule.test]
input = ["a.txt"]
output = ["b.txt"]
shell = "echo hi"

[rule.test.resources]
ratio = 1.5
"#;
        let wf = parse_workflow(toml, Path::new("test.toml")).unwrap();
        assert_eq!(
            wf.rules[0].resources.get("ratio"),
            Some(&ResourceValue::Float(1.5.into()))
        );
    }

    #[test]
    fn parse_resource_fallback_boolean() {
        // Boolean resource hits the fallback `_ => ResourceValue::Str(v.to_string())`
        let toml = r#"
[rule.test]
input = ["a.txt"]
output = ["b.txt"]
shell = "echo hi"

[rule.test.resources]
flag = true
"#;
        let wf = parse_workflow(toml, Path::new("test.toml")).unwrap();
        assert_eq!(
            wf.rules[0].resources.get("flag"),
            Some(&ResourceValue::Str("true".to_string()))
        );
    }

    #[test]
    fn parse_environment_conda() {
        let toml = r#"
[rule.test]
input = ["a.txt"]
output = ["b.txt"]
shell = "echo hi"

[rule.test.environment]
conda = "myenv"
"#;
        let wf = parse_workflow(toml, Path::new("test.toml")).unwrap();
        assert!(matches!(
            wf.rules[0].environment,
            Some(EnvSpec::Conda { ref env }) if env == "myenv"
        ));
    }

    #[test]
    fn parse_environment_conda_yaml_file() {
        let toml = r#"
[rule.test]
input = ["a.txt"]
output = ["b.txt"]
shell = "echo hi"

[rule.test.environment]
conda = "env.yaml"
"#;
        let wf = parse_workflow(toml, Path::new("test.toml")).unwrap();
        assert!(matches!(
            wf.rules[0].environment,
            Some(EnvSpec::Conda { ref env }) if env == "env.yaml"
        ));
    }

    #[test]
    fn parse_environment_conda_yml_file() {
        let toml = r#"
[rule.test]
input = ["a.txt"]
output = ["b.txt"]
shell = "echo hi"

[rule.test.environment]
conda = "path/to/environment.yml"
"#;
        let wf = parse_workflow(toml, Path::new("test.toml")).unwrap();
        assert!(matches!(
            wf.rules[0].environment,
            Some(EnvSpec::Conda { ref env }) if env == "path/to/environment.yml"
        ));
    }

    #[test]
    fn parse_environment_docker() {
        let toml = r#"
[rule.test]
input = ["a.txt"]
output = ["b.txt"]
shell = "echo hi"

[rule.test.environment]
docker = "python:3.11"
"#;
        let wf = parse_workflow(toml, Path::new("test.toml")).unwrap();
        assert!(matches!(
            wf.rules[0].environment,
            Some(EnvSpec::Docker { ref image }) if image == "python:3.11"
        ));
    }

    #[test]
    fn parse_environment_nix() {
        let toml = r#"
[rule.test]
input = ["a.txt"]
output = ["b.txt"]
shell = "echo hi"

[rule.test.environment]
nix = "pkgs.python3"
"#;
        let wf = parse_workflow(toml, Path::new("test.toml")).unwrap();
        assert!(matches!(
            wf.rules[0].environment,
            Some(EnvSpec::Nix { ref expr }) if expr == "pkgs.python3"
        ));
    }

    #[test]
    fn parse_environment_apptainer() {
        let toml = r#"
[rule.test]
input = ["a.txt"]
output = ["b.txt"]
shell = "echo hi"

[rule.test.environment]
apptainer = "image.sif"
"#;
        let wf = parse_workflow(toml, Path::new("test.toml")).unwrap();
        assert!(matches!(
            wf.rules[0].environment,
            Some(EnvSpec::Apptainer { ref image }) if image == "image.sif"
        ));
    }

    #[test]
    fn parse_environment_unknown_backend_is_an_error() {
        // Regression (#10): an environment table with no recognised backend
        // key used to be dropped silently — the rule then ran on the host
        // with no environment in its cache key.
        let toml = r#"
[rule.test]
input = ["a.txt"]
output = ["b.txt"]
shell = "echo hi"

[rule.test.environment]
type = "uv"
requirements = "requirements.txt"
"#;
        let err = parse_workflow(toml, Path::new("test.toml")).unwrap_err();
        let msg = err.to_string();
        assert!(msg.contains("rule.test.environment"), "got: {msg}");
        for key in ["uv", "conda", "docker", "nix", "apptainer"] {
            assert!(
                msg.contains(key),
                "accepted key `{key}` missing from: {msg}"
            );
        }
    }

    #[test]
    fn parse_environment_unknown_key_beside_backend_is_an_error() {
        // Regression (#10): `{ uv = "…", requirements = "…" }` is the same
        // typo class — the extra key was ignored without a diagnostic.
        let toml = r#"
[rule.test]
input = ["a.txt"]
output = ["b.txt"]
shell = "echo hi"

[rule.test.environment]
uv = "requirements.txt"
requirements = "requirements.txt"
"#;
        let err = parse_workflow(toml, Path::new("test.toml")).unwrap_err();
        let msg = err.to_string();
        assert!(msg.contains("requirements"), "got: {msg}");
    }

    #[test]
    fn parse_environment_global_unknown_backend_is_an_error() {
        let toml = r#"
[environment]
type = "uv"

[rule.test]
input = ["a.txt"]
output = ["b.txt"]
shell = "echo hi"
"#;
        let err = parse_workflow(toml, Path::new("test.toml")).unwrap_err();
        assert!(err.to_string().contains("environment"));
    }

    #[test]
    fn parse_expand_mode_zip() {
        let toml = r#"
[rule.test]
input = ["a.txt"]
output = ["b.txt"]
shell = "echo hi"
expand = "zip"
"#;
        let wf = parse_workflow(toml, Path::new("test.toml")).unwrap();
        assert_eq!(wf.rules[0].expand_mode, ExpandMode::Zip);
    }

    #[test]
    fn parse_error_strategy_terminate() {
        let toml = r#"
[rule.test]
input = ["a.txt"]
output = ["b.txt"]
shell = "echo hi"
error_strategy = "terminate"
"#;
        let wf = parse_workflow(toml, Path::new("test.toml")).unwrap();
        assert_eq!(wf.rules[0].error_strategy, ErrorStrategy::Terminate);
    }

    #[test]
    fn parse_error_strategy_finish() {
        let toml = r#"
[rule.test]
input = ["a.txt"]
output = ["b.txt"]
shell = "echo hi"
error_strategy = "finish"
"#;
        let wf = parse_workflow(toml, Path::new("test.toml")).unwrap();
        assert_eq!(wf.rules[0].error_strategy, ErrorStrategy::Finish);
    }

    #[test]
    fn parse_error_strategy_unknown_string() {
        let toml = r#"
[rule.test]
input = ["a.txt"]
output = ["b.txt"]
shell = "echo hi"
error_strategy = "bogus"
"#;
        let wf = parse_workflow(toml, Path::new("test.toml")).unwrap();
        assert_eq!(wf.rules[0].error_strategy, ErrorStrategy::default());
    }

    #[test]
    fn parse_error_strategy_retry_with_constant_backoff() {
        let toml = r#"
[rule.test]
input = ["a.txt"]
output = ["b.txt"]
shell = "echo hi"

[rule.test.error_strategy]
retry = 2
backoff = "constant"
"#;
        let wf = parse_workflow(toml, Path::new("test.toml")).unwrap();
        assert_eq!(
            wf.rules[0].error_strategy,
            ErrorStrategy::Retry {
                count: 2,
                backoff: Backoff::Constant,
            }
        );
    }

    #[test]
    fn parse_error_strategy_retry_with_linear_backoff() {
        let toml = r#"
[rule.test]
input = ["a.txt"]
output = ["b.txt"]
shell = "echo hi"

[rule.test.error_strategy]
retry = 5
backoff = "linear"
"#;
        let wf = parse_workflow(toml, Path::new("test.toml")).unwrap();
        assert_eq!(
            wf.rules[0].error_strategy,
            ErrorStrategy::Retry {
                count: 5,
                backoff: Backoff::Linear,
            }
        );
    }

    #[test]
    fn parse_error_strategy_unexpected_type() {
        // Integer value for error_strategy hits `_ => ErrorStrategy::default()`
        let val = toml::Value::Integer(42);
        let strategy = parse_error_strategy(&Some(val)).unwrap();
        assert_eq!(strategy, ErrorStrategy::default());
    }

    // -- include expansion (H29) --------------------------------------------

    #[test]
    fn include_expands_rules_from_included_file() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            dir.path().join("lib.toml"),
            r#"
[config]
extra_key = "from-include"
shared_key = "include-value"

[rule.extra]
input = ["x.txt"]
output = ["y.txt"]
shell = "echo extra"
"#,
        )
        .unwrap();
        let root = dir.path().join("Oxymakefile.toml");
        std::fs::write(
            &root,
            r#"
include = ["lib.toml"]

[config]
shared_key = "root-value"

[rule.build]
input = ["a.txt"]
output = ["b.txt"]
shell = "echo build"
"#,
        )
        .unwrap();

        let content = std::fs::read_to_string(&root).unwrap();
        let wf = parse_workflow(&content, &root).unwrap();

        // Both the root rule and the included rule must be present.
        let names: Vec<&str> = wf.rules.iter().map(|r| r.name.as_str()).collect();
        assert!(names.contains(&"build"), "root rule present: {names:?}");
        assert!(names.contains(&"extra"), "included rule present: {names:?}");

        // Included config keys are visible; the including file wins on conflict.
        assert_eq!(
            wf.config.get("extra_key"),
            Some(&ConfigValue::Scalar("from-include".into()))
        );
        assert_eq!(
            wf.config.get("shared_key"),
            Some(&ConfigValue::Scalar("root-value".into()))
        );

        // The includes list is preserved as a record of what was expanded.
        assert_eq!(wf.includes.len(), 1);
    }

    #[test]
    fn include_missing_file_errors() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("Oxymakefile.toml");
        std::fs::write(&root, "include = [\"nope.toml\"]\n").unwrap();

        let content = std::fs::read_to_string(&root).unwrap();
        let err = parse_workflow(&content, &root).unwrap_err();
        assert!(
            matches!(err, ParseError::IncludeNotFound { .. }),
            "expected IncludeNotFound, got: {err}"
        );
    }

    #[test]
    fn include_circular_errors() {
        let dir = tempfile::tempdir().unwrap();
        let a = dir.path().join("a.toml");
        let b = dir.path().join("b.toml");
        std::fs::write(&a, "include = [\"b.toml\"]\n").unwrap();
        std::fs::write(&b, "include = [\"a.toml\"]\n").unwrap();

        let content = std::fs::read_to_string(&a).unwrap();
        let err = parse_workflow(&content, &a).unwrap_err();
        assert!(
            matches!(err, ParseError::CircularInclude { .. }),
            "expected CircularInclude, got: {err}"
        );
    }

    #[test]
    fn include_duplicate_rule_errors() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            dir.path().join("lib.toml"),
            r#"
[rule.build]
input = ["x.txt"]
output = ["y.txt"]
shell = "echo dup"
"#,
        )
        .unwrap();
        let root = dir.path().join("Oxymakefile.toml");
        std::fs::write(
            &root,
            r#"
include = ["lib.toml"]

[rule.build]
input = ["a.txt"]
output = ["b.txt"]
shell = "echo build"
"#,
        )
        .unwrap();

        let content = std::fs::read_to_string(&root).unwrap();
        let err = parse_workflow(&content, &root).unwrap_err();
        assert!(
            matches!(err, ParseError::DuplicateRule { .. }),
            "expected DuplicateRule, got: {err}"
        );
    }

    #[test]
    fn include_nested_includes_expand_transitively() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            dir.path().join("leaf.toml"),
            r#"
[rule.leaf]
input = ["l.txt"]
output = ["m.txt"]
shell = "echo leaf"
"#,
        )
        .unwrap();
        std::fs::write(
            dir.path().join("mid.toml"),
            r#"
include = ["leaf.toml"]

[rule.mid]
input = ["p.txt"]
output = ["q.txt"]
shell = "echo mid"
"#,
        )
        .unwrap();
        let root = dir.path().join("Oxymakefile.toml");
        std::fs::write(&root, "include = [\"mid.toml\"]\n").unwrap();

        let content = std::fs::read_to_string(&root).unwrap();
        let wf = parse_workflow(&content, &root).unwrap();
        let names: Vec<&str> = wf.rules.iter().map(|r| r.name.as_str()).collect();
        assert!(names.contains(&"mid"), "{names:?}");
        assert!(names.contains(&"leaf"), "{names:?}");
    }

    #[test]
    fn include_profiles_in_included_file_rejected() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            dir.path().join("lib.toml"),
            r#"
[profile.ci]
jobs = 4
"#,
        )
        .unwrap();
        let root = dir.path().join("Oxymakefile.toml");
        std::fs::write(&root, "include = [\"lib.toml\"]\n").unwrap();

        let content = std::fs::read_to_string(&root).unwrap();
        let err = parse_workflow(&content, &root).unwrap_err();
        assert!(
            err.to_string().contains("profile"),
            "profiles in included files must be rejected, got: {err}"
        );
    }

    #[test]
    fn parse_no_ox_version() {
        let toml = r#"
[rule.test]
input = ["a.txt"]
output = ["b.txt"]
shell = "echo hi"
"#;
        let wf = parse_workflow(toml, Path::new("test.toml")).unwrap();
        assert!(wf.ox_version.is_none());
    }

    #[test]
    fn parse_script_with_lang() {
        let toml = r#"
[rule.test]
input = ["a.txt"]
output = ["b.txt"]
script = "scripts/process.R"
lang = "R"
"#;
        let wf = parse_workflow(toml, Path::new("test.toml")).unwrap();
        assert!(matches!(
            &wf.rules[0].execution,
            ExecutionBlock::Script { path, lang }
            if path == &PathBuf::from("scripts/process.R") && lang.as_deref() == Some("R")
        ));
    }

    #[test]
    fn parse_call_default_lang() {
        let toml = r#"
[rule.test]
input = ["a.txt"]
output = ["b.txt"]
call = "mod:func"
"#;
        let wf = parse_workflow(toml, Path::new("test.toml")).unwrap();
        assert!(matches!(
            &wf.rules[0].execution,
            ExecutionBlock::Call { function, lang }
            if function == "mod:func" && lang == "python"
        ));
    }

    #[test]
    fn parse_run_default_lang() {
        let toml = r#"
[rule.test]
input = ["a.txt"]
output = ["b.txt"]
run = "print('hello')"
"#;
        let wf = parse_workflow(toml, Path::new("test.toml")).unwrap();
        assert!(matches!(
            &wf.rules[0].execution,
            ExecutionBlock::Run { code, lang }
            if code == "print('hello')" && lang == "python"
        ));
    }

    #[test]
    fn parse_rule_with_priority_and_description() {
        let toml = r#"
[rule.test]
input = ["a.txt"]
output = ["b.txt"]
shell = "echo hi"
priority = 10
description = "A test rule"
"#;
        let wf = parse_workflow(toml, Path::new("test.toml")).unwrap();
        assert_eq!(wf.rules[0].priority, Some(10));
        assert_eq!(wf.rules[0].meta.description.as_deref(), Some("A test rule"));
    }

    #[test]
    fn parse_rule_with_executor() {
        let toml = r#"
[rule.test]
input = ["a.txt"]
output = ["b.txt"]
shell = "echo hi"
executor = "local"
"#;
        let wf = parse_workflow(toml, Path::new("test.toml")).unwrap();
        assert_eq!(wf.rules[0].executor.as_deref(), Some("local"));
    }

    #[test]
    fn rule_executor_rejects_non_local_values() {
        for value in ["ray", "slurm", "site-a", "Local", "locla", ""] {
            let source = format!(
                r#"[rule.heavy]
output = ["out"]
shell = "touch out"
executor = "{value}"
"#
            );
            let err = parse_workflow(&source, Path::new("test.toml"))
                .expect_err("only local is a rule override")
                .to_string();
            for expected in ["heavy", "local", "ox run --executor"] {
                assert!(err.contains(expected), "{err}");
            }
        }
    }

    #[test]
    fn parse_input_named_map_with_non_string_value() {
        // Named map where value is not a string, hitting as_str().unwrap_or_default()
        let mut tbl = toml::map::Map::new();
        tbl.insert("count".to_string(), toml::Value::Integer(42));
        let val = toml::Value::Table(tbl);
        let inputs = parse_inputs(&Some(val));
        assert_eq!(inputs.len(), 1);
        assert_eq!(inputs[0].pattern, "");
        assert_eq!(inputs[0].name.as_deref(), Some("count"));
    }

    // -- When clause parsing ------------------------------------------------

    #[test]
    fn parse_when_eq() {
        let toml = r#"
[rule.test]
input = ["a.txt"]
output = ["b.txt"]
shell = "cp a b"

[rule.test.when]
op = "eq"
field = "sample"
value = "A"
"#;
        let wf = parse_workflow(toml, Path::new("test.toml")).unwrap();
        assert_eq!(
            wf.rules[0].when,
            Some(GuardExpr::Eq {
                field: "sample".into(),
                value: "A".into(),
            })
        );
    }

    #[test]
    fn parse_when_in() {
        let toml = r#"
[rule.test]
input = ["a.txt"]
output = ["b.txt"]
shell = "cp a b"
when = { op = "in", field = "sample", values = ["A", "B", "C"] }
"#;
        let wf = parse_workflow(toml, Path::new("test.toml")).unwrap();
        assert_eq!(
            wf.rules[0].when,
            Some(GuardExpr::In {
                field: "sample".into(),
                values: vec!["A".into(), "B".into(), "C".into()],
            })
        );
    }

    #[test]
    fn parse_when_not_in() {
        let toml = r#"
[rule.test]
input = ["a.txt"]
output = ["b.txt"]
shell = "cp a b"
when = { op = "not_in", field = "sample", values = ["X"] }
"#;
        let wf = parse_workflow(toml, Path::new("test.toml")).unwrap();
        assert_eq!(
            wf.rules[0].when,
            Some(GuardExpr::NotIn {
                field: "sample".into(),
                values: vec!["X".into()],
            })
        );
    }

    #[test]
    fn parse_when_regex() {
        let toml = r#"
[rule.test]
input = ["a.txt"]
output = ["b.txt"]
shell = "cp a b"
when = { op = "regex", field = "sample", pattern = "^patient_.*" }
"#;
        let wf = parse_workflow(toml, Path::new("test.toml")).unwrap();
        assert_eq!(
            wf.rules[0].when,
            Some(GuardExpr::Regex {
                field: "sample".into(),
                pattern: "^patient_.*".into(),
            })
        );
    }

    #[test]
    fn parse_when_config_eq() {
        let toml = r#"
[rule.test]
input = ["a.txt"]
output = ["b.txt"]
shell = "cp a b"
when = { op = "config_eq", key = "mode", value = "production" }
"#;
        let wf = parse_workflow(toml, Path::new("test.toml")).unwrap();
        assert_eq!(
            wf.rules[0].when,
            Some(GuardExpr::ConfigEq {
                key: "mode".into(),
                value: "production".into(),
            })
        );
    }

    #[test]
    fn parse_when_env_set() {
        let toml = r#"
[rule.test]
input = ["a.txt"]
output = ["b.txt"]
shell = "cp a b"
when = { op = "env_set", var = "CI" }
"#;
        let wf = parse_workflow(toml, Path::new("test.toml")).unwrap();
        assert_eq!(
            wf.rules[0].when,
            Some(GuardExpr::EnvSet { var: "CI".into() })
        );
    }

    #[test]
    fn parse_when_env_eq() {
        let toml = r#"
[rule.test]
input = ["a.txt"]
output = ["b.txt"]
shell = "cp a b"
when = { op = "env_eq", var = "STAGE", value = "prod" }
"#;
        let wf = parse_workflow(toml, Path::new("test.toml")).unwrap();
        assert_eq!(
            wf.rules[0].when,
            Some(GuardExpr::EnvEq {
                var: "STAGE".into(),
                value: "prod".into(),
            })
        );
    }

    #[test]
    fn parse_when_file_exists() {
        let toml = r#"
[rule.test]
input = ["a.txt"]
output = ["b.txt"]
shell = "cp a b"
when = { op = "file_exists", path = "data/override.csv" }
"#;
        let wf = parse_workflow(toml, Path::new("test.toml")).unwrap();
        assert_eq!(
            wf.rules[0].when,
            Some(GuardExpr::FileExists {
                path: "data/override.csv".into(),
            })
        );
    }

    #[test]
    fn parse_when_not() {
        let toml = r#"
[rule.test]
input = ["a.txt"]
output = ["b.txt"]
shell = "cp a b"

[rule.test.when]
op = "not"

[rule.test.when.condition]
op = "env_set"
var = "SKIP"
"#;
        let wf = parse_workflow(toml, Path::new("test.toml")).unwrap();
        assert_eq!(
            wf.rules[0].when,
            Some(GuardExpr::Not {
                condition: Box::new(GuardExpr::EnvSet { var: "SKIP".into() }),
            })
        );
    }

    #[test]
    fn parse_when_and() {
        let toml = r#"
[rule.test]
input = ["a.txt"]
output = ["b.txt"]
shell = "cp a b"

[rule.test.when]
op = "and"
conditions = [
    { op = "env_set", var = "CI" },
    { op = "eq", field = "sample", value = "A" },
]
"#;
        let wf = parse_workflow(toml, Path::new("test.toml")).unwrap();
        assert!(
            matches!(wf.rules[0].when, Some(GuardExpr::And { ref conditions }) if conditions.len() == 2)
        );
    }

    #[test]
    fn parse_when_or() {
        let toml = r#"
[rule.test]
input = ["a.txt"]
output = ["b.txt"]
shell = "cp a b"

[rule.test.when]
op = "or"
conditions = [
    { op = "env_set", var = "CI" },
    { op = "env_set", var = "LOCAL" },
]
"#;
        let wf = parse_workflow(toml, Path::new("test.toml")).unwrap();
        assert!(
            matches!(wf.rules[0].when, Some(GuardExpr::Or { ref conditions }) if conditions.len() == 2)
        );
    }

    #[test]
    fn parse_when_none() {
        let toml = r#"
[rule.test]
input = ["a.txt"]
output = ["b.txt"]
shell = "cp a b"
"#;
        let wf = parse_workflow(toml, Path::new("test.toml")).unwrap();
        assert!(wf.rules[0].when.is_none());
    }

    #[test]
    fn parse_when_unknown_op() {
        let toml = r#"
[rule.test]
input = ["a.txt"]
output = ["b.txt"]
shell = "cp a b"
when = { op = "bogus" }
"#;
        let err = parse_workflow(toml, Path::new("test.toml"));
        assert!(err.is_err());
    }

    #[test]
    fn parse_when_not_eq() {
        let toml = r#"
[rule.test]
input = ["a.txt"]
output = ["b.txt"]
shell = "cp a b"
when = { op = "not_eq", field = "sample", value = "X" }
"#;
        let wf = parse_workflow(toml, Path::new("test.toml")).unwrap();
        assert_eq!(
            wf.rules[0].when,
            Some(GuardExpr::NotEq {
                field: "sample".into(),
                value: "X".into(),
            })
        );
    }

    // -----------------------------------------------------------------------
    // Tilde expansion tests
    // -----------------------------------------------------------------------

    #[test]
    fn expand_tilde_in_config_scalar() {
        let toml = r#"
ox_version = "0.1"

[config]
data_dir = "~/data/lab"

[rule.build]
input = ["src/main.rs"]
output = ["target/main"]
shell = "rustc {input} -o {output}"
"#;
        let wf = parse_workflow(toml, Path::new("test.toml")).unwrap();
        let home = std::env::var("HOME").unwrap();
        match wf.config.get("data_dir").unwrap() {
            ConfigValue::Scalar(s) => assert_eq!(s, &format!("{home}/data/lab")),
            other => panic!("expected Scalar, got {other:?}"),
        }
    }

    #[test]
    fn expand_tilde_in_input_output_paths() {
        let toml = r#"
[rule.test]
input = ["~/inputs/data.csv"]
output = ["~/outputs/result.csv"]
shell = "process {input} {output}"
"#;
        let wf = parse_workflow(toml, Path::new("test.toml")).unwrap();
        let home = std::env::var("HOME").unwrap();
        assert_eq!(
            wf.rules[0].inputs[0].pattern,
            format!("{home}/inputs/data.csv")
        );
        assert_eq!(
            wf.rules[0].outputs[0].pattern,
            format!("{home}/outputs/result.csv")
        );
    }

    #[test]
    fn expand_tilde_in_config_list() {
        let toml = r#"
[config]
paths = ["~/a", "~/b", "relative/c"]

[rule.noop]
input = ["x"]
shell = "true"
"#;
        let wf = parse_workflow(toml, Path::new("test.toml")).unwrap();
        let home = std::env::var("HOME").unwrap();
        match wf.config.get("paths").unwrap() {
            ConfigValue::List(items) => {
                assert_eq!(items[0], format!("{home}/a"));
                assert_eq!(items[1], format!("{home}/b"));
                assert_eq!(items[2], "relative/c");
            }
            other => panic!("expected List, got {other:?}"),
        }
    }

    #[test]
    fn expand_tilde_in_script_path() {
        let toml = r#"
[rule.run_script]
input = ["data.csv"]
output = ["out.csv"]
script = "~/scripts/process.py"
"#;
        let wf = parse_workflow(toml, Path::new("test.toml")).unwrap();
        let home = std::env::var("HOME").unwrap();
        if let ExecutionBlock::Script { path, .. } = &wf.rules[0].execution {
            assert_eq!(path, &PathBuf::from(format!("{home}/scripts/process.py")));
        } else {
            panic!("expected Script execution block");
        }
    }

    #[test]
    fn expand_tilde_in_include_paths() {
        // The include path is tilde-expanded before resolution: the
        // IncludeNotFound error must carry the expanded path, not `~/…`.
        let toml = r#"
ox_version = "0.1"
include = ["~/.oxymake-test-nonexistent-9f3k/common.toml"]

[rule.noop]
input = ["x"]
shell = "true"
"#;
        let err = parse_workflow(toml, Path::new("test.toml")).unwrap_err();
        let home = std::env::var("HOME").unwrap();
        match err {
            ParseError::IncludeNotFound { path } => {
                assert_eq!(
                    path,
                    PathBuf::from(format!("{home}/.oxymake-test-nonexistent-9f3k/common.toml"))
                );
            }
            other => panic!("expected IncludeNotFound, got: {other}"),
        }
    }

    #[test]
    fn expand_tilde_bare() {
        // Just "~" with no trailing path should expand to $HOME
        assert_eq!(super::expand_tilde("~"), std::env::var("HOME").unwrap());
    }

    #[test]
    fn no_expand_tilde_in_middle() {
        // Tilde in the middle of a path should NOT be expanded
        assert_eq!(super::expand_tilde("foo/~/bar"), "foo/~/bar");
    }

    #[test]
    fn expand_tilde_in_log_paths() {
        let toml = r#"
[rule.test]
input = ["a.txt"]
output = ["b.txt"]
shell = "cp a b"

[rule.test.log]
stdout = "~/logs/out.log"
stderr = "~/logs/err.log"
"#;
        let wf = parse_workflow(toml, Path::new("test.toml")).unwrap();
        let home = std::env::var("HOME").unwrap();
        assert_eq!(
            wf.rules[0].log.stdout.as_deref(),
            Some(format!("{home}/logs/out.log").as_str())
        );
        assert_eq!(
            wf.rules[0].log.stderr.as_deref(),
            Some(format!("{home}/logs/err.log").as_str())
        );
    }

    #[test]
    fn expand_tilde_in_benchmark_path() {
        let toml = r#"
[rule.test]
input = ["a.txt"]
output = ["b.txt"]
shell = "cp a b"
benchmark = "~/benchmarks/test.tsv"
"#;
        let wf = parse_workflow(toml, Path::new("test.toml")).unwrap();
        let home = std::env::var("HOME").unwrap();
        assert_eq!(
            wf.rules[0].benchmark.as_deref(),
            Some(format!("{home}/benchmarks/test.tsv").as_str())
        );
    }

    // -- Path handling edge cases (ox-58w3) ------------------------------------

    #[test]
    fn expand_tilde_with_spaces_in_path() {
        let result = expand_tilde("~/my project/data file.csv");
        let home = std::env::var("HOME").unwrap();
        assert_eq!(result, format!("{home}/my project/data file.csv"));
    }

    #[test]
    fn expand_tilde_with_unicode_path() {
        let result = expand_tilde("~/données/résultats.csv");
        let home = std::env::var("HOME").unwrap();
        assert_eq!(result, format!("{home}/données/résultats.csv"));
    }

    #[test]
    fn expand_tilde_path_with_spaces() {
        let p = PathBuf::from("~/my project/output");
        let result = expand_tilde_path(&p);
        let home = std::env::var("HOME").unwrap();
        assert_eq!(result, PathBuf::from(format!("{home}/my project/output")));
    }

    #[test]
    fn expand_tilde_path_with_unicode() {
        let p = PathBuf::from("~/données/日本語");
        let result = expand_tilde_path(&p);
        let home = std::env::var("HOME").unwrap();
        assert_eq!(result, PathBuf::from(format!("{home}/données/日本語")));
    }

    #[test]
    fn no_tilde_expansion_for_non_tilde_paths() {
        assert_eq!(expand_tilde("/absolute/path"), "/absolute/path");
        assert_eq!(expand_tilde("relative/path"), "relative/path");
        assert_eq!(expand_tilde("~other/path"), "~other/path");
    }

    #[test]
    fn parse_workflow_with_spaces_in_paths() {
        let toml = r#"
[rule.process]
input = ["data dir/input file.csv"]
output = ["out put/result file.csv"]
shell = "cp 'data dir/input file.csv' 'out put/result file.csv'"
"#;
        let wf = parse_workflow(toml, Path::new("test.toml")).unwrap();
        assert_eq!(wf.rules[0].inputs[0].pattern, "data dir/input file.csv");
        assert_eq!(wf.rules[0].outputs[0].pattern, "out put/result file.csv");
    }

    #[test]
    fn parse_workflow_with_unicode_in_paths() {
        let toml = r#"
[rule.process]
input = ["données/entrée.csv"]
output = ["résultats/sortie.csv"]
shell = "process données/entrée.csv résultats/sortie.csv"
"#;
        let wf = parse_workflow(toml, Path::new("test.toml")).unwrap();
        assert_eq!(wf.rules[0].inputs[0].pattern, "données/entrée.csv");
        assert_eq!(wf.rules[0].outputs[0].pattern, "résultats/sortie.csv");
    }

    #[test]
    fn param_files_parsed_from_toml() {
        let toml = r#"
[rule.optimizer]
output = ["model.bin"]
shell = "train --config config/optimizer.yaml"
param_files = ["config/optimizer.yaml", "config/hyperparams.json"]
"#;
        let wf = parse_workflow(toml, Path::new("test.toml")).unwrap();
        assert_eq!(
            wf.rules[0].param_files,
            vec!["config/optimizer.yaml", "config/hyperparams.json"]
        );
    }

    #[test]
    fn param_files_defaults_to_empty() {
        let toml = r#"
[rule.simple]
output = ["out.txt"]
shell = "echo hello > out.txt"
"#;
        let wf = parse_workflow(toml, Path::new("test.toml")).unwrap();
        assert!(wf.rules[0].param_files.is_empty());
    }

    #[test]
    fn parse_params_converts_scalar_types_to_strings() {
        let toml = r#"
[rule.optimizer]
output = ["model.bin"]
shell = "train"

[rule.optimizer.params]
name = "baseline"
epochs = 42
learning_rate = 0.125
ratio = 1.0
enabled = true
"#;
        let wf = parse_workflow(toml, Path::new("test.toml")).unwrap();
        assert_eq!(
            wf.rules[0].params,
            BTreeMap::from([
                ("enabled".into(), "true".into()),
                ("epochs".into(), "42".into()),
                ("learning_rate".into(), "0.125".into()),
                ("name".into(), "baseline".into()),
                ("ratio".into(), "1".into()),
            ])
        );
    }

    #[test]
    fn parse_clean_outputs() {
        use ox_core::model::CleanOutputs;
        for (field, expected) in [
            ("", CleanOutputs::Always),
            ("clean_outputs = \"always\"", CleanOutputs::Always),
            ("clean_outputs = \"on-failure\"", CleanOutputs::OnFailure),
            ("clean_outputs = \"never\"", CleanOutputs::Never),
        ] {
            let source = format!("[rule.test]\noutput = [\"out\"]\nshell = \"true\"\n{field}\n");
            let wf = parse_workflow(&source, Path::new("test.toml")).unwrap();
            assert_eq!(wf.rules[0].clean_outputs, expected);
        }
    }

    #[test]
    fn parse_clean_outputs_rejects_unknown() {
        let error = parse_workflow(
            "[rule.test]\noutput = [\"out\"]\nshell = \"true\"\nclean_outputs = \"sometimes\"",
            Path::new("test.toml"),
        )
        .unwrap_err()
        .to_string();
        for text in [
            "clean_outputs",
            "sometimes",
            "always",
            "on-failure",
            "never",
        ] {
            assert!(error.contains(text), "{error}");
        }
    }

    #[test]
    fn parse_cache_platform_values_and_default() {
        use ox_core::model::PlatformScope;
        for (field, expected) in [
            ("", PlatformScope::Exact),
            ("cache_platform = \"exact\"", PlatformScope::Exact),
            ("cache_platform = \"any\"", PlatformScope::Any),
        ] {
            let source = format!("[rule.test]\noutput = [\"out\"]\nshell = \"true\"\n{field}\n");
            let wf = parse_workflow(&source, Path::new("test.toml")).unwrap();
            assert_eq!(wf.rules[0].platform_scope, expected);
        }
    }

    #[test]
    fn parse_cache_platform_rejects_unknown() {
        let error = parse_workflow(
            "[rule.test]\noutput = [\"out\"]\nshell = \"true\"\ncache_platform = \"architecture\"",
            Path::new("test.toml"),
        )
        .unwrap_err()
        .to_string();
        for text in ["cache_platform", "architecture", "exact", "any"] {
            assert!(error.contains(text), "{error}");
        }
    }

    #[test]
    fn parse_cache_platform_any_rejects_non_reproducible() {
        let error = parse_workflow(
            "[rule.test]\noutput = [\"out\"]\nshell = \"true\"\ncache_platform = \"any\"\nreproducibility = \"non_reproducible\"",
            Path::new("test.toml"),
        )
        .unwrap_err()
        .to_string();
        assert!(error.contains("cache_platform"), "{error}");
        assert!(error.contains("non_reproducible"), "{error}");
    }

    #[test]
    fn parse_cache_platform_any_allows_qualified_reproducibility() {
        for value in ["approximate", "seed_deterministic"] {
            let source = format!(
                "[rule.test]\noutput = [\"out\"]\nshell = \"true\"\ncache_platform = \"any\"\nreproducibility = \"{value}\""
            );
            parse_workflow(&source, Path::new("test.toml")).unwrap();
        }
    }

    #[test]
    fn parse_rule_reproducibility_classes() {
        for (value, expected) in [
            ("deterministic", ReproducibilityClass::Deterministic),
            (
                "seed_deterministic",
                ReproducibilityClass::SeedDeterministic,
            ),
            ("approximate", ReproducibilityClass::Approximate),
            ("non_reproducible", ReproducibilityClass::NonReproducible),
        ] {
            let toml = format!(
                "[rule.test]\noutput = [\"out.txt\"]\nshell = \"echo hi\"\nreproducibility = \"{value}\"\n"
            );
            let wf = parse_workflow(&toml, Path::new("test.toml")).unwrap();
            assert_eq!(wf.rules[0].reproducibility, expected, "{value}");
        }
    }

    // -- Profile parsing tests -------------------------------------------------

    #[test]
    fn parse_profile_basic() {
        let toml = r#"
[profile.ci]
cache_validation = "hash"
jobs = 4

[profile.dev]
cache_validation = "mtime"
jobs = 1
verbose = true

[rule.build]
input = ["src/main.rs"]
output = ["target/main"]
shell = "echo build"
"#;
        let wf = parse_workflow(toml, Path::new("test.toml")).unwrap();
        assert_eq!(wf.profiles.len(), 2);

        let ci = &wf.profiles["ci"];
        assert_eq!(ci.jobs, Some(4));
        assert_eq!(ci.cache_validation.as_deref(), Some("hash"));
        assert_eq!(ci.verbose, None);

        let dev = &wf.profiles["dev"];
        assert_eq!(dev.jobs, Some(1));
        assert_eq!(dev.cache_validation.as_deref(), Some("mtime"));
        assert_eq!(dev.verbose, Some(1));
    }

    #[test]
    fn parse_profile_all_fields() {
        let toml = r#"
[profile.full]
jobs = 8
cache_validation = "hash"
verbose = 2
executor = "slurm"
no_cache = true
keep_going = true
partition = "gpu"
account = "research"
qos = "high"
ray_allow_pending = true

[profile.full.set]
genome = "hg38"
samples = "A,B,C"

[rule.build]
input = ["src/main.rs"]
output = ["target/main"]
shell = "echo build"
"#;
        let wf = parse_workflow(toml, Path::new("test.toml")).unwrap();
        let p = &wf.profiles["full"];
        assert_eq!(p.jobs, Some(8));
        assert_eq!(p.cache_validation.as_deref(), Some("hash"));
        assert_eq!(p.verbose, Some(2));
        assert_eq!(p.executor.as_deref(), Some("slurm"));
        assert_eq!(p.no_cache, Some(true));
        assert_eq!(p.keep_going, Some(true));
        assert_eq!(p.partition.as_deref(), Some("gpu"));
        assert_eq!(p.account.as_deref(), Some("research"));
        assert_eq!(p.qos.as_deref(), Some("high"));
        assert_eq!(p.ray_allow_pending, Some(true));
        assert_eq!(p.set.get("genome").unwrap(), "hg38");
        assert_eq!(p.set.get("samples").unwrap(), "A,B,C");
    }

    #[test]
    fn parse_no_profiles() {
        let toml = r#"
[rule.build]
input = ["src/main.rs"]
output = ["target/main"]
shell = "echo build"
"#;
        let wf = parse_workflow(toml, Path::new("test.toml")).unwrap();
        assert!(wf.profiles.is_empty());
    }

    #[test]
    fn parse_profile_verbose_integer() {
        let toml = r#"
[profile.debug]
verbose = 3

[rule.build]
input = ["a"]
output = ["b"]
shell = "echo"
"#;
        let wf = parse_workflow(toml, Path::new("test.toml")).unwrap();
        assert_eq!(wf.profiles["debug"].verbose, Some(3));
    }

    #[test]
    fn parse_profile_verbose_false() {
        let toml = r#"
[profile.quiet]
verbose = false

[rule.build]
input = ["a"]
output = ["b"]
shell = "echo"
"#;
        let wf = parse_workflow(toml, Path::new("test.toml")).unwrap();
        assert_eq!(wf.profiles["quiet"].verbose, Some(0));
    }

    // ── Property-based tests ─────────────────────────────────────────

    mod proptests {
        use super::*;
        use proptest::prelude::*;

        /// Strategy for a valid TOML identifier (rule/config name).
        fn ident() -> impl Strategy<Value = String> {
            "[a-z][a-z0-9_]{0,7}"
        }

        /// Strategy for a file-like pattern string.
        fn file_pattern() -> impl Strategy<Value = String> {
            "[a-z][a-z0-9_/.-]{0,20}"
        }

        /// Strategy for a shell command string.
        fn shell_cmd() -> impl Strategy<Value = String> {
            "[a-z][a-z0-9 _./|-]{0,30}"
        }

        /// Strategy for a single well-formed rule in TOML syntax.
        fn arb_rule_toml(name: String) -> impl Strategy<Value = String> {
            let inputs = proptest::collection::vec(file_pattern(), 0..=3);
            let outputs = proptest::collection::vec(file_pattern(), 1..=3);
            let cmd = shell_cmd();
            (inputs, outputs, cmd).prop_map(move |(inp, out, cmd)| {
                let inp_str: Vec<String> = inp.iter().map(|s| format!("\"{}\"", s)).collect();
                let out_str: Vec<String> = out.iter().map(|s| format!("\"{}\"", s)).collect();
                format!(
                    "[rule.{}]\ninput = [{}]\noutput = [{}]\nshell = \"{}\"\n",
                    name,
                    inp_str.join(", "),
                    out_str.join(", "),
                    cmd,
                )
            })
        }

        /// Strategy for a valid Oxymakefile with 1-4 rules.
        fn arb_oxymakefile() -> impl Strategy<Value = String> {
            proptest::collection::vec(ident(), 1..=4)
                .prop_filter("rule names must be unique", |names| {
                    let set: std::collections::HashSet<_> = names.iter().collect();
                    set.len() == names.len()
                })
                .prop_flat_map(|names| {
                    let rule_strats: Vec<_> = names.into_iter().map(arb_rule_toml).collect();
                    rule_strats
                })
                .prop_map(|rules| rules.join("\n"))
        }

        proptest! {
            /// parse_workflow must never panic on arbitrary string input.
            ///
            /// It may return Ok or Err, but must not abort.
            #[test]
            fn parse_never_panics_on_arbitrary_input(input in "\\PC{0,500}") {
                let _ = parse_workflow(&input, Path::new("fuzz.toml"));
            }

            /// parse_workflow must never panic on arbitrary valid TOML that
            /// doesn't match the Oxymakefile schema.
            #[test]
            fn parse_never_panics_on_random_toml(
                key in ident(),
                value in "[a-zA-Z0-9_ ]{0,20}",
            ) {
                let toml = format!("{key} = \"{value}\"");
                let _ = parse_workflow(&toml, Path::new("fuzz.toml"));
            }

            /// A well-formed Oxymakefile with random rules parses successfully,
            /// and the number of parsed rules matches what was generated.
            #[test]
            fn valid_oxymakefile_parses(toml in arb_oxymakefile()) {
                let result = parse_workflow(&toml, Path::new("gen.toml"));
                prop_assert!(
                    result.is_ok(),
                    "valid TOML should parse: {:?}\nInput:\n{}",
                    result.err(),
                    toml,
                );
                let wf = result.unwrap();
                prop_assert!(!wf.rules.is_empty(), "should have at least one rule");
            }

            /// Every parsed rule has at least one output pattern.
            #[test]
            fn parsed_rules_have_outputs(toml in arb_oxymakefile()) {
                if let Ok(wf) = parse_workflow(&toml, Path::new("gen.toml")) {
                    for rule in &wf.rules {
                        prop_assert!(
                            !rule.outputs.is_empty(),
                            "rule '{}' should have at least one output",
                            rule.name.as_str(),
                        );
                    }
                }
            }

            /// Parsing is deterministic: the same input always yields the same
            /// rules (same names in the same order).
            #[test]
            fn parse_is_deterministic(toml in arb_oxymakefile()) {
                let r1 = parse_workflow(&toml, Path::new("a.toml"));
                let r2 = parse_workflow(&toml, Path::new("a.toml"));
                match (r1, r2) {
                    (Ok(w1), Ok(w2)) => {
                        let names1: Vec<&str> =
                            w1.rules.iter().map(|r| r.name.as_str()).collect();
                        let names2: Vec<&str> =
                            w2.rules.iter().map(|r| r.name.as_str()).collect();
                        prop_assert_eq!(names1, names2, "parse must be deterministic");
                    }
                    (Err(_), Err(_)) => {} // both fail is fine
                    _ => prop_assert!(false, "determinism violation: one Ok, one Err"),
                }
            }
        }
    }
}

#[cfg(test)]
mod materialize_tests {
    use std::path::Path;

    use super::parse_workflow;

    /// Schema 2 demands a minimum binary; schema 1 accepts the file as is.
    fn header(version: &str) -> String {
        match version {
            "1" => "format_version = \"1\"\n".to_owned(),
            other => format!("format_version = \"{other}\"\nox_version = \">=0.7.0\"\n"),
        }
    }

    /// The warning of #106, for both schemas and every value but `always`.
    #[test]
    fn a_materialize_other_than_always_is_named_once_per_rule() {
        for version in ["1", "2"] {
            for value in ["auto", "never", "final"] {
                let body = format!(
                    "{}[rule.one]\n\
                     output = [{{ path = \"mid.json\", materialize = \"{value}\" }}]\n\
                     call = \"m:one\"\n\
                     lang = \"python\"\n",
                    header(version)
                );
                let wf = parse_workflow(&body, Path::new("Oxymakefile.toml")).unwrap();
                let said: Vec<&String> = wf
                    .warnings
                    .iter()
                    .filter(|w| w.contains("materialize"))
                    .collect();
                assert_eq!(said.len(), 1, "{version} {value}: {:?}", wf.warnings);
                assert!(
                    said[0].starts_with("Oxymakefile.toml: rule `one`:"),
                    "{said:?}"
                );
                assert!(
                    said[0].contains(&format!("`materialize = \"{value}\"` on output `mid.json`")),
                    "{said:?}"
                );
                assert!(said[0].contains("saves no disk write"), "{said:?}");
                assert!(
                    said[0].contains("written to disk on every executor"),
                    "{said:?}"
                );
            }
        }
    }

    /// Written out, `always` gets none, and so does an output with no value.
    #[test]
    fn materialize_always_is_not_warned_about() {
        for output in [
            "{ path = \"mid.json\", materialize = \"always\" }",
            "\"mid.json\"",
        ] {
            let body = format!(
                "{}[rule.one]\noutput = [{output}]\nshell = \"touch mid.json\"\n",
                header("2")
            );
            let wf = parse_workflow(&body, Path::new("Oxymakefile.toml")).unwrap();
            assert!(
                !wf.warnings.iter().any(|w| w.contains("materialize")),
                "{output}: {:?}",
                wf.warnings
            );
        }
    }

    /// Several outputs of one rule are named on one line, each with its value.
    #[test]
    fn several_outputs_of_one_rule_share_one_warning() {
        let body = "format_version = \"2\"\n\
                    ox_version = \">=0.7.0\"\n\
                    [rule.one]\n\
                    output = [\n\
                    { path = \"a.json\", materialize = \"never\" },\n\
                    { path = \"b.json\", materialize = \"auto\" },\n\
                    ]\n\
                    shell = \"touch a.json b.json\"\n";
        let wf = parse_workflow(body, Path::new("Oxymakefile.toml")).unwrap();
        let said: Vec<&String> = wf
            .warnings
            .iter()
            .filter(|w| w.contains("materialize"))
            .collect();
        assert_eq!(said.len(), 1, "{:?}", wf.warnings);
        assert!(
            said[0].contains("`materialize = \"never\"` on output `a.json`"),
            "{said:?}"
        );
        assert!(
            said[0].contains("`materialize = \"auto\"` on output `b.json`"),
            "{said:?}"
        );
        assert!(said[0].contains("save no disk write"), "{said:?}");
        assert!(said[0].contains("the outputs are written"), "{said:?}");
    }
}

#[cfg(test)]
mod ignored_key_tests {
    use std::path::{Path, PathBuf};

    use super::{closest, distance, ignored_keys};

    fn warnings(body: &str) -> Vec<String> {
        ignored_keys(body, Path::new("Oxymakefile.toml")).unwrap()
    }

    #[test]
    fn an_unknown_rule_key_is_named_with_the_closest_accepted_one() {
        let found = warnings("[rule.a]\noutputs = [\"a.txt\"]\ncommand = \"echo a\"\n");
        assert_eq!(found.len(), 1, "{found:?}");
        assert!(found[0].contains("rule `a`"), "{found:?}");
        assert!(
            found[0].contains("`outputs` (did you mean `output`?)"),
            "{found:?}"
        );
        assert!(found[0].contains("`command`"), "{found:?}");
        assert!(!found[0].contains("`command` (did you mean"), "{found:?}");
    }

    #[test]
    fn a_rule_whose_keys_are_all_accepted_says_nothing() {
        assert!(warnings("[rule.a]\noutput = [\"a.txt\"]\nshell = \"echo a\"\n").is_empty());
    }

    #[test]
    fn an_unknown_root_key_is_named_too() {
        let found = warnings("rules = 1\n[rule.a]\noutput = [\"a.txt\"]\nshell = \"echo a\"\n");
        assert_eq!(found.len(), 1, "{found:?}");
        assert!(
            found[0].contains("`rules` (did you mean `rule`?)"),
            "{found:?}"
        );
    }

    /// The budget grows with the length of the name, so a short misspelling
    /// cannot reach an unrelated short key.
    #[test]
    fn the_proposal_is_close_or_absent() {
        let keys = crate::schema::RULE_KEYS;
        assert_eq!(closest("outputs", keys).as_deref(), Some("output"));
        assert_eq!(closest("shel", keys).as_deref(), Some("shell"));
        assert_eq!(closest("tag", keys).as_deref(), Some("tags"));
        // Two edits are allowed from six characters on.
        assert_eq!(closest("resorce", keys).as_deref(), Some("resources"));
        assert_eq!(closest("command", keys), None);
        assert_eq!(closest("cmd", keys), None);
        assert_eq!(closest("rule", keys), None);
    }

    #[test]
    fn distance_counts_edits() {
        assert_eq!(distance("output", "output"), 0);
        assert_eq!(distance("outputs", "output"), 1);
        assert_eq!(distance("", "run"), 3);
        assert_eq!(distance("command", "shell"), 7);
    }

    /// Every Oxymakefile of the repository, and every complete TOML block of
    /// its pages, must stay silent: a warning here means an example is wrong
    /// or the accepted names moved (#110).
    #[test]
    fn no_file_of_the_repository_gains_a_warning() {
        let root = PathBuf::from(concat!(env!("CARGO_MANIFEST_DIR"), "/../.."));
        let mut checked = 0;
        let mut found = Vec::new();
        for path in files(&root) {
            let Ok(text) = std::fs::read_to_string(&path) else {
                continue;
            };
            let bodies: Vec<String> = match path.extension().and_then(|e| e.to_str()) {
                Some("toml") => vec![text],
                Some("md") => toml_blocks(&text),
                _ => continue,
            };
            for body in bodies {
                if !body.contains("[rule.") {
                    continue;
                }
                let Ok(warnings) = ignored_keys(&body, &path) else {
                    continue;
                };
                checked += 1;
                found.extend(warnings);
            }
        }
        assert!(checked > 20, "only {checked} files read under {root:?}");
        assert!(found.is_empty(), "{found:#?}");
    }

    fn files(root: &Path) -> Vec<PathBuf> {
        let mut out = Vec::new();
        let mut stack = vec![root.to_path_buf()];
        while let Some(dir) = stack.pop() {
            let Ok(entries) = std::fs::read_dir(&dir) else {
                continue;
            };
            for entry in entries.flatten() {
                let path = entry.path();
                let name = entry.file_name();
                let name = name.to_string_lossy();
                if path.is_dir() {
                    // `docs/design` holds proposals: they write keys the
                    // format does not have yet, on purpose. A directory
                    // whose name starts with a dot is not the published
                    // tree either: `.git`, `.worktrees`, and whatever a
                    // checkout keeps beside them.
                    let skip =
                        name == "target" || name.starts_with('.') || path.ends_with("docs/design");
                    if !skip {
                        stack.push(path);
                    }
                } else if name.ends_with(".toml") || name.ends_with(".md") {
                    out.push(path);
                }
            }
        }
        out
    }

    fn toml_blocks(text: &str) -> Vec<String> {
        text.split("```toml\n")
            .skip(1)
            .filter_map(|rest| rest.split_once("```"))
            .map(|(block, _)| block.to_owned())
            .collect()
    }
}
