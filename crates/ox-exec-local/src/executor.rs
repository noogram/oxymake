//! Local executor — runs jobs as child processes on the host machine.
//!
//! [`LocalExecutor`] implements the `Executor` trait from `ox-core` by
//! spawning shell commands through `/bin/bash` (configurable) using
//! [`tokio::process::Command`].
//!
//! ## Execution model
//!
//! Each job is a single child process.  The executor captures stdout/stderr
//! to a log file under the run's log directory, measures wall-clock time,
//! and enforces per-job timeouts by killing the child after the deadline.
//!
//! ## Concurrency
//!
//! - **Sequential** (default): `max_jobs = None` — one job at a time.
//! - **Parallel**: `max_jobs = Some(n)` — up to `n` concurrent jobs.  The
//!   *scheduler* is responsible for limiting parallelism; the executor just
//!   advertises its capacity via [`Executor::max_concurrency`].

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;

use parking_lot::Mutex;

use ox_core::event::EventBus;
use ox_core::model::{
    CleanOutputs, ConcreteJob, EnvSpec, Event, ExecutionBlock, JobId, OutputRef, OutputStream,
};
use ox_core::traits::executor::*;

use crate::error::ExecLocalError;
use crate::process::{self, ProcessResult};
use tracing::{debug, warn};

use ox_core::atomic_output::temp_path;

/// State carried through the workspace for atomic output finalization.
///
/// Stored in [`Workspace::_private`] via [`Workspace::with_state`] and
/// recovered in `finalize_workspace` via [`Workspace::into_state`].
#[derive(Debug)]
struct AtomicOutputState {
    /// Absolute paths to declared file outputs.
    output_files: Vec<PathBuf>,
    /// Policy carried from the job to failure and validation cleanup.
    clean_outputs: CleanOutputs,
    /// Identities after pre-cleanup, before the attempt writes any outputs.
    output_identities: Vec<Option<FileIdentity>>,
    /// Exclusive locks over every output path, held from `prepare_workspace`
    /// (before any output is touched) until `finalize_workspace` returns, so
    /// no second session can write any of the same paths. `None` when the
    /// job declares no file outputs. Dropped with the state, which releases
    /// the session's descriptors; the job child holds inherited duplicates
    /// (see `execute`) so the kernel keeps each `flock` until it exits too.
    output_locks: Option<crate::lock::OutputLocks>,
}

/// Metadata identity, with nanosecond modification-time precision.
#[derive(Debug, PartialEq, Eq)]
struct FileIdentity {
    #[cfg(unix)]
    device: u64,
    #[cfg(unix)]
    inode: u64,
    size: u64,
    modified: std::time::SystemTime,
}

impl FileIdentity {
    fn read(path: &std::path::Path) -> Option<Self> {
        #[cfg(unix)]
        use std::os::unix::fs::MetadataExt;
        let metadata = std::fs::metadata(path).ok()?;
        Some(Self {
            #[cfg(unix)]
            device: metadata.dev(),
            #[cfg(unix)]
            inode: metadata.ino(),
            size: metadata.len(),
            modified: metadata.modified().ok()?,
        })
    }
}

impl AtomicOutputState {
    fn unchanged(&self, index: usize, path: &std::path::Path) -> bool {
        self.output_identities
            .get(index)
            .is_some_and(|before| before.is_some() && *before == FileIdentity::read(path))
    }

    fn kept_message(&self) -> String {
        if self.clean_outputs == CleanOutputs::Never {
            return String::new();
        }
        let kept: Vec<_> = self
            .output_files
            .iter()
            .enumerate()
            .filter(|(index, path)| self.unchanged(*index, path))
            .map(|(_, path)| path.display().to_string())
            .collect();
        if kept.is_empty() {
            String::new()
        } else {
            format!("; kept, unchanged by this attempt: {}", kept.join(", "))
        }
    }

    async fn cleanup_failure(&self) {
        for (index, path) in self.output_files.iter().enumerate() {
            if self.clean_outputs != CleanOutputs::Never && !self.unchanged(index, path) {
                let _ = tokio::fs::remove_file(path).await;
            }
            let _ = tokio::fs::remove_file(temp_path(path)).await;
        }
    }
}

/// Local executor that runs jobs as subprocesses on the current machine.
///
/// # Examples
///
/// ```no_run
/// use ox_exec_local::executor::LocalExecutor;
///
/// // Sequential executor (one job at a time).
/// let exec = LocalExecutor::new();
///
/// // Parallel executor (up to 4 concurrent jobs).
/// let exec = LocalExecutor::with_max_jobs(4);
/// ```
#[derive(Debug)]
pub struct LocalExecutor {
    /// Maximum concurrent jobs (`None` means 1 — sequential).
    max_jobs: Option<usize>,
    /// Map of running job IDs to their child-process handles, used for
    /// cancellation.  The `u32` is the OS PID.
    running: Arc<Mutex<HashMap<String, u32>>>,
    /// Warm call-mode dispatches in flight: job ID → worker-pool env key.
    /// Warm jobs have no PID of their own (they run inside the template's
    /// forked child), so `cancel()` routes them to the pool's group kill
    /// instead of the PID map.
    warm_running: Arc<Mutex<HashMap<String, String>>>,
    /// Job IDs whose warm dispatch was killed by `cancel()`. Consulted by
    /// `execute()` so a cancelled dispatch returns `Cancelled` instead of
    /// falling back to cold spawn (which would re-run the job).
    warm_cancelled: Arc<Mutex<std::collections::HashSet<String>>>,
    /// Event bus for streaming job output (used when verbosity >= 2).
    event_bus: Option<EventBus>,
    /// Warm worker pool for call-mode jobs (Stage 5: fork-after-import).
    /// When present, call-mode jobs try warm dispatch before falling back
    /// to cold subprocess spawn.
    worker_pool: Option<Arc<crate::worker_pool::WorkerPool>>,
}

impl LocalExecutor {
    /// Create a new sequential local executor (one job at a time).
    pub fn new() -> Self {
        Self {
            max_jobs: None,
            running: Arc::new(Mutex::new(HashMap::new())),
            warm_running: Arc::new(Mutex::new(HashMap::new())),
            warm_cancelled: Arc::new(Mutex::new(std::collections::HashSet::new())),
            event_bus: None,
            worker_pool: None,
        }
    }

    /// Create a local executor that supports up to `max_jobs` concurrent jobs.
    pub fn with_max_jobs(max_jobs: usize) -> Self {
        Self {
            max_jobs: Some(max_jobs),
            running: Arc::new(Mutex::new(HashMap::new())),
            warm_running: Arc::new(Mutex::new(HashMap::new())),
            warm_cancelled: Arc::new(Mutex::new(std::collections::HashSet::new())),
            event_bus: None,
            worker_pool: None,
        }
    }

    /// Attach a warm worker pool for call-mode job acceleration.
    ///
    /// When set, call-mode jobs attempt warm dispatch (fork-after-import)
    /// before falling back to cold subprocess spawn.
    pub fn with_worker_pool(mut self, pool: Arc<crate::worker_pool::WorkerPool>) -> Self {
        self.worker_pool = Some(pool);
        self
    }

    /// Attach an event bus for real-time output streaming.
    ///
    /// When set, the executor emits [`Event::JobOutput`] events for each
    /// line of stdout/stderr during job execution.  Used by `-vv` mode.
    pub fn with_event_bus(mut self, event_bus: EventBus) -> Self {
        self.event_bus = Some(event_bus);
        self
    }

    /// Extract the shell command string from a job's execution block.
    ///
    /// For Call mode, returns `None` — the caller must use
    /// [`call_mode::generate_wrapper`] instead.
    fn shell_command(job: &ConcreteJob) -> Result<Option<String>, ExecLocalError> {
        match &job.execution {
            ExecutionBlock::Shell { command } => Ok(Some(command.clone())),
            ExecutionBlock::Run { code, lang } => {
                // Execute inline code via the language interpreter. For Python
                // `run:` blocks (the Snakemake-translation path), inject a
                // preamble defining `input`, `output`, `params`, `wildcards`,
                // `threads`, `log`, and `resources` so the user code sees the
                // same injected objects Snakemake provides.
                let full = if is_python_lang(lang) {
                    format!("{}\n{code}", python_run_preamble(job))
                } else {
                    code.clone()
                };
                Ok(Some(format!("{lang} -c {}", shell_escape(&full))))
            }
            ExecutionBlock::Script { path, lang } => {
                let interpreter = lang.as_deref().unwrap_or("sh");
                Ok(Some(format!("{interpreter} {}", path.display())))
            }
            ExecutionBlock::Call { .. } => Ok(None),
        }
    }
}

impl Default for LocalExecutor {
    fn default() -> Self {
        Self::new()
    }
}

/// Minimally escape a string for safe embedding in a shell single-quote context.
fn shell_escape(s: &str) -> String {
    format!("'{}'", s.replace('\'', "'\\''"))
}

/// Returns `true` if the `run:` block's language is Python (the only language
/// for which we inject a Snakemake-compatible preamble).
fn is_python_lang(lang: &str) -> bool {
    let l = lang.trim();
    l == "python" || l == "python3" || l.starts_with("python")
}

/// Render a Python string literal that safely embeds `s` (handles quotes,
/// backslashes, newlines). JSON string syntax is a subset of Python's, so a
/// JSON-encoded string is a valid Python `str` literal.
fn py_str(s: &str) -> String {
    // serde_json always emits a double-quoted, fully-escaped string.
    serde_json::to_string(s).unwrap_or_else(|_| "\"\"".to_string())
}

/// File path of an input/output reference, if it is a concrete file.
fn ref_file_str(reference: &OutputRef) -> Option<String> {
    match reference {
        OutputRef::File(p) => Some(p.display().to_string()),
        _ => None,
    }
}

/// Build the Snakemake-compatible Python preamble for a `run:` block.
///
/// Defines `input`, `output`, `log` (list-like, with attribute access for
/// named entries and a space-joined `str()`), `params`, `wildcards`,
/// `resources` (dict-like with attribute access), and `threads` (int) so the
/// translated Snakemake `run:` body executes against the same namespace it
/// expects.
fn python_run_preamble(job: &ConcreteJob) -> String {
    // Positional file lists.
    let input_paths: Vec<String> = job
        .inputs
        .iter()
        .filter_map(|i| ref_file_str(&i.reference))
        .map(|s| py_str(&s))
        .collect();
    let output_paths: Vec<String> = job
        .outputs
        .iter()
        .filter_map(|o| ref_file_str(&o.reference))
        .map(|s| py_str(&s))
        .collect();

    // Named entries.
    let input_named: Vec<String> = job
        .inputs
        .iter()
        .filter_map(|i| {
            let name = i.name.as_ref()?;
            let path = ref_file_str(&i.reference)?;
            Some(format!("{}: {}", py_str(name), py_str(&path)))
        })
        .collect();
    let output_named: Vec<String> = job
        .outputs
        .iter()
        .filter_map(|o| {
            let name = o.name.as_ref()?;
            let path = ref_file_str(&o.reference)?;
            Some(format!("{}: {}", py_str(name), py_str(&path)))
        })
        .collect();

    // Log paths (stdout + stderr, in that order).
    let mut log_paths: Vec<String> = Vec::new();
    if let Some(ref s) = job.log.stdout {
        log_paths.push(py_str(s));
    }
    if let Some(ref s) = job.log.stderr {
        log_paths.push(py_str(s));
    }

    // params / wildcards as string-keyed dicts.
    let params: Vec<String> = job
        .params
        .iter()
        .map(|(k, v)| format!("{}: {}", py_str(k), py_str(v)))
        .collect();
    let wildcards: Vec<String> = job
        .wildcards
        .iter()
        .map(|(k, v)| format!("{}: {}", py_str(k), py_str(v)))
        .collect();

    // resources as a dict; threads derived from `cpu` (default 1).
    let resources: Vec<String> = job
        .resources
        .iter()
        .map(|(k, v)| {
            let val = match v {
                ox_core::model::ResourceValue::Int(n) => n.to_string(),
                ox_core::model::ResourceValue::Float(f) => f.0.to_string(),
                ox_core::model::ResourceValue::Str(s) => py_str(s),
            };
            format!("{}: {}", py_str(k), val)
        })
        .collect();
    let threads = job
        .resources
        .get("cpu")
        .and_then(|v| v.as_u64())
        .filter(|n| *n > 0)
        .unwrap_or(1);

    format!(
        r#"class _OxyIO(list):
    def __init__(self, items, names):
        list.__init__(self, items)
        self._names = names
        for _k, _v in names.items():
            setattr(self, _k, _v)
    def __str__(self):
        return " ".join(str(_x) for _x in self)
    def get(self, _k, _d=None):
        return self._names.get(_k, _d)
class _OxyNS(dict):
    def __init__(self, d):
        dict.__init__(self, d)
        for _k, _v in d.items():
            setattr(self, _k, _v)
    def __getattr__(self, _k):
        try:
            return self[_k]
        except KeyError:
            raise AttributeError(_k)
input = _OxyIO([{input_list}], {{{input_named}}})
output = _OxyIO([{output_list}], {{{output_named}}})
log = _OxyIO([{log_list}], {{}})
params = _OxyNS({{{params}}})
wildcards = _OxyNS({{{wildcards}}})
resources = _OxyNS({{{resources}}})
threads = {threads}"#,
        input_list = input_paths.join(", "),
        input_named = input_named.join(", "),
        output_list = output_paths.join(", "),
        output_named = output_named.join(", "),
        log_list = log_paths.join(", "),
        params = params.join(", "),
        wildcards = wildcards.join(", "),
        resources = resources.join(", "),
        threads = threads,
    )
}

/// Resolve a job's environment specification into a command wrapper.
///
/// Returns the (possibly wrapped) command string and any extra environment
/// variables that should be injected into the child process.
///
/// The wrapper itself lives in [`ox_core::environment`], shared with the SLURM
/// backend, which asks it for the same commands with network access off (#73).
/// Here the command runs on this host, which has one: a wrapper may resolve
/// and download what the environment needs.
fn resolve_environment(
    command: &str,
    env: &Option<EnvSpec>,
    shell: &str,
) -> Result<(String, Vec<(String, String)>), ExecLocalError> {
    let wrapped = ox_core::environment::wrap(
        command,
        env.as_ref(),
        &ox_core::environment::Wrap::here(shell),
    )
    .map_err(|refused| ExecLocalError::UnsupportedExecution(refused.to_string()))?;
    // Nothing this host runs needs a line before the command.
    debug_assert!(wrapped.prelude.is_empty());
    Ok((wrapped.command, vec![]))
}

fn resolve_job_environment(
    command: &str,
    environment: &Option<EnvSpec>,
    declared_env: &std::collections::BTreeMap<String, String>,
    shell: &str,
) -> Result<(String, Vec<(String, String)>), ExecLocalError> {
    if let Some(EnvSpec::Docker { image }) = environment {
        let env_flags = declared_env
            .keys()
            .map(|name| format!(" --env {}", shell_escape(name)))
            .collect::<String>();
        let wrapped = format!(
            "docker run --rm{env_flags} {} {} -c {}",
            shell_escape(image),
            shell_escape(shell),
            shell_escape(command),
        );
        return Ok((wrapped, vec![]));
    }
    resolve_environment(command, environment, shell)
}

/// Resolve `InMemory` inputs to temporary files for call-mode execution.
///
/// When a call-mode job has `OutputRef::InMemory` inputs, the data must be
/// materialized to temp files so the generated Python wrapper can read it.
/// Returns `Some(cloned_job)` with InMemory inputs replaced by File refs,
/// or `None` if no InMemory inputs exist (no modification needed).
/// Build the command argv for spawning a warm worker process.
///
/// For `uv` environments, produces `["uv", "run", ..., "python3", "script.py"]`.
/// For no environment, just `["python3", "script.py"]`.
/// The key a warm worker is pooled under: one per environment, and two
/// environments that differ in any way get two keys.
///
/// A worker is started *inside* the environment — since #73 that includes the
/// project directory `--project` names — so a key that several environments
/// share would send one rule's calls into another rule's project. The value is
/// hashed because it names a file: `a/b.txt` and `a_b.txt` are two files.
fn warm_env_key(environment: Option<&EnvSpec>) -> String {
    let Some(environment) = environment else {
        return "system".to_string();
    };
    let short = |kind: &str, value: &str| {
        let digest = blake3::hash(value.as_bytes()).to_hex();
        format!("{kind}_{}", &digest[..16])
    };
    match environment {
        EnvSpec::System => "system".to_string(),
        EnvSpec::Uv {
            project,
            requirements,
        } => short(
            "uv",
            &format!(
                "{}\u{0}{}",
                project.as_deref().unwrap_or(""),
                requirements.as_deref().unwrap_or("")
            ),
        ),
        EnvSpec::Conda { env } => short("conda", env),
        EnvSpec::Docker { image } => short("docker", image),
        EnvSpec::Nix { expr } => short("nix", expr),
        EnvSpec::Apptainer { image } => short("apptainer", image),
    }
}

fn warm_worker_argv(job: &ConcreteJob, script_path: &std::path::Path) -> Vec<String> {
    use ox_core::model::EnvSpec;
    let script = script_path.display().to_string();
    // uv looks for a project from the working directory upwards, so one in a
    // sub-directory has to be named, here as in the wrapper (#73).
    let project = |project: &Option<String>| -> Vec<String> {
        project
            .as_deref()
            .map(std::path::Path::new)
            .and_then(std::path::Path::parent)
            .filter(|parent| !parent.as_os_str().is_empty())
            .map(|parent| {
                vec![
                    "--project".to_string(),
                    parent.to_string_lossy().into_owned(),
                ]
            })
            .unwrap_or_default()
    };
    match &job.environment {
        Some(EnvSpec::Uv {
            project: declared,
            requirements: Some(req),
        }) => {
            let mut argv = vec!["uv".to_string(), "run".to_string()];
            argv.extend(project(declared));
            argv.extend([
                "--with-requirements".to_string(),
                req.clone(),
                "--".to_string(),
                "python3".to_string(),
                script,
            ]);
            argv
        }
        Some(EnvSpec::Uv {
            project: declared,
            requirements: None,
        }) => {
            let mut argv = vec!["uv".to_string(), "run".to_string()];
            argv.extend(project(declared));
            argv.extend(["--".to_string(), "python3".to_string(), script]);
            argv
        }
        _ => vec!["python3".into(), script],
    }
}

/// Resolve in-memory inputs to temporary files for call-mode execution.
///
/// Call-mode jobs generate a Python wrapper script that reads inputs from
/// disk. This function materializes in-memory data to temp files and
/// rewrites the job's input references to point at them.
///
/// Handles two cases:
/// - `OutputRef::InMemory` — data keyed by type_hint in the memory map
/// - `OutputRef::File` where the file doesn't exist on disk but data is
///   available in the memory map (Stage 2: upstream kept data in memory)
async fn resolve_memory_inputs(
    job: &ConcreteJob,
    work_dir: &std::path::Path,
    memory_map: Option<&ox_core::memory_map::OutputMemoryMap>,
) -> Result<Option<ConcreteJob>, ExecLocalError> {
    let mem_map = match memory_map {
        Some(m) => m,
        None => {
            // No memory map — check if any InMemory inputs exist (which
            // would be an error without a map).
            if job
                .inputs
                .iter()
                .any(|i| matches!(i.reference, OutputRef::InMemory { .. }))
            {
                return Err(ExecLocalError::UnsupportedExecution(
                    "job has InMemory inputs but no memory map is available".into(),
                ));
            }
            return Ok(None);
        }
    };

    let mut resolved = job.clone();
    let mut changed = false;

    for (i, input) in resolved.inputs.iter_mut().enumerate() {
        match &input.reference {
            OutputRef::InMemory { type_hint } => {
                let key = match type_hint {
                    Some(hint) => hint.clone(),
                    None => format!("{}:input:{i}", job.id),
                };

                let data = mem_map.get(&key).ok_or_else(|| {
                    ExecLocalError::UnsupportedExecution(format!(
                        "InMemory input {key:?} not found in memory map"
                    ))
                })?;

                let ext = input.format.as_deref().unwrap_or("bin");
                let temp_path = work_dir.join(format!(".oxymake_mem_{}_{i}.{ext}", job.id));
                tokio::fs::write(&temp_path, &*data).await?;

                input.reference = OutputRef::File(temp_path);
                changed = true;
            }
            // If the file doesn't exist on disk but we have data in the
            // memory map, write it to a temp file. This handles the
            // Stage 2 case where the upstream job's output was kept in
            // memory and the async disk writer hasn't flushed yet.
            OutputRef::File(p) if !p.exists() => {
                let key = ox_core::job_graph::output_ref_key(&input.reference);
                if let Some(data) = mem_map.get(&key) {
                    let ext = input
                        .format
                        .as_deref()
                        .or_else(|| p.extension().and_then(|e| e.to_str()))
                        .unwrap_or("bin");
                    let temp_path = work_dir.join(format!(".oxymake_mem_{}_{i}.{ext}", job.id));
                    tokio::fs::write(&temp_path, &*data).await?;
                    input.reference = OutputRef::File(temp_path);
                    changed = true;
                }
            }
            _ => {}
        }
    }

    Ok(if changed { Some(resolved) } else { None })
}

/// Read the last `n` lines from a log file, returning `None` if the file
/// cannot be read or is empty.
async fn read_log_tail(path: &std::path::Path, n: usize) -> Option<String> {
    let content = tokio::fs::read_to_string(path).await.ok()?;
    let lines: Vec<&str> = content.lines().collect();
    let start = lines.len().saturating_sub(n);
    let tail = lines[start..].join("\n");
    if tail.is_empty() { None } else { Some(tail) }
}

/// The two dispositions the local executor can send to a job's process group.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Signal {
    /// Cooperative stop — the child may trap it and clean up.
    Term,
    /// Unconditional stop — cannot be trapped or ignored.
    Kill,
}

impl Signal {
    #[cfg(unix)]
    fn as_libc(self) -> libc::c_int {
        match self {
            Signal::Term => libc::SIGTERM,
            Signal::Kill => libc::SIGKILL,
        }
    }

    #[cfg(not(unix))]
    fn flag(self) -> &'static str {
        match self {
            Signal::Term => "-TERM",
            Signal::Kill => "-KILL",
        }
    }

    fn name(self) -> &'static str {
        match self {
            Signal::Term => "SIGTERM",
            Signal::Kill => "SIGKILL",
        }
    }
}

impl LocalExecutor {
    /// Send `signal` to the process group of a running job.
    ///
    /// Shared by [`Executor::cancel`] (SIGTERM) and [`Executor::kill`]
    /// (SIGKILL): only the disposition differs, the lookup — cold PID first,
    /// then warm worker pool — is identical.
    async fn signal_job(&self, job_id: &JobId, signal: Signal) {
        let pid = self.running.lock().get(job_id.as_str()).copied();
        if let Some(pid) = pid {
            debug!(
                target: "ox.executor",
                counter = "executor.local.signal",
                job_id = %job_id,
                pid,
                signal = signal.name(),
                "signalling job process group"
            );
            #[cfg(unix)]
            {
                // Safety: killpg with a valid PGID is a standard POSIX
                // syscall.  The process group was created by
                // process_group(0) in spawn_shell_with_callback.
                unsafe {
                    libc::killpg(pid as libc::pid_t, signal.as_libc());
                }
            }
            #[cfg(not(unix))]
            {
                let _ = std::process::Command::new("kill")
                    .args([signal.flag(), &pid.to_string()])
                    .status();
            }
            return;
        }

        // Warm call-mode dispatches have no PID of their own — they run
        // inside the worker pool's forked child. Mark the job cancelled
        // (so execute() surfaces Cancelled instead of falling back to a
        // cold re-run) and kill the worker's process group via the pool.
        // The pool's teardown is a SIGKILL already, so both dispositions
        // land on the same call.
        let env_key = self.warm_running.lock().get(job_id.as_str()).cloned();
        if let Some(env_key) = env_key {
            debug!(
                target: "ox.executor",
                counter = "executor.local.signal",
                job_id = %job_id,
                env_key = %env_key,
                signal = signal.name(),
                "killing warm worker group"
            );
            self.warm_cancelled.lock().insert(job_id.to_string());
            if let Some(ref pool) = self.worker_pool {
                pool.kill_env(&env_key).await;
            }
            return;
        }

        warn!(
            target: "ox.executor",
            job_id = %job_id,
            signal = signal.name(),
            "signal requested but job not in running map"
        );
    }
}

impl Executor for LocalExecutor {
    fn executor_name(&self, _job: &ConcreteJob) -> &str {
        "local"
    }

    fn endpoint(&self, _job: &ConcreteJob) -> Option<String> {
        Some(ox_state::host::hostname().to_string())
    }

    type Error = ExecLocalError;

    /// Initialize the executor.  No-op for local execution.
    async fn init(&self) -> Result<(), Self::Error> {
        Ok(())
    }

    /// Verify we can spawn a child process by running `true` under the default shell.
    async fn health_check(&self) -> Result<(), Self::Error> {
        let output = tokio::process::Command::new(ox_core::model::DEFAULT_SHELL)
            .arg("-c")
            .arg("true")
            .output()
            .await
            .map_err(ExecLocalError::SpawnFailed)?;

        if !output.status.success() {
            return Err(ExecLocalError::SpawnFailed(std::io::Error::other(format!(
                "health-check command `{} -c true` returned non-zero",
                ox_core::model::DEFAULT_SHELL
            ))));
        }
        Ok(())
    }

    /// Clean up executor resources.  No-op for local execution.
    async fn cleanup(&self) -> Result<(), Self::Error> {
        Ok(())
    }

    /// Advertise local executor capabilities.
    ///
    /// The local executor supports memory passing (same-machine, same-FS)
    /// but not GPU scheduling, streaming, or shadow directories.
    fn capabilities(&self) -> ExecutorCapabilities {
        ExecutorCapabilities {
            supports_memory_passing: true,
            ..ExecutorCapabilities::default()
        }
    }

    /// Return the maximum concurrency this executor supports.
    fn max_concurrency(&self) -> Option<usize> {
        self.max_jobs
    }

    /// Prepare a workspace for job execution.
    ///
    /// Uses the current working directory.  Ensures output directories exist
    /// (like Snakemake's automatic directory creation).  Removes stale outputs
    /// and `.oxytmp` staging files to prevent corrupt cache entries from
    /// previous failed runs.
    async fn prepare_workspace(
        &self,
        job: &ConcreteJob,
        ctx: &ExecContext,
    ) -> Result<Workspace, Self::Error> {
        let work_dir = std::env::current_dir()?;
        let mut output_files = Vec::new();

        // Create output directories before execution.
        for output in &job.outputs {
            if let OutputRef::File(p) = &output.reference {
                let normalized = ox_core::output_path::validate_output_path(
                    &job.id,
                    p,
                    &work_dir,
                    &ctx.trusted_dirs,
                )?;

                if let Some(parent) = normalized.parent()
                    && !parent.as_os_str().is_empty()
                {
                    tokio::fs::create_dir_all(parent).await?;
                }

                output_files.push(normalized);
            }
        }

        // Lock every output path BEFORE deleting any existing output or
        // staging file. The scheduler's dispatch-time claim (ADR-012, #3)
        // keeps two sessions from executing the same job; these locks are
        // the defence in depth behind it — a reclaimed job whose killed
        // owner's orphaned shell is still writing would otherwise interleave
        // writes and commit a mixed set (issue #2). A session that cannot
        // lock all of its output paths fails closed here, before touching
        // the filesystem, so the peer's outputs are never disturbed.
        // The guards are stored in the workspace state and released only
        // after `finalize_workspace` commits, so the locks span execution +
        // commit; the job child inherits duplicates in `execute`.
        let output_locks = if output_files.is_empty() {
            None
        } else {
            use crate::lock::{Acquired, LockError, OutputLocks};
            match OutputLocks::acquire(&work_dir, &output_files) {
                Ok(Acquired::Held(guard)) => Some(guard),
                Ok(Acquired::Contended { path, holder }) => {
                    return Err(ExecLocalError::ConcurrentExecution {
                        job: job.id.to_string(),
                        path: path.display().to_string(),
                        holder,
                    });
                }
                Err(LockError::Unsupported(reason)) => {
                    return Err(ExecLocalError::LockUnsupported {
                        job: job.id.to_string(),
                        reason: reason.to_string(),
                    });
                }
                Err(LockError::Io(e)) => return Err(ExecLocalError::Io(e)),
            }
        };

        // Under the lock, always clear engine scratch. The default also clears
        // existing outputs so stale data cannot masquerade as a valid result;
        // the other policies let the script reuse and validate existing files.
        for normalized in &output_files {
            let _ = tokio::fs::remove_file(temp_path(normalized)).await;
            if job.clean_outputs == CleanOutputs::Always {
                let _ = tokio::fs::remove_file(normalized).await;
            }
        }

        // Stage 2: Materialize in-memory inputs to disk before execution.
        //
        // Shell jobs need real files on disk — there is no way to pass raw
        // bytes to `bash -c "..."`. So we write in-memory data to the
        // expected file path, avoiding the latency of the upstream job's
        // async disk write (the data is already in process memory).
        //
        // Priority: `input_data` (scheduler's memory_store, already
        // Arc<[u8]>) first, then `memory_map` (OutputMemoryMap, populated
        // by the spawned executor task) as fallback.
        for input in &job.inputs {
            if let OutputRef::File(p) = &input.reference {
                let key = ox_core::job_graph::output_ref_key(&input.reference);

                // Check input_data first (scheduler's memory_store), then
                // memory_map (OutputMemoryMap) as fallback. Both use Arc<[u8]>
                // — we hold the Arc while writing, no cloning needed.
                let from_input_data = ctx.input_data.get(&key);
                let from_memory_map;
                let bytes: Option<&[u8]> = if let Some(arc) = from_input_data {
                    Some(arc.as_ref())
                } else if let Some(ref mem_map) = ctx.memory_map {
                    from_memory_map = mem_map.get(&key);
                    from_memory_map.as_deref()
                } else {
                    None
                };

                // Page-cache-aware materialization: if the file already
                // exists on disk, the subprocess can read it directly from
                // the OS page cache (hot after finalize_workspace). Only
                // write from memory when the file does NOT exist — e.g.,
                // Never-policy outputs or outputs from a memory-only path.
                //
                // This avoids the disk→memory→disk round-trip that was
                // causing +7.6% overhead on the PHF pipeline (6.5 GB of
                // unnecessary memcpy).
                let resolved = if p.is_absolute() {
                    p.clone()
                } else {
                    work_dir.join(p)
                };

                let file_exists = tokio::fs::metadata(&resolved).await.is_ok();

                if !file_exists && let Some(bytes) = bytes {
                    if let Some(parent) = resolved.parent()
                        && !parent.as_os_str().is_empty()
                    {
                        tokio::fs::create_dir_all(parent).await?;
                    }
                    tokio::fs::write(&resolved, bytes).await?;
                }
            }
        }

        let state = AtomicOutputState {
            output_identities: output_files.iter().map(|p| FileIdentity::read(p)).collect(),
            output_files,
            clean_outputs: job.clean_outputs,
            output_locks,
        };
        Ok(Workspace::with_state(work_dir, state))
    }

    /// Execute a job by spawning a child process.
    ///
    /// The command is derived from the job's [`ExecutionBlock`]:
    /// - `Shell` — run directly via the job's shell (default `/bin/bash`)
    /// - `Run`   — pass inline code to the language interpreter
    /// - `Script`— invoke the script file with the interpreter
    /// - `Call`  — unsupported (returns an error)
    ///
    /// stdout/stderr are captured to `{ctx.log_dir}/{job_id}.log`.
    #[tracing::instrument(
        name = "executor.local.execute",
        skip_all,
        fields(job_id = %job.id, executor = "local"),
    )]
    async fn execute(
        &self,
        job: &ConcreteJob,
        workspace: &Workspace,
        ctx: &ExecContext,
    ) -> Result<JobResult, Self::Error> {
        debug!(
            target: "ox.executor",
            counter = "executor.local.spawn",
            job_id = %job.id,
            "spawn"
        );
        let log_path = ctx.log_dir.join(format!("{}.log", job.id));
        let work_dir = workspace.work_dir.clone();

        // Ensure the log directory exists.
        tokio::fs::create_dir_all(&ctx.log_dir).await?;

        // Stage 2: if any inputs have in-memory data (from
        // ExecContext::input_data), write them to temp files so the
        // subprocess can read them. Build a mapping from output-ref keys
        // to the temp file paths for call-mode wrapper generation.
        let mut mem_temp_files: Vec<PathBuf> = Vec::new();
        let mut resolved_job;
        let job_ref = if !ctx.input_data.is_empty() {
            resolved_job = job.clone();
            for input in &mut resolved_job.inputs {
                let key = ox_core::job_graph::output_ref_key(&input.reference);
                if let Some(data) = ctx.input_data.get(&key) {
                    // Write in-memory data to a temp file.
                    let temp_path =
                        work_dir.join(format!(".oxymake_mem_{}.dat", key.replace(['/', '.'], "_")));
                    tokio::fs::write(&temp_path, data.as_ref()).await?;
                    mem_temp_files.push(temp_path.clone());
                    // Replace the input reference with the temp file path,
                    // preserving the original format hint so codecs resolve.
                    if input.format.is_none() {
                        // Infer format from original file path if available.
                        if let OutputRef::File(p) = &input.reference {
                            input.format = p
                                .extension()
                                .and_then(|e| e.to_str())
                                .map(|s| s.to_string());
                        }
                    }
                    input.reference = OutputRef::File(temp_path);
                }
            }
            &resolved_job
        } else {
            job
        };

        // Determine the shell command — Call mode generates a wrapper script.
        let (raw_command, _wrapper_path) = match Self::shell_command(job_ref)? {
            Some(cmd) => (cmd, None),
            None => {
                // Call mode: resolve InMemory inputs to temp files so the
                // wrapper script can read them. Use `job_ref` (not `job`)
                // so that any input_data rewrites from above are preserved —
                // the wrapper sees temp file paths instead of the original
                // (possibly non-existent) disk paths.
                let resolved_job =
                    resolve_memory_inputs(job_ref, &work_dir, ctx.memory_map.as_ref()).await?;
                let wrapper_job = resolved_job.as_ref().unwrap_or(job_ref);

                // Stage 5: Try warm dispatch (fork-after-import) before cold spawn.
                if let Some(ref pool) = self.worker_pool
                    && wrapper_job.env.is_empty()
                {
                    let env_key = warm_env_key(wrapper_job.environment.as_ref());
                    let warmup_script = crate::call_mode::generate_warmup_script_with_mode(
                        wrapper_job,
                        pool.mode(),
                    )?;

                    // Build argv: the script path is inside the pool's work_dir.
                    let script_path = work_dir.join(format!(".oxymake_warm_{env_key}.py"));
                    let argv = warm_worker_argv(wrapper_job, &script_path);

                    match pool.ensure_warm(&env_key, &argv, &warmup_script).await {
                        Err(e) => {
                            eprintln!("[warm-workers] failed to warm env {env_key}: {e}");
                        }
                        Ok(()) => {
                            let payload = crate::call_mode::build_dispatch_payload(wrapper_job)?;
                            let timeout = wrapper_job
                                .timeout
                                .unwrap_or(std::time::Duration::from_secs(300));

                            // Track the dispatch so cancel() can route this
                            // job to the pool (warm jobs have no PID in the
                            // `running` map).
                            self.warm_running
                                .lock()
                                .insert(job.id.to_string(), env_key.clone());
                            let dispatch_start = std::time::Instant::now();
                            let dispatch_result = pool.dispatch(&env_key, &payload, timeout).await;
                            self.warm_running.lock().remove(job.id.as_str());
                            match dispatch_result {
                                Ok(usage) => {
                                    // Completed before any cancel took effect —
                                    // drop a stale cancel marker if one raced in.
                                    self.warm_cancelled.lock().remove(job.id.as_str());
                                    // Warm dispatch succeeded — skip cold path.
                                    for temp in &mem_temp_files {
                                        let _ = tokio::fs::remove_file(temp).await;
                                    }
                                    return Ok(JobResult {
                                        job_id: job.id.clone(),
                                        exit_code: 0,
                                        duration: dispatch_start.elapsed(),
                                        peak_memory_bytes: usage.peak_memory_bytes,
                                        cpu_time: usage.cpu_time,
                                        log_path: None,
                                        stderr_tail: None,
                                    });
                                }
                                Err(e) => {
                                    // If the dispatch died because cancel()
                                    // killed the worker, surface the
                                    // cancellation — falling back to cold
                                    // spawn would re-run a cancelled job.
                                    if self.warm_cancelled.lock().remove(job.id.as_str()) {
                                        return Err(ExecLocalError::Cancelled);
                                    }
                                    // Warm dispatch failed — fall through to cold spawn.
                                    eprintln!(
                                        "[warm-workers] dispatch failed for {}: {e}, falling back to cold spawn",
                                        job.id
                                    );
                                }
                            }
                        } // Ok(()) arm
                    } // match ensure_warm
                }

                // Cold path: generate a Python wrapper script.
                let script = crate::call_mode::generate_wrapper(wrapper_job)?;
                let script_path = work_dir.join(format!(".oxymake_call_{}.py", wrapper_job.id));
                tokio::fs::write(&script_path, &script).await?;
                let cmd = crate::call_mode::wrapper_command(&script_path);
                (cmd, Some(script_path))
            }
        };

        let shell = job
            .shell_executable
            .as_deref()
            .unwrap_or(ox_core::model::DEFAULT_SHELL);
        let (command, backend_env_vars) =
            resolve_job_environment(&raw_command, &job.environment, &job.env, shell)?;
        let mut env_vars: Vec<(String, String)> = job
            .env
            .iter()
            .map(|(name, value)| (name.clone(), value.clone()))
            .collect();
        env_vars.extend(backend_env_vars);

        // Log the resolved command so users can reproduce manually.
        if let Some(ref event_bus) = self.event_bus {
            let mut repro = format!("cd {} && ", work_dir.display());
            for (k, v) in &env_vars {
                repro.push_str(&format!("{}={} ", k, shell_escape(v)));
            }
            repro.push_str(&format!("{} -c {}", shell, shell_escape(&command)));
            event_bus.emit(Event::ExecutorMessage {
                executor: "local".into(),
                message: format!("[{}] {}", job.id, repro),
            });
        }

        // The job child inherits a duplicate of every output-path lock
        // descriptor, so the locks taken in `prepare_workspace` stay held
        // while the child runs even if this session is killed: a
        // replacement session then fails closed instead of committing a set
        // the orphaned child later overwrites (issue #2, round-3 finding 1).
        let lock_fds: Vec<i32> = workspace
            .state::<AtomicOutputState>()
            .and_then(|s| s.output_locks.as_ref())
            .map(|locks| locks.raw_fds())
            .unwrap_or_default();

        // Spawn the process and track its PID for cancellation.
        let job_id_str = job.id.to_string();
        let running = Arc::clone(&self.running);
        let result: ProcessResult = if let Some(ref event_bus) = self.event_bus {
            // Streaming mode: emit JobOutput events for each output line.
            let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<process::OutputLine>();
            let bus = event_bus.clone();
            let jid = job.id.clone();

            // Spawn a task that forwards output lines to the event bus.
            let forward_handle = tokio::spawn(async move {
                while let Some(output_line) = rx.recv().await {
                    let stream = if output_line.is_stderr {
                        OutputStream::Stderr
                    } else {
                        OutputStream::Stdout
                    };
                    bus.emit(Event::JobOutput {
                        job_id: jid.clone(),
                        line: output_line.line,
                        stream,
                    });
                }
            });

            let job_id_clone = job_id_str.clone();
            let r = process::spawn_shell_streaming(
                &command,
                &work_dir,
                &log_path,
                job.timeout,
                &env_vars,
                shell,
                &lock_fds,
                |pid| {
                    running.lock().insert(job_id_clone, pid);
                },
                tx,
            )
            .await?;

            // Wait for all output to be forwarded.
            let _ = forward_handle.await;
            r
        } else {
            // Non-streaming mode: buffer output and write to log.
            let job_id_clone = job_id_str.clone();
            process::spawn_shell_with_callback(
                &command,
                &work_dir,
                &log_path,
                job.timeout,
                &env_vars,
                shell,
                &lock_fds,
                |pid| {
                    running.lock().insert(job_id_clone, pid);
                },
            )
            .await?
        };

        // Clean up the wrapper script and in-memory temp files (best-effort).
        if let Some(ref wrapper) = _wrapper_path {
            let _ = tokio::fs::remove_file(wrapper).await;
        }
        for temp in &mem_temp_files {
            let _ = tokio::fs::remove_file(temp).await;
        }

        // Remove from the running map (if it was tracked).
        {
            self.running.lock().remove(job.id.as_str());
        }

        if result.killed_by_timeout {
            return Err(ExecLocalError::Timeout {
                timeout_secs: job.timeout.map(|d| d.as_secs()).unwrap_or(0),
            });
        }

        // On failure, capture the last 20 lines of the log as stderr_tail.
        let stderr_tail = if result.exit_code != 0 {
            let mut tail = read_log_tail(&log_path, 20).await.unwrap_or_default();
            if let Some(state) = workspace.state::<AtomicOutputState>() {
                let kept = state.kept_message();
                if !kept.is_empty() {
                    use tokio::io::AsyncWriteExt;
                    if let Ok(mut log) = tokio::fs::OpenOptions::new()
                        .append(true)
                        .open(&log_path)
                        .await
                    {
                        let _ = log.write_all(format!("\n{kept}\n").as_bytes()).await;
                    }
                    tail.push_str(&kept);
                }
            }
            (!tail.is_empty()).then_some(tail)
        } else {
            None
        };

        Ok(JobResult {
            job_id: job.id.clone(),
            exit_code: result.exit_code,
            duration: result.duration,
            peak_memory_bytes: result.peak_memory_bytes,
            cpu_time: result.cpu_time,
            log_path: Some(log_path),
            stderr_tail,
        })
    }

    /// Finalize the workspace after execution.
    ///
    /// Implements the atomic write protocol:
    /// - **On failure** (exit != 0): delete outputs created or changed by the
    ///   attempt unless the script owns them (`clean_outputs = "never"`).
    ///   Always clear staging.
    /// - **On success** (exit == 0): verify all outputs exist. Script-owned
    ///   outputs stay in place; for the other policies, then
    ///   atomically commit them via a two-phase rename:
    ///   1. Stage: rename each `output` → `output.oxytmp`
    ///   2. Commit: rename each `output.oxytmp` → `output`
    ///
    ///   This ensures multi-output rules are all-or-nothing: either every
    ///   output is visible at its final path or none are.
    ///
    /// Concurrent execution of the same job by two sessions is prevented
    /// upstream, in `prepare_workspace`, by exclusive per-output-path locks
    /// (the `lock` module); only the lock holder reaches this point, so a rename
    /// that fails here is a genuine error and is reported as such — this
    /// session never adopts another session's outputs.
    async fn finalize_workspace(
        &self,
        workspace: Workspace,
        result: &JobResult,
    ) -> Result<(), Self::Error> {
        let state: AtomicOutputState = match workspace.into_state() {
            Some(s) => s,
            None => return Ok(()), // No file outputs to finalize.
        };

        if state.output_files.is_empty() {
            return Ok(());
        }

        if result.exit_code != 0 {
            state.cleanup_failure().await;
            return Ok(());
        }

        // Success: verify all outputs exist.
        for path in &state.output_files {
            if !path.exists() {
                let kept = state.kept_message();
                if state.clean_outputs != CleanOutputs::Never {
                    state.cleanup_failure().await;
                }
                return Err(ExecLocalError::OutputMissing {
                    path: path.display().to_string(),
                    kept,
                });
            }
        }

        // Script-owned files need no engine staging. Leaving them in place
        // also prevents a failed staging/commit rename from losing a download.
        if state.clean_outputs == CleanOutputs::Never {
            return Ok(());
        }

        // Phase 1 — Stage: move all outputs to .oxytmp.
        // After this phase, no output is visible at its final path.
        let mut staged: Vec<&PathBuf> = Vec::with_capacity(state.output_files.len());
        for path in &state.output_files {
            let tmp = temp_path(path);
            if let Err(e) = tokio::fs::rename(path, &tmp).await {
                // Rollback: move already-staged files back.
                for staged_path in &staged {
                    let _ = tokio::fs::rename(&temp_path(staged_path), staged_path.as_path()).await;
                }
                return Err(ExecLocalError::AtomicWriteFailed {
                    path: path.display().to_string(),
                    reason: format!("stage rename failed: {e}"),
                });
            }
            staged.push(path);
        }

        // Phase 2 — Commit: move all .oxytmp to final paths.
        // Each individual rename(2) is atomic on POSIX (same filesystem).
        for path in &state.output_files {
            let tmp = temp_path(path);
            if let Err(e) = tokio::fs::rename(&tmp, path).await {
                // Best-effort cleanup of remaining .oxytmp files.
                for p in &state.output_files {
                    let _ = tokio::fs::remove_file(&temp_path(p)).await;
                    let _ = tokio::fs::remove_file(p).await;
                }
                return Err(ExecLocalError::AtomicWriteFailed {
                    path: path.display().to_string(),
                    reason: format!("commit rename failed: {e}"),
                });
            }
        }

        Ok(())
    }

    /// Cancel a running job by sending SIGTERM to its entire process group.
    ///
    /// Uses `libc::killpg` directly instead of forking a `kill` process,
    /// avoiding the overhead and lock-contention issues of spawning a child
    /// while holding the running-jobs mutex.
    #[tracing::instrument(
        name = "executor.local.cancel",
        skip_all,
        fields(job_id = %job_id),
    )]
    async fn cancel(&self, job_id: &JobId) -> Result<(), Self::Error> {
        self.signal_job(job_id, Signal::Term).await;
        Ok(())
    }

    /// Hard-kill a running job: SIGKILL to its whole process group.
    ///
    /// The scheduler escalates here once the shutdown grace period elapses
    /// (see `ox-core`'s `OX_SHUTDOWN_GRACE_SECS`), so a child that traps or
    /// ignores SIGTERM cannot keep `ox run` open without bound.
    #[tracing::instrument(
        name = "executor.local.kill",
        skip_all,
        fields(job_id = %job_id),
    )]
    async fn kill(&self, job_id: &JobId) -> Result<(), Self::Error> {
        self.signal_job(job_id, Signal::Kill).await;
        Ok(())
    }

    /// Poll the status of a job.
    ///
    /// For the local executor, jobs are executed synchronously within
    /// `execute`, so polling always returns [`JobStatus::Completed`].
    /// A real polling implementation would be needed for async submission
    /// backends (SLURM, K8s).
    async fn poll_status(&self, _job_id: &JobId) -> Result<JobStatus, Self::Error> {
        // Local jobs block in execute(), so by the time anyone polls they
        // are already done.
        Ok(JobStatus::Completed)
    }

    async fn submit_dag(
        &self,
        _graph: &ox_core::job_graph::JobGraph,
        _ctx: &ExecContext,
    ) -> Result<DagSubmission, Self::Error> {
        Err(ExecLocalError::UnsupportedExecution(
            "DAG-level submission is not supported by the local executor; \
             use the scheduler loop instead"
                .into(),
        ))
    }
}

#[cfg(test)]
mod tests {
    // The cwd-serialization tests below hold `CWD_LOCK` across an `.await`
    // (the unit under test runs while cwd is overridden). That is the intended
    // mutual exclusion, not the executor-blocking hazard the lint guards
    // against — these are synchronous-style tests on a test runtime.
    #![allow(clippy::await_holding_lock)]

    use super::*;

    /// `std::env::set_current_dir` mutates *process-global* state, so the tests
    /// that change the working directory must not run concurrently with each
    /// other (cargo runs tests on parallel threads within one process). They
    /// serialize on this lock. `unwrap_or_else(into_inner)` tolerates a poisoned
    /// lock so one panicking cwd test does not cascade-fail the rest.
    static CWD_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

    /// H23: warm call-mode dispatches execute inside the worker pool's
    /// forked child and never enter the PID-keyed `running` map — so
    /// `cancel()` was a silent no-op and Ctrl-C left Python jobs running.
    /// A cancel for a warm-tracked job must kill the worker's process
    /// group via the pool and mark the job so `execute()` does not fall
    /// back to cold spawn.
    #[cfg(unix)]
    #[tokio::test]
    async fn cancel_routes_warm_dispatch_to_pool() {
        use std::os::unix::fs::PermissionsExt;

        let dir = tempfile::tempdir().unwrap();
        let work_dir = dir.path().to_path_buf();

        // Fake warm worker: announces ready, then stalls on stdin.
        let script_path = work_dir.join("fake_worker.sh");
        std::fs::write(
            &script_path,
            "#!/bin/sh\nprintf '{\"status\":\"ready\"}\\n'\nwhile read -r line; do :; done\n",
        )
        .unwrap();
        let mut perms = std::fs::metadata(&script_path).unwrap().permissions();
        perms.set_mode(0o755);
        std::fs::set_permissions(&script_path, perms).unwrap();

        let dummy_warmup = work_dir.join("unused_warmup.sh");
        let argv = vec![
            "/bin/sh".to_string(),
            script_path.to_string_lossy().into_owned(),
            dummy_warmup.to_string_lossy().into_owned(),
        ];

        let pool = Arc::new(crate::worker_pool::WorkerPool::new(work_dir));
        pool.ensure_warm("env-w", &argv, "# unused\n")
            .await
            .unwrap();

        let executor = LocalExecutor::new().with_worker_pool(Arc::clone(&pool));

        // Simulate execute() having registered a warm dispatch in flight.
        let job_id = JobId::from("job-warm-1");
        executor
            .warm_running
            .lock()
            .insert(job_id.to_string(), "env-w".to_string());

        executor.cancel(&job_id).await.unwrap();

        // The job must be marked cancelled so execute() returns Cancelled
        // instead of re-running the job via cold spawn.
        assert!(
            executor.warm_cancelled.lock().contains(job_id.as_str()),
            "cancel() must mark the warm job as cancelled"
        );

        // The worker (and its process group) must be gone from the pool —
        // behaviourally: a dispatch on the same env key finds no worker.
        let result = pool
            .dispatch(
                "env-w",
                &serde_json::json!({"cmd": "exec"}),
                std::time::Duration::from_millis(200),
            )
            .await;
        assert!(
            matches!(
                result,
                Err(crate::worker_pool::WorkerError::PythonError { .. })
            ),
            "warm worker must be evicted after cancel, got: {result:?}"
        );
    }

    #[test]
    fn a_conda_value_that_is_a_file_is_told_from_a_name() {
        assert!(ox_core::environment::is_conda_file("env.yaml"));
        assert!(ox_core::environment::is_conda_file("env.yml"));
        assert!(ox_core::environment::is_conda_file(
            "path/to/environment.yaml"
        ));
        assert!(ox_core::environment::is_conda_file(
            "path/to/environment.yml"
        ));
        assert!(!ox_core::environment::is_conda_file("myenv"));
        assert!(!ox_core::environment::is_conda_file("bioinfo"));
        assert!(!ox_core::environment::is_conda_file("yaml_env"));
    }

    /// Every command the local executor builds, as a whole string. The
    /// wrapper moved to `ox_core::environment` must keep producing these
    /// (#73): only the conda ones changed, `--no-banner` (an option conda
    /// does not have) for `--no-capture-output`.
    #[test]
    fn wrapped_commands_are_what_the_shell_receives() {
        let shell = ox_core::model::DEFAULT_SHELL;
        for (environment, expected) in [
            (None, "python train.py"),
            (Some(EnvSpec::System), "python train.py"),
            (
                Some(EnvSpec::Conda { env: "ml".into() }),
                "conda run --no-capture-output -n 'ml' -- '/bin/bash' -c 'python train.py'",
            ),
            (
                Some(EnvSpec::Conda {
                    env: "configs/ml-env.yaml".into(),
                }),
                "conda run --no-capture-output -n 'ml-env' -- '/bin/bash' -c 'python train.py'",
            ),
            (
                Some(EnvSpec::Docker {
                    image: "python:3.12".into(),
                }),
                "docker run --rm 'python:3.12' '/bin/bash' -c 'python train.py'",
            ),
            (
                Some(EnvSpec::Uv {
                    project: Some("pyproject.toml".into()),
                    requirements: None,
                }),
                "uv run -- '/bin/bash' -c 'python train.py'",
            ),
            (
                Some(EnvSpec::Uv {
                    project: None,
                    requirements: Some("requirements.txt".into()),
                }),
                "uv run --with-requirements 'requirements.txt' -- '/bin/bash' -c 'python train.py'",
            ),
            (
                Some(EnvSpec::Nix {
                    expr: ".#default".into(),
                }),
                "nix develop '.#default' -c '/bin/bash' -c 'python train.py'",
            ),
            (
                Some(EnvSpec::Apptainer {
                    image: "image.sif".into(),
                }),
                "apptainer exec 'image.sif' '/bin/bash' -c 'python train.py'",
            ),
        ] {
            let (cmd, vars) = resolve_environment("python train.py", &environment, shell).unwrap();
            assert_eq!(cmd, expected, "{environment:?}");
            assert!(vars.is_empty(), "{environment:?}");
        }
    }

    #[test]
    fn resolve_env_none_passthrough() {
        let (cmd, vars) =
            resolve_environment("echo hi", &None, ox_core::model::DEFAULT_SHELL).unwrap();
        assert_eq!(cmd, "echo hi");
        assert!(vars.is_empty());
    }

    #[test]
    fn resolve_env_system_passthrough() {
        let (cmd, vars) = resolve_environment(
            "echo hi",
            &Some(EnvSpec::System),
            ox_core::model::DEFAULT_SHELL,
        )
        .unwrap();
        assert_eq!(cmd, "echo hi");
        assert!(vars.is_empty());
    }

    #[test]
    fn resolve_env_conda_named() {
        let (cmd, _) = resolve_environment(
            "bwa mem ref.fa",
            &Some(EnvSpec::Conda {
                env: "bioinfo".into(),
            }),
            ox_core::model::DEFAULT_SHELL,
        )
        .unwrap();
        assert!(cmd.contains("conda run"));
        assert!(cmd.contains("-n 'bioinfo'"));
        assert!(!cmd.contains("env create"));
    }

    #[test]
    fn resolve_env_conda_yaml_file() {
        let (cmd, _) = resolve_environment(
            "python train.py",
            &Some(EnvSpec::Conda {
                env: "env.yaml".into(),
            }),
            ox_core::model::DEFAULT_SHELL,
        )
        .unwrap();
        // The environment the file describes is made ready once, before the
        // first job, by the step of `ox run` that prepares environments.
        assert_eq!(
            cmd,
            "conda run --no-capture-output -n 'env' -- '/bin/bash' -c 'python train.py'"
        );
    }

    #[test]
    fn resolve_env_conda_yml_file() {
        let (cmd, _) = resolve_environment(
            "python train.py",
            &Some(EnvSpec::Conda {
                env: "environment.yml".into(),
            }),
            ox_core::model::DEFAULT_SHELL,
        )
        .unwrap();
        assert!(
            cmd.starts_with("conda run --no-capture-output -n 'environment' --"),
            "{cmd}"
        );
    }

    #[test]
    fn resolve_env_conda_yaml_with_path() {
        let (cmd, _) = resolve_environment(
            "echo hi",
            &Some(EnvSpec::Conda {
                env: "configs/ml-env.yaml".into(),
            }),
            ox_core::model::DEFAULT_SHELL,
        )
        .unwrap();
        assert!(
            cmd.starts_with("conda run --no-capture-output -n 'ml-env' --"),
            "{cmd}"
        );
    }

    #[test]
    fn resolve_env_docker() {
        let (cmd, _) = resolve_environment(
            "echo hi",
            &Some(EnvSpec::Docker {
                image: "python:3.12".into(),
            }),
            ox_core::model::DEFAULT_SHELL,
        )
        .unwrap();
        assert!(cmd.contains("docker run --rm"));
        assert!(cmd.contains("'python:3.12'"));
    }

    #[test]
    fn resolve_env_docker_forwards_declared_environment() {
        let environment = Some(EnvSpec::Docker {
            image: "python:3.12".into(),
        });
        let declared =
            std::collections::BTreeMap::from([("DECLARED_VALUE".into(), "inside".into())]);
        let (cmd, _) = resolve_job_environment(
            "printf '%s' \"$DECLARED_VALUE\"",
            &environment,
            &declared,
            ox_core::model::DEFAULT_SHELL,
        )
        .unwrap();
        assert!(
            cmd.contains("docker run --rm --env 'DECLARED_VALUE'"),
            "{cmd}"
        );
    }

    #[test]
    fn resolve_env_uv_with_requirements() {
        // Regression (#9): `uv run` has no `-r` flag; the requirements file
        // must be passed with `--with-requirements`. Assert the EXACT command
        // — a `contains("uv run")` check let the broken flag ship.
        let (cmd, _) = resolve_environment(
            "echo hi",
            &Some(EnvSpec::Uv {
                project: None,
                requirements: Some("req.txt".into()),
            }),
            ox_core::model::DEFAULT_SHELL,
        )
        .unwrap();
        assert_eq!(
            cmd,
            "uv run --with-requirements 'req.txt' -- '/bin/bash' -c 'echo hi'"
        );
    }

    #[test]
    fn resolve_env_uv_without_requirements() {
        let (cmd, _) = resolve_environment(
            "echo hi",
            &Some(EnvSpec::Uv {
                project: None,
                requirements: None,
            }),
            ox_core::model::DEFAULT_SHELL,
        )
        .unwrap();
        assert_eq!(cmd, "uv run -- '/bin/bash' -c 'echo hi'");
    }

    /// A warm worker runs inside the environment, project directory included,
    /// so two environments must never share one key (#73).
    #[test]
    fn two_environments_never_share_a_warm_worker() {
        let key = |env: Option<EnvSpec>| warm_env_key(env.as_ref());
        let uv = |project: Option<&str>, requirements: Option<&str>| {
            Some(EnvSpec::Uv {
                project: project.map(str::to_string),
                requirements: requirements.map(str::to_string),
            })
        };
        let keys = [
            key(None),
            key(Some(EnvSpec::System)),
            key(uv(Some("pyproject.toml"), None)),
            key(uv(Some("env/pyproject.toml"), None)),
            key(uv(Some("env_pyproject.toml"), None)),
            key(uv(None, Some("req.txt"))),
            key(uv(Some("env/pyproject.toml"), Some("req.txt"))),
            key(Some(EnvSpec::Conda { env: "a".into() })),
            key(Some(EnvSpec::Conda { env: "b".into() })),
        ];
        // No environment and the system environment are the same thing.
        assert_eq!(keys[0], "system");
        assert_eq!(keys[1], "system");
        let distinct: std::collections::BTreeSet<&String> = keys[1..].iter().collect();
        assert_eq!(distinct.len(), keys.len() - 1, "{keys:?}");
    }

    /// uv looks for a project from the working directory upwards, so a warm
    /// worker is given the directory of a project file that is elsewhere,
    /// like the command itself (#73).
    #[test]
    fn warm_worker_argv_names_a_project_in_a_sub_directory() {
        let mut job = run_job("pass", vec![], vec![]);
        job.environment = Some(EnvSpec::Uv {
            project: Some("env/pyproject.toml".into()),
            requirements: None,
        });
        assert_eq!(
            warm_worker_argv(&job, std::path::Path::new("/tmp/w.py")),
            vec![
                "uv",
                "run",
                "--project",
                "env",
                "--",
                "python3",
                "/tmp/w.py"
            ]
        );
        // A project file in the working directory is not named, as before.
        job.environment = Some(EnvSpec::Uv {
            project: Some("pyproject.toml".into()),
            requirements: None,
        });
        assert_eq!(
            warm_worker_argv(&job, std::path::Path::new("/tmp/w.py")),
            vec!["uv", "run", "--", "python3", "/tmp/w.py"]
        );
        // And a requirements file beside a project elsewhere gets both.
        job.environment = Some(EnvSpec::Uv {
            project: Some("env/pyproject.toml".into()),
            requirements: Some("env/req.txt".into()),
        });
        assert_eq!(
            warm_worker_argv(&job, std::path::Path::new("/tmp/w.py")),
            vec![
                "uv",
                "run",
                "--project",
                "env",
                "--with-requirements",
                "env/req.txt",
                "--",
                "python3",
                "/tmp/w.py"
            ]
        );
    }

    #[test]
    fn warm_worker_argv_uv_uses_with_requirements() {
        // Regression (#9): the warm-worker argv had the same bad `-r` flag.
        let mut job = run_job("pass", vec![], vec![]);
        job.environment = Some(EnvSpec::Uv {
            project: None,
            requirements: Some("req.txt".into()),
        });
        let argv = warm_worker_argv(&job, std::path::Path::new("/tmp/w.py"));
        assert_eq!(
            argv,
            vec![
                "uv",
                "run",
                "--with-requirements",
                "req.txt",
                "--",
                "python3",
                "/tmp/w.py"
            ]
        );
    }

    #[test]
    fn resolve_env_nix() {
        let (cmd, _) = resolve_environment(
            "echo hi",
            &Some(EnvSpec::Nix {
                expr: "shell.nix".into(),
            }),
            ox_core::model::DEFAULT_SHELL,
        )
        .unwrap();
        assert!(cmd.contains("nix develop"));
        assert!(cmd.contains("'shell.nix'"));
    }

    #[test]
    fn resolve_env_apptainer() {
        let (cmd, _) = resolve_environment(
            "echo hi",
            &Some(EnvSpec::Apptainer {
                image: "container.sif".into(),
            }),
            ox_core::model::DEFAULT_SHELL,
        )
        .unwrap();
        assert!(cmd.contains("apptainer exec"));
        assert!(cmd.contains("'container.sif'"));
    }

    #[test]
    fn resolve_env_shell_is_escaped() {
        // Regression: shell parameter must be wrapped in shell_escape() to
        // prevent injection (ox-v9jb).
        let evil_shell = "sh; rm -rf /";
        let envs: Vec<Option<EnvSpec>> = vec![
            Some(EnvSpec::Conda {
                env: "bioinfo".into(),
            }),
            Some(EnvSpec::Conda {
                env: "env.yaml".into(),
            }),
            Some(EnvSpec::Docker {
                image: "python:3.12".into(),
            }),
            Some(EnvSpec::Uv {
                project: None,
                requirements: None,
            }),
            Some(EnvSpec::Nix {
                expr: "shell.nix".into(),
            }),
            Some(EnvSpec::Apptainer {
                image: "container.sif".into(),
            }),
        ];
        for env in &envs {
            let (cmd, _) = resolve_environment("echo hi", env, evil_shell).unwrap();
            assert!(
                cmd.contains(&shell_escape(evil_shell)),
                "shell not escaped in env {:?}: {cmd}",
                env,
            );
            assert!(
                !cmd.contains(&format!(" {} ", evil_shell)),
                "raw shell found unescaped in env {:?}: {cmd}",
                env,
            );
        }
    }

    #[test]
    fn is_python_lang_variants() {
        assert!(is_python_lang("python"));
        assert!(is_python_lang("python3"));
        assert!(is_python_lang("python3.12"));
        assert!(is_python_lang(" python "));
        assert!(!is_python_lang("bash"));
        assert!(!is_python_lang("Rscript"));
    }

    #[test]
    fn py_str_escapes_quotes_and_backslashes() {
        assert_eq!(py_str("a"), "\"a\"");
        assert_eq!(py_str("a\"b"), "\"a\\\"b\"");
        assert_eq!(py_str("a\\b"), "\"a\\\\b\"");
    }

    fn run_job(
        code: &str,
        inputs: Vec<ResolvedInput>,
        outputs: Vec<ResolvedOutput>,
    ) -> ConcreteJob {
        use ox_core::model::*;
        ConcreteJob {
            id: JobId::from("run-test"),
            rule: RuleName::from("analyze"),
            wildcards: std::collections::BTreeMap::from([("sample".into(), "s1".into())]),
            tags: std::collections::BTreeMap::new(),
            inputs,
            outputs,
            execution: ExecutionBlock::Run {
                code: code.into(),
                lang: "python".into(),
            },
            resources: std::collections::BTreeMap::from([("cpu".into(), ResourceValue::Int(4))]),
            env: Default::default(),
            environment: None,
            error_strategy: ErrorStrategy::default(),
            timeout: None,
            executor: None,
            priority: None,
            benchmark: None,
            params: std::collections::BTreeMap::from([("seed".into(), "42".into())]),
            param_files: Vec::new(),
            log: LogConfig::default(),
            shell_executable: None,
            clean_outputs: Default::default(),
            platform_scope: Default::default(),
            reproducibility: ReproducibilityClass::default(),
        }
    }

    #[test]
    fn python_run_preamble_defines_snakemake_objects() {
        use ox_core::model::*;
        let job = run_job(
            "pass",
            vec![ResolvedInput {
                reference: OutputRef::File(PathBuf::from("data/s1.csv")),
                name: Some("table".into()),
                format: None,
            }],
            vec![ResolvedOutput {
                reference: OutputRef::File(PathBuf::from("results/s1.json")),
                name: None,
                format: None,
                lifecycle: OutputLifecycle::default(),
                materialize: MaterializePolicy::default(),
            }],
        );
        let preamble = python_run_preamble(&job);
        assert!(
            preamble.contains(r#"input = _OxyIO(["data/s1.csv"]"#),
            "{preamble}"
        );
        assert!(preamble.contains(r#""table": "data/s1.csv""#), "{preamble}");
        assert!(
            preamble.contains(r#"output = _OxyIO(["results/s1.json"]"#),
            "{preamble}"
        );
        assert!(preamble.contains(r#""seed": "42""#), "{preamble}");
        assert!(preamble.contains(r#""sample": "s1""#), "{preamble}");
        assert!(preamble.contains("threads = 4"), "{preamble}");
    }

    /// End-to-end: the preamble + `input[0]` body must actually run under
    /// python3 without the `'builtin_function_or_method'` TypeError.
    #[tokio::test]
    async fn run_block_input_indexing_executes() {
        use ox_core::model::*;
        let dir = tempfile::tempdir().unwrap();
        let in_path = dir.path().join("in.txt");
        let out_path = dir.path().join("out.txt");
        std::fs::write(&in_path, "hello").unwrap();

        let code = "with open(input[0]) as f:\n    data = f.read()\nwith open(output[0], 'w') as f:\n    f.write(data.upper())\n";
        let job = run_job(
            code,
            vec![ResolvedInput {
                reference: OutputRef::File(in_path.clone()),
                name: None,
                format: None,
            }],
            vec![ResolvedOutput {
                reference: OutputRef::File(out_path.clone()),
                name: None,
                format: None,
                lifecycle: OutputLifecycle::default(),
                materialize: MaterializePolicy::default(),
            }],
        );

        let cmd = LocalExecutor::shell_command(&job).unwrap().unwrap();
        // Pin the child's cwd to the tempdir: a concurrent cwd-mutating test
        // (CWD_LOCK group) can delete the process cwd out from under us, which
        // would make the child spawn fail for reasons unrelated to this test.
        let status = tokio::process::Command::new(ox_core::model::DEFAULT_SHELL)
            .arg("-c")
            .arg(&cmd)
            .current_dir(dir.path())
            .status()
            .await
            .unwrap();
        assert!(status.success(), "run block should execute cleanly");
        assert_eq!(std::fs::read_to_string(&out_path).unwrap(), "HELLO");
    }

    async fn check_clean_outputs(policy: ox_core::model::CleanOutputs, fail: bool) {
        use ox_core::model::*;
        let dir = tempfile::tempdir().unwrap();
        let out = dir.path().join("out");
        std::fs::write(&out, "existing").unwrap();
        std::fs::write(temp_path(&out), "stale scratch").unwrap();
        let mut job = run_job(
            "",
            vec![],
            vec![ResolvedOutput {
                reference: OutputRef::File(out.clone()),
                name: None,
                format: None,
                lifecycle: OutputLifecycle::default(),
                materialize: MaterializePolicy::default(),
            }],
        );
        job.clean_outputs = policy;
        let predicate = if policy == CleanOutputs::Always {
            "! -e"
        } else {
            "-e"
        };
        let write = if fail && policy != CleanOutputs::Always {
            ":".to_owned()
        } else {
            format!("echo updated > '{}'", out.display())
        };
        // Check from inside the shell before producing any output.
        job.execution = ExecutionBlock::Shell {
            command: format!(
                "test {predicate} '{}' || exit 42; test ! -e '{}' || exit 43; {write}; exit {}",
                out.display(),
                temp_path(&out).display(),
                if fail { 7 } else { 0 }
            ),
        };
        let ctx = ExecContext {
            global_job_limit: 1,
            run_id: "clean-outputs".into(),
            log_dir: dir.path().join("logs"),
            project_dir: dir.path().to_path_buf(),
            trusted_dirs: vec![dir.path().to_path_buf()],
            input_data: Default::default(),
            memory_map: None,
        };
        let exec = LocalExecutor::new();
        let mut ws = exec.prepare_workspace(&job, &ctx).await.unwrap();
        ws.work_dir = dir.path().to_path_buf();
        let result = exec.execute(&job, &ws, &ctx).await.unwrap();
        assert_eq!(result.exit_code, if fail { 7 } else { 0 });
        exec.finalize_workspace(ws, &result).await.unwrap();
        assert_eq!(out.exists(), !fail || policy != CleanOutputs::Always);
        if out.exists() {
            assert_eq!(
                std::fs::read_to_string(&out).unwrap(),
                if fail { "existing" } else { "updated\n" }
            );
        }
        assert!(!temp_path(&out).exists());
    }

    #[tokio::test]
    async fn clean_outputs_always_success() {
        check_clean_outputs(ox_core::model::CleanOutputs::Always, false).await;
    }
    #[tokio::test]
    async fn clean_outputs_on_failure_success() {
        check_clean_outputs(ox_core::model::CleanOutputs::OnFailure, false).await;
    }
    #[tokio::test]
    async fn clean_outputs_never_success() {
        check_clean_outputs(ox_core::model::CleanOutputs::Never, false).await;
    }
    #[tokio::test]
    async fn clean_outputs_failure() {
        for policy in [
            ox_core::model::CleanOutputs::Always,
            ox_core::model::CleanOutputs::OnFailure,
            ox_core::model::CleanOutputs::Never,
        ] {
            check_clean_outputs(policy, true).await;
        }
    }

    #[tokio::test]
    async fn on_failure_cleans_only_outputs_changed_by_attempt() {
        for case in [
            "unchanged",
            "created",
            "rewritten",
            "retimed",
            "replaced",
            "missing",
            "incomplete",
        ] {
            let dir = tempfile::tempdir().unwrap();
            let out = dir.path().join("out");
            if case != "created" {
                std::fs::write(&out, "existing").unwrap();
            }
            let before = std::fs::metadata(&out).ok().map(|m| m.modified().unwrap());
            let command = match case {
                "unchanged" => "test ! -e out || exit 1",
                "created" | "rewritten" => "echo changed-and-longer > out; exit 1",
                "retimed" => {
                    r#"python3 -c 'import os; t=os.stat("out").st_mtime_ns; os.utime("out", ns=(t+1,t+1))'; exit 1"#
                }
                "replaced" => "cp -pf out replacement; mv -f replacement out; exit 1",
                "missing" => "true",
                "incomplete" => "echo changed-and-longer > out",
                _ => unreachable!(),
            };
            let mut outputs = vec![ResolvedOutput {
                reference: OutputRef::File(out.clone()),
                name: None,
                format: None,
                lifecycle: Default::default(),
                materialize: Default::default(),
            }];
            if matches!(case, "missing" | "incomplete") {
                outputs.push(ResolvedOutput {
                    reference: OutputRef::File(dir.path().join("missing")),
                    ..outputs[0].clone()
                });
            }
            let mut job = run_job("", vec![], outputs);
            job.clean_outputs = CleanOutputs::OnFailure;
            job.execution = ExecutionBlock::Shell {
                command: command.into(),
            };
            let ctx = ExecContext {
                global_job_limit: 1,
                run_id: "targeted-cleanup".into(),
                log_dir: dir.path().join("logs"),
                project_dir: dir.path().into(),
                trusted_dirs: vec![dir.path().into()],
                input_data: Default::default(),
                memory_map: None,
            };
            let exec = LocalExecutor::new();
            let mut ws = exec.prepare_workspace(&job, &ctx).await.unwrap();
            ws.work_dir = dir.path().into();
            let result = exec.execute(&job, &ws, &ctx).await.unwrap();
            let incomplete = matches!(case, "missing" | "incomplete");
            assert_eq!(result.exit_code, if incomplete { 0 } else { 1 });
            let finalized = exec.finalize_workspace(ws, &result).await;
            let message = if incomplete {
                finalized.unwrap_err().to_string()
            } else {
                finalized.unwrap();
                result.stderr_tail.unwrap_or_default()
            };
            let kept = matches!(case, "unchanged" | "missing");
            assert_eq!(out.exists(), kept, "{case}");
            if kept {
                assert_eq!(std::fs::read_to_string(&out).unwrap(), "existing");
                assert_eq!(
                    std::fs::metadata(&out).unwrap().modified().unwrap(),
                    before.unwrap()
                );
                assert!(
                    message.contains("kept, unchanged by this attempt:"),
                    "{case}: {message}"
                );
                assert!(message.contains(out.to_str().unwrap()), "{message}");
            }
        }
    }

    #[test]
    fn temp_path_appends_suffix() {
        let p = std::path::Path::new("/tmp/output.csv");
        let t = temp_path(p);
        assert_eq!(t, PathBuf::from("/tmp/output.csv.oxytmp"));
    }

    // -- Atomic write tests --------------------------------------------------

    use ox_core::model::{MaterializePolicy, OutputLifecycle, ResolvedInput, ResolvedOutput};
    use ox_core::traits::executor::{JobResult, Workspace};
    use std::time::Duration;

    fn make_result(exit_code: i32) -> JobResult {
        JobResult {
            job_id: ox_core::model::JobId::from("test-job"),
            exit_code,
            duration: Duration::from_millis(100),
            peak_memory_bytes: None,
            cpu_time: None,
            log_path: None,
            stderr_tail: None,
        }
    }

    fn make_atomic_workspace(work_dir: PathBuf, output_files: Vec<PathBuf>) -> Workspace {
        Workspace::with_state(
            work_dir,
            AtomicOutputState {
                output_files,
                clean_outputs: CleanOutputs::default(),
                output_locks: None,
                output_identities: vec![],
            },
        )
    }

    #[tokio::test]
    async fn clean_outputs_never_preserves_outputs_when_an_output_is_missing() {
        let dir = tempfile::tempdir().unwrap();
        let out = dir.path().join("complete");
        std::fs::write(&out, "downloaded").unwrap();
        let ws = Workspace::with_state(
            dir.path().to_path_buf(),
            AtomicOutputState {
                output_files: vec![out.clone(), dir.path().join("missing")],
                clean_outputs: ox_core::model::CleanOutputs::Never,
                output_locks: None,
                output_identities: vec![],
            },
        );
        let error = LocalExecutor::new()
            .finalize_workspace(ws, &make_result(0))
            .await
            .unwrap_err();
        assert!(matches!(error, ExecLocalError::OutputMissing { .. }));
        assert_eq!(std::fs::read_to_string(&out).unwrap(), "downloaded");
    }

    #[tokio::test]
    async fn finalize_success_single_output() {
        let dir = tempfile::tempdir().unwrap();
        let out = dir.path().join("result.csv");
        std::fs::write(&out, "header\nrow1").unwrap();

        let ws = make_atomic_workspace(dir.path().to_path_buf(), vec![out.clone()]);
        let exec = LocalExecutor::new();
        exec.finalize_workspace(ws, &make_result(0)).await.unwrap();

        // Output should still exist at its final path.
        assert!(out.exists());
        assert_eq!(std::fs::read_to_string(&out).unwrap(), "header\nrow1");
        // No .oxytmp left behind.
        assert!(!temp_path(&out).exists());
    }

    #[tokio::test]
    async fn finalize_success_multi_output_atomicity() {
        let dir = tempfile::tempdir().unwrap();
        let out1 = dir.path().join("a.csv");
        let out2 = dir.path().join("b.csv");
        std::fs::write(&out1, "a-data").unwrap();
        std::fs::write(&out2, "b-data").unwrap();

        let ws = make_atomic_workspace(dir.path().to_path_buf(), vec![out1.clone(), out2.clone()]);
        let exec = LocalExecutor::new();
        exec.finalize_workspace(ws, &make_result(0)).await.unwrap();

        assert!(out1.exists());
        assert!(out2.exists());
        assert!(!temp_path(&out1).exists());
        assert!(!temp_path(&out2).exists());
    }

    #[tokio::test]
    async fn finalize_failure_cleans_partial_outputs() {
        let dir = tempfile::tempdir().unwrap();
        let out = dir.path().join("result.csv");
        std::fs::write(&out, "partial-junk").unwrap();

        let ws = make_atomic_workspace(dir.path().to_path_buf(), vec![out.clone()]);
        let exec = LocalExecutor::new();
        exec.finalize_workspace(ws, &make_result(1)).await.unwrap();

        // Output should be cleaned up on failure.
        assert!(!out.exists());
    }

    #[tokio::test]
    async fn finalize_success_missing_output_is_error() {
        let dir = tempfile::tempdir().unwrap();
        let out = dir.path().join("never_created.csv");

        let ws = make_atomic_workspace(dir.path().to_path_buf(), vec![out.clone()]);
        let exec = LocalExecutor::new();
        let err = exec
            .finalize_workspace(ws, &make_result(0))
            .await
            .unwrap_err();

        assert!(
            matches!(err, ExecLocalError::OutputMissing { .. }),
            "expected OutputMissing, got: {err:?}"
        );
    }

    /// Fail closed, do not adopt (issue #2, round-2 finding 1): a declared
    /// output that is missing at its final path — even when a `.oxytmp`
    /// staged copy exists on disk — is a genuine error, not another
    /// session's commit to inherit. The revert of the earlier "adopt the
    /// peer's outputs" workaround is asserted here; concurrent execution is
    /// now prevented upstream by the per-output-path locks, so finalisation never
    /// races a peer.
    #[tokio::test]
    async fn finalize_does_not_adopt_a_staged_but_uncommitted_output() {
        let dir = tempfile::tempdir().unwrap();
        let out = dir.path().join("result.csv");
        // A staged copy exists but the final output does not: the old code
        // would wait for and adopt this; the reverted code must report it.
        std::fs::write(temp_path(&out), "staged-not-committed").unwrap();

        let ws = make_atomic_workspace(dir.path().to_path_buf(), vec![out.clone()]);
        let exec = LocalExecutor::new();
        let err = exec
            .finalize_workspace(ws, &make_result(0))
            .await
            .unwrap_err();
        assert!(
            matches!(err, ExecLocalError::OutputMissing { .. }),
            "expected OutputMissing, got: {err:?}"
        );
    }

    #[tokio::test]
    async fn finalize_no_outputs_is_noop() {
        let dir = tempfile::tempdir().unwrap();
        let ws = make_atomic_workspace(dir.path().to_path_buf(), vec![]);
        let exec = LocalExecutor::new();
        exec.finalize_workspace(ws, &make_result(0)).await.unwrap();
    }

    #[tokio::test]
    async fn finalize_no_state_is_noop() {
        let dir = tempfile::tempdir().unwrap();
        let ws = Workspace::new(dir.path().to_path_buf());
        let exec = LocalExecutor::new();
        // Workspace without AtomicOutputState — should be a no-op.
        exec.finalize_workspace(ws, &make_result(0)).await.unwrap();
    }

    #[tokio::test]
    async fn prepare_removes_stale_oxytmp() {
        let dir = tempfile::tempdir().unwrap();
        let out_rel = std::path::Path::new("output.csv");
        let out_abs = dir.path().join(out_rel);
        let tmp = temp_path(&out_abs);

        // Simulate a stale .oxytmp from a previous crash.
        std::fs::write(&tmp, "stale").unwrap();

        let job = ox_core::model::ConcreteJob {
            id: ox_core::model::JobId::from("j1"),
            rule: ox_core::model::RuleName::from("r1"),
            wildcards: std::collections::BTreeMap::new(),
            tags: std::collections::BTreeMap::new(),
            inputs: vec![],
            outputs: vec![ResolvedOutput {
                reference: OutputRef::File(out_rel.to_path_buf()),
                name: None,
                format: None,
                lifecycle: OutputLifecycle::default(),
                materialize: MaterializePolicy::default(),
            }],
            execution: ExecutionBlock::Shell {
                command: "true".into(),
            },
            resources: std::collections::BTreeMap::new(),
            env: Default::default(),
            environment: None,
            error_strategy: ox_core::model::ErrorStrategy::default(),
            timeout: None,
            executor: None,
            priority: None,
            benchmark: None,
            params: std::collections::BTreeMap::new(),
            param_files: Vec::new(),
            log: ox_core::model::LogConfig::default(),
            shell_executable: None,
            clean_outputs: Default::default(),
            platform_scope: Default::default(),
            reproducibility: ox_core::model::ReproducibilityClass::default(),
        };

        let ctx = ox_core::traits::executor::ExecContext {
            global_job_limit: 1,
            run_id: "test".into(),
            log_dir: dir.path().join("logs"),
            project_dir: dir.path().to_path_buf(),
            trusted_dirs: vec![],
            input_data: std::collections::HashMap::new(),
            memory_map: None,
        };

        // Override cwd to the temp dir so prepare_workspace resolves correctly.
        let _cwd_guard = CWD_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let prev = std::env::current_dir().unwrap();
        std::env::set_current_dir(dir.path()).unwrap();
        let exec = LocalExecutor::new();
        let result = exec.prepare_workspace(&job, &ctx).await;
        std::env::set_current_dir(&prev).unwrap();

        let _ws = result.unwrap();
        assert!(!tmp.exists(), "stale .oxytmp should be removed");
        assert!(!out_abs.exists(), "stale output should be removed");
    }

    #[test]
    fn shell_escape_handles_spaces() {
        assert_eq!(shell_escape("my file.txt"), "'my file.txt'");
    }

    #[test]
    fn shell_escape_handles_single_quotes() {
        assert_eq!(shell_escape("it's a file"), "'it'\\''s a file'");
    }

    #[test]
    fn shell_escape_handles_unicode() {
        assert_eq!(
            shell_escape("données/résultats.csv"),
            "'données/résultats.csv'"
        );
    }

    #[test]
    fn temp_path_with_spaces() {
        let p = std::path::Path::new("/tmp/my project/output file.csv");
        let t = temp_path(p);
        assert_eq!(t, PathBuf::from("/tmp/my project/output file.csv.oxytmp"));
    }

    #[test]
    fn temp_path_with_unicode() {
        let p = std::path::Path::new("/tmp/données/résultats.csv");
        let t = temp_path(p);
        assert_eq!(t, PathBuf::from("/tmp/données/résultats.csv.oxytmp"));
    }

    #[tokio::test]
    async fn finalize_success_with_spaces_in_path() {
        let dir = tempfile::tempdir().unwrap();
        let spaced = dir.path().join("my project");
        std::fs::create_dir(&spaced).unwrap();
        let out = spaced.join("result file.csv");
        std::fs::write(&out, "data").unwrap();

        let ws = make_atomic_workspace(dir.path().to_path_buf(), vec![out.clone()]);
        let exec = LocalExecutor::new();
        exec.finalize_workspace(ws, &make_result(0)).await.unwrap();

        assert!(out.exists());
        assert_eq!(std::fs::read_to_string(&out).unwrap(), "data");
    }

    #[tokio::test]
    async fn finalize_success_with_unicode_in_path() {
        let dir = tempfile::tempdir().unwrap();
        let subdir = dir.path().join("données");
        std::fs::create_dir(&subdir).unwrap();
        let out = subdir.join("résultats.csv");
        std::fs::write(&out, "données").unwrap();

        let ws = make_atomic_workspace(dir.path().to_path_buf(), vec![out.clone()]);
        let exec = LocalExecutor::new();
        exec.finalize_workspace(ws, &make_result(0)).await.unwrap();

        assert!(out.exists());
        assert_eq!(std::fs::read_to_string(&out).unwrap(), "données");
    }

    #[tokio::test]
    async fn finalize_failure_cleans_up_unicode_paths() {
        let dir = tempfile::tempdir().unwrap();
        let subdir = dir.path().join("日本語");
        std::fs::create_dir(&subdir).unwrap();
        let out = subdir.join("出力.csv");
        std::fs::write(&out, "data").unwrap();

        let ws = make_atomic_workspace(dir.path().to_path_buf(), vec![out.clone()]);
        let exec = LocalExecutor::new();
        exec.finalize_workspace(ws, &make_result(1)).await.unwrap();

        assert!(!out.exists(), "output should be cleaned up on failure");
    }

    #[tokio::test]
    async fn execute_resolves_in_memory_inputs_to_temp_files() {
        use ox_core::model::*;
        use std::collections::BTreeMap;
        use std::sync::Arc;

        let dir = tempfile::tempdir().unwrap();
        let log_dir = dir.path().join("logs");
        let out_path = dir.path().join("output.txt");

        // Create a shell job that copies input to output.
        let job = ConcreteJob {
            id: JobId::from("mem-test"),
            rule: RuleName::from("copy"),
            wildcards: BTreeMap::new(),
            tags: BTreeMap::new(),
            inputs: vec![ResolvedInput {
                reference: OutputRef::File(PathBuf::from("input.dat")),
                name: None,
                format: None,
            }],
            outputs: vec![ResolvedOutput {
                reference: OutputRef::File(out_path.clone()),
                name: None,
                lifecycle: OutputLifecycle::Permanent,
                materialize: MaterializePolicy::Always,
                format: None,
            }],
            execution: ExecutionBlock::Shell {
                command: format!("cat .oxymake_mem_input_dat.dat > {}", out_path.display()),
            },
            resources: BTreeMap::new(),
            env: Default::default(),
            environment: None,
            error_strategy: ErrorStrategy::Terminate,
            timeout: None,
            executor: None,
            priority: None,
            benchmark: None,
            params: BTreeMap::new(),
            param_files: Vec::new(),
            log: LogConfig::default(),
            shell_executable: None,
            clean_outputs: Default::default(),
            platform_scope: Default::default(),
            reproducibility: ReproducibilityClass::default(),
        };

        let exec = LocalExecutor::new();

        // Build context with in-memory data for the input.
        let mut input_data = std::collections::HashMap::new();
        let data: Arc<[u8]> = Arc::from(b"in-memory content" as &[u8]);
        input_data.insert("input.dat".to_string(), data);

        let ctx = ox_core::traits::executor::ExecContext {
            global_job_limit: 1,
            run_id: "test-mem".into(),
            log_dir,
            project_dir: dir.path().to_path_buf(),
            trusted_dirs: vec![dir.path().to_path_buf()],
            input_data,
            memory_map: None,
        };

        let _cwd_guard = CWD_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let prev_dir = std::env::current_dir().unwrap();
        let _ = std::env::set_current_dir(dir.path());

        let ws = exec.prepare_workspace(&job, &ctx).await.unwrap();
        let result = exec.execute(&job, &ws, &ctx).await.unwrap();

        let _ = std::env::set_current_dir(&prev_dir);

        assert_eq!(result.exit_code, 0, "job should succeed");
        // The temp file should have been written, and the shell command
        // should have read it to produce the output.
        let output_content = std::fs::read_to_string(&out_path).unwrap();
        assert_eq!(output_content, "in-memory content");
    }

    #[tokio::test]
    async fn prepare_workspace_materializes_input_data_to_disk() {
        // Verify that prepare_workspace writes input_data to the expected
        // file path so shell jobs can read it. This is the primary Stage 2
        // optimization: data flows memory → disk (at the expected path)
        // instead of waiting for the async disk writer.
        use ox_core::model::*;
        use std::collections::BTreeMap;
        use std::sync::Arc;

        let dir = tempfile::tempdir().unwrap();
        let log_dir = dir.path().join("logs");
        let input_path = dir.path().join("data").join("input.csv");
        let out_path = dir.path().join("output.txt");

        let job = ConcreteJob {
            id: JobId::from("prep-test"),
            rule: RuleName::from("proc"),
            wildcards: BTreeMap::new(),
            tags: BTreeMap::new(),
            inputs: vec![ResolvedInput {
                reference: OutputRef::File(input_path.clone()),
                name: None,
                format: None,
            }],
            outputs: vec![ResolvedOutput {
                reference: OutputRef::File(out_path.clone()),
                name: None,
                lifecycle: OutputLifecycle::Permanent,
                materialize: MaterializePolicy::Always,
                format: None,
            }],
            execution: ExecutionBlock::Shell {
                command: "true".into(),
            },
            resources: BTreeMap::new(),
            env: Default::default(),
            environment: None,
            error_strategy: ErrorStrategy::Terminate,
            timeout: None,
            executor: None,
            priority: None,
            benchmark: None,
            params: BTreeMap::new(),
            param_files: Vec::new(),
            log: LogConfig::default(),
            shell_executable: None,
            clean_outputs: Default::default(),
            platform_scope: Default::default(),
            reproducibility: ReproducibilityClass::default(),
        };

        // Build context with in-memory data.
        let mut input_data = std::collections::HashMap::new();
        let csv_data: Arc<[u8]> = Arc::from(b"col1,col2\na,b\n" as &[u8]);
        input_data.insert(input_path.display().to_string(), csv_data.clone());

        let ctx = ox_core::traits::executor::ExecContext {
            global_job_limit: 1,
            run_id: "test-prep".into(),
            log_dir,
            project_dir: dir.path().to_path_buf(),
            trusted_dirs: vec![dir.path().to_path_buf()],
            input_data,
            memory_map: None,
        };

        let _cwd_guard = CWD_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let prev_dir = std::env::current_dir().unwrap();
        let _ = std::env::set_current_dir(dir.path());

        let _ws = LocalExecutor::new()
            .prepare_workspace(&job, &ctx)
            .await
            .unwrap();

        let _ = std::env::set_current_dir(&prev_dir);

        // The input file should now exist on disk, written from memory.
        assert!(input_path.exists(), "input should be materialized to disk");
        let content = std::fs::read(&input_path).unwrap();
        assert_eq!(content, b"col1,col2\na,b\n");
    }

    #[tokio::test]
    async fn prepare_workspace_prefers_input_data_over_memory_map() {
        // When both input_data and memory_map have data for the same key,
        // input_data should take priority (it comes from the scheduler's
        // memory_store, which is the authoritative source).
        use ox_core::model::*;
        use std::collections::BTreeMap;
        use std::sync::Arc;

        let dir = tempfile::tempdir().unwrap();
        let log_dir = dir.path().join("logs");
        let input_path = dir.path().join("input.bin");
        let out_path = dir.path().join("output.bin");

        let job = ConcreteJob {
            id: JobId::from("prio-test"),
            rule: RuleName::from("rule"),
            wildcards: BTreeMap::new(),
            tags: BTreeMap::new(),
            inputs: vec![ResolvedInput {
                reference: OutputRef::File(input_path.clone()),
                name: None,
                format: None,
            }],
            outputs: vec![ResolvedOutput {
                reference: OutputRef::File(out_path.clone()),
                name: None,
                lifecycle: OutputLifecycle::Permanent,
                materialize: MaterializePolicy::Always,
                format: None,
            }],
            execution: ExecutionBlock::Shell {
                command: "true".into(),
            },
            resources: BTreeMap::new(),
            env: Default::default(),
            environment: None,
            error_strategy: ErrorStrategy::Terminate,
            timeout: None,
            executor: None,
            priority: None,
            benchmark: None,
            params: BTreeMap::new(),
            param_files: Vec::new(),
            log: LogConfig::default(),
            shell_executable: None,
            clean_outputs: Default::default(),
            platform_scope: Default::default(),
            reproducibility: ReproducibilityClass::default(),
        };

        // input_data has "FRESH" data.
        let mut input_data = std::collections::HashMap::new();
        let fresh: Arc<[u8]> = Arc::from(b"FRESH" as &[u8]);
        input_data.insert(input_path.display().to_string(), fresh);

        // memory_map has "STALE" data for the same key.
        let mem_map = ox_core::memory_map::OutputMemoryMap::new();
        mem_map.put(
            input_path.display().to_string(),
            Arc::from(b"STALE".to_vec()),
        );

        let ctx = ox_core::traits::executor::ExecContext {
            global_job_limit: 1,
            run_id: "test-prio".into(),
            log_dir,
            project_dir: dir.path().to_path_buf(),
            trusted_dirs: vec![dir.path().to_path_buf()],
            input_data,
            memory_map: Some(mem_map),
        };

        let _cwd_guard = CWD_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let prev_dir = std::env::current_dir().unwrap();
        let _ = std::env::set_current_dir(dir.path());

        let _ws = LocalExecutor::new()
            .prepare_workspace(&job, &ctx)
            .await
            .unwrap();

        let _ = std::env::set_current_dir(&prev_dir);

        let content = std::fs::read(&input_path).unwrap();
        assert_eq!(
            content, b"FRESH",
            "input_data should take priority over memory_map"
        );
    }
}
