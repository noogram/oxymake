//! # Warm Worker Pool
//!
//! Pre-warm Python workers using the fork-after-import pattern.
//! A template process imports all required libraries once, then `fork()`s
//! for each dispatch. The child inherits imported modules via COW pages,
//! executes the function, and exits — giving warm imports with process
//! isolation by construction.
//!
//! ## Architecture
//!
//! ```text
//! Scheduler → WorkerPool::dispatch()
//!                  │
//!                  ▼
//!            Template Process (imports done, waiting on stdin)
//!                  │
//!                  ├── fork() → Child 1: execute, write result, _exit(0)
//!                  ├── fork() → Child 2: execute, write result, _exit(0)
//!                  └── ...
//! ```
//!
//! ## Protocol
//!
//! JSON-line over stdin/stdout:
//! - Worker sends `{"status": "ready"}` after imports complete
//! - Parent sends `{"cmd": "exec", "module": "...", ...}` for each dispatch
//! - Worker sends `{"status": "ok"}` or `{"status": "error", "msg": "..."}`;
//!   fork mode may add `peak_rss` in platform `ru_maxrss` units and
//!   `cpu_time_seconds`. Both fields are optional for protocol compatibility.
//! - Parent sends `{"cmd": "shutdown"}` to terminate

use std::collections::HashMap;
use std::path::PathBuf;
use std::time::Duration;

use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::process::{Child, ChildStdin, ChildStdout};

/// A warm Python worker process.
struct WarmWorker {
    child: Child,
    stdin: ChildStdin,
    stdout: BufReader<ChildStdout>,
    #[allow(dead_code)]
    script_path: PathBuf,
    /// The container this worker runs in, when its environment is a Docker
    /// image. `docker run --rm` is the client's own doing, so a worker killed
    /// with SIGKILL would leave the container running (#87, #93).
    container: Option<String>,
}

/// Error from worker operations.
#[derive(Debug, thiserror::Error)]
pub enum WorkerError {
    #[error("worker spawn failed: {0}")]
    Spawn(#[from] std::io::Error),
    #[error("worker did not become ready within timeout")]
    ReadyTimeout,
    #[error("worker sent invalid ready message: {0}")]
    BadReady(String),
    #[error("dispatch timeout")]
    DispatchTimeout,
    #[error("python error: {message}")]
    PythonError {
        /// Error reported by the dispatch child or worker template.
        message: String,
    },
    #[error("worker I/O error: {0}")]
    Io(std::io::Error),
    #[error("invalid response: {0}")]
    InvalidResponse(String),
}

/// Resource usage observed for one warm dispatch.
///
/// Fork-mode templates report the child reaped for that dispatch. Its peak RSS
/// includes the warm template footprint inherited at fork, while its CPU time
/// is local to the child. Persistent templates and older fork templates omit
/// both fields. Missing or malformed protocol fields stay absent rather than
/// becoming zero.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DispatchUsage {
    /// Child peak RSS in bytes, including the inherited template baseline.
    pub peak_memory_bytes: Option<u64>,
    /// User plus system CPU time, when measured for the dispatch child.
    pub cpu_time: Option<Duration>,
}

/// Pool of warm Python workers, keyed by environment name.
///
/// For v1: one worker per environment (lazy-initialized).
/// The pool never blocks — if no warm worker is available, the caller
/// falls back to cold subprocess spawn.
pub struct WorkerPool {
    /// One warm worker per environment key.
    workers: tokio::sync::Mutex<HashMap<String, WarmWorker>>,
    /// Directory for generated warmup scripts.
    work_dir: PathBuf,
    /// Execution mode for the dispatch loop.
    mode: crate::call_mode::WarmWorkerMode,
}

impl std::fmt::Debug for WorkerPool {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WorkerPool")
            .field("work_dir", &self.work_dir)
            .field("mode", &self.mode)
            .finish_non_exhaustive()
    }
}

impl WorkerPool {
    /// Create a new empty pool with fork mode (default).
    pub fn new(work_dir: PathBuf) -> Self {
        Self {
            workers: tokio::sync::Mutex::new(HashMap::new()),
            work_dir,
            mode: crate::call_mode::WarmWorkerMode::Fork,
        }
    }

    /// Create a new pool with explicit mode selection.
    pub fn new_with_mode(work_dir: PathBuf, mode: crate::call_mode::WarmWorkerMode) -> Self {
        Self {
            workers: tokio::sync::Mutex::new(HashMap::new()),
            work_dir,
            mode,
        }
    }

    /// The warm worker mode this pool uses.
    pub fn mode(&self) -> crate::call_mode::WarmWorkerMode {
        self.mode
    }

    /// Ensure a warm worker exists for the given environment key.
    /// If one already exists, this is a no-op.
    ///
    /// `argv` is the full command to spawn: since #93 the environment's own
    /// wrapper, which names the script somewhere inside the command rather
    /// than as its last word, so `script_path` is passed on its own.
    /// `warmup_script` is the Python source for the warm worker, and
    /// `container` names the container to remove when the worker is killed.
    pub async fn ensure_warm(
        &self,
        env_key: &str,
        argv: &[String],
        script_path: &std::path::Path,
        warmup_script: &str,
        container: Option<String>,
    ) -> Result<(), WorkerError> {
        let mut workers = self.workers.lock().await;
        if workers.contains_key(env_key) {
            return Ok(());
        }

        let script_path = script_path.to_path_buf();
        tokio::fs::write(&script_path, warmup_script)
            .await
            .map_err(WorkerError::Spawn)?;

        // Spawn the template process.
        let mut cmd = tokio::process::Command::new(&argv[0]);
        cmd.args(&argv[1..])
            .current_dir(&self.work_dir)
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::inherit()) // forward to parent stderr
            .kill_on_drop(true); // prevent zombies

        // Place the template in its own process group so that killing it
        // (timeout, cancel) also kills the fork-after-import children it
        // spawned — otherwise a grandchild mid-execution keeps writing its
        // outputs after the dispatch was abandoned. process_group(0) sets
        // PGID = template PID; forked children inherit it.
        #[cfg(unix)]
        cmd.process_group(0);

        let mut child = cmd.spawn().map_err(WorkerError::Spawn)?;
        let stdin = child.stdin.take().expect("stdin piped");
        let stdout = BufReader::new(child.stdout.take().expect("stdout piped"));

        let mut worker = WarmWorker {
            child,
            stdin,
            stdout,
            script_path: script_path.clone(),
            container,
        };

        // Wait for "ready" with timeout (imports can take seconds for JAX).
        let greeting =
            tokio::time::timeout(Duration::from_secs(60), read_json_line(&mut worker.stdout)).await;
        let failure = match greeting {
            Ok(Ok(said)) if said.get("status").and_then(|v| v.as_str()) == Some("ready") => {
                workers.insert(env_key.to_string(), worker);
                return Ok(());
            }
            Ok(Ok(said)) => WorkerError::BadReady(said.to_string()),
            Ok(Err(e)) => WorkerError::Io(e),
            Err(_) => WorkerError::ReadyTimeout,
        };
        discard(&worker).await;
        Err(failure)
    }

    /// Dispatch a job to a warm worker. Returns per-dispatch usage with a
    /// successful fork-mode reply. Older templates and persistent mode return
    /// absent usage. On error, the worker may
    /// be in an undefined state — the caller should fall back to cold spawn.
    pub async fn dispatch(
        &self,
        env_key: &str,
        payload: &serde_json::Value,
        timeout: Duration,
    ) -> Result<DispatchUsage, WorkerError> {
        let mut workers = self.workers.lock().await;
        let worker = match workers.get_mut(env_key) {
            Some(w) => w,
            None => {
                return Err(WorkerError::PythonError {
                    message: "no warm worker for env".into(),
                });
            }
        };

        // Send dispatch command.
        let line = serde_json::to_string(payload).unwrap() + "\n";
        tokio::time::timeout(timeout, worker.stdin.write_all(line.as_bytes()))
            .await
            .map_err(|_| WorkerError::DispatchTimeout)?
            .map_err(WorkerError::Io)?;
        worker.stdin.flush().await.map_err(WorkerError::Io)?;

        // Read response (the template forks, child executes, parent reads child result).
        let response = match tokio::time::timeout(timeout, read_json_line(&mut worker.stdout)).await
        {
            Ok(Ok(val)) => val,
            Ok(Err(e)) => return Err(WorkerError::Io(e)),
            Err(_) => {
                // Timeout — kill the worker, it's in an undefined state.
                discard(worker).await;
                workers.remove(env_key);
                return Err(WorkerError::DispatchTimeout);
            }
        };

        match response.get("status").and_then(|v| v.as_str()) {
            Some("ok") => Ok(dispatch_usage(&response)),
            Some("error") => {
                let message = response["msg"]
                    .as_str()
                    .unwrap_or("unknown error")
                    .to_string();
                Err(WorkerError::PythonError { message })
            }
            _ => Err(WorkerError::InvalidResponse(response.to_string())),
        }
    }

    /// Forcefully kill the warm worker for `env_key` (template process
    /// group, including any in-flight forked child) and evict it from the
    /// pool. Returns `true` if a worker was found and killed.
    ///
    /// Used by `cancel()`: warm dispatches execute inside the template's
    /// forked child, so cancelling the job means killing the group.
    pub async fn kill_env(&self, env_key: &str) -> bool {
        let mut workers = self.workers.lock().await;
        match workers.remove(env_key) {
            Some(worker) => {
                discard(&worker).await;
                true
            }
            None => false,
        }
    }

    /// Shutdown all workers gracefully.
    pub async fn shutdown(&self) {
        let mut workers = self.workers.lock().await;
        for (_, mut worker) in workers.drain() {
            let _ = worker.stdin.write_all(b"{\"cmd\":\"shutdown\"}\n").await;
            let _ = worker.child.wait().await;
            if let Some(ref name) = worker.container {
                crate::executor::remove_container(name).await;
            }
            // Clean up script file.
            let _ = tokio::fs::remove_file(&worker.script_path).await;
        }
    }
}

fn dispatch_usage(response: &serde_json::Value) -> DispatchUsage {
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    let peak_memory_bytes = response
        .get("peak_rss")
        .and_then(serde_json::Value::as_i64)
        .and_then(|raw| crate::process::platform_rss_bytes(i128::from(raw)));
    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    let peak_memory_bytes = None;

    let cpu_time = response
        .get("cpu_time_seconds")
        .and_then(serde_json::Value::as_f64)
        .filter(|seconds| seconds.is_finite() && *seconds >= 0.0)
        .and_then(|seconds| Duration::try_from_secs_f64(seconds).ok());

    DispatchUsage {
        peak_memory_bytes,
        cpu_time,
    }
}

/// Kill a worker with all it started. The caller runs the job again cold: a
/// container left behind would write the same outputs at the same time.
async fn discard(worker: &WarmWorker) {
    kill_worker_group(&worker.child);
    if let Some(ref name) = worker.container {
        crate::executor::remove_container(name).await;
    }
}

/// SIGKILL the worker's entire process group (template + forked children).
///
/// The template was spawned with `process_group(0)`, so its PID doubles as
/// the PGID and every fork-after-import child inherits it. Killing only the
/// template PID would leave a grandchild mid-execution writing its outputs.
fn kill_worker_group(child: &Child) {
    if let Some(id) = child.id() {
        #[cfg(unix)]
        unsafe {
            libc::killpg(id as libc::pid_t, libc::SIGKILL);
        }
        #[cfg(not(unix))]
        unsafe {
            libc::kill(id as i32, libc::SIGKILL);
        }
    }
}

/// Read one JSON line from the worker's stdout.
async fn read_json_line(reader: &mut BufReader<ChildStdout>) -> std::io::Result<serde_json::Value> {
    let mut line = String::new();
    let n = reader.read_line(&mut line).await?;
    if n == 0 {
        return Err(std::io::Error::new(
            std::io::ErrorKind::UnexpectedEof,
            "worker closed stdout",
        ));
    }
    serde_json::from_str(&line).map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))
}
