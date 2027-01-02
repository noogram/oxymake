//! Database connection manager and job operations for `state.db`.
//!
//! [`StateDb`] is the primary entry point for all state persistence.
//! It manages three concerns:
//!
//! 1. **Execution state** — what is running, pending, or done right now.
//!    This is ephemeral and reconstructible from the DAG + cache, but
//!    persisting it enables crash recovery and cooperative multi-session
//!    execution (see OXYMAKE-THESIS.md §6.13).
//!
//! 2. **Cache metadata** — content hashes and output hashes that
//!    `ox-cache` queries to decide whether a job can be skipped.
//!
//! 3. **Audit trail** — an append-only history of every job execution,
//!    turning `.oxymake/state.db` into a lightweight research lab
//!    notebook (see OXYMAKE-THESIS.md §6.10).
//!
//! # Why `unchecked_transaction`
//!
//! Several methods use [`Connection::unchecked_transaction`] instead of
//! [`Connection::transaction`].  The checked variant borrows `&mut Connection`,
//! which conflicts with our design: `StateDb` hands out `&Connection` via
//! `StateDb::conn()` and all public methods take `&self`.  Because every
//! database handle is used by a single thread (no concurrent writers),
//! the runtime nesting guard that `transaction()` provides is unnecessary —
//! callers already ensure non-overlapping transactions structurally.
//! `unchecked_transaction` gives us the same ACID semantics with a `&self`
//! receiver, avoiding an `RefCell` / `Mutex` wrapper that would add overhead
//! with no safety benefit for internal-only callers.
//!
//! # Opening a database
//!
//! ```no_run
//! use std::path::Path;
//! use ox_state::db::StateDb;
//!
//! let db = StateDb::open(Path::new(".oxymake/state.db")).unwrap();
//! let version = db.schema_version().unwrap();
//! assert_eq!(version, 2);
//! ```

use std::collections::{BTreeMap, HashMap};
use std::path::Path;
use std::time::{SystemTime, UNIX_EPOCH};

use ox_core::filesystem::{JournalMode, NetworkFilesystem, SqliteFailure};
use ox_core::model::ContentHash;
use rusqlite::{Connection, OptionalExtension};

use crate::backend::StateBackend;
use crate::claim::WITH_SLURM;
use crate::error::StateError;
use crate::migration;
use crate::session::SessionInfo;

// ---------------------------------------------------------------------------
// Core types
// ---------------------------------------------------------------------------

/// A record describing a job to be registered in the database.
///
/// ```
/// use ox_state::db::JobRecord;
///
/// let rec = JobRecord {
///     id: "align-sample_A".into(),
///     rule_name: "align".into(),
///     wildcards: "{}".into(), tags: "{}".into(),
///     cache_key: None,
///     run_id: None,
/// };
/// assert_eq!(rec.rule_name, "align");
/// ```
pub struct JobRecord {
    /// Unique job identifier (matches [`ox_core::model::JobId`]).
    pub id: String,
    /// Name of the rule that produced this job.
    pub rule_name: String,
    /// JSON-encoded wildcard bindings.
    pub wildcards: String,
    /// JSON-encoded tags of the job, explicit and wildcard-derived alike.
    ///
    /// What `ox cancel --where` selects on: the tags as submitted, which is
    /// what is out there, not what the workflow would build today.
    pub tags: String,
    /// Optional cache key for skip decisions.
    pub cache_key: Option<String>,
    /// Optional run ID — associates this job with a specific `ox run`.
    pub run_id: Option<String>,
}

/// Aggregated job counts by status — used for progress display.
///
/// ```
/// use ox_state::db::JobCounts;
///
/// let counts = JobCounts {
///     pending: 10,
///     running: 2,
///     completed: 5,
///     failed: 1,
///     skipped: 0,
///     cached: 3,
///     cancelled: 0,
/// };
/// assert_eq!(counts.pending + counts.running + counts.completed
///            + counts.failed + counts.skipped + counts.cached + counts.cancelled, 21);
/// ```
pub struct JobCounts {
    /// Jobs waiting to be claimed.
    pub pending: usize,
    /// Jobs currently executing.
    pub running: usize,
    /// Jobs that finished successfully (includes cached jobs).
    pub completed: usize,
    /// Jobs that finished with an error.
    pub failed: usize,
    /// Jobs that were skipped (non-cache reasons, e.g. guard failure).
    pub skipped: usize,
    /// Jobs that were completed via cache hit (subset tracked separately).
    pub cached: usize,
    /// Jobs that were cancelled.
    pub cancelled: usize,
}

/// What the cache layer computed for one job during a run.
///
/// The cache key and its component hashes only exist at run time — they
/// are derived from the files on disk — but the audit trail has to record
/// them, otherwise a cache decision cannot be reconstructed afterwards
/// (#12).  A run collects one of these per job and hands the map to
/// [`StateDb::record_job_cache_keys`] and
/// [`StateDb::finalize_job_history`].
///
/// ```
/// use ox_state::db::JobProvenance;
///
/// let p = JobProvenance {
///     cache_key: Some("9f86d0…".into()),
///     ..JobProvenance::default()
/// };
/// assert!(p.input_hashes.is_none());
/// ```
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct JobProvenance {
    /// The job's cache key, as computed for this run.
    pub cache_key: Option<String>,
    /// JSON-encoded `[[path, hash], …]` for the job's content-tracked inputs.
    pub input_hashes: Option<String>,
    /// JSON-encoded `{path: hash}` for the job's outputs, when known.
    pub output_hashes: Option<String>,
    /// Hash of the resolved wildcard bindings, when the job has any.
    pub params_hash: Option<String>,
    /// Content hash of the environment spec, when the job declares one.
    pub env_hash: Option<String>,
    /// The rule's declared reproducibility class.
    pub reproducibility_class: Option<String>,
    /// JSON-encoded `ox_core::model::ArtifactProvenance`.
    pub artifact_provenance_json: Option<String>,
}

/// A single entry in the append-only job execution audit trail.
///
/// ```
/// use ox_state::db::JobHistoryEntry;
///
/// let entry = JobHistoryEntry {
///     run_id: "run-1234".into(),
///     job_id: "align-sample_A".into(),
///     rule_name: "align".into(),
///     wildcards: Some(r#"{"sample":"A"}"#.into()),
///     input_hashes: None,
///     output_hashes: None,
///     params_hash: None,
///     env_hash: None,
///     executor: Some("local".into()),
///     hostname: Some("build-host".into()),
///     started_at: Some(1700000000),
///     completed_at: Some(1700000042),
///     wall_time_ms: Some(42000),
///     peak_mem_mb: Some(128),
///     cpu_time_ms: Some(40_100),
///     node: None,
///     exit_code: Some(0),
///     reproducibility_class: Some("deterministic".into()),
///     artifact_provenance_json: None,
///     alloc_cpus: Some(24),
///     alloc_gpus: Some(1),
///     alloc_billing: Some(1),
///     alloc_ms: Some(42000),
///     executions: Some(1),
/// };
/// assert_eq!(entry.rule_name, "align");
/// ```
pub struct JobHistoryEntry {
    /// ID of the run this execution belongs to.
    pub run_id: String,
    /// Job identifier.
    pub job_id: String,
    /// Rule that produced the job.
    pub rule_name: String,
    /// JSON-encoded wildcard bindings.
    pub wildcards: Option<String>,
    /// JSON-encoded input content hashes.
    pub input_hashes: Option<String>,
    /// JSON-encoded output content hashes.
    pub output_hashes: Option<String>,
    /// Hash of the job's parameters.
    pub params_hash: Option<String>,
    /// Hash of the job's environment spec.
    pub env_hash: Option<String>,
    /// Executor backend used (e.g., `"local"`).
    pub executor: Option<String>,
    /// Hostname where the job ran.
    pub hostname: Option<String>,
    /// UNIX timestamp (seconds) when execution started.
    pub started_at: Option<u64>,
    /// UNIX timestamp (seconds) when execution completed.
    pub completed_at: Option<u64>,
    /// Wall-clock duration in milliseconds.
    pub wall_time_ms: Option<u64>,
    /// Peak memory usage in MiB, rounded up from an executor's byte count.
    pub peak_mem_mb: Option<u64>,
    /// User + system CPU time in milliseconds, as measured by the executor.
    pub cpu_time_ms: Option<u64>,
    /// Host a remote executor ran the job on (a Ray task's node).
    pub node: Option<String>,
    /// Process exit code.
    pub exit_code: Option<i32>,
    /// Reproducibility classification from the rule (e.g., "deterministic").
    pub reproducibility_class: Option<String>,
    /// JSON-encoded `ArtifactProvenance` (defined in `ox_core::model`) for cache correctness auditing.
    pub artifact_provenance_json: Option<String>,
    /// CPUs the scheduler allocated, in the unit the site counts (threads on
    /// a site with simultaneous multithreading, cores elsewhere).
    pub alloc_cpus: Option<u64>,
    /// GPUs the scheduler allocated, of every type together.
    pub alloc_gpus: Option<u64>,
    /// What the site charges the allocation for, in its own unit.
    pub alloc_billing: Option<u64>,
    /// How long the allocation was held, in milliseconds. Unlike
    /// `wall_time_ms`, it is recorded for every job that ended, including one
    /// its time limit or a cancellation stopped: those used their hours too.
    ///
    /// For a job that resumed after its time limit (#72) this is the sum over
    /// its executions, as `executions` counts them.
    pub alloc_ms: Option<u64>,
    /// How many times the scheduler executed this job: 1 for an ordinary job,
    /// more for one requeued after its time limit, a node failure or a
    /// preemption. `None` when accounting did not say.
    pub executions: Option<u32>,
}

/// What SLURM says one job's allocation used, for
/// [`StateDb::record_job_usage`]. Every figure is absent when accounting
/// does not report it: a figure nobody measured is not a figure of zero.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct JobUsage {
    /// CPUs allocated, in the unit the site counts.
    pub alloc_cpus: Option<u64>,
    /// GPUs allocated, of every type together.
    pub alloc_gpus: Option<u64>,
    /// What the site charges the allocation for, in its own unit.
    pub alloc_billing: Option<u64>,
    /// How long the allocation was held, in milliseconds, summed over the
    /// executions of a job the scheduler ran more than once.
    pub alloc_ms: Option<u64>,
    /// User + system CPU time over every step of the allocation, summed the
    /// same way.
    pub cpu_time_ms: Option<u64>,
    /// How many executions the figures above cover. `None` when accounting
    /// did not say.
    pub executions: Option<u32>,
    /// The node the allocation was placed on.
    pub node: Option<String>,
    /// Start and end of the allocation, in seconds since the epoch.
    pub started_at: Option<u64>,
    pub completed_at: Option<u64>,
}

/// A job `ox cancel` ended, from
/// [`StateDb::cancelled_submissions_without_usage`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CancelledSubmission {
    /// The run whose history row holds the cancelled attempt.
    pub run_id: String,
    pub job_id: String,
    /// The scheduler's own identifier for the submission.
    pub submission_id: String,
}

/// The hours one run used, from [`StateDb::run_usage`]. A total is absent
/// when no job of the run reports that figure; it is never guessed at zero.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct RunUsage {
    /// Allocated CPUs × the time they were held, in hours.
    pub cpu_hours: Option<f64>,
    /// Allocated GPUs × the time they were held, in hours.
    pub gpu_hours: Option<f64>,
    /// The site's own billing unit × the time it was held, in hours.
    pub billing_hours: Option<f64>,
    /// Started jobs of the run whose allocation was never read.
    pub hours_unknown: u64,
}

const BYTES_PER_MIB: u64 = 1024 * 1024;

/// Milliseconds in an hour, as a divisor for allocated-resource products.
const MS_PER_HOUR: f64 = 3_600_000.0;

/// Convert bytes to whole MiB, rounding upward without overflowing.
fn bytes_to_mib_rounded_up(bytes: u64) -> u64 {
    bytes / BYTES_PER_MIB + u64::from(!bytes.is_multiple_of(BYTES_PER_MIB))
}

/// Per-rule duration aggregate from a single run's job history.
#[derive(Debug, Clone)]
pub struct RuleDurationStat {
    /// Rule name.
    pub rule_name: String,
    /// Total wall-clock time across all jobs for this rule (milliseconds).
    pub total_ms: u64,
    /// Maximum wall-clock time among jobs for this rule (milliseconds).
    pub max_ms: u64,
    /// Number of jobs for this rule.
    pub job_count: u64,
}

/// A record from the `runs` table — one per `ox run` invocation.
///
/// ```
/// use ox_core::model::ContentHash;
/// use ox_state::db::RunRecord;
///
/// let run = RunRecord {
///     id: "run-1234".into(),
///     started_at: 1700000000,
///     completed_at: Some(1700000060),
///     note: Some("nightly build".into()),
///     metadata: Default::default(),
///     workflow_hash: None,
///     job_count: Some(10),
///     succeeded: Some(8),
///     failed: Some(1),
///     skipped: Some(1),
/// };
/// assert_eq!(run.id, "run-1234");
/// ```
pub struct RunRecord {
    /// Unique run identifier.
    pub id: String,
    /// UNIX timestamp (seconds) when the run started.
    pub started_at: u64,
    /// UNIX timestamp (seconds) when the run completed (if finished).
    pub completed_at: Option<u64>,
    /// Optional annotation for the run.
    pub note: Option<String>,
    /// User labels, excluded from computation identity. Empty for legacy runs.
    pub metadata: std::collections::BTreeMap<String, String>,
    /// Hash of the workflow file at run time.
    pub workflow_hash: Option<ContentHash>,
    /// Total number of jobs in the run.
    pub job_count: Option<i64>,
    /// Number of jobs that succeeded.
    pub succeeded: Option<i64>,
    /// Number of jobs that failed.
    pub failed: Option<i64>,
    /// Number of jobs that were skipped.
    pub skipped: Option<i64>,
}

/// A named snapshot of workflow state at a point in time.
pub struct SnapshotRecord {
    /// User-provided snapshot name.
    pub name: String,
    /// UNIX timestamp (seconds) when the snapshot was created.
    pub created_at: u64,
    /// Hash of the Oxymakefile at snapshot time.
    pub workflow_hash: Option<ContentHash>,
    /// Optional description.
    pub description: Option<String>,
    /// Number of jobs captured in this snapshot.
    pub job_count: usize,
}

/// A job's state within a snapshot.
pub struct SnapshotJobEntry {
    /// Job identifier.
    pub job_id: String,
    /// Rule that produced the job.
    pub rule_name: String,
    /// Job status at snapshot time.
    pub status: String,
    /// Optional cache key.
    pub cache_key: Option<String>,
    /// Optional output hashes (JSON).
    pub output_hashes: Option<String>,
}

/// Detail of a currently running job.
pub struct RunningJobDetail {
    /// Job identifier.
    pub id: String,
    /// Rule that produced the job.
    pub rule_name: String,
    /// JSON-encoded wildcard bindings.
    pub wildcards: String,
    /// UNIX timestamp (seconds) when execution started.
    pub started_at: Option<u64>,
    /// The session that claimed the job gives it to SLURM: the job is not a
    /// process of that session, whether or not SLURM has numbered it yet.
    pub for_slurm: bool,
}

impl RunningJobDetail {
    /// A row of `id, rule_name, wildcards, started_at, for_slurm`.
    fn of_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<Self> {
        Ok(Self {
            id: row.get(0)?,
            rule_name: row.get(1)?,
            wildcards: row.get(2)?,
            started_at: row.get(3)?,
            for_slurm: row.get(4)?,
        })
    }
}

/// Detail of a pending job with its unsatisfied (blocking) upstream dependencies.
pub struct PendingJobDetail {
    /// Job identifier.
    pub id: String,
    /// Rule that produced the job.
    pub rule_name: String,
    /// JSON-encoded wildcard bindings.
    pub wildcards: String,
    /// Rule names of upstream jobs that are not yet completed/skipped.
    pub waiting_for: Vec<String>,
}

/// Full detail of a job (any status).
pub struct AllJobDetail {
    /// Job identifier.
    pub id: String,
    /// Rule that produced the job.
    pub rule_name: String,
    /// Current status string.
    pub status: String,
    /// JSON-encoded wildcard bindings.
    pub wildcards: String,
    /// UNIX timestamp (seconds) when execution started.
    pub started_at: Option<u64>,
    /// UNIX timestamp (seconds) when execution completed.
    pub completed_at: Option<u64>,
    /// Process exit code.
    pub exit_code: Option<i32>,
}

/// Per-rule aggregate counts for pipeline display.
pub struct PipelineStats {
    /// Rule name.
    pub rule_name: String,
    /// Number of completed jobs (includes failed and skipped).
    pub completed: usize,
    /// Total number of jobs.
    pub total: usize,
    /// Number of currently running jobs.
    pub running: usize,
}

/// Per-rule aggregate counts with timing data for progress/ETA display.
pub struct PipelineStatsWithTiming {
    /// Rule name.
    pub rule_name: String,
    /// Number of completed jobs (includes failed and skipped).
    pub completed: usize,
    /// Total number of jobs.
    pub total: usize,
    /// Number of currently running jobs.
    pub running: usize,
    /// Number of pending jobs.
    pub pending: usize,
    /// Number of failed jobs.
    pub failed: usize,
    /// Average wall-clock duration in milliseconds for completed jobs.
    pub avg_wall_time_ms: u64,
    /// UNIX timestamp of the earliest job start for this rule.
    pub earliest_started_at: Option<u64>,
}

/// A current job attached to a remote DAG submission.
#[derive(Debug, Clone)]
pub struct RemoteJobSubmission {
    /// OxyMake job ID.
    pub job_id: String,
    /// Owning run ID.
    pub run_id: String,
    /// Executor backend name.
    pub executor: String,
    /// Remote dashboard address.
    pub address: Option<String>,
    /// Backend submission ID (shared by all jobs in a Ray DAG).
    pub submission_id: String,
    /// Current local status.
    pub status: String,
    /// Log the executor writes for this job alone, when it has one.
    pub log_path: Option<String>,
    /// The session that holds this row, when one does: `(status,
    /// heartbeat_at)`, which [`RemoteJobSubmission::owner_live`] reads.
    pub owner: Option<(String, u64)>,
}

impl RemoteJobSubmission {
    /// Whether an `ox` process is waiting for this job: its row is held by
    /// an `active` session whose heartbeat is younger than the lease, which
    /// is what "alive" means to the claim protocol (ADR-012). While it is,
    /// that process alone writes the job's end.
    pub fn owner_live(&self, lease_secs: u64) -> bool {
        match &self.owner {
            Some((status, heartbeat_at)) => {
                status == "active" && unix_now().saturating_sub(*heartbeat_at) < lease_secs
            }
            None => false,
        }
    }
}

/// How a remotely submitted job ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SubmissionOutcome {
    Completed,
    Failed { exit_code: i32 },
    Cancelled,
}

/// The end of one submission, as its executor tells it.
#[derive(Debug, Clone)]
pub struct SubmissionEnd {
    pub job_id: String,
    pub submission_id: String,
    pub outcome: SubmissionOutcome,
    /// Seconds since the epoch, when the executor knows them.
    pub started_at: Option<u64>,
    pub ended_at: Option<u64>,
}

/// A detached run whose jobs have all ended, as
/// [`StateDb::close_finished_submissions`] closed it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClosedRun {
    pub run_id: String,
    pub total: usize,
    pub succeeded: usize,
    pub failed: usize,
    /// Cache hits and jobs the selection left out.
    pub skipped: usize,
    pub cancelled: usize,
    pub duration_ms: u64,
}

/// Log path and status for a specific job.
pub struct JobLogInfo {
    /// Path to the job's log file, if known.
    pub log_path: Option<String>,
    /// Current status string.
    pub status: String,
}

/// A job with its log path and status.
pub struct JobWithLog {
    /// Job identifier.
    pub id: String,
    /// Rule that produced the job.
    pub rule_name: String,
    /// Current status string.
    pub status: String,
    /// Path to the job's log file, if known.
    pub log_path: Option<String>,
}

/// A gate record representing a manual approval point.
///
/// One record exists per `(name, run_id)`: the scheduler registers the
/// `[gate.<name>]` the first time a run reaches it, and `ox gate
/// approve <name>` decides the pending record with that name.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GateRecord {
    /// Auto-incremented gate ID.
    pub id: i64,
    /// Gate name — the `[gate.<name>]` key, i.e. the scheduler's `GateId`.
    pub name: String,
    /// The `ox run` invocation that reached the gate (`None` for rows
    /// written by the pre-v10 schema).
    pub run_id: Option<String>,
    /// Rule that triggered the gate (pre-v10 rows only).
    pub rule_name: Option<String>,
    /// Job that was waiting for approval (pre-v10 rows only).
    pub job_id: Option<String>,
    /// Gate status: pending, approved, rejected.
    pub status: String,
    /// UNIX timestamp when the gate was created.
    pub created_at: u64,
    /// UNIX timestamp when the gate was decided.
    pub decided_at: Option<u64>,
    /// Identity of the approver/rejector.
    pub decided_by: Option<String>,
    /// Reason for the decision.
    pub reason: Option<String>,
}

// ---------------------------------------------------------------------------
// StateDb — the Ledger (ADR-011 Stage 3)
// ---------------------------------------------------------------------------

/// SQLite-backed state manager for OxyMake — the **Ledger** (Stage 3 of the
/// three-stage pipeline described in ADR-011).
///
/// Vocabulary note: this type is conceptually the
/// **Ledger** — the persisted audit store at the bottom of the unidirectional
/// `Frontier → EventBus → EventSink → Ledger` pipeline. The Rust symbol
/// retains the name `StateDb` for source-level backward compatibility ; see
/// the [`Ledger`](crate::Ledger) type alias for the new vocabulary.
///
/// Wraps a single `rusqlite::Connection`.  Its journal follows the
/// filesystem: WAL on a local disk, for concurrent reader access, and a
/// rollback journal on a network filesystem, which has no shared memory for
/// the log (ADR-004).  All write operations use transactions to maintain
/// atomicity.
///
/// # Example
///
/// ```
/// # use tempfile::NamedTempFile;
/// use ox_state::db::StateDb;
///
/// let tmp = NamedTempFile::new().unwrap();
/// let db = StateDb::open(tmp.path()).unwrap();
///
/// // Database is at the current schema version after open.
/// assert_eq!(db.schema_version().unwrap(), 16);
///
/// db.close().unwrap();
/// ```
pub struct StateDb {
    conn: Connection,
    /// The journal the database is actually on, which is not always the one
    /// the filesystem asked for: a conversion another process blocks leaves
    /// it in WAL.
    journal_mode: JournalMode,
}

/// Does this SQLite error indicate a corrupt database file?
///
/// `DatabaseCorrupt` (SQLITE_CORRUPT) is internal corruption of a valid
/// SQLite file; `NotADatabase` (SQLITE_NOTADB) is a file that is not an
/// SQLite database at all (truncated header, garbage, partial NFS write).
/// Both mean state.db is unrecoverable in place and must be regenerated.
fn is_corruption(err: &rusqlite::Error) -> bool {
    matches!(
        err,
        rusqlite::Error::SqliteFailure(e, _)
            if e.code == rusqlite::ErrorCode::DatabaseCorrupt
                || e.code == rusqlite::ErrorCode::NotADatabase
    )
}

/// Which journal `conn` is on now.
fn current_journal_mode(conn: &Connection) -> Result<Option<JournalMode>, StateError> {
    let value: String = conn.query_row("PRAGMA journal_mode", [], |row| row.get(0))?;
    Ok(JournalMode::from_pragma(&value))
}

/// Put `conn` on `wanted`, and report the journal it ended up on.
///
/// Switching the journal mode needs an exclusive lock that SQLite does not
/// route through `busy_timeout`, so the two directions are not waited for
/// the same way:
///
/// - To WAL, a peer opening the same fresh database holds the file for as
///   long as it takes to create the schema, so the switch is retried for
///   ~30 s (two cold-start `ox run`).
/// - Out of WAL, whoever holds the lock is a process *using* the database,
///   and waiting for it would stop `ox status` for 30 s during
///   `ox run --follow`. The database stays in WAL, with one warning, and
///   the next opening tries again.
fn set_journal_mode(
    conn: &Connection,
    wanted: JournalMode,
    path: &Path,
    fs: Option<&NetworkFilesystem>,
) -> Result<JournalMode, StateError> {
    if current_journal_mode(conn)? == Some(wanted) {
        return Ok(wanted);
    }
    let statement = format!("PRAGMA journal_mode={};", wanted.pragma_value());
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    loop {
        let err = match conn.execute_batch(&statement) {
            Ok(()) => return Ok(wanted),
            Err(err) => err,
        };
        if failure_kind(&err) != SqliteFailure::Busy {
            return Err(err.into());
        }
        if wanted == JournalMode::Rollback {
            ox_core::filesystem::warn_once(&ox_core::filesystem::wal_conversion_blocked_warning(
                fs, path,
            ));
            return Ok(JournalMode::Wal);
        }
        if std::time::Instant::now() >= deadline {
            return Err(err.into());
        }
        std::thread::sleep(std::time::Duration::from_millis(10));
    }
}

/// How `err` reads to the filesystem layer.
///
/// Only the four extended codes SQLite reserves for a refused lock call say
/// that the filesystem serves no lock; plain `SQLITE_IOERR` covers a full
/// quota, a stale handle and a server that went away, which a mount option
/// would not cure.
fn failure_kind(err: &rusqlite::Error) -> SqliteFailure {
    let rusqlite::Error::SqliteFailure(err, _) = err else {
        return SqliteFailure::Other;
    };
    match err.extended_code {
        rusqlite::ffi::SQLITE_IOERR_LOCK
        | rusqlite::ffi::SQLITE_IOERR_RDLOCK
        | rusqlite::ffi::SQLITE_IOERR_UNLOCK
        | rusqlite::ffi::SQLITE_IOERR_CHECKRESERVEDLOCK => SqliteFailure::LockRefused,
        _ => match err.code {
            rusqlite::ErrorCode::DatabaseBusy | rusqlite::ErrorCode::DatabaseLocked => {
                SqliteFailure::Busy
            }
            _ => SqliteFailure::Other,
        },
    }
}

/// Say what an error from the open-and-migrate sequence really is.
///
/// SQLite reports corruption lazily — `Connection::open` succeeds and the
/// first pragma or statement fails — so the whole sequence is wrapped.
fn classify_open_error(err: StateError, path: &Path, fs: Option<&NetworkFilesystem>) -> StateError {
    let StateError::Db(db_err) = err else {
        return err;
    };
    // A corrupt database must not bubble as a raw SQLite error: state.db is
    // a regenerable cache, and the user needs to learn the escape hatch
    // (`ox clean --state`).
    if is_corruption(&db_err) {
        return StateError::Corrupt {
            path: path.display().to_string(),
            source: db_err,
        };
    }
    // A filesystem that refuses the lock call says so with one of four
    // extended codes. Said plainly it is something to ask the site for, so
    // the message names the filesystem and what to ask.
    if let Some(fs) = fs
        && ox_core::filesystem::is_missing_lock_failure(fs, failure_kind(&db_err))
    {
        return StateError::NoFileLocks {
            message: ox_core::filesystem::lock_failure_message(
                fs,
                path,
                ox_core::filesystem::LockKind::Fcntl,
            ),
            source: db_err,
        };
    }
    StateError::Db(db_err)
}

impl StateDb {
    /// Open (or create) the state database at `path`.
    ///
    /// Chooses the journal from the filesystem — WAL on a local disk, a
    /// rollback journal on a network one, `OX_SQLITE_JOURNAL` overriding —
    /// converting a database left in the other mode, and runs any pending
    /// schema migrations.  After this call the database is guaranteed to be
    /// at the latest schema version.
    pub fn open(path: &Path) -> Result<Self, StateError> {
        // WAL shares memory between the processes that open the database,
        // which a network filesystem does not provide between hosts, so a
        // database on one takes the rollback journal instead. One function
        // answers for both databases; `OX_SQLITE_JOURNAL` decides instead.
        let (wanted, fs) = ox_core::filesystem::journal_for_path(path)?;
        Self::open_inner(path, wanted, fs.as_ref())
            .map_err(|err| classify_open_error(err, path, fs.as_ref()))
    }

    fn open_inner(
        path: &Path,
        wanted: JournalMode,
        fs: Option<&NetworkFilesystem>,
    ) -> Result<Self, StateError> {
        let conn = Connection::open(path)?;

        // busy_timeout=30s: when another session holds the write lock,
        // wait instead of failing immediately with SQLITE_BUSY. Without
        // this, two concurrent `ox run` on a shared workspace (HPC
        // cluster, two terminals, parallel CI) break the daemon-free
        // "atomic SQLite claims" concurrency model on first contention.
        conn.execute_batch("PRAGMA busy_timeout=30000;")?;
        let journal_mode = set_journal_mode(&conn, wanted, path, fs)?;
        if let Some(fs) = fs {
            // Locks that stop at the node keep two processes of this host
            // apart and nothing else, so only one host may use the project.
            ox_core::filesystem::warn_if_node_local(fs, path, ox_core::filesystem::LockKind::Fcntl);
        }
        conn.execute_batch("PRAGMA foreign_keys=ON;")?;
        // synchronous=FULL: fsync on every commit AND on every WAL checkpoint.
        // The SQLite default with WAL is NORMAL, which skips the per-commit
        // fsync — a power loss or kernel crash between commit and the next
        // checkpoint can silently lose the most recent transactions even
        // though SQLite reported success. The Ledger is durable by contract
        // (ADR-011 Stage 3 + audit-trail role), so we accept the 2-3× write
        // latency cost; job latency is dominated by execution, not DB writes.
        conn.execute_batch("PRAGMA synchronous=FULL;")?;

        migration::migrate(&conn)?;

        Ok(Self { conn, journal_mode })
    }

    /// The journal this connection is on.
    ///
    /// Not always the one the filesystem asks for: a conversion out of WAL
    /// that another process blocked leaves the database in WAL until the
    /// next opening.
    pub fn journal_mode(&self) -> JournalMode {
        self.journal_mode
    }

    /// Return the current schema version.
    pub fn schema_version(&self) -> Result<u32, StateError> {
        let version: u32 = self.conn.query_row(
            "SELECT COALESCE(MAX(version), 0) FROM schema_version",
            [],
            |row| row.get(0),
        )?;
        Ok(version)
    }

    /// Close the database cleanly, consuming `self`.
    ///
    /// This is a deliberate close — calling `drop` also works but
    /// swallows any error from the underlying connection.
    pub fn close(self) -> Result<(), StateError> {
        self.conn.close().map_err(|(_conn, e)| StateError::Db(e))
    }

    // -------------------------------------------------------------------
    // Job operations
    // -------------------------------------------------------------------

    /// Register a batch of jobs with status `pending`.
    ///
    /// Existing jobs retain their state and identity fields; `run_id` is
    /// updated so re-running after a crash does not duplicate entries. So are
    /// the `tags`, except on a `running` row: that job carries the tags of the
    /// run that started it, which a second run registering the same job must
    /// not rewrite. The run that claims a job next records its own
    /// ([`StateJobClaimer::with_tags`](crate::claim::StateJobClaimer::with_tags)).
    pub fn register_jobs(&self, jobs: &[JobRecord]) -> Result<(), StateError> {
        let tx = self.conn.unchecked_transaction()?;
        {
            let mut stmt = tx.prepare(
                "INSERT INTO jobs (id, rule_name, wildcards, status, cache_key, run_id, tags)
                 VALUES (?1, ?2, ?3, 'pending', ?4, ?5, ?6)
                 ON CONFLICT(id) DO UPDATE SET run_id = excluded.run_id,
                     tags = CASE WHEN status = 'running' THEN tags
                                 ELSE excluded.tags END",
            )?;
            for job in jobs {
                stmt.execute(rusqlite::params![
                    job.id,
                    job.rule_name,
                    job.wildcards,
                    job.cache_key,
                    job.run_id,
                    job.tags,
                ])?;
            }
        }
        tx.commit()?;
        Ok(())
    }

    /// The tags recorded for each of `ids`, as `register_jobs` wrote them.
    ///
    /// `None` for a row whose tags are not known: one written before the
    /// column existed, or one holding a value that is not a JSON object of
    /// strings. A selection by tag must not read that as "no tags": the job
    /// may well carry the tag asked for.
    ///
    /// Jobs `ids` names that the table does not hold are absent from the map.
    pub fn job_tags(
        &self,
        ids: &[String],
    ) -> Result<HashMap<String, Option<BTreeMap<String, String>>>, StateError> {
        let mut found = HashMap::new();
        if ids.is_empty() {
            return Ok(found);
        }
        // One statement per batch, so a long selection does not become one
        // query per job.
        for chunk in ids.chunks(500) {
            let placeholders = vec!["?"; chunk.len()].join(",");
            let mut stmt = self.conn.prepare(&format!(
                "SELECT id, tags FROM jobs WHERE id IN ({placeholders})"
            ))?;
            let params: Vec<&dyn rusqlite::types::ToSql> = chunk
                .iter()
                .map(|id| id as &dyn rusqlite::types::ToSql)
                .collect();
            let rows = stmt.query_map(params.as_slice(), |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, Option<String>>(1)?))
            })?;
            for row in rows {
                let (id, tags) = row?;
                let parsed = tags.and_then(|json| serde_json::from_str(&json).ok());
                found.insert(id, parsed);
            }
        }
        Ok(found)
    }

    /// Atomically claim a job for execution.
    ///
    /// Returns `true` if the calling session successfully claimed the
    /// job, `false` if it was already claimed by another session.
    /// This is the core of cooperative multi-session execution:
    ///
    /// ```sql
    /// UPDATE jobs SET status='running', session_id=?, locked_by=?
    /// WHERE id=? AND status='pending'
    /// ```
    ///
    /// Because SQLite serialises writers, only one session can win.
    pub fn claim_job(&self, job_id: &str, session_id: &str) -> Result<bool, StateError> {
        self.claim_job_as(job_id, session_id, session_id, None)
    }

    /// [`claim_job`](Self::claim_job), with what `locked_by` then says: see
    /// the [`claim`](crate::claim) module for its values. `tags`, when given,
    /// are those the job has in the claiming run, and go in with the claim.
    pub(crate) fn claim_job_as(
        &self,
        job_id: &str,
        session_id: &str,
        locked_by: &str,
        tags: Option<&str>,
    ) -> Result<bool, StateError> {
        let now = unix_now();
        let rows = self.conn.execute(
            "UPDATE jobs SET status = 'running', session_id = ?1, locked_by = ?2,
                             started_at = ?3, tags = COALESCE(?5, tags)
             WHERE id = ?4 AND status = 'pending'",
            rusqlite::params![session_id, locked_by, now, job_id, tags],
        )?;
        Ok(rows > 0)
    }

    /// Mark a job as completed with its exit code and output hashes.
    ///
    /// Only transitions from `running` → `completed`, and only when the
    /// job is still claimed by `session_id`.  Returns `true` if the
    /// transition happened, `false` if the job was not in `running`
    /// state, was claimed by another session, or does not exist.
    ///
    /// The session filter is the zombie guard (H16): a session whose
    /// claim was reclaimed after a stale heartbeat must not terminalize
    /// the job once another session has re-claimed it — its output
    /// hashes would silently overwrite the new claim holder's run.
    ///
    /// A job SLURM may still have is not ended either: that takes SLURM's
    /// word, through [`StateDb::end_submission`] (#85).
    pub fn complete_job(
        &self,
        job_id: &str,
        session_id: &str,
        exit_code: i32,
        output_hashes: &str,
    ) -> Result<bool, StateError> {
        let now = unix_now();
        let rows = self.conn.execute(
            &format!(
                "UPDATE jobs SET status = 'completed', exit_code = ?1,
                                 output_hashes = ?2, completed_at = ?3
                 WHERE id = ?4 AND status = 'running' AND session_id = ?5 AND NOT {WITH_SLURM}"
            ),
            rusqlite::params![exit_code, output_hashes, now, job_id, session_id],
        )?;
        Ok(rows > 0)
    }

    /// Mark a job as failed with its exit code.
    ///
    /// Only transitions from `running` → `failed`, and only when the
    /// job is still claimed by `session_id` (same guards as
    /// [`StateDb::complete_job`]).  Returns `true` if the transition
    /// happened.
    pub fn fail_job(
        &self,
        job_id: &str,
        session_id: &str,
        exit_code: i32,
    ) -> Result<bool, StateError> {
        let now = unix_now();
        let rows = self.conn.execute(
            &format!(
                "UPDATE jobs SET status = 'failed', exit_code = ?1, completed_at = ?2
                 WHERE id = ?3 AND status = 'running' AND session_id = ?4 AND NOT {WITH_SLURM}"
            ),
            rusqlite::params![exit_code, now, job_id, session_id],
        )?;
        Ok(rows > 0)
    }

    /// Mark a job as completed regardless of which session claimed it.
    ///
    /// Reconciliation variant of [`StateDb::complete_job`] for external
    /// executors (SLURM sacct / results.json sync): the scheduler is the
    /// authority on terminal state there, and the syncing process is not
    /// the session that claimed the job.  Never use this from a live
    /// execution path — it bypasses the zombie guard on purpose.
    pub fn reconcile_complete_job(
        &self,
        job_id: &str,
        exit_code: i32,
        output_hashes: &str,
    ) -> Result<bool, StateError> {
        let now = unix_now();
        let rows = self.conn.execute(
            "UPDATE jobs SET status = 'completed', exit_code = ?1,
                             output_hashes = ?2, completed_at = ?3
             WHERE id = ?4 AND status = 'running'",
            rusqlite::params![exit_code, output_hashes, now, job_id],
        )?;
        Ok(rows > 0)
    }

    /// Mark a job as failed regardless of which session claimed it.
    ///
    /// Reconciliation variant of [`StateDb::fail_job`] — see
    /// [`StateDb::reconcile_complete_job`] for when this is legitimate.
    pub fn reconcile_fail_job(&self, job_id: &str, exit_code: i32) -> Result<bool, StateError> {
        let now = unix_now();
        let rows = self.conn.execute(
            "UPDATE jobs SET status = 'failed', exit_code = ?1, completed_at = ?2
             WHERE id = ?3 AND status = 'running'",
            rusqlite::params![exit_code, now, job_id],
        )?;
        Ok(rows > 0)
    }

    /// Replace a terminal job's start and end times with the executor's own
    /// observation (a Ray task record), so history and status report when
    /// the job ran rather than when its result was synchronised. Returns
    /// `true` if a terminal row was updated.
    pub fn set_job_times(
        &self,
        job_id: &str,
        started_at: u64,
        completed_at: u64,
    ) -> Result<bool, StateError> {
        let rows = self.conn.execute(
            "UPDATE jobs SET started_at = ?1, completed_at = ?2
             WHERE id = ?3 AND status IN ('completed', 'failed')",
            rusqlite::params![started_at, completed_at, job_id],
        )?;
        Ok(rows > 0)
    }

    /// Mark a job as completed via cache hit (no execution needed).
    ///
    /// Accepts `pending`, `completed` and `skipped` (a job an earlier run
    /// excluded, see [`exclude_job`](StateDb::exclude_job)) → `completed`,
    /// with `cached = 1`.  Returns `true` when the row was marked cached by
    /// this call.
    ///
    /// The `completed` source state is what makes a repeated run's cache
    /// hit visible (#12).  A job row is keyed by job id and survives the
    /// run that created it; [`reset_inactive_job_rows`] deliberately
    /// leaves `completed` rows alone (resetting them at start-up costs
    /// ~100 ms on a warm 1000-job graph, issue #3), so from the second
    /// run onwards every cache hit met an already-`completed` row and the
    /// `pending`-only guard silently dropped it: `jobs.cached` stayed 0
    /// while the console reported a full cache hit.
    ///
    /// This is not the reset ADR-012 forbids on a live peer's row — the
    /// status, exit code and output hashes are left as they are, and the
    /// two states a peer can be actively holding (`running`, `failed`)
    /// are still excluded by the guard. So is a job SLURM may still have,
    /// which is about to write its outputs again (#85).
    ///
    /// [`reset_inactive_job_rows`]: StateDb::reset_inactive_job_rows
    pub fn skip_job(&self, job_id: &str) -> Result<bool, StateError> {
        let now = unix_now();
        let rows = self.conn.execute(
            &format!(
                "UPDATE jobs SET status = 'completed', cached = 1, completed_at = ?1
                 WHERE id = ?2 AND status IN ('pending', 'completed', 'skipped')
                   AND NOT (status = 'pending' AND {WITH_SLURM})"
            ),
            rusqlite::params![now, job_id],
        )?;
        Ok(rows > 0)
    }

    /// Mark a job as excluded from this run by the job selection
    /// (`--until` / `--omit-from`): `skipped`, not cached, with no start,
    /// completion or exit code.  Returns `true` when the row was changed.
    ///
    /// The job was neither run nor a cache hit, so the row must not say
    /// either: `ox status --units` reads `cached` as the cache hit, and the
    /// run's history records the row's times and exit code.  `skipped` is
    /// the status for "skipped for a non-cache reason"; the claim protocol
    /// treats it like a completion (a row without a live owner is history
    /// and is reset before a later run claims it), and
    /// [`reset_inactive_job_rows`] leaves it alone like a completion.
    ///
    /// Same source states as [`skip_job`](StateDb::skip_job): a `running`
    /// or `failed` row may belong to a live peer (ADR-012), and SLURM may
    /// still have the job of a `pending` one (#85).  The owner is kept, so a
    /// live peer's completion stays its own.
    ///
    /// [`reset_inactive_job_rows`]: StateDb::reset_inactive_job_rows
    pub fn exclude_job(&self, job_id: &str) -> Result<bool, StateError> {
        let rows = self.conn.execute(
            &format!(
                "UPDATE jobs SET status = 'skipped', cached = 0, started_at = NULL,
                                 completed_at = NULL, exit_code = NULL
                 WHERE id = ?1 AND status IN ('pending', 'completed', 'skipped')
                   AND NOT (status = 'pending' AND {WITH_SLURM})"
            ),
            rusqlite::params![job_id],
        )?;
        Ok(rows > 0)
    }

    /// Cancel running and pending jobs, optionally filtered by rule name
    /// and/or session ID.
    ///
    /// Returns the IDs of cancelled jobs.  Only jobs with status `running`
    /// or `pending` are affected — completed, failed, and skipped jobs are
    /// left unchanged.
    pub fn cancel_jobs(
        &self,
        rule: Option<&str>,
        session_id: Option<&str>,
    ) -> Result<Vec<String>, StateError> {
        // First collect matching job IDs, then update them in a transaction.
        let cancellable = self.cancellable_job_ids(rule, session_id)?;
        if cancellable.is_empty() {
            return Ok(Vec::new());
        }

        let now = unix_now();
        let tx = self.conn.unchecked_transaction()?;
        for id in &cancellable {
            tx.execute(
                "UPDATE jobs SET status = 'cancelled', completed_at = ?1
                 WHERE id = ?2 AND status IN ('running', 'pending')",
                rusqlite::params![now, id],
            )?;
        }
        tx.commit()?;
        Ok(cancellable)
    }

    /// Cancel specific jobs by their IDs.
    ///
    /// Only jobs with status `running` or `pending` are affected.
    /// Returns the IDs that were actually cancelled.
    pub fn cancel_job_ids(&self, ids: &[String]) -> Result<Vec<String>, StateError> {
        self.cancel_rows(ids, None)
    }

    /// The same, as the user's decision: a run that is alive and has not
    /// started one of these jobs does not start it later. See the
    /// [`claim`](crate::claim) module.
    pub fn cancel_and_hold(&self, ids: &[String]) -> Result<Vec<String>, StateError> {
        self.cancel_rows(ids, Some(crate::claim::HELD_BY_CANCEL))
    }

    fn cancel_rows(
        &self,
        ids: &[String],
        locked_by: Option<&str>,
    ) -> Result<Vec<String>, StateError> {
        if ids.is_empty() {
            return Ok(Vec::new());
        }
        let now = unix_now();
        let mut cancelled = Vec::new();
        let tx = self.conn.unchecked_transaction()?;
        for id in ids {
            let affected = tx.execute(
                "UPDATE jobs SET status = 'cancelled', completed_at = ?1,
                                 locked_by = COALESCE(?3, locked_by)
                 WHERE id = ?2 AND status IN ('running', 'pending')",
                rusqlite::params![now, id, locked_by],
            )?;
            if affected > 0 {
                cancelled.push(id.clone());
            }
        }
        tx.commit()?;
        Ok(cancelled)
    }

    /// Cancel specific jobs by their IDs, touching only rows this session
    /// may decide about: unclaimed `pending` rows and `running` rows that
    /// `session_id` owns. A `running` row owned by a *peer* session is left
    /// alone — under the dispatch-time claim (ADR-012) a session that lost a
    /// claim and stops waiting must not cancel the job its peer is still
    /// executing. So is one whose job SLURM may still have: see
    /// [`end_submission`](Self::end_submission). Returns the IDs that were
    /// actually cancelled.
    pub fn cancel_job_ids_for_session(
        &self,
        ids: &[String],
        session_id: &str,
    ) -> Result<Vec<String>, StateError> {
        if ids.is_empty() {
            return Ok(Vec::new());
        }
        let now = unix_now();
        let mut cancelled = Vec::new();
        let tx = self.conn.unchecked_transaction()?;
        for id in ids {
            let affected = tx.execute(
                &format!(
                    "UPDATE jobs SET status = 'cancelled', completed_at = ?1
                     WHERE id = ?2
                       AND (status = 'pending' OR (status = 'running' AND session_id = ?3))
                       AND NOT {WITH_SLURM}"
                ),
                rusqlite::params![now, id, session_id],
            )?;
            if affected > 0 {
                cancelled.push(id.clone());
            }
        }
        tx.commit()?;
        Ok(cancelled)
    }

    /// Record that SLURM has ended the job it numbered `submission_id` for
    /// `session_id`: until then no other call lets that session write the end
    /// of the row (#85). SLURM's word is all there is to a cancellation, so the
    /// row then ends here. Any other end is still the session's to judge: it
    /// may retry a failure, or miss an output of a job that succeeded.
    ///
    /// Nothing is done when the row has an end already, or a later submission.
    pub fn end_submission(
        &self,
        job_id: &str,
        submission_id: &str,
        session_id: &str,
        cancelled: bool,
    ) -> Result<bool, StateError> {
        let rows = self.conn.execute(
            "UPDATE jobs SET locked_by = session_id,
                             status = CASE WHEN ?1 THEN 'cancelled' ELSE status END,
                             completed_at = CASE WHEN ?1 THEN ?2 ELSE completed_at END
             WHERE id = ?3 AND executor_submission_id = ?4
               AND status = 'running' AND session_id = ?5",
            rusqlite::params![cancelled, unix_now(), job_id, submission_id, session_id],
        )?;
        Ok(rows > 0)
    }

    /// How many jobs of `run_id` SLURM may still have once the session that
    /// drives it stops: its own, and those an earlier run left that it had not
    /// come to yet. They outlive it, and the next command reads their ends
    /// from SLURM.
    pub fn jobs_with_slurm(&self, session_id: &str, run_id: &str) -> Result<usize, StateError> {
        Ok(self.conn.query_row(
            &format!(
                "SELECT COUNT(*) FROM jobs
                 WHERE {WITH_SLURM}
                   AND ((status = 'running' AND session_id = ?1)
                        OR (status = 'pending' AND run_id = ?2))"
            ),
            [session_id, run_id],
            |row| row.get(0),
        )?)
    }

    /// Return the IDs of the rows this session currently owns as `running`
    /// and may end itself.
    ///
    /// Scoped by `session_id` on purpose: it feeds the paths that end a run
    /// early, which may only terminalize their own claims — a peer's `running`
    /// row belongs to the peer until its own session ends (ADR-012). Those of
    /// [`jobs_with_slurm`](Self::jobs_with_slurm) are not listed.
    pub fn running_job_ids_for_session(&self, session_id: &str) -> Result<Vec<String>, StateError> {
        let mut stmt = self.conn.prepare(&format!(
            "SELECT id FROM jobs
             WHERE status = 'running' AND session_id = ?1 AND NOT {WITH_SLURM}"
        ))?;
        let rows = stmt.query_map([session_id], |row| row.get::<_, String>(0))?;
        let mut ids = Vec::new();
        for row in rows {
            ids.push(row?);
        }
        Ok(ids)
    }

    /// Return IDs of running/pending jobs matching the filters without changing state.
    pub fn cancellable_job_ids(
        &self,
        rule: Option<&str>,
        session_id: Option<&str>,
    ) -> Result<Vec<String>, StateError> {
        let (sql, params) = match (rule, session_id) {
            (Some(r), Some(s)) => (
                "SELECT id FROM jobs WHERE status IN ('running','pending') AND rule_name = ?1 AND session_id = ?2",
                vec![r.to_string(), s.to_string()],
            ),
            (Some(r), None) => (
                "SELECT id FROM jobs WHERE status IN ('running','pending') AND rule_name = ?1",
                vec![r.to_string()],
            ),
            (None, Some(s)) => (
                "SELECT id FROM jobs WHERE status IN ('running','pending') AND session_id = ?1",
                vec![s.to_string()],
            ),
            (None, None) => (
                "SELECT id FROM jobs WHERE status IN ('running','pending')",
                vec![],
            ),
        };
        let mut stmt = self.conn.prepare(sql)?;
        let param_refs: Vec<&dyn rusqlite::types::ToSql> = params
            .iter()
            .map(|s| s as &dyn rusqlite::types::ToSql)
            .collect();
        let rows = stmt.query_map(param_refs.as_slice(), |row| row.get::<_, String>(0))?;
        let mut ids = Vec::new();
        for row in rows {
            ids.push(row?);
        }
        Ok(ids)
    }

    /// Get the current status string for a job, or `None` if not found.
    pub fn job_status(&self, job_id: &str) -> Result<Option<String>, StateError> {
        let mut stmt = self.conn.prepare("SELECT status FROM jobs WHERE id = ?1")?;
        let mut rows = stmt.query(rusqlite::params![job_id])?;
        match rows.next()? {
            Some(row) => Ok(Some(row.get(0)?)),
            None => Ok(None),
        }
    }

    /// Return (started_at, completed_at) timestamps for a job from the `jobs` table.
    pub fn job_timing(&self, job_id: &str) -> Result<(Option<u64>, Option<u64>), StateError> {
        let mut stmt = self
            .conn
            .prepare("SELECT started_at, completed_at FROM jobs WHERE id = ?1")?;
        let mut rows = stmt.query(rusqlite::params![job_id])?;
        match rows.next()? {
            Some(row) => Ok((row.get(0)?, row.get(1)?)),
            None => Ok((None, None)),
        }
    }

    /// Return the IDs of all jobs with the given status.
    pub fn jobs_by_status(&self, status: &str) -> Result<Vec<String>, StateError> {
        let mut stmt = self.conn.prepare("SELECT id FROM jobs WHERE status = ?1")?;
        let rows = stmt.query_map(rusqlite::params![status], |row| row.get(0))?;
        let mut ids = Vec::new();
        for row in rows {
            ids.push(row?);
        }
        Ok(ids)
    }

    /// Aggregate job counts by status.
    pub fn job_counts(&self) -> Result<JobCounts, StateError> {
        let mut counts = JobCounts {
            pending: 0,
            running: 0,
            completed: 0,
            failed: 0,
            skipped: 0,
            cached: 0,
            cancelled: 0,
        };
        let mut stmt = self
            .conn
            .prepare("SELECT status, COUNT(*) FROM jobs GROUP BY status")?;
        let rows = stmt.query_map([], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, usize>(1)?))
        })?;
        for row in rows {
            let (status, count) = row?;
            match status.as_str() {
                "pending" => counts.pending = count,
                "running" => counts.running = count,
                "completed" => counts.completed = count,
                "failed" => counts.failed = count,
                "skipped" => counts.skipped = count,
                "cancelled" => counts.cancelled = count,
                _ => {}
            }
        }
        // Query cached count separately (cached jobs have status='completed').
        counts.cached =
            self.conn
                .query_row("SELECT COUNT(*) FROM jobs WHERE cached = 1", [], |row| {
                    row.get(0)
                })?;
        Ok(counts)
    }

    /// Return the ID of the most recent run, or `None` if no runs exist.
    pub fn latest_run_id(&self) -> Result<Option<String>, StateError> {
        let mut stmt = self
            .conn
            .prepare("SELECT id FROM runs ORDER BY started_at DESC LIMIT 1")?;
        let mut rows = stmt.query([])?;
        match rows.next()? {
            Some(row) => Ok(Some(row.get(0)?)),
            None => Ok(None),
        }
    }

    /// Aggregate job counts by status, scoped to a specific run.
    pub fn job_counts_for_run(&self, run_id: &str) -> Result<JobCounts, StateError> {
        let mut counts = JobCounts {
            pending: 0,
            running: 0,
            completed: 0,
            failed: 0,
            skipped: 0,
            cached: 0,
            cancelled: 0,
        };
        let mut stmt = self
            .conn
            .prepare("SELECT status, COUNT(*) FROM jobs WHERE run_id = ?1 GROUP BY status")?;
        let rows = stmt.query_map(rusqlite::params![run_id], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, usize>(1)?))
        })?;
        for row in rows {
            let (status, count) = row?;
            match status.as_str() {
                "pending" => counts.pending = count,
                "running" => counts.running = count,
                "completed" => counts.completed = count,
                "failed" => counts.failed = count,
                "skipped" => counts.skipped = count,
                "cancelled" => counts.cancelled = count,
                _ => {}
            }
        }
        // Query cached count separately (cached jobs have status='completed').
        counts.cached = self.conn.query_row(
            "SELECT COUNT(*) FROM jobs WHERE run_id = ?1 AND cached = 1",
            rusqlite::params![run_id],
            |row| row.get(0),
        )?;
        Ok(counts)
    }

    /// Return details of running jobs scoped to a specific run.
    pub fn running_jobs_detail_for_run(
        &self,
        run_id: &str,
    ) -> Result<Vec<RunningJobDetail>, StateError> {
        let mut stmt = self.conn.prepare(
            "SELECT id, rule_name, COALESCE(wildcards, '{}'), started_at, locked_by IS ?2
             FROM jobs WHERE status = 'running' AND run_id = ?1",
        )?;
        let rows = stmt.query_map(
            rusqlite::params![run_id, crate::claim::BOUND_FOR_SLURM],
            RunningJobDetail::of_row,
        )?;
        let mut result = Vec::new();
        for row in rows {
            result.push(row?);
        }
        Ok(result)
    }

    /// Return pending jobs with blockers, scoped to a specific run.
    pub fn pending_jobs_with_blockers_for_run(
        &self,
        run_id: &str,
    ) -> Result<Vec<PendingJobDetail>, StateError> {
        let mut stmt = self.conn.prepare(
            "SELECT id, rule_name, COALESCE(wildcards, '{}')
             FROM jobs WHERE status = 'pending' AND run_id = ?1",
        )?;
        let pending: Vec<(String, String, String)> = stmt
            .query_map(rusqlite::params![run_id], |row| {
                Ok((row.get(0)?, row.get(1)?, row.get(2)?))
            })?
            .collect::<Result<Vec<_>, _>>()?;

        let mut blocker_stmt = self.conn.prepare(
            "SELECT j.rule_name
             FROM job_edges e
             JOIN jobs j ON j.id = e.from_job
             WHERE e.to_job = ?1
               AND j.status NOT IN ('completed', 'skipped')",
        )?;

        let mut result = Vec::new();
        for (id, rule_name, wildcards) in pending {
            let waiting_for: Vec<String> = blocker_stmt
                .query_map(rusqlite::params![&id], |row| row.get(0))?
                .collect::<Result<Vec<_>, _>>()?;
            result.push(PendingJobDetail {
                id,
                rule_name,
                wildcards,
                waiting_for,
            });
        }
        Ok(result)
    }

    /// Return per-rule aggregate counts scoped to a specific run.
    pub fn pipeline_stats_for_run(&self, run_id: &str) -> Result<Vec<PipelineStats>, StateError> {
        let mut stmt = self.conn.prepare(
            "SELECT rule_name, status, COUNT(*) FROM jobs WHERE run_id = ?1 GROUP BY rule_name, status",
        )?;
        let rows = stmt.query_map(rusqlite::params![run_id], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, usize>(2)?,
            ))
        })?;

        let mut rules: std::collections::BTreeMap<String, (usize, usize, usize)> =
            std::collections::BTreeMap::new();
        for row in rows {
            let (rule, status, count) = row?;
            let entry = rules.entry(rule).or_insert((0, 0, 0));
            entry.1 += count; // total
            match status.as_str() {
                "completed" | "failed" | "skipped" => entry.0 += count,
                "running" => {
                    entry.2 += count;
                }
                _ => {}
            }
        }
        Ok(rules
            .into_iter()
            .map(|(rule_name, (completed, total, running))| PipelineStats {
                rule_name,
                completed,
                total,
                running,
            })
            .collect())
    }

    /// Return details of running jobs.
    ///
    /// Used by the TUI dashboard to display currently executing jobs.
    pub fn running_jobs_detail(&self) -> Result<Vec<RunningJobDetail>, StateError> {
        let mut stmt = self.conn.prepare(
            "SELECT id, rule_name, COALESCE(wildcards, '{}'), started_at, locked_by IS ?1
             FROM jobs WHERE status = 'running'",
        )?;
        let rows = stmt.query_map([crate::claim::BOUND_FOR_SLURM], RunningJobDetail::of_row)?;
        let mut result = Vec::new();
        for row in rows {
            result.push(row?);
        }
        Ok(result)
    }

    /// Return pending jobs with their unsatisfied upstream dependencies.
    ///
    /// For each pending job, includes the rule names of upstream jobs that are
    /// not yet completed or skipped (i.e., the jobs still blocking this one).
    pub fn pending_jobs_with_blockers(&self) -> Result<Vec<PendingJobDetail>, StateError> {
        // First get all pending jobs.
        let mut stmt = self.conn.prepare(
            "SELECT id, rule_name, COALESCE(wildcards, '{}')
             FROM jobs WHERE status = 'pending'",
        )?;
        let pending: Vec<(String, String, String)> = stmt
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))?
            .collect::<Result<Vec<_>, _>>()?;

        // For each pending job, find unsatisfied upstream dependencies.
        // An edge (from_job, to_job) means from_job is upstream of to_job.
        // We want upstream jobs of each pending job whose status is NOT
        // completed/skipped.
        let mut blocker_stmt = self.conn.prepare(
            "SELECT j.rule_name
             FROM job_edges e
             JOIN jobs j ON j.id = e.from_job
             WHERE e.to_job = ?1
               AND j.status NOT IN ('completed', 'skipped')",
        )?;

        let mut result = Vec::new();
        for (id, rule_name, wildcards) in pending {
            let waiting_for: Vec<String> = blocker_stmt
                .query_map(rusqlite::params![&id], |row| row.get(0))?
                .collect::<Result<Vec<_>, _>>()?;
            result.push(PendingJobDetail {
                id,
                rule_name,
                wildcards,
                waiting_for,
            });
        }
        Ok(result)
    }

    /// Return details of all jobs.
    ///
    /// Used by the dashboard Gantt chart and DAG endpoint.
    pub fn all_jobs_detail(&self) -> Result<Vec<AllJobDetail>, StateError> {
        let mut stmt = self.conn.prepare(
            "SELECT id, rule_name, status, COALESCE(wildcards, '{}'),
                    started_at, completed_at, exit_code
             FROM jobs",
        )?;
        let rows = stmt.query_map([], |row| {
            Ok(AllJobDetail {
                id: row.get(0)?,
                rule_name: row.get(1)?,
                status: row.get(2)?,
                wildcards: row.get(3)?,
                started_at: row.get(4)?,
                completed_at: row.get(5)?,
                exit_code: row.get(6)?,
            })
        })?;
        let mut result = Vec::new();
        for row in rows {
            result.push(row?);
        }
        Ok(result)
    }

    /// Return per-rule aggregate counts for pipeline display.
    pub fn pipeline_stats(&self) -> Result<Vec<PipelineStats>, StateError> {
        let mut stmt = self
            .conn
            .prepare("SELECT rule_name, status, COUNT(*) FROM jobs GROUP BY rule_name, status")?;
        let rows = stmt.query_map([], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, usize>(2)?,
            ))
        })?;

        // Aggregate per rule
        let mut rules: std::collections::BTreeMap<String, (usize, usize, usize)> =
            std::collections::BTreeMap::new();
        for row in rows {
            let (rule, status, count) = row?;
            let entry = rules.entry(rule).or_insert((0, 0, 0));
            entry.1 += count; // total
            match status.as_str() {
                "completed" | "failed" | "skipped" => entry.0 += count, // completed
                "running" => {
                    entry.2 += count; // running
                }
                _ => {} // pending
            }
        }
        Ok(rules
            .into_iter()
            .map(|(rule_name, (completed, total, running))| PipelineStats {
                rule_name,
                completed,
                total,
                running,
            })
            .collect())
    }

    /// Return per-rule aggregate counts with timing data for progress/ETA display.
    pub fn pipeline_stats_with_timing(&self) -> Result<Vec<PipelineStatsWithTiming>, StateError> {
        let mut stmt = self.conn.prepare(
            "SELECT rule_name, status, COUNT(*),
                    COALESCE(SUM(CASE WHEN status = 'completed' AND completed_at IS NOT NULL AND started_at IS NOT NULL
                                     THEN completed_at - started_at ELSE 0 END), 0),
                    COALESCE(SUM(CASE WHEN status = 'completed' AND completed_at IS NOT NULL AND started_at IS NOT NULL
                                     THEN 1 ELSE 0 END), 0),
                    MIN(started_at)
             FROM jobs GROUP BY rule_name, status",
        )?;
        let rows = stmt.query_map([], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, usize>(2)?,
                row.get::<_, u64>(3)?,
                row.get::<_, u64>(4)?,
                row.get::<_, Option<u64>>(5)?,
            ))
        })?;

        // Aggregate per rule: (completed, total, running, pending, failed,
        //                      sum_wall_sec, count_with_wall, earliest_started)
        #[allow(clippy::type_complexity)]
        let mut rules: std::collections::BTreeMap<
            String,
            (usize, usize, usize, usize, usize, u64, u64, Option<u64>),
        > = std::collections::BTreeMap::new();
        for row in rows {
            let (rule, status, count, sum_wall, count_wall, earliest) = row?;
            let entry = rules.entry(rule).or_insert((0, 0, 0, 0, 0, 0, 0, None));
            entry.1 += count; // total
            entry.5 += sum_wall; // sum_wall_sec
            entry.6 += count_wall; // count_with_wall
            match entry.7 {
                None => entry.7 = earliest,
                Some(existing) => {
                    if let Some(e) = earliest
                        && e < existing
                    {
                        entry.7 = Some(e);
                    }
                }
            }
            match status.as_str() {
                "completed" | "skipped" => entry.0 += count,
                "failed" => {
                    entry.0 += count;
                    entry.4 += count;
                }
                "running" => entry.2 += count,
                "pending" => entry.3 += count,
                _ => {}
            }
        }
        Ok(rules
            .into_iter()
            .map(
                |(
                    rule_name,
                    (completed, total, running, pending, failed, sum_wall, count_wall, earliest),
                )| {
                    let avg_ms = sum_wall
                        .checked_mul(1000)
                        .and_then(|v| v.checked_div(count_wall))
                        .unwrap_or(0);
                    PipelineStatsWithTiming {
                        rule_name,
                        completed,
                        total,
                        running,
                        pending,
                        failed,
                        avg_wall_time_ms: avg_ms,
                        earliest_started_at: earliest,
                    }
                },
            )
            .collect())
    }

    // -------------------------------------------------------------------
    // Run & job-history (audit trail)
    // -------------------------------------------------------------------

    /// Begin a new run and return its unique ID.
    ///
    /// A **run** groups all jobs executed by a single `ox run` invocation.
    /// The run is "open" until [`end_run`](Self::end_run) is called.
    pub fn begin_run(
        &self,
        run_id: &str,
        workflow_hash: Option<&ContentHash>,
        job_count: usize,
        note: Option<&str>,
    ) -> Result<(), StateError> {
        self.begin_run_with_metadata(run_id, workflow_hash, job_count, note, &Default::default())
    }

    /// Begin a run with user labels stored atomically with its identity.
    /// Labels describe the invocation and never participate in cache keys.
    pub fn begin_run_with_metadata(
        &self,
        run_id: &str,
        workflow_hash: Option<&ContentHash>,
        job_count: usize,
        note: Option<&str>,
        metadata: &std::collections::BTreeMap<String, String>,
    ) -> Result<(), StateError> {
        let now = unix_now();
        let metadata = serde_json::to_string(metadata).expect("string map is JSON serializable");
        self.conn.execute(
            "INSERT INTO runs (id, started_at, workflow_hash, job_count, note, metadata)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
            rusqlite::params![
                run_id,
                now,
                workflow_hash.map(ContentHash::as_str),
                job_count as i64,
                note,
                metadata
            ],
        )?;
        Ok(())
    }

    /// Finalise an open run with aggregate counts.
    pub fn end_run(
        &self,
        run_id: &str,
        succeeded: usize,
        failed: usize,
        skipped: usize,
    ) -> Result<(), StateError> {
        let now = unix_now();
        self.conn.execute(
            "UPDATE runs SET completed_at = ?1, succeeded = ?2, failed = ?3, skipped = ?4
             WHERE id = ?5",
            rusqlite::params![now, succeeded as i64, failed as i64, skipped as i64, run_id],
        )?;
        Ok(())
    }

    /// Record a single job execution in the append-only audit trail.
    pub fn record_job_history(&self, entry: &JobHistoryEntry) -> Result<(), StateError> {
        self.record_job_history_with_state(entry, None, None, None)
    }

    fn record_job_history_with_state(
        &self,
        entry: &JobHistoryEntry,
        status: Option<&str>,
        cached: Option<bool>,
        submission_id: Option<&str>,
    ) -> Result<(), StateError> {
        self.conn.execute(
            "INSERT INTO job_history
                (run_id, job_id, rule_name, wildcards, input_hashes, output_hashes,
                 params_hash, env_hash, executor, hostname,
                 started_at, completed_at, wall_time_ms, peak_mem_mb, exit_code,
                 reproducibility_class, artifact_provenance_json, cpu_time_ms, node,
                 status, cached, submission_id,
                 alloc_cpus, alloc_gpus, alloc_billing, alloc_ms, executions)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17,
                     ?18, ?19, ?20, ?21, ?22, ?23, ?24, ?25, ?26, ?27)",
            rusqlite::params![
                entry.run_id,
                entry.job_id,
                entry.rule_name,
                entry.wildcards,
                entry.input_hashes,
                entry.output_hashes,
                entry.params_hash,
                entry.env_hash,
                entry.executor,
                entry.hostname,
                entry.started_at,
                entry.completed_at,
                entry.wall_time_ms,
                entry.peak_mem_mb,
                entry.exit_code,
                entry.reproducibility_class,
                entry.artifact_provenance_json,
                entry.cpu_time_ms,
                entry.node,
                status,
                cached,
                submission_id,
                entry.alloc_cpus,
                entry.alloc_gpus,
                entry.alloc_billing,
                entry.alloc_ms,
                entry.executions,
            ],
        )?;
        Ok(())
    }

    /// Persist the cache key each job was keyed on during a run.
    ///
    /// `jobs.cache_key` cannot be filled at registration time: the key is
    /// a function of the input files' contents, and an intermediate
    /// input does not exist yet when the graph is registered.  The run
    /// therefore collects the keys as the cache layer computes them and
    /// writes them here, once, before finalising the history (#12).
    ///
    /// Only rows belonging to `run_id` are touched, so a concurrent peer's
    /// rows are left alone.  Returns the number of rows updated.
    pub fn record_job_cache_keys(
        &self,
        run_id: &str,
        provenance: &std::collections::HashMap<String, JobProvenance>,
    ) -> Result<usize, StateError> {
        let tx = self.conn.unchecked_transaction()?;
        let mut updated = 0;
        {
            let mut stmt =
                tx.prepare("UPDATE jobs SET cache_key = ?1 WHERE id = ?2 AND run_id = ?3")?;
            for (job_id, prov) in provenance {
                let Some(key) = prov.cache_key.as_deref() else {
                    continue;
                };
                updated += stmt.execute(rusqlite::params![key, job_id, run_id])?;
            }
        }
        tx.commit()?;
        Ok(updated)
    }

    /// Finalize audit-trail history from the post-flush jobs table.
    ///
    /// Reads all jobs for `run_id` that reached a terminal state
    /// (completed, failed, skipped, cancelled) and inserts a `job_history` row for
    /// each.  This replaces the former in-memory finalization loop: after
    /// the EventSink (ADR-011 Stage 2 → Stage 3 transition, ex-"state-db
    /// bridge") has been awaited, the jobs table is authoritative and we
    /// can read it directly (hq-9in00).
    ///
    /// `wall_times` maps `job_id → duration_ms` and `peak_memory_bytes`
    /// maps `job_id → bytes`, collected from `Event::JobCompleted` or the
    /// SLURM CLI follow loop. Memory belongs to the finishing attempt, including
    /// an ignored failure reported as completed; failed attempts and cancellations
    /// do not populate the map. Peak bytes are stored as integer MiB rounded up, so a real
    /// sub-MiB observation remains distinguishable from an unmeasured job;
    /// an observed zero remains zero (the SLURM parser treats its uninformative
    /// zero as absent). Benchmark TSV instead renders MiB with two decimals.
    /// `provenance` maps `job_id →`
    /// [`JobProvenance`], the hashes the cache layer computed for the job
    /// during this run; a job the cache layer never keyed (mtime-only
    /// validation, `--no-cache`) is simply absent and its provenance
    /// columns stay `NULL`.  `executor` and `hostname` are constant for
    /// the whole run.
    pub fn finalize_job_history(
        &self,
        run_id: &str,
        executor: &str,
        hostname: &str,
        wall_times: &std::collections::HashMap<String, u64>,
        peak_memory_bytes: &std::collections::HashMap<String, u64>,
        provenance: &std::collections::HashMap<String, JobProvenance>,
    ) -> Result<usize, StateError> {
        self.finalize_job_history_with_executors(
            run_id,
            executor,
            hostname,
            wall_times,
            peak_memory_bytes,
            provenance,
            &std::collections::HashMap::new(),
            &std::collections::HashMap::new(),
            &std::collections::HashMap::new(),
        )
    }

    /// Finalize history using actual job-start executor observations.
    /// Jobs with no observation retain the run executor (e.g. DAG submissions).
    /// `cpu_times_ms` and `nodes` add the executor's CPU time and node for
    /// the jobs that report them.
    ///
    /// A job that already has a history row for `run_id` is left alone, so
    /// finalising again is idempotent: a Ray run's history is written
    /// incrementally by every `ox status` synchronisation and once more by
    /// a following `ox run`, and each job gets exactly one row.
    #[allow(clippy::too_many_arguments)]
    pub fn finalize_job_history_with_executors(
        &self,
        run_id: &str,
        executor: &str,
        hostname: &str,
        wall_times: &std::collections::HashMap<String, u64>,
        peak_memory_bytes: &std::collections::HashMap<String, u64>,
        provenance: &std::collections::HashMap<String, JobProvenance>,
        executors: &std::collections::HashMap<String, String>,
        cpu_times_ms: &std::collections::HashMap<String, u64>,
        nodes: &std::collections::HashMap<String, String>,
    ) -> Result<usize, StateError> {
        let mut usage: std::collections::HashMap<String, JobUsage> =
            std::collections::HashMap::new();
        for (job_id, cpu_time_ms) in cpu_times_ms {
            usage.entry(job_id.clone()).or_default().cpu_time_ms = Some(*cpu_time_ms);
        }
        for (job_id, node) in nodes {
            usage.entry(job_id.clone()).or_default().node = Some(node.clone());
        }
        self.record_unrecorded_history(
            run_id,
            None,
            executor,
            hostname,
            wall_times,
            peak_memory_bytes,
            provenance,
            executors,
            &usage,
        )
    }

    /// Record history for the listed jobs of `run_id` that are terminal and
    /// have no row yet: the jobs a remote-executor synchronisation (Ray task
    /// records) has just terminalised. Unlisted jobs are left to the run's
    /// own finalisation, which holds their cache provenance. Idempotent.
    #[allow(clippy::too_many_arguments)]
    pub fn record_synced_job_history(
        &self,
        run_id: &str,
        job_ids: &[String],
        executor: &str,
        hostname: &str,
        wall_times: &std::collections::HashMap<String, u64>,
        peak_memory_bytes: &std::collections::HashMap<String, u64>,
        usage: &std::collections::HashMap<String, JobUsage>,
    ) -> Result<usize, StateError> {
        self.record_unrecorded_history(
            run_id,
            Some(job_ids),
            executor,
            hostname,
            wall_times,
            peak_memory_bytes,
            &std::collections::HashMap::new(),
            &std::collections::HashMap::new(),
            usage,
        )
    }

    /// Insert a history row for every terminal job of `run_id` (restricted
    /// to `only` when given) that has none yet.
    #[allow(clippy::too_many_arguments)]
    fn record_unrecorded_history(
        &self,
        run_id: &str,
        only: Option<&[String]>,
        executor: &str,
        hostname: &str,
        wall_times: &std::collections::HashMap<String, u64>,
        peak_memory_bytes: &std::collections::HashMap<String, u64>,
        provenance: &std::collections::HashMap<String, JobProvenance>,
        executors: &std::collections::HashMap<String, String>,
        usage: &std::collections::HashMap<String, JobUsage>,
    ) -> Result<usize, StateError> {
        let mut stmt = self.conn.prepare(
            "SELECT id, rule_name, wildcards, status, started_at, completed_at, exit_code,
                    cached, executor_submission_id
             FROM jobs
             WHERE run_id = ?1 AND status IN ('completed', 'failed', 'skipped', 'cancelled')
               AND NOT EXISTS (SELECT 1 FROM job_history h
                               WHERE h.run_id = ?1 AND h.job_id = jobs.id)",
        )?;
        let entries = stmt
            .query_map(rusqlite::params![run_id], |row| {
                let job_id: String = row.get(0)?;
                let status: String = row.get(3)?;
                let stored_exit: Option<i32> = row.get(6)?;
                let exit_code = stored_exit.or(match status.as_str() {
                    "completed" => Some(0),
                    "failed" => Some(1),
                    _ => None,
                });
                let wall_time_ms = wall_times.get(job_id.as_str()).copied();
                let peak_mem_mb = peak_memory_bytes
                    .get(job_id.as_str())
                    .copied()
                    .map(bytes_to_mib_rounded_up);
                let prov = provenance.get(job_id.as_str()).cloned().unwrap_or_default();
                let actual_executor = executors.get(&job_id).map_or(executor, String::as_str);
                let used = usage.get(&job_id).cloned().unwrap_or_default();
                let cached: Option<bool> = row.get(7)?;
                let submission_id: Option<String> = row.get(8)?;
                Ok((
                    JobHistoryEntry {
                        run_id: run_id.to_string(),
                        job_id,
                        rule_name: row.get(1)?,
                        wildcards: row.get(2)?,
                        input_hashes: prov.input_hashes,
                        output_hashes: prov.output_hashes,
                        params_hash: prov.params_hash,
                        env_hash: prov.env_hash,
                        executor: Some(actual_executor.to_string()),
                        hostname: Some(hostname.to_string()),
                        started_at: row.get(4)?,
                        completed_at: row.get(5)?,
                        wall_time_ms,
                        // Store the executor's per-job observation: local cold
                        // children and Ray tasks via wait4, or SLURM CLI steps.
                        // Warm workers and SLURM REST remain unmeasured; work that
                        // escapes the child is outside its observation.
                        peak_mem_mb,
                        cpu_time_ms: used.cpu_time_ms,
                        node: used.node,
                        exit_code,
                        reproducibility_class: prov.reproducibility_class,
                        artifact_provenance_json: prov.artifact_provenance_json,
                        // The hours an allocation used are written with the
                        // row: a second statement could be interrupted
                        // between the two, and nothing asks for them again.
                        alloc_cpus: used.alloc_cpus,
                        alloc_gpus: used.alloc_gpus,
                        alloc_billing: used.alloc_billing,
                        alloc_ms: used.alloc_ms,
                        executions: used.executions,
                    },
                    status,
                    cached,
                    submission_id,
                ))
            })?
            .collect::<Result<Vec<_>, _>>()?;
        let entries: Vec<_> = match only {
            Some(ids) => entries
                .into_iter()
                .filter(|(entry, _, _, _)| ids.contains(&entry.job_id))
                .collect(),
            None => entries,
        };

        let count = entries.len();
        let tx = self.conn.unchecked_transaction()?;
        for (entry, status, cached, submission_id) in &entries {
            self.record_job_history_with_state(
                entry,
                Some(status),
                *cached,
                submission_id.as_deref(),
            )?;
        }
        tx.commit()?;
        Ok(count)
    }

    /// Query the job history for a given run.
    pub fn job_history_for_run(&self, run_id: &str) -> Result<Vec<JobHistoryEntry>, StateError> {
        let mut stmt = self.conn.prepare(
            "SELECT run_id, job_id, rule_name, wildcards, input_hashes, output_hashes,
                    params_hash, env_hash, executor, hostname,
                    started_at, completed_at, wall_time_ms, peak_mem_mb, exit_code,
                    reproducibility_class, artifact_provenance_json, cpu_time_ms, node,
                    alloc_cpus, alloc_gpus, alloc_billing, alloc_ms, executions
             FROM job_history WHERE run_id = ?1
             ORDER BY id",
        )?;
        let rows = stmt.query_map(rusqlite::params![run_id], |row| {
            Ok(JobHistoryEntry {
                run_id: row.get(0)?,
                job_id: row.get(1)?,
                rule_name: row.get(2)?,
                wildcards: row.get(3)?,
                input_hashes: row.get(4)?,
                output_hashes: row.get(5)?,
                params_hash: row.get(6)?,
                env_hash: row.get(7)?,
                executor: row.get(8)?,
                hostname: row.get(9)?,
                started_at: row.get(10)?,
                completed_at: row.get(11)?,
                wall_time_ms: row.get(12)?,
                peak_mem_mb: row.get(13)?,
                exit_code: row.get(14)?,
                reproducibility_class: row.get(15)?,
                artifact_provenance_json: row.get(16)?,
                cpu_time_ms: row.get(17)?,
                node: row.get(18)?,
                alloc_cpus: row.get(19)?,
                alloc_gpus: row.get(20)?,
                alloc_billing: row.get(21)?,
                alloc_ms: row.get(22)?,
                executions: row.get(23)?,
            })
        })?;
        let mut entries = Vec::new();
        for row in rows {
            entries.push(row?);
        }
        Ok(entries)
    }

    /// Record against the history row of `job_id` in `run_id` what SLURM
    /// says the job's allocation used.
    ///
    /// Only figures the row does not have yet are written, so a second
    /// reading adds what was missing and overwrites nothing. The row's
    /// state, exit code and cache verdict are never touched: this completes
    /// an observation, it does not re-decide an outcome. Returns the number
    /// of rows written — zero when the job has no history row yet, which a
    /// later finalisation creates.
    pub fn record_job_usage(
        &self,
        run_id: &str,
        job_id: &str,
        usage: &JobUsage,
    ) -> Result<usize, StateError> {
        Ok(self.conn.execute(
            "UPDATE job_history SET
                 alloc_cpus = COALESCE(alloc_cpus, ?3),
                 alloc_gpus = COALESCE(alloc_gpus, ?4),
                 alloc_billing = COALESCE(alloc_billing, ?5),
                 alloc_ms = COALESCE(alloc_ms, ?6),
                 cpu_time_ms = COALESCE(cpu_time_ms, ?7),
                 node = COALESCE(node, ?8),
                 started_at = COALESCE(started_at, ?9),
                 completed_at = COALESCE(completed_at, ?10),
                 executions = COALESCE(executions, ?11)
             WHERE run_id = ?1 AND job_id = ?2",
            rusqlite::params![
                run_id,
                job_id,
                usage.alloc_cpus,
                usage.alloc_gpus,
                usage.alloc_billing,
                usage.alloc_ms,
                usage.cpu_time_ms,
                usage.node,
                usage.started_at,
                usage.completed_at,
                usage.executions,
            ],
        )?)
    }

    /// Jobs `ox cancel` ended whose accounting was never read.
    ///
    /// Such a job is terminal at once, so no later command asks SLURM about
    /// it again, and the hours it used — it ran until the cancellation — stay
    /// unknown together with its node. The rows are read from history, not
    /// from `jobs`: a later run that submits the same job takes its `jobs`
    /// row over, and the hours of the cancelled attempt belong to the run
    /// that recorded it.
    ///
    /// One reading of accounting takes a row out of this list, because
    /// `alloc_ms` is then known, zero included for a job that never started.
    /// Rows cancelled longer than `max_age_secs` ago are left out: a site
    /// whose accounting never answers must not be asked for ever.
    /// Jobs submitted through `slurmrestd` are left out too, because that
    /// endpoint reports neither the elapsed time nor the allocation.
    pub fn cancelled_submissions_without_usage(
        &self,
        executor: &str,
        max_age_secs: u64,
    ) -> Result<Vec<CancelledSubmission>, StateError> {
        let mut stmt = self.conn.prepare(
            "SELECT h.run_id, h.job_id, h.submission_id
             FROM job_history h JOIN dag_submissions d ON d.run_id = h.run_id
             WHERE h.executor = ?1 AND h.status = 'cancelled'
               AND h.submission_id IS NOT NULL AND h.alloc_ms IS NULL
               AND d.dashboard_address IS NULL
               AND h.completed_at IS NOT NULL AND h.completed_at >= ?2",
        )?;
        let floor = unix_now().saturating_sub(max_age_secs);
        let rows = stmt.query_map(rusqlite::params![executor, floor], |row| {
            Ok(CancelledSubmission {
                run_id: row.get(0)?,
                job_id: row.get(1)?,
                submission_id: row.get(2)?,
            })
        })?;
        rows.collect::<Result<Vec<_>, _>>()
            .map_err(StateError::from)
    }

    /// The hours a run's jobs used on a scheduler that reports allocations.
    ///
    /// Jobs served from the cache used nothing in the run that found them
    /// cached, and are left out. A job adopted by a later run keeps its row
    /// in the run that recorded its end, so each is counted once.
    pub fn run_usage(&self, run_id: &str) -> Result<RunUsage, StateError> {
        // A completed or failed job ran; a cancelled one with a submission
        // was with the scheduler, whether or not it reached a node.
        let answerable = "(status IN ('completed', 'failed')
                          OR (status = 'cancelled' AND submission_id IS NOT NULL))";
        // An allocation of no time used nothing, whatever start accounting
        // prints for it, so it is not a figure that is missing.
        let missing = "(alloc_ms IS NULL
                        OR (alloc_ms > 0 AND alloc_cpus IS NULL AND alloc_gpus IS NULL
                            AND alloc_billing IS NULL))";
        let hours = |column: &str| {
            format!(
                "SUM(CASE WHEN {column} IS NOT NULL AND alloc_ms IS NOT NULL THEN {column} * alloc_ms END)"
            )
        };
        let mut stmt = self.conn.prepare(&format!(
            "SELECT {}, {}, {},
                    COUNT(CASE WHEN {answerable} AND {missing} THEN 1 END)
             FROM job_history
             WHERE run_id = ?1 AND executor = 'slurm' AND NOT COALESCE(cached, 0)",
            hours("alloc_cpus"),
            hours("alloc_gpus"),
            hours("alloc_billing"),
        ))?;
        stmt.query_row(rusqlite::params![run_id], |row| {
            let hours = |index: usize| -> rusqlite::Result<Option<f64>> {
                Ok(row
                    .get::<_, Option<f64>>(index)?
                    .map(|units| units / MS_PER_HOUR))
            };
            Ok(RunUsage {
                cpu_hours: hours(0)?,
                gpu_hours: hours(1)?,
                billing_hours: hours(2)?,
                hours_unknown: row.get(3)?,
            })
        })
        .map_err(StateError::from)
    }

    /// Return per-rule duration statistics for a run, ordered by total wall time descending.
    ///
    /// Only includes rules that have at least one job with a recorded `wall_time_ms`.
    /// Use `limit` to restrict to the N slowest rules.
    pub fn slowest_rules_for_run(
        &self,
        run_id: &str,
        limit: usize,
    ) -> Result<Vec<RuleDurationStat>, StateError> {
        let mut stmt = self.conn.prepare(
            "SELECT rule_name,
                    SUM(wall_time_ms) AS total_ms,
                    MAX(wall_time_ms) AS max_ms,
                    COUNT(*) AS job_count
             FROM job_history
             WHERE run_id = ?1 AND wall_time_ms IS NOT NULL
             GROUP BY rule_name
             ORDER BY total_ms DESC
             LIMIT ?2",
        )?;
        let rows = stmt.query_map(rusqlite::params![run_id, limit as i64], |row| {
            Ok(RuleDurationStat {
                rule_name: row.get(0)?,
                total_ms: row.get(1)?,
                max_ms: row.get(2)?,
                job_count: row.get(3)?,
            })
        })?;
        let mut stats = Vec::new();
        for row in rows {
            stats.push(row?);
        }
        Ok(stats)
    }

    /// List all runs, most recent first.
    pub fn list_runs(&self) -> Result<Vec<RunRecord>, StateError> {
        let mut stmt = self.conn.prepare(
            "SELECT id, started_at, completed_at, note, workflow_hash,
                    job_count, succeeded, failed, skipped, metadata
             FROM runs ORDER BY started_at DESC",
        )?;
        let rows = stmt.query_map([], |row| {
            Ok(RunRecord {
                id: row.get(0)?,
                started_at: row.get(1)?,
                completed_at: row.get(2)?,
                note: row.get(3)?,
                workflow_hash: row
                    .get::<_, Option<String>>(4)?
                    .and_then(|h| ContentHash::from_hex(h).ok()),
                job_count: row.get(5)?,
                succeeded: row.get(6)?,
                failed: row.get(7)?,
                skipped: row.get(8)?,
                metadata: serde_json::from_str(&row.get::<_, String>(9)?).map_err(|e| {
                    rusqlite::Error::FromSqlConversionFailure(
                        9,
                        rusqlite::types::Type::Text,
                        Box::new(e),
                    )
                })?,
            })
        })?;
        let mut records = Vec::new();
        for row in rows {
            records.push(row?);
        }
        Ok(records)
    }

    /// Return the log_path and status for a specific job, or `None` if not found.
    pub fn job_log_info(&self, job_id: &str) -> Result<Option<JobLogInfo>, StateError> {
        let mut stmt = self
            .conn
            .prepare("SELECT log_path, status FROM jobs WHERE id = ?1")?;
        let mut rows = stmt.query(rusqlite::params![job_id])?;
        match rows.next()? {
            Some(row) => Ok(Some(JobLogInfo {
                log_path: row.get(0)?,
                status: row.get(1)?,
            })),
            None => Ok(None),
        }
    }

    /// Return all jobs matching optional filters, with their log_path and status.
    pub fn jobs_with_logs(
        &self,
        rule: Option<&str>,
        failed_only: bool,
    ) -> Result<Vec<JobWithLog>, StateError> {
        let mut result = Vec::new();

        let extract = |row: &rusqlite::Row| -> rusqlite::Result<JobWithLog> {
            Ok(JobWithLog {
                id: row.get(0)?,
                rule_name: row.get(1)?,
                status: row.get(2)?,
                log_path: row.get(3)?,
            })
        };

        match (rule, failed_only) {
            (Some(r), true) => {
                let mut stmt = self.conn.prepare(
                    "SELECT id, rule_name, status, log_path FROM jobs \
                     WHERE rule_name = ?1 AND status = 'failed' ORDER BY id",
                )?;
                let rows = stmt.query_map(rusqlite::params![r], extract)?;
                for row in rows {
                    result.push(row?);
                }
            }
            (Some(r), false) => {
                let mut stmt = self.conn.prepare(
                    "SELECT id, rule_name, status, log_path FROM jobs \
                     WHERE rule_name = ?1 ORDER BY id",
                )?;
                let rows = stmt.query_map(rusqlite::params![r], extract)?;
                for row in rows {
                    result.push(row?);
                }
            }
            (None, true) => {
                let mut stmt = self.conn.prepare(
                    "SELECT id, rule_name, status, log_path FROM jobs \
                     WHERE status = 'failed' ORDER BY id",
                )?;
                let rows = stmt.query_map([], extract)?;
                for row in rows {
                    result.push(row?);
                }
            }
            (None, false) => {
                let mut stmt = self
                    .conn
                    .prepare("SELECT id, rule_name, status, log_path FROM jobs ORDER BY id")?;
                let rows = stmt.query_map([], extract)?;
                for row in rows {
                    result.push(row?);
                }
            }
        }

        Ok(result)
    }

    /// Clear ephemeral execution state (jobs and sessions tables) while
    /// preserving the audit trail (runs and job_history).
    ///
    /// This is used by `ox clean` to reset the build state without losing
    /// historical records.
    pub fn clear_execution_state(&self) -> Result<(), StateError> {
        self.conn.execute_batch(
            "BEGIN;
             DELETE FROM jobs;
             DELETE FROM sessions;
             COMMIT;",
        )?;
        Ok(())
    }

    // -------------------------------------------------------------------
    // Snapshot operations
    // -------------------------------------------------------------------

    /// Create a named snapshot of current workflow state.
    ///
    /// Captures all jobs and their statuses at the current moment.
    /// Returns an error if a snapshot with the same name already exists.
    pub fn create_snapshot(
        &self,
        name: &str,
        workflow_hash: Option<&ContentHash>,
        description: Option<&str>,
    ) -> Result<(), StateError> {
        let now = unix_now();
        let tx = self.conn.unchecked_transaction()?;

        tx.execute(
            "INSERT INTO snapshots (name, created_at, workflow_hash, description)
             VALUES (?1, ?2, ?3, ?4)",
            rusqlite::params![
                name,
                now,
                workflow_hash.map(ContentHash::as_str),
                description
            ],
        )?;

        tx.execute(
            "INSERT INTO snapshot_jobs (snapshot_name, job_id, rule_name, status, cache_key, output_hashes)
             SELECT ?1, id, rule_name, status, cache_key, output_hashes FROM jobs",
            rusqlite::params![name],
        )?;

        tx.commit()?;
        Ok(())
    }

    /// List all snapshots, most recent first.
    pub fn list_snapshots(&self) -> Result<Vec<SnapshotRecord>, StateError> {
        let mut stmt = self.conn.prepare(
            "SELECT s.name, s.created_at, s.workflow_hash, s.description,
                    (SELECT COUNT(*) FROM snapshot_jobs WHERE snapshot_name = s.name)
             FROM snapshots s
             ORDER BY s.created_at DESC",
        )?;
        let rows = stmt.query_map([], |row| {
            Ok(SnapshotRecord {
                name: row.get(0)?,
                created_at: row.get(1)?,
                workflow_hash: row
                    .get::<_, Option<String>>(2)?
                    .and_then(|h| ContentHash::from_hex(h).ok()),
                description: row.get(3)?,
                job_count: row.get::<_, usize>(4)?,
            })
        })?;
        let mut records = Vec::new();
        for row in rows {
            records.push(row?);
        }
        Ok(records)
    }

    /// Get the jobs captured in a snapshot.
    pub fn snapshot_jobs(&self, name: &str) -> Result<Vec<SnapshotJobEntry>, StateError> {
        let mut stmt = self.conn.prepare(
            "SELECT job_id, rule_name, status, cache_key, output_hashes
             FROM snapshot_jobs WHERE snapshot_name = ?1
             ORDER BY job_id",
        )?;
        let rows = stmt.query_map(rusqlite::params![name], |row| {
            Ok(SnapshotJobEntry {
                job_id: row.get(0)?,
                rule_name: row.get(1)?,
                status: row.get(2)?,
                cache_key: row.get(3)?,
                output_hashes: row.get(4)?,
            })
        })?;
        let mut entries = Vec::new();
        for row in rows {
            entries.push(row?);
        }
        Ok(entries)
    }

    /// Get a single snapshot by name.
    pub fn get_snapshot(&self, name: &str) -> Result<Option<SnapshotRecord>, StateError> {
        let mut stmt = self.conn.prepare(
            "SELECT s.name, s.created_at, s.workflow_hash, s.description,
                    (SELECT COUNT(*) FROM snapshot_jobs WHERE snapshot_name = s.name)
             FROM snapshots s WHERE s.name = ?1",
        )?;
        let mut rows = stmt.query(rusqlite::params![name])?;
        match rows.next()? {
            Some(row) => Ok(Some(SnapshotRecord {
                name: row.get(0)?,
                created_at: row.get(1)?,
                workflow_hash: row
                    .get::<_, Option<String>>(2)?
                    .and_then(|h| ContentHash::from_hex(h).ok()),
                description: row.get(3)?,
                job_count: row.get::<_, usize>(4)?,
            })),
            None => Ok(None),
        }
    }

    /// Get the current live jobs in the same format as `snapshot_jobs`.
    ///
    /// This allows comparing a snapshot against the current state.
    pub fn current_jobs(&self) -> Result<Vec<SnapshotJobEntry>, StateError> {
        let mut stmt = self.conn.prepare(
            "SELECT id, rule_name, status, cache_key, output_hashes
             FROM jobs ORDER BY id",
        )?;
        let rows = stmt.query_map([], |row| {
            Ok(SnapshotJobEntry {
                job_id: row.get(0)?,
                rule_name: row.get(1)?,
                status: row.get(2)?,
                cache_key: row.get(3)?,
                output_hashes: row.get(4)?,
            })
        })?;
        let mut entries = Vec::new();
        for row in rows {
            entries.push(row?);
        }
        Ok(entries)
    }

    /// Count the current live jobs.
    pub fn current_job_count(&self) -> Result<usize, StateError> {
        let count: usize = self
            .conn
            .query_row("SELECT COUNT(*) FROM jobs", [], |row| row.get(0))?;
        Ok(count)
    }

    /// Delete a snapshot and its associated job entries.
    pub fn delete_snapshot(&self, name: &str) -> Result<bool, StateError> {
        let deleted = self.conn.execute(
            "DELETE FROM snapshots WHERE name = ?1",
            rusqlite::params![name],
        )?;
        Ok(deleted > 0)
    }

    /// Provide read access to the underlying connection.
    ///
    /// Visibility is `pub(crate)` by design: external consumers interact
    /// through typed methods on [`StateDb`], while crate-internal modules
    /// (e.g. `session`) need the raw [`Connection`] for ad-hoc queries and
    /// [`Connection::unchecked_transaction`] calls.  Keeping this accessor
    /// crate-private prevents downstream code from depending on the SQLite
    /// schema, preserving our freedom to evolve it without breaking changes.
    pub(crate) fn conn(&self) -> &Connection {
        &self.conn
    }

    // -----------------------------------------------------------------
    // Gate operations
    // -----------------------------------------------------------------

    /// Register the gate `name` as pending for `run_id` unless a record for
    /// that `(name, run_id)` already exists.
    ///
    /// Returns `Some(id)` when a new pending record was inserted and `None`
    /// when the gate was already registered for this run (whatever its
    /// status).  This is the idempotent primitive behind
    /// [`GateCheck::register_gate`](ox_core::traits::gate::GateCheck::register_gate):
    /// the scheduler may call it on every poll.
    pub fn register_gate(
        &self,
        name: &str,
        run_id: Option<&str>,
    ) -> Result<Option<i64>, StateError> {
        if self.gate_status(name, run_id)?.is_some() {
            return Ok(None);
        }
        let now = unix_now();
        self.conn.execute(
            "INSERT INTO gates (name, run_id, status, created_at) VALUES (?1, ?2, 'pending', ?3)",
            rusqlite::params![name, run_id, now],
        )?;
        Ok(Some(self.conn.last_insert_rowid()))
    }

    /// Status (`pending`, `approved`, `rejected`) of the gate `name` for
    /// `run_id`, or `None` when the gate was never registered for that run.
    pub fn gate_status(
        &self,
        name: &str,
        run_id: Option<&str>,
    ) -> Result<Option<String>, StateError> {
        let mut stmt = self.conn.prepare(
            "SELECT status FROM gates WHERE name = ?1 AND run_id IS ?2 ORDER BY id DESC LIMIT 1",
        )?;
        let mut rows = stmt.query(rusqlite::params![name, run_id])?;
        match rows.next()? {
            Some(row) => Ok(Some(row.get(0)?)),
            None => Ok(None),
        }
    }

    /// List all gates (every run, every status), oldest first.
    pub fn list_gates(&self) -> Result<Vec<GateRecord>, StateError> {
        let mut stmt = self.conn.prepare(
            "SELECT id, name, run_id, rule_name, job_id, status, created_at, decided_at, decided_by, reason FROM gates ORDER BY id",
        )?;
        let gates = stmt
            .query_map([], |row| {
                Ok(GateRecord {
                    id: row.get(0)?,
                    name: row.get(1)?,
                    run_id: row.get(2)?,
                    rule_name: row.get(3)?,
                    job_id: row.get(4)?,
                    status: row.get(5)?,
                    created_at: row.get(6)?,
                    decided_at: row.get(7)?,
                    decided_by: row.get(8)?,
                    reason: row.get(9)?,
                })
            })?
            .collect::<Result<Vec<_>, _>>()?;
        Ok(gates)
    }

    /// Resolve a gate given on the command line to the id of a **pending**
    /// record.
    ///
    /// `gate` is first matched against gate names: if exactly one pending
    /// gate has that name its id is returned; several pending gates with
    /// that name (two runs waiting on the same gate) is an error listing
    /// their ids so the caller can disambiguate numerically.  When no
    /// pending gate has that name and `gate` parses as an integer, it is
    /// taken as a gate id.
    pub fn resolve_pending_gate(&self, gate: &str) -> Result<i64, StateError> {
        let pending: Vec<GateRecord> = self
            .list_gates()?
            .into_iter()
            .filter(|g| g.status == "pending")
            .collect();
        let by_name: Vec<&GateRecord> = pending.iter().filter(|g| g.name == gate).collect();
        match by_name.as_slice() {
            [one] => return Ok(one.id),
            [] => {}
            many => {
                let ids: Vec<String> = many.iter().map(|g| g.id.to_string()).collect();
                return Err(StateError::Gate(format!(
                    "{} pending gates are named '{gate}' (ids {}); approve or reject by id",
                    many.len(),
                    ids.join(", ")
                )));
            }
        }
        if let Ok(id) = gate.parse::<i64>() {
            if pending.iter().any(|g| g.id == id) {
                return Ok(id);
            }
            return Err(StateError::Gate(format!("no pending gate with id {id}")));
        }
        Err(StateError::Gate(format!("no pending gate named '{gate}'")))
    }

    /// Approve a pending gate by id.
    pub fn approve_gate(
        &self,
        gate_id: i64,
        approver: &str,
        reason: &str,
    ) -> Result<(), StateError> {
        self.decide_gate(gate_id, "approved", approver, reason)
    }

    /// Reject a pending gate by id.
    pub fn reject_gate(
        &self,
        gate_id: i64,
        approver: &str,
        reason: &str,
    ) -> Result<(), StateError> {
        self.decide_gate(gate_id, "rejected", approver, reason)
    }

    fn decide_gate(
        &self,
        gate_id: i64,
        status: &str,
        approver: &str,
        reason: &str,
    ) -> Result<(), StateError> {
        let now = unix_now();
        let updated = self.conn.execute(
            "UPDATE gates SET status = ?1, decided_at = ?2, decided_by = ?3, reason = ?4 WHERE id = ?5 AND status = 'pending'",
            rusqlite::params![status, now, approver, reason, gate_id],
        )?;
        if updated == 0 {
            return Err(StateError::Gate(format!(
                "no pending gate with id {gate_id}"
            )));
        }
        Ok(())
    }

    // -------------------------------------------------------------------
    // Job edges (DAG visualization)
    // -------------------------------------------------------------------

    /// Register the dependency edges of one graph: what each of its jobs
    /// waits for, and what `ox cancel` must cascade to.
    ///
    /// Each tuple is `(from_job, to_job)` where `from_job` is upstream of
    /// `to_job`. `job_ids` is every job of the graph being registered: the
    /// edges *into* those jobs are replaced, so a dependency the workflow no
    /// longer has stops being one. Edges into any other job are left alone —
    /// two graphs of one project are registered separately and neither owns
    /// the other's edges.
    pub fn register_edges(
        &self,
        job_ids: &[String],
        edges: &[(String, String)],
    ) -> Result<(), StateError> {
        let tx = self.conn.unchecked_transaction()?;
        {
            let mut clear = tx.prepare("DELETE FROM job_edges WHERE to_job = ?1")?;
            for job in job_ids {
                clear.execute(rusqlite::params![job])?;
            }
            let mut stmt = tx.prepare(
                "INSERT OR IGNORE INTO job_edges (from_job, to_job, edge_type)
                 VALUES (?1, ?2, 'dependency')",
            )?;
            for (from, to) in edges {
                stmt.execute(rusqlite::params![from, to])?;
            }
        }
        tx.commit()?;
        Ok(())
    }

    /// Record a DAG-level submission to a remote executor.
    pub fn record_dag_submission(
        &self,
        run_id: &str,
        executor: &str,
        dashboard_address: Option<&str>,
        total_jobs: usize,
    ) -> Result<(), StateError> {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();
        self.conn.execute(
            "INSERT OR REPLACE INTO dag_submissions (run_id, executor, dashboard_address, total_jobs, submitted_at)
             VALUES (?1, ?2, ?3, ?4, ?5)",
            rusqlite::params![run_id, executor, dashboard_address, total_jobs as i64, now as i64],
        )?;
        Ok(())
    }

    /// Set the executor-specific submission ID for a job (e.g., Ray submission ID).
    pub fn set_executor_submission_id(
        &self,
        job_id: &str,
        submission_id: &str,
    ) -> Result<(), StateError> {
        self.conn.execute(
            "UPDATE jobs SET executor_submission_id = ?1 WHERE id = ?2",
            rusqlite::params![submission_id, job_id],
        )?;
        Ok(())
    }

    /// Record that a remote executor accepted a job, and where that job logs.
    pub fn record_submission(
        &self,
        job_id: &str,
        submission_id: &str,
        log_path: &str,
    ) -> Result<(), StateError> {
        self.conn.execute(
            "UPDATE jobs SET executor_submission_id = ?1, log_path = ?2 WHERE id = ?3",
            rusqlite::params![submission_id, log_path, job_id],
        )?;
        Ok(())
    }

    /// What a job's row holds of a submission whose end is not written yet:
    /// `(submission_id, log_path)`, or nothing.
    ///
    /// This is what a run takes a job over by. A number left on a row whose
    /// end is already written belongs to that attempt: the job is submitted
    /// again, and the new number replaces it (#85).
    pub fn open_submission(
        &self,
        job_id: &str,
    ) -> Result<Option<(String, Option<String>)>, StateError> {
        let row = self
            .conn
            .query_row(
                "SELECT executor_submission_id, log_path FROM jobs
                 WHERE id = ?1 AND executor_submission_id IS NOT NULL
                   AND status IN ('pending', 'running')",
                rusqlite::params![job_id],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()?;
        Ok(row)
    }

    /// Say where a job's log is now, the submission ID unchanged.
    ///
    /// A run the scheduler drives copies the log out of the job's directory
    /// and removes it; `ox logs` and `ox status` read the recorded path, so
    /// it has to follow (#85).
    pub fn relocate_log(&self, job_id: &str, log_path: &str) -> Result<(), StateError> {
        self.conn.execute(
            "UPDATE jobs SET log_path = ?1 WHERE id = ?2",
            rusqlite::params![log_path, job_id],
        )?;
        Ok(())
    }

    /// Record the submissions of one `sbatch`, in one transaction.
    ///
    /// A job array is one submission of many jobs: either `state.db` holds
    /// every task of it or none, so that an `ox` stopped while it wrote
    /// cannot leave tasks it does not know, which the next run would submit
    /// again beside the ones already queued (#75).
    ///
    /// The row of a job may have been ended while `sbatch` had it: a run
    /// interrupted at that moment calls the job cancelled, and the failure of
    /// its last attempt may only be written now. SLURM took the job all the
    /// same, so its row is open again until SLURM says that it ended (#85).
    ///
    /// Every job must have a row, and with `session_id` one that session holds:
    /// it may have been stopped for so long that another took the job over.
    /// Nothing is recorded otherwise, and the caller has a job at SLURM that
    /// nothing names.
    pub fn record_submissions(
        &self,
        submissions: &[(String, String, String)],
        session_id: Option<&str>,
    ) -> Result<(), StateError> {
        let tx = self.conn.unchecked_transaction()?;
        {
            let reopened = "status IN ('cancelled', 'failed') AND locked_by IS 'slurm'";
            let mut statement = tx.prepare(&format!(
                "UPDATE jobs SET executor_submission_id = ?1, log_path = ?2, locked_by = 'slurm',
                                 status = CASE WHEN {reopened} THEN 'running' ELSE status END,
                                 completed_at = CASE WHEN {reopened} THEN NULL ELSE completed_at END,
                                 exit_code = CASE WHEN {reopened} THEN NULL ELSE exit_code END
                 WHERE id = ?3 AND (?4 IS NULL OR session_id = ?4)"
            ))?;
            for (job_id, submission_id, log_path) in submissions {
                let rows = statement.execute(rusqlite::params![
                    submission_id,
                    log_path,
                    job_id,
                    session_id
                ])?;
                if rows == 0 {
                    return Err(StateError::NotHeld(job_id.clone()));
                }
            }
        }
        tx.commit()?;
        Ok(())
    }

    /// The status of a job's row, and the session that holds it. `None` when
    /// the job has no row.
    pub fn job_holder(&self, job_id: &str) -> Result<Option<(String, Option<String>)>, StateError> {
        Ok(self
            .conn
            .query_row(
                "SELECT status, session_id FROM jobs WHERE id = ?1",
                [job_id],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()?)
    }

    /// Say that SLURM has the jobs of these `pending` rows, as it has just
    /// answered. A version that did not keep it on the row may have submitted
    /// them (#85).
    pub fn mark_with_slurm(&self, job_ids: &[String]) -> Result<(), StateError> {
        let tx = self.conn.unchecked_transaction()?;
        for job_id in job_ids {
            tx.execute(
                "UPDATE jobs SET locked_by = 'slurm'
                 WHERE id = ?1 AND status = 'pending' AND executor_submission_id IS NOT NULL",
                [job_id],
            )?;
        }
        tx.commit()?;
        Ok(())
    }

    /// Record how submissions ended, in one transaction. Returns, for each one
    /// this call recorded, the run its job belongs to by now.
    ///
    /// Any process may do so: the executor is the authority, and the session
    /// that submitted the job is usually gone. A row is left alone when its
    /// end is already known, and when the job has since been submitted again.
    pub fn settle_submissions(
        &self,
        ends: &[SubmissionEnd],
    ) -> Result<Vec<Option<String>>, StateError> {
        let tx = self.conn.unchecked_transaction()?;
        let mut runs = Vec::with_capacity(ends.len());
        {
            let mut stmt = tx.prepare(
                "UPDATE jobs SET status = ?1, exit_code = ?2, started_at = ?3, completed_at = ?4,
                                 session_id = NULL, locked_by = NULL
                 WHERE id = ?5 AND executor_submission_id = ?6
                   AND status IN ('pending', 'running')
                 RETURNING run_id",
            )?;
            for end in ends {
                let (status, exit_code) = match end.outcome {
                    SubmissionOutcome::Completed => ("completed", Some(0)),
                    SubmissionOutcome::Failed { exit_code } => ("failed", Some(exit_code)),
                    SubmissionOutcome::Cancelled => ("cancelled", None),
                };
                let run = stmt
                    .query_map(
                        rusqlite::params![
                            status,
                            exit_code,
                            end.started_at,
                            end.ended_at.unwrap_or_else(unix_now),
                            end.job_id,
                            end.submission_id,
                        ],
                        |row| row.get(0),
                    )?
                    .collect::<Result<Vec<String>, _>>()?
                    .pop();
                runs.push(run);
            }
        }
        tx.commit()?;
        Ok(runs)
    }

    /// Close the open runs submitted to `executor` whose jobs have all ended,
    /// and return them. No process waits for the jobs of a detached run, so
    /// the first command that finds them all ended closes it.
    ///
    /// Jobs that an interrupted submission left out keep their run open until
    /// a later run takes them over. Counts come from job history, because a
    /// job's row moves to the last run that needs it. Of concurrent callers,
    /// one gets each run.
    ///
    /// A run a live session still holds a row of is left open whatever SLURM
    /// says about its jobs: that session is the `ox` driving the run, and it
    /// writes the run's end itself (#85). `session_id` is the caller's own,
    /// which drives none of the earlier runs. Nothing else tells it apart from
    /// theirs when both began in the same second.
    pub fn close_finished_submissions(
        &self,
        executor: &str,
        session_id: Option<&str>,
    ) -> Result<Vec<ClosedRun>, StateError> {
        let cutoff = unix_now().saturating_sub(crate::effective::lease_secs_from_env());
        let open: Vec<(String, u64)> = {
            let mut stmt = self.conn.prepare(&format!(
                "SELECT r.id, r.started_at
                 FROM runs r JOIN dag_submissions d ON d.run_id = r.id
                 WHERE d.executor = ?1 AND r.completed_at IS NULL
                   AND NOT EXISTS (SELECT 1 FROM jobs j
                                   WHERE j.run_id = r.id
                                     AND j.status IN ('pending', 'running'))
                   AND NOT EXISTS (SELECT 1 FROM jobs j JOIN sessions s ON s.id = j.session_id
                                   WHERE j.run_id = r.id AND s.status = 'active'
                                     AND s.heartbeat_at > {cutoff})
                   -- A run without rows has lost them to a later run, except
                   -- the latest, which may be about to register its own, and
                   -- one whose `ox` may be alive: a session no younger than it.
                   AND (EXISTS (SELECT 1 FROM jobs j WHERE j.run_id = r.id)
                        OR (r.rowid < (SELECT MAX(rowid) FROM runs)
                            AND NOT EXISTS (SELECT 1 FROM sessions s
                                            WHERE s.status = 'active'
                                              AND s.id IS NOT ?2
                                              AND s.heartbeat_at > {cutoff}
                                              AND s.started_at <= r.started_at)))",
            ))?;
            let rows = stmt.query_map(rusqlite::params![executor, session_id], |row| {
                Ok((row.get(0)?, row.get(1)?))
            })?;
            rows.collect::<Result<_, _>>()?
        };
        let none = std::collections::HashMap::new();
        let mut closed = Vec::new();
        for (run_id, started_at) in open {
            // Jobs that `ox cancel` ended have no history yet.
            self.finalize_job_history(
                &run_id,
                executor,
                crate::host::hostname(),
                &none,
                &none,
                &std::collections::HashMap::new(),
            )?;
            let (mut run, ended_at) = self.conn.query_row(
                "SELECT COUNT(*),
                        COUNT(CASE WHEN status = 'completed' AND NOT COALESCE(cached, 0) THEN 1 END),
                        COUNT(CASE WHEN status = 'failed' THEN 1 END),
                        COUNT(CASE WHEN status = 'skipped' OR COALESCE(cached, 0) THEN 1 END),
                        COUNT(CASE WHEN status = 'cancelled' THEN 1 END),
                        MAX(completed_at)
                 FROM job_history WHERE run_id = ?1",
                [&run_id],
                |row| {
                    Ok((
                        ClosedRun {
                            run_id: run_id.clone(),
                            total: row.get(0)?,
                            succeeded: row.get(1)?,
                            failed: row.get(2)?,
                            skipped: row.get(3)?,
                            cancelled: row.get(4)?,
                            duration_ms: 0,
                        },
                        row.get::<_, Option<u64>>(5)?,
                    ))
                },
            )?;
            let ended_at = ended_at.unwrap_or_else(unix_now).max(started_at);
            run.duration_ms = (ended_at - started_at) * 1000;
            let updated = self.conn.execute(
                "UPDATE runs SET completed_at = ?1, succeeded = ?2, failed = ?3, skipped = ?4
                 WHERE id = ?5 AND completed_at IS NULL",
                rusqlite::params![ended_at, run.succeeded, run.failed, run.skipped, run_id],
            )?;
            if updated > 0 {
                closed.push(run);
            }
        }
        Ok(closed)
    }

    /// Current job IDs belonging to a run (excludes rows replaced by later runs).
    pub fn job_ids_for_run(&self, run_id: &str) -> Result<Vec<String>, StateError> {
        let mut stmt = self.conn.prepare("SELECT id FROM jobs WHERE run_id = ?1")?;
        let rows = stmt.query_map([run_id], |row| row.get(0))?;
        rows.collect::<Result<Vec<_>, _>>()
            .map_err(StateError::from)
    }

    /// Read remote submission metadata for current job rows, scoped to their run.
    pub fn remote_job_submissions(&self) -> Result<Vec<RemoteJobSubmission>, StateError> {
        let mut stmt = self.conn.prepare(
            "SELECT j.id, j.run_id, d.executor, d.dashboard_address, j.executor_submission_id,
                    j.status, j.log_path, s.status, s.heartbeat_at
             FROM jobs j JOIN dag_submissions d ON j.run_id = d.run_id
             LEFT JOIN sessions s ON s.id = j.session_id
             WHERE j.executor_submission_id IS NOT NULL",
        )?;
        let rows = stmt.query_map([], |row| {
            Ok(RemoteJobSubmission {
                job_id: row.get(0)?,
                run_id: row.get(1)?,
                executor: row.get(2)?,
                address: row.get(3)?,
                submission_id: row.get(4)?,
                status: row.get(5)?,
                log_path: row.get(6)?,
                owner: row.get::<_, Option<String>>(7)?.zip(row.get(8)?),
            })
        })?;
        rows.collect::<Result<Vec<_>, _>>()
            .map_err(StateError::from)
    }

    /// Query the most recent DAG submission. Returns `(run_id, executor, dashboard_address)`.
    pub fn latest_dag_submission(
        &self,
    ) -> Result<Option<(String, String, Option<String>)>, StateError> {
        let mut stmt = self.conn.prepare(
            "SELECT run_id, executor, dashboard_address FROM dag_submissions ORDER BY submitted_at DESC LIMIT 1",
        )?;
        let mut rows = stmt.query_map([], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, Option<String>>(2)?,
            ))
        })?;
        match rows.next() {
            Some(Ok(row)) => Ok(Some(row)),
            Some(Err(e)) => Err(StateError::from(e)),
            None => Ok(None),
        }
    }

    /// Query the DAG submission for a specific run. Returns `(executor, dashboard_address)`.
    pub fn dag_submission_for_run(
        &self,
        run_id: &str,
    ) -> Result<Option<(String, Option<String>)>, StateError> {
        let mut stmt = self
            .conn
            .prepare("SELECT executor, dashboard_address FROM dag_submissions WHERE run_id = ?1")?;
        let mut rows = stmt.query_map(rusqlite::params![run_id], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, Option<String>>(1)?))
        })?;
        match rows.next() {
            Some(Ok(row)) => Ok(Some(row)),
            Some(Err(e)) => Err(StateError::from(e)),
            None => Ok(None),
        }
    }

    /// Query all job-to-job edges. Returns `(from_job, to_job)` pairs.
    pub fn job_edges(&self) -> Result<Vec<(String, String)>, StateError> {
        let mut stmt = self
            .conn
            .prepare("SELECT from_job, to_job FROM job_edges")?;
        let rows = stmt.query_map([], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
        })?;
        let mut edges = Vec::new();
        for row in rows {
            edges.push(row?);
        }
        Ok(edges)
    }

    // -------------------------------------------------------------------
    // OX-6 invariant — Exactly-once Terminal
    // -------------------------------------------------------------------

    /// Return every job_id that holds more than one terminal status row.
    ///
    /// Defends the OX-6 invariant:
    /// each job must reach at most one terminal status per run. The
    /// `jobs` table's CHECK constraint and PRIMARY KEY make duplicates
    /// structurally impossible there, but the `job_history` audit trail
    /// is append-only and could accidentally record a second terminal
    /// row for the same `(run_id, job_id)` after a regression in the
    /// EventSink. This helper exposes the canonical SQL query that
    /// integration tests use to assert the invariant after exercising
    /// the Ledger.
    ///
    /// Returns the list of `(run_id, job_id, count)` triples for which
    /// `count > 1` — i.e., a violation. An empty vector means the
    /// invariant holds.
    ///
    /// Restored in task-20260527-0bb8 — was unintentionally removed
    /// alongside other vocabulary edits in commit aea7509 while the
    /// integration test that depends on it (`exactly_once_terminal.rs`)
    /// was still in tree; only `--lib` tests were run as the gate so
    /// the regression was not caught.
    pub fn terminal_status_violations(&self) -> Result<Vec<(String, String, i64)>, StateError> {
        let mut stmt = self.conn.prepare(
            "SELECT run_id, job_id, COUNT(*) AS n
             FROM job_history
             GROUP BY run_id, job_id
             HAVING n > 1
             ORDER BY run_id, job_id",
        )?;
        let rows = stmt.query_map([], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, i64>(2)?,
            ))
        })?;
        let mut violations = Vec::new();
        for row in rows {
            violations.push(row?);
        }
        Ok(violations)
    }
}

// ---------------------------------------------------------------------------
// StateBackend implementation
// ---------------------------------------------------------------------------

impl StateBackend for StateDb {
    fn schema_version(&self) -> Result<u32, StateError> {
        self.schema_version()
    }

    fn register_jobs(&self, jobs: &[JobRecord]) -> Result<(), StateError> {
        self.register_jobs(jobs)
    }

    fn claim_job(&self, job_id: &str, session_id: &str) -> Result<bool, StateError> {
        self.claim_job(job_id, session_id)
    }

    fn complete_job(
        &self,
        job_id: &str,
        session_id: &str,
        exit_code: i32,
        output_hashes: &str,
    ) -> Result<bool, StateError> {
        self.complete_job(job_id, session_id, exit_code, output_hashes)
    }

    fn fail_job(&self, job_id: &str, session_id: &str, exit_code: i32) -> Result<bool, StateError> {
        self.fail_job(job_id, session_id, exit_code)
    }

    fn skip_job(&self, job_id: &str) -> Result<bool, StateError> {
        self.skip_job(job_id)
    }

    fn job_status(&self, job_id: &str) -> Result<Option<String>, StateError> {
        self.job_status(job_id)
    }

    fn jobs_by_status(&self, status: &str) -> Result<Vec<String>, StateError> {
        self.jobs_by_status(status)
    }

    fn cancel_jobs(
        &self,
        rule: Option<&str>,
        session_id: Option<&str>,
    ) -> Result<Vec<String>, StateError> {
        self.cancel_jobs(rule, session_id)
    }

    fn job_counts(&self) -> Result<JobCounts, StateError> {
        self.job_counts()
    }

    fn running_jobs_detail(&self) -> Result<Vec<RunningJobDetail>, StateError> {
        self.running_jobs_detail()
    }

    fn all_jobs_detail(&self) -> Result<Vec<AllJobDetail>, StateError> {
        self.all_jobs_detail()
    }

    fn pipeline_stats(&self) -> Result<Vec<PipelineStats>, StateError> {
        self.pipeline_stats()
    }

    fn create_session(
        &self,
        pid: u32,
        hostname: &str,
        target_filter: Option<&str>,
    ) -> Result<String, StateError> {
        self.create_session(pid, hostname, target_filter)
    }

    fn heartbeat(&self, session_id: &str) -> Result<(), StateError> {
        self.heartbeat(session_id)
    }

    fn complete_session(&self, session_id: &str) -> Result<(), StateError> {
        self.complete_session(session_id)
    }

    fn interrupt_session(&self, session_id: &str) -> Result<(), StateError> {
        self.interrupt_session(session_id)
    }

    fn find_stale_sessions(&self, threshold_secs: u64) -> Result<Vec<String>, StateError> {
        self.find_stale_sessions(threshold_secs)
    }

    fn reclaim_stale_jobs(&self, session_id: &str) -> Result<usize, StateError> {
        self.reclaim_stale_jobs(session_id)
    }

    fn active_sessions(&self) -> Result<Vec<SessionInfo>, StateError> {
        self.active_sessions()
    }

    fn begin_run(
        &self,
        run_id: &str,
        workflow_hash: Option<&ContentHash>,
        job_count: usize,
        note: Option<&str>,
    ) -> Result<(), StateError> {
        self.begin_run(run_id, workflow_hash, job_count, note)
    }

    fn end_run(
        &self,
        run_id: &str,
        succeeded: usize,
        failed: usize,
        skipped: usize,
    ) -> Result<(), StateError> {
        self.end_run(run_id, succeeded, failed, skipped)
    }

    fn record_job_history(&self, entry: &JobHistoryEntry) -> Result<(), StateError> {
        self.record_job_history(entry)
    }

    fn finalize_job_history(
        &self,
        run_id: &str,
        executor: &str,
        hostname: &str,
        wall_times: &std::collections::HashMap<String, u64>,
        peak_memory_bytes: &std::collections::HashMap<String, u64>,
        provenance: &std::collections::HashMap<String, JobProvenance>,
    ) -> Result<usize, StateError> {
        self.finalize_job_history(
            run_id,
            executor,
            hostname,
            wall_times,
            peak_memory_bytes,
            provenance,
        )
    }

    fn job_history_for_run(&self, run_id: &str) -> Result<Vec<JobHistoryEntry>, StateError> {
        self.job_history_for_run(run_id)
    }

    fn list_runs(&self) -> Result<Vec<RunRecord>, StateError> {
        self.list_runs()
    }

    fn job_log_info(&self, job_id: &str) -> Result<Option<JobLogInfo>, StateError> {
        self.job_log_info(job_id)
    }

    fn jobs_with_logs(
        &self,
        rule: Option<&str>,
        failed_only: bool,
    ) -> Result<Vec<JobWithLog>, StateError> {
        self.jobs_with_logs(rule, failed_only)
    }

    fn register_edges(
        &self,
        job_ids: &[String],
        edges: &[(String, String)],
    ) -> Result<(), StateError> {
        self.register_edges(job_ids, edges)
    }

    fn job_edges(&self) -> Result<Vec<(String, String)>, StateError> {
        self.job_edges()
    }
}

/// Current UNIX timestamp in seconds.
fn unix_now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::NamedTempFile;

    /// A network filesystem that serves locks, for the classification tests.
    fn lustre_with_flock() -> ox_core::filesystem::NetworkFilesystem {
        ox_core::filesystem::NetworkFilesystem {
            kind: "lustre".into(),
            mount_point: std::path::PathBuf::from("/scratch"),
            options: vec!["rw".into(), "flock".into()],
        }
    }

    fn sqlite_failure(result_code: i32) -> rusqlite::Error {
        rusqlite::Error::SqliteFailure(
            rusqlite::ffi::Error::new(result_code),
            Some("disk I/O error".into()),
        )
    }

    #[test]
    fn a_refused_lock_names_the_filesystem_and_a_write_error_does_not() {
        let fs = lustre_with_flock();
        let path = std::path::Path::new("/scratch/p/.oxymake/state.db");

        for code in [
            rusqlite::ffi::SQLITE_IOERR_RDLOCK,
            rusqlite::ffi::SQLITE_IOERR_LOCK,
            rusqlite::ffi::SQLITE_IOERR_UNLOCK,
            rusqlite::ffi::SQLITE_IOERR_CHECKRESERVEDLOCK,
        ] {
            let classified =
                classify_open_error(StateError::Db(sqlite_failure(code)), path, Some(&fs));
            assert!(
                matches!(classified, StateError::NoFileLocks { .. }),
                "{code:#x} must read as a refused lock, got {classified:?}"
            );
        }

        // A full quota, a stale handle or a server that went away is an I/O
        // error too, and a mount option would not cure it.
        for code in [
            rusqlite::ffi::SQLITE_IOERR_WRITE,
            rusqlite::ffi::SQLITE_IOERR_READ,
            rusqlite::ffi::SQLITE_IOERR_FSYNC,
        ] {
            let classified =
                classify_open_error(StateError::Db(sqlite_failure(code)), path, Some(&fs));
            assert!(
                matches!(classified, StateError::Db(_)),
                "{code:#x} must stay the plain error, got {classified:?}"
            );
        }
    }

    fn temp_db() -> (NamedTempFile, StateDb) {
        let tmp = NamedTempFile::new().unwrap();
        let db = StateDb::open(tmp.path()).unwrap();
        (tmp, db)
    }

    /// A run submitted to SLURM whose jobs carry the given submission IDs;
    /// a job without one was not submitted.
    fn submitted_run(db: &StateDb, run: &str, jobs: &[(&str, Option<&str>)]) {
        db.begin_run(run, None, jobs.len(), None).unwrap();
        db.record_dag_submission(run, "slurm", None, jobs.len())
            .unwrap();
        let records: Vec<JobRecord> = jobs
            .iter()
            .map(|(id, _)| JobRecord {
                id: (*id).into(),
                rule_name: (*id).into(),
                wildcards: "{}".into(),
                tags: "{}".into(),
                cache_key: None,
                run_id: Some(run.into()),
            })
            .collect();
        db.register_jobs(&records).unwrap();
        for (id, submission) in jobs {
            if let Some(submission) = submission {
                db.record_submission(id, submission, &format!("/staging/{id}.log"))
                    .unwrap();
            }
        }
    }

    /// Every task of one `sbatch` is recorded by one call, so that a process
    /// stopped while it writes leaves none of them half-recorded (#75).
    #[test]
    fn the_submissions_of_one_sbatch_are_recorded_together() {
        let (_tmp, db) = temp_db();
        submitted_run(
            &db,
            "run-1",
            &[("sweep-a", None), ("sweep-b", None), ("sweep-c", None)],
        );
        let sweep = [
            (
                "sweep-a".into(),
                "36_0".into(),
                "/staging/a/slurm-36_0.log".into(),
            ),
            (
                "sweep-b".into(),
                "36_1".into(),
                "/staging/b/slurm-36_1.log".into(),
            ),
            (
                "sweep-c".into(),
                "36_2".into(),
                "/staging/c/slurm-36_2.log".into(),
            ),
        ];
        db.record_submissions(&sweep, None).unwrap();
        let submissions = db.remote_job_submissions().unwrap();
        let mut ids: Vec<(String, String)> = submissions
            .into_iter()
            .map(|job| (job.job_id, job.submission_id))
            .collect();
        ids.sort();
        assert_eq!(
            ids,
            vec![
                ("sweep-a".to_string(), "36_0".to_string()),
                ("sweep-b".to_string(), "36_1".to_string()),
                ("sweep-c".to_string(), "36_2".to_string()),
            ]
        );
    }

    /// A number that leads nowhere is worse than an error, on which the caller
    /// cancels the job: every task needs its row, and a run that submits one
    /// job at a time needs to hold it still.
    #[test]
    fn a_number_goes_in_the_row_of_the_run_that_submits_or_nowhere() {
        let (_tmp, db) = temp_db();
        submitted_run(&db, "r1", &[("a", None), ("b", None)]);
        let job = |id: &str, number: &str| {
            let log = format!("/staging/{id}.log");
            (id.to_string(), number.to_string(), log)
        };
        let sweep = [job("a", "41_0"), job("gone", "41_1")];
        let error = db.record_submissions(&sweep, None).unwrap_err();
        assert!(matches!(error, StateError::NotHeld(id) if id == "gone"));
        assert!(db.remote_job_submissions().unwrap().is_empty());

        // The session of `b` was stopped for longer than its lease.
        let [asleep, peer] = [1, 2].map(|pid| db.create_session(pid, "h", None).unwrap());
        assert!(db.claim_job("b", &peer).unwrap());
        let late = db.record_submissions(&[job("b", "42")], Some(&asleep));
        assert!(matches!(late, Err(StateError::NotHeld(id)) if id == "b"));
        db.record_submissions(&[job("b", "43")], Some(&peer))
            .unwrap();
        assert_eq!(
            db.open_submission("b").unwrap(),
            Some(("43".into(), Some("/staging/b.log".into())))
        );
    }

    /// The `ox` that submitted these jobs is gone, one of them claimed and the
    /// other not. The run that finds them ends neither: it has not come to
    /// them yet, and SLURM may have both.
    #[test]
    fn a_job_left_with_slurm_is_not_ended_by_the_run_that_finds_it() {
        let (_tmp, db) = temp_db();
        submitted_run(&db, "r1", &[("claimed", None), ("detached", None)]);
        let [dead, next] = [1, 2].map(|pid| db.create_session(pid, "h", None).unwrap());
        assert!(db.claim_job_as("claimed", &dead, "slurm", None).unwrap());
        for (id, number, session) in [
            ("claimed", "41", Some(dead.as_str())),
            ("detached", "42", None),
        ] {
            let submission = (id.into(), number.into(), format!("/staging/{id}.log"));
            db.record_submissions(&[submission], session).unwrap();
        }
        db.interrupt_session(&dead).unwrap();
        submitted_run(&db, "r2", &[("claimed", None), ("detached", None)]);
        let ids = ["claimed".to_string(), "detached".to_string()];
        db.reset_inactive_job_rows(&ids, 60).unwrap();

        let cancelled = db.cancel_job_ids_for_session(&ids, &next).unwrap();
        assert!(cancelled.is_empty(), "{cancelled:?}");
        for id in &ids {
            assert!(!db.skip_job(id).unwrap(), "{id}");
            assert!(!db.exclude_job(id).unwrap(), "{id}");
            assert!(db.open_submission(id).unwrap().is_some(), "{id}");
        }
        assert_eq!(db.jobs_with_slurm(&next, "r2").unwrap(), 2);

        // SLURM's word ends them, as before.
        db.settle_submissions(&[
            ended("claimed", "41", SubmissionOutcome::Completed),
            ended("detached", "42", SubmissionOutcome::Cancelled),
        ])
        .unwrap();
        assert_eq!(db.jobs_with_slurm(&next, "r2").unwrap(), 0);
        assert!(db.skip_job("claimed").unwrap());
    }

    /// The same for jobs that a version without this mark left: SLURM has just
    /// said that it has them.
    #[test]
    fn a_job_slurm_answers_for_is_marked() {
        let (_tmp, db) = temp_db();
        submitted_run(&db, "r1", &[("a", Some("41")), ("b", None)]);
        let session = db.create_session(1, "h", None).unwrap();
        let ids = ["a".to_string(), "b".to_string()];
        db.mark_with_slurm(&ids).unwrap();
        let cancelled = db.cancel_job_ids_for_session(&ids, &session).unwrap();
        assert_eq!(cancelled, ["b"]);
    }

    fn ended(job: &str, submission: &str, outcome: SubmissionOutcome) -> SubmissionEnd {
        SubmissionEnd {
            job_id: job.into(),
            submission_id: submission.into(),
            outcome,
            started_at: Some(1_000),
            ended_at: Some(1_060),
        }
    }

    fn status_of(db: &StateDb, job: &str) -> String {
        db.conn
            .query_row("SELECT status FROM jobs WHERE id = ?1", [job], |r| r.get(0))
            .unwrap()
    }

    #[test]
    fn a_submission_is_settled_once_and_only_while_it_is_the_jobs_own() {
        let (_tmp, db) = temp_db();
        submitted_run(
            &db,
            "r1",
            &[("a", Some("41")), ("b", Some("42")), ("c", Some("43"))],
        );
        let ends = [
            ended("a", "41", SubmissionOutcome::Completed),
            ended("b", "42", SubmissionOutcome::Failed { exit_code: 3 }),
            ended("c", "43", SubmissionOutcome::Cancelled),
        ];
        let r1 = Some("r1".to_string());
        assert_eq!(
            db.settle_submissions(&ends).unwrap(),
            [r1.clone(), r1.clone(), r1]
        );
        assert_eq!(db.settle_submissions(&ends).unwrap(), [None, None, None]);
        let read: (String, i32, u64, u64) = db
            .conn
            .query_row(
                "SELECT status, exit_code, started_at, completed_at FROM jobs WHERE id = 'b'",
                [],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
            )
            .unwrap();
        assert_eq!(read, ("failed".into(), 3, 1_000, 1_060));
        assert_eq!(status_of(&db, "a"), "completed");
        assert_eq!(status_of(&db, "c"), "cancelled");

        // Submitted again: the old submission no longer speaks for the job.
        db.reset_rows_for_submission(&["b".into()], 60).unwrap();
        db.record_submission("b", "52", "/staging/b2.log").unwrap();
        assert_eq!(db.settle_submissions(&ends).unwrap(), [None, None, None]);
        assert_eq!(status_of(&db, "b"), "pending");
        let submission = db
            .remote_job_submissions()
            .unwrap()
            .into_iter()
            .find(|job| job.job_id == "b")
            .unwrap();
        assert_eq!(submission.submission_id, "52");
        assert_eq!(submission.log_path.as_deref(), Some("/staging/b2.log"));
    }

    #[test]
    fn a_detached_run_closes_when_its_last_job_has_ended() {
        let (_tmp, db) = temp_db();
        submitted_run(
            &db,
            "r1",
            &[("a", Some("41")), ("b", Some("42")), ("c", None)],
        );
        db.skip_job("c").unwrap();
        db.settle_submissions(&[ended("a", "41", SubmissionOutcome::Completed)])
            .unwrap();
        assert_eq!(db.close_finished_submissions("slurm", None).unwrap(), []);

        db.settle_submissions(&[ended("b", "42", SubmissionOutcome::Failed { exit_code: 1 })])
            .unwrap();
        assert_eq!(db.close_finished_submissions("ray", None).unwrap(), []);
        let closed = db.close_finished_submissions("slurm", None).unwrap();
        assert_eq!(closed.len(), 1);
        let run = &closed[0];
        assert_eq!(
            (
                run.total,
                run.succeeded,
                run.failed,
                run.skipped,
                run.cancelled
            ),
            (3, 1, 1, 1, 0)
        );
        assert_eq!(db.close_finished_submissions("slurm", None).unwrap(), []);
        let recorded = &db.list_runs().unwrap()[0];
        assert_eq!(
            (recorded.succeeded, recorded.failed, recorded.skipped),
            (Some(1), Some(1), Some(1))
        );
        assert!(recorded.completed_at.is_some());
    }

    /// `ox run` was killed before it had submitted everything.
    #[test]
    fn a_run_with_jobs_left_to_submit_stays_open_until_another_takes_them() {
        let (_tmp, db) = temp_db();
        submitted_run(&db, "r1", &[("a", Some("41")), ("b", None)]);
        db.settle_submissions(&[ended("a", "41", SubmissionOutcome::Completed)])
            .unwrap();
        db.record_synced_job_history(
            "r1",
            &["a".into()],
            "slurm",
            "host",
            &Default::default(),
            &Default::default(),
            &Default::default(),
        )
        .unwrap();
        assert_eq!(db.close_finished_submissions("slurm", None).unwrap(), []);

        submitted_run(&db, "r2", &[("a", None), ("b", Some("43"))]);
        let closed = db.close_finished_submissions("slurm", None).unwrap();
        assert_eq!(closed.len(), 1);
        assert_eq!(closed[0].run_id, "r1");
        assert_eq!((closed[0].total, closed[0].succeeded), (1, 1));
    }

    /// Between the registration of a run and that of its jobs, another
    /// process must not take the run for one that has lost them.
    #[test]
    fn a_run_being_registered_is_not_closed() {
        let (_tmp, db) = temp_db();
        submitted_run(&db, "r1", &[]);
        assert_eq!(db.close_finished_submissions("slurm", None).unwrap(), []);
    }

    /// A later run has registered its jobs as well, so the run has no row
    /// left. The `ox` that drives it is alive and writes its end (#85).
    #[test]
    fn a_run_whose_ox_is_alive_is_not_closed_when_its_rows_move() {
        let (_tmp, db) = temp_db();
        let session = db.create_session(1, "h", None).unwrap();
        submitted_run(&db, "r1", &[("a", Some("41"))]);
        submitted_run(&db, "r2", &[("a", Some("41"))]);
        assert_eq!(db.close_finished_submissions("slurm", None).unwrap(), []);

        db.interrupt_session(&session).unwrap();
        let closed = db.close_finished_submissions("slurm", None).unwrap();
        assert_eq!(closed.len(), 1);
        assert_eq!(closed[0].run_id, "r1");
    }

    /// Two runs may begin in the same second. The caller knows its own session,
    /// which is not the `ox` of the earlier run.
    #[test]
    fn a_run_closes_one_that_began_in_the_same_second() {
        let (_tmp, db) = temp_db();
        submitted_run(&db, "r1", &[("a", Some("41"))]);
        let session = db.create_session(1, "h", None).unwrap();
        db.conn
            .execute(
                "UPDATE sessions SET started_at = (SELECT started_at FROM runs)",
                [],
            )
            .unwrap();
        submitted_run(&db, "r2", &[("a", Some("41"))]);
        assert_eq!(db.close_finished_submissions("slurm", None).unwrap(), []);

        let closed = db
            .close_finished_submissions("slurm", Some(&session))
            .unwrap();
        let closed: Vec<&str> = closed.iter().map(|run| run.run_id.as_str()).collect();
        assert_eq!(closed, ["r1"]);
    }

    #[test]
    fn a_job_taken_over_by_a_local_run_loses_the_old_log() {
        let (_tmp, db) = temp_db();
        submitted_run(&db, "r1", &[("a", Some("41"))]);
        db.forget_submissions(&["a".into()], 300).unwrap();
        assert!(db.remote_job_submissions().unwrap().is_empty());
        assert_eq!(db.job_log_info("a").unwrap().unwrap().log_path, None);
    }

    /// Nothing claims a job submitted remotely, so its row must not keep the
    /// verdict of an earlier run; the row of a live peer is not ours.
    #[test]
    fn rows_are_reset_before_submission_unless_a_live_peer_owns_them() {
        let (_tmp, db) = temp_db();
        submitted_run(&db, "r1", &[("a", Some("41")), ("b", None)]);
        db.settle_submissions(&[ended("a", "41", SubmissionOutcome::Completed)])
            .unwrap();
        let peer = db.create_session(1, "host", None).unwrap();
        db.claim_job("b", &peer).unwrap();
        db.reset_rows_for_submission(&["a".into(), "b".into()], 60)
            .unwrap();
        assert_eq!(status_of(&db, "a"), "pending");
        assert_eq!(status_of(&db, "b"), "running");
        assert!(db.remote_job_submissions().unwrap().is_empty());
    }

    #[test]
    fn open_creates_schema() {
        let (_tmp, db) = temp_db();
        assert_eq!(db.schema_version().unwrap(), 16);
    }

    /// Two sessions opening a fresh `state.db` at the same time must both
    /// succeed (WAL switch and schema migration included).
    #[test]
    fn concurrent_open_of_a_fresh_database_succeeds() {
        for _round in 0..5 {
            let tmp = NamedTempFile::new().unwrap();
            let path = tmp.path().to_path_buf();
            let barrier = std::sync::Arc::new(std::sync::Barrier::new(2));
            let workers: Vec<_> = (0..2)
                .map(|_| {
                    let path = path.clone();
                    let barrier = barrier.clone();
                    std::thread::spawn(move || {
                        barrier.wait();
                        StateDb::open(&path).map(|db| db.schema_version().unwrap())
                    })
                })
                .collect();
            for w in workers {
                let version = w.join().unwrap().expect("concurrent open must succeed");
                assert_eq!(version, 16);
            }
        }
    }

    #[test]
    fn open_sets_busy_timeout() {
        // Two concurrent `ox run` sessions on a shared workspace must wait
        // for each other, not fail immediately with SQLITE_BUSY.
        let (_tmp, db) = temp_db();
        let timeout: i64 = db
            .conn
            .query_row("PRAGMA busy_timeout", [], |row| row.get(0))
            .unwrap();
        assert_eq!(timeout, 30_000);
    }

    #[test]
    fn open_corrupt_db_surfaces_recovery_message() {
        // A corrupt state.db must not bubble a raw SQLite error — the user
        // needs to learn it is a regenerable cache with an escape hatch.
        let tmp = NamedTempFile::new().unwrap();
        std::fs::write(tmp.path(), b"this is definitely not a sqlite database").unwrap();

        let err = match StateDb::open(tmp.path()) {
            Ok(_) => panic!("open() must fail on a corrupt database"),
            Err(e) => e,
        };
        let msg = err.to_string();
        assert!(msg.contains("regenerable cache"), "got: {msg}");
        assert!(msg.contains("ox clean --state"), "got: {msg}");
    }

    #[test]
    fn register_and_query_jobs() {
        let (_tmp, db) = temp_db();
        let jobs = vec![
            JobRecord {
                id: "j1".into(),
                rule_name: "build".into(),
                wildcards: "{}".into(),
                tags: "{}".into(),
                cache_key: None,
                run_id: None,
            },
            JobRecord {
                id: "j2".into(),
                rule_name: "test".into(),
                wildcards: "{}".into(),
                tags: "{}".into(),
                cache_key: Some("abc123".into()),
                run_id: None,
            },
        ];

        db.register_jobs(&jobs).unwrap();

        assert_eq!(db.job_status("j1").unwrap(), Some("pending".into()));
        assert_eq!(db.job_status("j2").unwrap(), Some("pending".into()));
        assert_eq!(db.job_status("j999").unwrap(), None);
    }

    #[test]
    fn register_jobs_is_idempotent() {
        let (_tmp, db) = temp_db();
        let jobs = vec![JobRecord {
            id: "j1".into(),
            rule_name: "build".into(),
            wildcards: "{}".into(),
            tags: "{}".into(),
            cache_key: None,
            run_id: None,
        }];

        db.register_jobs(&jobs).unwrap();
        db.register_jobs(&jobs).unwrap(); // should not fail
        assert_eq!(db.jobs_by_status("pending").unwrap().len(), 1);
    }

    /// The tags of a job are what `register_jobs` wrote, and registering the
    /// job again with other tags replaces them: a selection by tag must use
    /// the tags of the run that is out there.
    #[test]
    fn job_tags_are_recorded_and_replaced_on_re_registration() {
        let (_tmp, db) = temp_db();
        let record = |tags: &str| JobRecord {
            id: "j1".into(),
            rule_name: "build".into(),
            wildcards: "{}".into(),
            tags: tags.into(),
            cache_key: None,
            run_id: None,
        };
        db.register_jobs(&[record(r#"{"stage":"align"}"#)]).unwrap();
        let ids = vec!["j1".to_string()];
        let tags = db.job_tags(&ids).unwrap();
        assert_eq!(tags["j1"].as_ref().unwrap()["stage"], "align");

        db.register_jobs(&[record(r#"{"stage":"qc"}"#)]).unwrap();
        let tags = db.job_tags(&ids).unwrap();
        assert_eq!(tags["j1"].as_ref().unwrap()["stage"], "qc");
    }

    /// A row written before the tags column answers "not known", not "no
    /// tags": `ox cancel --where` leaves such a job alone instead of
    /// cancelling it on a guess.
    #[test]
    fn job_tags_are_unknown_for_a_row_written_before_the_column() {
        let (_tmp, db) = temp_db();
        db.register_jobs(&[JobRecord {
            id: "old".into(),
            rule_name: "build".into(),
            wildcards: "{}".into(),
            tags: "{}".into(),
            cache_key: None,
            run_id: None,
        }])
        .unwrap();
        db.conn
            .execute("UPDATE jobs SET tags = NULL WHERE id = 'old'", [])
            .unwrap();
        let tags = db
            .job_tags(&["old".to_string(), "absent".to_string()])
            .unwrap();
        assert_eq!(tags["old"], None);
        assert!(!tags.contains_key("absent"));
    }

    #[test]
    fn atomic_claiming_only_first_succeeds() {
        let (_tmp, db) = temp_db();

        // Create a session first (required by FK constraint awareness,
        // though SQLite defers FK checks by default).
        db.create_session(1234, "host-a", None).unwrap();
        let s2 = db.create_session(5678, "host-b", None).unwrap();

        // Use the first session ID from active_sessions.
        let sessions = db.active_sessions().unwrap();
        let s1 = &sessions[0].id;

        let jobs = vec![JobRecord {
            id: "j1".into(),
            rule_name: "build".into(),
            wildcards: "{}".into(),
            tags: "{}".into(),
            cache_key: None,
            run_id: None,
        }];
        db.register_jobs(&jobs).unwrap();

        // First claim succeeds.
        assert!(db.claim_job("j1", s1).unwrap());
        // Second claim for the same job fails — it's already running.
        assert!(!db.claim_job("j1", &s2).unwrap());

        assert_eq!(db.job_status("j1").unwrap(), Some("running".into()));
    }

    #[test]
    fn job_status_transitions() {
        let (_tmp, db) = temp_db();
        let sid = db.create_session(1, "localhost", None).unwrap();

        let jobs = vec![JobRecord {
            id: "j1".into(),
            rule_name: "build".into(),
            wildcards: "{}".into(),
            tags: "{}".into(),
            cache_key: None,
            run_id: None,
        }];
        db.register_jobs(&jobs).unwrap();
        assert_eq!(db.job_status("j1").unwrap().as_deref(), Some("pending"));

        db.claim_job("j1", &sid).unwrap();
        assert_eq!(db.job_status("j1").unwrap().as_deref(), Some("running"));

        db.complete_job("j1", &sid, 0, r#"{"out.txt":"abc"}"#)
            .unwrap();
        assert_eq!(db.job_status("j1").unwrap().as_deref(), Some("completed"));
    }

    #[test]
    fn fail_and_skip_transitions() {
        let (_tmp, db) = temp_db();
        let sid = db.create_session(1, "localhost", None).unwrap();

        let jobs = vec![
            JobRecord {
                id: "j1".into(),
                rule_name: "r1".into(),
                wildcards: "{}".into(),
                tags: "{}".into(),
                cache_key: None,
                run_id: None,
            },
            JobRecord {
                id: "j2".into(),
                rule_name: "r2".into(),
                wildcards: "{}".into(),
                tags: "{}".into(),
                cache_key: None,
                run_id: None,
            },
        ];
        db.register_jobs(&jobs).unwrap();

        db.claim_job("j1", &sid).unwrap();
        db.fail_job("j1", &sid, 1).unwrap();
        assert_eq!(db.job_status("j1").unwrap().as_deref(), Some("failed"));

        db.skip_job("j2").unwrap();
        assert_eq!(db.job_status("j2").unwrap().as_deref(), Some("completed"));
    }

    #[test]
    fn zombie_session_cannot_terminalize_reclaimed_job() {
        // H16: a session whose job was reclaimed (stale heartbeat) must not
        // be able to terminalize that job after another session re-claims it.
        let (_tmp, db) = temp_db();
        let s1 = db.create_session(1, "host-a", None).unwrap();

        let jobs = vec![JobRecord {
            id: "j1".into(),
            rule_name: "build".into(),
            wildcards: "{}".into(),
            tags: "{}".into(),
            cache_key: None,
            run_id: None,
        }];
        db.register_jobs(&jobs).unwrap();
        assert!(db.claim_job("j1", &s1).unwrap());

        // s1 goes stale; its job is reclaimed and re-claimed by s2.
        db.reclaim_stale_jobs(&s1).unwrap();
        let s2 = db.create_session(2, "host-b", None).unwrap();
        assert!(db.claim_job("j1", &s2).unwrap());

        // Zombie s1 resurfaces and tries to terminalize the job it
        // believes it still owns. Both writes must be rejected: j1 now
        // belongs to s2, and its (possibly stale) output hashes must
        // never reach the DB.
        assert!(!db.complete_job("j1", &s1, 0, "{}").unwrap());
        assert!(!db.fail_job("j1", &s1, 1).unwrap());
        assert_eq!(db.job_status("j1").unwrap().as_deref(), Some("running"));

        // The legitimate claim holder can still terminalize.
        assert!(db.complete_job("j1", &s2, 0, "{}").unwrap());
        assert_eq!(db.job_status("j1").unwrap().as_deref(), Some("completed"));
    }

    #[test]
    fn job_counts_aggregation() {
        let (_tmp, db) = temp_db();
        let sid = db.create_session(1, "localhost", None).unwrap();

        let jobs: Vec<JobRecord> = (0..5)
            .map(|i| JobRecord {
                id: format!("j{i}"),
                rule_name: "r".into(),
                wildcards: "{}".into(),
                tags: "{}".into(),
                cache_key: None,
                run_id: None,
            })
            .collect();
        db.register_jobs(&jobs).unwrap();

        db.claim_job("j0", &sid).unwrap();
        db.complete_job("j0", &sid, 0, "{}").unwrap();
        db.claim_job("j1", &sid).unwrap();
        db.fail_job("j1", &sid, 1).unwrap();
        db.skip_job("j2").unwrap();
        db.claim_job("j3", &sid).unwrap();
        // j3 left running, j4 left pending

        let counts = db.job_counts().unwrap();
        assert_eq!(counts.completed, 2); // j0 (executed) + j2 (cached)
        assert_eq!(counts.failed, 1);
        assert_eq!(counts.skipped, 0);
        assert_eq!(counts.cached, 1);
        assert_eq!(counts.running, 1);
        assert_eq!(counts.pending, 1);
    }

    #[test]
    fn close_succeeds() {
        let (_tmp, db) = temp_db();
        db.close().unwrap();
    }

    #[test]
    fn begin_and_end_run() {
        let (_tmp, db) = temp_db();

        db.begin_run(
            "run-1",
            Some(&ContentHash::from_hex("ab".repeat(32)).unwrap()),
            5,
            Some("test run"),
        )
        .unwrap();

        let runs = db.list_runs().unwrap();
        assert_eq!(runs.len(), 1);
        assert_eq!(runs[0].id, "run-1");
        assert_eq!(runs[0].note.as_deref(), Some("test run"));
        assert_eq!(
            runs[0].workflow_hash.as_ref().map(ContentHash::as_str),
            Some("ab".repeat(32).as_str())
        );
        assert_eq!(runs[0].job_count, Some(5));
        assert!(runs[0].completed_at.is_none());

        db.end_run("run-1", 3, 1, 1).unwrap();

        let runs = db.list_runs().unwrap();
        assert!(runs[0].completed_at.is_some());
        assert_eq!(runs[0].succeeded, Some(3));
        assert_eq!(runs[0].failed, Some(1));
        assert_eq!(runs[0].skipped, Some(1));
    }

    #[test]
    fn record_and_query_job_history() {
        let (_tmp, db) = temp_db();

        db.begin_run("run-1", None, 2, None).unwrap();

        let entry1 = JobHistoryEntry {
            run_id: "run-1".into(),
            job_id: "j1".into(),
            rule_name: "build".into(),
            wildcards: Some("{}".into()),
            input_hashes: Some(r#"{"src.c":"abc"}"#.into()),
            output_hashes: Some(r#"{"out.o":"def"}"#.into()),
            params_hash: None,
            env_hash: None,
            executor: Some("local".into()),
            hostname: Some("localhost".into()),
            started_at: Some(1000),
            completed_at: Some(1042),
            wall_time_ms: Some(42000),
            peak_mem_mb: Some(128),
            cpu_time_ms: None,
            node: None,
            exit_code: Some(0),
            reproducibility_class: Some("deterministic".into()),
            artifact_provenance_json: None,
            alloc_cpus: None,
            alloc_gpus: None,
            alloc_billing: None,
            alloc_ms: None,
            executions: None,
        };
        let entry2 = JobHistoryEntry {
            run_id: "run-1".into(),
            job_id: "j2".into(),
            rule_name: "test".into(),
            wildcards: None,
            input_hashes: None,
            output_hashes: None,
            params_hash: None,
            env_hash: None,
            executor: Some("local".into()),
            hostname: Some("localhost".into()),
            started_at: Some(1042),
            completed_at: Some(1050),
            wall_time_ms: Some(8000),
            peak_mem_mb: Some(64),
            cpu_time_ms: None,
            node: None,
            exit_code: Some(1),
            reproducibility_class: None,
            artifact_provenance_json: None,
            alloc_cpus: None,
            alloc_gpus: None,
            alloc_billing: None,
            alloc_ms: None,
            executions: None,
        };

        db.record_job_history(&entry1).unwrap();
        db.record_job_history(&entry2).unwrap();

        let history = db.job_history_for_run("run-1").unwrap();
        assert_eq!(history.len(), 2);
        assert_eq!(history[0].job_id, "j1");
        assert_eq!(history[0].rule_name, "build");
        assert_eq!(history[0].wall_time_ms, Some(42000));
        assert_eq!(history[0].peak_mem_mb, Some(128));
        assert_eq!(history[0].exit_code, Some(0));
        assert_eq!(history[1].job_id, "j2");
        assert_eq!(history[1].exit_code, Some(1));

        // Verify reproducibility fields round-trip.
        assert_eq!(
            history[0].reproducibility_class.as_deref(),
            Some("deterministic")
        );
        assert!(history[0].artifact_provenance_json.is_none());
        assert!(history[1].reproducibility_class.is_none());
    }

    #[test]
    fn job_history_reproducibility_round_trip() {
        let (_tmp, db) = temp_db();
        db.begin_run("run-prov", None, 1, None).unwrap();

        let prov_json = r#"{"input_hashes":[["abc","input.csv"]],"job_spec_hash":"spec1","reproducibility":"seed_deterministic"}"#;
        let entry = JobHistoryEntry {
            run_id: "run-prov".into(),
            job_id: "j-prov".into(),
            rule_name: "train".into(),
            wildcards: None,
            input_hashes: None,
            output_hashes: None,
            params_hash: None,
            env_hash: None,
            executor: Some("local".into()),
            hostname: None,
            started_at: None,
            completed_at: None,
            wall_time_ms: None,
            peak_mem_mb: None,
            cpu_time_ms: None,
            node: None,
            exit_code: Some(0),
            reproducibility_class: Some("seed_deterministic".into()),
            artifact_provenance_json: Some(prov_json.into()),
            alloc_cpus: None,
            alloc_gpus: None,
            alloc_billing: None,
            alloc_ms: None,
            executions: None,
        };
        db.record_job_history(&entry).unwrap();

        let history = db.job_history_for_run("run-prov").unwrap();
        assert_eq!(history.len(), 1);
        assert_eq!(
            history[0].reproducibility_class.as_deref(),
            Some("seed_deterministic")
        );
        assert_eq!(
            history[0].artifact_provenance_json.as_deref(),
            Some(prov_json)
        );
    }

    #[test]
    fn job_history_empty_for_unknown_run() {
        let (_tmp, db) = temp_db();
        let history = db.job_history_for_run("nonexistent").unwrap();
        assert!(history.is_empty());
    }

    #[test]
    fn peak_memory_rounds_bytes_up_to_whole_mib() {
        assert_eq!(bytes_to_mib_rounded_up(0), 0);
        assert_eq!(bytes_to_mib_rounded_up(1), 1);
        assert_eq!(bytes_to_mib_rounded_up(BYTES_PER_MIB), 1);
        assert_eq!(bytes_to_mib_rounded_up(BYTES_PER_MIB + 1), 2);
        assert_eq!(
            bytes_to_mib_rounded_up(u64::MAX),
            u64::MAX / BYTES_PER_MIB + 1
        );
    }

    #[test]
    fn finalize_job_history_from_db() {
        let (_tmp, db) = temp_db();
        let sid = db.create_session(1, "localhost", None).unwrap();
        let run_id = "run-finalize";

        db.begin_run(run_id, None, 4, None).unwrap();

        let jobs = vec![
            JobRecord {
                id: "j1".into(),
                rule_name: "build".into(),
                wildcards: r#"{"x":"1"}"#.into(),
                tags: "{}".into(),
                cache_key: None,
                run_id: Some(run_id.into()),
            },
            JobRecord {
                id: "j2".into(),
                rule_name: "test".into(),
                wildcards: "{}".into(),
                tags: "{}".into(),
                cache_key: None,
                run_id: Some(run_id.into()),
            },
            JobRecord {
                id: "j3".into(),
                rule_name: "zero".into(),
                wildcards: "{}".into(),
                tags: "{}".into(),
                cache_key: None,
                run_id: Some(run_id.into()),
            },
            JobRecord {
                id: "j4".into(),
                rule_name: "lint".into(),
                wildcards: "{}".into(),
                tags: "{}".into(),
                cache_key: None,
                run_id: Some(run_id.into()),
            },
        ];
        db.register_jobs(&jobs).unwrap();

        // Simulate event-bus transitions: j1 completed, j2 failed, j3 completed,
        // and j4 still pending.
        db.claim_job("j1", &sid).unwrap();
        db.complete_job("j1", &sid, 0, "").unwrap();
        db.claim_job("j2", &sid).unwrap();
        db.fail_job("j2", &sid, 1).unwrap();
        db.claim_job("j3", &sid).unwrap();
        db.complete_job("j3", &sid, 0, "").unwrap();

        let mut wall_times = std::collections::HashMap::new();
        wall_times.insert("j1".to_string(), 500u64);

        let mut peak_memory_bytes = std::collections::HashMap::new();
        // One observed byte rounds up to one MiB rather than silently
        // becoming zero. An observed zero stays distinguishable from an
        // absent observation.
        peak_memory_bytes.insert("j1".to_string(), 1u64);
        peak_memory_bytes.insert("j3".to_string(), 0u64);

        let mut provenance = std::collections::HashMap::new();
        provenance.insert(
            "j1".to_string(),
            JobProvenance {
                cache_key: Some("key-j1".into()),
                input_hashes: Some(r#"[["in.txt","aa"]]"#.into()),
                output_hashes: Some(r#"{"out.txt":"bb"}"#.into()),
                params_hash: Some("pp".into()),
                env_hash: Some("ee".into()),
                reproducibility_class: Some("deterministic".into()),
                artifact_provenance_json: Some("{}".into()),
            },
        );

        let count = db
            .finalize_job_history(
                run_id,
                "local",
                "localhost",
                &wall_times,
                &peak_memory_bytes,
                &provenance,
            )
            .unwrap();
        // j1 and j3 completed, j2 failed — j4 is pending so excluded.
        assert_eq!(count, 3);

        let history = db.job_history_for_run(run_id).unwrap();
        assert_eq!(history.len(), 3);

        let h1 = history.iter().find(|h| h.job_id == "j1").unwrap();
        assert_eq!(h1.rule_name, "build");
        assert_eq!(h1.wildcards.as_deref(), Some(r#"{"x":"1"}"#));
        assert_eq!(h1.exit_code, Some(0));
        // The provenance columns are what the cache layer computed, not
        // the literal None they used to be (#12).
        assert_eq!(h1.input_hashes.as_deref(), Some(r#"[["in.txt","aa"]]"#));
        assert_eq!(h1.output_hashes.as_deref(), Some(r#"{"out.txt":"bb"}"#));
        assert_eq!(h1.params_hash.as_deref(), Some("pp"));
        assert_eq!(h1.env_hash.as_deref(), Some("ee"));
        assert_eq!(h1.reproducibility_class.as_deref(), Some("deterministic"));
        // A job with no recorded provenance keeps NULL columns.
        let h2 = history.iter().find(|h| h.job_id == "j2").unwrap();
        assert_eq!(h2.input_hashes, None);
        assert_eq!(h2.artifact_provenance_json, None);

        // The cache key lands on the jobs row, scoped to the run.
        assert_eq!(db.record_job_cache_keys(run_id, &provenance).unwrap(), 1);
        let key: Option<String> = db
            .conn
            .query_row("SELECT cache_key FROM jobs WHERE id = 'j1'", [], |r| {
                r.get(0)
            })
            .unwrap();
        assert_eq!(key.as_deref(), Some("key-j1"));
        assert_eq!(
            db.record_job_cache_keys("other-run", &provenance).unwrap(),
            0,
            "a row belonging to another run must not be touched"
        );
        assert_eq!(h1.wall_time_ms, Some(500));
        assert_eq!(h1.executor.as_deref(), Some("local"));
        assert_eq!(h1.hostname.as_deref(), Some("localhost"));
        assert_eq!(h1.peak_mem_mb, Some(1));

        let h2 = history.iter().find(|h| h.job_id == "j2").unwrap();
        assert_eq!(h2.rule_name, "test");
        assert_eq!(h2.exit_code, Some(1));
        assert_eq!(h2.wall_time_ms, None); // no entry in wall_times map
        assert_eq!(h2.peak_mem_mb, None); // backend reported nothing

        let h3 = history.iter().find(|h| h.job_id == "j3").unwrap();
        assert_eq!(h3.peak_mem_mb, Some(0)); // measured zero is not NULL
    }

    #[test]
    fn finalize_records_usage_node_and_task_times_once_per_job() {
        use std::collections::HashMap;
        let (_tmp, db) = temp_db();
        let sid = db.create_session(1, "head", None).unwrap();
        let run_id = "run-usage";
        db.begin_run(run_id, None, 2, None).unwrap();
        let record = |id: &str| JobRecord {
            id: id.into(),
            rule_name: "r".into(),
            wildcards: "{}".into(),
            tags: "{}".into(),
            cache_key: None,
            run_id: Some(run_id.into()),
        };
        db.register_jobs(&[record("a"), record("b")]).unwrap();
        for id in ["a", "b"] {
            db.claim_job(id, &sid).unwrap();
            db.complete_job(id, &sid, 0, "").unwrap();
        }
        // The task's own start and end replace the claim and sync times.
        assert!(db.set_job_times("a", 100, 160).unwrap());
        assert!(!db.set_job_times("missing", 1, 2).unwrap());

        let cpu = HashMap::from([("a".to_string(), 1_500_u64)]);
        let nodes = HashMap::from([("a".to_string(), "worker-1".to_string())]);
        let finalize = || {
            db.finalize_job_history_with_executors(
                run_id,
                "ray",
                "head",
                &HashMap::new(),
                &HashMap::new(),
                &HashMap::new(),
                &HashMap::new(),
                &cpu,
                &nodes,
            )
            .unwrap()
        };
        assert_eq!(finalize(), 2);
        // A later synchronisation, or the end of a follow, adds nothing.
        assert_eq!(finalize(), 0);

        let history = db.job_history_for_run(run_id).unwrap();
        assert_eq!(history.len(), 2);
        let a = history.iter().find(|h| h.job_id == "a").unwrap();
        assert_eq!(a.cpu_time_ms, Some(1_500));
        assert_eq!(a.node.as_deref(), Some("worker-1"));
        assert_eq!((a.started_at, a.completed_at), (Some(100), Some(160)));
        let b = history.iter().find(|h| h.job_id == "b").unwrap();
        assert_eq!((b.cpu_time_ms, b.node.as_deref()), (None, None));
    }

    #[test]
    fn synced_history_covers_only_the_listed_terminal_jobs() {
        use std::collections::HashMap;
        let (_tmp, db) = temp_db();
        let sid = db.create_session(1, "head", None).unwrap();
        let run_id = "run-sync";
        db.begin_run(run_id, None, 3, None).unwrap();
        let record = |id: &str| JobRecord {
            id: id.into(),
            rule_name: "r".into(),
            wildcards: "{}".into(),
            tags: "{}".into(),
            cache_key: None,
            run_id: Some(run_id.into()),
        };
        db.register_jobs(&[record("synced"), record("cached"), record("pending")])
            .unwrap();
        db.claim_job("synced", &sid).unwrap();
        db.reconcile_complete_job("synced", 0, "").unwrap();
        db.skip_job("cached").unwrap();

        let wall = HashMap::from([("synced".to_string(), 2_000_u64)]);
        let memory = HashMap::from([("synced".to_string(), 3 * 1024 * 1024 + 1)]);
        let usage = HashMap::from([(
            "synced".to_string(),
            JobUsage {
                cpu_time_ms: Some(1_900),
                node: Some("worker-2".to_string()),
                ..JobUsage::default()
            },
        )]);
        let ids = ["synced".to_string(), "pending".to_string()];
        let sync = || {
            db.record_synced_job_history(run_id, &ids, "ray", "head", &wall, &memory, &usage)
                .unwrap()
        };
        // `pending` is not terminal and `cached` is not listed: the run's
        // own finalisation records it, with its cache provenance.
        assert_eq!(sync(), 1);
        assert_eq!(sync(), 0);

        let history = db.job_history_for_run(run_id).unwrap();
        assert_eq!(history.len(), 1);
        let row = &history[0];
        assert_eq!(row.job_id, "synced");
        assert_eq!(row.executor.as_deref(), Some("ray"));
        assert_eq!(row.wall_time_ms, Some(2_000));
        assert_eq!(row.peak_mem_mb, Some(4));
        assert_eq!(row.cpu_time_ms, Some(1_900));
        assert_eq!(row.node.as_deref(), Some("worker-2"));
    }

    #[test]
    fn finalize_job_history_includes_skipped() {
        let (_tmp, db) = temp_db();
        let run_id = "run-skip";

        db.begin_run(run_id, None, 1, None).unwrap();

        let jobs = vec![JobRecord {
            id: "j1".into(),
            rule_name: "cached".into(),
            wildcards: "{}".into(),
            tags: "{}".into(),
            cache_key: Some("abc".into()),
            run_id: Some(run_id.into()),
        }];
        db.register_jobs(&jobs).unwrap();
        db.skip_job("j1").unwrap();

        let count = db
            .finalize_job_history(
                run_id,
                "local",
                "localhost",
                &std::collections::HashMap::new(),
                &std::collections::HashMap::new(),
                &std::collections::HashMap::new(),
            )
            .unwrap();
        assert_eq!(count, 1);

        let history = db.job_history_for_run(run_id).unwrap();
        assert_eq!(history.len(), 1);
        // Skipped/cached jobs are stored as status=completed in the DB,
        // so they get exit_code 0 from the fallback.
        assert_eq!(history[0].exit_code, Some(0));
    }

    #[test]
    fn job_timing_returns_timestamps() {
        let (_tmp, db) = temp_db();
        let sid = db.create_session(1234, "host-a", None).unwrap();
        let jobs = vec![JobRecord {
            id: "j1".into(),
            rule_name: "build".into(),
            wildcards: "{}".into(),
            tags: "{}".into(),
            cache_key: None,
            run_id: None,
        }];
        db.register_jobs(&jobs).unwrap();
        db.claim_job("j1", &sid).unwrap();
        db.complete_job("j1", &sid, 0, "").unwrap();

        let (started, completed) = db.job_timing("j1").unwrap();
        assert!(started.is_some());
        assert!(completed.is_some());

        // Unknown job returns (None, None).
        let (s, c) = db.job_timing("unknown").unwrap();
        assert!(s.is_none());
        assert!(c.is_none());
    }

    #[test]
    fn slowest_rules_for_run_aggregates_durations() {
        let (_tmp, db) = temp_db();
        db.begin_run("run-1", None, 3, None).unwrap();

        // Insert three history entries with different rules and durations.
        for (job_id, rule, wall_ms) in [
            ("j1", "optimize", 5000),
            ("j2", "data", 3000),
            ("j3", "optimize", 8000),
        ] {
            let entry = JobHistoryEntry {
                run_id: "run-1".into(),
                job_id: job_id.into(),
                rule_name: rule.into(),
                wildcards: None,
                input_hashes: None,
                output_hashes: None,
                params_hash: None,
                env_hash: None,
                executor: None,
                hostname: None,
                started_at: None,
                completed_at: None,
                wall_time_ms: Some(wall_ms),
                peak_mem_mb: None,
                cpu_time_ms: None,
                node: None,
                exit_code: Some(0),
                reproducibility_class: None,
                artifact_provenance_json: None,
                alloc_cpus: None,
                alloc_gpus: None,
                alloc_billing: None,
                alloc_ms: None,
                executions: None,
            };
            db.record_job_history(&entry).unwrap();
        }

        let stats = db.slowest_rules_for_run("run-1", 3).unwrap();
        assert_eq!(stats.len(), 2);
        // optimize should be first (total 13000ms > data 3000ms).
        assert_eq!(stats[0].rule_name, "optimize");
        assert_eq!(stats[0].total_ms, 13000);
        assert_eq!(stats[0].max_ms, 8000);
        assert_eq!(stats[0].job_count, 2);
        assert_eq!(stats[1].rule_name, "data");
        assert_eq!(stats[1].total_ms, 3000);

        // Empty for unknown run.
        let empty = db.slowest_rules_for_run("nonexistent", 3).unwrap();
        assert!(empty.is_empty());
    }

    #[test]
    fn list_runs_most_recent_first() {
        let (_tmp, db) = temp_db();

        // Insert two runs with explicit timestamps to control ordering.
        db.conn
            .execute(
                "INSERT INTO runs (id, started_at) VALUES ('run-old', 1000)",
                [],
            )
            .unwrap();
        db.conn
            .execute(
                "INSERT INTO runs (id, started_at) VALUES ('run-new', 2000)",
                [],
            )
            .unwrap();

        let runs = db.list_runs().unwrap();
        assert_eq!(runs.len(), 2);
        assert_eq!(runs[0].id, "run-new");
        assert_eq!(runs[1].id, "run-old");
    }

    #[test]
    fn register_and_query_edges() {
        let (_tmp, db) = temp_db();
        let jobs = vec![
            JobRecord {
                id: "build".into(),
                rule_name: "build".into(),
                wildcards: "{}".into(),
                tags: "{}".into(),
                cache_key: None,
                run_id: None,
            },
            JobRecord {
                id: "test".into(),
                rule_name: "test".into(),
                wildcards: "{}".into(),
                tags: "{}".into(),
                cache_key: None,
                run_id: None,
            },
            JobRecord {
                id: "deploy".into(),
                rule_name: "deploy".into(),
                wildcards: "{}".into(),
                tags: "{}".into(),
                cache_key: None,
                run_id: None,
            },
        ];
        db.register_jobs(&jobs).unwrap();

        let edges = vec![
            ("build".to_string(), "test".to_string()),
            ("test".to_string(), "deploy".to_string()),
        ];
        db.register_edges(&["test".into(), "deploy".into()], &edges)
            .unwrap();

        let result = db.job_edges().unwrap();
        assert_eq!(result.len(), 2);
        assert!(result.contains(&("build".into(), "test".into())));
        assert!(result.contains(&("test".into(), "deploy".into())));
    }

    #[test]
    fn register_edges_is_idempotent() {
        let (_tmp, db) = temp_db();
        let edges = vec![("a".to_string(), "b".to_string())];
        let jobs = vec!["b".to_string()];
        db.register_edges(&jobs, &edges).unwrap();
        db.register_edges(&jobs, &edges).unwrap(); // should not fail
        assert_eq!(db.job_edges().unwrap().len(), 1);
    }

    /// Registering a graph again replaces the edges into *its* jobs, so a
    /// dependency the workflow no longer has stops making `ox cancel` cascade
    /// to a job that never waited for it. Another graph's edges stay (#67).
    #[test]
    fn registering_a_graph_replaces_only_the_edges_into_its_own_jobs() {
        let (_tmp, db) = temp_db();
        db.register_edges(&["b".into()], &[("a".into(), "b".into())])
            .unwrap();
        db.register_edges(&["d".into()], &[("c".into(), "d".into())])
            .unwrap();

        // `b` now reads from `e` instead of `a`.
        db.register_edges(&["b".into()], &[("e".into(), "b".into())])
            .unwrap();

        let mut edges = db.job_edges().unwrap();
        edges.sort();
        assert_eq!(
            edges,
            vec![
                ("c".to_string(), "d".to_string()),
                ("e".to_string(), "b".to_string()),
            ],
        );
    }

    /// Verify that `StateDb` can be used through the `StateBackend` trait.
    #[test]
    fn trait_dispatch_works() {
        let (_tmp, db) = temp_db();
        let backend: &dyn StateBackend = &db;

        assert_eq!(backend.schema_version().unwrap(), 16);

        let sid = backend.create_session(1, "localhost", None).unwrap();

        let jobs = vec![JobRecord {
            id: "j1".into(),
            rule_name: "build".into(),
            wildcards: "{}".into(),
            tags: "{}".into(),
            cache_key: None,
            run_id: None,
        }];
        backend.register_jobs(&jobs).unwrap();
        assert!(backend.claim_job("j1", &sid).unwrap());
        backend.complete_job("j1", &sid, 0, "{}").unwrap();

        let counts = backend.job_counts().unwrap();
        assert_eq!(counts.completed, 1);

        let sessions = backend.active_sessions().unwrap();
        assert_eq!(sessions.len(), 1);
    }

    #[test]
    fn jobs_with_logs_failed_filter() {
        let (_tmp, db) = temp_db();
        let sid = db.create_session(1, "localhost", None).unwrap();

        let jobs = vec![
            JobRecord {
                id: "j1".into(),
                rule_name: "build".into(),
                wildcards: "{}".into(),
                tags: "{}".into(),
                cache_key: None,
                run_id: None,
            },
            JobRecord {
                id: "j2".into(),
                rule_name: "test".into(),
                wildcards: "{}".into(),
                tags: "{}".into(),
                cache_key: None,
                run_id: None,
            },
        ];
        db.register_jobs(&jobs).unwrap();

        // j1 succeeds, j2 fails
        db.claim_job("j1", &sid).unwrap();
        db.complete_job("j1", &sid, 0, "{}").unwrap();
        db.claim_job("j2", &sid).unwrap();
        db.fail_job("j2", &sid, 1).unwrap();

        // Without filter: both jobs returned.
        let all = db.jobs_with_logs(None, false).unwrap();
        assert_eq!(all.len(), 2);

        // With --failed filter: only the failed job.
        let failed = db.jobs_with_logs(None, true).unwrap();
        assert_eq!(failed.len(), 1);
        assert_eq!(failed[0].id, "j2");
        assert_eq!(failed[0].status, "failed");

        // With rule + failed filter.
        let build_failed = db.jobs_with_logs(Some("build"), true).unwrap();
        assert!(build_failed.is_empty());
        let test_failed = db.jobs_with_logs(Some("test"), true).unwrap();
        assert_eq!(test_failed.len(), 1);
    }

    #[test]
    fn current_jobs_returns_live_state() {
        let (_tmp, db) = temp_db();
        let sid = db.create_session(1, "localhost", None).unwrap();

        let jobs = vec![
            JobRecord {
                id: "j1".into(),
                rule_name: "build".into(),
                wildcards: "{}".into(),
                tags: "{}".into(),
                cache_key: Some("ck1".into()),
                run_id: None,
            },
            JobRecord {
                id: "j2".into(),
                rule_name: "test".into(),
                wildcards: "{}".into(),
                tags: "{}".into(),
                cache_key: None,
                run_id: None,
            },
        ];
        db.register_jobs(&jobs).unwrap();
        db.claim_job("j1", &sid).unwrap();
        db.complete_job("j1", &sid, 0, r#"{"out":"abc"}"#).unwrap();

        let current = db.current_jobs().unwrap();
        assert_eq!(current.len(), 2);
        assert_eq!(current[0].job_id, "j1");
        assert_eq!(current[0].status, "completed");
        assert_eq!(
            current[0].output_hashes.as_deref(),
            Some(r#"{"out":"abc"}"#)
        );
        assert_eq!(current[1].job_id, "j2");
        assert_eq!(current[1].status, "pending");

        assert_eq!(db.current_job_count().unwrap(), 2);
    }

    #[test]
    fn snapshot_diff_against_current_state() {
        let (_tmp, db) = temp_db();
        let sid = db.create_session(1, "localhost", None).unwrap();

        // Register jobs and create a snapshot while j1 is pending.
        let jobs = vec![
            JobRecord {
                id: "j1".into(),
                rule_name: "build".into(),
                wildcards: "{}".into(),
                tags: "{}".into(),
                cache_key: None,
                run_id: None,
            },
            JobRecord {
                id: "j2".into(),
                rule_name: "test".into(),
                wildcards: "{}".into(),
                tags: "{}".into(),
                cache_key: None,
                run_id: None,
            },
        ];
        db.register_jobs(&jobs).unwrap();
        db.create_snapshot("before", None, None).unwrap();

        // Now advance j1 to completed — current state diverges from snapshot.
        db.claim_job("j1", &sid).unwrap();
        db.complete_job("j1", &sid, 0, r#"{"out":"hash"}"#).unwrap();

        let snap_jobs = db.snapshot_jobs("before").unwrap();
        let current = db.current_jobs().unwrap();

        // Snapshot has j1 as pending; current has j1 as completed.
        assert_eq!(snap_jobs[0].status, "pending");
        assert_eq!(current[0].status, "completed");
        // j2 unchanged in both.
        assert_eq!(snap_jobs[1].status, "pending");
        assert_eq!(current[1].status, "pending");
    }

    #[test]
    fn gate_operations_use_safe_timestamp() {
        // Regression test for ox-qbi: gate operations must not panic
        // on clock anomalies. They should use unix_now() (unwrap_or_default)
        // instead of raw .unwrap() on duration_since(UNIX_EPOCH).
        let (_tmp, db) = temp_db();

        // register_gate should succeed and return a valid id
        let gate_id = db.register_gate("deploy", Some("run-1")).unwrap().unwrap();
        assert!(gate_id > 0);

        // list_gates should show the pending gate with a non-zero timestamp
        let gates = db.list_gates().unwrap();
        assert_eq!(gates.len(), 1);
        assert_eq!(gates[0].name, "deploy");
        assert_eq!(gates[0].run_id.as_deref(), Some("run-1"));
        assert_eq!(gates[0].status, "pending");
        assert!(gates[0].created_at > 0);

        // approve_gate should succeed
        let gate_id2 = db.register_gate("deploy", Some("run-2")).unwrap().unwrap();
        db.approve_gate(gate_id2, "admin", "looks good").unwrap();
        let gates = db.list_gates().unwrap();
        let approved = gates.iter().find(|g| g.id == gate_id2).unwrap();
        assert_eq!(approved.status, "approved");
        assert!(approved.decided_at.unwrap() > 0);

        // reject_gate should succeed
        let gate_id3 = db.register_gate("deploy", Some("run-3")).unwrap().unwrap();
        db.reject_gate(gate_id3, "admin", "not ready").unwrap();
        let gates = db.list_gates().unwrap();
        let rejected = gates.iter().find(|g| g.id == gate_id3).unwrap();
        assert_eq!(rejected.status, "rejected");
        assert!(rejected.decided_at.unwrap() > 0);
    }

    #[test]
    fn register_gate_is_idempotent_per_name_and_run() {
        let (_tmp, db) = temp_db();

        assert_eq!(db.gate_status("qc", Some("run-1")).unwrap(), None);
        let first = db.register_gate("qc", Some("run-1")).unwrap();
        assert!(first.is_some());
        // Second registration for the same run: no new record.
        assert_eq!(db.register_gate("qc", Some("run-1")).unwrap(), None);
        assert_eq!(
            db.gate_status("qc", Some("run-1")).unwrap().as_deref(),
            Some("pending")
        );

        // A decision sticks and still blocks re-registration for that run.
        db.approve_gate(first.unwrap(), "alice", "").unwrap();
        assert_eq!(db.register_gate("qc", Some("run-1")).unwrap(), None);
        assert_eq!(
            db.gate_status("qc", Some("run-1")).unwrap().as_deref(),
            Some("approved")
        );

        // Another run re-asks: a fresh pending record.
        assert!(db.register_gate("qc", Some("run-2")).unwrap().is_some());
        assert_eq!(
            db.gate_status("qc", Some("run-2")).unwrap().as_deref(),
            Some("pending")
        );
        assert_eq!(db.list_gates().unwrap().len(), 2);

        // Runless registration (run_id = None) is idempotent too.
        assert!(db.register_gate("qc", None).unwrap().is_some());
        assert_eq!(db.register_gate("qc", None).unwrap(), None);
    }

    #[test]
    fn resolve_pending_gate_accepts_name_or_id() {
        let (_tmp, db) = temp_db();
        let id = db
            .register_gate("qc_check", Some("run-1"))
            .unwrap()
            .unwrap();

        assert_eq!(db.resolve_pending_gate("qc_check").unwrap(), id);
        assert_eq!(db.resolve_pending_gate(&id.to_string()).unwrap(), id);

        let err = db.resolve_pending_gate("nope").unwrap_err().to_string();
        assert!(err.contains("no pending gate named 'nope'"), "{err}");
        let err = db.resolve_pending_gate("9999").unwrap_err().to_string();
        assert!(err.contains("no pending gate with id 9999"), "{err}");

        // Once decided, the gate is no longer resolvable (nothing to decide).
        db.approve_gate(id, "a", "").unwrap();
        assert!(db.resolve_pending_gate("qc_check").is_err());
        assert!(
            db.approve_gate(id, "a", "").is_err(),
            "double decision refused"
        );

        // Two runs waiting on the same gate: the name is ambiguous, ids work.
        let a = db
            .register_gate("qc_check", Some("run-2"))
            .unwrap()
            .unwrap();
        let b = db
            .register_gate("qc_check", Some("run-3"))
            .unwrap()
            .unwrap();
        let err = db.resolve_pending_gate("qc_check").unwrap_err().to_string();
        assert!(err.contains("2 pending gates"), "{err}");
        assert!(
            err.contains(&a.to_string()) && err.contains(&b.to_string()),
            "{err}"
        );
        assert_eq!(db.resolve_pending_gate(&b.to_string()).unwrap(), b);
    }

    #[test]
    fn pending_jobs_with_blockers_shows_unsatisfied_deps() {
        let (_tmp, db) = temp_db();
        let sid = db.create_session(1, "localhost", None).unwrap();

        // DAG: build -> test -> deploy
        let jobs = vec![
            JobRecord {
                id: "build".into(),
                rule_name: "build".into(),
                wildcards: "{}".into(),
                tags: "{}".into(),
                cache_key: None,
                run_id: None,
            },
            JobRecord {
                id: "test".into(),
                rule_name: "test".into(),
                wildcards: "{}".into(),
                tags: "{}".into(),
                cache_key: None,
                run_id: None,
            },
            JobRecord {
                id: "deploy".into(),
                rule_name: "deploy".into(),
                wildcards: "{}".into(),
                tags: "{}".into(),
                cache_key: None,
                run_id: None,
            },
        ];
        db.register_jobs(&jobs).unwrap();
        let edges = vec![
            ("build".to_string(), "test".to_string()),
            ("test".to_string(), "deploy".to_string()),
        ];
        db.register_edges(&["test".into(), "deploy".into()], &edges)
            .unwrap();

        // Initially all pending: test blocked by build, deploy blocked by test.
        let pending = db.pending_jobs_with_blockers().unwrap();
        assert_eq!(pending.len(), 3);
        let build_p = pending.iter().find(|j| j.id == "build").unwrap();
        assert!(build_p.waiting_for.is_empty()); // no upstream
        let test_p = pending.iter().find(|j| j.id == "test").unwrap();
        assert_eq!(test_p.waiting_for, vec!["build"]);
        let deploy_p = pending.iter().find(|j| j.id == "deploy").unwrap();
        assert_eq!(deploy_p.waiting_for, vec!["test"]);

        // Complete build -> test should now only be blocked by nothing (build done).
        db.claim_job("build", &sid).unwrap();
        db.complete_job("build", &sid, 0, "{}").unwrap();
        let pending = db.pending_jobs_with_blockers().unwrap();
        assert_eq!(pending.len(), 2); // build is no longer pending
        let test_p = pending.iter().find(|j| j.id == "test").unwrap();
        assert!(test_p.waiting_for.is_empty()); // build is completed
        let deploy_p = pending.iter().find(|j| j.id == "deploy").unwrap();
        assert_eq!(deploy_p.waiting_for, vec!["test"]); // test still pending
    }

    #[test]
    fn cancel_job_ids_targets_specific_jobs() {
        let (_tmp, db) = temp_db();
        let sid = db.create_session(1, "localhost", None).unwrap();

        let jobs = vec![
            JobRecord {
                id: "j1".into(),
                rule_name: "build".into(),
                wildcards: "{}".into(),
                tags: "{}".into(),
                cache_key: None,
                run_id: None,
            },
            JobRecord {
                id: "j2".into(),
                rule_name: "test".into(),
                wildcards: "{}".into(),
                tags: "{}".into(),
                cache_key: None,
                run_id: None,
            },
            JobRecord {
                id: "j3".into(),
                rule_name: "deploy".into(),
                wildcards: "{}".into(),
                tags: "{}".into(),
                cache_key: None,
                run_id: None,
            },
        ];
        db.register_jobs(&jobs).unwrap();

        // j1 running, j2 pending, j3 completed
        db.claim_job("j1", &sid).unwrap();
        db.claim_job("j3", &sid).unwrap();
        db.complete_job("j3", &sid, 0, "{}").unwrap();

        // Cancel j1 (running) and j2 (pending) by explicit IDs.
        let cancelled = db
            .cancel_job_ids(&["j1".into(), "j2".into(), "j3".into()])
            .unwrap();

        // j3 was already completed, so only j1 and j2 should be cancelled.
        assert_eq!(cancelled.len(), 2);
        assert!(cancelled.contains(&"j1".into()));
        assert!(cancelled.contains(&"j2".into()));

        assert_eq!(db.job_status("j1").unwrap(), Some("cancelled".into()));
        assert_eq!(db.job_status("j2").unwrap(), Some("cancelled".into()));
        assert_eq!(db.job_status("j3").unwrap(), Some("completed".into()));
    }

    #[test]
    fn cancel_job_ids_empty_input() {
        let (_tmp, db) = temp_db();
        let cancelled = db.cancel_job_ids(&[]).unwrap();
        assert!(cancelled.is_empty());
    }

    // -----------------------------------------------------------------------
    // Guarded state transition tests
    // -----------------------------------------------------------------------

    #[test]
    fn complete_job_only_from_running() {
        let (_tmp, db) = temp_db();
        let sid = db.create_session(1, "localhost", None).unwrap();

        let jobs = vec![
            JobRecord {
                id: "j1".into(),
                rule_name: "r".into(),
                wildcards: "{}".into(),
                tags: "{}".into(),
                cache_key: None,
                run_id: None,
            },
            JobRecord {
                id: "j2".into(),
                rule_name: "r".into(),
                wildcards: "{}".into(),
                tags: "{}".into(),
                cache_key: None,
                run_id: None,
            },
        ];
        db.register_jobs(&jobs).unwrap();

        // Completing a pending job must fail (not running).
        assert!(!db.complete_job("j1", &sid, 0, "{}").unwrap());
        assert_eq!(db.job_status("j1").unwrap().as_deref(), Some("pending"));

        // Claim j1 → running, then complete → true.
        db.claim_job("j1", &sid).unwrap();
        assert!(db.complete_job("j1", &sid, 0, "{}").unwrap());
        assert_eq!(db.job_status("j1").unwrap().as_deref(), Some("completed"));

        // Completing an already-completed job must return false.
        assert!(!db.complete_job("j1", &sid, 0, "{}").unwrap());

        // Completing a nonexistent job must return false.
        assert!(!db.complete_job("j999", &sid, 0, "{}").unwrap());
    }

    #[test]
    fn fail_job_only_from_running() {
        let (_tmp, db) = temp_db();
        let sid = db.create_session(1, "localhost", None).unwrap();

        let jobs = vec![JobRecord {
            id: "j1".into(),
            rule_name: "r".into(),
            wildcards: "{}".into(),
            tags: "{}".into(),
            cache_key: None,
            run_id: None,
        }];
        db.register_jobs(&jobs).unwrap();

        // Failing a pending job must fail.
        assert!(!db.fail_job("j1", &sid, 1).unwrap());
        assert_eq!(db.job_status("j1").unwrap().as_deref(), Some("pending"));

        // Claim → running, then fail → true.
        db.claim_job("j1", &sid).unwrap();
        assert!(db.fail_job("j1", &sid, 1).unwrap());
        assert_eq!(db.job_status("j1").unwrap().as_deref(), Some("failed"));

        // Failing an already-failed job must return false.
        assert!(!db.fail_job("j1", &sid, 1).unwrap());
    }

    #[test]
    fn skip_job_from_pending_or_completed() {
        let (_tmp, db) = temp_db();
        let sid = db.create_session(1, "localhost", None).unwrap();

        let jobs = vec![
            JobRecord {
                id: "j1".into(),
                rule_name: "r".into(),
                wildcards: "{}".into(),
                tags: "{}".into(),
                cache_key: None,
                run_id: None,
            },
            JobRecord {
                id: "j2".into(),
                rule_name: "r".into(),
                wildcards: "{}".into(),
                tags: "{}".into(),
                cache_key: None,
                run_id: None,
            },
        ];
        db.register_jobs(&jobs).unwrap();

        // Skipping a pending job succeeds (status becomes completed+cached).
        assert!(db.skip_job("j1").unwrap());
        assert_eq!(db.job_status("j1").unwrap().as_deref(), Some("completed"));

        // Skipping an already-completed job records the cache hit again:
        // from the second run onwards the row a previous run left behind is
        // the only row there is (#12).
        db.conn
            .execute("UPDATE jobs SET cached = 0 WHERE id = 'j1'", [])
            .unwrap();
        assert!(db.skip_job("j1").unwrap());
        assert_eq!(db.job_status("j1").unwrap().as_deref(), Some("completed"));
        let cached: i64 = db
            .conn
            .query_row("SELECT cached FROM jobs WHERE id = 'j1'", [], |r| r.get(0))
            .unwrap();
        assert_eq!(cached, 1, "a cache hit on a completed row must be recorded");

        // Skipping a running job must return false — a row a live peer is
        // executing is not ours to terminalize (ADR-012).
        db.claim_job("j2", &sid).unwrap();
        assert!(!db.skip_job("j2").unwrap());
        assert_eq!(db.job_status("j2").unwrap().as_deref(), Some("running"));

        // Nor is a failed row: a failure must not be laundered into a hit.
        db.fail_job("j2", &sid, 1).unwrap();
        assert!(!db.skip_job("j2").unwrap());
        assert_eq!(db.job_status("j2").unwrap().as_deref(), Some("failed"));
    }

    /// `(status, cached, started_at, completed_at, exit_code)` of `job_id`.
    #[allow(clippy::type_complexity)]
    fn row_state(
        db: &StateDb,
        job_id: &str,
    ) -> (String, i64, Option<u64>, Option<u64>, Option<i32>) {
        db.conn
            .query_row(
                "SELECT status, cached, started_at, completed_at, exit_code
                 FROM jobs WHERE id = ?1",
                [job_id],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)),
            )
            .unwrap()
    }

    #[test]
    fn exclude_job_records_neither_a_cache_hit_nor_an_execution() {
        let (_tmp, db) = temp_db();
        let sid = db.create_session(1, "localhost", None).unwrap();
        let record = |id: &str| JobRecord {
            id: id.into(),
            rule_name: "r".into(),
            wildcards: "{}".into(),
            tags: "{}".into(),
            cache_key: None,
            run_id: None,
        };
        db.register_jobs(&[record("new"), record("hit"), record("ran"), record("live")])
            .unwrap();

        // A row this database has never settled.
        assert!(db.exclude_job("new").unwrap());
        assert_eq!(
            row_state(&db, "new"),
            ("skipped".into(), 0, None, None, None)
        );

        // A cache hit, and an execution, left by an earlier run.
        db.skip_job("hit").unwrap();
        db.claim_job("ran", &sid).unwrap();
        db.complete_job("ran", &sid, 0, "{}").unwrap();
        for id in ["hit", "ran"] {
            assert!(db.exclude_job(id).unwrap());
            assert_eq!(row_state(&db, id), ("skipped".into(), 0, None, None, None));
        }

        // A row a peer is executing is not this run's to settle (ADR-012).
        db.claim_job("live", &sid).unwrap();
        assert!(!db.exclude_job("live").unwrap());
        assert_eq!(db.job_status("live").unwrap().as_deref(), Some("running"));

        // A later run that hits the cache for an excluded job records it.
        assert!(db.skip_job("new").unwrap());
        assert_eq!(row_state(&db, "new").0, "completed");
        assert_eq!(row_state(&db, "new").1, 1);
    }
}
