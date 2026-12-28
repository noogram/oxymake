//! Cache store — persistence and lookup for cached job results.
//!
//! The [`CacheStore`] stores cache entries in a SQLite database, mapping
//! cache keys to [`CacheEntry`] records. Each record tracks the content
//! hashes and mtime/size metadata of a job's output files, enabling fast
//! hit/miss determination on subsequent runs.
//!
//! Previously this was backed by a JSON manifest that was loaded entirely
//! into memory. The SQLite backend avoids unbounded memory growth for
//! long-lived projects with many cached targets.

use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};

use rusqlite::{Connection, TransactionBehavior, params};
use serde::{Deserialize, Serialize};

use ox_core::filesystem::{JournalMode, NetworkFilesystem, SqliteFailure};
use ox_core::model::{ContentHash, PlatformScope};
use ox_core::output_visibility::output_exists;

use crate::error::CacheError;
use crate::hash;
use crate::strategy::CacheValidation;

/// Cached record for a completed job.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CacheEntry {
    /// The cache key that produced this entry.
    pub cache_key: ContentHash,
    /// Map from output file path (canonical string) to its content hash.
    pub output_hashes: BTreeMap<String, ContentHash>,
    /// Map from output file path to (mtime_secs, size) for the fast path.
    pub output_mtimes: BTreeMap<String, (u64, u64)>,
    /// Unix timestamp (seconds) when this job completed.
    pub completed_at: u64,
    /// Provenance metadata for cache correctness (Stage 2).
    pub provenance: Option<ox_core::model::ArtifactProvenance>,
    /// Platform on which the outputs were originally produced.
    #[serde(default)]
    pub platform: Option<String>,
    /// Platform scope in force when the cache key was computed.
    #[serde(default)]
    pub platform_scope: Option<PlatformScope>,
    /// Whether this entry was explicitly adopted through `ox cache-import`.
    #[serde(default)]
    pub adopted: bool,
    /// Whether this entry was restored through a remote computation entry.
    #[serde(default)]
    pub restored: bool,
}

type CacheEntryRow = (
    i64,
    Option<String>,
    Option<String>,
    Option<String>,
    Option<String>,
    Option<String>,
    i64,
    i64,
);

/// Result of checking whether a job's cached outputs are still valid.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CacheHitStatus {
    /// All outputs match their cached hashes — skip execution.
    Hit,
    /// No cache entry exists for this cache key (or entry is missing an output).
    Miss,
    /// A cached output file no longer exists on disk.
    OutputMissing {
        /// The path of the missing output file.
        path: String,
    },
    /// An output file's content hash differs from the stored hash.
    /// The stale cache entry has been removed — re-execution will self-heal.
    Mismatch {
        /// The path of the output whose hash didn't match.
        path: String,
    },
}

impl CacheHitStatus {
    /// Returns `true` if this is a cache hit.
    pub fn is_hit(&self) -> bool {
        matches!(self, Self::Hit)
    }
}

/// The cache store backed by a SQLite database.
///
/// The database lives at `<oxymake_dir>/cache/cache.db`. On first open,
/// any existing `manifest.json` is migrated automatically.
pub struct CacheStore {
    conn: Connection,
    /// Kept for legacy migration detection.
    cache_dir: PathBuf,
    /// How output files are validated against cache entries.
    validation: CacheValidation,
    /// In-memory session cache for input file hashes (avoids repeated SQLite lookups).
    input_memo: HashMap<PathBuf, Memo>,
    /// Whether this store was opened read-only. A reader cannot write the
    /// marker a missing output leaves behind, and does not need to: the
    /// marker only serves a comparison made after a rebuild (#19), which no
    /// reader makes. Without this, the write fails and reading a project
    /// whose output was deleted reports no cache entry instead of the
    /// missing output (#98).
    read_only: bool,
}

/// What a memoized input hash was computed from.
///
/// A run can be long: a job may start hours after the hash of its inputs was
/// taken. The entry therefore carries the size and the modification time the
/// file had, and counts only while the file still has them (#95).
struct Memo {
    hash: ContentHash,
    mtime: u64,
    size: u64,
}

/// Which journal `conn` is on now.
fn current_journal_mode(conn: &Connection) -> Option<JournalMode> {
    let value: String = conn
        .query_row("PRAGMA journal_mode", [], |row| row.get(0))
        .ok()?;
    JournalMode::from_pragma(&value)
}

/// Put `conn` on `wanted`, and report the journal it ended up on.
///
/// The switch needs an exclusive lock that SQLite does not route through
/// `busy_timeout`. Going to WAL waits ~30 s for a peer that is creating the
/// same fresh database; coming out of WAL does not wait at all, because
/// whoever holds the lock is a process using the cache and a reading
/// command must not stop for it. The database then stays in WAL, with one
/// warning, and the next opening tries again.
fn set_journal_mode(
    conn: &Connection,
    wanted: JournalMode,
    path: &Path,
    fs: Option<&NetworkFilesystem>,
) -> Result<JournalMode, CacheError> {
    if current_journal_mode(conn) == Some(wanted) {
        return Ok(wanted);
    }
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    loop {
        let err = match conn.pragma_update(None, "journal_mode", wanted.pragma_value()) {
            Ok(()) => return Ok(wanted),
            Err(err) => err,
        };
        if failure_kind(&err) != SqliteFailure::Busy {
            return Err(sqlite_error("sqlite pragma", err, path, fs));
        }
        if wanted == JournalMode::Rollback {
            ox_core::filesystem::warn_once(&ox_core::filesystem::wal_conversion_blocked_warning(
                fs, path,
            ));
            return Ok(JournalMode::Wal);
        }
        if std::time::Instant::now() >= deadline {
            return Err(sqlite_error("sqlite pragma", err, path, fs));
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

/// Turn a SQLite failure into the message an operator can act on: a
/// filesystem that serves no file lock answers SQLite with an I/O error,
/// which on its own says nothing about the mount option to ask for.
fn sqlite_error(
    context: &str,
    err: rusqlite::Error,
    path: &Path,
    fs: Option<&NetworkFilesystem>,
) -> CacheError {
    if let Some(fs) = fs
        && ox_core::filesystem::is_missing_lock_failure(fs, failure_kind(&err))
    {
        return CacheError::NoFileLocks {
            message: ox_core::filesystem::lock_failure_message(
                fs,
                path,
                ox_core::filesystem::LockKind::Fcntl,
            ),
            source: err,
        };
    }
    CacheError::Manifest(format!("{context}: {err}"))
}

/// Add cache-entry provenance columns introduced after the original SQLite
/// schema. An immediate transaction serializes concurrent openers between the
/// column check and `ALTER TABLE`, so a second process cannot replay a peer's
/// migration.
fn migrate_cache_entry_schema(conn: &mut Connection) -> Result<(), CacheError> {
    let tx = conn
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .map_err(|e| CacheError::Manifest(format!("sqlite migration tx: {e}")))?;

    for (column, definition) in [
        ("platform", "TEXT"),
        ("platform_scope", "TEXT"),
        ("adopted", "INTEGER NOT NULL DEFAULT 0"),
        ("restored", "INTEGER NOT NULL DEFAULT 0"),
    ] {
        let exists: bool = tx
            .query_row(
                "SELECT EXISTS(
                    SELECT 1 FROM pragma_table_info('cache_entries') WHERE name = ?1
                )",
                params![column],
                |row| row.get(0),
            )
            .map_err(|e| CacheError::Manifest(format!("sqlite migration inspect: {e}")))?;
        if !exists {
            tx.execute(
                &format!("ALTER TABLE cache_entries ADD COLUMN {column} {definition}"),
                [],
            )
            .map_err(|e| CacheError::Manifest(format!("sqlite migration: {e}")))?;
        }
    }

    tx.commit()
        .map_err(|e| CacheError::Manifest(format!("sqlite migration commit: {e}")))
}

impl CacheStore {
    /// Open or create the cache store.
    ///
    /// If a legacy `manifest.json` exists, it is migrated into SQLite and
    /// then renamed to `manifest.json.migrated`. The parent directories
    /// are created as needed.
    /// Open or create the cache store with the default validation strategy.
    pub fn open(oxymake_dir: &Path) -> Result<Self, CacheError> {
        Self::open_with(oxymake_dir, CacheValidation::default())
    }

    /// Open an existing SQLite cache for diagnostics without creating or
    /// migrating it. Input hashes may be memoized in memory, but SQLite rejects
    /// writes, including lookup self-healing and persistent hash updates.
    pub fn open_read_only(
        oxymake_dir: &Path,
        validation: CacheValidation,
    ) -> Result<Self, CacheError> {
        let cache_dir = oxymake_dir.join("cache");
        let conn = Connection::open_with_flags(
            cache_dir.join("cache.db"),
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
        )
        .map_err(|e| CacheError::Manifest(format!("sqlite read-only open: {e}")))?;
        Ok(Self {
            conn,
            cache_dir,
            validation,
            input_memo: HashMap::new(),
            read_only: true,
        })
    }

    /// Open or create the cache store with a specific validation strategy.
    pub fn open_with(oxymake_dir: &Path, validation: CacheValidation) -> Result<Self, CacheError> {
        let cache_dir = oxymake_dir.join("cache");
        std::fs::create_dir_all(&cache_dir)?;
        let db_path = cache_dir.join("cache.db");

        // WAL shares memory between the processes that open the database,
        // which a network filesystem does not provide between hosts, so a
        // cache on one takes the rollback journal instead. One function
        // answers for both databases; `OX_SQLITE_JOURNAL` decides instead.
        let (wanted, fs) = ox_core::filesystem::journal_for_path(&db_path)?;

        let mut conn = Connection::open(&db_path)
            .map_err(|e| sqlite_error("sqlite open", e, &db_path, fs.as_ref()))?;

        // Wait for a peer's lock instead of failing: two `ox run` starting
        // together in a fresh directory otherwise race the journal switch
        // and the schema creation below, and the loser reports the manifest
        // as "corrupted: database is locked".
        conn.busy_timeout(std::time::Duration::from_secs(30))
            .map_err(|e| sqlite_error("sqlite busy_timeout", e, &db_path, fs.as_ref()))?;

        set_journal_mode(&conn, wanted, &db_path, fs.as_ref())?;
        if let Some(fs) = fs.as_ref() {
            // Locks that stop at the node keep two processes of this host
            // apart and nothing else, so only one host may use the project.
            ox_core::filesystem::warn_if_node_local(
                fs,
                &db_path,
                ox_core::filesystem::LockKind::Fcntl,
            );
        }

        // NOTE: The `mtime_secs` column now stores nanoseconds (not seconds)
        // for sub-second precision. The column name is kept for backward
        // compatibility with existing databases. Old entries with second-level
        // values will fail the mtime fast-path check and fall through to a
        // full content hash verification, then get re-recorded with nanos.
        conn.execute_batch(
            "CREATE TABLE IF NOT EXISTS cache_entries (
                cache_key   TEXT PRIMARY KEY,
                completed_at INTEGER NOT NULL,
                reproducibility_class TEXT,
                input_hashes_json TEXT,
                job_spec_hash TEXT,
                platform TEXT,
                platform_scope TEXT,
                adopted INTEGER NOT NULL DEFAULT 0
            );
            CREATE TABLE IF NOT EXISTS output_records (
                cache_key    TEXT NOT NULL,
                path         TEXT NOT NULL,
                content_hash TEXT NOT NULL,
                mtime_secs   INTEGER NOT NULL,
                size         INTEGER NOT NULL,
                PRIMARY KEY (cache_key, path),
                FOREIGN KEY (cache_key) REFERENCES cache_entries(cache_key) ON DELETE CASCADE
            );
            CREATE TABLE IF NOT EXISTS input_file_hashes (
                path         TEXT PRIMARY KEY,
                content_hash TEXT NOT NULL,
                mtime_nanos  INTEGER NOT NULL,
                size         INTEGER NOT NULL
            );",
        )
        .map_err(|e| CacheError::Manifest(format!("sqlite schema: {e}")))?;

        migrate_cache_entry_schema(&mut conn)?;

        // Enable foreign key enforcement (required per-connection in SQLite).
        conn.pragma_update(None, "foreign_keys", "ON")
            .map_err(|e| CacheError::Manifest(format!("sqlite pragma: {e}")))?;

        let mut store = Self {
            conn,
            cache_dir,
            validation,
            input_memo: HashMap::new(),
            read_only: false,
        };
        store.migrate_json_if_needed()?;
        Ok(store)
    }

    /// Migrate a legacy `manifest.json` into SQLite if it exists.
    fn migrate_json_if_needed(&mut self) -> Result<(), CacheError> {
        let manifest_path = self.cache_dir.join("manifest.json");
        if !manifest_path.exists() {
            return Ok(());
        }

        let data = std::fs::read_to_string(&manifest_path)?;
        if data.trim().is_empty() {
            // Empty manifest — just remove it.
            let migrated = self.cache_dir.join("manifest.json.migrated");
            std::fs::rename(&manifest_path, &migrated)?;
            return Ok(());
        }

        let entries: BTreeMap<String, CacheEntry> =
            serde_json::from_str(&data).map_err(|e| CacheError::Manifest(e.to_string()))?;

        let tx = self
            .conn
            .transaction()
            .map_err(|e| CacheError::Manifest(format!("sqlite tx: {e}")))?;

        for entry in entries.values() {
            tx.execute(
                "INSERT OR REPLACE INTO cache_entries (cache_key, completed_at) VALUES (?1, ?2)",
                params![entry.cache_key.as_str(), entry.completed_at as i64],
            )
            .map_err(|e| CacheError::Manifest(format!("sqlite insert: {e}")))?;

            for (path, content_hash) in &entry.output_hashes {
                let (mt, sz) = entry.output_mtimes.get(path).copied().unwrap_or((0, 0));
                tx.execute(
                    "INSERT OR REPLACE INTO output_records
                     (cache_key, path, content_hash, mtime_secs, size)
                     VALUES (?1, ?2, ?3, ?4, ?5)",
                    params![
                        entry.cache_key.as_str(),
                        path,
                        content_hash.as_str(),
                        mt as i64,
                        sz as i64,
                    ],
                )
                .map_err(|e| CacheError::Manifest(format!("sqlite insert: {e}")))?;
            }
        }

        tx.commit()
            .map_err(|e| CacheError::Manifest(format!("sqlite commit: {e}")))?;

        // Rename instead of delete so the user can recover if needed.
        let migrated = self.cache_dir.join("manifest.json.migrated");
        std::fs::rename(&manifest_path, &migrated)?;
        Ok(())
    }

    /// Check if a job's outputs are up-to-date with respect to the cache.
    ///
    /// Returns `true` if:
    /// 1. A cache entry exists for this cache key.
    /// 2. All output files in `outputs` still exist on disk.
    /// 3. All output files match their stored metadata or content hashes.
    ///
    /// Uses an mtime+size fast path: when a file's modification time and size
    /// match the values recorded at cache time, the stored content hash is
    /// trusted without re-reading the file. Only when metadata differs does
    /// the method fall back to a full BLAKE3 content hash verification.
    #[tracing::instrument(
        name = "cache.lookup",
        skip_all,
        fields(cache_key = %cache_key.as_str(), output_count = outputs.len()),
    )]
    pub fn is_cached(
        &self,
        cache_key: &ContentHash,
        outputs: &[&Path],
    ) -> Result<bool, CacheError> {
        // Check the entry exists.
        let exists: bool = self
            .conn
            .query_row(
                "SELECT 1 FROM cache_entries WHERE cache_key = ?1",
                params![cache_key.as_str()],
                |_| Ok(true),
            )
            .unwrap_or(false);

        if !exists {
            tracing::debug!(
                target: "ox.cache",
                counter = "cache.lookup.miss",
                "miss: no entry"
            );
            return Ok(false);
        }

        for path in outputs {
            let key = path.to_string_lossy().to_string();

            let row: Option<(String, i64, i64)> = self
                .conn
                .query_row(
                    "SELECT content_hash, mtime_secs, size FROM output_records
                     WHERE cache_key = ?1 AND path = ?2",
                    params![cache_key.as_str(), &key],
                    |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
                )
                .ok();

            let (expected_hash, cached_mtime, cached_size) = match row {
                Some((h, mt, sz)) => (h, mt as u64, sz as u64),
                None => return Ok(false),
            };

            if !output_exists(path) {
                return Ok(false);
            }

            match self.validation {
                CacheValidation::Mtime => {
                    // Only check mtime + size — skip hashing entirely.
                    if !hash::mtime_matches(path, cached_mtime, cached_size) {
                        return Ok(false);
                    }
                }
                CacheValidation::MtimeHash => {
                    // Fast path: if mtime and size match, trust stored hash.
                    if hash::mtime_matches(path, cached_mtime, cached_size) {
                        continue;
                    }
                    // Slow path: metadata changed — verify content hash.
                    let actual_hash = hash::hash_file(path)?;
                    if actual_hash.as_str() != expected_hash {
                        return Ok(false);
                    }
                }
                CacheValidation::ContentHash => {
                    // Always hash, ignore mtime.
                    let actual_hash = hash::hash_file(path)?;
                    if actual_hash.as_str() != expected_hash {
                        return Ok(false);
                    }
                }
            }
        }

        tracing::debug!(
            target: "ox.cache",
            counter = "cache.lookup.hit",
            "hit"
        );
        Ok(true)
    }

    /// Check cache status with self-healing: if an output hash mismatch is
    /// detected, the stale cache entry is removed so the job will re-execute.
    ///
    /// Returns a [`CacheHitStatus`] that distinguishes between a clean miss,
    /// a missing output file, and a content hash mismatch. Missing outputs retain
    /// the entry's last successful hashes for rebuild comparison, but invalidate
    /// metadata trust persistently: a restored output must pass content validation
    /// before the entry can be reused in mtime+hash mode.
    ///
    /// Uses an mtime+size fast path: when a file's modification time and size
    /// match the values recorded at cache time, the stored content hash is
    /// trusted without re-reading the file. Only when metadata differs does
    /// the method fall back to a full BLAKE3 content hash verification (and
    /// self-heal on mismatch).
    pub fn check_cached(
        &mut self,
        cache_key: &ContentHash,
        outputs: &[&Path],
    ) -> Result<CacheHitStatus, CacheError> {
        let exists: bool = self
            .conn
            .query_row(
                "SELECT 1 FROM cache_entries WHERE cache_key = ?1",
                params![cache_key.as_str()],
                |_| Ok(true),
            )
            .unwrap_or(false);

        if !exists {
            return Ok(CacheHitStatus::Miss);
        }

        for path in outputs {
            let key = path.to_string_lossy().to_string();

            let row: Option<(String, i64, i64)> = self
                .conn
                .query_row(
                    "SELECT content_hash, mtime_secs, size FROM output_records
                     WHERE cache_key = ?1 AND path = ?2",
                    params![cache_key.as_str(), &key],
                    |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
                )
                .ok();

            let (expected_hash, cached_mtime, cached_size) = match row {
                Some((h, mt, sz)) => (h, mt as u64, sz as u64),
                None => return Ok(CacheHitStatus::Miss),
            };

            if !output_exists(path) {
                // Missing materialization is still a cache miss, but retain the
                // last successful hashes for comparison after a rebuild (#19).
                // Planning also calls this method, so the snapshot must survive
                // across separate plan/run invocations and failed rebuilds.
                // A negative size cannot match filesystem metadata. Mark every
                // output in the retained entry, including missing outputs after
                // this one that this check has not reached. Keep the marker until
                // a successful record replaces it.
                if !self.read_only {
                    self.conn
                        .execute(
                            "UPDATE output_records SET size = -1 WHERE cache_key = ?1",
                            params![cache_key.as_str()],
                        )
                        .map_err(|e| {
                            CacheError::Manifest(format!("sqlite invalidate metadata: {e}"))
                        })?;
                }
                return Ok(CacheHitStatus::OutputMissing { path: key });
            }

            match self.validation {
                CacheValidation::Mtime => {
                    // Only check mtime + size — skip hashing entirely.
                    if !hash::mtime_matches(path, cached_mtime, cached_size) {
                        self.remove_entry(cache_key);
                        return Ok(CacheHitStatus::Mismatch { path: key });
                    }
                }
                CacheValidation::MtimeHash => {
                    // Fast path: if mtime and size match, trust stored hash.
                    if hash::mtime_matches(path, cached_mtime, cached_size) {
                        continue;
                    }
                    // Slow path: metadata changed — verify content hash.
                    let actual_hash = hash::hash_file(path)?;
                    if actual_hash.as_str() != expected_hash {
                        self.remove_entry(cache_key);
                        return Ok(CacheHitStatus::Mismatch { path: key });
                    }
                }
                CacheValidation::ContentHash => {
                    // Always hash, ignore mtime.
                    let actual_hash = hash::hash_file(path)?;
                    if actual_hash.as_str() != expected_hash {
                        self.remove_entry(cache_key);
                        return Ok(CacheHitStatus::Mismatch { path: key });
                    }
                }
            }
        }

        Ok(CacheHitStatus::Hit)
    }

    /// Stateless mtime check — the Make/Snakemake approach.
    ///
    /// Returns [`CacheHitStatus::Hit`] when ALL outputs exist on disk and
    /// every output's mtime is strictly newer than the newest input mtime.
    /// No database lookup is performed — this is pure filesystem metadata.
    ///
    /// This is the correct behavior for [`CacheValidation::Mtime`] mode:
    /// zero dependency on cache.db or any other persistent state.
    ///
    /// # Security
    ///
    /// This check never reads file content. An output that was corrupted or
    /// replaced — even with same-size content — is declared a hit as long as
    /// its mtime is newer than the inputs'. That is why `Mtime` is **not**
    /// the default validation strategy and must never be used on a shared
    /// or multi-user cache; use `MtimeHash` (default) or `ContentHash`
    /// there. See SECURITY.md ("Cache integrity").
    pub fn check_mtime_stateless(
        inputs: &[&Path],
        outputs: &[&Path],
    ) -> Result<CacheHitStatus, CacheError> {
        // Find the newest input mtime.
        let mut max_input_mtime: u64 = 0;
        for path in inputs {
            if !path.exists() {
                // Input doesn't exist — can't determine freshness.
                return Ok(CacheHitStatus::Miss);
            }
            let (mt, _sz) = hash::file_meta(path)?;
            if mt > max_input_mtime {
                max_input_mtime = mt;
            }
        }

        // Check each output: must exist and be newer than all inputs.
        for path in outputs {
            let key = path.to_string_lossy().to_string();
            if !output_exists(path) {
                return Ok(CacheHitStatus::OutputMissing { path: key });
            }
            let (output_mt, _sz) = hash::file_meta(path)?;
            if output_mt <= max_input_mtime {
                return Ok(CacheHitStatus::Mismatch { path: key });
            }
        }

        Ok(CacheHitStatus::Hit)
    }

    /// Record a completed job's outputs in the cache.
    ///
    /// Hashes each output file and stores its content hash and mtime/size
    /// metadata under the given cache key.
    pub fn record(
        &mut self,
        cache_key: ContentHash,
        outputs: &[&Path],
        provenance: Option<&ox_core::model::ArtifactProvenance>,
        platform_scope: PlatformScope,
    ) -> Result<(), CacheError> {
        self.record_with_hashes(
            cache_key,
            outputs,
            provenance,
            platform_scope,
            &BTreeMap::new(),
        )
    }

    /// Record completed disk outputs, reusing hashes computed after execution.
    ///
    /// Supplied hashes must describe the current disk bytes, keyed by path.
    /// Outputs absent from `hashes` are hashed here. Metadata, provenance and
    /// platform attribution are recorded exactly as by [`Self::record`].
    #[tracing::instrument(
        name = "cache.record",
        skip_all,
        fields(cache_key = %cache_key.as_str(), output_count = outputs.len()),
    )]
    pub fn record_with_hashes(
        &mut self,
        cache_key: ContentHash,
        outputs: &[&Path],
        provenance: Option<&ox_core::model::ArtifactProvenance>,
        platform_scope: PlatformScope,
        hashes: &BTreeMap<String, ContentHash>,
    ) -> Result<(), CacheError> {
        tracing::debug!(
            target: "ox.cache",
            counter = "cache.record",
            "record"
        );
        let outputs = outputs
            .iter()
            .map(|path| {
                let hash = match hashes.get(path.to_string_lossy().as_ref()) {
                    Some(hash) => hash.clone(),
                    None => hash::hash_file(path)?,
                };
                Ok((*path, hash))
            })
            .collect::<Result<Vec<_>, CacheError>>()?;
        let platform = crate::key::current_platform();
        self.record_with_platform(
            cache_key,
            &outputs,
            provenance,
            &platform,
            platform_scope,
            false,
            false,
        )
    }

    /// Record verified outputs adopted from another machine.
    ///
    /// Unlike [`Self::record`], this preserves the producing platform supplied
    /// by the manifest instead of attributing the outputs to this machine.
    pub fn record_adopted(
        &mut self,
        cache_key: ContentHash,
        outputs: &[&Path],
        provenance: &ox_core::model::ArtifactProvenance,
        origin_platform: &str,
        platform_scope: PlatformScope,
    ) -> Result<(), CacheError> {
        let outputs = outputs
            .iter()
            .map(|path| Ok((*path, hash::hash_file(path)?)))
            .collect::<Result<Vec<_>, CacheError>>()?;
        self.record_with_platform(
            cache_key,
            &outputs,
            Some(provenance),
            origin_platform,
            platform_scope,
            true,
            false,
        )
    }

    /// Record outputs verified against a remote entry, preserving its origin.
    /// This is distinct from explicit adoption through `ox cache-import`.
    pub fn record_restored(
        &mut self,
        cache_key: ContentHash,
        outputs: &[&Path],
        provenance: &ox_core::model::ArtifactProvenance,
        origin_platform: &str,
        platform_scope: PlatformScope,
    ) -> Result<(), CacheError> {
        let outputs = outputs
            .iter()
            .map(|path| Ok((*path, hash::hash_file(path)?)))
            .collect::<Result<Vec<_>, CacheError>>()?;
        self.record_with_platform(
            cache_key,
            &outputs,
            Some(provenance),
            origin_platform,
            platform_scope,
            false,
            true,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn record_with_platform(
        &mut self,
        cache_key: ContentHash,
        outputs: &[(&Path, ContentHash)],
        provenance: Option<&ox_core::model::ArtifactProvenance>,
        platform: &str,
        platform_scope: PlatformScope,
        adopted: bool,
        restored: bool,
    ) -> Result<(), CacheError> {
        let completed_at = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();

        let tx = self
            .conn
            .transaction()
            .map_err(|e| CacheError::Manifest(format!("sqlite tx: {e}")))?;

        let (repro_class, input_hashes_json, job_spec_hash) = match provenance {
            Some(prov) => (
                Some(prov.reproducibility.to_string()),
                Some(serde_json::to_string(&prov.input_hashes).unwrap_or_default()),
                Some(prov.job_spec_hash.clone()),
            ),
            None => (None, None, None),
        };

        tx.execute(
            "INSERT OR REPLACE INTO cache_entries
                (cache_key, completed_at, reproducibility_class, input_hashes_json, job_spec_hash,
                 platform, platform_scope, adopted, restored)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
            params![
                cache_key.as_str(),
                completed_at as i64,
                repro_class,
                input_hashes_json,
                job_spec_hash,
                platform,
                platform_scope.to_string(),
                adopted,
                restored,
            ],
        )
        .map_err(|e| CacheError::Manifest(format!("sqlite insert: {e}")))?;

        // Remove old output records for this key (in case outputs changed).
        tx.execute(
            "DELETE FROM output_records WHERE cache_key = ?1",
            params![cache_key.as_str()],
        )
        .map_err(|e| CacheError::Manifest(format!("sqlite delete: {e}")))?;

        for (path, h) in outputs {
            let key = path.to_string_lossy().to_string();
            let (mt, sz) = hash::file_meta(path)?;
            tx.execute(
                "INSERT INTO output_records (cache_key, path, content_hash, mtime_secs, size)
                 VALUES (?1, ?2, ?3, ?4, ?5)",
                params![cache_key.as_str(), &key, h.as_str(), mt as i64, sz as i64],
            )
            .map_err(|e| CacheError::Manifest(format!("sqlite insert: {e}")))?;

            // Planning may have hashed this path before its producer ran.
            // Replace that input hash with the recorded output hash, including
            // the persistent fast path when the writer preserved metadata.
            let input_path = std::fs::canonicalize(path)?;
            tx.execute(
                "INSERT OR REPLACE INTO input_file_hashes (path, content_hash, mtime_nanos, size)
                 VALUES (?1, ?2, ?3, ?4)",
                params![
                    input_path.to_string_lossy(),
                    h.as_str(),
                    mt as i64,
                    sz as i64
                ],
            )
            .map_err(|e| CacheError::Manifest(format!("sqlite input hash: {e}")))?;
            self.input_memo.insert(
                input_path,
                Memo {
                    hash: h.clone(),
                    mtime: mt,
                    size: sz,
                },
            );
        }

        tx.commit()
            .map_err(|e| CacheError::Manifest(format!("sqlite commit: {e}")))?;
        Ok(())
    }

    /// Returns the validation strategy used by this cache store.
    pub fn validation(&self) -> CacheValidation {
        self.validation
    }

    /// Forget memoized and persisted input hashes after files are restored.
    ///
    /// Call this after replacing outputs without recording a new cache row.
    /// The next consumer then hashes the installed bytes, even if the restore
    /// preserved file metadata. Cache entries and their provenance are retained.
    pub fn invalidate_input_hashes(&mut self, paths: &[&Path]) -> Result<(), CacheError> {
        for path in paths {
            let path = std::fs::canonicalize(path)?;
            self.input_memo.remove(&path);
            self.conn
                .execute(
                    "DELETE FROM input_file_hashes WHERE path = ?1",
                    params![path.to_string_lossy()],
                )
                .map_err(|e| {
                    CacheError::Manifest(format!("sqlite input hash invalidation: {e}"))
                })?;
        }
        Ok(())
    }

    /// Hash an input file with mtime-based fast path.
    ///
    /// Returns the BLAKE3 content hash of `path`, but avoids re-reading the
    /// file when the stored mtime+size match the current metadata. This turns
    /// repeated cache-key computations for large, unchanged input files into
    /// metadata checks instead of a full file read.
    ///
    /// Results are memoized in memory and persisted in SQLite for fast lookup
    /// across runs. Canonical paths share one hash across aliases; recording a
    /// produced output refreshes it. A memoized hash is believed only while
    /// the file still has the size and the modification time it was computed
    /// from, so that a job which starts long after its inputs were hashed is
    /// keyed on what it will actually read (#95).
    pub fn hash_input_cached(&mut self, path: &Path) -> Result<ContentHash, CacheError> {
        let input_path = std::fs::canonicalize(path)?;
        let path = input_path.as_path();

        // 1. Current file metadata (single stat call).
        let (current_mtime, current_size) = hash::file_meta(path)?;

        // 2. Session memo — no file read or SQLite lookup, as long as the file
        //    is the one that was hashed.
        if let Some(memo) = self.input_memo.get(path)
            && memo.mtime == current_mtime
            && memo.size == current_size
        {
            return Ok(memo.hash.clone());
        }

        // 3. Check SQLite for a stored hash with matching mtime+size.
        let key = path.to_string_lossy().to_string();
        let stored: Option<(String, i64, i64)> = self
            .conn
            .query_row(
                "SELECT content_hash, mtime_nanos, size FROM input_file_hashes WHERE path = ?1",
                params![&key],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .ok();

        if let Some((hash_str, stored_mtime, stored_size)) = stored
            && stored_mtime as u64 == current_mtime
            && stored_size as u64 == current_size
        {
            // A corrupted/forged stored hash falls through to re-hashing
            // instead of being trusted as-is.
            if let Ok(h) = ContentHash::from_hex(hash_str as String) {
                self.input_memo.insert(
                    path.to_path_buf(),
                    Memo {
                        hash: h.clone(),
                        mtime: current_mtime,
                        size: current_size,
                    },
                );
                return Ok(h);
            }
        }

        // 4. Slow path: full BLAKE3 hash.
        let h = hash::hash_file(path)?;

        // 5. Persist to SQLite (best-effort) and session memo.
        let _ = self.conn.execute(
            "INSERT OR REPLACE INTO input_file_hashes (path, content_hash, mtime_nanos, size)
             VALUES (?1, ?2, ?3, ?4)",
            params![&key, h.as_str(), current_mtime as i64, current_size as i64],
        );
        self.input_memo.insert(
            path.to_path_buf(),
            Memo {
                hash: h.clone(),
                mtime: current_mtime,
                size: current_size,
            },
        );
        Ok(h)
    }

    /// No-op for backward compatibility.
    ///
    /// With the SQLite backend, all mutations are committed immediately.
    /// Callers that previously called `save()` after mutations can continue
    /// to do so without changes.
    pub fn save(&self) -> Result<(), CacheError> {
        Ok(())
    }

    /// Invalidate all cache entries that reference any of the given output
    /// paths. Returns the number of entries removed.
    pub fn invalidate(&mut self, outputs: &[&Path]) -> usize {
        let keys_to_check: Vec<String> = outputs
            .iter()
            .map(|p| p.to_string_lossy().to_string())
            .collect();

        let mut removed = 0usize;
        for path in &keys_to_check {
            // Find all cache keys that have this output path.
            let cache_keys: Vec<String> = self
                .conn
                .prepare("SELECT DISTINCT cache_key FROM output_records WHERE path = ?1")
                .and_then(|mut stmt| {
                    stmt.query_map(params![path], |row| row.get(0))?
                        .collect::<Result<Vec<String>, _>>()
                })
                .unwrap_or_default();

            for ck in &cache_keys {
                let deleted = self
                    .conn
                    .execute(
                        "DELETE FROM cache_entries WHERE cache_key = ?1",
                        params![ck],
                    )
                    .unwrap_or(0);
                if deleted > 0 {
                    // Cascade doesn't fire on some builds; clean up explicitly.
                    let _ = self.conn.execute(
                        "DELETE FROM output_records WHERE cache_key = ?1",
                        params![ck],
                    );
                    removed += deleted;
                }
            }
        }
        removed
    }

    /// Collect every key that invalidation would remove, without mutating state.
    ///
    /// `None` selects all local entries. A path selection includes historical
    /// keys for each output, not only its most recent record. Invalid stored
    /// keys are skipped and passed to `warn_invalid` for caller diagnostics.
    pub fn invalidation_keys(
        &self,
        outputs: Option<&[&Path]>,
        mut warn_invalid: impl FnMut(&str),
    ) -> Result<Vec<ContentHash>, CacheError> {
        let query = || -> rusqlite::Result<Vec<String>> {
            if let Some(outputs) = outputs {
                let mut stmt = self
                    .conn
                    .prepare("SELECT DISTINCT cache_key FROM output_records WHERE path = ?1")?;
                let mut keys = std::collections::BTreeSet::new();
                for path in outputs {
                    for key in stmt.query_map(params![path.to_string_lossy().as_ref()], |row| {
                        row.get::<_, String>(0)
                    })? {
                        keys.insert(key?);
                    }
                }
                Ok(keys.into_iter().collect())
            } else {
                self.conn
                    .prepare("SELECT cache_key FROM cache_entries ORDER BY cache_key")?
                    .query_map([], |row| row.get(0))?
                    .collect()
            }
        };
        Ok(query()
            .map_err(|e| CacheError::Manifest(e.to_string()))?
            .into_iter()
            .filter_map(|key| match ContentHash::from_hex(key.clone()) {
                Ok(hash) => Some(hash),
                Err(_) => {
                    warn_invalid(&key);
                    None
                }
            })
            .collect())
    }

    /// Return all distinct output paths stored in the cache.
    pub fn all_output_paths(&self) -> Vec<PathBuf> {
        self.conn
            .prepare("SELECT DISTINCT path FROM output_records")
            .and_then(|mut stmt| {
                stmt.query_map([], |row| row.get::<_, String>(0))?
                    .collect::<Result<Vec<String>, _>>()
            })
            .unwrap_or_default()
            .into_iter()
            .map(PathBuf::from)
            .collect()
    }

    /// Remove all entries from the cache.
    pub fn clear(&mut self) {
        let _ = self
            .conn
            .execute_batch("DELETE FROM output_records; DELETE FROM cache_entries;");
    }

    /// Number of cached entries.
    pub fn len(&self) -> usize {
        self.conn
            .query_row("SELECT COUNT(*) FROM cache_entries", [], |row| {
                row.get::<_, i64>(0)
            })
            .unwrap_or(0) as usize
    }

    /// Whether the cache store is empty.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Get a cache entry by key.
    pub fn get(&self, cache_key: &ContentHash) -> Option<CacheEntry> {
        let row_data: CacheEntryRow = self
            .conn
            .query_row(
                "SELECT completed_at, reproducibility_class, input_hashes_json, job_spec_hash,
                        platform, platform_scope, adopted, restored
                 FROM cache_entries WHERE cache_key = ?1",
                params![cache_key.as_str()],
                |row| {
                    Ok((
                        row.get(0)?,
                        row.get(1)?,
                        row.get(2)?,
                        row.get(3)?,
                        row.get(4)?,
                        row.get(5)?,
                        row.get(6)?,
                        row.get(7)?,
                    ))
                },
            )
            .ok()?;

        let (
            completed_at,
            repro_class,
            input_hashes_json,
            job_spec_hash,
            platform,
            platform_scope,
            adopted,
            restored,
        ) = row_data;

        let provenance = match (repro_class, job_spec_hash) {
            (Some(rc), Some(jsh)) => {
                let reproducibility = match rc.as_str() {
                    "deterministic" => ox_core::model::ReproducibilityClass::Deterministic,
                    "seed_deterministic" => ox_core::model::ReproducibilityClass::SeedDeterministic,
                    "approximate" => ox_core::model::ReproducibilityClass::Approximate,
                    "non_reproducible" => ox_core::model::ReproducibilityClass::NonReproducible,
                    // Unknown variants default to NonReproducible (safest:
                    // prevents stale cache reuse if a new variant is added).
                    _ => ox_core::model::ReproducibilityClass::NonReproducible,
                };
                let input_hashes: Vec<(String, String)> = input_hashes_json
                    .and_then(|j| serde_json::from_str(&j).ok())
                    .unwrap_or_default();
                Some(ox_core::model::ArtifactProvenance {
                    input_hashes,
                    job_spec_hash: jsh,
                    reproducibility,
                })
            }
            _ => None,
        };

        let records: Vec<(String, String, i64, i64)> = self
            .conn
            .prepare(
                "SELECT path, content_hash, mtime_secs, size FROM output_records
                 WHERE cache_key = ?1",
            )
            .and_then(|mut stmt| {
                stmt.query_map(params![cache_key.as_str()], |row| {
                    Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?))
                })?
                .collect::<Result<Vec<_>, _>>()
            })
            .unwrap_or_default();

        let mut output_hashes = BTreeMap::new();
        let mut output_mtimes = BTreeMap::new();
        for (path, hash, mt, sz) in records {
            // A corrupted stored hash invalidates the whole entry (treated
            // as a cache miss) rather than being compared as a plain string.
            let hash = ContentHash::from_hex(hash as String).ok()?;
            output_hashes.insert(path.clone(), hash);
            output_mtimes.insert(path, (mt as u64, sz as u64));
        }

        Some(CacheEntry {
            cache_key: cache_key.clone(),
            output_hashes,
            output_mtimes,
            completed_at: completed_at as u64,
            provenance,
            platform,
            platform_scope: platform_scope.and_then(|scope| match scope.as_str() {
                "exact" => Some(PlatformScope::Exact),
                "any" => Some(PlatformScope::Any),
                _ => None,
            }),
            adopted: adopted != 0,
            restored: restored != 0,
        })
    }

    /// Find the cache entry that records `path` as an output.
    pub fn entry_for_output(&self, path: &Path) -> Option<CacheEntry> {
        let cache_key: String = self
            .conn
            .query_row(
                "SELECT records.cache_key
                 FROM output_records AS records
                 JOIN cache_entries AS entries ON entries.cache_key = records.cache_key
                 WHERE records.path = ?1
                 ORDER BY entries.completed_at DESC
                 LIMIT 1",
                params![path.to_string_lossy().as_ref()],
                |row| row.get(0),
            )
            .ok()?;
        self.get(&ContentHash::from_hex(cache_key).ok()?)
    }

    /// Count cache entries whose output files no longer exist on disk.
    pub fn count_orphans(&self) -> usize {
        let all_keys: Vec<String> = self
            .conn
            .prepare("SELECT cache_key FROM cache_entries")
            .and_then(|mut stmt| {
                stmt.query_map([], |row| row.get(0))?
                    .collect::<Result<Vec<String>, _>>()
            })
            .unwrap_or_default();

        let mut orphan_count = 0;
        for ck in &all_keys {
            let paths: Vec<String> = self
                .conn
                .prepare("SELECT path FROM output_records WHERE cache_key = ?1")
                .and_then(|mut stmt| {
                    stmt.query_map(params![ck], |row| row.get(0))?
                        .collect::<Result<Vec<String>, _>>()
                })
                .unwrap_or_default();

            if paths.iter().any(|p| !Path::new(p).exists()) {
                orphan_count += 1;
            }
        }
        orphan_count
    }

    /// Remove cache entries whose output files no longer exist on disk.
    /// Returns the number of entries removed.
    pub fn remove_orphans(&mut self) -> usize {
        let all_keys: Vec<String> = self
            .conn
            .prepare("SELECT cache_key FROM cache_entries")
            .and_then(|mut stmt| {
                stmt.query_map([], |row| row.get(0))?
                    .collect::<Result<Vec<String>, _>>()
            })
            .unwrap_or_default();

        let mut removed = 0;
        for ck in &all_keys {
            let paths: Vec<String> = self
                .conn
                .prepare("SELECT path FROM output_records WHERE cache_key = ?1")
                .and_then(|mut stmt| {
                    stmt.query_map(params![ck], |row| row.get(0))?
                        .collect::<Result<Vec<String>, _>>()
                })
                .unwrap_or_default();

            if paths.iter().any(|p| !Path::new(p).exists()) {
                let _ = self.conn.execute(
                    "DELETE FROM cache_entries WHERE cache_key = ?1",
                    params![ck],
                );
                let _ = self.conn.execute(
                    "DELETE FROM output_records WHERE cache_key = ?1",
                    params![ck],
                );
                removed += 1;
            }
        }
        removed
    }

    /// Remove a single cache entry and its output records.
    fn remove_entry(&mut self, cache_key: &ContentHash) {
        let _ = self.conn.execute(
            "DELETE FROM cache_entries WHERE cache_key = ?1",
            params![cache_key.as_str()],
        );
        let _ = self.conn.execute(
            "DELETE FROM output_records WHERE cache_key = ?1",
            params![cache_key.as_str()],
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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
            let classified = sqlite_error("sqlite open", sqlite_failure(code), path, Some(&fs));
            assert!(
                matches!(classified, CacheError::NoFileLocks { .. }),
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
            let classified = sqlite_error("sqlite open", sqlite_failure(code), path, Some(&fs));
            assert!(
                matches!(classified, CacheError::Manifest(_)),
                "{code:#x} must stay the plain error, got {classified:?}"
            );
        }
    }

    /// Deterministic valid ContentHash from a test label (64 hex chars).
    fn ch(label: &str) -> ContentHash {
        let mut hex: String = label.bytes().map(|b| format!("{b:02x}")).collect();
        hex.truncate(64);
        ContentHash::from_hex(format!("{hex:0<64}")).unwrap()
    }

    fn make_store(dir: &Path) -> CacheStore {
        CacheStore::open(dir).unwrap()
    }

    #[test]
    fn legacy_cache_gains_restored_marker_without_rewriting_adoption() {
        let dir = tempfile::tempdir().unwrap();
        let db_dir = dir.path().join("cache");
        std::fs::create_dir_all(&db_dir).unwrap();
        let conn = Connection::open(db_dir.join("cache.db")).unwrap();
        conn.execute_batch("CREATE TABLE cache_entries (cache_key TEXT PRIMARY KEY, completed_at INTEGER NOT NULL, reproducibility_class TEXT, input_hashes_json TEXT, job_spec_hash TEXT, platform TEXT, platform_scope TEXT, adopted INTEGER NOT NULL DEFAULT 0); INSERT INTO cache_entries (cache_key, completed_at, adopted) VALUES ('old', 1, 1);").unwrap();
        drop(conn);
        let store = CacheStore::open(dir.path()).unwrap();
        let markers: (i64, i64) = store
            .conn
            .query_row(
                "SELECT restored, adopted FROM cache_entries WHERE cache_key = 'old'",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        assert_eq!(markers, (0, 1));
    }

    #[test]
    fn read_only_open_neither_creates_nor_migrates_legacy_cache() {
        let dir = tempfile::tempdir().unwrap();
        let cache_root = dir.path().join(".oxymake");
        assert!(CacheStore::open_read_only(&cache_root, CacheValidation::ContentHash).is_err());
        assert!(!cache_root.exists());
        std::fs::create_dir_all(cache_root.join("cache")).unwrap();
        let manifest = cache_root.join("cache/manifest.json");
        std::fs::write(&manifest, "{}").unwrap();
        assert!(CacheStore::open_read_only(&cache_root, CacheValidation::ContentHash).is_err());
        assert_eq!(std::fs::read_to_string(manifest).unwrap(), "{}");
        assert!(!cache_root.join("cache/cache.db").exists());
    }

    /// Two sessions opening the manifest of a fresh cache directory at the
    /// same time must both succeed: the connection waits for the peer's
    /// lock (busy_timeout) instead of reporting "database is locked".
    #[test]
    fn concurrent_open_of_a_fresh_cache_directory_succeeds() {
        for _round in 0..5 {
            let tmp = tempfile::tempdir().unwrap();
            let dir = tmp.path().to_path_buf();
            let barrier = std::sync::Arc::new(std::sync::Barrier::new(2));
            let workers: Vec<_> = (0..2)
                .map(|_| {
                    let dir = dir.clone();
                    let barrier = barrier.clone();
                    std::thread::spawn(move || {
                        barrier.wait();
                        CacheStore::open(&dir).map(|_| ())
                    })
                })
                .collect();
            for w in workers {
                w.join().unwrap().expect("concurrent open must succeed");
            }
        }
    }

    #[test]
    fn open_creates_directory() {
        let dir = tempfile::tempdir().unwrap();
        let oxdir = dir.path().join(".oxymake");
        let _store = CacheStore::open(&oxdir).unwrap();
        assert!(oxdir.join("cache").exists());
    }

    #[test]
    fn open_adds_platform_columns_to_an_existing_database() {
        let dir = tempfile::tempdir().unwrap();
        let oxdir = dir.path().join(".oxymake");
        let cache_dir = oxdir.join("cache");
        std::fs::create_dir_all(&cache_dir).unwrap();

        let conn = Connection::open(cache_dir.join("cache.db")).unwrap();
        conn.execute_batch(
            "CREATE TABLE cache_entries (
                cache_key TEXT PRIMARY KEY,
                completed_at INTEGER NOT NULL,
                reproducibility_class TEXT,
                input_hashes_json TEXT,
                job_spec_hash TEXT
            );
            INSERT INTO cache_entries (cache_key, completed_at)
            VALUES ('existing', 1);",
        )
        .unwrap();
        drop(conn);

        let barrier = std::sync::Arc::new(std::sync::Barrier::new(2));
        let workers: Vec<_> = (0..2)
            .map(|_| {
                let oxdir = oxdir.clone();
                let barrier = barrier.clone();
                std::thread::spawn(move || {
                    barrier.wait();
                    CacheStore::open(&oxdir).map(|store| store.len())
                })
            })
            .collect();
        for worker in workers {
            assert_eq!(worker.join().unwrap().unwrap(), 1);
        }

        let store = CacheStore::open(&oxdir).unwrap();
        let columns: Vec<String> = store
            .conn
            .prepare("SELECT name FROM pragma_table_info('cache_entries') ORDER BY cid")
            .unwrap()
            .query_map([], |row| row.get(0))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();

        assert!(columns.iter().any(|column| column == "platform"));
        assert!(columns.iter().any(|column| column == "platform_scope"));
        assert_eq!(store.len(), 1, "migration must preserve existing entries");
    }

    #[test]
    fn adopted_and_restored_records_preserve_origin_and_distinct_markers() {
        for adopted in [true, false] {
            let dir = tempfile::tempdir().unwrap();
            let state = dir.path().join(".oxymake");
            let output = dir.path().join("out");
            std::fs::write(&output, b"verified bytes").unwrap();
            let key = ch("foreign-result");
            let provenance = ox_core::model::ArtifactProvenance {
                input_hashes: vec![(ch("input").to_string(), "source".into())],
                job_spec_hash: ch("spec").to_string(),
                reproducibility: ox_core::model::ReproducibilityClass::SeedDeterministic,
            };
            let mut store = make_store(&state);
            if adopted {
                store
                    .record_adopted(
                        key.clone(),
                        &[&output],
                        &provenance,
                        "other/arch",
                        PlatformScope::Any,
                    )
                    .unwrap();
            } else {
                store
                    .record_restored(
                        key.clone(),
                        &[&output],
                        &provenance,
                        "other/arch",
                        PlatformScope::Any,
                    )
                    .unwrap();
            }
            drop(store);
            let mut store = make_store(&state);
            let entry = store.get(&key).expect("record must persist across reopen");
            assert_eq!(entry.adopted, adopted);
            assert_eq!(entry.restored, !adopted);
            assert_eq!(entry.platform.as_deref(), Some("other/arch"));
            assert_eq!(entry.platform_scope, Some(PlatformScope::Any));
            assert_eq!(entry.provenance.as_ref(), Some(&provenance));
            let path = output.to_string_lossy().to_string();
            assert_eq!(
                entry.output_hashes[&path],
                ContentHash::from(blake3::hash(b"verified bytes"))
            );
            assert_eq!(
                entry.output_mtimes[&path],
                hash::file_meta(&output).unwrap()
            );
            assert!(store.is_cached(&key, &[&output]).unwrap());

            // A later local execution no longer carries either transfer marker.
            store
                .record(
                    key.clone(),
                    &[&output],
                    Some(&provenance),
                    PlatformScope::Any,
                )
                .unwrap();
            let local = store.get(&key).unwrap();
            assert!(!local.adopted);
            assert!(!local.restored);
            assert_eq!(local.platform, Some(crate::key::current_platform()));
        }
    }

    #[test]
    fn record_and_is_cached() {
        let dir = tempfile::tempdir().unwrap();
        let oxdir = dir.path().join(".oxymake");
        let mut store = make_store(&oxdir);

        // Create an output file.
        let out = dir.path().join("out.txt");
        std::fs::write(&out, b"result data").unwrap();

        let key = ch("test_key_abc");
        store
            .record(key.clone(), &[out.as_path()], None, PlatformScope::Exact)
            .unwrap();

        assert!(store.is_cached(&key, &[out.as_path()]).unwrap());
        assert_eq!(store.len(), 1);
    }

    #[test]
    fn is_cached_false_when_file_changed() {
        let dir = tempfile::tempdir().unwrap();
        let oxdir = dir.path().join(".oxymake");
        let mut store = make_store(&oxdir);

        let out = dir.path().join("out.txt");
        std::fs::write(&out, b"original").unwrap();

        let key = ch("key1");
        store
            .record(key.clone(), &[out.as_path()], None, PlatformScope::Exact)
            .unwrap();

        // Modify the file (different content AND likely different mtime).
        std::thread::sleep(std::time::Duration::from_millis(50));
        std::fs::write(&out, b"modified content").unwrap();

        assert!(!store.is_cached(&key, &[out.as_path()]).unwrap());
    }

    #[test]
    fn is_cached_false_when_file_corrupted_same_size() {
        // Regression test: corruption that preserves file size (and may happen
        // within the same filesystem-mtime second) must still be detected.
        let dir = tempfile::tempdir().unwrap();
        let oxdir = dir.path().join(".oxymake");
        let mut store = make_store(&oxdir);

        let out = dir.path().join("out.txt");
        std::fs::write(&out, b"AAAA").unwrap();

        let key = ch("same_size_key");
        store
            .record(key.clone(), &[out.as_path()], None, PlatformScope::Exact)
            .unwrap();

        // Corrupt with same-size content, no sleep — same mtime second.
        std::fs::write(&out, b"BBBB").unwrap();

        assert!(
            !store.is_cached(&key, &[out.as_path()]).unwrap(),
            "same-size corruption must be detected even without mtime change",
        );
    }

    #[test]
    fn check_cached_detects_same_size_corruption() {
        // Regression test: check_cached must return Mismatch (not Hit) when
        // output content changes but file size stays the same.
        let dir = tempfile::tempdir().unwrap();
        let oxdir = dir.path().join(".oxymake");
        let mut store = make_store(&oxdir);

        let out = dir.path().join("out.txt");
        std::fs::write(&out, b"AAAA").unwrap();

        let key = ch("same_size_check_key");
        store
            .record(key.clone(), &[out.as_path()], None, PlatformScope::Exact)
            .unwrap();

        // Corrupt with same-size content, no sleep.
        std::fs::write(&out, b"BBBB").unwrap();

        let status = store.check_cached(&key, &[out.as_path()]).unwrap();
        assert!(
            matches!(status, CacheHitStatus::Mismatch { .. }),
            "expected Mismatch for same-size corruption, got {status:?}",
        );
        assert_eq!(store.len(), 0, "stale entry should be self-healed away");
    }

    #[test]
    fn is_cached_false_when_file_missing() {
        let dir = tempfile::tempdir().unwrap();
        let oxdir = dir.path().join(".oxymake");
        let mut store = make_store(&oxdir);

        let out = dir.path().join("out.txt");
        std::fs::write(&out, b"data").unwrap();

        let key = ch("key2");
        store
            .record(key.clone(), &[out.as_path()], None, PlatformScope::Exact)
            .unwrap();

        std::fs::remove_file(&out).unwrap();
        assert!(!store.is_cached(&key, &[out.as_path()]).unwrap());
    }

    #[test]
    fn is_cached_false_when_no_entry() {
        let dir = tempfile::tempdir().unwrap();
        let oxdir = dir.path().join(".oxymake");
        let store = make_store(&oxdir);

        let out = dir.path().join("out.txt");
        std::fs::write(&out, b"data").unwrap();

        let key = ch("nonexistent");
        assert!(!store.is_cached(&key, &[out.as_path()]).unwrap());
    }

    #[test]
    fn save_is_noop_with_sqlite() {
        let dir = tempfile::tempdir().unwrap();
        let oxdir = dir.path().join(".oxymake");

        let out = dir.path().join("out.txt");
        std::fs::write(&out, b"sqlite test").unwrap();

        let mut store = make_store(&oxdir);
        store
            .record(
                ch("sqlite_key"),
                &[out.as_path()],
                None,
                PlatformScope::Exact,
            )
            .unwrap();
        store.save().unwrap();

        // The database file must exist.
        let db_path = oxdir.join("cache").join("cache.db");
        assert!(db_path.exists());
    }

    #[test]
    fn save_and_reload() {
        let dir = tempfile::tempdir().unwrap();
        let oxdir = dir.path().join(".oxymake");

        let out = dir.path().join("out.txt");
        std::fs::write(&out, b"persist me").unwrap();

        let key = ch("persist_key");

        {
            let mut store = make_store(&oxdir);
            store
                .record(key.clone(), &[out.as_path()], None, PlatformScope::Exact)
                .unwrap();
            store.save().unwrap();
        }

        // Reload from disk.
        let store2 = make_store(&oxdir);
        assert_eq!(store2.len(), 1);
        assert!(store2.is_cached(&key, &[out.as_path()]).unwrap());
    }

    #[test]
    fn invalidate_removes_matching_entries() {
        let dir = tempfile::tempdir().unwrap();
        let oxdir = dir.path().join(".oxymake");
        let mut store = make_store(&oxdir);

        let out1 = dir.path().join("a.txt");
        let out2 = dir.path().join("b.txt");
        std::fs::write(&out1, b"aaa").unwrap();
        std::fs::write(&out2, b"bbb").unwrap();

        store
            .record(ch("k1"), &[out1.as_path()], None, PlatformScope::Exact)
            .unwrap();
        store
            .record(ch("k2"), &[out2.as_path()], None, PlatformScope::Exact)
            .unwrap();
        assert_eq!(store.len(), 2);

        let removed = store.invalidate(&[out1.as_path()]);
        assert_eq!(removed, 1);
        assert_eq!(store.len(), 1);
    }

    #[test]
    fn invalidation_keys_include_history_without_mutating_records() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = make_store(&dir.path().join(".oxymake"));
        let a = dir.path().join("a");
        let b = dir.path().join("b");
        std::fs::write(&a, "a").unwrap();
        std::fs::write(&b, "b").unwrap();
        for (key, path) in [("old", &a), ("new", &a), ("other", &b)] {
            store
                .record(ch(key), &[path], None, PlatformScope::Exact)
                .unwrap();
        }
        let mut expected = vec![ch("old"), ch("new")];
        expected.sort_by(|a, b| a.as_str().cmp(b.as_str()));
        assert_eq!(
            store.invalidation_keys(Some(&[&a, &a]), |_| {}).unwrap(),
            expected
        );
        assert_eq!(store.invalidation_keys(None, |_| {}).unwrap().len(), 3);
        assert!(
            store
                .invalidation_keys(Some(&[]), |_| {})
                .unwrap()
                .is_empty()
        );
        assert_eq!(store.len(), 3);
        assert_eq!(store.invalidate(&[&a]), expected.len());
        assert_eq!(
            store.invalidation_keys(None, |_| {}).unwrap(),
            vec![ch("other")]
        );
    }

    #[test]
    fn invalidation_keys_skip_non_hex_records() {
        let dir = tempfile::tempdir().unwrap();
        let store = make_store(&dir.path().join(".oxymake"));
        store
            .conn
            .execute(
                "INSERT INTO cache_entries (cache_key, completed_at) VALUES ('legacy-key', 0)",
                [],
            )
            .unwrap();
        store
            .conn
            .execute(
                "INSERT INTO cache_entries (cache_key, completed_at) VALUES (?1, 0)",
                [ch("valid").as_str()],
            )
            .unwrap();
        let mut warned = Vec::new();
        assert_eq!(
            store
                .invalidation_keys(None, |key| warned.push(key.to_owned()))
                .unwrap(),
            vec![ch("valid")]
        );
        assert_eq!(warned, vec!["legacy-key"]);
    }

    #[test]
    fn all_output_paths_returns_distinct_paths() {
        let dir = tempfile::tempdir().unwrap();
        let oxdir = dir.path().join(".oxymake");
        let mut store = make_store(&oxdir);

        let out1 = dir.path().join("a.txt");
        let out2 = dir.path().join("b.txt");
        std::fs::write(&out1, b"aaa").unwrap();
        std::fs::write(&out2, b"bbb").unwrap();

        store
            .record(ch("k1"), &[out1.as_path()], None, PlatformScope::Exact)
            .unwrap();
        store
            .record(ch("k2"), &[out2.as_path()], None, PlatformScope::Exact)
            .unwrap();

        let paths = store.all_output_paths();
        assert_eq!(paths.len(), 2);
        assert!(paths.contains(&out1));
        assert!(paths.contains(&out2));
    }

    // -----------------------------------------------------------------------
    // check_cached — self-healing cache tests
    // -----------------------------------------------------------------------

    #[test]
    fn check_cached_hit() {
        let dir = tempfile::tempdir().unwrap();
        let oxdir = dir.path().join(".oxymake");
        let mut store = make_store(&oxdir);

        let out = dir.path().join("out.txt");
        std::fs::write(&out, b"good data").unwrap();

        let key = ch("hit_key");
        store
            .record(key.clone(), &[out.as_path()], None, PlatformScope::Exact)
            .unwrap();

        let status = store.check_cached(&key, &[out.as_path()]).unwrap();
        assert_eq!(status, CacheHitStatus::Hit);
        assert!(status.is_hit());
        assert_eq!(store.len(), 1); // Entry preserved
    }

    #[test]
    fn check_cached_hit_uses_mtime_fast_path() {
        // Verify that an unmodified file is detected as a hit via the
        // mtime+size fast path (no re-hashing needed). This is the primary
        // performance optimization for fully-cached DAGs.
        let dir = tempfile::tempdir().unwrap();
        let oxdir = dir.path().join(".oxymake");
        let mut store = make_store(&oxdir);

        let out = dir.path().join("large_output.bin");
        // Write a file, record it, then check — the file hasn't changed
        // so the mtime fast path should produce a Hit.
        std::fs::write(&out, b"cached output data").unwrap();

        let key = ch("mtime_fast_key");
        store
            .record(key.clone(), &[out.as_path()], None, PlatformScope::Exact)
            .unwrap();

        // Repeated checks should all be hits via the fast path.
        for _ in 0..3 {
            let status = store.check_cached(&key, &[out.as_path()]).unwrap();
            assert_eq!(status, CacheHitStatus::Hit);
        }
        assert_eq!(store.len(), 1);
    }

    #[test]
    fn is_cached_uses_mtime_fast_path() {
        // Same as above but for the non-mut is_cached method.
        let dir = tempfile::tempdir().unwrap();
        let oxdir = dir.path().join(".oxymake");
        let mut store = make_store(&oxdir);

        let out = dir.path().join("output.bin");
        std::fs::write(&out, b"cached data").unwrap();

        let key = ch("mtime_is_cached_key");
        store
            .record(key.clone(), &[out.as_path()], None, PlatformScope::Exact)
            .unwrap();

        for _ in 0..3 {
            assert!(store.is_cached(&key, &[out.as_path()]).unwrap());
        }
    }

    #[test]
    fn check_cached_miss_no_entry() {
        let dir = tempfile::tempdir().unwrap();
        let oxdir = dir.path().join(".oxymake");
        let mut store = make_store(&oxdir);

        let out = dir.path().join("out.txt");
        std::fs::write(&out, b"data").unwrap();

        let key = ch("missing_key");
        let status = store.check_cached(&key, &[out.as_path()]).unwrap();
        assert_eq!(status, CacheHitStatus::Miss);
        assert!(!status.is_hit());
    }

    #[test]
    fn check_cached_mismatch_invalidates_entry() {
        let dir = tempfile::tempdir().unwrap();
        let oxdir = dir.path().join(".oxymake");
        let mut store = make_store(&oxdir);

        let out = dir.path().join("out.txt");
        std::fs::write(&out, b"original content").unwrap();

        let key = ch("mismatch_key");
        store
            .record(key.clone(), &[out.as_path()], None, PlatformScope::Exact)
            .unwrap();
        assert_eq!(store.len(), 1);

        // Modify the file — triggers hash mismatch on slow path.
        std::thread::sleep(std::time::Duration::from_millis(50));
        std::fs::write(&out, b"corrupted content").unwrap();

        let status = store.check_cached(&key, &[out.as_path()]).unwrap();
        assert!(
            matches!(status, CacheHitStatus::Mismatch { .. }),
            "expected Mismatch, got {status:?}",
        );
        assert!(!status.is_hit());
        // Self-healing: stale entry should be removed.
        assert_eq!(store.len(), 0);
    }

    #[test]
    fn check_cached_output_missing_retains_hashes_for_rebuild() {
        let dir = tempfile::tempdir().unwrap();
        let oxdir = dir.path().join(".oxymake");
        let mut store = make_store(&oxdir);

        let out = dir.path().join("out.txt");
        std::fs::write(&out, b"data").unwrap();

        let key = ch("missing_output_key");
        store
            .record(key.clone(), &[out.as_path()], None, PlatformScope::Exact)
            .unwrap();
        assert_eq!(store.len(), 1);

        std::fs::remove_file(&out).unwrap();

        let status = store.check_cached(&key, &[out.as_path()]).unwrap();
        assert!(
            matches!(status, CacheHitStatus::OutputMissing { .. }),
            "expected OutputMissing, got {status:?}",
        );
        assert_eq!(store.len(), 1, "keep the last successful output hashes");
        let path_key = out.to_string_lossy().to_string();
        assert_eq!(
            store.get(&key).unwrap().output_hashes[&path_key],
            ContentHash::from(blake3::hash(b"data"))
        );
        assert!(!store.is_cached(&key, &[out.as_path()]).unwrap());

        // An identical restoration can reuse the record; different bytes still
        // invalidate it through the normal content check.
        std::fs::write(&out, b"data").unwrap();
        assert_eq!(
            store.check_cached(&key, &[out.as_path()]).unwrap(),
            CacheHitStatus::Hit
        );
        std::fs::write(&out, b"different").unwrap();
        assert!(matches!(
            store.check_cached(&key, &[out.as_path()]).unwrap(),
            CacheHitStatus::Mismatch { .. }
        ));
    }

    #[test]
    fn missing_output_disables_metadata_trust_across_reopen() {
        for corrupt in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let oxdir = dir.path().join(".oxymake");
            let mut store = make_store(&oxdir);
            let out = dir.path().join("out.txt");
            std::fs::write(&out, b"AAAA\n").unwrap();
            let mtime = std::fs::metadata(&out).unwrap().modified().unwrap();
            let other = dir.path().join("other.txt");
            std::fs::write(&other, b"AAAA\n").unwrap();
            let other_mtime = std::fs::metadata(&other).unwrap().modified().unwrap();
            let key = ch("restoration");
            store
                .record(key.clone(), &[&out, &other], None, PlatformScope::Exact)
                .unwrap();
            std::fs::remove_file(&out).unwrap();
            std::fs::remove_file(&other).unwrap();
            assert!(matches!(
                store.check_cached(&key, &[&out, &other]).unwrap(),
                CacheHitStatus::OutputMissing { .. }
            ));
            drop(store);
            std::fs::write(&out, b"AAAA\n").unwrap();
            std::fs::write(&other, if corrupt { b"BBBB\n" } else { b"AAAA\n" }).unwrap();
            std::fs::File::options()
                .write(true)
                .open(&other)
                .unwrap()
                .set_modified(other_mtime)
                .unwrap();
            std::fs::File::options()
                .write(true)
                .open(&out)
                .unwrap()
                .set_modified(mtime)
                .unwrap();
            let mut store = make_store(&oxdir);
            let status = store.check_cached(&key, &[&out, &other]).unwrap();
            if corrupt {
                assert!(
                    matches!(status, CacheHitStatus::Mismatch { .. }),
                    "{status:?}"
                );
            } else {
                assert_eq!(status, CacheHitStatus::Hit);
            }
        }
    }

    #[test]
    fn precomputed_hashes_preserve_record_metadata_and_hash_missing_entries() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = make_store(&dir.path().join(".oxymake"));
        let first = dir.path().join("first");
        let second = dir.path().join("second");
        std::fs::write(&first, b"one").unwrap();
        std::fs::write(&second, b"two").unwrap();
        let provenance = ox_core::model::ArtifactProvenance {
            input_hashes: vec![(ch("input").to_string(), "source.txt".into())],
            job_spec_hash: ch("spec").to_string(),
            reproducibility: ox_core::model::ReproducibilityClass::Deterministic,
        };
        let key = ch("precomputed");
        // Deliberately supply only one output: the other must still be recorded.
        let hashes = BTreeMap::from([(
            first.to_string_lossy().to_string(),
            ContentHash::from(blake3::hash(b"one")),
        )]);
        let reads_before = hash::HASH_FILE_CALLS.with(|calls| calls.get());
        store
            .record_with_hashes(
                key.clone(),
                &[&first, &second],
                Some(&provenance),
                PlatformScope::Any,
                &hashes,
            )
            .unwrap();
        assert_eq!(
            hash::HASH_FILE_CALLS.with(|calls| calls.get()) - reads_before,
            1,
            "only the output without a supplied hash should be read"
        );
        let entry = store.get(&key).unwrap();
        assert_eq!(
            entry.output_hashes[&second.to_string_lossy().to_string()],
            ContentHash::from(blake3::hash(b"two"))
        );
        assert_eq!(
            entry.output_hashes[&first.to_string_lossy().to_string()],
            hashes[&first.to_string_lossy().to_string()]
        );
        assert_eq!(
            entry.output_mtimes[&first.to_string_lossy().to_string()],
            hash::file_meta(&first).unwrap()
        );
        assert_eq!(
            entry.output_mtimes[&second.to_string_lossy().to_string()],
            hash::file_meta(&second).unwrap()
        );
        assert_eq!(entry.provenance.unwrap(), provenance);
        assert_eq!(
            entry.platform.as_deref(),
            Some(crate::key::current_platform().as_str())
        );
        assert_eq!(entry.platform_scope, Some(PlatformScope::Any));
        assert!(!entry.adopted);
        assert!(matches!(
            store.check_cached(&key, &[&first, &second]).unwrap(),
            CacheHitStatus::Hit
        ));
    }

    #[test]
    fn check_cached_self_heals_then_re_records() {
        let dir = tempfile::tempdir().unwrap();
        let oxdir = dir.path().join(".oxymake");
        let mut store = make_store(&oxdir);

        let out = dir.path().join("out.txt");
        std::fs::write(&out, b"original").unwrap();

        let key = ch("heal_key");
        store
            .record(key.clone(), &[out.as_path()], None, PlatformScope::Exact)
            .unwrap();

        // Corrupt the output.
        std::thread::sleep(std::time::Duration::from_millis(50));
        std::fs::write(&out, b"corrupted").unwrap();

        // Mismatch detected, entry removed.
        let status = store.check_cached(&key, &[out.as_path()]).unwrap();
        assert!(matches!(status, CacheHitStatus::Mismatch { .. }));
        assert_eq!(store.len(), 0);

        // Simulate re-execution: write correct output and re-record.
        std::fs::write(&out, b"fixed output").unwrap();
        store
            .record(key.clone(), &[out.as_path()], None, PlatformScope::Exact)
            .unwrap();

        // Now cache should report a hit.
        let status = store.check_cached(&key, &[out.as_path()]).unwrap();
        assert_eq!(status, CacheHitStatus::Hit);
        assert_eq!(store.len(), 1);
    }

    #[test]
    fn clear_removes_all() {
        let dir = tempfile::tempdir().unwrap();
        let oxdir = dir.path().join(".oxymake");
        let mut store = make_store(&oxdir);

        let out = dir.path().join("c.txt");
        std::fs::write(&out, b"ccc").unwrap();
        store
            .record(ch("k3"), &[out.as_path()], None, PlatformScope::Exact)
            .unwrap();
        assert_eq!(store.len(), 1);

        store.clear();
        assert_eq!(store.len(), 0);
        assert!(store.is_empty());
    }

    #[test]
    fn get_returns_entry() {
        let dir = tempfile::tempdir().unwrap();
        let oxdir = dir.path().join(".oxymake");
        let mut store = make_store(&oxdir);

        let out = dir.path().join("out.txt");
        std::fs::write(&out, b"get test").unwrap();

        let key = ch("get_key");
        store
            .record(key.clone(), &[out.as_path()], None, PlatformScope::Exact)
            .unwrap();

        let entry = store.get(&key).expect("entry should exist");
        assert_eq!(entry.cache_key, key);
        assert_eq!(entry.output_hashes.len(), 1);
    }

    #[test]
    fn migrate_json_manifest() {
        let dir = tempfile::tempdir().unwrap();
        let oxdir = dir.path().join(".oxymake");
        let cache_dir = oxdir.join("cache");
        std::fs::create_dir_all(&cache_dir).unwrap();

        // Create a legacy manifest.
        let out = dir.path().join("legacy.txt");
        std::fs::write(&out, b"legacy data").unwrap();

        let mut entries = BTreeMap::new();
        let h = hash::hash_file(&out).unwrap();
        let (mt, sz) = hash::file_meta(&out).unwrap();
        let mut output_hashes = BTreeMap::new();
        let mut output_mtimes = BTreeMap::new();
        let key_str = out.to_string_lossy().to_string();
        output_hashes.insert(key_str.clone(), h);
        output_mtimes.insert(key_str, (mt, sz));
        entries.insert(
            "legacy_key".to_string(),
            CacheEntry {
                cache_key: ch("legacy_key"),
                output_hashes,
                output_mtimes,
                completed_at: 12345,
                provenance: None,
                platform: None,
                platform_scope: None,
                adopted: false,
                restored: false,
            },
        );

        let manifest_path = cache_dir.join("manifest.json");
        let json = serde_json::to_string_pretty(&entries).unwrap();
        std::fs::write(&manifest_path, &json).unwrap();

        // Open should migrate the JSON to SQLite.
        let store = CacheStore::open(&oxdir).unwrap();
        assert_eq!(store.len(), 1);

        let key = ch("legacy_key");
        assert!(store.is_cached(&key, &[out.as_path()]).unwrap());

        // manifest.json should be renamed.
        assert!(!manifest_path.exists());
        assert!(cache_dir.join("manifest.json.migrated").exists());
    }

    // -----------------------------------------------------------------------
    // CacheValidation strategy tests
    // -----------------------------------------------------------------------

    fn make_store_with(dir: &Path, validation: CacheValidation) -> CacheStore {
        CacheStore::open_with(dir, validation).unwrap()
    }

    #[test]
    fn mtime_strategy_hit_when_mtime_matches() {
        let dir = tempfile::tempdir().unwrap();
        let oxdir = dir.path().join(".oxymake");
        let mut store = make_store_with(&oxdir, CacheValidation::Mtime);

        let out = dir.path().join("out.txt");
        std::fs::write(&out, b"data").unwrap();

        let key = ch("mtime_key");
        store
            .record(key.clone(), &[out.as_path()], None, PlatformScope::Exact)
            .unwrap();

        // File unchanged — mtime matches → hit.
        assert!(store.is_cached(&key, &[out.as_path()]).unwrap());
        assert_eq!(
            store.check_cached(&key, &[out.as_path()]).unwrap(),
            CacheHitStatus::Hit
        );
    }

    #[test]
    fn mtime_strategy_miss_when_mtime_differs() {
        let dir = tempfile::tempdir().unwrap();
        let oxdir = dir.path().join(".oxymake");
        let mut store = make_store_with(&oxdir, CacheValidation::Mtime);

        let out = dir.path().join("out.txt");
        std::fs::write(&out, b"original").unwrap();

        let key = ch("mtime_key2");
        store
            .record(key.clone(), &[out.as_path()], None, PlatformScope::Exact)
            .unwrap();

        // Modify the file so mtime changes.
        std::thread::sleep(std::time::Duration::from_millis(50));
        std::fs::write(&out, b"modified content").unwrap();

        // Mtime differs → miss (even though we don't hash).
        assert!(!store.is_cached(&key, &[out.as_path()]).unwrap());
    }

    #[test]
    fn mtime_strategy_same_size_corruption_caught_only_via_mtime() {
        // DOCUMENTED INSECURE OPT-IN: `Mtime` never reads content. This
        // corruption is caught here *only because the overwrite changed the
        // mtime* — a corruption that preserves mtime + size (or, in the
        // stateless run-loop path, any corruption with a later mtime; see
        // `stateless_mtime_serves_corrupted_output_as_hit`) goes undetected.
        // That hole is why `Mtime` is no longer the default (ADR-006
        // amendment); the default is `MtimeHash`.
        let dir = tempfile::tempdir().unwrap();
        let oxdir = dir.path().join(".oxymake");
        let mut store = make_store_with(&oxdir, CacheValidation::Mtime);

        let out = dir.path().join("out.txt");
        std::fs::write(&out, b"AAAA").unwrap();

        let key = ch("mtime_corrupt");
        store
            .record(key.clone(), &[out.as_path()], None, PlatformScope::Exact)
            .unwrap();

        // Overwrite with same-size content (mtime will differ because of sleep).
        std::thread::sleep(std::time::Duration::from_millis(50));
        std::fs::write(&out, b"BBBB").unwrap();

        // Mtime changed → miss (mtime strategy catches mtime changes).
        assert!(!store.is_cached(&key, &[out.as_path()]).unwrap());
    }

    #[test]
    fn stateless_mtime_serves_corrupted_output_as_hit() {
        // DOCUMENTED INSECURE OPT-IN: the stateless mtime check (used by the
        // run loop in `Mtime` mode) declares a hit on existence + newer
        // mtime alone. A corrupted/replaced output with a later mtime is
        // served as a hit — this is the poisoning vector that motivated
        // flipping the default to `MtimeHash`. If this test ever fails,
        // the stateless check gained content verification and SECURITY.md
        // must be updated accordingly.
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("input.txt");
        let output = dir.path().join("output.txt");
        std::fs::write(&input, b"source").unwrap();
        std::thread::sleep(std::time::Duration::from_millis(50));
        std::fs::write(&output, b"legitimate build output").unwrap();

        // Sanity: fresh output → hit.
        assert_eq!(
            CacheStore::check_mtime_stateless(&[input.as_path()], &[output.as_path()]).unwrap(),
            CacheHitStatus::Hit
        );

        // Corrupt the output: same size, different content, later mtime.
        std::thread::sleep(std::time::Duration::from_millis(50));
        std::fs::write(&output, b"poisoned build output!!").unwrap();

        // Still a hit — content is never inspected.
        assert_eq!(
            CacheStore::check_mtime_stateless(&[input.as_path()], &[output.as_path()]).unwrap(),
            CacheHitStatus::Hit
        );
    }

    #[test]
    fn content_hash_strategy_always_hashes() {
        let dir = tempfile::tempdir().unwrap();
        let oxdir = dir.path().join(".oxymake");
        let mut store = make_store_with(&oxdir, CacheValidation::ContentHash);

        let out = dir.path().join("out.txt");
        std::fs::write(&out, b"data").unwrap();

        let key = ch("hash_key");
        store
            .record(key.clone(), &[out.as_path()], None, PlatformScope::Exact)
            .unwrap();

        // File unchanged — content hash matches → hit.
        assert!(store.is_cached(&key, &[out.as_path()]).unwrap());
        assert_eq!(
            store.check_cached(&key, &[out.as_path()]).unwrap(),
            CacheHitStatus::Hit
        );
    }

    #[test]
    fn content_hash_strategy_detects_same_size_corruption() {
        let dir = tempfile::tempdir().unwrap();
        let oxdir = dir.path().join(".oxymake");
        let mut store = make_store_with(&oxdir, CacheValidation::ContentHash);

        let out = dir.path().join("out.txt");
        std::fs::write(&out, b"AAAA").unwrap();

        let key = ch("hash_corrupt");
        store
            .record(key.clone(), &[out.as_path()], None, PlatformScope::Exact)
            .unwrap();

        // Overwrite with same-size, different content.
        std::thread::sleep(std::time::Duration::from_millis(50));
        std::fs::write(&out, b"BBBB").unwrap();

        // ContentHash always hashes — catches same-size corruption.
        assert!(!store.is_cached(&key, &[out.as_path()]).unwrap());
        // Re-record to restore entry for check_cached test.
        std::fs::write(&out, b"AAAA").unwrap();
        store
            .record(key.clone(), &[out.as_path()], None, PlatformScope::Exact)
            .unwrap();
        std::thread::sleep(std::time::Duration::from_millis(50));
        std::fs::write(&out, b"BBBB").unwrap();
        assert_eq!(
            store.check_cached(&key, &[out.as_path()]).unwrap(),
            CacheHitStatus::Mismatch {
                path: out.to_string_lossy().to_string()
            }
        );
    }

    #[test]
    fn mtime_hash_strategy_fast_path_and_fallback() {
        let dir = tempfile::tempdir().unwrap();
        let oxdir = dir.path().join(".oxymake");
        let mut store = make_store_with(&oxdir, CacheValidation::MtimeHash);

        let out = dir.path().join("out.txt");
        std::fs::write(&out, b"data").unwrap();

        let key = ch("mh_key");
        store
            .record(key.clone(), &[out.as_path()], None, PlatformScope::Exact)
            .unwrap();

        // Fast path: mtime matches → hit without hashing.
        assert!(store.is_cached(&key, &[out.as_path()]).unwrap());

        // Modify with different-size content.
        std::thread::sleep(std::time::Duration::from_millis(50));
        std::fs::write(&out, b"different content").unwrap();

        // Slow path: mtime differs, hash differs → miss.
        assert!(!store.is_cached(&key, &[out.as_path()]).unwrap());
    }

    #[test]
    fn open_with_preserves_strategy() {
        let dir = tempfile::tempdir().unwrap();
        let oxdir = dir.path().join(".oxymake");

        let store = make_store_with(&oxdir, CacheValidation::ContentHash);
        assert_eq!(store.validation(), CacheValidation::ContentHash);

        let store = make_store_with(&oxdir, CacheValidation::Mtime);
        assert_eq!(store.validation(), CacheValidation::Mtime);

        let store = make_store_with(&oxdir, CacheValidation::MtimeHash);
        assert_eq!(store.validation(), CacheValidation::MtimeHash);
    }

    // -- Path handling tests (ox-58w3) ----------------------------------------

    #[test]
    fn record_and_lookup_with_spaces_in_path() {
        let dir = tempfile::tempdir().unwrap();
        let spaced = dir.path().join("my project");
        std::fs::create_dir(&spaced).unwrap();
        let oxdir = spaced.join(".oxymake");
        let mut store = CacheStore::open(&oxdir).unwrap();

        let out = spaced.join("sub dir/result file.csv");
        std::fs::create_dir_all(out.parent().unwrap()).unwrap();
        std::fs::write(&out, b"data with spaces").unwrap();

        let key = ch("spaces_key");
        store
            .record(key.clone(), &[out.as_path()], None, PlatformScope::Exact)
            .unwrap();
        assert!(store.is_cached(&key, &[out.as_path()]).unwrap());
    }

    #[test]
    fn record_and_lookup_with_unicode_path() {
        let dir = tempfile::tempdir().unwrap();
        let subdir = dir.path().join("données");
        std::fs::create_dir(&subdir).unwrap();
        let oxdir = dir.path().join(".oxymake");
        let mut store = CacheStore::open(&oxdir).unwrap();

        let out = subdir.join("résultats.csv");
        std::fs::write(&out, b"unicode data").unwrap();

        let key = ch("unicode_key");
        store
            .record(key.clone(), &[out.as_path()], None, PlatformScope::Exact)
            .unwrap();
        assert!(store.is_cached(&key, &[out.as_path()]).unwrap());
    }

    #[test]
    fn record_and_lookup_with_cjk_path() {
        let dir = tempfile::tempdir().unwrap();
        let subdir = dir.path().join("日本語");
        std::fs::create_dir(&subdir).unwrap();
        let oxdir = dir.path().join(".oxymake");
        let mut store = CacheStore::open(&oxdir).unwrap();

        let out = subdir.join("出力データ.csv");
        std::fs::write(&out, b"cjk data").unwrap();

        let key = ch("cjk_key");
        store
            .record(key.clone(), &[out.as_path()], None, PlatformScope::Exact)
            .unwrap();
        assert!(store.is_cached(&key, &[out.as_path()]).unwrap());
    }

    #[test]
    fn cache_through_symlink() {
        let dir = tempfile::tempdir().unwrap();
        let oxdir = dir.path().join(".oxymake");
        let mut store = CacheStore::open(&oxdir).unwrap();

        let real_file = dir.path().join("real_output.csv");
        std::fs::write(&real_file, b"real data").unwrap();

        #[cfg(unix)]
        {
            let link = dir.path().join("linked_output.csv");
            std::os::unix::fs::symlink(&real_file, &link).unwrap();

            // Cache the symlink path.
            let key = ch("symlink_key");
            store
                .record(key.clone(), &[link.as_path()], None, PlatformScope::Exact)
                .unwrap();
            assert!(store.is_cached(&key, &[link.as_path()]).unwrap());
        }
    }

    // -- Input file hash caching tests ----------------------------------------

    #[test]
    fn restored_input_invalidation_clears_alias_memo_and_persistent_hash() {
        let dir = tempfile::tempdir().unwrap();
        let cache_dir = dir.path().join(".oxymake");
        let path = dir.path().join("out");
        std::fs::create_dir(dir.path().join("child")).unwrap();
        let alias = dir.path().join("child/../out");
        std::fs::write(&path, "before").unwrap();
        let modified = std::fs::metadata(&path).unwrap().modified().unwrap();
        let mut store = make_store(&cache_dir);
        let old = store.hash_input_cached(&alias).unwrap();
        std::fs::write(&path, "after!").unwrap();
        std::fs::File::options()
            .write(true)
            .open(&path)
            .unwrap()
            .set_modified(modified)
            .unwrap();
        store.invalidate_input_hashes(&[&path]).unwrap();
        let expected = hash::hash_file(&path).unwrap();
        assert_ne!(old, expected);
        // An independently opened store must not reuse the persisted old hash.
        assert_eq!(
            make_store(&cache_dir).hash_input_cached(&alias).unwrap(),
            expected
        );
        assert_eq!(store.hash_input_cached(&alias).unwrap(), expected);
    }

    #[test]
    fn recording_output_refreshes_memoized_input_aliases_and_persisted_hash() {
        let dir = tempfile::tempdir().unwrap();
        let oxdir = dir.path().join(".oxymake");
        let path = dir.path().join("intermediate");
        std::fs::create_dir(dir.path().join("child")).unwrap();
        let alias = dir.path().join("child/../intermediate");
        std::fs::write(&path, b"hello").unwrap();
        let modified = std::fs::metadata(&path).unwrap().modified().unwrap();
        let mut store = make_store(&oxdir);
        let before = store.hash_input_cached(&alias).unwrap();
        // The writer can preserve metadata. Recording its known output hash
        // must supersede both the session memo and the persistent fast path.
        std::fs::write(&path, b"other").unwrap();
        std::fs::File::options()
            .write(true)
            .open(&path)
            .unwrap()
            .set_modified(modified)
            .unwrap();
        let after = hash::hash_file(&path).unwrap();
        assert_ne!(before, after);
        store
            .record(ch("rebuilt"), &[path.as_path()], None, PlatformScope::Exact)
            .unwrap();
        assert_eq!(store.hash_input_cached(&alias).unwrap(), after);
        drop(store);
        assert_eq!(make_store(&oxdir).hash_input_cached(&alias).unwrap(), after);
    }

    #[test]
    fn hash_input_cached_returns_correct_hash() {
        let dir = tempfile::tempdir().unwrap();
        let oxdir = dir.path().join(".oxymake");
        let mut store = make_store(&oxdir);

        let input = dir.path().join("input.dat");
        std::fs::write(&input, b"hello world").unwrap();

        // First call: computes BLAKE3 and stores in SQLite.
        let h1 = store.hash_input_cached(&input).unwrap();
        // Second call: should return the same hash from session memo.
        let h2 = store.hash_input_cached(&input).unwrap();
        assert_eq!(h1, h2);

        // Verify it matches a direct BLAKE3 hash.
        let direct = hash::hash_file(&input).unwrap();
        assert_eq!(h1, direct);
    }

    #[test]
    fn hash_input_cached_uses_mtime_fast_path_across_sessions() {
        let dir = tempfile::tempdir().unwrap();
        let oxdir = dir.path().join(".oxymake");

        let input = dir.path().join("big_input.dat");
        std::fs::write(&input, b"large file contents").unwrap();

        // First session: compute and store.
        let h1 = {
            let mut store = make_store(&oxdir);
            store.hash_input_cached(&input).unwrap()
        };

        // Second session (new CacheStore, empty session memo): should use
        // SQLite mtime fast-path without re-hashing.
        let h2 = {
            let mut store = make_store(&oxdir);
            store.hash_input_cached(&input).unwrap()
        };

        assert_eq!(h1, h2);
    }

    // -----------------------------------------------------------------------
    // Stateless mtime tests (Make/Snakemake style)
    // -----------------------------------------------------------------------

    #[test]
    fn stateless_mtime_hit_when_outputs_newer_than_inputs() {
        let dir = tempfile::tempdir().unwrap();

        // Create input files first.
        let inp1 = dir.path().join("input1.txt");
        let inp2 = dir.path().join("input2.txt");
        std::fs::write(&inp1, b"input data 1").unwrap();
        std::fs::write(&inp2, b"input data 2").unwrap();

        // Wait, then create output files (so outputs are newer).
        std::thread::sleep(std::time::Duration::from_millis(50));
        let out1 = dir.path().join("output1.txt");
        let out2 = dir.path().join("output2.txt");
        std::fs::write(&out1, b"output data 1").unwrap();
        std::fs::write(&out2, b"output data 2").unwrap();

        let status = CacheStore::check_mtime_stateless(
            &[inp1.as_path(), inp2.as_path()],
            &[out1.as_path(), out2.as_path()],
        )
        .unwrap();
        assert_eq!(status, CacheHitStatus::Hit);
    }

    #[test]
    fn stateless_mtime_miss_when_output_older_than_input() {
        let dir = tempfile::tempdir().unwrap();

        // Create output files first.
        let out = dir.path().join("output.txt");
        std::fs::write(&out, b"old output").unwrap();

        // Wait, then create input files (so inputs are newer).
        std::thread::sleep(std::time::Duration::from_millis(50));
        let inp = dir.path().join("input.txt");
        std::fs::write(&inp, b"new input").unwrap();

        let status = CacheStore::check_mtime_stateless(&[inp.as_path()], &[out.as_path()]).unwrap();
        assert!(
            matches!(status, CacheHitStatus::Mismatch { .. }),
            "expected Mismatch when output is older than input, got {status:?}",
        );
    }

    #[test]
    fn stateless_mtime_miss_when_output_missing() {
        let dir = tempfile::tempdir().unwrap();

        let inp = dir.path().join("input.txt");
        std::fs::write(&inp, b"input").unwrap();

        let out = dir.path().join("nonexistent_output.txt");

        let status = CacheStore::check_mtime_stateless(&[inp.as_path()], &[out.as_path()]).unwrap();
        assert!(
            matches!(status, CacheHitStatus::OutputMissing { .. }),
            "expected OutputMissing, got {status:?}",
        );
    }

    #[test]
    fn stateless_mtime_miss_when_input_missing() {
        let dir = tempfile::tempdir().unwrap();

        let inp = dir.path().join("nonexistent_input.txt");
        let out = dir.path().join("output.txt");
        std::fs::write(&out, b"output").unwrap();

        let status = CacheStore::check_mtime_stateless(&[inp.as_path()], &[out.as_path()]).unwrap();
        assert_eq!(status, CacheHitStatus::Miss);
    }

    #[test]
    fn stateless_mtime_hit_with_no_inputs() {
        // A job with no inputs (source rule) — outputs just need to exist.
        let dir = tempfile::tempdir().unwrap();

        let out = dir.path().join("output.txt");
        std::fs::write(&out, b"output").unwrap();

        let status = CacheStore::check_mtime_stateless(&[], &[out.as_path()]).unwrap();
        assert_eq!(status, CacheHitStatus::Hit);
    }

    /// A memoized hash counts only while the file still has the size and the
    /// modification time it was computed from. A run can be long: an input that
    /// changes while it goes on is hashed again under the same store, and one
    /// that was only touched is not (#95).
    #[test]
    fn a_memoized_hash_stops_counting_when_the_file_changes() {
        let dir = tempfile::tempdir().unwrap();
        let oxdir = dir.path().join(".oxymake");
        let input = dir.path().join("changing.dat");
        std::fs::write(&input, b"version 1").unwrap();
        let mut store = make_store(&oxdir);

        let first = store.hash_input_cached(&input).unwrap();
        assert_eq!(first, hash::hash_file(&input).unwrap());

        // Touched and not changed: the same bytes hash the same.
        std::thread::sleep(std::time::Duration::from_millis(50));
        std::fs::write(&input, b"version 1").unwrap();
        assert_eq!(store.hash_input_cached(&input).unwrap(), first);

        // Changed while the store that hashed it is still open.
        std::thread::sleep(std::time::Duration::from_millis(50));
        std::fs::write(&input, b"version 2").unwrap();
        let second = store.hash_input_cached(&input).unwrap();
        assert_ne!(second, first, "the memo outlived the file it described");
        assert_eq!(second, hash::hash_file(&input).unwrap());

        // And again, from content of the same size: the modification time is
        // all that tells the two apart.
        std::thread::sleep(std::time::Duration::from_millis(50));
        std::fs::write(&input, b"version 3").unwrap();
        let third = store.hash_input_cached(&input).unwrap();
        assert_ne!(third, second);
        assert_eq!(third, hash::hash_file(&input).unwrap());
    }

    #[test]
    fn hash_input_cached_rehashes_on_mtime_change() {
        let dir = tempfile::tempdir().unwrap();
        let oxdir = dir.path().join(".oxymake");

        let input = dir.path().join("changing.dat");
        std::fs::write(&input, b"version 1").unwrap();

        let h1 = {
            let mut store = make_store(&oxdir);
            store.hash_input_cached(&input).unwrap()
        };

        // Modify file (sleep to ensure mtime changes on all filesystems).
        std::thread::sleep(std::time::Duration::from_millis(50));
        std::fs::write(&input, b"version 2").unwrap();

        let h2 = {
            let mut store = make_store(&oxdir);
            store.hash_input_cached(&input).unwrap()
        };

        assert_ne!(h1, h2, "hash must change when file content changes");
    }

    #[test]
    fn record_and_get_with_provenance() {
        let dir = tempfile::tempdir().unwrap();
        let oxdir = dir.path().join(".oxymake");
        let mut store = make_store(&oxdir);

        let out = dir.path().join("out.txt");
        std::fs::write(&out, b"provenance test").unwrap();

        let prov = ox_core::model::ArtifactProvenance {
            input_hashes: vec![
                ("hash_a".into(), "data/input.csv".into()),
                ("hash_b".into(), "data/ref.fa".into()),
            ],
            job_spec_hash: "spec_abc".into(),
            reproducibility: ox_core::model::ReproducibilityClass::SeedDeterministic,
        };

        let key = ch("prov_key");
        store
            .record(
                key.clone(),
                &[out.as_path()],
                Some(&prov),
                PlatformScope::Exact,
            )
            .unwrap();

        let entry = store.get(&key).expect("entry should exist");
        let got_prov = entry.provenance.expect("provenance should be stored");
        assert_eq!(got_prov.job_spec_hash, "spec_abc");
        assert_eq!(
            got_prov.reproducibility,
            ox_core::model::ReproducibilityClass::SeedDeterministic
        );
        assert_eq!(got_prov.input_hashes.len(), 2);
        assert_eq!(got_prov.input_hashes[0].0, "hash_a");
    }

    #[test]
    fn record_without_provenance_get_returns_none() {
        let dir = tempfile::tempdir().unwrap();
        let oxdir = dir.path().join(".oxymake");
        let mut store = make_store(&oxdir);

        let out = dir.path().join("out.txt");
        std::fs::write(&out, b"no provenance").unwrap();

        let key = ch("no_prov_key");
        store
            .record(key.clone(), &[out.as_path()], None, PlatformScope::Exact)
            .unwrap();

        let entry = store.get(&key).expect("entry should exist");
        assert!(
            entry.provenance.is_none(),
            "provenance should be None when not provided"
        );
    }

    // -----------------------------------------------------------------------
    // Property tests: shared-cache poisoning detection
    // -----------------------------------------------------------------------

    mod poisoning_proptests {
        use super::*;
        use proptest::prelude::*;

        /// Overwrite `path` with `content` and push its mtime strictly into
        /// the future, simulating an attacker (or corruption) on a shared
        /// cache: same size, different bytes, later timestamp — no sleeps.
        fn corrupt_with_later_mtime(path: &Path, content: &[u8]) {
            std::fs::write(path, content).unwrap();
            let later = std::time::SystemTime::now() + std::time::Duration::from_secs(5);
            std::fs::OpenOptions::new()
                .write(true)
                .open(path)
                .unwrap()
                .set_modified(later)
                .unwrap();
        }

        /// Original content and a same-size corruption guaranteed to differ
        /// in at least one byte.
        fn content_and_corruption() -> impl Strategy<Value = (Vec<u8>, Vec<u8>)> {
            (
                proptest::collection::vec(any::<u8>(), 1..256),
                any::<u8>(),
                any::<usize>(),
            )
                .prop_map(|(original, xor, idx)| {
                    let mut corrupted = original.clone();
                    let i = idx % original.len();
                    // XOR with a non-zero byte guarantees a content change.
                    corrupted[i] ^= xor | 1;
                    (original, corrupted)
                })
        }

        proptest! {
            #![proptest_config(ProptestConfig::with_cases(100))]

            /// On a simulated shared cache, a same-size corruption with a
            /// later mtime MUST be detected (= cache miss) under `MtimeHash`.
            /// This is the property that the default validation strategy
            /// closes the stateless-mtime poisoning hole.
            #[test]
            fn mtime_hash_detects_same_size_later_mtime_corruption(
                (original, corrupted) in content_and_corruption(),
            ) {
                let dir = tempfile::tempdir().unwrap();
                let oxdir = dir.path().join(".oxymake");
                let mut store = make_store_with(&oxdir, CacheValidation::MtimeHash);

                let out = dir.path().join("artifact.bin");
                std::fs::write(&out, &original).unwrap();
                let key = ContentHash::from(blake3::hash(b"shared_cache_key"));
                store.record(key.clone(), &[out.as_path()], None, PlatformScope::Exact).unwrap();

                corrupt_with_later_mtime(&out, &corrupted);

                prop_assert!(
                    !store.is_cached(&key, &[out.as_path()]).unwrap(),
                    "MtimeHash must detect same-size corruption with later mtime"
                );
            }

            /// Same property under `ContentHash` (always hashes).
            #[test]
            fn content_hash_detects_same_size_later_mtime_corruption(
                (original, corrupted) in content_and_corruption(),
            ) {
                let dir = tempfile::tempdir().unwrap();
                let oxdir = dir.path().join(".oxymake");
                let mut store = make_store_with(&oxdir, CacheValidation::ContentHash);

                let out = dir.path().join("artifact.bin");
                std::fs::write(&out, &original).unwrap();
                let key = ContentHash::from(blake3::hash(b"shared_cache_key"));
                store.record(key.clone(), &[out.as_path()], None, PlatformScope::Exact).unwrap();

                corrupt_with_later_mtime(&out, &corrupted);

                prop_assert!(
                    !store.is_cached(&key, &[out.as_path()]).unwrap(),
                    "ContentHash must detect same-size corruption with later mtime"
                );
            }
        }
    }
}
