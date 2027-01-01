//! Schema migration engine for `state.db`.
//!
//! OxyMake uses forward-only migrations to evolve the database schema.
//! Each migration is a function that transforms the schema from version N
//! to version N+1.  All pending migrations run inside one write
//! transaction (each step being a savepoint) so that a failure never
//! leaves the database in a half-migrated state and two connections
//! opening the same fresh database cannot interleave their steps.
//!
//! The current schema version is stored in the `schema_version` table
//! (a single-row table with one `INTEGER` column).  A freshly created
//! database starts at version 0 and is migrated to the latest version
//! on first open.
//!
//! # Adding a new migration
//!
//! 1. Write a `migrate_vN_to_vN1` function (wrap its SQL in
//!    `SAVEPOINT migration_step; … RELEASE migration_step;`, not
//!    `BEGIN … COMMIT`: it runs inside the transaction [`migrate`] holds).
//! 2. Add it to the match arm in [`migrate`].
//! 3. Bump `LATEST_VERSION`.

use rusqlite::Connection;

use crate::error::StateError;

/// The latest schema version.  Bump this when adding a migration.
const LATEST_VERSION: u32 = 16;

/// Run all pending migrations, bringing the database up to
/// `LATEST_VERSION`.
///
/// The version is read and every pending step is applied under a single
/// `BEGIN IMMEDIATE` transaction, so two connections migrating the same
/// fresh database serialise on SQLite's write lock: the second one waits
/// (`busy_timeout`), then re-reads the version its peer committed and
/// finds nothing left to do.  Reading the version *before* taking the
/// lock let the loser replay `ALTER TABLE` steps against the schema its
/// peer had just created (verification finding 3).
///
/// Each step is a savepoint inside that transaction.  If a step fails the
/// whole transaction is rolled back and the database is left at the
/// version it had before this call.
pub fn migrate(conn: &Connection) -> Result<(), StateError> {
    conn.execute_batch("BEGIN IMMEDIATE;")?;
    match migrate_locked(conn) {
        Ok(()) => {
            conn.execute_batch("COMMIT;")?;
            Ok(())
        }
        Err(e) => {
            let _ = conn.execute_batch("ROLLBACK;");
            Err(e)
        }
    }
}

/// The body of [`migrate`], run while the caller holds the write lock.
fn migrate_locked(conn: &Connection) -> Result<(), StateError> {
    // Ensure the version-tracking table exists.
    conn.execute_batch("CREATE TABLE IF NOT EXISTS schema_version (version INTEGER NOT NULL);")?;

    // Read the version only now, under the lock: a peer that migrated
    // while we waited has already committed its result.
    let current: u32 = conn
        .query_row(
            "SELECT COALESCE(MAX(version), 0) FROM schema_version",
            [],
            |row| row.get(0),
        )
        .unwrap_or(0);

    if current >= LATEST_VERSION {
        return Ok(());
    }

    for v in current..LATEST_VERSION {
        match v {
            0 => migrate_v0_to_v1(conn)?,
            1 => migrate_v1_to_v2(conn)?,
            2 => migrate_v2_to_v3(conn)?,
            3 => migrate_v3_to_v4(conn)?,
            4 => migrate_v4_to_v5(conn)?,
            5 => migrate_v5_to_v6(conn)?,
            6 => migrate_v6_to_v7(conn)?,
            7 => migrate_v7_to_v8(conn)?,
            8 => migrate_v8_to_v9(conn)?,
            9 => migrate_v9_to_v10(conn)?,
            10 => migrate_v10_to_v11(conn)?,
            11 => migrate_v11_to_v12(conn)?,
            12 => migrate_v12_to_v13(conn)?,
            13 => migrate_v13_to_v14(conn)?,
            14 => migrate_v14_to_v15(conn)?,
            15 => migrate_v15_to_v16(conn)?,
            _ => {
                return Err(StateError::Migration {
                    from: v,
                    to: v + 1,
                    reason: "unknown migration step".into(),
                });
            }
        }
    }

    Ok(())
}

/// Migration from version 0 (fresh database) to version 1.
///
/// Creates the four core tables: `sessions`, `jobs`, `runs`, and
/// `job_history`.  These tables support the cooperative multi-session
/// execution model described in OXYMAKE-THESIS.md section 6.13.
fn migrate_v0_to_v1(conn: &Connection) -> Result<(), StateError> {
    conn.execute_batch(
        "
        SAVEPOINT migration_step;

        CREATE TABLE IF NOT EXISTS sessions (
            id TEXT PRIMARY KEY,
            pid INTEGER NOT NULL,
            hostname TEXT NOT NULL,
            started_at INTEGER NOT NULL,
            target_filter TEXT,
            heartbeat_at INTEGER NOT NULL,
            status TEXT NOT NULL CHECK(status IN ('active', 'completed', 'interrupted'))
        );

        CREATE TABLE IF NOT EXISTS jobs (
            id TEXT PRIMARY KEY,
            rule_name TEXT NOT NULL,
            wildcards TEXT,
            status TEXT NOT NULL CHECK(status IN ('pending', 'running', 'completed', 'failed', 'skipped')),
            session_id TEXT REFERENCES sessions(id),
            locked_by TEXT,
            lock_expires_at INTEGER,
            cache_key TEXT,
            started_at INTEGER,
            completed_at INTEGER,
            exit_code INTEGER,
            output_hashes TEXT,
            log_path TEXT
        );

        CREATE TABLE IF NOT EXISTS runs (
            id TEXT PRIMARY KEY,
            started_at INTEGER NOT NULL,
            completed_at INTEGER,
            note TEXT,
            workflow_hash TEXT,
            job_count INTEGER,
            succeeded INTEGER DEFAULT 0,
            failed INTEGER DEFAULT 0,
            skipped INTEGER DEFAULT 0
        );

        CREATE TABLE IF NOT EXISTS job_history (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            run_id TEXT NOT NULL REFERENCES runs(id),
            job_id TEXT NOT NULL,
            rule_name TEXT NOT NULL,
            wildcards TEXT,
            input_hashes TEXT,
            output_hashes TEXT,
            params_hash TEXT,
            env_hash TEXT,
            executor TEXT,
            hostname TEXT,
            started_at INTEGER,
            completed_at INTEGER,
            wall_time_ms INTEGER,
            peak_mem_mb INTEGER,
            exit_code INTEGER
        );

        -- Record the new schema version.
        DELETE FROM schema_version;
        INSERT INTO schema_version (version) VALUES (1);

        RELEASE migration_step;
        ",
    )
    .map_err(|e| StateError::Migration {
        from: 0,
        to: 1,
        reason: e.to_string(),
    })?;

    Ok(())
}

/// Migration from version 1 to version 2.
///
/// Adds `'cancelled'` to the jobs status CHECK constraint so that
/// `ox cancel` can mark jobs as cancelled rather than resetting them
/// to pending.  SQLite does not support `ALTER TABLE … ALTER CONSTRAINT`,
/// so we recreate the table.
fn migrate_v1_to_v2(conn: &Connection) -> Result<(), StateError> {
    conn.execute_batch(
        "
        SAVEPOINT migration_step;

        CREATE TABLE jobs_v2 (
            id TEXT PRIMARY KEY,
            rule_name TEXT NOT NULL,
            wildcards TEXT,
            status TEXT NOT NULL CHECK(status IN ('pending', 'running', 'completed', 'failed', 'skipped', 'cancelled')),
            session_id TEXT REFERENCES sessions(id),
            locked_by TEXT,
            lock_expires_at INTEGER,
            cache_key TEXT,
            started_at INTEGER,
            completed_at INTEGER,
            exit_code INTEGER,
            output_hashes TEXT,
            log_path TEXT
        );

        INSERT INTO jobs_v2 SELECT * FROM jobs;

        DROP TABLE jobs;

        ALTER TABLE jobs_v2 RENAME TO jobs;

        DELETE FROM schema_version;
        INSERT INTO schema_version (version) VALUES (2);

        RELEASE migration_step;
        ",
    )
    .map_err(|e| StateError::Migration {
        from: 1,
        to: 2,
        reason: e.to_string(),
    })?;

    Ok(())
}

/// Migration from version 2 to version 3.
///
/// Adds `snapshots` and `snapshot_jobs` tables for named workflow state
/// snapshots.  A snapshot captures the Oxymakefile hash and per-job state
/// at a point in time, enabling comparison across parameter changes.
fn migrate_v2_to_v3(conn: &Connection) -> Result<(), StateError> {
    conn.execute_batch(
        "
        SAVEPOINT migration_step;

        CREATE TABLE IF NOT EXISTS snapshots (
            name TEXT PRIMARY KEY,
            created_at INTEGER NOT NULL,
            workflow_hash TEXT,
            description TEXT
        );

        CREATE TABLE IF NOT EXISTS snapshot_jobs (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            snapshot_name TEXT NOT NULL REFERENCES snapshots(name) ON DELETE CASCADE,
            job_id TEXT NOT NULL,
            rule_name TEXT NOT NULL,
            status TEXT NOT NULL,
            cache_key TEXT,
            output_hashes TEXT
        );

        CREATE INDEX IF NOT EXISTS idx_snapshot_jobs_name
            ON snapshot_jobs(snapshot_name);

        DELETE FROM schema_version;
        INSERT INTO schema_version (version) VALUES (3);

        RELEASE migration_step;
        ",
    )
    .map_err(|e| StateError::Migration {
        from: 2,
        to: 3,
        reason: e.to_string(),
    })?;

    Ok(())
}

/// Migration from version 3 to version 4.
///
/// Adds the `gates` table for manual approval gates in workflows.
/// A gate pauses the scheduler until explicitly approved or rejected.
fn migrate_v3_to_v4(conn: &Connection) -> Result<(), StateError> {
    conn.execute_batch(
        "
        SAVEPOINT migration_step;

        CREATE TABLE IF NOT EXISTS gates (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            rule_name TEXT NOT NULL,
            job_id TEXT NOT NULL,
            status TEXT NOT NULL CHECK(status IN ('pending', 'approved', 'rejected')) DEFAULT 'pending',
            created_at INTEGER NOT NULL,
            decided_at INTEGER,
            decided_by TEXT,
            reason TEXT
        );

        CREATE INDEX IF NOT EXISTS idx_gates_status ON gates(status);
        CREATE INDEX IF NOT EXISTS idx_gates_job ON gates(job_id);

        DELETE FROM schema_version;
        INSERT INTO schema_version (version) VALUES (4);

        RELEASE migration_step;
        ",
    )
    .map_err(|e| StateError::Migration {
        from: 3,
        to: 4,
        reason: e.to_string(),
    })?;

    Ok(())
}

/// Migration from version 4 to version 5.
///
/// Adds the `job_edges` table for persisting DAG edges between jobs.
/// This enables the dashboard to render the dependency graph without
/// needing access to the in-memory `JobGraph`.
fn migrate_v4_to_v5(conn: &Connection) -> Result<(), StateError> {
    conn.execute_batch(
        "
        SAVEPOINT migration_step;

        CREATE TABLE IF NOT EXISTS job_edges (
            from_job TEXT NOT NULL,
            to_job TEXT NOT NULL,
            edge_type TEXT NOT NULL DEFAULT 'dependency',
            PRIMARY KEY (from_job, to_job)
        );

        CREATE INDEX IF NOT EXISTS idx_job_edges_from ON job_edges(from_job);
        CREATE INDEX IF NOT EXISTS idx_job_edges_to ON job_edges(to_job);

        DELETE FROM schema_version;
        INSERT INTO schema_version (version) VALUES (5);

        RELEASE migration_step;
        ",
    )
    .map_err(|e| StateError::Migration {
        from: 4,
        to: 5,
        reason: e.to_string(),
    })?;

    Ok(())
}

/// Migration from version 5 to version 6.
///
/// Adds DAG-level submission tracking for remote executors (Ray, SLURM).
/// - `dag_submissions` table: tracks each DAG submission with run_id,
///   executor type, and dashboard address.
/// - `executor_submission_id` column on `jobs`: maps OxyMake job IDs to
///   executor-specific submission IDs (e.g., Ray submission IDs).
fn migrate_v5_to_v6(conn: &Connection) -> Result<(), StateError> {
    conn.execute_batch(
        "
        SAVEPOINT migration_step;

        CREATE TABLE IF NOT EXISTS dag_submissions (
            run_id TEXT PRIMARY KEY,
            executor TEXT NOT NULL,
            dashboard_address TEXT,
            total_jobs INTEGER NOT NULL,
            submitted_at INTEGER NOT NULL,
            completed_at INTEGER
        );

        -- Add executor_submission_id column to jobs table for mapping
        -- OxyMake job IDs to remote executor submission IDs.
        ALTER TABLE jobs ADD COLUMN executor_submission_id TEXT;

        DELETE FROM schema_version;
        INSERT INTO schema_version (version) VALUES (6);

        RELEASE migration_step;
        ",
    )
    .map_err(|e| StateError::Migration {
        from: 5,
        to: 6,
        reason: e.to_string(),
    })?;

    Ok(())
}

/// Migration from version 6 to version 7.
///
/// Adds `run_id` column to the `jobs` table so that each job can be
/// associated with the `ox run` invocation that registered it.  This
/// enables `ox status` to scope its display to a single run instead
/// of dumping the accumulated state from all past runs.
fn migrate_v6_to_v7(conn: &Connection) -> Result<(), StateError> {
    conn.execute_batch(
        "
        SAVEPOINT migration_step;

        ALTER TABLE jobs ADD COLUMN run_id TEXT REFERENCES runs(id);

        CREATE INDEX IF NOT EXISTS idx_jobs_run_id ON jobs(run_id);

        DELETE FROM schema_version;
        INSERT INTO schema_version (version) VALUES (7);

        RELEASE migration_step;
        ",
    )
    .map_err(|e| StateError::Migration {
        from: 6,
        to: 7,
        reason: e.to_string(),
    })?;

    Ok(())
}

/// Migration from version 7 to version 8.
///
/// Adds reproducibility and provenance columns to the `job_history` table
/// for Stage 2 artifact metadata tracking.
fn migrate_v7_to_v8(conn: &Connection) -> Result<(), StateError> {
    conn.execute_batch(
        "
        SAVEPOINT migration_step;

        ALTER TABLE job_history ADD COLUMN reproducibility_class TEXT;
        ALTER TABLE job_history ADD COLUMN artifact_provenance_json TEXT;

        DELETE FROM schema_version;
        INSERT INTO schema_version (version) VALUES (8);

        RELEASE migration_step;
        ",
    )
    .map_err(|e| StateError::Migration {
        from: 7,
        to: 8,
        reason: e.to_string(),
    })?;

    Ok(())
}

/// Migration from version 8 to version 9.
///
/// Adds a `cached` column to `jobs` so that cached jobs are stored with
/// `status = 'completed', cached = 1` instead of `status = 'skipped'`.
/// Existing "skipped" rows are migrated to `completed` + `cached = 1`.
fn migrate_v8_to_v9(conn: &Connection) -> Result<(), StateError> {
    conn.execute_batch(
        "
        SAVEPOINT migration_step;

        ALTER TABLE jobs ADD COLUMN cached INTEGER NOT NULL DEFAULT 0;

        UPDATE jobs SET status = 'completed', cached = 1 WHERE status = 'skipped';

        DELETE FROM schema_version;
        INSERT INTO schema_version (version) VALUES (9);

        RELEASE migration_step;
        ",
    )
    .map_err(|e| StateError::Migration {
        from: 8,
        to: 9,
        reason: e.to_string(),
    })?;

    Ok(())
}

/// Migration from version 9 to version 10.
///
/// Gates become **named** records so the scheduler's `GateCheck`
/// (which identifies gates by `GateId`, the `[gate.<name>]` key) and
/// `ox gate approve <name>` can address them.  The table is recreated
/// because `rule_name` / `job_id` were `NOT NULL` and a gate registered
/// by the scheduler blocks a *set* of jobs, not one job.
///
/// New shape:
/// - `name TEXT NOT NULL` — the `[gate.<name>]` key.
/// - `run_id TEXT` — the `ox run` invocation that reached the gate.
/// - `rule_name` / `job_id` — kept nullable for rows written by the
///   pre-v10 API; the run path no longer fills them.
/// - `UNIQUE (name, run_id)` (partial, `run_id IS NOT NULL`) — one record
///   per gate per run.  A pending gate is therefore identified
///   unambiguously by name whenever a single run is waiting on it.
///
/// Existing rows are backfilled with `name = rule_name` and `run_id = NULL`.
fn migrate_v9_to_v10(conn: &Connection) -> Result<(), StateError> {
    conn.execute_batch(
        "
        SAVEPOINT migration_step;

        CREATE TABLE gates_v10 (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            name TEXT NOT NULL,
            run_id TEXT,
            rule_name TEXT,
            job_id TEXT,
            status TEXT NOT NULL CHECK(status IN ('pending', 'approved', 'rejected')) DEFAULT 'pending',
            created_at INTEGER NOT NULL,
            decided_at INTEGER,
            decided_by TEXT,
            reason TEXT
        );

        INSERT INTO gates_v10
            (id, name, run_id, rule_name, job_id, status, created_at, decided_at, decided_by, reason)
        SELECT id, rule_name, NULL, rule_name, job_id, status, created_at, decided_at, decided_by, reason
        FROM gates;

        DROP TABLE gates;

        ALTER TABLE gates_v10 RENAME TO gates;

        CREATE INDEX IF NOT EXISTS idx_gates_status ON gates(status);
        CREATE INDEX IF NOT EXISTS idx_gates_name ON gates(name);
        CREATE UNIQUE INDEX IF NOT EXISTS idx_gates_name_run
            ON gates(name, run_id) WHERE run_id IS NOT NULL;

        DELETE FROM schema_version;
        INSERT INTO schema_version (version) VALUES (10);

        RELEASE migration_step;
        ",
    )
    .map_err(|e| StateError::Migration {
        from: 9,
        to: 10,
        reason: e.to_string(),
    })?;

    Ok(())
}

/// Migration from version 10 to version 11.
///
/// Adds per-job usage observations to `job_history`: `cpu_time_ms` (user +
/// system CPU time reported by the executor) and `node` (the host a remote
/// executor ran the job on, e.g. a Ray task's node). Existing rows keep
/// `NULL`: they were never measured.
fn migrate_v10_to_v11(conn: &Connection) -> Result<(), StateError> {
    conn.execute_batch(
        "
        SAVEPOINT migration_step;

        ALTER TABLE job_history ADD COLUMN cpu_time_ms INTEGER;
        ALTER TABLE job_history ADD COLUMN node TEXT;

        DELETE FROM schema_version;
        INSERT INTO schema_version (version) VALUES (11);

        RELEASE migration_step;
        ",
    )
    .map_err(|e| StateError::Migration {
        from: 10,
        to: 11,
        reason: e.to_string(),
    })?;

    Ok(())
}

/// Add invocation labels; legacy runs have an empty metadata object.
fn migrate_v11_to_v12(conn: &Connection) -> Result<(), StateError> {
    conn.execute_batch(
        "SAVEPOINT migration_step;
         ALTER TABLE runs ADD COLUMN metadata TEXT NOT NULL DEFAULT '{}';
         DELETE FROM schema_version;
         INSERT INTO schema_version (version) VALUES (12);
         RELEASE migration_step;",
    )
    .map_err(|e| StateError::Migration {
        from: 11,
        to: 12,
        reason: e.to_string(),
    })?;
    Ok(())
}

/// Retain terminal state and submission identity when live jobs move to another run.
fn migrate_v12_to_v13(conn: &Connection) -> Result<(), StateError> {
    conn.execute_batch(
        "SAVEPOINT migration_step;
         ALTER TABLE job_history ADD COLUMN status TEXT;
         ALTER TABLE job_history ADD COLUMN cached INTEGER;
         ALTER TABLE job_history ADD COLUMN submission_id TEXT;
         DELETE FROM schema_version;
         INSERT INTO schema_version (version) VALUES (13);
         RELEASE migration_step;",
    )
    .map_err(|e| StateError::Migration {
        from: 12,
        to: 13,
        reason: e.to_string(),
    })?;
    Ok(())
}

/// Record what SLURM allocated to a job and for how long, so `ox history`
/// can say how many GPU, CPU and billing hours a run used. Existing rows keep
/// `NULL`: their allocation was never read.
fn migrate_v13_to_v14(conn: &Connection) -> Result<(), StateError> {
    conn.execute_batch(
        "SAVEPOINT migration_step;
         ALTER TABLE job_history ADD COLUMN alloc_cpus INTEGER;
         ALTER TABLE job_history ADD COLUMN alloc_gpus INTEGER;
         ALTER TABLE job_history ADD COLUMN alloc_billing INTEGER;
         ALTER TABLE job_history ADD COLUMN alloc_ms INTEGER;
         DELETE FROM schema_version;
         INSERT INTO schema_version (version) VALUES (14);
         RELEASE migration_step;",
    )
    .map_err(|e| StateError::Migration {
        from: 13,
        to: 14,
        reason: e.to_string(),
    })?;
    Ok(())
}

/// Record how many times a job was executed, for a rule that resumes after
/// its time limit (#72). Existing rows keep `NULL`: accounting was read once,
/// for one execution, and nothing said there were others.
fn migrate_v14_to_v15(conn: &Connection) -> Result<(), StateError> {
    conn.execute_batch(
        "SAVEPOINT migration_step;
         ALTER TABLE job_history ADD COLUMN executions INTEGER;
         DELETE FROM schema_version;
         INSERT INTO schema_version (version) VALUES (15);
         RELEASE migration_step;",
    )
    .map_err(|e| StateError::Migration {
        from: 14,
        to: 15,
        reason: e.to_string(),
    })?;
    Ok(())
}

/// Migration from version 15 to version 16.
///
/// Records the tags of each job, so `ox cancel --where KEY=VALUE` can select
/// by tag without loading the workflow — what is out there is what was
/// submitted, not what the Oxymakefile would build today.
///
/// The column is nullable on purpose: `NULL` marks a row written before this
/// migration, whose tags nothing recorded. An empty object `{}` means the job
/// has no tags. A selection by tag must tell the two apart.
fn migrate_v15_to_v16(conn: &Connection) -> Result<(), StateError> {
    conn.execute_batch(
        "SAVEPOINT migration_step;
         ALTER TABLE jobs ADD COLUMN tags TEXT;
         DELETE FROM schema_version;
         INSERT INTO schema_version (version) VALUES (16);
         RELEASE migration_step;",
    )
    .map_err(|e| StateError::Migration {
        from: 15,
        to: 16,
        reason: e.to_string(),
    })?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use rusqlite::Connection;

    /// A database written before the allocation columns existed opens, gains
    /// them empty, and keeps every row it had (#74).
    #[test]
    fn v14_adds_allocation_columns_to_v13_history_and_keeps_rows() {
        let conn = v9_database();
        migrate_v9_to_v10(&conn).unwrap();
        migrate_v10_to_v11(&conn).unwrap();
        migrate_v11_to_v12(&conn).unwrap();
        migrate_v12_to_v13(&conn).unwrap();
        conn.execute_batch(
            "INSERT INTO runs (id, started_at) VALUES ('legacy', 42);
             INSERT INTO job_history (run_id, job_id, rule_name, wall_time_ms, node, status)
             VALUES ('legacy', 'j1', 'r', 7000, 'c1', 'completed');",
        )
        .unwrap();
        let tmp = tempfile::NamedTempFile::new().unwrap();
        conn.execute("VACUUM INTO ?1", [tmp.path().to_str().unwrap()])
            .unwrap();
        let db = crate::db::StateDb::open(tmp.path()).unwrap();
        let version: u32 = db
            .conn()
            .query_row("SELECT MAX(version) FROM schema_version", [], |row| {
                row.get(0)
            })
            .unwrap();
        assert_eq!(version, LATEST_VERSION);
        let jobs = db.job_history_for_run("legacy").unwrap();
        assert_eq!(jobs.len(), 1);
        assert_eq!(jobs[0].wall_time_ms, Some(7000));
        assert_eq!(jobs[0].node.as_deref(), Some("c1"));
        assert_eq!(jobs[0].alloc_cpus, None);
        assert_eq!(jobs[0].alloc_gpus, None);
        assert_eq!(jobs[0].alloc_billing, None);
        assert_eq!(jobs[0].alloc_ms, None);
        assert_eq!(jobs[0].executions, None);
    }

    /// The execution count of #72 arrives empty on a database written before
    /// it, and the rows it had are still there.
    #[test]
    fn v15_adds_the_execution_count_to_v14_history_and_keeps_rows() {
        let conn = v9_database();
        migrate_v9_to_v10(&conn).unwrap();
        migrate_v10_to_v11(&conn).unwrap();
        migrate_v11_to_v12(&conn).unwrap();
        migrate_v12_to_v13(&conn).unwrap();
        migrate_v13_to_v14(&conn).unwrap();
        conn.execute_batch(
            "INSERT INTO runs (id, started_at) VALUES ('legacy', 42);
             INSERT INTO job_history (run_id, job_id, rule_name, alloc_ms, alloc_cpus, status)
             VALUES ('legacy', 'j1', 'r', 7000, 4, 'completed');",
        )
        .unwrap();
        migrate_v14_to_v15(&conn).unwrap();
        let version: u32 = conn
            .query_row("SELECT MAX(version) FROM schema_version", [], |row| {
                row.get(0)
            })
            .unwrap();
        assert_eq!(version, 15);
        let (alloc_ms, executions): (Option<u64>, Option<u32>) = conn
            .query_row(
                "SELECT alloc_ms, executions FROM job_history WHERE job_id = 'j1'",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap();
        assert_eq!(alloc_ms, Some(7000));
        assert_eq!(executions, None);
    }

    /// A job row written before the tags column keeps its fields and gets no
    /// tags: `NULL` is how a selection by tag knows it cannot judge that row.
    #[test]
    fn v16_leaves_the_tags_of_an_older_job_row_unknown() {
        let conn = v9_database();
        for step in [
            migrate_v9_to_v10,
            migrate_v10_to_v11,
            migrate_v11_to_v12,
            migrate_v12_to_v13,
            migrate_v13_to_v14,
            migrate_v14_to_v15,
        ] {
            step(&conn).unwrap();
        }
        conn.execute_batch(
            "INSERT INTO jobs (id, rule_name, status) VALUES ('j1', 'r', 'running');",
        )
        .unwrap();
        migrate_v15_to_v16(&conn).unwrap();
        let version: u32 = conn
            .query_row("SELECT MAX(version) FROM schema_version", [], |row| {
                row.get(0)
            })
            .unwrap();
        assert_eq!(version, 16);
        let (rule, tags): (String, Option<String>) = conn
            .query_row(
                "SELECT rule_name, tags FROM jobs WHERE id = 'j1'",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        assert_eq!(rule, "r");
        assert_eq!(tags, None);
    }

    #[test]
    fn v13_reads_v12_history_with_nullable_observations() {
        let conn = v9_database();
        migrate_v9_to_v10(&conn).unwrap();
        migrate_v10_to_v11(&conn).unwrap();
        migrate_v11_to_v12(&conn).unwrap();
        conn.execute_batch("INSERT INTO runs (id, started_at) VALUES ('legacy', 42);
            INSERT INTO job_history (run_id, job_id, rule_name, exit_code) VALUES
            ('legacy', 'ok', 'r', 0), ('legacy', 'bad', 'r', 9), ('legacy', 'ambiguous', 'r', NULL);").unwrap();
        // Reopen a real v12 file through the public API, including migration.
        let tmp = tempfile::NamedTempFile::new().unwrap();
        conn.execute("VACUUM INTO ?1", [tmp.path().to_str().unwrap()])
            .unwrap();
        let db = crate::db::StateDb::open(tmp.path()).unwrap();
        let units = db.unit_views("legacy", 100, 90).unwrap();
        assert_eq!(units.len(), 3);
        for (id, state) in [
            ("ok", "completed"),
            ("bad", "failed"),
            ("ambiguous", "unknown"),
        ] {
            let unit = units.iter().find(|unit| unit.view.id == id).unwrap();
            assert_eq!(unit.view.effective.as_str(), state);
            assert_eq!(unit.submission_id, None);
            assert_eq!(unit.cache_hit, None);
        }
        assert_eq!(
            db.effective_job_counts(Some("legacy"), 100, 90)
                .unwrap()
                .total(),
            3
        );
        let absent: i64 = db.conn().query_row(
            "SELECT COUNT(*) FROM job_history WHERE status IS NULL AND cached IS NULL AND submission_id IS NULL",
            [], |row| row.get(0)).unwrap();
        assert_eq!(absent, 3);
    }

    #[test]
    fn v12_preserves_legacy_runs_with_empty_metadata() {
        let conn = v9_database();
        migrate_v9_to_v10(&conn).unwrap();
        migrate_v10_to_v11(&conn).unwrap();
        conn.execute(
            "INSERT INTO runs (id, started_at, note) VALUES ('legacy', 42, 'keep')",
            [],
        )
        .unwrap();
        migrate(&conn).unwrap();
        let row: (String, u64, String, String) = conn
            .query_row(
                "SELECT id, started_at, note, metadata FROM runs",
                [],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
            )
            .unwrap();
        assert_eq!(row, ("legacy".into(), 42, "keep".into(), "{}".into()));
        migrate(&conn).unwrap();
    }

    #[test]
    fn fresh_database_migrates_to_v1() {
        let conn = Connection::open_in_memory().unwrap();
        migrate(&conn).unwrap();

        let version: u32 = conn
            .query_row("SELECT version FROM schema_version", [], |row| row.get(0))
            .unwrap();
        assert_eq!(version, LATEST_VERSION);
    }

    #[test]
    fn migration_is_idempotent() {
        let conn = Connection::open_in_memory().unwrap();
        migrate(&conn).unwrap();
        // Running again should be a no-op.
        migrate(&conn).unwrap();

        let version: u32 = conn
            .query_row("SELECT version FROM schema_version", [], |row| row.get(0))
            .unwrap();
        assert_eq!(version, LATEST_VERSION);
    }

    /// Verification finding 3: two connections migrating the same fresh
    /// file database concurrently must both succeed and agree on the
    /// latest version.  Before the version read was taken under the write
    /// lock, the loser replayed `ALTER TABLE` steps its peer had applied
    /// and failed with "duplicate column name".
    #[test]
    fn concurrent_fresh_database_migration_is_serialised() {
        for _round in 0..5 {
            let tmp = tempfile::NamedTempFile::new().unwrap();
            let path = tmp.path().to_path_buf();
            let barrier = std::sync::Arc::new(std::sync::Barrier::new(2));

            let workers: Vec<_> = (0..2)
                .map(|_| {
                    let path = path.clone();
                    let barrier = barrier.clone();
                    std::thread::spawn(move || {
                        let conn = Connection::open(&path).unwrap();
                        conn.busy_timeout(std::time::Duration::from_secs(30))
                            .unwrap();
                        barrier.wait();
                        migrate(&conn).map(|()| {
                            conn.query_row("SELECT version FROM schema_version", [], |row| {
                                row.get::<_, u32>(0)
                            })
                            .unwrap()
                        })
                    })
                })
                .collect();

            for w in workers {
                let version = w
                    .join()
                    .unwrap()
                    .expect("concurrent migration must succeed");
                assert_eq!(version, LATEST_VERSION);
            }
        }
    }

    /// Deterministic form of the race above: connection A holds the write
    /// lock and applies every migration; connection B calls [`migrate`]
    /// meanwhile.  B must wait for A's commit, then re-read the version and
    /// apply nothing — never replay A's steps.
    #[test]
    fn migration_waits_for_the_peer_holding_the_write_lock() {
        let tmp = tempfile::NamedTempFile::new().unwrap();
        let path = tmp.path().to_path_buf();

        let a = Connection::open(&path).unwrap();
        a.busy_timeout(std::time::Duration::from_secs(30)).unwrap();
        a.execute_batch("BEGIN IMMEDIATE;").unwrap();

        let b_path = path.clone();
        let b = std::thread::spawn(move || {
            let conn = Connection::open(&b_path).unwrap();
            conn.busy_timeout(std::time::Duration::from_secs(30))
                .unwrap();
            migrate(&conn).map(|()| {
                let version: u32 = conn
                    .query_row("SELECT version FROM schema_version", [], |row| row.get(0))
                    .unwrap();
                let columns: i64 = conn
                    .query_row(
                        "SELECT COUNT(*) FROM pragma_table_info('jobs') WHERE name = 'executor_submission_id'",
                        [],
                        |row| row.get(0),
                    )
                    .unwrap();
                (version, columns)
            })
        });

        // Give B time to block on the lock, then let A do the whole
        // migration and commit.
        std::thread::sleep(std::time::Duration::from_millis(300));
        migrate_locked(&a).unwrap();
        a.execute_batch("COMMIT;").unwrap();

        let (version, columns) = b.join().unwrap().expect("B must succeed after A commits");
        assert_eq!(version, LATEST_VERSION);
        assert_eq!(columns, 1, "B must not replay A's ALTER TABLE steps");
    }

    #[test]
    fn tables_exist_after_migration() {
        let conn = Connection::open_in_memory().unwrap();
        migrate(&conn).unwrap();

        for table in &[
            "sessions",
            "jobs",
            "runs",
            "job_history",
            "snapshots",
            "snapshot_jobs",
            "job_edges",
            "gates",
        ] {
            let exists: bool = conn
                .query_row(
                    "SELECT COUNT(*) > 0 FROM sqlite_master WHERE type='table' AND name=?1",
                    [table],
                    |row| row.get(0),
                )
                .unwrap();
            assert!(exists, "table {table} should exist after migration");
        }
    }

    #[test]
    fn v8_adds_reproducibility_columns_to_job_history() {
        let conn = Connection::open_in_memory().unwrap();
        migrate(&conn).unwrap();

        // Verify the new columns exist by inserting a row with them.
        conn.execute(
            "INSERT INTO runs (id, started_at) VALUES ('test-run', 1000)",
            [],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO job_history
                (run_id, job_id, rule_name, reproducibility_class, artifact_provenance_json)
             VALUES ('test-run', 'j1', 'build', 'deterministic', '{}')",
            [],
        )
        .unwrap();

        let (repro, prov): (Option<String>, Option<String>) = conn
            .query_row(
                "SELECT reproducibility_class, artifact_provenance_json FROM job_history WHERE job_id = 'j1'",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap();

        assert_eq!(repro.as_deref(), Some("deterministic"));
        assert_eq!(prov.as_deref(), Some("{}"));
    }

    #[test]
    fn v11_adds_usage_columns_to_job_history_and_keeps_rows() {
        let conn = v9_database();
        migrate_v9_to_v10(&conn).unwrap();
        conn.execute_batch(
            "INSERT INTO runs (id, started_at) VALUES ('old-run', 1000);
             INSERT INTO job_history (run_id, job_id, rule_name, peak_mem_mb)
             VALUES ('old-run', 'j1', 'build', 3);",
        )
        .unwrap();

        migrate(&conn).unwrap();

        let row: (Option<u64>, Option<u64>, Option<String>) = conn
            .query_row(
                "SELECT peak_mem_mb, cpu_time_ms, node FROM job_history WHERE job_id = 'j1'",
                [],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .unwrap();
        assert_eq!(row, (Some(3), None, None));
        let version: u32 = conn
            .query_row("SELECT version FROM schema_version", [], |row| row.get(0))
            .unwrap();
        assert_eq!(version, LATEST_VERSION);
    }

    /// Bring an in-memory database to schema v9 exactly as a pre-v10
    /// binary would have left it (all migrations except the last one).
    fn v9_database() -> Connection {
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch("CREATE TABLE IF NOT EXISTS schema_version (version INTEGER NOT NULL);")
            .unwrap();
        migrate_v0_to_v1(&conn).unwrap();
        migrate_v1_to_v2(&conn).unwrap();
        migrate_v2_to_v3(&conn).unwrap();
        migrate_v3_to_v4(&conn).unwrap();
        migrate_v4_to_v5(&conn).unwrap();
        migrate_v5_to_v6(&conn).unwrap();
        migrate_v6_to_v7(&conn).unwrap();
        migrate_v7_to_v8(&conn).unwrap();
        migrate_v8_to_v9(&conn).unwrap();
        let version: u32 = conn
            .query_row("SELECT version FROM schema_version", [], |row| row.get(0))
            .unwrap();
        assert_eq!(version, 9);
        conn
    }

    #[test]
    fn v10_migrates_existing_gates_to_named_records() {
        let conn = v9_database();

        // A gate written by the v4..v9 schema: keyed by rule/job, no name.
        conn.execute(
            "INSERT INTO gates (rule_name, job_id, status, created_at, decided_at, decided_by, reason)
             VALUES ('deploy', 'deploy-A', 'approved', 1000, 1010, 'alice', 'ok')",
            [],
        )
        .unwrap();
        // The v9 table must not have a `name` column yet.
        assert!(conn.prepare("SELECT name FROM gates").is_err());

        migrate(&conn).unwrap();

        let version: u32 = conn
            .query_row("SELECT version FROM schema_version", [], |row| row.get(0))
            .unwrap();
        assert_eq!(version, LATEST_VERSION);

        #[allow(clippy::type_complexity)]
        let (id, name, run_id, rule, job, status, decided_by): (
            i64,
            String,
            Option<String>,
            Option<String>,
            Option<String>,
            String,
            Option<String>,
        ) = conn
            .query_row(
                "SELECT id, name, run_id, rule_name, job_id, status, decided_by FROM gates",
                [],
                |row| {
                    Ok((
                        row.get(0)?,
                        row.get(1)?,
                        row.get(2)?,
                        row.get(3)?,
                        row.get(4)?,
                        row.get(5)?,
                        row.get(6)?,
                    ))
                },
            )
            .unwrap();
        assert_eq!(id, 1, "ids are preserved across the table rebuild");
        assert_eq!(name, "deploy", "name is backfilled from rule_name");
        assert_eq!(run_id, None);
        assert_eq!(rule.as_deref(), Some("deploy"));
        assert_eq!(job.as_deref(), Some("deploy-A"));
        assert_eq!(status, "approved");
        assert_eq!(decided_by.as_deref(), Some("alice"));
    }

    #[test]
    fn v10_enforces_one_gate_record_per_name_and_run() {
        let conn = Connection::open_in_memory().unwrap();
        migrate(&conn).unwrap();

        conn.execute(
            "INSERT INTO gates (name, run_id, status, created_at) VALUES ('qc', 'run-1', 'pending', 1)",
            [],
        )
        .unwrap();
        // Same name, different run: allowed.
        conn.execute(
            "INSERT INTO gates (name, run_id, status, created_at) VALUES ('qc', 'run-2', 'pending', 1)",
            [],
        )
        .unwrap();
        // Same (name, run): rejected by the unique index.
        let dup = conn.execute(
            "INSERT INTO gates (name, run_id, status, created_at) VALUES ('qc', 'run-1', 'pending', 1)",
            [],
        );
        assert!(dup.is_err(), "duplicate (name, run_id) must be refused");
    }
}
