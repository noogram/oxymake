# Environment variables

This page is the **canonical, versioned reference** for environment
variables OxyMake reads and sets. Per `STATUS.md` §6, only the
variables listed under **Stable** are subject to SemVer discipline.

**Last reviewed:** 2026-12-25.

---

## Variables declared by a workflow

Root-level `[env]` and rule-level `env = { ... }` tables declare variables for
job commands. The rule table overrides the workflow table per key. Resolved
values reach local processes, Ray jobs and native Ray DAG tasks, and SLURM jobs.
Values are interpolated with the same placeholders as commands and the merged
table is included in cache identity; there is no cache-key opt-out.

Jobs inherit the executor process environment. Declared variables override an
inherited variable of the same name. Variables that OxyMake or a backend must
set for its own protocol are applied independently and take precedence on a
name collision; avoid the `OX_`, `OXYMAKE_`, `RAY_`, and `SLURM_` namespaces
for workflow-owned names. On SLURM, values are shell-quoted before `export`.

`env` is not the `environment` table: `environment` selects a software backend
such as uv, conda, Docker, Nix, or Apptainer.

---

## Variables OxyMake reads

### Stable

| Name | Where | Effect | Default |
|------|-------|--------|---------|
| `OX_CACHE_VALIDATION` | `ox run` | Override `--cache-validation`. Values: `mtime`, `mtime+hash`, `hash`. CLI flag wins when both are set. | (uses CLI flag, else `mtime+hash`) |
| `OX_SQLITE_JOURNAL` | every command that opens `state.db` or `cache.db` | Forces the SQLite journal of both databases. Values: `wal`, `rollback` (case-insensitive, surrounding whitespace ignored); any other value is an error, so a typo is not a silent fallback. Unset, the journal follows the filesystem: the write-ahead log on a local disk, a rollback journal (`DELETE`) on a network filesystem (NFS, Lustre, GPFS, CIFS/SMB, BeeGFS, CephFS, AFS, PanFS, 9p), because WAL needs memory shared between the processes that open the database, which such a filesystem does not provide between hosts (ADR-004). Set it to `rollback` to get that journal on a filesystem OxyMake does not recognise, and to `wal` to keep the write-ahead log on one it does. A database already in WAL mode is converted when it is opened; a process still holding it leaves it in WAL, with one warning, until the next opening. Unstable. | (follows the filesystem) |
| `OX_SESSION_LEASE_SECS` | `ox run` | Lease of a session's job claims, in seconds (ADR-012). The session heartbeats every third of it; a peer whose heartbeat is older than the lease is dead and its running jobs are reclaimed (the reclaim re-checks the heartbeat inside its transaction). Heartbeat and staleness are compared on the wall clock, assumed non-decreasing and shared by every session on the same `state.db` — the system clock on one host, NTP-synchronised clocks across hosts sharing the database; a skew or backward step larger than the lease is not detected (lengthen the lease where clocks are less trustworthy). A suspended run (laptop sleep, `SIGSTOP`) stops heartbeating and is reclaimed like a crashed one; when it resumes its terminal writes are rejected if a peer re-claimed the job, so it cannot overwrite the peer's result. Unstable. | `90` |

### Honoured external conventions

These follow widely-used conventions; OxyMake observes them but does
not own them.

| Name | Effect |
|------|--------|
| `NO_COLOR` | When set and non-empty, disables ANSI colour output. See [no-color.org](https://no-color.org). |
| `TERM=dumb` | Disables ANSI colour output. |
| `CI` | When set, treated as "non-interactive terminal" for colour and verbosity heuristics. |
| `HOME` | Used for `~` expansion in Oxymakefile paths. |

### Honoured by executor backends (subject to backend stability)

| Name | Where | Effect |
|------|-------|--------|
| `RAY_AUTH_MODE` | Ray executor | Enables dashboard token authentication when set to `token` (case-insensitive). |
| `RAY_AUTH_TOKEN` | Ray executor | Ray dashboard bearer token. Takes precedence over file sources; surrounding whitespace is ignored. |
| `RAY_AUTH_TOKEN_PATH` | Ray executor | Path to a Ray dashboard bearer-token file. Takes precedence over `~/.ray/auth_token`; surrounding whitespace in the file is ignored. An unreadable explicit path is an error. |
| `SLURM_JWT` | SLURM REST executor | JWT token for `slurmrestd`, used when `token_cmd` is not set, fails, or prints nothing. `token_cmd` wins over it. |
| `USER` / `SLURM_USER` | SLURM REST executor | `X-SLURM-USER-NAME` for `slurmrestd`, in that order, falling back to `root`. `sbatch` carries the submitting user's own identity, so the CLI path reads neither. |
| `XDG_CONFIG_HOME` | `ox run` | Config file lookup root. Defaults to `$HOME/.config`. |

These are honoured because the backend is stable for their use, not
because the variable names themselves are an OxyMake-owned surface. If
the SLURM backend's contract changes, expect the variables it reads to
change with it.

---

## Variables OxyMake sets (visible to scripts)

**`OX_JOB_ID` and `OX_WC_<wildcard>` are not reachable today.** Construction is
visible only in the SLURM job-array script generator
(`crates/ox-exec-slurm/src/job_script.rs`, `generate_array`), and **no command
reaches that generator**: `ox run --executor slurm` submits one
job per wildcard instance, never an array
([#75](https://github.com/noogram/oxymake/issues/75)). A single SLURM job, a
SLURM DAG job, the local executor and the Ray executors do not set `OX_JOB_ID`
or `OX_WC_<wildcard>`, so no route sets them as things stand. Where the table
below says "stable", it means: on a route that sets it, the name and semantics
are covered by `STATUS.md` §6 — not that any route sets it today. Treat this as
a known limitation, not an implementation to rely on.

For a portable workflow-owned variable, use `[env]` or rule-level `env`. The
variables below are executor metadata and remain limited to the route stated.

### Stable (SLURM job-array path only — unreachable from `ox run`)

| Name | Value |
|------|-------|
| `OX_JOB_ID` | Stable string identifier for the running job. Unique within a run. Only the SLURM array job script sets it, and nothing generates that script. |
| `OX_WC_<wildcard>` | One variable per wildcard in the rule's pattern. Example: a rule with output `results/{sample}.txt` would produce `OX_WC_sample=S001`. Same route, same limitation. |

### Unstable

| Name | Value |
|------|-------|
| `OX_ATTEMPT` | Which execution of the job this is, counting from 1. Set on SLURM for a rule that declares `resume`, and only there: SLURM runs such a job again after its time limit, and the command may choose what to do from the number (#72). |

Any other `OX_*` variable observed in a job's environment is
**implementation detail** and may change without a deprecation
window. If you find yourself relying on one, file an issue — that
is a signal we should promote it.

---

## Adding a new variable

When introducing a new environment variable that OxyMake reads or sets:

1. **Pick a tier** — default to **unstable**.
2. **Document it in this file** under the right section.
3. **Update `STATUS.md` §6**.
4. **Add a `CHANGELOG.md` entry** under `[Unreleased] / Added`.

Renaming or removing a *stable* variable requires a minor-version bump
and an entry under **Breaking changes** in `CHANGELOG.md`.

---

## Forward compatibility

Consumers should:

- Read a missing variable as "feature not requested" rather than as an
  error.
- Never depend on the *absence* of a variable for correctness — new
  variables may appear in any release.
- Treat the value of an unstable variable as opaque, even if it looks
  meaningful.
