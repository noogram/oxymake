# OxyMake — Surface Status

> **Honest minimum.** This file declares, per public surface, what is **stable**
> (we will break it only with a major-version bump and a deprecation window)
> and what is **unstable** (it may change shape, name, or disappear between any
> two pre-1.0 releases).
>
> A reader who knows what is unstable trusts the project **more**, not less.

**Project release stage:** pre-1.0 (`0.x`). Until `1.0`, the
[Cargo / SemVer convention](https://doc.rust-lang.org/cargo/reference/semver.html)
treats every `0.X.Y → 0.(X+1).0` bump as potentially breaking. We use that
window to consolidate the unstable surfaces below.

**Last reviewed:** 2027-01-01, against 0.11.0.
Re-read every 8 weeks or at every minor-version bump, whichever comes first.

---

## The seven public surfaces

| # | Surface | Status | Stability tier |
|---|---------|--------|----------------|
| 1 | `ox` CLI subcommands and flags | partial | mixed — see below |
| 2 | `Oxymakefile.toml` schema | partial | mixed — see below |
| 3 | `.oxymake/state.db` (SQLite schema) | unstable | internal — accessed only via `ox` |
| 4 | `--json` / NDJSON event stream | partial | event **names** stable; payload fields unstable |
| 5 | Plugin Rule API (extension traits) | unstable | source-level only; SemVer not yet enforced |
| 6 | Environment variables (`OX_*`) | unstable | only `OX_CACHE_VALIDATION` documented today |
| 7 | `ox.lock` reproducibility lockfile | unstable | `schema_version = 1`, no rollover policy yet |

Each surface is detailed below. **Anything not explicitly listed under
"Stable today" should be considered unstable**, even if it appears in
`--help`, in the book, or in a code snippet.

---

## 1. `ox` CLI subcommands and flags

The `ox` binary exposes 29 subcommands today (see `crates/ox-cli/src/lib.rs`).

### Stable today

- **`ox run`** — core invocation. The following flags are **stable**:
  - `<target>` positional argument
  - `--jobs / -j`
  - `--report-json <path>`
  - `--executor <name>` (the *flag*; backends themselves are tiered separately)
  - `--profile <name>`
  - `--keep-going / -k`
  - `--cache-validation <strategy>` (values: `mtime`, `mtime+hash`, `hash`;
    default `mtime+hash`, content-verifying — ADR-006 amendment)
  - `--no-cache`

  Five `ox run` flags are shipped but **unstable**: `--cache-remote <dir>`,
  `--resource-budget KEY=VALUE`, `--metadata KEY=VALUE`, `--ray-python PATH`, and
  `--ray-allow-pending`. `--cache-remote`
  stores each recorded unit's output blobs, then one computation entry per
  cache key, in a shared directory, and forces content-hash validation. A
  checkout with fresh local state, the same workflow and the same raw inputs
  restores and skips the units recorded there (ADR-022). Writers of the
  directory are trusted producers for every run that reads it. The unstable
  `ox invalidate --cache-remote DIR` flag recalls entries for invalidated local
  keys and calculable current workflow keys, preserving blobs and unrelated
  remote entries. `ox run --dry-run` reads no remote entries and reports that
  remote restoration may replace execution.
- **`ox init`** — `ox init [dir] [--force]`.
- **`ox plan`**, **`ox status`**, **`ox lint`**, **`ox explain`**,
  **`ox query`**, **`ox logs`**, **`ox history`** — *names* and *exit codes*
  are stable. The shape of their human-readable output is **unstable**
  (use `--report-json` / structured outputs where available).
- **`ox lock`** — name and exit codes stable. Lockfile schema is unstable
  (see §7).
- **`ox cancel`**, **`ox invalidate`**, **`ox clean`** — names and the
  fact that they mutate state stable; specific flags unstable.
  `clean --events` guards live sessions and includes temporaries older than
  300 seconds. The source-level `ox_report_json::reporter::is_event_log_temporary`
  name predicate is unstable.
- **`ox translate`**, **`ox export`** — *names* and the positional
  `FORMAT` argument (`snakemake`, `wdl`) are stable. Promoted in 0.4.0, the
  release that chose not to touch them: the cache-adoption commands were
  named `cache-export` / `cache-import` precisely so that `ox export` keeps
  its one meaning (ADR-019 amendment). Output shape is unstable.
- Global flags: `--color {auto,always,never}` is stable. `--version` is
  stable (Cargo guarantee).

Explicit `ox status --run ID` and `ox history --run-id ID` selectors are
exact, case-sensitive local keys. OxyMake does not add `run-`, fold case, or
accept unique or ambiguous prefixes. A missing selector exits 1 before path
reads, synchronization, or remote requests. In JSON mode it writes one
`run_not_found` diagnostic to stderr and no success payload to stdout. A known
run with no job-history rows remains a successful selection. `ox cancel` keeps
its job, output, rule, tag, session, and all-jobs selectors; it has no run
selector.

### Unstable

- `ox run --metadata KEY=VALUE` attaches repeatable run labels to Ray
  submission metadata, `run_started.metadata`, and `ox history --json` run
  records. Labels are excluded from cache identity; SLURM comments are not
  supported. Event and history schema versions stay at 1 (additive fields).
- `ox history --json` reports `cpu_hours`, `gpu_hours`, `billing_hours` and
  `hours_unknown` for a run, and the same three hours for each job of
  `--run-id`. They come from what SLURM allocated times how long the
  allocation was held; `null` means the source did not report them, never
  zero. A site's own accounting stays the reference. History schema version
  stays at 1 (additive fields).
- What `resume` adds to the JSON of four commands: `attempt` in
  `ox status --json --units`, `executions` in `ox history --run-id ID --json`,
  and `resume`, the worst case of a rule, in `ox plan --json` and in the
  `dry_run_job` event. The fields are additive: no schema version changes.
- `slurm_state` in `ox status --json --units`: SLURM's last answer for a job
  whose end is not recorded yet. Additive, like the fields above.
- `ox run --resource-budget KEY=VALUE` enables per-run local admission with
  repeatable, comma-separated capacities. It validates the selected DAG even
  when all jobs are cached; in mixed SLURM runs only selected local jobs
  participate. It does not coordinate concurrent runs.
- `ox run --ray-python PATH` selects the Python executable on Ray hosts for
  the native DAG driver and call-mode wrappers (default `python3`). It is
  CLI-only and does not change ordinary task interpreters.
- `ox run --ray-allow-pending` opts out of Ray's live-node capacity check;
  it does not disable resource validation. Ray custom names reject surrounding
  whitespace and collisions with built-in names or reserved prefixes.
- `ox plan --set KEY=VALUE` and `ox plan --profile NAME` give the plan the
  configuration `ox run` would resolve with the same options.

- **All other subcommands**: `dag`, `snapshot`, `gate`, `serve`,
  `subscribe`, `top`, `dashboard`, `test`, `check-consistency`,
  `cache-export`, `cache-import`, `migrate`, `logo`. These exist for exploration and
  may be renamed, restructured, or removed before `1.0`.
- The cache-adoption JSON manifest is an **unstable, versioned** compatibility
  surface. Readers dispatch on kind `oxymake.cache-adoption-manifest` and
  `format_version`; incompatible additions require a new format version.
- The textual output format of every subcommand (column order,
  emoji, summaries) is **unstable** by default. Use `--json` /
  `--report-json` when machine-parsing.
- Exit codes: `0` (success), `1` (runtime error, or a job that failed or was
  cancelled), and `2` (command-line usage error, the clap convention) are
  stable. Any other exit code is unstable.

### Semver contract

Removing or renaming any *stable* subcommand or flag requires a major
version bump (post-1.0) or a minor bump (pre-1.0) accompanied by an
entry in `CHANGELOG.md`. Adding new subcommands or new optional flags
is always safe.

---

## 2. `Oxymakefile.toml` schema

The Oxymakefile is the file users edit. It is the **most load-bearing
public surface** and the one we are most conservative with.

### Stable today

The following documented fields will not change shape without a minor
bump and a `CHANGELOG.md` entry:

- Top-level: `ox_version`, `format_version`, `include`.
- `[config]` — list, scalar, and `{ source, key, columns }` file-source
  forms documented in `docs/book/src/reference/format.md` (Config Section).
- `[rule.<name>]` — fields documented in `docs/book/src/reference/format.md` (Rule Definitions):
  `input`, `output`, `shell`, `run`, `script`, `call`, `lang`, `tags`,
  `params`, `param_files`, `resources`, `environment`, `when`, `expand`,
  `error_strategy`, `timeout`, `executor`, `priority`, `description`,
  `benchmark`, `retries`, `wildcard_constraints`, `log`,
  `shell_executable`, `reproducibility`.
- `[gate.<name>]` — `after`, `before`, `message`.
- `[profile.<name>]` — flag-overrides documented in the book.
- `[environment]` (global) — `uv`, `conda`, `docker`, `nix`, `apptainer`.
- `[executor.slurm]` — fields documented in `docs/book/src/concepts/slurm-integration.md`.

### Unstable

- `[executor.slurm] omit_flags` — SLURM options never sent, on either
  submission path.
- `[executor.slurm] poll_interval` — seconds between two questions one `ox`
  process asks SLURM, added with #70.
- `constraint`, `account` and `hint` in a rule's `resources` — SLURM-only
  keys, added with #70.
- `exclusive` in a rule's `resources` — `true`, `false`, `"user"`, `"mcs"` or
  `"topo"`: a node of the rule's own on SLURM, added with #89. It is the one
  resource key that takes a boolean. A local run accepts it and does nothing
  with it.
- `resume` (`attempts`, `notice`) in a rule — how many executions a SLURM job
  may use when it reaches its time limit, added with #72. Every other executor
  ignores it.
- Schema-2 `[resource_classes.NAME]` and rule-level `resource_class` — named
  resource bundles resolved across the include graph.
- Root-level `[env]` and rule-level `env` tables — declared job environment
  variables, merged and interpolated before execution.
- `clean_outputs` (`always`, `on-failure`, `never`) — output cleanup policy for
  local execution and Ray shell, script and inline `run` tasks.
- `materialize` (`always`, `auto`, `never`, `final`) on an output descriptor —
  accepted and recorded; every executor writes the declared file whatever the
  value, and a value other than `always` is reported as saving no disk
  write (#105, #106).
- `cache_platform` (`exact`, `any`) — per-rule cross-platform cache reuse policy.
- Any TOML field not in the list above is **experimental** and may be
  removed without a deprecation window.
- The exact set of `error_strategy.backoff` values beyond `constant`,
  `linear`, `exponential` is unstable.
- `reproducibility` class values (`deterministic`, `seed_deterministic`,
  `approximate`, `non_reproducible`) — the names are stable; the
  *semantics* attached to each class are still being calibrated.

### `format_version`

Absent `format_version` selects schema 1; explicit `"1"` and `"2"` are supported.
Every other value is rejected. Schema 1 retains legacy resource identity and
informational `ox_version`, with a warning for every file.

Schema 2 requires `ox_version = ">=MAJOR.MINOR.PATCH"`, a minimum capable binary
checked for every include before external config reads. It is not a range
language or reproducibility guarantee. Structural keys are closed; dynamic
config, tags, params, environment-variable names and custom resource names
remain open. `environment` names the software backend; `env` declares job
environment variables.

`ox migrate --to-format 2 [--write]` is an **unstable** CLI surface. It previews
by default; see the book's migration guide for include-graph and refusal rules.
Migration to schema 2 preserves cache identity. Any future change to execution
semantics will state its own cache consequences in that release's notes.

`Workflow::warnings`, `Workflow::{rule_origins, rule_file,
rule_format_version, guard_defects}`, `ox_format::guards::{check, defects,
Defect, MissingList}` and `ox_format::migrate::{prepare, Migration, SCHEMA_2_MINIMUM}` are
**unstable** Rust surfaces. Parser clients should display legacy diagnostics to
their users (the CLI and MCP lint already do), and call
`ox_format::guards::check` once with the configuration they will resolve the
rules with: a `when` that can never match is refused under schema 2 and warned
about under schema 1 (#107).

Schema 1 keeps accepting the files it accepts, and names what it ignores: one
warning per rule, and one for the root table, listing the keys the reader does
not know, with the closest accepted name when one is close enough (#110).

### Semver contract

Removing a *stable* field or changing its meaning requires a minor
version bump (pre-1.0) plus a `CHANGELOG.md` entry under **Breaking
changes**. Renaming is treated as removal + addition.

---

## 3. `.oxymake/state.db` (SQLite schema)

The state database is an **internal artifact** of the `ox` process. It
holds run history, job status, and cache validation metadata. Users
should not query it directly.

- Schema version: `LATEST_VERSION = 15` (see
  `crates/ox-state/src/migration.rs`).
- Migrations: forward-only, transactional, run on open.
- **Public contract:** *opening a state DB written by an older `ox`
  binary either succeeds with an in-place migration, or fails cleanly
  with a clear error*. We do not promise downgrade.

### Stable today

- The fact that `.oxymake/state.db` exists at that path under the
  workflow root.
- The forward-migration guarantee above.

### Unstable

- Table names, column names, indexes, triggers — all internal. Tools
  that parse `state.db` outside of `ox` will break and we will not
  treat that as a regression.
- The current schema version (`15`) will keep climbing.

---

## 4. `--json` / NDJSON event stream

`ox status --json` success objects and `ox history --json` NDJSON records
carry top-level integer `schema_version = 1`. Each command's schema is
**unstable** and versioned independently of the other and of run events.
Non-additive changes increment the affected version; additive fields do not.
This covers absent/grouped/selected/Ray status and run/job history records.
Historical status units may report `state: "unknown"` and `cache_hit: null`
when legacy history lacks those observations. The unstable Rust
`UnitView::cache_hit: Option<bool>` carries this distinction;
`EffectiveCounts::other` includes unmodelled states in totals.
Empty history remains an empty stream; stderr diagnostics are separate.

`ox run --report-json <path>` and the `JsonReporter` write one JSON
object per line (NDJSON). The schema lives in
`crates/ox-report-json/src/schema.rs`.

### Stable today (event names — the discriminator `"event"` field)

- `run_started`
- `job_planned`
- `job_started`
- `job_completed`
- `job_failed`
- `job_skipped`
- `gate_reached`
- `gate_approved`
- `run_completed`

These nine event names will not be removed or renamed without a minor
bump and a `CHANGELOG.md` entry. A run ends with `run_completed`, also when it
failed. `job_queued`, `run_failed` and `run_summary` were defined and emitted
by no command; they are gone, and `ox subscribe --event-type` refuses them.

### Stable today (required payload fields)

- Every event has an `"event"` field (string), `"schema_version": 1`, and
  a UTC RFC 3339 `"ts"` timestamp.
- `run_started` carries `run_id`, `workflow_path`, and the planned-job count.
  New executing invocations use one opaque 40-character
  `run-<lowercase-hyphenated-UUIDv4>` value everywhere: the `runs.id` key,
  event filename and payload, job/gate/DAG references, run directory, staging,
  and executor metadata. Legacy IDs remain exact valid keys and are never
  rewritten. IDs do not encode chronology; use `started_at` or event `ts`.
  UUIDv4 provides practical collision resistance, not an impossibility claim.
- `job_planned` records each candidate's id, rule, wildcards, declared
  resources, immediate dependency job ids, and `tags` (explicit and
  wildcard-derived alike). Candidates are an upper bound: a terminal run may
  leave one not run when an upstream is byte-identical. `tags` is the only
  place the stream carries them, and what `ox subscribe --where` matches on;
  it is absent from logs written by an earlier release.
- `job_*` events always carry `"job_id"` (string).
- `run_completed` always carries `total`, `succeeded`, `failed`, `skipped`,
  and `duration_ms`. It also carries terminal `status`
  (`success`, `all_cached`, `failed`, or `interrupted`). `all_cached` means
  nothing ran and every skipped job was a cache hit; a run whose other skips
  are jobs excluded by `--until` / `--omit-from` is `success`.

### Unstable

- All other payload fields are unstable in name and shape. New fields
  may be added at any time; consumers must ignore unknown keys.
- The order of events within a run beyond the obvious causal order
  (`run_started` first, `run_completed` last) is unstable.

### Forward compatibility

Consumers should:

1. Match on `"event"` and ignore unknown event names.
2. Ignore unknown fields.
3. Treat the absence of an optional field as "not applicable", not as
   an error.

Default event logs are retained under `.oxymake/events/` until explicitly
removed with `ox clean --events`; they are never rotated automatically. A
hard kill can truncate the final NDJSON line: readers should skip and count
that incomplete line while preserving preceding complete events.

**FAIR forward-compat (audited 2026-06-14).** Emitting W3C PROV / Workflow
RO-Crate in a future release (v1.1) is **additive, non-breaking** against this
frozen surface: the PROV ingredients the stream lacks (absolute wall-clock
`started_at`/`ended_at`, output content hashes, `run_id`) are already persisted
in `state.db.job_history`, and new event fields may be added at any time (no
`deny_unknown_fields`). The "additive = non-breaking" property is now guarded by
`forward_compat_tests` in `ox-report-json` and `ox-lock`. No pre-freeze contract
change was required — see the audit `fair-forward-compat.md`.

The `run_follow_stopped` CLI JSON event is **unstable**. It distinguishes
`interrupted` from `endpoint_unreachable` for remote follow and carries the exit
code, message, executor, and last known succeeded/failed/skipped counts. It does
not assert that unfinished remote jobs have stopped unless its message confirms
successful Ray driver cancellation after an interrupt.

---

## 5. Plugin Rule API (extension traits)

The extension surface lives in `crates/ox-core/src/traits/`. Today it
exposes the following public traits:

- `CacheCheck`, `Storage`, `FormatCodec`, `Reporter`, `Executor`,
  `EnvironmentProvider`, `GateCheck`, `RemoteCache`,
  `BenchmarkSink`, `MaterializationStrategy`, `StateBackend`,
  `OptimizationPass`.

`CacheCheck::recorded_output_hashes` optionally supplies a snapshot before
execution so rebuilds matching hashes recorded under the same cache key can
leave consumers cached. Its default returns no snapshot and preserves
conservative downstream invalidation. `check_with_reason` defaults to the boolean
cache check plus a generic cache-miss reason; `record_with_hashes` defaults to
`record` and lets implementations reuse completed disk hashes.

### Status

**All of these are unstable.** OxyMake does not yet load external
plugins at runtime — extension happens at compile time, by depending
on `ox-core` and providing an implementation. We will revisit SemVer
discipline on these traits once at least one out-of-tree implementation
exists and has been used in anger.

### What we will not do silently

- We will not change a trait's method signature without a
  `CHANGELOG.md` entry.
- We will not remove a documented trait without a deprecation note in
  the previous release.

### What we may do without ceremony

- Add new methods to a trait (with default implementations).
- Add new traits.
- Reorganize the module path of a trait.

`RemoteCache::fetch_entry` and `store_entry` are unstable Rust methods with
miss/no-op defaults for backends without computation entries. Directory cache
entries (`kind = "oxymake.remote-cache-entry"`, `format_version = 1`) are an
unstable, independently versioned format: unknown fields are ignored and
unsupported versions miss with a warning. `CacheEntry::restored` and
`CacheStore::record_restored` and `CacheStore::invalidate_input_hashes` are
unstable Rust APIs; the latter clears cached input hashes after an output
restore that retains its existing row. The local cache adds its
marker through an additive migration, independently of `state.db`.
`CacheStore::open_read_only` is an unstable Rust API for diagnostics over an
existing SQLite cache; it neither creates nor migrates the cache.

The resolver Rust API is also **unstable**. `ox_core::resolver::resolve` permits
existing files as source fallbacks only for a missing input of their own producer;
fixed inputs of wildcard producers and failures deeper in the graph remain errors.
`resolve_with_source_fallback` accepts a provenance predicate;
`resolve_with_source_fallback_at` additionally takes a filesystem base directory.
Explicit `ResolveRequest::existing_files` remain source leaves in these APIs.
`ox_api::resolution::{discover_source_files, resolve, workflow_directory}` is the
shared, unstable workflow-relative discovery and cache-provenance policy used by
CLI, MCP and `SessionBuilder`.

SLURM's Rust API is **unstable**: `SlurmExecutor::observe`, `SubmissionContext`
with its `Interruption`, `Submission`, the `JobRecords` trait with `Recorded`
and `Turn`, `never_ran` and `still_with_slurm`, and the `job_trace` module. So
are `StateDb::record_submission`, `record_submissions`, `settle_submissions`,
`close_finished_submissions`, `reset_rows_for_submission`, `open_submission`,
`end_submission`, `job_holder`, `jobs_with_slurm`, `mark_with_slurm`,
`relocate_log` and `forget_submissions`, which takes the session lease in
seconds, with their types in `ox_state::db`.
The CLI uses them to submit a run, leave it, and record later how its jobs
ended.

The claim of a job is an **unstable** Rust API: `ox_core::traits::claim`, whose
`ClaimOutcome` has a `Cancelled` variant for a job the user cancelled before it
started, `StateJobClaimer::with_slurm_jobs` and `StateDb::cancel_and_hold`.

The public `ox_exec_local::worker_pool` Rust API is **unstable**.
`WorkerPool::dispatch` returns `DispatchUsage` rather than `()`, and
`WorkerError::PythonError` is a struct variant with a named `message` field.
Successful fork dispatches may report child peak RSS and CPU time; the RSS
high-water mark includes the warm template footprint inherited at fork.
Persistent dispatches and missing or malformed protocol fields leave usage
absent.

Ray's `RayConfig::allow_pending`, `RayConfig::python`, driver log API and
`RayError::StagingIo` staging diagnostic, and the state queries
for remote submissions, cancellable jobs and current run membership are
**unstable** Rust APIs.

The `ox_exec_ray::object_store` module is gone (#105): `ObjectStoreStrategy`,
`strategy_for_policy`, `RayObjectRef`, `ObjectManifest`, `MANIFEST_FILENAME`
and `read_manifest` went with it. Nothing ever read an object reference back,
so a `call` rule's wrapper no longer calls `ray.put()` and writes no
`object_manifest.json`; it writes each declared file with its codec instead,
and the driver checks each one.

`Executor::executor_name`, `Executor::uses_resource_budget`,
`Executor::ended_cancelled` — which tells a cancellation from a fault, so the
scheduler does not retry it —
`LocalOverrideExecutor`, `LocalOverrideError`, and
`StateDb::finalize_job_history_with_executors` are **unstable** Rust APIs.
The routing adapter preserves per-job selection through workspace preparation,
execution, finalization, retries, polling and cancellation; it requires the
scheduler and does not submit a mixed graph as a remote DAG.

The resource-normalization Rust API in `ox_core::resource` is likewise
**unstable**. It provides the checked canonical form shared by executor
adapters and local scheduler admission while leaving raw rule and job declarations
unchanged. `ox_core::scheduler::validate_resource_budget` exposes the same
unstable admission validation for callers that may skip cached execution.

---

## 6. Environment variables

OxyMake reads a small, documented set of environment variables. The
canonical list lives in `docs/format/env-vars.md`.

### Stable today

- `OX_CACHE_VALIDATION` — cache validation strategy (values: `mtime`,
  `mtime+hash`, `hash`). Overridden by `--cache-validation`; overrides
  the Oxymakefile `[config]` and `~/.config/oxymake/config.toml`.

### Honoured external conventions (stable)

- `NO_COLOR` — disables ANSI colour output.
- `TERM=dumb` — disables ANSI colour output.
- `CI` — used for colour and verbosity heuristics.

### Honoured by executor backends (subject to backend stability)

- `RAY_AUTH_MODE` — enables Ray dashboard token authentication when set to
  `token` (case-insensitive).
- `RAY_AUTH_TOKEN` — supplies the Ray dashboard bearer token directly.
- `RAY_AUTH_TOKEN_PATH` — selects a file containing the Ray dashboard bearer
  token.
- `SLURM_JWT` — supplies the JWT used by the SLURM REST executor.

### Unstable

- `OX_ATTEMPT` — which execution of the job this is, counting from 1. Set on
  SLURM for a rule that declares `resume`.
- `OX_SESSION_LEASE_SECS` — lease (seconds) of an `ox run` session's job
  claims before a peer may reclaim them (ADR-012); default 90.
- `OX_SHUTDOWN_GRACE_SECS` — seconds a cancelled job may take to exit after
  `SIGTERM` before `ox run` sends `SIGKILL`; default 10.
- `OX_SQLITE_JOURNAL` — forces the SQLite journal of `state.db` and
  `cache.db` (`wal` or `rollback`); unset, the journal follows the
  filesystem (ADR-004).
- Anything else prefixed with `OX_` not in this list. If you read or
  set it, expect it to change.

### Semver contract

Renaming or removing a stable `OX_*` variable requires a minor bump and
a `CHANGELOG.md` entry under **Breaking changes**.

---

## 7. `ox.lock` reproducibility lockfile

`ox lock` writes a `ox.lock` file capturing rule versions, environment
specs, input hashes, and platform. The format is defined in
`crates/ox-lock/src/model.rs`.

### Stable today

- The file is TOML.
- Top-level `schema_version` (currently `1`).
- The fact that `ox lock --verify` succeeds against a lockfile written
  by the same `ox` minor version.

### Unstable

- Field names and the table layout. Treat `ox.lock` as opaque — read
  and write it only via `ox lock`.
- The rollover policy when `schema_version` increments (we will not
  blindly migrate user-checked-in lockfiles; the exact UX is TBD).

### Roadmap

The lockfile rollover policy is the open question that gates `ox.lock`
moving from *unstable* to *stable*. A draft proposal:

1. Bumping `schema_version` requires a minor version bump.
2. The old `ox` binary refuses to read a newer-version lockfile with a
   clear error pointing to upgrade.
3. The new `ox` binary reads old lockfiles for at least one minor
   version after the bump, then drops support.

This is **not** yet enforced. Track this in `CHANGELOG.md`.

---

## Cross-cutting principles

- **Documentation is the spec.** If a field, flag, or event is not
  documented in the book or in the relevant `docs/book/src/reference/`
  page, it is unstable by default — regardless of what `--help`
  prints.
- **`CHANGELOG.md` is the audit trail.** Every change to a *stable*
  surface requires a `CHANGELOG.md` entry under
  `[Unreleased] / Breaking changes` (for removal or shape change) or
  `[Unreleased] / Added` (for new optional surface).
- **Pre-1.0 honesty.** We will not pretend to honour SemVer harder
  than we actually do. If we ship a breaking change to an unstable
  surface, we say so in the changelog; we do not retroactively call
  it stable.
- **Self-applied falsifier.** The project polices its own discipline
  with an *exogenous* referee:
  [`.github/workflows/drift-tripwire.yml`](.github/workflows/drift-tripwire.yml)
  turns the GitHub build **red** if the TLA+/Rust line ratio drops
  below the ADR-015 floor of `0.44 %`. It addresses the *self-refereed
  discipline* hidden assumption named in pre-mortem #3: a promise a
  project polices for itself is waivable in silence. This tripwire is
  deliberately **non-waivable** — there is no skip env var and no
  `continue-on-error`; silencing it requires editing the workflow in a
  visible, attributable commit. It measures **content drift only**
  (spec vs. code, at each push): per the operator decision of
  2026-06-10 (premortem PM#5), no calendar-based check — staleness
  timer or deadline — may redden the badge. Spec liveness is reviewed
  at release checkpoints (`spec/tla/README.md`), not by a clock.

---

## Adding a new public surface

When introducing a new public surface (a new subcommand, a new TOML
field, a new event, a new env var):

1. Pick a tier: **stable** or **unstable**. Default to **unstable**.
2. Document it in the corresponding reference page.
3. Add it to this file under the relevant section.
4. Add an entry to `CHANGELOG.md` under `[Unreleased] / Added`.

See `CONTRIBUTING.md` for the full checklist.

Output staging helpers `ox_core::atomic_output::{temp_path, ATOMIC_TEMP_SUFFIX}`
are an **unstable** Rust surface shared by local and Ray executors. They append
`.oxytmp` to the complete output path. Ray's post-execution cleanup contract is
documented in the [format reference](docs/book/src/reference/format.md#output-cleanup)
and [Ray guide](docs/book/src/concepts/ray-integration.md#output-finalization).

Run-label support adds unstable Rust surfaces
`ox_state::db::{StateDb::begin_run_with_metadata, RunRecord::metadata}` and
`ox_report_json::reporter::JsonReporter::with_metadata`. Existing `begin_run`
callers and legacy database rows default to empty labels.

The `ox_core::environment` module is an **unstable** Rust surface: `wrap`,
`preparation`, `tool_variables`, `Wrap`, `Wrapped`, `Preparation`,
`PrepareStep`, `Refused`, `label`, `conda_env_name`, `conda_target`,
`is_conda_file` and `container_command`. It is the one answer to what command
runs a rule inside the environment it declares, and to what a host must prepare
first; the local and SLURM backends both ask it. It replaces
`ox_exec_slurm::job_script::unapplied_environment`, which is gone (#73).

`ox_core::job_graph::JobGraph::priority_topological_order` is an **unstable**
Rust API for priority-aware, insertion-stable topological ordering. Ray's DAG
driver uses it for submission; existing `topological_order` callers are unchanged.

The output-path policy is unstable: `ox run` validates every resolved file
output against the project root and absolute scalar configuration roots before
cache restoration, dry-run reporting or executor dispatch (ADR-021). The Rust
`ox_core::output_path` module, `spawn_disk_writer_with_roots`, and
`ExecLocalError::OutputPath` are unstable source-level APIs. Library dispatch
callers must invoke the shared graph validator themselves.
