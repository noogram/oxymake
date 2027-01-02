# CLI Commands

OxyMake provides the `ox` command-line tool. Most commands support
`--json` for structured output.

## Core Commands

### `ox init`

Initialize a new OxyMake project.

```bash
ox init                     # Initialize the current directory
ox init analysis            # Initialize ./analysis
ox init --force             # Overwrite an existing Oxymakefile.toml
```

Creates a starter `Oxymakefile.toml` and an empty `.oxymake/` directory in the
given directory, `.` by default. The starter workflow declares three samples
and one `shell` rule, so `ox lint` passes on it immediately.

**Options:**
- `--force` -- Overwrite an existing `Oxymakefile.toml`

Without `--force`, a directory that already holds an `Oxymakefile.toml` is left
untouched: the command prints `Oxymakefile.toml already exists in <dir>. Use
--force to overwrite.` and exits `1`. `--force` rewrites the file; it does not
remove anything else, so an existing `.oxymake/` keeps its state and cache.

### `ox run`

Execute the workflow, ensuring requested outputs exist.

```bash
ox run                          # Build default targets
ox run results/report.html      # Build a specific target
ox run -j 8                     # Parallel execution (8 jobs)
ox run -j 8 --resource-budget cpu=6,mem_gb=32
ox run --rule stats             # Only run jobs from a rule (exact or /regex/)
ox run --json                   # Structured NDJSON output
ox run --note "experiment v2"   # Annotate the run
ox run --metadata external.id=123 --metadata team=research
ox run --no-cache               # Ignore the cache, re-run everything
```

**Options:**
- `-j N`, `--jobs N` -- Maximum concurrent jobs (default: 1)
- `--resource-budget KEY=VALUE` -- Per-run local admission capacity; repeat
  the flag or separate pairs with commas, for example `cpu=6,mem_gb=32`.
  Uses the portable [resource aliases and units](format.md#resources), and is
  available with `--executor local` or for locally routed jobs in mixed SLURM
  runs. Pure remote runs reject it.
- `--rule RULE` -- Only run jobs from this rule (exact name or `/regex/`)
- `-k`, `--keep-going` -- Continue independent jobs after a failure
- `-n`, `--dry-run` -- Show jobs and expanded execution blocks without executing
- `--json` -- Emit NDJSON events on stdout
- `--report-json PATH` -- Write the NDJSON event stream to a file
- `--note TEXT` -- Attach a note to this run
- `--metadata KEY=VALUE` -- Attach a run label; repeat for several labels.
  Keys match `[a-z0-9_.-]{1,64}`; the `oxymake_` prefix is reserved and
  duplicate keys are rejected as usage errors. Values are UTF-8, at most
  1024 bytes; empty values are allowed. Only the first `=` separates key
  and value, so commas and further `=` characters remain literal. No
  environment variables are read. Labels do not enter cache identity.
  Labels appear once in `run_started.metadata` (including cached runs) and
  in run records from `ox history --json`. Ray merges them into the submitted
  DAG driver's metadata, or into a standalone job's metadata when using
  the executor API; internal `oxymake_*` fields always take precedence.
  A DAG driver has no synthetic job/rule identity. SLURM `--comment`
  propagation is not supported; labels still enter the local journal and
  history for SLURM runs.
- `--no-cache` -- Ignore cached outputs and re-execute
- `--cache-remote DIR` -- Share output blobs and computation entries through a
  directory cache (forces `hash` validation; see below)
- `--executor EXEC` -- Choose executor: `local` (default), `slurm`, `ray`.
  With `slurm` and no active local override, the whole DAG is submitted and the
  command returns: see **Detached SLURM runs** below.
  A SLURM graph with an active rule declaring `executor = "local"` uses
  scheduler dispatch and waits for completion, including without `--follow`,
  so such a run cannot be detached. Its SLURM jobs are recorded as they are
  submitted, so the same command takes over what an earlier one left with
  SLURM rather than submitting it twice.
  `--jobs` bounds cluster submissions too (default: 1); `ox` must stay alive
  for the run to go on.
  Ray DAG runs reject active local overrides. Pruned or cached local jobs do
  not change dispatch. See [Executor override](format.md#executor-override).
- `--ray-python PATH` -- Python executable on Ray hosts for the native DAG
  driver and call-mode wrappers (default: `python3`). The executable must have
  Ray installed. Supply one path or executable name, not a command with
  arguments. This host setting is CLI-only; it has no workflow key or
  environment-variable override.
- `--ray-allow-pending` -- Ray only; skip the default live-node feasibility
  check and allow waiting for a future node. Resource values and names are
  still validated. Using this flag with another executor is a usage error. It
  can also be enabled with `ray_allow_pending = true` in a selected profile.
- `--ray-address URL` -- Ray dashboard address for the DAG submission
  (default: `http://127.0.0.1:8265`). Read only with `--executor ray`.
- `--open-dashboard` -- Ray only; open the Ray dashboard in a browser once the
  DAG is submitted.
- `--touch` -- Mark the selected outputs as up to date without running
  anything, like `make --touch`. See below.
- `-f`, `--file PATH` -- Oxymakefile path (default: `Oxymakefile.toml`)
- `--set KEY=VALUE` -- Override a value of `[config]`; see
  [Configuration](configuration.md) and
  [Expression Language](expressions.md#string-interpolation)
- `--profile NAME` -- Apply a `[profile.NAME]` section; see
  [Configuration](configuration.md#named-profiles)
- `--cache-validation STRATEGY` -- `mtime`, `mtime+hash` (default) or `hash`;
  see [Content-Addressable Cache](../concepts/cache.md)
- `--until TARGET` -- Run only up to this target, it and its dependencies
  included
- `--omit-from TARGET` -- Omit this target and everything downstream of it
- `--warm-workers MODE` -- Warm Python workers for call-mode jobs: `fork` or
  `persistent`; see [Executors](../concepts/executors.md)
- `--timings` -- Report per-job timings
- `--follow` -- Wait for a remote run instead of returning once it is
  submitted; see **Detached SLURM runs** below
- `--forcerun RULE` -- Re-execute the jobs of this rule even if they are up to
  date
- `--partition NAME`, `--account NAME`, `--qos NAME` -- SLURM partition,
  account and Quality of Service; only with `--executor slurm`
- `--slurm-api URL` -- Use `slurmrestd` at this URL instead of `sbatch`,
  `sacct` and `squeue`; only with `--executor slurm`. See
  [OxyMake × SLURM](../concepts/slurm-integration.md)
- `-v`, `-vv`, `--verbose` -- Increase verbosity

Unlike `--ray-allow-pending`, `--ray-address` and `--open-dashboard` are not
refused with another executor: `ox run --ray-address …` under the default
local executor is accepted and the address is never read.

#### `--touch`

`ox run --touch` executes no command. For each output of each selected job it
creates the parent directory, updates the file's modification time if the file
is there and **creates it empty** if it is not, then records a cache entry
under the job's current key, with the current inputs as its provenance. It
reports `Touched N job output(s).`

That cache entry is what makes the next `ox plan` report zero jobs, whatever
`--cache-validation` says: the recorded provenance matches the inputs on disk.
`--no-cache` suppresses it, and the files are then touched with no effect on
the next run.

So `--touch` asserts that the outputs on disk are the ones the current inputs
would produce. It does not check that, and on a missing output the assertion is
false: an empty file is recorded as this job's result. Use
[`ox invalidate`](#ox-invalidate) to go the other way.

`-j N` and `--resource-budget` control different limits. `-j N` limits the
number of concurrently running jobs. `--resource-budget` limits the declared
local resources those admitted jobs may hold; it does not change the job count, so a
rule with no resource declaration still uses one `-j` slot but reserves no
resource tokens. `--memory-budget` is separate again: it bounds completed
output data held in memory, never whether a job may start. Only an executor
that produced an output in process can hand its bytes over in memory, and none
of the executors of `ox` does: every declared output is written to disk and
read back from there. So the option caps nothing and a run reports a peak of
zero.

A resource budget belongs to one `ox run` process. Two concurrent runs each
receive their configured capacity; OxyMake makes no host-wide capacity or
cross-process resource-arbitration promise.

#### Dry-run execution blocks

`ox run --dry-run` keeps its summary and job lines unchanged, then adds the
resolved execution block beneath each job. Shell blocks show the exact command
after `{input}`, `{output}`, `{threads}`, `{resources.*}`, `{params.*}`,
`{config.*}`, and wildcard interpolation. Inline `run` blocks show the resolved
source text and language. Script blocks show the interpreter followed by the
resolved script path (using `sh` when no language is declared). Call blocks
show the language followed by the resolved function reference; this is a
description of the invocation, not the generated adapter code.

Human output prefixes every physical line of execution text with `      | `.
This includes blank lines and a final blank line, so indentation and line
breaks remain visible without reformatting the command. With `--json`, each
`dry_run_job` event instead contains an `execution` object using the workflow
mode's fields: `type` plus `command` for `shell`, `code` and `lang` for `run`,
`path` and optional `lang` for `script`, or `function` and `lang` for `call`.
JSON string escaping preserves multi-line text exactly.

Resolved execution text can contain values supplied through configuration or
parameters. Treat dry-run output as potentially sensitive, just like job
environments and logs; OxyMake does not redact those values.

Ray checks each active task's CPU (default 1), GPU, memory and custom request against
one live node's **total** capacity before submitting the DAG. Busy capable
nodes queue normally. The State API inspection has a 10-second end-to-end
deadline; malformed, unknown, partial or truncated snapshots fail closed.
An empty live-node list produces one warning and submits because a cluster may
be scaling from zero; visible nodes that cannot satisfy a request still cause
an error.
The check is a snapshot and does not monitor topology changes. See the
[Ray chapter](../concepts/ray-integration.md#resource-admission).

With `-f ../Oxymakefile.toml`, `run` and `plan` use the Oxymakefile directory
for workflow paths, `.oxymake`, cache checks and execution. Explicit
`--report-json` and `--cache-remote` paths remain relative to the invoking directory.

**Concurrent sessions.** Several `ox run` may share a workspace: each job
is claimed in `.oxymake/state.db` before it is dispatched, so a job is
executed by one session and the others wait for its result (see
[`ox gate`](#ox-gate) for the behaviour and `OX_SESSION_LEASE_SECS` for the
lease after which a dead session's jobs are taken over).

**`--cache-remote <dir>`** stores each recorded unit's output blobs and then
its computation entry in the given directory. A fresh checkout with the same
workflow and raw inputs restores and skips recorded units without copying a
local index, including units recorded before an interruption. Destinations
come from the local job's declared outputs; fetched blobs and restored
outputs are BLAKE3-verified. Validation is always promoted to `hash`.
Writers of the directory are trusted to supply results for computation keys;
restrict write access using filesystem permissions. Invalid or unsupported
entries are misses, with a warning. `--dry-run` reads no entries and fetches
no blobs; its listed jobs may be restored instead of executed during a real
run. Use `ox invalidate --cache-remote DIR` to recall selected remote entries
as well as local rows.
With `--executor ray`, publication happens only under `--follow`, as completed
task records are read, not during `ox status` reconciliation. See
[Ray integration](../concepts/ray-integration.md#per-task-records) and
[Caching](../concepts/cache.md).

**Detached SLURM runs.** Without `--follow`, `ox run --executor slurm` returns
once every job is submitted; nothing has to stay alive on the login node. It
prints `Submitted: N job(s) to slurm (C cached, T total)`, or with `--json` a
`run_submitted` event carrying `submitted_jobs`, `in_flight_jobs` (jobs of an
earlier run that SLURM still has and that this run adopted without resubmitting
them), `cached_jobs` and `total_jobs`. The run stays open in `state.db` until
its jobs end; whichever of `ox status`, `ox cancel` or the next `ox run`
observes the last one closes it with the real counts.

The start of every `ox run --executor slurm` asks SLURM about the jobs
`state.db` still has as submitted. A job SLURM completed is recorded in the
cache and skipped; a job SLURM still has is adopted and never submitted twice.
If SLURM cannot be read while a job of the graph may still be out there, `ox
run` runs nothing and changes nothing in `state.db` — whatever executor it was
asked for, since the jobs out there will write the same outputs. The error
names those jobs and `ox clean --state-only --force`, which forgets them for a
copy of the project that no longer belongs to that cluster. `ox run` with any
other executor also refuses when SLURM *answers* that it still has a job of the
graph, and so does a SLURM run that would submit to another address than the
one the job was given to, or in which the job's rule is `executor = "local"` by
now. A job in flight that
`--forcerun` selects, whose rule changed, whose input changed after it started,
or that depends on a job which has to run again, stops the run before any
submission, naming the job and `ox cancel <job>`.

`ox run --executor slurm` holds an exclusive lock on
`.oxymake/slurm-submit.lock` from that first question until the whole graph is
submitted — before `--follow` begins to poll, and before a run with a local
override hands over to the scheduler. A second submission prints `Waiting for
another 'ox' process to finish submitting to SLURM…`, then adopts what the
first one submitted. A filesystem on which the lock cannot be taken is an error
raised before anything is submitted. See
[OxyMake × SLURM](../concepts/slurm-integration.md#submit-disconnect-resume).

**Local interruption.** The first Ctrl+C (or `SIGTERM`, which is what
[`ox cancel`](#ox-cancel) sends) starts a graceful shutdown: the session is
recorded `interrupted`, every in-flight job is marked `cancelled` in the
ledger, and its process group gets `SIGTERM`. The shutdown is **bounded** —
a job that has not exited after the grace period (default 10 s,
`OX_SHUTDOWN_GRACE_SECS` overrides; `0` escalates immediately) is killed with
`SIGKILL`, so a child that traps or ignores `SIGTERM` cannot hold the run
open. A second signal force-exits with `130`, cancelling this session's
still-running rows on the way out. Either way no row of a job that ran on this
host is left `running`, and rows owned by a *concurrent* session are never
touched (ADR-012).

A job failure without `--keep-going` is not an interruption: the run stops
dispatching new jobs and lets the ones already running finish, then exits
`1`. A Ctrl+C during that wait cancels them with the same bounded shutdown;
the exit code stays `1`, since a job did fail.

A SLURM job this run is waiting for is cancelled with `scancel` on the same
path, and one that was waiting to be submitted is not submitted. The run then
ends when SLURM says that these jobs have, which it asks at its usual pace: up
to two minutes with the default `poll_interval`. When SLURM refuses the
cancellation or does not answer, or when a second signal ends the run before
SLURM has confirmed it, the job stays recorded as running and the run says so:
`N job(s) may still be with SLURM`. `ox status` follows such a job
and `ox cancel` tries again. That is what an interruption is: a choice. A
connection lost, or an `ox` killed outright, is not — its SLURM jobs then stay
with SLURM, recorded, for `ox status`, `ox cancel` and the same `ox run` to
find. A job SLURM reports as cancelled, by `ox cancel` or by anyone else, ends
as cancelled and is **not** tried again whatever the rule's `retries`; the
run's other jobs go on and it exits `1`. A preempted job was cancelled by
nobody: `retries` applies to it.

Ctrl+C while a run hands its whole graph to SLURM stops it between two
submissions and cancels nothing: the jobs SLURM has are recorded, the message
says how many, and the same `ox run` submits the others. The `sbatch` under way
does not receive the Ctrl+C, since it may be the only one to know the number of
a job SLURM has just taken. A second Ctrl+C stops it too; the run then says so,
and `squeue --me` tells whether SLURM has the job.

**Remote follow (`--executor ray|slurm --follow`).** Polling stops with exit
code `1` after **three consecutive rounds containing a poll error**. An entirely
successful round resets the counter, so one or two transient failures do not
abort a long run. A successful poll of one job does not hide another job's
persistent error. Ray waits 3 seconds between rounds and SLURM waits
`[executor.slurm] poll_interval` seconds, 30 by default; request latency is
additional, so this is a retry bound, not a wall-clock deadline.
A SLURM round makes at most one cluster query, covering every unfinished job of
the run at once. That query starts at `poll_interval` and grows by 1.5× up to
four times it while no job changes state, returning to `poll_interval` as soon
as one does or a query fails; rounds in between answer from the last
observation.
The summary names the endpoint and last error and reports last known job counts.

The first Ctrl+C or `SIGTERM` stops following promptly, including during a poll
request, and exits `130`. It reports `Follow interrupted` and last known counts.
For Ray, interruption also stops the driver and records its unfinished jobs as
cancelled after the stop succeeds. The message confirms the driver stopped or
reports the cancellation error without claiming an outcome. SLURM interruption
and endpoint loss do not cancel remote jobs; unfinished work may still be
running. Use `ox status` to inspect it, `ox run --executor slurm` again to
resume where it left off, and `ox cancel` to stop it.
Stopped follows record the session as `interrupted`, preserve requested
`--timings`, and do not print `Completed`. Endpoint loss and failed cancellation
leave unfinished job rows unchanged. With `--json`,
these outcomes emit `run_follow_stopped` with reason `interrupted` or
`endpoint_unreachable`, the exit code, message, and last known counts.

**Exit codes:**
- `0` -- Success (all jobs succeeded or were cached)
- `1` -- Runtime error, or one or more jobs failed or were cancelled
- `2` -- Command-line usage error
- `130` -- Interrupted by Ctrl+C / `SIGTERM`

### `ox plan`

Show the execution plan without running anything.

Planning resolves the complete dependency graph, applies the same cache and
staleness analysis as `ox run`, and displays the jobs that may execute.
Existing generated outputs are not treated as source files, so a missing
intermediate includes its producer and downstream rebuilds; a warm cache
reports zero jobs. Job lines (and the JSON `reason` field) explain selections
such as `output missing` and `upstream rebuilt`.

With the same filesystem and cache settings, **plan reports an upper bound of
what run executes**. Planning cannot know the bytes a rebuilt job will produce,
so it conservatively selects downstream jobs with `upstream rebuilt`. At runtime,
if all rebuilt outputs match content hashes recorded under the same cache key,
consumers receive their normal cache check and may be skipped. A producer whose
cache key changed still forces its consumers, even when its bytes are identical.
Changed outputs still
invalidate consumers transitively. Missing recorded hashes, non-cacheable rules,
`ox run --no-cache`, and `cache_validation = "mtime"` under `[config]` retain conservative rebuilding.

```bash
ox plan                     # Show what would run (optimized)
ox plan --json              # Structured plan output
ox plan --no-optimize       # Every job of the graph, up-to-date ones included ("status": "cached" in JSON)
ox plan --level rules       # Show the RuleGraph instead of the JobGraph
ox plan --set work=scratch  # Show what `ox run --set work=scratch` would run
```

`--set` and `--profile` mean what they mean for `ox run`: give the plan the
options the run will get.

### `ox lint`

Validate the Oxymakefile without executing.

```bash
ox lint                     # Check for errors
ox lint --json              # Structured diagnostics
```

Checks for: syntax errors, missing inputs, cycles, ambiguous rules,
undefined wildcards.

## Inspection Commands

### `ox explain`

Show the full dependency chain for a target.

```bash
ox explain results/report.html     # Why this target exists, and what it needs
ox explain results/report.html --json
ox explain -f ../Oxymakefile.toml results/report.html
```

The chain starts at the target: entry `1`, marked `►`, is the job that produces
it, and the entries after it are its dependencies, upstream. Each names the
job, its rule, its declared inputs and its declared outputs, so a missing or
surprising input is visible without reading the Oxymakefile. `--json` emits one
object with `target` and a `chain` array of `{job_id, rule, inputs, outputs}`,
in the same order.

```text
Dependency chain for: out/final.txt

► 1. [step2] rule=step2
     inputs:  [out/mid.txt]
     outputs: [out/final.txt]
  2. [step1] rule=step1
     inputs:  [src/raw.txt]
     outputs: [out/mid.txt]
```

`ox explain` resolves the argument as a **target**, exactly as `ox run` does:
an output path a rule produces, or an existing source file. A target no rule
produces and that is not on disk fails with `failed to resolve targets: …` and
exit `1`.

`ox explain` reads. It resolves the graph and the cache; it creates no
`.oxymake/`, never executes a job, and reads neither `--set` nor `--profile` (see
[what a condition may name](expressions.md#what-a-condition-may-name)).

### `ox check-consistency`

Check the internal invariants of the graph.

```bash
ox check-consistency                 # Every rule and job of the workflow
ox check-consistency results/A.txt   # Only what this target needs
ox check-consistency --json          # One NDJSON object per invariant
```

Each invariant is reported on its own line as `[  OK]` or, when it does not
hold, with the offending rules or jobs. The checks cover parsing, validation,
building the rule graph, acyclicity, inputs that are also outputs, rules no
target reaches (orphans), outputs two rules both claim (shadows), and the same
for the job graph after wildcard expansion. Two lines carry metrics rather than
a verdict: `dag-metrics` (rules, edges, topological depth) and
`job-graph-metrics` (jobs, edges).

```text
  [  OK] no-shadow-outputs
  [  OK] dag-metrics: 2 rules, 3 edges, topo-depth 2
  [  OK] resolve: 3 jobs, 3 sources
```

A violation replaces `[  OK]` with `[FAIL]` and the reason, and the command
ends with the list of the invariants that failed:

```text
  [FAIL] dag-build: rule `one` and rule `two` both produce `out/a.txt`

Invariant violations: dag-build
error: invariant check failed
```

A check that fails stops the ones that depend on it, so one `[FAIL]` can be
the last line: a file that does not parse reports `parse` and nothing after it.

With `[TARGETS]`, resolution is restricted to what those targets need — the
`resolve` line then counts fewer jobs — while the rule-level invariants stay
whole-workflow. The command exits `0` when every invariant holds and `1`
when one does not, with `--json` as without. It executes nothing and creates no
`.oxymake/`.

This is a stricter reading of the same workflow than [`ox lint`](#ox-lint),
which stops at the rule level.

### `ox dag`

Visualize the dependency graph.

```bash
ox dag                      # Graphviz DOT output (`--format text`, the default, and `dot` are the same)
ox dag --format mermaid     # Mermaid graph syntax
ox dag --json               # Structured JSON
```

### `ox status`

Show current execution status.

```bash
ox status                   # Summary of current state
ox status --json            # Structured status
ox status --json --units    # Add one record per unit of the run
ox status --run run-550e8400-e29b-41d4-a716-446655440000
ox status --ray-address http://127.0.0.1:8265
```

**Options:**
- `--json` -- Structured status
- `--units` -- With `--json`, add one record per unit of the run
- `--run ID` -- A run other than the current one
- `--group-by rule|stage` -- Group the counts
- `--ray-address URL` -- Ray dashboard address to read a remote DAG's status
  from. Supplying it also makes `ox status` treat the run as a Ray run: the
  executor and the address recorded with the run are not consulted.

Every success object from `--json` has top-level integer `"schema_version": 1`,
including absent state, `--run ID`, `--group-by rule|stage`, and separate Ray
objects. Ray status may emit multiple consecutive JSON objects. This status
schema is independent of history and run-event schemas: non-additive changes
increment it; additive fields do not. Readers should ignore unknown fields.

`--run` is an exact, case-sensitive local lookup. Prefixes, implicit `run-`,
case normalization, and remote-only discovery are not supported. A missing ID
exits nonzero before synchronization or remote calls. With `--json`, stdout is
empty and stderr contains exactly
`{"error":{"code":"run_not_found","selector":"<supplied>"}}`. If a known
run's bound remote driver cannot be resolved, the code is
`run_remote_unavailable` and the diagnostic also includes `reason`.

**SLURM.** Whatever `staging_dir` is set to, `ox status` reads the SLURM job IDs
from `.oxymake/state.db` and asks the cluster about every job of any run that
is not yet ended — not only the run `--run` selects. Jobs SLURM still has are
shown as running, or as `queued as SLURM job <id>` under *Pending* with their
`submission_id` in `--json`; those states are displayed only, never written to
`state.db`. Jobs that have ended are recorded there and in job history, with
their exit code, times, node and peak memory, and a run whose jobs have all
ended is closed. `ox status` never writes a cache entry (ADR-022) — the next
`ox run` does that. If SLURM cannot be read, `ox status` prints
`Warning: failed to read SLURM: …` and reports what `state.db` holds; with
`--run <id>` naming a run that has jobs in flight it fails instead, with
`run_remote_unavailable`.

`--units` (with `--json`) adds a `units` array to the run object, one record
per unit: `job_id`, `rule`, `wildcards` (object), `outputs`, `state`
(`pending`, `running`, `orphaned`, `completed`, `failed`, `skipped`,
`cancelled` or `unknown`), `executor`, `endpoint`, `submission_id`, `node`,
`started_at` and `ended_at` (Unix seconds), `exit_code`, `cache_hit`, `attempt` (the
last execution that started, for a rule that resumes after its time limit) and
`slurm_state`. This is how a dashboard that reads OxyMake only through its
commands learns which cluster and node ran each unit of a DAG split across
several `ox run` invocations. `slurm_state` is SLURM's last answer for a job
whose end is not recorded yet, as `squeue` and `sacct` name it: a final one,
such as `COMPLETED`, means that the `ox` waiting for the job has still to
record it.
`endpoint` is the address the DAG was submitted to — the Ray dashboard, or
`slurmrestd` when `--slurm-api` selected REST mode — or, for a local job, the
host name; a SLURM submission through `sbatch` records none, so it is `null`.
`submission_id` is the Ray submission ID (shared by the whole DAG) or the SLURM
job ID (one per job), `null` for local jobs. `node` is the host a Ray task or a
SLURM job ran on, `null` where the executor does not report one. `outputs`
lists the outputs whose hash the run recorded; state keeps no declared output
paths, so it is empty for a unit the cache layer never keyed. Fields that do
not apply are `null`, never absent. To list the runs of a workflow folder,
including runs still in progress, use `ox history --json`.

For a selected older run, terminal job history supplies units whose live rows
have since moved to another run. A live row still naming the selected run takes
precedence, independently for each job. History written before state schema v13
lacks the terminal state and cache observation: exit code zero means `completed`,
nonzero means `failed`, and a missing exit code means `unknown` (it cannot
distinguish skipped from cancelled). Such units have `cache_hit: null` and
`submission_id: null`. Unknown units count toward `jobs.total`, but do not enter
a named status counter. Runs interrupted before history was recorded cannot be
reconstructed this way.

#### Running vs. orphaned

`ox status` does not report `jobs.status` verbatim. A job counts as
**running** only while the session that claimed it is `active` *and* its
heartbeat is younger than the claim lease (90 s by default,
`OX_SESSION_LEASE_SECS` overrides). A row left at `running` by a session
that was interrupted, completed, or stopped heartbeating is reported as
**orphaned**, with its age and the reason:

```text
Sessions: 0 active
Jobs: 14 total (1 completed, 0 running, 1 orphaned, 2 failed, 10 pending, 0 cached, 0 cancelled)
Orphaned: 1 jobs abandoned by a dead session
  substrate_tests                orphaned  12m17s  (owning session was interrupted)
  the next `ox run` re-evaluates them; `ox status` never reclaims
Pending: 10 jobs waiting
  repro_spheres                  waiting for: substrate_tests (orphaned)
```

`ox status` is a **reader**: it never rewrites a row it reports as
orphaned. Reclaiming happens at the start of the next `ox run`. The same
derivation backs `ox top` and the web dashboard — see
[ADR-012](https://github.com/noogram/oxymake/blob/main/docs/adr/012-cooperative-multi-session.md).

`--json` carries the distinction too: `jobs.orphaned` alongside
`jobs.running`, an `orphaned_jobs` array (each entry with `reason`,
`reason_description`, `declared_status`, `session_id`, `elapsed_secs`),
and `waiting_for_orphaned` on each pending job.

### `ox logs`

View job logs.

```bash
ox logs stats-alice         # Logs for a specific job
ox logs -f stats-alice      # Follow it as it is written
ox logs --failed            # Logs for all failed jobs
ox logs --rule stats        # Every job of one rule
ox logs --json stats-alice  # One JSON object per job
```

**Options:**
- `--rule RULE` -- Every job of this rule. The name is matched **exactly**;
  unlike [`ox run --rule`](#ox-run) it accepts no `/regex/` form, so
  `--rule /stats.*/` matches nothing and reports `No matching jobs found.`
- `--failed` -- Only the jobs that failed
- `-f`, `--follow` -- Follow the log of an active job, like `tail -f`. It does
  not end by itself.
- `--json` -- One JSON object per job, with `job_id`, `log_path` and `content`
- `--db PATH` -- Read the job list from another state database
  (default: `.oxymake/state.db`). The log paths it names are still resolved as
  they were recorded.

`ox logs` reads the log path the executor recorded for the job. For a SLURM
job that is `<staging_dir>/<run-id>/<job-id>/slurm-<slurm-job-id>.log`, which
holds standard output and standard error together, so the log of a detached run
is readable while the job runs and after it ends. SLURM creates the file when
the job starts, so `ox logs` on a job still in the queue reports that it has no
log file yet. A job with no recorded path falls back to
`.oxymake/logs/<job-id>.log`.

### `ox history`

List past runs.

Per-job detail includes the executor selected for each executed job, including
local overrides in SLURM runs. The text table has an `EXECUTOR` column; JSON
uses `executor`.

A detached SLURM run stays open until its jobs end: it is closed, with the
counts its jobs actually reached, by whichever command observes the last one —
`ox status`, `ox cancel` or the next `ox run`. Its duration spans from
submission to the last job's end, not to the moment `ox run` returned. Jobs an
interrupted submission never reached keep the run open until a later run takes
them over.

```bash
ox history                     # Recent runs
ox history --json              # Structured history
ox history --run-id run-550e8400-e29b-41d4-a716-446655440000
```

Each NDJSON run record (`--json`) and job record (`--run-id ID --json`) has
top-level integer `"schema_version": 1`. This history schema is independent
of status and run-event schemas: non-additive changes increment it; additive
fields do not. Readers should ignore unknown fields. With no state or no runs,
`--json` emits an empty stream.

`--run-id` uses the same exact, case-sensitive local-key contract as
`ox status --run`. A registered run with no job-history rows succeeds and
emits an empty NDJSON stream under `--json`; an absent exact key fails with
`run_not_found`.

With `--run-id … --json`, each job is emitted as one JSON object per line.
Besides timing and exit code, the object carries the provenance of the
cache decision — `input_hashes`, `output_hashes`, `params_hash`,
`env_hash`, `reproducibility_class` and `artifact_provenance` — so a cache
report can be reconstructed from recorded state instead of being caught
live. A job the cache layer never keyed (`--no-cache`, or
`cache_validation = "mtime"`) reports `null` for these. `peak_mem_mb` is
the executor's per-job peak-memory observation, stored as whole MiB rounded
up (the text column is `MEM MiB`; the JSON key remains `peak_mem_mb`).
`cpu_time_ms` is the job's user + system CPU time, JSON-only and `null` when
unmeasured; `node` is the host a Ray task or a SLURM job ran on, JSON-only and
`null` where the executor reports none. Unlike
history's whole-MiB round-up, benchmark TSV `max_rss` uses two decimal places:
1500 KiB appears as 2 in history and 1.46 in the TSV; a positive sub-MiB value
rounds up to 1 in history.

For a SLURM job, history records the maximum `sacct` MaxRSS across that job's
steps (`.batch`, `.0`, etc.) — not their sum — with the elapsed time and the
node, retaining allocation status. This happens wherever the end is recorded:
under `--follow`, or later from `ox status`, `ox cancel` or the next `ox run`
for a detached run. Zero, missing accounting, and the `squeue` fallback leave
memory `null`, and so does SLURM REST; times then come from the end record the
job wrote in its own directory.

`cpu_hours`, `gpu_hours` and `billing_hours` are what SLURM allocated to the
job times how long the allocation was held (`AllocTRES` × `Elapsed`), in
hours, JSON-only. `ox history --json` reports the same three keys summed over
a run, plus `hours_unknown`, the number of its started jobs whose allocation
was never read; the text output adds one line under a run that has any, such
as `used: 12.4 GPU h, 298 CPU h (site count: 12.4)`. CPU hours follow the unit
the site counts in — threads on a site with simultaneous multithreading, cores
elsewhere — and `billing_hours` is the site's own charging unit; a site's own
accounting remains the reference. A figure the source does not report is
`null`, never zero: that is the case for a job read only from `squeue` or
through `slurmrestd`, which count in `hours_unknown`. The SLURM jobs of a
mixed run are read from accounting like any other, and count there only when
accounting reported nothing. See
[SLURM integration](../concepts/slurm-integration.md#allocated-hours-in-run-history).

Local cold launches on Linux and macOS record the child's `wait4` RSS in
history, rounded up to MiB. This includes already-reaped descendants but
is not a simultaneous process-tree total; background or daemonised work can
escape it. Fork-mode warm workers also record the child each dispatch forks
and reaps, so the same retained template can publish distinct peaks for
successive jobs. Persistent-mode warm workers remain `null`: one process serves
every dispatch, so a per-dispatch RSS peak does not exist. CPU time is measured
for the same cold and warm-fork children and recorded as `cpu_time_ms`.

`ox run --executor ray` measures each task the same way: the task reaps its
command's process with `wait4` and writes a record under
`.oxymake/runs/<run-id>/tasks/` when the command exits. `ox run --follow`
records it as soon as it appears; without `--follow`, `ox status` does, so
history fills in as `ox status` is run. Records written before the driver was
killed are still read.

The figure belongs to the attempt that finished the job; earlier failed
attempts are not accumulated. Failures and cancellations leave memory `null`.
The scheduler's `ErrorStrategy::Ignore` is an exception: it treats a failed
attempt as completed and its `job_completed` event can carry that attempt's
memory. Mock commands verify persistence; a live SLURM cluster has not verified
this path.

## Management Commands

### `ox gate`

Manage gates (human-in-the-loop checkpoints).

A gate is declared in the Oxymakefile and names the rules it guards:

```toml
[gate.qc_check]
after = ["align"]            # informational: the rules whose results you review
before = ["publish"]         # every job of these rules waits for the gate
message = "Check alignment QC before publishing."
```

When `ox run` reaches a job of a rule listed in `before`, it registers the
gate as *pending* in `.oxymake/state.db`, prints the message and waits,
polling the gate until a decision is recorded:

```bash
ox gate list                              # All gates: id, name, status, run
ox gate approve qc_check                  # Approve by name — the run resumes
ox gate approve qc_check --reason "ok" --approver alice
ox gate reject qc_check --reason "bad"    # Reject — the guarded jobs, and what depends on them, are cancelled
ox gate approve 3                         # By id (shown by `ox gate list`)
```

Rules of the gate ledger:

- **One record per gate and run.** A decision belongs to the `ox run` that
  asked for it; the next run that reaches the gate registers a fresh pending
  record and waits again. Runs whose guarded outputs are already up to date
  never reach the gate.
- **Names first, ids as a fallback.** `approve`/`reject` match the gate name
  against pending records; with a single run waiting there is exactly one.
  If two runs wait on the same gate, the name is ambiguous and the command
  lists the ids to use instead.
- **Two approved runs of the same job execute it once.** Before it
  dispatches a job, `ox run` claims it in `state.db` (the cooperative claim
  protocol of ADR-012). Approving both ids therefore makes one session
  execute the job and the other wait: it prints `<job> is being executed
  by <session>; waiting for its result instead of running it here`, then
  takes over the owner's result — a completion counts as done in both
  sessions (both exit 0, exactly one execution happened), a failure or
  cancellation by a live owner is mirrored. Sessions heartbeat every third
  of a lease (default 90 s, `OX_SESSION_LEASE_SECS` overrides); if the
  owner is killed mid-job, the waiting session reclaims the job once the
  lease has expired and executes it itself. A waiting run stops on the
  first Ctrl+C / SIGTERM without touching the peer's job. **Defence in
  depth:** the local executor also takes an exclusive `flock(2)` on each
  output path under `.oxymake/locks/` for the duration of execution and
  commit, and a job whose paths are locked by another live process fails
  closed (`job '<id>' is already being executed by another session (pid
  N): output '<path>' is locked`) — for instance a reclaimed job whose
  killed owner's orphaned shell is still writing. That lock holds on local
  filesystems with a working `flock(2)`; the claim protocol holds wherever
  SQLite does, hosts included.
- **`after` adds no dependency edge.** A gate is evaluated once a guarded
  job's own inputs are ready, so list in `after` rules that are upstream of
  the `before` rules through the DAG.
- **Local executor only.** Gates are enforced by the scheduler; `--executor
  slurm` and `--executor ray` submit the DAG without it, so a gated workflow
  is refused on those executors.
- **The ledger is the enforcement.** If `.oxymake/state.db` cannot be
  opened, a gated run fails instead of running the guarded rules unapproved.
  If a gate record cannot be written (the run reports that the gate "could
  not be registered"), the guarded jobs stay blocked and the registration is
  retried on every poll; an absent record never opens a gate.

### `ox snapshot`

Manage workflow snapshots for comparison.

```bash
ox snapshot create baseline-v1      # Save current state
ox snapshot create baseline-v1 -m "before the resource rework"
ox snapshot diff baseline-v1        # Compare with snapshot
ox snapshot list                    # List snapshots
ox snapshot delete baseline-v1      # Remove one
```

A snapshot records the resolved jobs and a hash of the workflow, not the output
bytes: it is a reference point for `diff`, not a backup.

**`ox snapshot create <NAME>` options:**
- `-m`, `--message TEXT` -- Free-text description. It is shown in the
  `DESCRIPTION` column of `ox snapshot list`; with `--json` the field is named
  `note`.
- `--json` -- Emit the created snapshot as one JSON object (`name`,
  `created_at`, `job_count`, `note`, `workflow_hash`)

```text
NAME                                  CREATED   JOBS  DESCRIPTION
------------------------------------------------------------------------
baseline-v1               2027-01-02 14:45:49      3  before the resource rework
```

`create` captures the jobs the workflow resolves to now; it reads no run. The
`workflow_hash` shown by `list` is the first 16 characters of the hash `--json`
reports in full.

### `ox invalidate`

Invalidate cached outputs to force re-execution.

```bash
ox invalidate --rule stats                       # Invalidate a rule
ox invalidate --output results/alice.txt          # Invalidate a specific output
ox invalidate --rule stats --cascade              # Include downstream rules
ox invalidate --rule stats --cache-remote shared  # Also recall remote entries
ox invalidate --all --cache-remote shared --dry-run --json
```

Select outputs with repeatable `--output PATH`, rules with `--rule NAME`
(or `/regex/`), or all local cache entries with `--all`.
`--cascade` expands a `--rule` selection to downstream rules; it does not
expand an explicit `--output` selection. By default output files are deleted;
`--keep-outputs` preserves them while removing cache metadata.

`--cache-remote DIR` must name an existing directory; an invalid path fails
before any rows or files are changed. It additionally removes `entries/<prefix>/<key>.json` for
all invalidated local keys, including historical keys, and for the selected
jobs' current keys when their inputs are available. It works with fresh local
state. Current keys use the workflow's default configuration: `ox invalidate`
accepts neither `--set` nor `--profile`. Entries from runs using these overrides
are recalled through recorded local rows only. With `-f`, remote recall reads
`.oxymake` and declared paths relative to the workflow directory.
Missing inputs prevent current-key computation; recorded local keys can
still be recalled. `--all` also considers current keys for all workflow jobs,
while local rows and file deletion keep their normal selection. It never clears
the shared remote directory. Blobs are always retained. Symlinked entry-tree
directories and entries that are not regular files are skipped with a warning.
Newer entry versions are removed too, and their version is reported when it
can be read. No additional confirmation is required.

`--dry-run` lists the entries and outputs without removing any rows or files.
`--json` includes `remote_entries` with each entry's key, path,
`format_version` (null when unreadable) and `newer_version`, alongside
`remote_entries_found`, `invalidated_entries`, `output_paths`, `deleted_files`
and `dry_run`. Missing current keys produce warnings; no matching remote
entries are reported explicitly. If joint target resolution fails, targets are
retried individually so one unavailable input does not block other recalls. In a
dry-run, `invalidated_entries` is the number of local rows that would be
removed and `deleted_files` is zero.

### `ox clean`

Remove stale local state and cache entries. Event logs are retained by default.

```bash
ox clean                    # Remove all outputs
ox clean --cache-only       # Remove the cache and nothing else
ox clean --state-only       # Clear the execution state and nothing else
ox clean --all --yes        # Whole cache, state.db and audit trail
ox clean --state            # Delete a corrupt state.db (it is a regenerable cache)
ox clean --events --dry-run # Review retained NDJSON event logs
ox clean --events --yes     # Remove retained NDJSON event logs
```

**Options:**
- `--cache-only` -- Only the cache entries
- `--state-only` -- Only the execution state (the job and session rows), not
  the outputs and not the cache
- `--all` -- Widen both halves: clear the **whole** cache instead of only its
  orphan entries, and delete `state.db` outright, which takes the audit trail —
  the run records and job history that [`ox history`](#ox-history) reads — with
  it. Nothing rebuilds them. `--all` is refused together with `--state` and
  with `--events`; it is accepted, and widens them, with `--cache-only` and
  `--state-only`.
- `--state` -- Delete the `state.db` file without opening it
- `--events` -- The retained NDJSON event logs (see below)
- `--dry-run` -- List the planned actions and change nothing
- `-y`, `--yes` -- Skip the confirmation prompt
- `--force` -- Act despite live sessions or SLURM jobs of this project
- `--json` -- Structured output

`--dry-run` names what each flag would reach, so it is the cheap way to see
what a combination covers:

```text
Planned actions:
  - Remove 3 remaining valid cache entries (--all)
  - Clear execution state (3 jobs, 0 sessions)
  - Remove audit trail (1 runs) (--all)

(dry run — no changes made)
```

`ox clean` refuses to clear the execution state while `state.db` holds jobs
that were submitted to SLURM and have not ended: forgetting their submission
IDs would leave the allocations running with nothing able to find them. The
refusal names the jobs and points to `ox status` and `ox cancel`; no cluster is
queried to decide it. `--force` clears them anyway, which is what a copy of a
project that no longer belongs to that cluster needs. `--state`, the escape
hatch for a corrupt database, deletes the file without opening it and is not
affected.

`--events` is the explicit retention control for `.oxymake/events/*.ndjson`.
It follows the command's normal confirmation, `--dry-run`, and `--json`
behaviour. A live session blocks removal unless `--force` is supplied, using
the same 300-second heartbeat threshold as execution-state cleanup. This guard
applies to all event logs because sessions are not associated with run IDs.
Event-log temporary files older than 300 seconds are also removed and counted
in `removed.event_logs`; `--dry-run` lists their paths without removing them.
Recent temporaries are preserved, including with `--force`. OxyMake never
rotates or removes event logs automatically.

### `ox cancel`

Cancel running jobs.

```bash
ox cancel                   # Cancel every running and pending job
ox cancel stats-alice       # Cancel a specific job
ox cancel --rule stats      # Cancel the jobs of one rule
ox cancel --where stage=align   # Cancel the jobs that carry a tag
```

`--where KEY=VALUE` is repeatable and selects the running and pending jobs
that carry **all** the tags given, on the tags `state.db` recorded for the run
that executes them. It narrows `--rule` and `--session` rather than replacing
them, and is refused with job names and with `--all`, which select jobs of
their own. A filter that is not `KEY=VALUE`, or whose key is empty, stops the
command before any job is touched; a filter that matches nothing cancels
nothing and says so. A job registered by an earlier release has no tags
recorded: `--where` leaves it alone and names it on stderr. One Ray driver
owns its whole DAG, so selecting any of its jobs stops the driver and cancels
that job's active siblings with it, whatever their tags. See [Tags and
Filtering](../concepts/tags.md).

`--where` selects which jobs the command cancels, not how far the signal
reaches: a *running local* job is stopped by signalling the `ox run` that
owns it, and that run stops every job it has in flight, as described below.
A job with SLURM is taken back by its own `scancel`, and one that has not
started is never started, so for those the selection is exact.

`ox cancel` marks the jobs cancelled in `.oxymake/state.db` and sends
`SIGTERM` to the owning `ox run`, which handles it on the same graceful path
as Ctrl+C — including the bounded `SIGTERM` → `SIGKILL` escalation described
under [`ox run`](#ox-run). **A job SLURM holds gets no signal sent on its
behalf**: `scancel` takes that job back by its number, whether or not the `ox`
that submitted it is still running, and a signal would have stopped that whole
run instead of the one job named. The `ox` waiting for it ends as a run with a
cancelled job does — its other jobs go on, and it exits `1`.

**A job that has not started will not start.** The run that would have started
it, on this host or on SLURM, ends it as cancelled when its turn comes, with
the jobs that depend on it; it goes on with the others and exits `1`. The next
`ox run` that wants the job runs it. Started while the first run is still going,
it lifts the cancellation for both: whichever comes to the job first runs it,
once.

`ox cancel` has no run selector: job/output selection and sibling-driver cancellation
retain their existing meanings.

`ox cancel` first asks SLURM which jobs have already ended and records those
ends; when SLURM cannot be read it warns and tries `scancel` anyway. It then
cancels the jobs SLURM may still have with `scancel` **before** it marks any
job cancelled locally, so a refused `scancel` fails the command and leaves
`state.db` naming the jobs: a retry still finds them. A job that has already
ended is not an error; one that SLURM has completed while the `ox` waiting for
it has yet to ask is named and left to that `ox`. Before any of this it takes
the same lock as
`ox run --executor slurm`, waiting for a submission in progress to finish:
a job submitted while `ox cancel` worked would otherwise be left with SLURM
while its row said `cancelled`. The summary line adds
`, N SLURM job(s) cancelled`, and names each job and what was done to it —
`SLURM job 1234 cancelled`, `running process signalled`, or `had not started`.
`--json` adds `slurm_cancelled` beside `cancelled`, `signalled` and `job_ids`,
and a `jobs` array whose entries give `job_id`, `slurm_job_id` and
`signalled`.

Cancelling a job also cancels its downstream dependents, and SLURM itself
cancels the dependents of a job that fails (`--kill-on-invalid-dep=yes`). A
name is read against `state.db` first: a job it holds is that job, whatever
the workflow's default targets select and even if the Oxymakefile no longer
has it. Any other name is an output path, resolved by asking the workflow for
that target. The dependents come from the edges `state.db` recorded when the
graph was submitted, so the cascade follows what is out there rather than what
the workflow would build today.

### `ox subscribe`

Stream the NDJSON events of a run as `ox run` writes them to
`.oxymake/events/<run-id>.ndjson`.

```bash
ox subscribe                          # New events of the most recent run
ox subscribe --replay                 # From the start of the run
ox subscribe --event-type job_failed  # One kind of event (repeatable)
ox subscribe --where stage=align      # The events of the jobs carrying a tag
ox subscribe --session-id run-…       # A run other than the most recent
```

**Options:**
- `--session-id ID` -- A run other than the most recent
- `--event-type TYPE` -- Keep one kind of event; repeatable
- `--where KEY=VALUE` -- Keep the events of the jobs carrying a tag; repeatable
- `--replay` -- Print the events already written before streaming new ones

**Event types.** Thirteen, and `--event-type` accepts no others:
`run_started`, `job_planned`, `job_started`, `job_completed`, `job_failed`,
`job_skipped`, `job_cancelled`, `gate_reached`, `gate_approved`,
`root_cause_detected`, `executor_message`, `job_output`, `run_completed`.
Every event carries `schema_version`, `ts` and `event`. There is **no**
rejection event: a gate that is rejected emits `job_cancelled` with reason
`gate rejected` for the job it held, and one more for each job downstream of
it (`upstream job <id> was cancelled: its gate was rejected`). `dry_run_job`
and `dry_run_summary` are not in the list and cannot be subscribed to:
`ox run --dry-run --json` writes them on stdout, and a dry run writes no
event log.

`--where KEY=VALUE` is repeatable and keeps the events of the jobs that carry
all the tags given. The tags travel in `job_planned`, emitted for every job of
the run before any of them starts; later events are matched through the job
their `job_id` names, and events without one — those of the run or of a gate,
`root_cause_detected`, `executor_message` — are dropped while a filter is
active. The log is read from its start to learn the tags even without
`--replay`, so a job planned before the subscription is still recognised.

The subscription ends with the run's `run_completed`, whatever the filters
keep; on a run that has already ended it returns at once, exits `0` and points
to `--replay` with the path of the log to read:

```text
this run has ended; `ox subscribe --replay` prints its events: .oxymake/events/run-….ndjson
```

A run that was killed never wrote `run_completed`, so nothing ends the
subscription; stop it from the keyboard.

**Exit codes:**
- `0` -- The run completed, or had already ended
- `1` -- Unknown `--event-type`; the message lists the valid ones
- `2` -- A `--where` that is not `KEY=VALUE`

### `ox top`

Live TUI dashboard for monitoring execution.

```bash
ox top                      # Interactive dashboard
ox top --db path/to/state.db
ox run --json | ox top --stdin
```

Shows real-time job status, resource utilization, and DAG progress.

**Options:**
- `--db PATH` -- Read another state database (default: `.oxymake/state.db`)
- `--stdin` -- Read the NDJSON event stream from standard input instead of
  polling the state database, so a run's `--json` output can be piped in
- `--mock` -- Fill the panels with fabricated data, for working on the TUI
  itself. It reads no state and reports nothing real.

`ox top` takes over the terminal and needs one: without a TTY, on a pipe or in
a detached session, it aborts instead of falling back to plain output. It does
not end by itself; quit it from the keyboard.

It uses the same running-vs-orphaned derivation as
[`ox status`](#ox-status): the Running Jobs panel lists only jobs a live
session is executing, and the panel title carries an `N orphaned` count
when rows were abandoned. `ox top` never reclaims them.

## Other Commands

### `ox guide`

Print the operator handbook.

```bash
ox guide                    # Orientation, then where the docs are
```

A page of text on stdout: the core loop (`init`, `lint`, `plan`, `run`,
`status`, `explain`), where the canonical docs live, and what the machine
interfaces are. It reads no workflow and no state, so it answers in any
directory, and it writes nothing. `ox help guide` prints the same text,
followed by the command's usage and options.

### `ox logo`

Print the OxyMake ASCII art logo on stdout. It reads nothing and takes no
option but `--color`.

```bash
ox logo
```

## Global Options

Every command accepts:

| Flag | Description |
|------|-------------|
| `--color <MODE>` | Color output mode (`auto`, `always`, `never`) |
| `-V`, `--version` | Print version |
| `-h`, `--help` | Print help |

Most subcommands additionally accept `--json` (structured output). `ox run`
accepts `-v`/`-vv` (increase verbosity).

Every command that reads a workflow — `run`, `plan`, `lint`, `dag`, `explain`,
`check-consistency`, `status`, `history`, `gate`, `cancel`, `clean`,
`invalidate`, `snapshot create`, `migrate`, `lock generate`, `lock verify`,
`query`, `test`, `export`, `cache-import` — also accepts `-f`,
`--file <FILE>`, the Oxymakefile path
(default: `Oxymakefile.toml`). With `-f ../Oxymakefile.toml`, `run` and `plan`
read that directory's `.oxymake/` and resolve workflow paths against it; see
[`ox run`](#ox-run). `ox top`, `ox dashboard` and `ox logs` read state rather
than a workflow and take `--db <DB>` instead; `ox serve` takes `--workdir`.
`ox init`, `ox subscribe`, `ox translate` and `ox cache-export` take neither.

## Next Steps

- [Oxymakefile Format](./format.md) -- workflow definition reference
- [Configuration](./configuration.md) -- project settings

## ox migrate

Review a schema migration with `ox migrate --to-format 2`; add `--write` to apply
it to the whole include graph. See [the command reference](commands/migrate.md).
