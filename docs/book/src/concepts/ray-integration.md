# OxyMake × Ray Deep Dive

OxyMake and Ray solve different halves of the distributed compute problem.
OxyMake owns the **what**: which jobs to run, in what order, and what can be
skipped. Ray owns the **where**: which machine, which GPU, how many cores.
This page explains how the two systems fit together.

## The Three Graphs Meet Ray

Before any executor sees a job, OxyMake transforms the user's declarations
through three graph representations. Understanding this pipeline is essential
for understanding what Ray actually receives.

### Graph Transformation Pipeline

```mermaid
flowchart TD
    A["Oxymakefile.toml<br/><i>Declarative TOML</i>"] --> B["RuleGraph<br/><i>Abstract: wildcards intact</i>"]
    B -->|"Wildcard resolution<br/>+ guard evaluation"| C["JobGraph<br/><i>Concrete: every job instance</i>"]
    C -->|"Optimization passes"| D["Optimized JobGraph"]
    D -->|"Cache pruning removes<br/>up-to-date jobs"| E["Uncached Subgraph"]
    E -->|"generate_driver()"| F["Python Driver Script<br/><i>@ray.remote tasks +<br/>ObjectRef chaining</i>"]
    F -->|"Ray Jobs API<br/>POST /api/jobs/"| G["Ray Cluster<br/><i>Distributed execution</i>"]

    style A fill:#f9f,stroke:#333
    style F fill:#ff9,stroke:#333
    style G fill:#9ff,stroke:#333
```

### RuleGraph — What You Wrote

The RuleGraph is the abstract view: each rule is a node, wildcards are
unresolved. A single `features` rule represents ALL feature instances.

```
data ──→ features ──→ call ──→ annotate
```

### JobGraph — What Will Execute

After wildcard resolution, each concrete job is a separate node. With 3
cohorts and 4 windows, a single `features` rule becomes 12 concrete
jobs. The JobGraph is **bipartite** — job nodes and output nodes alternate:

```mermaid
graph LR
    subgraph "Bipartite JobGraph"
        J1["job: align-A"] -->|produces| O1["output: results/A.bam"]
        O1 -->|consumed by| J2["job: sort-A"]
        J2 -->|produces| O2["output: results/A.sorted.bam"]

        J3["job: align-B"] -->|produces| O3["output: results/B.bam"]
        O3 -->|consumed by| J4["job: sort-B"]
        J4 -->|produces| O4["output: results/B.sorted.bam"]
    end
```

### Optimization Passes

Before any executor sees the graph, OxyMake runs optimization passes:

| Pass | Effect |
|------|--------|
| **Cache pruning** | Marks up-to-date jobs as "skip" |
| **Critical path analysis** | Annotates the longest chain for priority |

These passes run internally. `ox plan` reports the jobs that remain after
pruning, in the standard plan format -- for a large, mostly-cached pipeline:

```
Plan: 12 rules, 847 jobs, 1203 source files
```

Only the **uncached subgraph** is sent to Ray.


## Driver Python interpreter

If the head node's default `python3` cannot import Ray, select the Python
executable from the environment where Ray is installed:

```bash
ox run results/output.parquet --executor ray --ray-python /opt/ray/bin/python
```

`--ray-python` defaults to `python3`. It selects the native DAG driver
interpreter and the call-mode wrapper interpreter, including wrappers launched
inside the DAG. The path is resolved on the Ray hosts, so call wrappers need it
on every node that runs them. Quote paths containing spaces when invoking `ox`;
OxyMake also quotes the executable and script paths in the submitted command.
This flag accepts one executable, without arguments. It configures the host,
with no workflow-level setting or environment-variable override. Ordinary
shell, script and inline `run` tasks keep their declared interpreters.

## Resource admission

Each shell, script, inline `run`, and `call` task receives its checked CPU,
GPU, memory and custom resource request. For example,
`resources = {cpu = 1, memory = "4GiB", metal = 1}` reserves one logical CPU,
4 GiB of logical memory and one `metal` token. A cluster advertising one
`metal` token serializes tasks requesting that token across concurrent DAG
runs. Ray memory is **logical admission** against the memory declared by its
nodes; it is not an enforced resident-set-size ceiling. The single DAG driver
reserves **zero** logical CPUs, no memory and no task tokens; it only
orchestrates, though it still consumes real CPU and memory.

Before submitting the driver, OxyMake reads `/api/v0/nodes?detail=1` from the
Ray dashboard and checks every active task against each live node's **total**
capacity. One node must satisfy the complete request simultaneously. A task
requiring CPU=2 and metal=1 cannot use nodes `{CPU: 8}` and `{CPU: 1, metal: 1}`
by adding their capacities. Omitted CPU defaults to 1. Capacity already in use
still counts: a busy but capable node queues the task normally.

An impossible request fails before any recipe is submitted, with the rule,
requested resources, observed live node capacities and this escape hatch:

```sh
ox run --executor ray --ray-allow-pending --follow
```

Use `--ray-allow-pending` when a future node will supply the missing resources.
It skips node inspection but preserves resource value and name validation.
Sites that always permit pending Ray work can set
`ray_allow_pending = true` in the selected `[profile.NAME]`; an explicit CLI
flag takes precedence over a profile value.
Without it, inspection has a fixed **10-second deadline**, including the response
body. Connection errors, timeouts and malformed/unknown payloads have distinct
diagnostics. Partial or truncated node lists are rejected. Ray's dashboard
must expose the detailed State API. This is a pre-submission snapshot; OxyMake
does not monitor later topology changes or manage the autoscaler.

An empty live-node list is not evidence that a request is impossible: the
cluster may be scaling from zero or waiting for workers. OxyMake warns once and
submits in that case. When live nodes are visible and no single node provides
the complete request, submission still fails so misspelled or impossible
requests do not remain pending forever.

## Token-authenticated dashboards

Set `RAY_AUTH_MODE=token` when the Ray dashboard requires token
authentication, as every cluster does by default since Ray 2.61. OxyMake then
loads the client token using Ray's precedence:

1. `RAY_AUTH_TOKEN`
2. the file named by `RAY_AUTH_TOKEN_PATH`
3. `~/.ray/auth_token`

Leading and trailing whitespace in environment and file tokens is ignored. If
none of those sources provides a token, OxyMake stops before making a dashboard
request. The bearer token is used for submission, status, logs, cancellation,
and the pre-submission node inspection. It is not written to the generated
driver, run metadata, reports, or logs.

A bearer token sent over plain HTTP is readable on the wire; put any Ray
dashboard reachable beyond loopback behind TLS.

Native DAG submissions pass `RAY_AUTH_MODE=token` to the driver, but never the
token itself. The driver runs on the cluster and must be able to load its own
token using Ray's cluster-local configuration. If a dashboard answers 401,
OxyMake reports the observed mode and the token sources it consulted without
printing any part of the token.

The `token` value is case-insensitive. When `RAY_AUTH_MODE` is unset or has any
other value, OxyMake performs no token lookup and sends no authorization
header.

Custom names with surrounding whitespace are rejected. Names colliding with
Ray built-ins or reserved prefixes are also rejected; see the
[resource reference](../reference/format.md#resources). Neither `time`, which
is a SLURM key, nor `time_min` sets a limit on Ray: use the rule's `timeout`.

For native DAG submission, `mem`, `memory`, `mem_mb` and `mem_gb` are normalized
to whole bytes and passed as Ray task `memory` reservations. The pre-submission
check compares each request independently with one live node's total `memory`;
it does not sum sibling tasks. Ray queues and serializes simultaneously ready
tasks when their combined reservations exceed currently available capacity.
An explicit zero-byte declaration remains present in the generated task
options, while a task with no memory declaration emits no memory option.

This reservation currently applies only to tasks in the generated native DAG.
The older per-job Jobs API path and the array-emulation path do not request Ray
memory. On the per-job path, `OXYMAKE_MEMORY_LIMIT_BYTES` remains a runtime
environment **hint** for the process; it is neither Ray admission nor hard RSS
containment. Array submissions likewise keep their existing behavior. Do not
rely on either path for memory reservation.

A submission acknowledgment means the driver was accepted. `--follow` reports
its terminal failure, `ox status` refreshes failed driver state even without a
results file, and `ox logs JOB` retrieves driver logs. `ox cancel` stops the
shared Ray driver when any of its tasks is selected, cancelling the whole DAG,
including queued tasks. Interrupting `--follow` also stops its driver and exits
with code `130`. The message confirms the driver stopped, or reports a failed
cancellation; use `ox status` to check remote work and `ox cancel` to retry.
Three consecutive poll rounds with errors end follow with
exit code `1`, naming the dashboard and last error. An error-free round resets
the counter. See [remote follow](../reference/commands.md#ox-run) for details.

### Running the live scheduling witnesses

The Rust test suite includes ignored tests that require an isolated real Ray
cluster and a directory mounted at the same absolute path on the driver and
workers. They check single-CPU completion, two drivers sharing one `metal`
token with a no-token negative control, busy-node queueing, and cancellation
before capacity frees. They do not start or reconfigure a cluster.

```sh
export OXYMAKE_RAY_LIVE_ADDRESS=http://127.0.0.1:8265
export OXYMAKE_RAY_LIVE_DIR=/shared/oxymake-tests
# Cluster with exactly one live node and one CPU:
cargo test -p ox-exec-ray --test live_dag_resources single_cpu -- --ignored
# Separate cluster with exactly one live node, two CPUs and metal=1:
cargo test -p ox-exec-ray --test live_dag_resources two_drivers -- --ignored
cargo test -p ox-exec-ray --test live_dag_resources busy_node -- --ignored
# Separate cluster with exactly one live node and at least two CPUs:
cargo test -p ox-exec-ray --test live_dag_resources two_tasks_serialize_when_their_memory_sum_exceeds_one_node -- --ignored
# Against a token-mode head, with a client-side token source configured and a
# cluster-local token available to the submitted driver:
RAY_AUTH_MODE=token cargo test -p ox-exec-ray --test live_dag_resources token_mode_dashboard_and_driver_authenticate -- --ignored
```

Ignored tests are **NOT RUN**, not passing scheduling evidence. HTTP contract
tests exercise submission and cancellation requests but cannot prove Ray's
actual scheduling behavior.

## Ray Job Packaging

### Why One Ray Job, Not N

OxyMake could submit each task as a separate Ray job. Instead, it generates
a **single Python driver script** that encodes the entire uncached DAG as
`@ray.remote` tasks with ObjectRef dependency chaining.

```mermaid
flowchart LR
    subgraph "OxyMake (Rust)"
        A["Optimized JobGraph<br/>847 uncached jobs"] -->|"driver_script.rs<br/>generate_driver()"| B["driver.py<br/>~500 lines"]
    end

    subgraph "Ray Cluster"
        B -->|"Jobs API<br/>1 submission"| C["Ray Driver Process"]
        C --> D["@ray.remote task 1"]
        C --> E["@ray.remote task 2"]
        C --> F["@ray.remote task 3"]
        C --> G["..."]
        C --> H["@ray.remote task N"]
        D -.->|ObjectRef| E
        D -.->|ObjectRef| F
        E -.->|ObjectRef| H
        F -.->|ObjectRef| H
    end

    style B fill:#ff9,stroke:#333
    style C fill:#9ff,stroke:#333
```

**Benefits of single-job packaging:**

| Benefit | Why |
|---------|-----|
| **Fire-and-forget** | Submit once, Ray handles all scheduling |
| **ObjectRef chaining** | Upstream outputs become implicit dependencies |
| **Ray parallelism** | Ray's internal scheduler optimizes task placement |
| **Cascading cancel** | `ray job stop` cascades to all tasks |
| **Dashboard visibility** | One job with N tasks and a colored progress bar |
| **Reduced API load** | One HTTP submission instead of hundreds |

### Generated Driver Structure

The Rust code in `ox-exec-ray/src/driver_script.rs` generates Python that
looks like this:

```python
import ray
import subprocess
import time
import json

ray.init()

@ray.remote
def run_shell(job_id, argv, work_dir, env_vars, outputs, clean_outputs,
              timeout_s, prepare, container, *deps):
    """Run one rule's command. *deps are ObjectRefs — Ray waits for them."""
    # Build the environment first, once per node and under a lock,
    # then run `argv` in its own process group and reap it with os.wait4.
    ...

# --- DAG encoded as ObjectRef chain ---
# Topological order, upstream refs passed as implicit dependencies

ref_0 = run_shell.options(num_cpus=8).remote(
    "align-A", ["/bin/bash", "-c", "bwa mem ..."], "/project", {}, [], "always",
    None, None, None
)
ref_1 = run_shell.options(num_cpus=2).remote(
    "sort-A", ["/bin/bash", "-c", "samtools sort ..."], "/project", {}, [], "always",
    None, None, None,
    ref_0  # ← dependency: Ray won't start until ref_0 completes
)
ref_2 = run_shell.options(num_cpus=4, num_gpus=1, max_retries=2,
                          retry_exceptions=True).remote(
    # A rule in a conda environment: `conda run` enters it, and the YAML file
    # it names is applied on the node before the first task that needs it.
    "train", ["/bin/bash", "-c", "conda run --no-capture-output -n ml ..."],
    "/project", {}, [], "always", 3600.0, ["9f2c…", [["conda", "env", "update", "..."]]], None,
    ref_1  # ← depends on sort-A
)

# --- Collect results ---
results = {}
for ref, job_id in [(ref_0, "align-A"), (ref_1, "sort-A"), ...]:
    try:
        ray.get(ref)
        results[job_id] = {"status": "completed"}
    except Exception as e:
        results[job_id] = {"status": "failed", "error": str(e)}

# Write manifest for ox status
with open("results.json", "w") as f:
    json.dump(results, f)
```

The Ray dashboard shows this as **1 job** with a task-level progress bar:

```
Ray Dashboard → Jobs → raysubmit_abc123
  Tasks: ████████░░░░░░  127/847 (15%)
  Running: 16  |  Pending: 704  |  Completed: 127
```


### Per-task records

The driver's `results.json` is written only once every task has finished and
holds only status and exit code; a killed driver leaves none. Each task
therefore also writes its own record, `.oxymake/runs/<run-id>/tasks/<job>.json`,
as soon as its command exits, successfully or not (a temporary file is written
and then renamed, so a reader never sees a partial record):

```json
{"job_id": "align-A", "status": "completed", "exit_code": 0,
 "started_at": 1792954442.37, "ended_at": 1792954442.53, "wall_time_ms": 150,
 "cpu_time_ms": 129, "peak_rss_bytes": 54951936,
 "node_id": "fcc1d6c6…", "hostname": "worker-3"}
```

The task reaps its command's process with `os.wait4`, so `cpu_time_ms` (user +
system) and `peak_rss_bytes` cover that process and the descendants it waited
for; background or daemonised work escapes them. `RUSAGE_CHILDREN` is not used
because Ray reuses worker processes and that counter accumulates across tasks.

`ox run --follow` reads a job's record on each poll and settles the job when
it appears; without `--follow`, `ox status` reads all records of the run. The
first process to read a record moves the job to its terminal state, keeps the
task's own start and end, writes its history row (`ox history --run-id ID
--json`: `wall_time_ms`, `peak_mem_mb`, `cpu_time_ms`, `node`) and emits one
`job_completed` or `job_failed` event to the run's event log. The event's
`endpoint` and `submission_id` are the dashboard address and the driver's
submission ID recorded when the DAG was submitted. `node` is the
task's host name; the Ray node ID stays in the record. Usage reaches history
for completed jobs only. Events appended by `ox status` list no `outputs`,
because it does not load the workflow. A job without a record (its task never
ran) still takes its state from `results.json` or the driver. The record format
is internal and may change; read usage through `ox history` or the event log.

Under `ox run --follow`, a completed task also enters the cache when its record
is read: its outputs are hashed and recorded under the same computation key a
local run would use, and their blobs and computation entries are stored in
`--cache-remote` when it is set. A resubmission, including one after a killed
driver, then skips the units that completed. This also applies to declared absolute file outputs outside
the project directory; declare their directory as an absolute `[config]`
value, for example:

```toml
[config]
results = "/absolute/results"

[rule.produce]
output = ["{config.results}/result.txt"]
shell = "echo result > {output}"
```

Run it with:

```bash
ox run /absolute/results/result.txt --executor ray --follow \
  --cache-remote /absolute/cache
```

A successful task publishes its computation entry after its output blobs.
Repeating the run with fresh local state, the same workflow and raw inputs
restores and skips the unit from the shared directory, including after a
killed driver. Publication requires `ox run --follow` to read the completed
task's record; later reconciliation by `ox status` does not publish entries.
See [Caching](./cache.md#continuing-a-dag-on-another-machine) for verification
and the trust granted to writers of the directory.

An output written on a worker node may not yet be visible on the host that
runs `ox run --follow`. A Linux NFS client caches the absence of a path: once
a lookup has found nothing, as the cache check at planning does for every
output, later `stat` calls keep failing until the directory's attribute cache
expires, even after the file exists on the server. That timeout grows with
the time since the directory last changed, from `acdirmin` to `acdirmax` (30 s
and 60 s by default). In measurements between two hosts, a new file stayed
invisible to repeated `stat` calls for 26 s, and for more than 45 s in a
directory left unchanged for a minute; reading its parent directory, even a
single entry, before each `stat` made it visible within 0.04 s, and a `stat`
of the parent directory did not help. Without a countermeasure, tasks shorter than that delay were never
cached. OxyMake therefore reads an output's parent directory before reporting
it missing, and waits up to 5 s for an output of a completed task that is
still missing. An output that does not appear in that time is not cached, and
`ox run` prints `warning: not caching job <id>: output not visible after 5s:
<path>`; the unit runs again on the next submission.

`ox status` does not record cache entries: it does not load the
workflow, and recomputing a key from the current Oxymakefile could attach the
outputs to a rule edited since submission. A run submitted without `--follow`
therefore re-executes its completed units on the next `ox run`.

## `call` rules on Ray

For a `call` rule, OxyMake generates a Python wrapper that runs as a subprocess
of the Ray task. The wrapper reads the declared inputs with their codecs, calls
the function, and writes the declared outputs. Like the other modes, `call`
rules exchange files: the project must be on a filesystem every Ray node can
read and write.

```toml
[rule.compute_features]
input = [{ path = "data/{sample}.parquet", format = "parquet" }]
output = [{ path = "features/{sample}.parquet", format = "parquet" }]
call = "pipeline.features:compute_features"
lang = "python"
resources = { cpu = 4, mem_gb = 8 }
```

The wrapper writes each declared output to the shared filesystem with its
codec, whatever the output's `materialize` says, and the driver then checks it.
Nothing else hands a value to the next rule: a value other than `always` saves
no disk write, and each is reported as saving no disk write
([#105](https://github.com/noogram/oxymake/issues/105),
[#106](https://github.com/noogram/oxymake/issues/106)). Up to 0.11.0 such an
output was put in Ray's object store and never written, while no code read the
reference back; the rule that read it failed with `FileNotFoundError`. The
wrapper no longer calls `ray.put()` and writes no `object_manifest.json`.
Passing a value through Ray's object store is not implemented.


## The executor interface (ADR-008)

Ray is driven through the `Executor` trait of `ox-core`, like SLURM.
`submit_dag()` sends the whole uncached graph as one Ray job, the *driver*, which
starts one task per OxyMake job. `ox status` and `--follow` ask Ray for the state
of the driver and read the record each task writes; `ox cancel` stops the driver,
and with it every task of the run.

### Separation of Concerns

| Concern | OxyMake (Scheduler) | Ray (Executor) |
|---------|--------------------|----|
| **DAG construction** | Parses Oxymakefile, resolves wildcards | -- |
| **Cache checking** | Content-addressable (blake3) | -- |
| **Optimization** | Cache pruning, critical path | -- |
| **Submission order** | Topological; highest rule `priority` first among ready jobs, then insertion order | Execution order and placement depend on Ray resources |
| **Task placement** | -- | Which node, which GPU |
| **Resource allocation** | -- | CPU, memory, GPU scheduling |
| **Autoscaling** | -- | Scale workers up/down |
| **Fault tolerance** | Retry strategy (OxyMake-managed) | Worker failure detection |

### Submission order and priority

The native DAG driver submits tasks in topological order. Among jobs whose
upstream tasks have already been submitted, higher rule `priority` values go
first (default `0`). Equal priorities use graph insertion order, so independent
targets keep their command-line order. The ready set is reconsidered after each
submission: a newly available high-priority dependent can precede a lower-priority
independent job.

```toml
[rule.urgent]
output = ["urgent.txt"]
shell = "echo urgent > {output}"
priority = 10
```

For independent targets, `ox run ordinary.txt urgent.txt --executor ray` submits
`urgent.txt` first when its rule has priority `10` and the other rule uses the
default. With equal priorities, `ordinary.txt` is submitted first. Priority
never overrides dependencies. This is submission order, not a guarantee of task
start or completion order: Ray controls execution according to available
resources. Local and SLURM executor ordering is unchanged. Approval gates are
not supported by native Ray DAG submission; the CLI rejects gated workflows
with this backend.

### State Synchronization

1. **Submit**: `submit_dag()` writes the driver script and `meta.json` under
   `.oxymake/runs/{run_id}/`, then submits the driver to the Ray Jobs API.
2. **Observe**: `ox status`, or `ox run --follow`, reads `meta.json`, asks Ray for
   the driver and copies each task's result (exit code, duration, peak memory)
   into the state database.
3. **Come back later**: everything needed is in `meta.json`. No `ox` process has to
   stay alive while the run progresses.

`meta.json` once the driver is submitted:

```json
{
  "executor": "ray",
  "ray_address": "http://127.0.0.1:8265",
  "ray_job_id": "raysubmit_abc123",
  "run_id": "run-550e8400-e29b-41d4-a716-446655440000",
  "total_jobs": 103429,
  "active_jobs": 847,
  "skipped_jobs": 102582
}
```

An explicit status selector resolves this exact local ID and its bound driver;
an address override changes only the endpoint. Failure to resolve that driver
does not fall back to enumerating unrelated Ray jobs.

### Resource Mapping

OxyMake resources map to Ray resources via `map_resources()`:

| OxyMake | Ray | Notes |
|---------|-----|-------|
| `cpu` / `cpus` | `num_cpus` | Exact to `0.0001` before Ray conversion |
| `mem` / `memory` | task `memory` (native DAG) | Whole bytes after parsing a byte count or binary-unit string |
| `mem_mb` / `mem_gb` | task `memory` (native DAG) | MiB / GiB converted to whole bytes |
| `gpu` / `gpus` | `num_gpus` | Fractional GPUs up to one (`gpu = 0.5`), or whole multi-GPU counts |
| any custom key / `custom:tpu` | Custom resource | Arbitrary case-sensitive Ray custom resources |

Ray's advantage: fractional GPUs (`num_gpus=0.5`) enable model serving
workloads where multiple inference tasks share a single GPU.

This table describes the checked mapper output and native DAG task options.
The per-job Jobs API and array-emulation limitations are described in
[Resource admission](#resource-admission).


## Philosophy: Complementary, Not Overlapping

OxyMake and Ray solve orthogonal problems:

| Dimension | OxyMake | Ray |
|-----------|---------|-----|
| **Core question** | What to run? | Where to run it? |
| **Configuration** | Declarative TOML | Python API / YAML |
| **DAG model** | Three-level (Rule → Job → Exec) | Flat task graph |
| **Cache** | blake3 content hashing | None (execution-only) |
| **Scheduling** | Topological submission + priorities; gates require the local scheduler | Resource-based bin packing |
| **State** | Persistent (state.db, cache) | Ephemeral (cluster lifetime) |

### Why Not Snakemake + Ray or Airflow + Ray?

**Snakemake + Ray:** Snakemake's file-based cache uses timestamps, not content
hashes, it has no call mode, and its Python DSL prevents static analysis.

**Airflow + Ray:** Airflow is an orchestrator that owns the DAG schedule.
Adding Ray as an executor gives you distributed compute, but Airflow's DAG
model is runtime-defined Python, not declarative TOML. You cannot inspect or
optimize an Airflow DAG before execution.

**OxyMake + Ray:** OxyMake's declarative format enables static analysis and
cache pruning *before* execution. Ray provides elastic compute *during*
execution.

```mermaid
flowchart LR
    subgraph "OxyMake Responsibilities"
        direction TB
        A1["Parse Oxymakefile.toml"]
        A2["Resolve wildcards"]
        A3["Check content-addressable cache"]
        A4["Prune what is cached"]
        A5["Generate driver script"]
        A1 --> A2 --> A3 --> A4 --> A5
    end

    subgraph "Ray Responsibilities"
        direction TB
        B1["Receive driver script"]
        B2["Schedule tasks on workers"]
        B3["Autoscale cluster"]
        B4["Report task status"]
        B1 --> B2 --> B3 --> B4
    end

    A5 -->|"Ray Jobs API"| B1
    B4 -->|"status of the driver"| A5

    style A5 fill:#ff9,stroke:#333
    style B1 fill:#9ff,stroke:#333
```


## Quick Start

### 1. Start a Ray cluster

```bash
ray start --head
# Dashboard: http://127.0.0.1:8265
```

### 2. Run your workflow on Ray

```bash
ox run --executor ray

# With a dashboard at another address
ox run --executor ray --ray-address http://ray-head:8265
```

OxyMake handles caching, DAG optimization, and driver generation. Ray
handles task placement, GPU scheduling, and data passing. Your workflow
file does not change.

### Shared filesystem requirement

The native Ray DAG driver is generated under the Oxymakefile's
`.oxymake/runs/` directory and submitted to Ray by its shell-quoted absolute
path, with symlinks resolved. For example, `-f <symlink>/Oxymakefile.toml`
submits the path under the real project directory. OxyMake needs write access
to the staging directory; staging failures report the affected path and the
underlying IO error. The Ray head and workers that execute the driver must
be able to see that OxyMake working directory through a shared filesystem. OxyMake does not upload the
driver with `runtime_env.working_dir`, because changing Ray's job working
directory would change how workflow rules resolve their relative inputs and
outputs. A remote head without that shared mount is not supported by this
executor.

### What a worker must have, and what each key does

A Ray task runs the command the local executor would run, inside the
environment the rule declares (#86). The wrapper is the one every backend
shares, so the tool itself must be on the worker's `PATH`:

| Key | On Ray |
|-----|--------|
| `environment` | Entered on the worker, by `uv run`, `conda run`, `docker run`, `nix develop -c` or `apptainer exec`. The tool must be installed there; the driver picks `apptainer` or `singularity` by what the worker has. An environment that must be *built* — the one a conda YAML file describes, the virtual environment of a uv project — is built on the node before the first task that needs it, once per run, per node and per content, under a lock: several tasks building one environment at the same time destroy it. Per run, because a local run also prepares once per run: an environment somebody changed by hand between two runs is built again, rather than leaving every task of the next run to fail. A failed step fails the task with the tool's own message. |
| `shell` / `shell_executable` | The rule's shell runs the command. Before #86 every command went to `/bin/sh`. |
| `script`, `run`, `call` | The same interpreter as locally: **`lang` is the program that is run**. Until #86 the driver mapped it — `python` ran as `python3`, `r` as `Rscript`, `jl` as `julia`, anything else as the shell — so a worker whose `PATH` has `python3` but no `python` now fails for `lang = "python"`. A `script` without a `lang` goes to `sh`, and a `run` block's code to `lang -c` with the Snakemake preamble. |
| `timeout` | SIGTERM to the command's process group, then SIGKILL after the grace period `OX_SHUTDOWN_GRACE_SECS` names on the worker (10 s by default). The task fails naming the limit, and its record says so. |
| `retries = N` | Ray's own `max_retries = N` with `retry_exceptions=True`: N executions after the first, the same number the local scheduler gives. A rule without `retries` keeps Ray's default. Ray starts the next attempt at once, where the local scheduler waits the rule's `backoff` (exponential by default): the executions are as many, the delay between them is not. |
| `error_strategy = "ignore"` / `"finish"` | Not applied: a failed task fails the tasks that depend on it, the independent rest of the graph still runs, and the driver ends non-zero. Named on stderr before the submission. |
| `benchmark` | Not written. Named on stderr before the submission. |
| `resources` | Mapped to `num_cpus`, `num_gpus`, `memory` and custom resources (see Resource Mapping). |
| `env` | Passed to the command, and to a container with `--env NAME`. |

A `call` rule's wrapper reads its inputs and writes its outputs with their
codecs, and imports `ray` only for an object-store input, which no workflow
file produces. Outside a declared environment it runs under the interpreter
`--ray-python` names; *inside* one it runs under that environment's `python3`,
which therefore needs the codec's packages, but not `ray`. It does not connect
to Ray either: a function that uses Ray itself calls `ray.init()` first. Up to
0.11.0 the wrapper had called it before importing the function's module.

The wrapper is written beside the driver, under `.oxymake/runs/<run>/`, and
Python puts a script's own directory on `sys.path`, not the working directory.
The wrapper therefore puts its working directory — the project — first on
`sys.path` before any import it makes, which is the precedence a local run
has, where the wrapper lives in the project itself. A module beside the
Oxymakefile is importable with no `PYTHONPATH`; `PYTHONPATH` keeps its place
behind the project, so a rule that sets `PYTHONPATH = "."` keeps working and a
module of the same name it names does not win over the project's. Up to 0.11.0
the project was not on the path at all and such a rule failed with
`ModuleNotFoundError`
([#119](https://github.com/noogram/oxymake/issues/119)).

A Docker rule's container carries a name of its own, and the driver removes a
container a previous attempt left behind before it starts the next one. It
asks the worker's Docker whether it is rootless and names the user
accordingly, so the outputs belong to the worker's user rather than to root.
`HOME` is `/tmp` inside the container unless the rule declares its own: under
a user the image does not know it would be `/`, which nothing can write to.

### Output finalization

Shell, script and inline `run` tasks write directly to their declared final
paths. Before execution, the driver creates the parent directory of every
declared output on the worker, as the local executor does in
`prepare_workspace`, and on each attempt. A directory it cannot create fails the task with
`OutputDirectoryFailed: <directory>`, recorded like any other failure; up to
0.11.0 nothing created it and the command itself failed
([#118](https://github.com/noogram/oxymake/issues/118)). The SLURM executor
creates them in its job script. Ray then clears `.oxytmp` staging files for
every cleanup
policy and removes existing declared outputs when `clean_outputs = "always"`
(the default), matching local execution. With `on-failure` or `never`, existing
outputs remain available to the command. After a zero exit, Ray verifies every
declared file exists, stages all files to sibling `.oxytmp` paths, then renames
them back, as the local executor does. Each rename is atomic; the set of outputs
is not a filesystem transaction.
A missing output fails the task with `OutputMissing`. Just after pre-cleanup,
Ray records each present output's device, inode, size and nanosecond mtime.
A nonzero exit or missing output removes only declared files that were absent
before the attempt or whose identity changed, and clears engine scratch.
Unchanged preexisting outputs are kept and named in the failure diagnostic
(`kept, unchanged by this attempt: …`). This metadata comparison cannot detect
a content rewrite that restores every identity field. `clean_outputs =
"never"` preserves all final files. With `never`, successful files are verified
and left in place without staging. Per-task records report finalization errors
as failures even when the command exited zero. A `call` rule's declared files
participate like any other, for each of the four `materialize` values: the
wrapper writes each one, and a job whose declared output is missing at the end
fails with `OutputMissing`
([#105](https://github.com/noogram/oxymake/issues/105)).

This is post-execution finalization: a hard kill, preempted worker node or
stopped head during writing cannot run cleanup and can leave a partial final
file, as with local execution. Neither executor substitutes temporary paths
before running the command. File presence alone is not a successful cache entry:
cache identity uses the computation key, and a failed task must not be recorded
as a successful cached computation. Failed tasks remain eligible to run again.

### 3. Monitor execution

```bash
ox status                 # OxyMake's view (aggregated)
# or visit Ray Dashboard for task-level detail
```


## Further Reading

- [Executors](./executors.md) -- all available executors and configuration
- [Execution Modes](./execution-modes.md) -- shell, run, script, call
- [The Three Graphs](./three-graphs.md) -- RuleGraph, JobGraph, ExecGraph
- [Materialization Policy](./materialization.md) -- the `materialize` value and its reach
- [Content-Addressable Cache](./cache.md) -- how cache keys work

## Run labels

Attach external identifiers with `ox run --executor ray --metadata external.id=123`.
Repeat `--metadata KEY=VALUE` for more labels. Labels are merged into the
submitted driver's metadata alongside `oxymake_run_id`, `oxymake_dag_driver`
and `oxymake_dag_total_jobs`. A multi-rule driver does not receive a fabricated
`oxymake_job_id` or `oxymake_rule`; standalone executor submissions retain
those internal fields. Internal fields always win during merging.

Labels also appear once in `run_started.metadata` and in `ox history --json`
run records, including fully cached runs that submit nothing to Ray. They do
not change computation cache keys. See the [flag reference](../reference/commands.md#ox-run)
for key/value limits and the reserved prefix.
