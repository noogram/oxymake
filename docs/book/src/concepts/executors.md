# Executors

OxyMake separates **what** to run (rules, DAG) from **where** to run it
(executors). The same workflow runs on a laptop or a thousand-node cluster
with zero changes -- just switch the `--executor` flag.

## Available Executors

| Executor | Flag | Backend | GPU |
|----------|------|---------|-----|
| Local | `--executor local` (default) | Subprocesses of `ox` | OS-level |
| SLURM | `--executor slurm` | `sbatch` / `sacct` | `--gpus`, `--gres` |
| Ray | `--executor ray` | Ray Jobs API | `num_gpus`, fractions included |

Jobs exchange data through files, on a filesystem every node can read for SLURM
and Ray. A Kubernetes executor is designed but does not exist yet.

## Local Executor

The default. Runs jobs as subprocesses on the local machine.

```bash
ox run                # single job at a time
ox run -j 8           # 8 parallel jobs
```

Best for development, small pipelines, and single-node execution.

Opt into resource admission with `--resource-budget`, for example
`ox run -j 3 --resource-budget cpu=6,gpu=1`. Two jobs each requesting four
CPUs then run sequentially even with `-j 3`; two half-GPU jobs may run
together. An empty budget leaves dispatch bounded by `-j` alone.

`-j` caps concurrent jobs and `--resource-budget` caps declared resources held
by those jobs. `--memory-budget` counts outputs an executor hands over in
memory, and no executor of `ox` does that, so it caps nothing here. A budget
is per `ox run`; concurrent processes each get their own capacity, with no
host-wide coordination or capacity promise.

Admission validates the selected graph before cache checks, claims, output
cleanup or recipes, including fully cached runs. It reserves only resources
named in the budget, using the
[resource alias and value contract](../reference/format.md#resources).
Reservations cover preparation, execution, finalization and output hashing.
Cancellation keeps a running attempt's reservation until its task exits;
retries release reservations before backoff and acquire them again for the
next attempt. Retry backoff remains responsive to shutdown with or without
a budget.

Each scheduler run owns its budget. Concurrent runs each receive their own
capacity; claims and output locks do not coordinate resource budgets. These
reservations do not constrain actual CPU use or RSS, and `--memory-budget`
bounds something else again: output bytes held in memory, of which an `ox` run
has none. No fairness or preemption policy is promised.

Fatal executor errors and task panics retain the existing cancel/abort path:
the scheduler requests executor cancellation and aborts its remaining Tokio
tasks. Guards release when those tasks are dropped, including on unwind;
this path does not wait for external child processes to exit. A process abort
cannot run Rust destructors, and its per-run budget disappears with it.

## SLURM Executor

Submits jobs to an HPC cluster via `sbatch` and polls status with `sacct`.

```bash
ox run --executor slurm
```

Features:
- The whole DAG submitted up front, a sweep of one rule as one job array, and
  chained with `--dependency`; the run can be left and picked up later
- Work longer than one allocation: with `resume`, a rule says how many
  executions its job may use
- Environments prepared before the first submission, for nodes with no network
- Resource mapping: `cpu`, `mem`, `gpu` and `gres` map to SLURM
  `--cpus-per-task`, `--mem`, `--gpus` and `--gres`

[OxyMake × SLURM](slurm-integration.md) describes all of it.

## Ray Executor

Submits jobs to a Ray cluster via the Ray Jobs API. Ray provides elastic
distributed execution.

### Setup

Start a Ray head node (or connect to an existing cluster):

```bash
ray start --head
# Dashboard: http://127.0.0.1:8265
```

Run the workflow:

```bash
ox run --executor ray
```

### Configuration

Options of `ox run` configure the Ray executor. There is no `[executor.ray]`
table: format 1 ignores one without a word, and format 2 refuses it.

| Option | Default | Effect |
|--------|---------|--------|
| `--ray-address` | `http://127.0.0.1:8265` | Address of the Ray dashboard |
| `--ray-python` | `python3` | [Python that runs the DAG driver](ray-integration.md#driver-python-interpreter), on the Ray hosts |
| `--ray-allow-pending` | off | Submit even if no live node can hold a task; `ray_allow_pending` in a profile does the same |

The driver and the record of each task are written under `.oxymake/runs`,
beside the Oxymakefile, which the Ray hosts must see.

### Resource Mapping

| OxyMake | Ray | Notes |
|---------|-----|-------|
| `cpu` / `cpus` | `num_cpus` | Exact to `0.0001` before Ray conversion |
| `mem` / `memory` | `memory` | Bytes or a binary-unit string |
| `mem_mb` / `mem_gb` | `memory` | MiB / GiB converted to bytes |
| `gpu` / `gpus` | `num_gpus` | Fractional GPUs up to one, or whole multi-GPU counts |
| any custom key / `custom:*` | Custom resources | Case-sensitive custom resources |

The native Ray DAG driver reserves CPU, GPU, memory and custom resources.
Memory is normalized to whole bytes and included in the live-node feasibility
check. It is logical scheduling admission, not a hard RSS limit; the per-job
Jobs API and array paths do not reserve memory.

### Data between rules

Rules exchange files on the shared filesystem: a declared output is written
there and checked, whatever its `materialize` says. Nothing else carries a
value from one rule to the next, so a value other than `always` saves no disk
write and is reported as saving no disk write
([#105](https://github.com/noogram/oxymake/issues/105),
[#106](https://github.com/noogram/oxymake/issues/106)).

### Execution Modes

The Ray executor supports all four execution modes:

- **shell** -- commands run as Ray job entrypoints
- **run** -- inline scripts submitted as Ray jobs
- **script** -- external scripts submitted as Ray jobs
- **call** -- Python functions, called by a generated wrapper

## Choosing an Executor

| Use Case | Recommended Executor |
|----------|---------------------|
| Development / CI | Local |
| HPC cluster (static allocation) | SLURM |
| Cloud / elastic GPU clusters | Ray |

## Mixed-Executor DAGs

OxyMake owns the DAG; executors are job-dispatch backends. In a SLURM run, a
rule that declares `executor = "local"` runs on the host running `ox`, which
must then stay alive until the run ends: see [Running a rule on the submitting
host](slurm-integration.md#running-a-rule-on-the-submitting-host). A Ray run
refuses such a rule, and one run cannot use two remote backends.

## Next Steps

- [Execution Modes](./execution-modes.md) -- the four ways rules execute
- [Materialization Policy](./materialization.md) -- the `materialize` value and its reach
- [Configuration](../reference/configuration.md) -- project settings
