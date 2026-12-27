# OxyMake × SLURM Deep Dive

OxyMake and SLURM solve different halves of the HPC workflow problem.
OxyMake owns the **what**: which jobs to run, in what order, and what can be
skipped. SLURM owns the **where**: which node, how many cores, how much
memory. This page explains how the two systems fit together — from job
packaging through monitoring to real-cluster deployment.


## Submit, disconnect, resume

`ox run --executor slurm` submits the whole graph and returns. No `ox` process
stays alive while the jobs wait in the queue or run, so you can close the
session. Every later command — `ox status`, `ox cancel`, the next `ox run` —
asks SLURM what became of the jobs it finds in `.oxymake/state.db`, records
their ends, and takes it from there.

Coming back on a different login node needs that node to see the same project
directory, because everything a command reads is in `state.db` and in the job
directories. **Several login nodes sharing one project on a shared filesystem
are supported, as far as that filesystem's file locks reach**
([#71](https://github.com/noogram/oxymake/issues/71)). `ox` reads the kind of
filesystem `.oxymake` is on and opens `state.db` and `cache.db` with a
rollback journal there instead of SQLite's write-ahead log, which needs memory
shared between the processes that open the database and therefore does not
work between hosts; `ox run` says so in one line. A database left in WAL mode
by an earlier release is converted the first time an `ox` command opens it
alone. Measured on a Lustre filesystem mounted with `flock`, between two login
nodes of one site: four processes writing the same database recorded every
transaction, with no stale read and no error, and the submission lock held two
`ox run` started in the same second apart (2026-12-24). Nothing was measured on
NFS or GPFS.

### The commands, in order

```bash
ox run --executor slurm        # submit, then return
# log out
ox status                      # what SLURM says now
ox logs <job>                  # that job's output, as it is being written
ox run --executor slurm        # cache what finished, submit what is left
ox cancel <job>                # scancel that job and its dependents
```

**`ox run --executor slurm`** writes one script per job, submits in topological
order — a sweep as one [job array](#job-arrays) — with a dependency on the
upstream jobs, and records each SLURM job ID in `state.db` as soon as `sbatch`
returns. It prints the
counts and `Use 'ox status' to check progress.`, then exits. With `--follow` it
stays and reports each job as it ends.

**`ox status`** reads the SLURM job IDs from `state.db`, asks `sacct` for all of
them in one call and `squeue` for those accounting does not list. Jobs SLURM
still has are shown as running, or as `queued as SLURM job <id>`; those states
are displayed, never written to `state.db`. Jobs that have ended are recorded:
state, exit code, start and end, node and peak memory go to `state.db` and to
job history, and the run is closed once none of its jobs is pending or running.
`ox status` never writes a cache entry (ADR-022).

**`ox logs <job>`** prints the job's SLURM output. Standard output and standard
error go to one file, `slurm-<slurm-job-id>.log`, in the job's directory; `ox
logs` reads the path recorded at submission, so it works while the job runs and
after it ends. SLURM creates the file when the job starts: on a job still in the
queue, `ox logs` says it has no log file yet, and prints its status.
`ox logs --follow <job>` tails it.

**The next `ox run --executor slurm`** starts with the same reconciliation. Then:

- a job SLURM completed, whose definition is still the one submitted and whose
  tracked files have not changed, is recorded in the cache and skipped;
- a job SLURM still has is adopted by the new run, never submitted a second
  time, and the new jobs that need it get `--dependency=afterok:<its id>`;
- everything else is submitted.

**`ox cancel <job>`** calls `scancel` on that job and its dependents before it
touches `state.db`. If `scancel` fails, the command fails and the rows are left
as they were, so a retry still finds the jobs. `ox cancel --all` takes every
running and pending job. It prints how many SLURM jobs it cancelled.

### Cases worth knowing

**A second `ox run` while jobs are running.** Nothing already with SLURM is
submitted again. A job of the graph that you now ask to run anyway is refused
rather than started twice:

```
job 'train-s01' is still with SLURM (job 12345), but its rule has changed since
it was submitted; cancel it with 'ox cancel train-s01' or wait for its end, then
run again
```

The same refusal names `--forcerun`, an input that changed after the job
started, or an upstream job that has to run again. Two writers on one set of
outputs is the failure this prevents; cancel the job or wait for it. For the
same reason a job SLURM still has does not run on the submitting host when its
rule has become `executor = "local"` in the meantime.

**A second `ox run` that submits another way.** The number of a job means
something only to the SLURM that gave it. When jobs of the graph are still in
flight and the new run would use another `slurmrestd` address, or `sbatch`
instead of `slurmrestd`, it submits nothing and names both. Submit the same way
as before, wait for the jobs, or cancel them.

**A failed job and its dependents.** Dependents are submitted with
`--kill-on-invalid-dep=yes`, so SLURM cancels them as soon as the dependency
fails instead of leaving them queued for ever with
`DependencyNeverSatisfied`. The next `ox status` records the failure and the
cancellations. The next `ox run` submits the failed job and its dependents
again, and skips the jobs that succeeded.

**An input changed while a job is in flight.** Same refusal, naming the file:

```
job 'train-s01' is still with SLURM (job 12345), but data/s01.csv changed after
the job started; cancel it with 'ox cancel train-s01' or wait for its end, then
run again
```

The way out is one of the two the message gives. Cancel it and run again, and
the job is submitted with the new input. Or wait for it to end: it finishes with
the input it read, and because that file no longer matches what it recorded, its
outputs are **not** taken into the cache — the next run submits it again with
the new input. Either way nothing is cached under the wrong inputs, and no two
jobs write the same outputs at once. Note *after the job started*: a job that is
still queued has
recorded nothing yet, and will read the input as it stands when it starts — so
a change made while the job waits raises no error and is simply the input the
job uses.

**SLURM unreachable.** When neither `sacct` nor `squeue` answers and a job of
the graph may still be out there, `ox run` runs nothing and changes nothing in
`state.db` — whatever executor it was asked for:

```
nothing was run: SLURM did not say whether it still has 3 job(s) submitted
earlier (merge, train-s01, train-s02). Run the same command again once SLURM
answers; if this project no longer belongs to that cluster, forget those jobs
with 'ox clean --state-only --force'
```

The jobs are still out there and will still write their outputs, so no run of
any executor may write them too, and the record that reaches them must survive.
Once SLURM answers again, `ox status`, `ox cancel` and `ox run --executor
slurm` each find the jobs where they were left. The way out named in the
message is for the other case: a copy of the project that no longer belongs to
that cluster, where no answer is ever coming.

`ox status` prints `Warning: failed to read SLURM: …` and shows what `state.db`
holds; with `--run <id>`, when that run has jobs in flight, it fails instead
(`run_remote_unavailable` in `--json`). `ox cancel` warns and tries `scancel`
anyway.

**Two `ox` processes at once.** `ox run --executor slurm` holds a lock on
`.oxymake/slurm-submit.lock` from the moment it asks SLURM what it still has
until the whole graph is submitted; `ox cancel` takes the same lock before it
reads `state.db`. A second submission says `Waiting for another 'ox' process to
finish submitting to SLURM…`, then finds the jobs the first one submitted and
submits none of them again. The lock is held by the operating system, so it is
released whether the process exits, is killed, or dies. A filesystem that
cannot lock — some network filesystems do not — is an error raised before
anything is submitted, and the message names the filesystem and the mount
option to ask for. Some mounts accept the lock but keep it to one host: Lustre
with `localflock`, NFS with `nolock` or `local_lock`. `ox` reads those options
and warns once; there, start `ox` from one login node only. [Validate on a Real
Cluster](../cookbook/slurm-validation.md#9-two-login-nodes-at-once) has the
check.

**A submission refused half-way.** Sites cap how many jobs one user may submit.
The jobs SLURM already accepted are recorded and keep running; the error says
how many, and the next `ox run` submits only the others:

```
SLURM DAG submission failed: … . 12 job(s) had already been submitted and are
not cancelled: run the same command again to submit the others, or
'ox cancel --all'
```

Ctrl+C during a submission does the same: the `sbatch` under way is left to
answer, its job is recorded, the rest is not submitted, and `ox` exits `130`.


## What a job leaves in its directory

Each submitted job gets `<staging_dir>/<run-id>/<job-id>/`:

| File | Written by | Contents |
|------|-----------|----------|
| `job.sh` | `ox`, at submission | the `sbatch` script; its last line is `# ox-definition: <hash>`, the identity of what the job computes |
| `started` | the job, when it first starts | the current time, then one `size mtime path` line per file the job reads: the rule's file inputs, its param files, and its script |
| `ended` | the job, when it ends | the exit code and the time, then one `size mtime path` line per declared file output **that exists** |
| `slurm-<id>.log` | SLURM | standard output and standard error, together |

No `ox` process is alive while the job runs, so the job records what only it can
see. It also checks its own outputs: when the command ends well without a
declared one, the log says `ox: output not produced: <path>`, the job fails with
exit code 1, as it does in a local run, and SLURM does not start the jobs that
need the file. `started` and `ended` let a later command decide whether the
outputs still belong to the inputs: it compares two observations of the same
file reported by the same filesystem, never the clocks of two hosts. A completed
job enters the cache only when `job.sh` still carries the definition the run
would submit, the inputs match `started`, the outputs match `ended`, and the
script applied the environment the rule declares.

This recognises a file by its **size and modification time**, which has two
consequences:

- A file rewritten with the same size and the same modification time is not
  seen as changed. Content hashing happens on the host that runs `ox`, for the
  cache key; the job itself hashes nothing.
- `started` is written when the job starts, not when it is submitted. An input
  changed while the job waits in the queue is read by the job as it is at that
  moment, and counts as unchanged.

A requeued job keeps the `started` of its first attempt, because what it
resumes was computed from those files.


## Known limits

Plainly, before you plan a campaign around this:

- **`ox plan` and `ox run --dry-run` do not ask SLURM.** They report what the
  cache and the files say, so a job that is queued or running on the cluster is
  listed as work to do. `ox status` is the command that knows.
- **Output hashing happens on the host that runs `ox`.** The cache key of a job
  that completed on a compute node is computed when a later `ox` command reads
  its outputs, not on the node. For large outputs on a shared filesystem that
  read is the slow part of the next `ox run`.
- **An environment is prepared before submission, and entered in the job.**
  `ox run` resolves and downloads what a rule's environment needs on the
  submitting host, once per distinct environment, and the job script then runs
  the command inside it without resolving anything: a compute node with no
  route to the network is the normal case. A missing or refused environment
  stops the run before the first `sbatch`. See
  [Environments on HPC](#environment-support-on-hpc).
- **A time limit is a failure, unless the rule declares `resume`.** SLURM then
  runs the same job again, up to the number of executions the rule allows: see
  [Resuming after the time limit](#resuming-after-the-time-limit). A **detached**
  run applies neither `retries` nor `benchmark` — nothing is there to submit the
  job again or to write the file — and `ox run` says so for a rule that asks for
  either. A **mixed** run applies both: the scheduler drives the SLURM jobs
  itself, so it submits a failed one again and writes its benchmark.
- **A mixed run cannot be detached.** A rule with `executor = "local"` puts the
  whole run back on the scheduler, which needs the `ox` process to stay alive
  for the run to go on. Its SLURM jobs are recorded all the same, so an `ox`
  that dies leaves them with SLURM and the same command takes them over; what
  ran on the submitting host, and had not finished, is run again.
- **The project must be where both sides can reach it.** On a shared
  filesystem the databases take a rollback journal; a mount that serves no
  file lock is refused, and one whose locks stop at the node is usable from
  one login node only ([#71](https://github.com/noogram/oxymake/issues/71)).
- **A local run and a SLURM run of the same jobs, started at the same time, do
  not see each other.** The submission lock holds two SLURM submissions apart,
  not a SLURM submission and a local run.


## Running a rule on the submitting host

Set `executor = "local"` on a rule that must run on the host running `ox`:

```toml
[rule.prepare]
output = ["prepared.txt"]
executor = "local"
shell = "echo ready > prepared.txt"
```

When the selected, uncached jobs contain this override, `ox run --executor
slurm` uses scheduler dispatch instead of DAG submission and waits for
completion, including without `--follow`. Other rules still use SLURM.
`--jobs N` bounds concurrent jobs, including cluster submissions, and defaults
to **1**: with default flags, independent cluster jobs run one at a time.
**The `ox` process must stay alive for the run to go on** — such a run cannot
be detached and resumed. A notice at run start explains the switch, prints the
current job limit, and says what happens if `ox` dies.

**If `ox` dies, its SLURM jobs stay.** Each of them is recorded in
`.oxymake/state.db` as soon as `sbatch` has answered — its number, its log,
and the definition a later run compares against — so `ox status` names them,
`ox cancel` reaches them, and **the same command takes them over**: a job SLURM
still has is waited for instead of submitted again, and one that ended meanwhile
is settled and cached as after a detached run. The refusals of a second run are
the ones [listed above](#cases-worth-knowing) — a changed rule, an input
changed after the job started, `--forcerun`, an upstream that has to run
again — and the way out of each is the one the message gives. A rule that ran
on the submitting host and had not finished is simply run again.

**Ctrl+C cancels them.** Interrupting a mixed run is not leaving it: the jobs
SLURM has are cancelled with `scancel`, the one `sbatch` is submitting as soon
as it has a number, and those that were waiting to be submitted are not
submitted. If SLURM does not answer, or if a second Ctrl+C ends `ox`
before SLURM has confirmed the cancellations, the run says how many jobs `may
still be with SLURM`. Their rows still name them, so `ox status` follows them
and `ox cancel` tries again.

**While an `ox` waits for a job, it alone writes that job's end.** It decides
on retries, checks the outputs and fills the cache. `ox status` and another
`ox run` report what SLURM says about such a job and leave its row and its run
open; `ox status` prints `ended at SLURM, not yet recorded` for a job whose
end the waiting `ox` has not seen yet. `ox cancel` reads it the same way — it
settles nothing it did not do — but the cancellation is its own act, so it
does record that, once `scancel` has answered. A job SLURM has completed by
then is not cancelled: the command names it and leaves it to the `ox` waiting
for it. "Alive" here is what the
claim protocol means by it (ADR-012): a session marked `active` whose
heartbeat is younger than the lease, which holds between two login nodes where
a process id would not. A killed `ox` therefore still counts as alive until
its lease ends, so a command started again at once waits for it, and then
takes the job over.

**`ox cancel <job>` cancels a SLURM job by its number**, together with the
jobs that depend on it, whether or not the `ox` that submitted it is still
there. That `ox` gets no signal: its other jobs go on and it ends as a run
with a cancelled job does, with exit code 1. A job it has not submitted yet is
cancelled the same way, and is not submitted when its turn comes. A job of the
same run that is running on the submitting host keeps the documented behaviour
— `SIGTERM` to its `ox`. A cancellation is a decision, not a fault, so a
cancelled job is **not** tried again whatever its `retries`; a time limit, a
lost node, a preemption and memory stay failures that `retries` applies to.

`--resource-budget` is allowed in a mixed SLURM run and applies only to jobs
routed locally. For example, `--jobs 8 --resource-budget cpu=2` permits up to
eight concurrent jobs while admitting at most two declared local CPU tokens.
Remote jobs keep their SLURM resource requests and consume no local budget.
Admission validates selected local declarations even when cached; rules
excluded by `--until` or `--omit-from` do not participate. Pure remote runs
reject this local admission flag.

The usual cache, retry, logging and cancellation paths apply. A shared
filesystem must make dependencies visible on both hosts; OxyMake does not
transfer artifacts between them. `--json` job-start events and
`ox history --run-id ... --json` report each executed job's actual backend.

The only rule-level value is `"local"`; backend selection belongs to
`ox run --executor`. Ray's whole-DAG path rejects active local overrides.
Overrides excluded by target selection, `--until`, `--omit-from`, or cache
checks neither block Ray nor switch SLURM away from DAG submission. Forced
reruns count as active work. Site placement and multiple remote executors
within one run are outside this feature's scope.


## The Three Graphs Meet SLURM

Before any executor sees a job, OxyMake transforms the user's declarations
through three graph representations.

```mermaid
flowchart TD
    A["Oxymakefile.toml<br/><i>Declarative TOML</i>"] --> B["RuleGraph<br/><i>Abstract: wildcards intact</i>"]
    B -->|"Wildcard resolution<br/>+ guard evaluation"| C["JobGraph<br/><i>Concrete: every job instance</i>"]
    C -->|"Optimization passes"| D["Optimized JobGraph"]
    D -->|"Cache pruning removes<br/>up-to-date jobs"| E["Uncached Subgraph"]
    E -->|"submit_dag()"| F["sbatch scripts<br/><i>One per job, with<br/>--dependency chains</i>"]
    F -->|"sbatch --parsable<br/>+ --dependency=afterok"| G["SLURM Scheduler<br/><i>slurmctld</i>"]

    style A fill:#f9f,stroke:#333
    style F fill:#ff9,stroke:#333
    style G fill:#9ff,stroke:#333
```

Before any executor sees the graph, OxyMake runs optimization passes:

| Pass | Effect |
|------|--------|
| **Cache pruning** | Marks up-to-date jobs as "skip" |
| **Task fusion** | Merges sequential `call`-mode jobs into one |
| **Materialization elimination** | Removes unnecessary disk I/O |
| **Critical path analysis** | Annotates the longest chain for priority |

Only the **uncached subgraph** is submitted to SLURM. `ox plan` and
`ox run --dry-run` report what remains after pruning. Neither asks SLURM
anything: a job that is queued or running on the cluster does not appear in a
plan as such. Use `ox status` for that.


## SLURM Job Packaging

### One submission per job or per sweep, chained by dependencies

Each job gets its own script. A sweep is submitted as one
[job array](#job-arrays), any other job by an `sbatch` of its own. Upstream
dependencies are encoded as `--dependency=afterok:JOBID1:JOBID2`, or as
`aftercorr:` between two sweeps that correspond task for task, with
`--kill-on-invalid-dep=yes` so that dependents of a failed job are cancelled
rather than left in the queue. Jobs are submitted in topological order, so
upstream SLURM IDs are known before downstream jobs reference them. Cached upstream jobs are omitted — their
outputs already exist on the shared filesystem — and so is a job of an earlier
run that SLURM still has: the new jobs depend on its existing SLURM ID.

```mermaid
flowchart LR
    subgraph "OxyMake DAG"
        direction TB
        A["generate-s01"]
        B["generate-s02"]
        C["process-s01"]
        D["process-s02"]
        E["merge"]
        A --> C
        B --> D
        C --> E
        D --> E
    end

    subgraph "SLURM Submission"
        direction TB
        SA["sbatch --array=0,1<br/>generate → SLURM 100_0, 100_1"]
        SC["sbatch --array=0,1<br/>--dependency=aftercorr:100<br/>process → SLURM 101_0, 101_1"]
        SE["sbatch<br/>--dependency=afterok:101_0:101_1<br/>merge → SLURM 102"]
    end

    A -.-> SA
    B -.-> SA
    C -.-> SC
    D -.-> SC
    E -.-> SE
```

SLURM forgets a job some minutes after its end (`MinJobAge`) and then refuses it
as a dependency, although accounting still reports its success. When `sbatch`
refuses a submission that carries dependencies, OxyMake asks which of them have
in fact completed and retries once without those.

Why let SLURM enforce the ordering, rather than a long-running driver as the Ray
executor does:

| Benefit | Why |
|---------|-----|
| **Native SLURM scheduling** | slurmctld handles priority, backfill, preemption |
| **Cluster-native visibility** | Every job appears in `squeue` and `sacct` |
| **Granular accounting** | Per-job CPU time, memory, node assignment |
| **Standard cancellation** | `scancel` works on individual jobs |
| **Detachable** | Nothing has to stay alive on the login node |

### Job arrays

A sweep — several instances of one rule, submitted in the same run, with the
same `sbatch` options — goes to SLURM as **one job array**
([#75](https://github.com/noogram/oxymake/issues/75)). Sites limit how many jobs
one may submit and ask for arrays instead, and an array also caps how many of
its tasks run at once.

Nothing else about a job changes. Each task keeps its own directory, its own
`job.sh` with the definition of what it computes, its `started`, its `ended`,
its log, its row in `state.db` and its cache entry. An array only changes how
the jobs reach SLURM.

Jobs join one array when they are instances of one rule, with one option list,
and

- either they wait for exactly the same jobs — one training then its
  evaluations is the usual case, and the array carries that one `afterok:` —
  possibly for none, which is the plain sweep. When the trainings are a sweep
  themselves, the evaluations of each are one array;
- or each waits for a task of its own in one upstream array: the array takes the
  upstream's indexes, holes included, and `aftercorr:` pairs them task for
  task. Jobs they all wait for besides are added as `afterok:`. These arrays
  have ten tasks at most, and a longer sweep makes several: SLURM follows ten
  waiting tasks of such an array one by one (`correspond_after_task_cnt`) and
  the others as a whole, and once it has forgotten the upstream array it starts
  those others, even the one whose own upstream failed.

Everything else keeps one `sbatch` per job, with `afterok:<array>_<index>`
where the upstream is a task of an array. An array needs at least two jobs, and
a sweep longer than the site's `MaxArraySize` (read from `scontrol show
config`) is cut into several arrays.

The submission identifier of a task is `<array>_<index>`, which is what
`state.db` records and what `sacct`, `squeue -r`, `scancel`, `scontrol` and
`--dependency=afterok:` all take as it is. So `ox status`, `ox logs` and
`ox cancel` work on one task: cancelling one leaves the others, and a run that
follows submits again only the tasks that failed.

Cancel a task with `ox cancel` rather than `scancel`: it cancels the jobs that
wait for the task as well. SLURM keeps no record of a task that `scancel` removes
from an array before it starts, and may then start the jobs that waited for it.

```text
#!/bin/bash
#SBATCH --job-name=ox_train
#SBATCH --array=0,1,2,3,4%2
#SBATCH --output=/scratch/staging/run-550e8400/arrays/0/%a/slurm-%A_%a.log
#SBATCH --cpus-per-task=4
#SBATCH --time=01:06:00

# The task's own job.sh, through the link named by its index.
exec bash '/scratch/staging/run-550e8400/arrays/0'/"$SLURM_ARRAY_TASK_ID"/job.sh
```

`<array dir>/<index>` is a symbolic link to the task's own directory, so SLURM
itself writes the log there, under the name `ox logs` reads, with its own
messages — the time limit, the memory. The script holds one line of body and
`exec`s it, so a signal sent to the batch shell alone (`--signal=B:USR1`)
reaches the task's own handlers. There is no JSON and no Python on the node.

A site that limits how many jobs one may submit at once (`MaxSubmitJobs` and
its kin) counts every task of an array. An array over that limit is refused
whole, and refused again at every run, where one submission per job would fill
what the site allows and leave the rest to the run that follows: when `sbatch`
refuses an array for such a limit, the message says so and names
`enabled = false`.

Three limits. `--slurm-api` keeps one submission per job, because the array
surface of `slurmrestd` is not wired. The tasks of one array share one option
list, so instances of a rule whose resources differ are submitted separately.
And a run that mixes `executor = "local"` rules with SLURM ones submits as it
goes, job by job, so its sweeps are not arrays.

```toml
[executor.slurm.job_array]
enabled = true        # the default; false keeps one sbatch per job
max_concurrent = 10   # --array=0,1,2,…%10
```

### Generated job script

`ox-exec-slurm/src/job_script.rs` generates one bash script per job:

```bash
#!/bin/bash
#SBATCH --job-name=ox_process_j-042
#SBATCH --output=/scratch/staging/run-550e8400/j-042/slurm-%j.log
#SBATCH --partition=gpu
#SBATCH --account=my-lab
#SBATCH --cpus-per-task=4
#SBATCH --mem=8G
#SBATCH --gpus=1
#SBATCH --time=01:06:00

# --- Environment setup ---
set -euo pipefail
set +u
eval "$(conda shell.bash hook)"
conda activate 'ml-env'
set -u

# --- Working directory ---
cd "/data/projects/my-pipeline"

# --- Create output directories ---
mkdir -p "results"

# --- Record the inputs for ox ---
ox_dir='/scratch/staging/run-550e8400/j-042'
if stat --version > /dev/null 2>&1; then
    ox_stat() { printf '%s\0' "$@" | LC_ALL=C xargs -0 stat -L --printf '%s %.9Y %n\n'; }
else
    ox_stat() { printf '%s\0' "$@" | LC_ALL=C xargs -0 stat -L -f '%z %Fm %N'; }
fi
rm -f "$ox_dir/ended"
# A requeued job keeps the record of its first start: what it resumes was
# computed from those files.
if [ ! -e "$ox_dir/started" ]; then
    { date +%s; ox_stat 'data/s01.csv'; } > "$ox_dir/started.part" 2> /dev/null || true
    mv -f "$ox_dir/started.part" "$ox_dir/started" 2> /dev/null || true
fi

# --- Execute command ---
# The relay of signal_relay.sh goes here: it passes each signal to the programs of the command (see Signals).
(
trap - INT QUIT
trap 'exit 143' TERM
python train.py --sample=s01 --output=results/s01.parquet
) <&0 &
ox_command=$!
for ox_signal in HUP INT QUIT USR1 USR2; do
    trap "ox_signal $ox_signal" "$ox_signal"
done
# One command reads the count and adds to it: a second SIGTERM can interrupt the
# handler of the first, and must find it taken.
trap '((ox_terms++)) || ox_terminate' TERM
while :; do
    ox_status=0
    wait "$ox_command" || ox_status=$?
    # A trapped signal interrupts wait while the command still runs.
    [ "$ox_status" -gt 128 ] && kill -0 "$ox_command" 2> /dev/null || break
done
# The command may have ended while the relay was still telling the programs of
# a signal: the interrupted `wait` then carries the signal's number and not the
# command's status, which would have a finished command resumed. 127 is the
# answer of a `wait` whose child has already been reaped, so the status the
# loop has is the right one.
if [ "$ox_status" -gt 128 ]; then
    ox_reaped=0
    wait "$ox_command" || ox_reaped=$?
    [ "$ox_reaped" -eq 127 ] || ox_status=$ox_reaped
fi
# A program that was told may outlive the shell that ran it. A SIGTERM kills this
# `sleep` too, and `set -e` would leave with nothing recorded and the program
# still writing.
while ox_working ${ox_told:-}; do sleep 0.5 || true; done

# --- Record the outputs for ox ---
trap '' TERM
# Without a declared output the job has failed, as it has in a local run: SLURM,
# which knows only the exit code, must not start the jobs that need the file.
if [ "$ox_status" -eq 0 ]; then
    for ox_output in 'results/s01.parquet'; do
        # Reading the directory makes an NFS client look for the file again.
        [ -e "$ox_output" ] || ls "$(dirname -- "$ox_output")" > /dev/null 2>&1 || true
        [ -e "$ox_output" ] || { echo "ox: output not produced: $ox_output" >&2; ox_status=1; }
    done
fi
{ echo "$ox_status $(date +%s)"; ox_stat 'results/s01.parquet'; } > "$ox_dir/ended.part" 2> /dev/null || true
mv -f "$ox_dir/ended.part" "$ox_dir/ended" 2> /dev/null || true
exit "$ox_status"
# ox-definition: 9f1c…
```

Key points:

- **One log.** There is no `--error` directive, so SLURM writes standard error
  to the `--output` file. `%j` becomes the SLURM job ID.
- **`cd` to the project directory**, not to the staging directory, so relative
  output paths resolve where the local executor would put them — required for
  cache correctness.
- **The command runs in a subshell, in the background**, and the script waits
  for it. A `trap`, an `exec` or an `exit` inside the command therefore cannot
  end the script before it has recorded the outputs, and a signal sent to the
  batch shell alone reaches the programs of the command at once
  ([Signals](#signals)). The command's exit code is kept in `$ox_status` and
  is the script's own.
- **The definition line is last**, after `exit`, so it is never executed. A
  later `ox run` reads it to tell whether a job in flight is still the job it
  would submit.
- **Job name truncated** to 255 bytes (SLURM's limit), on a character boundary.
- **`--time` derived from the job timeout** with a 10% buffer when the `time`
  resource is not set. A 1-hour timeout becomes `--time=01:06:00`.


## The Bridge (ADR-008)

The `Executor` trait formalizes the separation between OxyMake's scheduler and
remote executors:

```mermaid
flowchart LR
    subgraph "OxyMake (Rust)"
        S["Scheduler<br/><i>DAG owner, cache, gates</i>"]
        ST["ox status / ox run / ox cancel<br/><i>reconciliation</i>"]
    end

    subgraph "Executor Trait"
        direction TB
        INIT["INIT<br/><i>init(), health_check()</i>"]
        SUB["SUBMIT<br/><i>submit_dag(), execute()</i>"]
        MON["MONITOR<br/><i>observe()</i>"]
        CTL["CONTROL<br/><i>cancel_slurm_jobs()</i>"]
    end

    subgraph "SLURM Cluster"
        R["slurmctld<br/><i>sbatch, sacct, squeue</i>"]
    end

    S -->|"uncached subgraph"| SUB
    SUB -->|"sbatch --parsable"| R
    R -->|"sacct/squeue"| MON
    MON -->|"JobStatus"| ST
    ST -->|"cancel"| CTL
    CTL -->|"scancel"| R
    INIT -->|"sinfo --version"| R
```

| Concern | OxyMake (Scheduler) | SLURM (Executor) |
|---------|--------------------|----|
| **DAG construction** | Parses Oxymakefile, resolves wildcards | -- |
| **Cache checking** | Content-addressable (blake3) | -- |
| **Optimization** | Cache pruning, task fusion, critical path | -- |
| **Job packaging** | Generates sbatch scripts, dependency chains | -- |
| **Task placement** | -- | Which node, backfill scheduling |
| **Resource allocation** | -- | CPU, memory, GPU, GRES scheduling |
| **Fair-share** | -- | Multi-user priority, QOS enforcement |
| **Ordering** | Topological submission order | `afterok` enforcement, dependent cancellation |


### State synchronization

`ox status`, `ox cancel` and the start of `ox run` share one reconciliation
step. It begins from the submission IDs in `state.db` — not from any file in
the staging directory — and ends with `state.db` and job history agreeing with
SLURM:

```mermaid
sequenceDiagram
    participant OX as ox status / ox run / ox cancel
    participant DB as .oxymake/state.db
    participant SC as slurmctld
    participant FS as Job directories

    OX->>DB: SLURM job IDs of jobs not yet ended
    OX->>SC: sacct -j id1,id2,…,idN
    SC-->>OX: state, exit code, MaxRSS, elapsed, node, start, end,<br/>CPU time, allocated resources
    OX->>SC: squeue, for the jobs it did not list
    SC-->>OX: state of those still in the queue
    OX->>FS: the end record, for a job SLURM no longer knows
    OX->>DB: record each end, once, and its history row
    OX->>DB: close the run when no job is pending or running
```

Details that matter on a cluster:

- **One query per round on the CLI.** Job IDs are batched into a single `sacct`
  call, and a single `squeue` call for what it did not list, up to 1000 IDs per
  call. REST mode has no batch endpoint here: it asks for one job per request.
- **One round for every job of a run.** A mixed run keeps `ox` alive and waits
  for each of its SLURM jobs separately, but the jobs in flight share one round:
  whichever of them finds the last answer too old asks about all of them, and
  the others read that answer. A job submitted between two rounds waits for the
  next one, and a job neither `sacct` nor `squeue` knows is asked about in two
  rounds before it is declared lost.
- **A job absent from both is gone.** SLURM forgets jobs after `MinJobAge`;
  the job's own `ended` record then supplies its exit code and times. A job
  absent from both with no `ended` record is reported as failed, saying SLURM
  no longer knows it.
- **An error is not an empty queue.** If the controller cannot be read, nothing
  is concluded about the jobs it was asked about; see *SLURM unreachable* above.
- **An end is recorded once.** The row must still carry the same SLURM job ID,
  so a job that has since been submitted again is left alone, and the end goes
  to whichever run owns the job by then. Any `ox` process may record it: the
  session that submitted the job is usually gone.
- **`ox status` persists no live state.** Queued and running states are overlaid
  on what it prints; only ends are written, and no cache entry is ever written
  from `ox status` (ADR-022).

With `--follow`, the same reconciliation runs in a loop. The loop takes a round
every `poll_interval` seconds — 30 by default — and each round asks SLURM at
most once: that query starts at `poll_interval` and grows by 1.5× up to four
times it while no job changes state, back to `poll_interval` as soon as one
does or a query fails. A cluster scheduler shared by hundreds of users should
not be asked every few seconds about a job that runs for ten hours. As each job
ends, `--follow` records what a completed job computed in the cache.

The cost of the default is latency, not accuracy: the end of a job that takes
two seconds is seen up to 30 seconds after it happens, and the run takes that
long to finish. On a cluster of one's own, set the interval lower:

```toml
[executor.slurm]
poll_interval = 5
```

The executor still writes `meta.json` in `<staging_dir>/<run-id>/`, with the run
ID and the job counts. Nothing requires it: `ox status` reads the executor and
the submission IDs from `state.db`, and only falls back to
`.oxymake/runs/<run-id>/meta.json` for a run with no record there.


## Resource Mapping

A job is submitted with one list of SLURM options, computed once from
`[executor.slurm]` and then from the rule's `resources` (`job_options.rs`). The
job script writes that list as `#SBATCH` directives and a REST request fills its
own fields from the same values, so both paths submit the same options.

| OxyMake | SLURM | `slurmrestd` field | Notes |
|---------|-------|--------------------|-------|
| `cpu` | `--cpus-per-task` | `cpus_per_task` | Per-task CPU cores |
| `mem` | `--mem` | `memory_per_node` | Total memory per node (e.g., `"8G"`) |
| `mem_mb` | `--mem` | `memory_per_node` | Memory in MB |
| `mem_gb` | `--mem` | `memory_per_node` | Memory in GiB, a fraction allowed |
| `mem_per_cpu` | `--mem-per-cpu` | `memory_per_cpu` | Memory per CPU core |
| `gpu` | `--gpus` | `tres_per_job` | GPU count for the whole job, sent as `gres/gpu:<count>` |
| `gres` | `--gres` | `tres_per_node` | Generic resources per node (e.g., `"gpu:2"`), sent as `gres/gpu:2` |
| `nodes` | `--nodes` | `nodes` | Node count or range (multi-node jobs) |
| `tasks` | `--ntasks` | `tasks` | MPI task count |
| `ntasks_per_node` | `--ntasks-per-node` | `tasks_per_node` | Tasks per node |
| `partition` | `--partition` | `partition` | SLURM partition |
| `account` | `--account` | `account` | Account charged for the job |
| `constraint` | `--constraint` | `constraints` | Node features, e.g. a GPU model |
| `qos` | `--qos` | `qos` | Quality of Service |
| `hint` | `--hint` | `threads_per_core` | Any value `sbatch` takes; through `slurmrestd`, only `"nomultithread"` |
| `time` | `--time` | `time_limit` | Wall time limit |
| `exclusive` | `--exclusive` | `shared` | `true` for a node of this job's own; `"user"`, `"mcs"` and `"topo"` share it the way `sbatch` spells them; `false` drops the option the configuration set. The REST field carries `"none"` for `true` and the value itself otherwise |

`partition`, `account` and `qos` are also `[executor.slurm]` keys, and every
option of the table can be set there through `extra_flags`. A rule overrides
the configuration either way.

An **exclusive** job has its nodes to itself: every core and every GPU on them
is its own, whatever it asked for. Its memory is not — `sbatch` reserves the
amount the job declares, and `--mem=0` is how a job asks for all the memory of
the nodes it holds. The site charges the whole node, so `exclusive = true`
belongs on the rule that needs it and not in `extra_flags`, where it would
apply to every step of the workflow. A local run accepts the key and does
nothing with it.

A rule can therefore describe a workflow whose steps run on different hardware
and are charged to different accounts:

```toml
[executor.slurm]
account = "abc@cpu"

[rule.prepare]
output = ["data/features.parquet"]
resources = { cpu = 16, mem = "32G", time = "1:00:00" }
shell = "python prepare.py"

[rule.train]
input = ["data/features.parquet"]
output = ["model/weights.pt"]
resources = { cpu = 24, gpu = 2, time = "4:00:00", constraint = "h100", account = "abc@h100", hint = "nomultithread" }
shell = "python train.py --epochs=100"
```

Memory is read as megabytes (`512M`, `8G`, `1.5G`, or a bare number) and a time
limit as minutes (`90`, `4:00`, `2:00:00`, `1-00:00:00`); a value neither can be
read from stops the run before anything is submitted, rather than being dropped.
Seconds round up, because a SLURM time limit counts whole minutes, and so does a
size that is not a whole number of megabytes — `512K` asks for one megabyte, as
it does of `sbatch`. `--time=0`, `UNLIMITED` and `INFINITE` all mean no limit,
and `mem = 0` all the memory of the node, on both paths. A value with a space, a
`#` or a quote is quoted so that `sbatch` reads it back unchanged; a value with a
line break is refused.

**A key SLURM does not use** draws one warning per rule and per key at
`ox run --executor slurm`, with or without `--dry-run`. It is not an error: a
named token such as `api_slots` is a legitimate resource that the local
scheduler counts and `--resource-budget` honours.

**Mutual exclusion**: `--mem` and `--mem-per-cpu` cannot both be specified.
Asking for both in one rule, or both in `[executor.slurm]`, stops the run before
anything is submitted. Across the two levels there is no conflict: a rule's
memory replaces whichever spelling the configuration used, as it replaces any
other option of the table.

`ox run --dry-run --executor slurm` prints the options of each job, and the
`dry_run_job` event of `--json` carries them as `slurm_options`:

```
  [prep] rule=prepare outputs=[data/features.parquet]
    slurm: --account=abc@cpu --cpus-per-task=16 --mem=32768M --time=01:00:00
```


## SLURM Job States

SLURM reports over a dozen job states. OxyMake maps them to four:

```mermaid
stateDiagram-v2
    [*] --> Queued: sbatch accepted
    Queued --> Running: Resources allocated

    Running --> Completed: Exit code 0
    Running --> Failed: Non-zero exit
    Running --> Failed: TIMEOUT
    Running --> Failed: OUT_OF_MEMORY
    Running --> Failed: NODE_FAIL
    Running --> Cancelled: scancel / PREEMPTED

    state Queued {
        PENDING
        REQUEUED
        SUSPENDED
        CONFIGURING
    }

    state Running {
        RUNNING_STATE: RUNNING
        COMPLETING
        RESIZING
        STAGE_OUT
    }

    state Failed {
        FAILED_STATE: FAILED
        TIMEOUT_STATE: TIMEOUT
        OOM: OUT_OF_MEMORY
        NODE_FAIL_STATE: NODE_FAIL
        BOOT_FAIL
        DEADLINE
    }

    state Cancelled {
        CANCELLED_STATE: CANCELLED
        PREEMPTED_STATE: PREEMPTED
        REVOKED
    }
```

SLURM cancels a preempted job to give its node to another one, which decides
nothing about the job: the next `ox run` submits it again, and a mixed run
applies the rule's `retries` to it.

The state decides before the exit code: SLURM reports `0:0` for many of the
jobs it kills, so any terminal state other than `COMPLETED` is a failure
whatever the exit code. A state OxyMake does not know is treated as running,
which keeps a command from recording an end it cannot describe.

A **time limit is a failure** unless the rule declares
[`resume`](#resuming-after-the-time-limit), which has SLURM run the same job
again from its last checkpoint. A detached run does not apply `retries`:
nothing is there to submit the job again after an ordinary failure. A mixed run
does, because the scheduler submits each job itself.

### Failed node exclusion

When a job reports `NODE_FAIL` or `BOOT_FAIL`, the node is added to an
in-memory exclusion set and later submissions of the **same `ox` process** carry
`--exclude=node1,node2`. The set is not persisted, and a detached DAG
submission sends every job before any of them runs, so this only has an effect
in a mixed run, where the `ox` process stays alive and submits jobs one by one.


## Monitoring: `sacct` first, `squeue` for the rest

```mermaid
flowchart TD
    START["Jobs to observe"] --> SACCT["sacct -j id1,…,idN --parsable2<br/>SLURM_TIME_FORMAT=%s"]
    SACCT --> MISSING{"Any job not<br/>listed?"}
    MISSING -->|"No"| DONE["State, exit code, MaxRSS, elapsed,<br/>node, start, end, CPU time,<br/>allocated resources"]
    MISSING -->|"Yes"| SQUEUE["squeue, for those job IDs only<br/>-h -t all"]
    SQUEUE --> SQ_OK{"In the<br/>queue?"}
    SQ_OK -->|"Yes"| STATE["State only<br/><i>no usage, no times</i>"]
    SQ_OK -->|"No"| GONE["SLURM no longer knows it:<br/>read the end the job recorded"]
    SQUEUE -->|"error"| UNKNOWN["Nothing is known:<br/>submit nothing, warn or fail"]
```

**Why the fallback.** Some clusters run no `slurmdbd`, so `sacct` says nothing;
and a job just submitted may not be in accounting yet. `squeue -t all` also
covers a job that ended less than `MinJobAge` ago, which on such a cluster is
the only source of its final state.

**What is parsed.** `sacct --parsable2 --noheader -o
JobID,State,ExitCode,MaxRSS,Elapsed,NodeList,Start,End,TotalCPU,AllocTRES`, with
`SLURM_TIME_FORMAT=%s` so that times come back as epoch seconds whatever the
site's time zone. Array tasks (`12_3`) and heterogeneous components (`12+0`) are
not jobs OxyMake tracks, so their rows are ignored and cannot hide another
job's state. A step row (`12.batch`, `12.0`) carries no state of its own but
contributes its `MaxRSS`, and the largest across a job's steps becomes the
job's peak. `CANCELLED
by <uid>` is read as `CANCELLED`, a truncated `COMPLETED+` as `COMPLETED`.
Elapsed times with a day field (`1-02:03:04`) and decimal memory (`1.50G`) are
read correctly; a `MaxRSS` of zero means accounting measured nothing, not a job
that used no memory.


## Two Modes: CLI vs REST API

### Mode 1: CLI (`sbatch` / `sacct`)

The default. OxyMake shells out to the SLURM CLI, which works on any cluster
where the user has SLURM on `$PATH`:

```bash
# OxyMake internally runs:
sbatch --parsable --dependency=afterok:100 --kill-on-invalid-dep=yes job.sh
sacct -j 12345,12346 --parsable2 --noheader -o JobID,State,…
squeue -j 12347 -h -t all -o '%i|%T'
scancel 12345 12346
sinfo --version
```

**Pros**: works everywhere, no extra setup, respects Munge auth.
**Cons**: one process spawn per command, rate limiting required at scale.

### Mode 2: REST API (`slurmrestd`)

For programmatic access, SLURM provides `slurmrestd`, an HTTP/JSON gateway to
the same operations. Pass `--slurm-api http://host:6820`, or set `api_url`
under `[executor.slurm]`; setting it is what selects REST mode. Requests carry
`X-SLURM-USER-NAME` (from `$USER`, else `$SLURM_USER`, else `root`) and
`X-SLURM-USER-TOKEN`.

The token comes from `token_cmd` if that key is set and its command prints
something; otherwise from `SLURM_JWT`; otherwise requests go unauthenticated.
`token_cmd` is run once, when the executor is built.

**A `token_cmd` belongs to the address its own file names.** A project may hold
several workflow files, each with its own `api_url`, and `ox status`,
`ox cancel` and `ox run` read every run of the project whichever file is on the
command line. A file's `token_cmd` is therefore used for a recorded address
only when the file names no `api_url` or names that one; for another address
`SLURM_JWT` is used if it is set, and otherwise that address is not asked at
all and the command says which one it was. The runs at every other address are
still read. `ox status --run` fails for a run whose own jobs are there, rather
than report them as pending, and `ox cancel` cancels the jobs at the other
addresses, leaves these rows as they are and ends in an error: a row that said
`cancelled` while SLURM still ran the job would strand it, since its submission
ID is the only way back. Addresses are compared as the client uses them, so the
same server with and without a trailing `/` is the same server. `--slurm-api`
is the operator naming an address for that one command: `ox run` submits to it
with the file's `token_cmd` and reads the jobs it left there with it, so the
same command run twice works. `ox status` and `ox cancel` have no such option,
so a run sent elsewhere than to the address the file names can be read by them
only with `SLURM_JWT`.

```bash
# Obtain a token for the current user (valid 1 hour)
scontrol token lifespan=3600
# Output: SLURM_JWT=eyJhbGciOi...
```

```toml
[executor.slurm]
api_url = "http://slurmctld:6820"
token_cmd = "scontrol token lifespan=3600"
```

REST submissions carry the same contract as `sbatch`: one log file (no separate
standard-error path) and `KILL_INVALID_DEPENDENCY` on a dependent job. Three
differences are worth planning for:

- **`extra_flags` entries with no field of their own are not sent.** A REST
  request carries every option of the [resource table](#resource-mapping), from
  the configuration and from the rule alike. An `extra_flags` entry that names
  none of them — `--exclusive`, say — is written as an `#SBATCH` line, which
  `sbatch` reads and `slurmrestd` does not; a run that has one says so once.
- **No usage from the job endpoint.** State, exit code and node come back; peak
  memory does not, so `ox history` shows `-` (`null` in JSON) for it. Times are
  not read from the endpoint either, but a job that wrote its own end record
  supplies its start, end and elapsed time from there.
- **An empty environment.** Unlike `sbatch`, which propagates the submitter's
  shell environment (`--export=ALL`, its default), the REST API starts with
  none; OxyMake injects a default `PATH` (`/usr/local/bin:/usr/bin:/bin`) and
  `HOME` so scripts find basic utilities. A site that provides `uv` or `conda`
  through `module load` therefore reaches a `sbatch` job — load the module in
  the shell that runs `ox run`, unless the site changed `--export`'s default —
  but not a `slurmrestd` one: there, name the
  directories and variables the module sets in the rule's own `env` table, or
  give the tool by absolute path.


## Environment Support on HPC

A rule's `environment` is applied on SLURM the way it is applied locally: the
command runs inside it. What differs is where the work of getting there
happens. Compute nodes on many sites — Jean Zay among them — have no internet
access, while the submitting host has one and shares the project and the home
directory with the nodes. So `ox run` prepares each distinct environment of the
jobs it is about to submit, on the submitting host, before the first `sbatch`,
and the job script itself resolves and downloads nothing.

| Declared | Prepared before submission | In the job |
|---|---|---|
| `uv` project | `uv run -- true` | `uv run --no-sync --offline -- …` |
| `uv` requirements `F` | `uv run --with-requirements F -- true` | `uv run --no-sync --offline --with-requirements F -- …` |
| `conda` file | `conda env update -f F -n <name> --prune` | `conda activate <name>`, then the command |
| `conda` name or path | `conda run -n <name> true`, or `-p <path>`: it must be there | `conda activate <name>`, then the command |
| `apptainer` image | the file or sandbox directory is there | `apptainer exec`, or `singularity exec` on a site that has only that name |
| `apptainer` with a URI | refused: pull the image to a file first | |
| `docker` | refused: use `apptainer` | |
| `nix` | `nix develop EXPR -c true` | `nix develop --offline EXPR -c …` |

`ox run` prints one line per environment it prepares, on standard error:

```
Preparing the uv project for rule 'train'
```

Only the environments of the jobs this run has work for: a job the cache
satisfies, or one already running, prepares nothing, and `--dry-run` prepares
nothing at all.

Not `uv sync`, which uninstalls what an extra put in the environment, and not
`conda env create --yes`, which removes an environment that is there and builds
it again under the jobs still using it. A `conda` file is prepared this way
for a local run too — several jobs updating one environment at the same time
destroy it — but not for an executor that builds the environment on its own
workers: Ray and Kubernetes are given the file.

Two rules prepare one environment once when they declare the same environment
*and* the same variables a tool of it may read: `PATH`, `HOME`, and names
beginning with `UV_`, `CONDA_`, `NIX_`, `APPTAINER_`, `SINGULARITY_` or
`XDG_`. Those variables are given to the preparation, so an `[env]
UV_CACHE_DIR = "/work/…"` — the normal setting where the home directory is
small — is the cache the job then reads from. A variable of the rule's own
(`SEED = "{sample}"`) does not multiply preparations. A run whose jobs
are all cache hits prepares nothing. A preparation that fails names the rule,
the environment and the command, and nothing is submitted:

```
Error: nothing was submitted: preparing the uv requirements of requirements.txt
for rule 'train' failed. The command was 'uv run --with-requirements
requirements.txt -- true', run in /work/project, and it said: exit code 2 /
error: Distribution not found
```

Because the job now runs inside the environment its cache key names, its
outputs are cached like any other job's.

### The tool itself has to be on `PATH`

OxyMake does not load modules for you, and the job script no longer carries
`module load uv || true` or `module load conda || true`. A site that provides
`uv`, `conda`, `apptainer` or `nix` through a module system loads it **in the
shell that runs `ox run`**: `sbatch` propagates that environment to the job by
default (`--export=ALL`), so the same tool is found on the compute node. With
`slurmrestd` it does not — see
[Mode 2: REST API](#mode-2-rest-api-slurmrestd) above.

### Conda

```toml
[rule.train.environment]
conda = "torch-env"
```

```bash
set +u
eval "$(conda shell.bash hook)"
conda activate 'torch-env'
set -u
```

conda is the one environment that is entered rather than wrapped around: the
command then runs in the script's own shell. `set -u` is off around the
activation because `conda activate` sources the activation scripts of the
installed packages, and some of them read variables that are not set.

The variables of the rule are set before the activation. Where the home
directory is small, they say where conda keeps its environments and packages,
for the preparation and for the job alike:

```toml
env = { CONDA_ENVS_DIRS = "/work/me/conda/envs", CONDA_PKGS_DIRS = "/work/me/conda/pkgs" }
```

A `conda` value that ends in `.yaml` or `.yml` names a file describing the
environment. The preparation creates or updates an environment named after the
file (`configs/ml-env.yaml` → `ml-env`) and the job activates that name.

### Containers

```toml
[rule.inference.environment]
apptainer = "/shared/images/pytorch-24.01.sif"
```

The image must be a file the compute nodes can read. An image named by a URI
(`docker://…`, `library://…`) is refused before submission: pull it to a file
first.

```bash
apptainer pull pytorch.sif docker://pytorch/pytorch:latest
```

The project directory is mounted in the container, and the command starts there.
Any other directory it reads or writes is named by the rule, in
`APPTAINER_BIND` — or in `SINGULARITY_BIND` with Singularity 3, which reads no
other name:

```toml
env = { SINGULARITY_BIND = "/work/data" }
```

A site may run an image only from a directory it approves. On Jean Zay,
`idrcontmgr cp pytorch.sif` copies the image to `$SINGULARITY_ALLOWED_DIR`; the
rule then gives its absolute path there, because `ox` does not expand a variable
in the name of an image. From anywhere else the job fails with `singularity
image is not in an allowed configured path`.

`docker` is refused on SLURM — there is no daemon to talk to on a compute node
— and the message names `apptainer` as the way out. A `docker` rule is still
run locally by a rule-level `executor = "local"`, and by `ox run --executor
local`.

### Signals

`--signal=B:USR1@300`, and `scancel --batch --signal=USR1 <id>`, send a signal
to the batch shell alone — the usual way to ask a program for a checkpoint
before the time limit. What the job script does with it:

- **A signal the batch shell alone receives** — `HUP`, `INT`, `QUIT`, `USR1`,
  `USR2` — goes **once to each program of the command that has decided what to
  do with it**: it catches it, blocks it, or ignores it. Wherever that program
  stands — `bash train.sh`, `srun`, a launcher of several processes, one side
  of a pipeline — it is the one told, and the programs that have decided
  nothing are left alone. If no program of the command has decided anything,
  the signal stops the whole command and leaves nothing running.
- **`SIGTERM`**, which SLURM sends at the time limit and on `scancel`, `KillWait`
  seconds before `SIGKILL`, **reaches the program whatever the site**. Where
  SLURM tracks the processes of a job by cgroup, its default, it tells only the
  batch shell and the tasks of `srun`; the script then passes the signal on, in
  this order, about a second later:
  1. **the programs that handle it first** — `python train.py` under `bash
     train.sh`, wherever it stands — and it waits for each of them, so the
     program has the whole of `KillWait` to write its checkpoint. If none
     handles it, every program is told, and stops;
  2. **the shells above them are held** (`SIGSTOP`) while those programs save.
     A held shell starts nothing, so **the next command of the script does not
     run** and a `trap … EXIT` that copies results back or deletes a scratch
     directory does not run either. Once the programs have ended, each held
     shell is given `SIGTERM` and then `SIGCONT`: **its `trap … EXIT` runs
     there**, on files the program has finished writing;
  3. **what reads a program's output is left alone** — `| tee log`, `| gzip >
     log.gz`, `| zstd > ckpt.zst`, a `while read` loop — and ends by itself when
     the program it reads closes the pipe, so the last line is written, possibly
     just after the `trap … EXIT` above has run;
  4. **what is left is told last**: a monitor in the background, `nvidia-smi`
     in a loop, anything that neither saves nor reads. It is stopped once the
     rest has ended, rather than hold the node until `SIGKILL`.

  `srun` is waited for and never told: SLURM signals its tasks itself, and
  telling `srun` would kill them at once.
- **Where SLURM tells every process itself**, the script passes nothing on —
  everyone already has the signal — and waits for everything left in its
  process group, so a program that was told directly also has `KillWait`
  seconds to save. In both cases the next commands of the **rule** do not
  start.
- **Nothing is recorded while a program the script told is still alive**,
  whatever the guess was. A wrong guess may cost a status, never a checkpoint.

So `python train.py` with a `signal.signal(signal.SIGUSR1, …)` handler is told,
and so is the same program under `cd data && python train.py`, under `bash
train.sh`, under `srun`, or as the first stage of a pipeline. Nothing has to be
written as `exec python train.py` for the notice to arrive.

An environment changes none of this. The wrapper a rule's environment puts
between the script and the command is not a program of the command: the search
goes through it, and the shell `ox` adds inside a wrapper is given `trap "exit
143" TERM` beside the options it already sets, so that it waits for its program
when SLURM stops the job.

| Environment | Between the script and the command |
|---|---|
| none, `conda` | nothing: conda is activated in the script's own shell |
| `nix` | nothing: `nix develop -c` replaces itself with the command (read in its source) |
| `uv` | `uv run`, which catches the signal and gives it to the shell it started; the search goes through it, by the file it runs |
| `apptainer` | `apptainer exec`, which catches every signal and gives it to the first process of the container; the search goes through it as well (tried with Singularity 3.8.5) |

Two things to know before a campaign relies on this:

- **Under `srun`, start the program itself**: `srun python train.py`, not `srun
  bash train.sh`, unless the script ends with `exec python train.py`. `srun`
  passes the notice to its tasks and, on a site that tracks processes by cgroup,
  SLURM sends them `SIGTERM` itself; but there both reach only the first process
  of a task, and stop it if it is a script that does not handle them. On the
  other sites `srun` receives `SIGTERM` too and kills its tasks at once
  (`srun.c`, `srun_job.c`, SLURM 25.11): only the notice leaves them time to
  write a checkpoint. `scontrol show config | grep ProctrackType` says which
  kind of site it is.
- **A program that stops early must exit with a non-zero code** when other
  commands follow it in the rule. It handled the signal and returned, so the
  rule's next command runs; exiting non-zero is how it says the work is
  unfinished.

Three limits:

- **A script with a trap on both `EXIT` and `USR1` is not recognised as
  handling `USR1`**: bash then catches every signal, and nothing in `/proc`
  tells one trap from another, so the search looks through that script. With no
  program below it that handles the notice, the notice stops the whole command
  instead of running the script's trap.
- **A launcher that handles `SIGTERM` itself**, `mpirun` among them, **stops
  its processes in its own way**, often within seconds: save at the notice.
- **Where SLURM tells every process**, a script's `trap … EXIT` runs at once,
  and a program started through `timeout` inside a script is not waited for:
  `timeout` puts it in a process group of its own. What reads a program's output
  is stopped too, so a program behind a pipe must **save before it prints**: the
  first line it prints after that fails with a broken pipe. On the other sites
  the same goes for a reader that handles `SIGTERM` itself, which is told at the
  same time as the program; `gzip` and `xz` are not, since they handle it only to
  remove a file they have not finished.

The search reads `/proc`, which every Linux compute node has. On a host without
one the signal reaches the command's own shell and goes no further.

### Resuming after the time limit

A rule whose work needs more hours than one allocation allows says how many
executions the job may use:

```toml
[rule.train]
output = ["model.pt"]
resources = { time = "20:00:00", gpus = 8 }
resume = { attempts = 10, notice = "5m" }
shell = "python train.py --checkpoint ckpt/"
```

`attempts` counts the first execution, so this job may use ten executions of
twenty hours: 200 h, and no more. `notice` is how long before each limit the
command is told, through the SIGUSR1 the section above describes; five minutes
by default. See [the format reference](../reference/format.md#resuming-after-a-time-limit)
for what the two values refuse.

The job is submitted with `--requeue`, so SLURM also runs it again after a node
failure, or after a preemption where the site requeues preempted jobs. Those
executions count in `attempts` like the others.

What the script does, each execution:

1. exports `OX_ATTEMPT` — 1, 2, … — and stops at its first line if SLURM
   requeued the job past `attempts`;
2. runs the command, passing the notice to the program as any other signal;
3. once the command has ended, **if the notice was given**, decides whether the
   work is finished;
4. at the time limit, if the command is still running, asks for the next
   execution without waiting for it.

The work is **unfinished** when the command's exit code is not zero **or** a
declared output is missing. So a program that caught the notice, wrote its
checkpoint and exited 0 without producing `model.pt` is resumed — `resume`
decides, not the
[output check](#what-a-job-leaves-in-its-directory). Without `resume` that
same program ends as failed, which is what it should be: nothing is going to
produce the file.

Unfinished, with an attempt left, the script calls `scontrol requeue` and waits
for SLURM to stop it. It records **nothing**: the job has not ended, so `ox`
still sees it as queued, with the inputs recorded by its first execution, the
outputs and checkpoints the earlier ones wrote, and one log — the directives
carry `--open-mode=append`. A requeue SLURM refuses is a failure, and the log
says which call failed.

Unfinished, with no attempt left, the job fails whatever the command's exit
code, and the log says
`ox: time limit reached, 10 attempts of 10 used`.

A command no program of which handles SIGUSR1 is **stopped** by it, and starts
again from its last checkpoint. That is the documented default, not an error.
When one program of the command has decided what to do with the signal, only
the programs that have decided are told, and the command keeps running.

Four more things to know:

- **The notice may come up to a minute early.** SLURM checks every 30 s and
  sends it once `notice + 30 s` of the limit is left, so a notice of five
  minutes can arrive five and a half or six minutes before the end.
- **A program still working at the limit is stopped and resumed all the same**,
  from its last checkpoint. It has `KillWait` seconds after `SIGTERM` to write
  one, 30 unless the site changed it, and what it computed since the last one is
  lost: make `notice` longer than a checkpoint takes to write.
- **A cancelled job is not resumed.** `scancel` sends the same SIGTERM as the
  time limit, so the script asks the controller why the job is stopping: only
  `Reason=TimeLimit` in the answer of `scontrol show job` leads to another
  execution, and a job stopped for any other reason records its end like any
  other. A limit changed with `scontrol update` while the job runs is followed.
  If the controller does not answer, the script compares the clock with the end
  time SLURM gave the job when it started, which it does from 23.02 on.
- **A SIGUSR1 sent by hand is a request for a checkpoint, not the notice.**
  `scancel --batch --signal=USR1` hours before the limit reaches the program as
  the notice does, but the job is not resumed on it: a SIGUSR1 counts as the
  notice only when the controller puts the end of the job less than `notice`
  plus 90 seconds away. An ordinary failure after such a signal is a failure.

Two things `resume` does not do: it is not retries of an ordinary failure (one
before the notice fails at once, as always), and it chooses no checkpoint
format. It works inside a job array: a task asks for its next execution by its
own name, `<array>_<index>`, since one task of every array has `SLURM_JOB_ID`
equal to the array's own number, and requeueing that number would restart every
task (#75).

### What a resumed job looks like from outside

Before the run, `ox plan` and `ox run --dry-run` give the worst case of every
rule that resumes — every attempt taken, each using its whole time limit:

```text
  1. [train-s01] rule=train -> [results/s01.ckpt]
     resume: up to 10 × 20:00:00, 200 h per job (1600 GPU h)
```

During the run, `ox status` shows the job as queued or running, never failed,
with the last execution that started: `running … attempt 2`, or `queued as SLURM
job 4242, after attempt 1` while the job waits to run again. `ox status --json
--units` gives the same number as `attempt`. The job writes it to its staging
directory at its first line, and gives it to the command as `OX_ATTEMPT`.

After the run, `ox history --run-id <run> --json` reports how many `executions`
the job had, and its times and hours are those of all of them: `ox` asks
accounting for every execution of a job (`sacct --duplicates`) and adds up the
elapsed and CPU time. That holds for any job SLURM ran again, after a node
failure or a preemption as well as after a time limit. The allocated counts and
the node are those of the last execution that ran. `executions` is `null` when
neither accounting nor the job itself said, and through `slurmrestd` the hours
are unknown, because that endpoint reports no allocation.

## Shared Filesystem Constraint

Job scripts, inputs and outputs must live on a filesystem visible to both the
submitting node and the compute nodes. `state.db` lives in `.oxymake/` beside
the project, wherever that is — a local disk or the shared filesystem itself:

```mermaid
flowchart LR
    subgraph "Login / Submit Node"
        OX["ox run<br/>--executor slurm"]
    end

    subgraph "Shared Filesystem<br/>(NFS / Lustre / GPFS)"
        WS["workspace/<br/><i>rollback journal here</i><br/>.oxymake/state.db<br/>+ inputs + outputs"]
        STAGE["staging_dir/<br/><i>scripts, logs, records</i>"]
    end

    subgraph "Compute Nodes"
        C1["c1: slurmd"]
        C2["c2: slurmd"]
    end

    OX --> WS
    OX -->|"write scripts"| STAGE
    STAGE -->|"read scripts"| C1
    STAGE -->|"read scripts"| C2
    C1 -->|"read/write"| WS
    C2 -->|"read/write"| WS

    style WS fill:#fcc,stroke:#333
    style STAGE fill:#cfc,stroke:#333
```

**Critical constraint**: `state.db` needs file locks that reach every host
that opens it. It uses SQLite's write-ahead log on a local disk and a rollback
journal on a network filesystem (NFS, Lustre, GPFS), where the log's shared
memory does not exist between hosts. A mount that serves no lock at all makes
the databases fail to open, with a message naming the filesystem and what to
ask the site for: a SLURM run stops there, a local run warns and carries on
without cache or history. Compute nodes never access `state.db` — they only
read sbatch scripts and read/write data files.

**This concerns the whole workspace, not just the database.** `.oxymake/` is
created in the working directory and cannot be relocated — there is no flag,
config key, or environment variable for it — and a rule's inputs and outputs
are resolved against that same directory. So the database cannot be kept on
local disk while the project tree sits on shared storage: the workspace is
wherever the project is, and the compute nodes must be able to reach it. On a
cluster where `$HOME` is the only path visible to compute nodes and is itself
NFS, that is the supported arrangement as long as the mount serves file locks
between the login nodes ([#71](https://github.com/noogram/oxymake/issues/71));
`ox` does not promise more than it can read from the mount options, and
nothing has been measured on NFS.

`staging_dir` defaults to `.oxymake/runs` inside the project, so by default it
inherits that constraint. Point it at a path the compute nodes can read if the
project tree is not one.


## Configuration

Configure the SLURM executor under `[executor.slurm]` in `Oxymakefile.toml`:

```toml
[executor.slurm]
partition = "gpu"
account = "my-lab"
qos = "high"
staging_dir = "$SCRATCH/oxymake"
extra_flags = ["--mail-type=FAIL", "--mail-user=user@lab.edu"]
```

| Setting | Default | Description |
|---------|---------|-------------|
| `partition` | cluster default | SLURM partition (`--partition`) |
| `account` | none | Account for resource accounting (`--account`) |
| `qos` | none | Quality of Service (`--qos`) |
| `staging_dir` | `.oxymake/runs` | Where job directories go; must be readable by the compute nodes |
| `extra_flags` | `[]` | Additional `#SBATCH` flags. An entry is read as `sbatch` reads the line — words, then options in any spelling (`-C x`, `--constraint=x`), several per entry if you like — and it is configuration, so a rule overrides whichever options of the [resource table](#resource-mapping) it names. Any other option still reaches the script as written |
| `omit_flags` | `[]` | SLURM options never sent, on either path; long names only, as in `["--mem"]` |
| `api_url` | none | `slurmrestd` URL; setting it selects REST mode |
| `token_cmd` | none | Command whose standard output is the JWT for `slurmrestd`, for the address this file names |
| `poll_interval` | `30` | Seconds between two questions to SLURM, 1 to 86 400 |
| `job_array.enabled` | `true` | Whether a sweep of one rule is submitted as one [job array](#job-arrays) |
| `job_array.max_concurrent` | none | How many tasks of one array may run at once (the `%<n>` of `--array`); at least 1. A sweep cut into several arrays may run that many for each |

`ox run --partition`, `--account`, `--qos` and `--slurm-api` override the file.

`omit_flags` is for a site that refuses an option a workflow declares. Each
entry is one long option name with no value; anything else is an error when the
file is read. Dropping an option this way is silent, and `--dry-run` does not
show it — the rule keeps the value for a local run and for
`--resource-budget`.

`staging_dir` is expanded before use: a leading `~`, and each `$NAME` or
`${NAME}`, is replaced by its value in the environment. **A variable that is
not set is an error**, reported before anything is submitted. A relative path is
taken relative to the project directory, an absolute one as given, so both of
these are valid:

```toml
staging_dir = "runs"                   # <project>/runs
staging_dir = "$WORK/oxymake-staging"  # as $WORK says
```

Those keys are the whole surface. `mode` is parsed and dropped — `api_url`
alone selects REST mode, with or without it. `max_submit`, `poll_interval_min`
and `poll_interval_max` are **not read**, and each now says what replaces it:
a workflow in format 1 is warned, and format 2 refuses the key by the name of
its replacement. `max_submit` became `[executor.slurm.job_array]
max_concurrent`, which caps the tasks of one array rather than the submissions
of a run; `poll_interval_min` and `poll_interval_max` became `poll_interval`.
Nothing else caps how many jobs OxyMake submits at once beyond the site's own
limit.

`poll_interval` is a whole number of seconds, between 1 and 86 400; anything
else is an error when the file is read. It is the shortest time between two questions one
`ox` process asks SLURM — for `--follow` and for a mixed run alike — and the
time grows to four times it while no job changes state.


## Switching to a Real Cluster

### Grid'5000

```toml
[executor.slurm]
partition = "default"
staging_dir = "/home/$USER/oxymake-staging"
extra_flags = ["--reservation=my-reservation"]
```

```bash
# On a Grid'5000 frontend:
oarsub -I -t deploy -l nodes=4,walltime=2:00:00
# Then inside the reservation:
ox run --executor slurm
```

### IDRIS (Jean Zay)

Jean Zay charges GPU and CPU work to different accounts (`<project>@h100`,
`<project>@cpu`) and selects the GPU generation with a feature, so the accounts
and constraints belong on the rules; the configuration holds what every job
shares. The site also refuses `--mem`, `--mem-per-cpu` and `--mem-per-gpu` —
memory follows the cores there — so `omit_flags` drops them while the rules keep
their memory for a local run and for `--resource-budget`. One H100 comes with
24 cores, and the site documents `--gres`, so a rule asks for `gres = "gpu:1"`
alongside `cpu = 24`. The `-dev` QoS take ten submitted jobs at most, which a
graph of any size exceeds: the configuration holds `qos_cpu-t3`, and a rule
names a `-dev` QoS when it wants one.

```toml
[executor.slurm]
account = "abc@cpu"
qos = "qos_cpu-t3"
staging_dir = "$WORK/oxymake-staging"
omit_flags = ["--mem", "--mem-per-cpu"]

[rule.prepare]
output = ["data/features.parquet"]
resources = { cpu = 10, mem = "40G", time = "1:00:00", hint = "nomultithread" }
shell = "python prepare.py"

[rule.train]
input = ["data/features.parquet"]
output = ["model/weights.pt"]
resources = { cpu = 24, gres = "gpu:1", time = "4:00:00", constraint = "h100", account = "abc@h100", qos = "qos_gpu_h100-t3", hint = "nomultithread" }
shell = "python train.py"

# Several processes on one GPU, through CUDA MPS. IDRIS requires the node to be
# reserved exclusively for it, next to the `mps` feature:
# <http://www.idris.fr/docs/jean-zay/slurm/exec_batch_cuda_mps>. The whole node
# is then charged, so only the rule that needs MPS asks for it.
[rule.sweep]
input = ["data/features.parquet"]
output = ["sweep/scores.csv"]
resources = { cpu = 24, gres = "gpu:1", time = "2:00:00", constraint = "h100&mps", account = "abc@h100", exclusive = true }
shell = "python sweep.py"
```

```bash
module load python/3.11 cuda/12.1
ox run --executor slurm
```

### GCP + Slurm-GCP

```toml
[profile.gcloud]
executor = "slurm"
partition = "batch"
account = "default"
jobs = 100
```

```bash
ox run --profile gcloud
```

Google Cloud's [HPC Toolkit](https://cloud.google.com/hpc-toolkit/docs/slurm)
deploys a SLURM cluster with autoscaling — nodes spin up on demand when jobs
enter the queue and spin down when idle. The Filestore NFS mount provides the
shared filesystem the SLURM executor needs.

For a full setup guide including cluster provisioning, SSH tunneling, and cost
control, see the [Cloud HPC cookbook](../cookbook/gcloud-hpc.md), which works a
Google Cloud cluster as one concrete example.


## Docker test cluster

`tests/slurm-docker/` brings up a two-node cluster (`slurmctld`, `slurmdbd`
with MariaDB, `slurmrestd`, compute nodes `c1` and `c2`) sharing a `/work`
volume, for local testing and CI:

```bash
just -f infra/setup/slurm-docker/justfile slurm-up      # start and wait
just -f infra/setup/slurm-docker/justfile slurm-status  # nodes, partitions, queue
```

The recipes wrap `docker compose -f tests/slurm-docker/docker-compose.yml`;
`just -f infra/setup/slurm-docker/justfile --list` shows them all.

| Port | Service |
|------|---------|
| 6817 | `slurmctld` |
| 6819 | `slurmdbd` |
| 6820 | `slurmrestd` |
| 3306 | `mysql` (slurmdbd backend) |

`slurm.conf` configures `select/cons_tres` with `CR_Core` (each job gets the
cores it asks for), `sched/backfill`, and full accounting through `slurmdbd`,
so `sacct` behaves as it does on a real site. JWT authentication is set up
automatically: `slurmctld` generates the key at startup and shares it through a
volume with `slurmdbd` and `slurmrestd`. Get a token with
`docker exec slurmctld scontrol token lifespan=3600`.

Run the lifecycle demo with `demo-slurm` from the same justfile, and tear the
cluster down with `slurm-down`.

Stub `sbatch`, `sacct`, `squeue`, `scancel` and `sinfo` scripts live in
`tests/mock-slurm/` for tests that need no cluster at all. They are stubs, not
SLURM. `tests/slurm-ci/` is the opposite: it runs `ox` against a real SLURM on
every pull request that touches the backend. For a site of your own,
[Validate on a Real Cluster](../cookbook/slurm-validation.md) gives the
procedure.


## Common Pitfalls

| Pitfall | Solution |
|---------|----------|
| **A second run while jobs are queued** | Nothing is resubmitted; but a changed rule or input makes `ox run` stop. Cancel the job or wait for it. |
| **Two `ox run --executor slurm` at once** | The second waits for the first to finish submitting, then adopts its jobs. A SLURM run and a *local* run started together do not see each other. |
| **SLURM unreachable with jobs in flight** | Every executor refuses, so nothing writes the outputs twice. Run again when SLURM answers; `ox clean --state-only --force` forgets the jobs for good. |
| **Expecting `ox plan` to know the queue** | `ox plan` and `ox run --dry-run` never ask SLURM. Use `ox status`. |
| **state.db on a shared filesystem** | Supported: the databases take a rollback journal there, and `ox run` says so. A mount with no file locks makes them fail to open, naming what to ask the site for — a SLURM run stops, a local run goes on without cache or history; one whose locks stop at the node warns, so use a single login node ([#71](https://github.com/noogram/oxymake/issues/71)). |
| **`staging_dir` the compute nodes cannot read** | The default is inside the project; point it elsewhere if the project is not shared. |
| **An unset variable in `staging_dir`** | `$VAR` is expanded and an unset name is an error before submission — not a directory named `$VAR`. |
| **The tool of an environment is not on the node** | `ox` does not load modules: load the one that provides `uv`, `conda`, `apptainer` or `nix` in the shell that runs `ox run`, which `sbatch` propagates. With `slurmrestd`, name what the module sets in the rule's `env`. |
| **An image named by a URI, or a `docker` environment** | Refused before submission. Pull the image to a `.sif` file and name the file; on SLURM use `apptainer`, not `docker`. |
| **Rewriting an input with the same size and time** | A job's record compares size and modification time, so such a change is invisible to it. |
| **Job name too long** | Truncated automatically to 255 bytes. |
| **mem + mem_per_cpu conflict** | OxyMake validates mutual exclusion at submission time with a clear error. |

What is missing rather than easy to get wrong is listed under
[Known limits](#known-limits).


## SLURM vs Ray: When to Use Which

| Dimension | SLURM | Ray |
|-----------|-------|-----|
| **Target** | HPC clusters (static allocation) | Cloud/elastic clusters |
| **Submission** | `sbatch` (CLI) or `slurmrestd` (REST) | Ray Jobs API (HTTP) |
| **Scheduling** | Fair-share + backfill + QOS | First-come + autoscaler |
| **GPU support** | GRES (`--gres=gpu:2`) | First-class (`num_gpus=0.5`) |
| **Data passing** | Shared filesystem only | Object store (zero-copy) |
| **Latency** | 1–5s per submission | ~100ms per submission |
| **Multi-user** | Fair-share, preemption, QOS | Single-tenant by default |
| **Best for** | Batch HPC, multi-user clusters, GPU scheduling | ML pipelines, interactive, cloud-native |

**Rule of thumb**: use SLURM when you have a shared HPC cluster with existing
SLURM infrastructure. Use Ray when you need elastic scaling, fast job
turnaround, or in-memory data passing between tasks.

Compared with Snakemake, which also submits to SLURM: Snakemake manages the DAG
from a long-running process and submits jobs one at a time as dependencies
complete, keyed on file timestamps. OxyMake submits the whole dependency chain
up front with `--dependency=afterok`, so SLURM sees the full picture and can
backfill more aggressively, and keys the cache on content hashes.


## Peak memory and node in run history

An end recorded from `sacct` carries the maximum `MaxRSS` across the job's
steps — not their sum — together with the elapsed time and the node. These
reach `ox history` for completed jobs, whether the run was followed or
reconciled later by `ox status` or by the next `ox run`. A zero or missing
`MaxRSS` means accounting supplied no usable observation; `ox history` shows
`-` (`null` in JSON). A measurement appears in whole MiB rounded up. Failed
jobs and cancellations record no memory, and neither the `squeue` fallback nor
the REST backend supplies any.

See [history](../reference/commands.md#ox-history) for attempt semantics and
its rounding difference from benchmark TSV. Mock SLURM commands cover
persistence; verification on a live cluster remains with a cluster operator
([#69](https://github.com/noogram/oxymake/issues/69)).


## Allocated hours in run history

A compute centre bills in GPU hours and CPU hours, so history records what
SLURM allocated to each job and how long the allocation was held. `sacct` is
asked for `AllocTRES` and `TotalCPU` beside the columns above, and the
allocation row gives three figures per job:

| Figure | Source | Meaning |
|---|---|---|
| `gpu_hours` | `gres/gpu` | GPUs of every type together, times the elapsed time |
| `cpu_hours` | `cpu` | CPUs **in the unit the site counts**, times the elapsed time |
| `billing_hours` | `billing` | the site's own charging unit, times the elapsed time |

`cpu` counts hardware threads on a site with simultaneous multithreading and
cores on a site without: one core with `--hint=nomultithread` appears as
`cpu=2` on a site whose nodes have two threads per core. OxyMake cannot know a
site's ratio, so it reports the count as it is given and calls it CPU hours.
`billing=` is what the site actually charges — one for one core and one for
one GPU on such a site — and is reported next to the other two for that
reason. **A site's own accounting remains the reference**: exclusive nodes,
billing weights and reservations are decided there, not here.

`gres/gpu:<type>=N` is the same GPU as `gres/gpu=N`, counted by type; the two
are never added together, and a site that prints only types has its types
summed. A job allocated no GPU has `gpu_hours` zero, which is a measurement.

**What is not known.** A figure accounting does not report is `null`, never
zero. That is the case for a job read only from the queue (`squeue`, on a
cluster with no `slurmdbd`, or a job too recent for accounting) and for one
submitted through `slurmrestd`, whose job endpoint reports neither the elapsed
time nor the allocation. `ox history --json` counts those jobs in
`hours_unknown` for the run. A mixed run — one where a rule sets
`executor = "local"` — records the allocation of a SLURM job from the same
accounting its end was read from, so such a job counts in `hours_unknown` only
when accounting did not report it. Its local jobs are not counted at all: they
were never with the scheduler.

**Which jobs count.** Every job that ended, whatever its outcome: a job its
time limit cut short, or one `ox cancel` stopped, held its allocation and used
its hours. A job served from the cache used nothing in the run that found it
cached and is left out, and a job a later run adopted is counted once, in the
run that recorded its end. Because a cancellation is terminal at once, nothing
would otherwise ask SLURM about such a job again: the next `ox status`,
`ox cancel` or `ox run` reads its accounting one more time, fills in its node
and its hours, and leaves its recorded state alone. Accounting lags `scancel`
by a few seconds, which is why `ox cancel` does not wait for it. That second
reading is bounded: it goes through `sacct` only, and stops thirty days after
the cancellation, so a site whose accounting never answers is not asked at
every command for ever.


## Stopping remote follow

With `--follow`, the first Ctrl+C or `SIGTERM` stops the client promptly with
exit code `130`. It does **not** cancel submitted SLURM allocations — that is
the point of a detachable run. Use `ox status` to check them, `ox run` again to
resume, and `ox cancel` to cancel them. Three consecutive poll rounds with
errors end follow with exit code `1`, naming the REST endpoint (or local
`sacct`/`squeue` scheduler access) and the last error. An error-free round
resets the counter. Both stopped outcomes report last known counts without
claiming the run completed. See [remote follow](../reference/commands.md#ox-run).


## Further Reading

- [Executors](./executors.md) -- all available executors and configuration
- [Execution Modes](./execution-modes.md) -- shell, run, script, call
- [The Three Graphs](./three-graphs.md) -- RuleGraph, JobGraph, ExecGraph
- [OxyMake × Ray Deep Dive](./ray-integration.md) -- the Ray executor
- [Content-Addressable Cache](./cache.md) -- how cache keys work
