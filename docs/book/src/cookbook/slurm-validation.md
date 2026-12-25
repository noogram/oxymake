# Validate on a Real Cluster

Every night, and on every pull request that touches the SLURM executor, `ox`
runs against a real controller, a real `slurmd` and a real accounting database:
SLURM **25.11**, from the Ubuntu 26.04 packages, in
`.github/workflows/slurm.yml`. Those are two small clusters, which differ only in
how SLURM tracks the processes of a job. This page is how you check the same
properties on yours before you trust a long run to it.

It is written for the shortest test queue of a site: five jobs, a few minutes
of one node, nothing downloaded on a compute node.

**Run on:** Jean Zay (IDRIS), SLURM 25.11.8, 2026-12-24, in the `qos_cpu-dev`
queue, without the constraint of step 6. Two defects of `ox` came out of it: a
job that `ox cancel` could not find, and a failed job without its node. Both are
fixed, step 7 was run again after the fix, and the CI suite now checks them.

On 2026-12-25, in the same queue, a training started by a script and piped into
`gzip` resumed after its time limit, and a sweep of four points followed it in
two paired arrays. A third defect came out of it: `gzip` was stopped together
with the training it was reading. It is fixed, the training was run again after
the fix, and the CI suite checks it.


## What you need

- `ox` on the login node, and a `staging_dir` the compute nodes can read and
  write (the default, `<project>/.oxymake/runs`, is right whenever the project
  itself is on the shared filesystem).
- The name of a partition whose queue is short, your account, and one node
  feature you can constrain on. Replace `PART`, `ACCT` and `FEAT` below; if
  your site has no feature worth naming, drop the `constraint` key and skip
  that part of step 6.
- Some sites refuse `--mem` and give memory with the cores; Jean Zay is one. There,
  add `omit_flags = ["--mem"]` to `[executor.slurm]`, or every submission is
  rejected.
- `sacct` must answer. The controller forgets an ended job after a few minutes
  (`MinJobAge`), and accounting is where its state is read from then on.
- `jq`, for the commands below that read `ox status --json`.


## The workflow

Put this in an empty directory on the shared filesystem. Every command runs in
that directory.

```toml
# Oxymakefile.toml
format_version = "2"
ox_version = ">=0.10.0"

[executor.slurm]
partition = "PART"
account = "ACCT"

[config]
samples = ["a", "b", "c", "d"]

# Four jobs, one job array, that outlast one ox invocation, so the run can be
# left and resumed.
[rule.gen]
output = ["data/{sample}.csv"]
wildcard_constraints = { sample = "a|b|c|d" }
resources = { cpus = 1, mem_mb = 256, time = "0:05:00", constraint = "FEAT" }
shell = """
mkdir -p data
sleep 60
echo "{sample}" > {output}
"""

[rule.sum]
input = ["data/{sample}.csv"]
output = ["sum.txt"]
expand = "product"
resources = { cpus = 1, mem_mb = 256, time = "0:05:00" }
shell = """
cat {input} > {output}
"""

# For step 4. Not reached by sum.txt.
[rule.boom]
output = ["boom.txt"]
resources = { cpus = 1, mem_mb = 256, time = "0:05:00" }
shell = """
echo "this line must appear in ox logs"
exit 3
"""

[rule.after_boom]
input = ["boom.txt"]
output = ["after.txt"]
resources = { cpus = 1, mem_mb = 256, time = "0:05:00" }
shell = """
cp {input} {output}
"""

# For step 5. One minute is the shortest limit SLURM enforces.
[rule.slow]
output = ["slow.txt"]
resources = { cpus = 1, mem_mb = 256, time = "0:01:00" }
shell = """
sleep 180
echo done > {output}
"""

# For step 8. Told before its limit, it saves and stops; the next execution
# finds what it saved and finishes.
[rule.long]
output = ["long.txt"]
resources = { cpus = 1, mem_mb = 256, time = "0:03:00" }
resume = { attempts = 2, notice = "60s" }
shell = """
if [ -e long.state ]; then
  echo "finished by execution $OX_ATTEMPT" > {output}
  exit 0
fi
trap 'touch long.state; exit 1' USR1
while :; do sleep 1; done
"""
```


## The commands

### 1. Submit and walk away

```bash
ox run sum.txt --executor slurm
squeue -r -u "$USER"
```

`ox run` returns as soon as the five jobs are submitted; no `ox` process stays
behind. `squeue -r` lists five jobs: the four instances of `gen`, tasks
`<array>_0` to `<array>_3` of one array, and `sum` pending on a dependency.
Close the terminal if you like.

### 2. Read the states back

```bash
ox status --json --units |
  jq -r '.units[] | "\(.job_id) \(.state) \(.submission_id) \(.node)"'
```

Each unit carries its SLURM job id, `<array>_<index>` for a task, and a state that
is what SLURM says about that id: `pending` while queued, `running` once started,
`completed` when it has ended well. Compare two or three with `sacct -X -j <id>
-o State,NodeList`. Accounting has no row of its own for a task that has not
started.

### 3. Run again, twice

```bash
ox run sum.txt --executor slurm      # while jobs are still queued or running
```

The last line says `Submitted: 0 job(s) to slurm`: a job SLURM still has is not
submitted a second time, and one that has finished is taken from the cache.
Then, once `squeue -u "$USER"` is empty:

```bash
ox run sum.txt --executor slurm      # after everything has ended
sacct -X -S today -n -P -o JobName | grep '^ox_' | sort | uniq -c
ox history
```

`ox run` answers `Cache: 5 of 5 job(s) up-to-date, skipping.`, and `sacct` lists
`ox_gen` four times, once per task, and the job of `sum` once. In `ox history` no run is still `running`, and the
`OK` column adds up to 5 over the three runs: a job counts in the run that had
it when it ended, and the last run found everything in the cache.

### 4. A failing job and its dependents

```bash
ox run after.txt --executor slurm
# wait for the queue to drain
ox status --json --units | jq -r '.units[] | "\(.rule) \(.state) \(.submission_id)"'
ox logs --failed
```

`boom` is `failed` and `after_boom` is `cancelled`: SLURM itself cancels a job
whose dependency can no longer be satisfied. `sacct -X -j <id>,<id> -o
JobIDRaw,State,ExitCode` agrees, with exit code `3:0` for the first. Give it the
job ids: without `-j`, `sacct` leaves out a job that never became eligible to
run, such as this dependent.

`ox logs --failed` prints the line the job wrote before it failed. This is how
you check that the compute nodes write their output where `ox` looks for it.

```bash
ox run after.txt --executor slurm
```

`Submitted: 2 job(s) to slurm`: the one that failed and its dependent.

### 5. A time limit

```bash
ox run slow.txt --executor slurm
# about ninety seconds later
sacct -X -S today -o JobIDRaw,JobName,State,Elapsed | grep slow
ox status --json --units | jq '[.units[] | {rule, state}]'
```

SLURM reports `TIMEOUT`; `ox status` reports the unit `failed`. SLURM checks
limits at intervals and then waits `KillWait`: on the CI cluster a one-minute
limit took 80 to 85 seconds to be enforced.

### 6. The account, the partition and the constraint

```bash
sacct -X -S today -o JobIDRaw,JobName,Account,Partition,Constraints | grep ox_gen
```

`Account`, `Partition` and `Constraints` are what the Oxymakefile asked for —
not your defaults. Use an account and a partition that are **not** your
defaults for this check; otherwise it passes whether or not `ox` passed the
flags on. The account and the partition come from `[executor.slurm]` and the
constraint from the rule: `sum`, which asks for none, shows none. `ox run
sum.txt --executor slurm --dry-run` prints the options of each job without
submitting anything.

### 7. Cancellation

```bash
ox run sum.txt --executor slurm --forcerun gen
# once a unit is running and another is pending
ox status --json --units | jq -r '.units[] | "\(.job_id) \(.state) \(.submission_id)"'
ox cancel <a running job> <a pending job>
sacct -X -j <their submission ids> -o JobIDRaw,State
```

`ox status` says `cancelled` for both, and `sacct` says `CANCELLED by <uid>` for the
one that was running. The other leaves no row: SLURM takes a task that has not
started out of its array, and `squeue -r` no longer lists it. `ox cancel` calls
`scancel` before it touches its own state, so if `scancel` fails the command
fails and nothing is recorded as cancelled.

### 8. A job that resumes after its time limit

```bash
ox run long.txt --executor slurm
# about three minutes later, and again two minutes after that
ox status --json --units | jq -r '.units[] | "\(.job_id) \(.state) \(.submission_id) \(.attempt)"'
# once the queue is empty
cat long.txt
sacct -X --duplicates -j <its submission id> -o JobIDRaw,State,Elapsed
```

SLURM tells the job between one and two minutes before its limit; the job saves,
stops and goes back to the queue under the same number. `ox status` says `pending`
with attempt 1, never `failed`, and SLURM starts the job again about two minutes
later. `long.txt` then says `finished by execution 2`, and accounting has two rows
for one job, `REQUEUED` and `COMPLETED`.

If the job fails instead and its log says that `scontrol requeue` failed, the site
does not let a job requeue itself: a rule cannot use `resume` there.

Then the same with a program that works until its limit, because each site decides
whom it tells at that moment. Shorten the trap of `long` to `touch long.state`,
delete `long.txt` and `long.state`, and run it again: SLURM stops the program at the
limit, the log says `asking SLURM to run this job again`, and `long.txt` ends up
with the same line.

### 9. Two login nodes at once

Skip this step if a project is only ever driven from one host. A lock file in
`.oxymake/` keeps two `ox run` from submitting the same jobs, and whether it
holds between two hosts depends on how the filesystem is mounted. `ox` reads
the mount options and warns when they keep locks on one node (`localflock`,
`nolock`, `local_lock`); this step checks the mount itself, warning or not.
Start both at the same second, from a directory with no history:

```bash
mkdir two-hosts && cp Oxymakefile.toml two-hosts/ && cd two-hosts
at=$(( $(date +%s) + 15 ))
go="cd $PWD; while [ \$(date +%s) -lt $at ]; do sleep 0.1; done; ox run sum.txt --executor slurm"
ssh -n <another login node> "bash -lc '$go'" > other.log 2>&1 &
bash -lc "$go" > here.log 2>&1; wait
grep -h -e Waiting -e Submitted here.log other.log
```

One of them says `Waiting for another 'ox' process to finish submitting to
SLURM…`, then `Submitted: 0 job(s) to slurm`; the other says `Submitted: 5
job(s) to slurm`. Two lines with `5` mean that the lock does not cross hosts:
cancel the ten jobs with `scancel`, and start `ox` from one login node only. A
`5` and a `0` without the `Waiting` line mean that the two did not overlap: run
the step again.

### 10. Clean up

```bash
ox cancel --all                      # and once in two-hosts/
rm -rf .oxymake data *.txt long.state two-hosts
```


## If a step fails

| What you see | Where to look |
|---|---|
| Every job fails at once, and `ox logs --failed` finds no log | The compute nodes cannot write to `staging_dir`, where SLURM creates the log. |
| `Warning: failed to read SLURM` | Neither `sacct` nor `squeue` answered. `ox status` then shows what it last recorded. |
| `ox status` says `failed` for a job `sacct -j` does not list | Accounting does not keep the job, and it was stopped before it could write its own record in `staging_dir`. |
| `warning: not caching job …` | A tracked input or output changed after the job recorded it, so the job runs again. On Lustre, timestamps without a fraction of a second are expected and allowed for. |
| `nothing was submitted: preparing …` | The environment a rule declares could not be made ready on the submitting host. The message names the rule, the environment and the command; run that command by hand to see the rest. |
| `nothing was submitted: rule … is not there on this host` | An `apptainer` image a rule names is not there. A compute node cannot fetch it, so it has to be pulled to a file first. |


## What this does not cover

- An array over the site's limit on submitted jobs, which counts every task.
- Enforced cgroup limits. The CI cluster sets none, so a rule's `mem_mb` is
  recorded and scheduled on, never enforced there.
