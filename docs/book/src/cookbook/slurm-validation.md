# Validate on a Real Cluster

The SLURM executor is exercised on every pull request against a real
controller, a real `slurmd` and a real accounting database — SLURM **25.11**,
from the Ubuntu 26.04 packages, in `.github/workflows/slurm.yml`. That is one
cluster, configured one way. This page is how you check the same properties on
yours before you trust a long run to it.

It is written for the shortest test queue of a site: five jobs, a few minutes
of one node, nothing downloaded on a compute node.

**Run once on:** _(to be filled in — cluster, SLURM version, date)_


## What you need

- `ox` on the login node, and a `staging_dir` the compute nodes can read and
  write (the default, `<project>/.oxymake/runs`, is right whenever the project
  itself is on the shared filesystem).
- The name of a partition whose queue is short, your account, and one node
  feature you can constrain on. Replace `PART`, `ACCT` and `FEAT` below; if
  your site has no feature worth naming, drop the `extra_flags` line and skip
  step 6.
- `sacct` must answer. Without accounting, `ox` cannot tell a job that ended
  from one the controller has forgotten, and nothing below is meaningful.


## The workflow

Put this in an empty directory on the shared filesystem. Every command runs in
that directory.

```toml
# Oxymakefile.toml
ox_version = "0.1"

[executor.slurm]
partition = "PART"
account = "ACCT"
extra_flags = ["--constraint=FEAT"]

[config]
samples = ["a", "b", "c", "d"]

# Four jobs that outlast one ox invocation, so the run can be left and resumed.
[rule.gen]
output = ["data/{sample}.csv"]
wildcard_constraints = { sample = "a|b|c|d" }
resources = { cpus = 1, mem_mb = 256, time = "0:05:00" }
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
```


## The commands

### 1. Submit and walk away

```bash
ox run sum.txt --executor slurm
squeue -u "$USER"
```

`ox run` returns as soon as the five jobs are submitted; no `ox` process stays
behind. `squeue` lists five jobs, `sum.txt` pending on a dependency. Close the
terminal if you like.

### 2. Read the states back

```bash
ox status --json --units | jq '.jobs, [.units[] | {rule, state, submission_id, node}]'
```

Each unit carries the SLURM job id under `submission_id` and a `state` that is
what SLURM says about that id: `pending` while queued, `running` once started,
`completed` when it has ended well. Check two or three against
`sacct -X -j <submission_id> -o State`. They must agree. This is the step that
fails if `staging_dir` is not visible from the compute nodes: `ox` then reports
jobs it cannot read the record of.

### 3. Run again, twice

```bash
ox run sum.txt --executor slurm      # while jobs are still queued or running
sacct -X -S today -o JobIDRaw,JobName,State | wc -l
```

Nothing is submitted a second time; the line count does not change. Then, once
`squeue -u "$USER"` is empty:

```bash
ox run sum.txt --executor slurm      # after everything has ended
ox status --json | jq '.jobs'
ox history --json | head -1 | jq '{run_id, completed_at, total_jobs, succeeded, failed}'
```

Every unit is a cache hit (`cached` equals `total`), nothing reaches the queue,
and the run is closed: `completed_at` is set, `succeeded` is 5, `failed` is 0.
If `completed_at` is null, the run was never closed and the next `ox run` will
not know what it owns.

### 4. A failing job and its dependents

```bash
ox run after.txt --executor slurm
# wait for the queue to drain
sacct -X -S today -o JobIDRaw,JobName,State,ExitCode | grep -E 'boom|after'
ox logs --rule boom
```

`boom` is `FAILED` with exit code 3. `after_boom` is `CANCELLED`, cancelled by
SLURM itself, not by `ox`: `scontrol show job <id>` says
`Reason=DependencyNeverSatisfied`. `ox logs --rule boom` prints the line the
job wrote before it failed — which is how you check that the compute nodes
write their output where `ox` looks for it.

```bash
ox run after.txt --executor slurm
```

Exactly two jobs are submitted: the one that failed and its dependent. If more
appear, the cache did not keep what SLURM completed.

### 5. A time limit

```bash
ox run slow.txt --executor slurm
# about ninety seconds later
sacct -X -S today -o JobIDRaw,JobName,State,Elapsed | grep slow
ox status --json --units | jq '[.units[] | {rule, state}]'
```

SLURM reports `TIMEOUT`; `ox status` reports the unit `failed`. On the CI
cluster a one-minute limit was enforced after 81 seconds of wall clock, which
is the margin to allow at a site with a `KillWait` of its own.

### 6. The account, the partition and the constraint

```bash
sacct -X -S today -o JobIDRaw,JobName,Account,Partition,Constraints | grep ox_gen
```

`Account`, `Partition` and `Constraints` are what the Oxymakefile asked for —
not your defaults. Use an account and a partition that are **not** your
defaults for this check; otherwise it passes whether or not `ox` passed the
flags on. Constraints travel through `extra_flags`, so this is also the check
that `extra_flags` reaches `sbatch`.

### 7. Cancellation

```bash
ox run sum.txt --executor slurm --forcerun gen
# once ox status shows one running unit and one pending unit
ox cancel <running job id> <pending job id>
sacct -X -S today -o JobIDRaw,State | tail -5
```

Both are `CANCELLED`; a real `sacct` spells it `CANCELLED by <uid>`. `ox
cancel` calls `scancel` before it touches its own state, so if `scancel` fails
the command fails and nothing is recorded as cancelled.

### 8. Clean up

```bash
ox cancel --all
rm -rf .oxymake data *.txt
```


## If a step fails

| What you see | Where to look |
|---|---|
| `ox status` reports `orphaned` units | `staging_dir` is not readable from the compute nodes, or `sacct` does not answer for them. |
| The second `ox run` submits again | Accounting has forgotten the jobs already (a short `MinJobAge` with no `slurmdbd`), so `ox` cannot tell they ran. |
| A cached job runs again on the next `ox run` | Its tracked inputs or outputs changed; `ox explain <target>` names which. On Lustre, whole-second timestamps are expected and allowed for. |
| The run never closes | Some unit is still `pending` or `running` for `ox`: a job SLURM dropped without an accounting record. `ox status` records the end once it can read one. |
| A containerised rule is never cached | `docker`, `apptainer`, `nix` and `uv` environments are not applied by SLURM job scripts, and such jobs are deliberately not cached. Put the `apptainer exec …` call in the rule command. |


## What this does not cover

- Job arrays whose tasks fail one by one ([#75](https://github.com/noogram/oxymake/issues/75)) and jobs that requeue themselves ([#72](https://github.com/noogram/oxymake/issues/72)).
- `slurmrestd` submissions carry none of a rule's CPU, memory or time
  ([#70](https://github.com/noogram/oxymake/issues/70)): with `--slurm-api`, a
  job gets the partition's defaults. Steps 5 and 6 above assume `sbatch`.
  If you do try `--slurm-api`, note that `token_cmd`'s output becomes the
  `X-SLURM-USER-TOKEN` header as it stands, while `scontrol token` prints
  `SLURM_JWT=<token>`: write
  `token_cmd = "scontrol token lifespan=3600 | sed 's/^SLURM_JWT=//'"`, or put
  the bare token in `SLURM_JWT` and leave `token_cmd` out.
- Enforced cgroup limits. The CI cluster runs without cgroups, so a rule's
  `mem_mb` is recorded and scheduled on, never enforced there.
