# Tags and Filtering

Tags are key/value labels you attach to a rule. They travel with every
concrete job the rule produces, so you can group, filter and report on jobs
without touching the workflow structure.

## Assigning Tags

`tags` is a **table of string keys to string values** — not an array. An array
of strings is a parse error.

```toml
[rule.align]
input  = ["data/{sample}.fastq"]
output = ["aligned/{sample}.bam"]
shell  = "bwa mem ref.fa {input} | samtools sort > {output}"
tags   = { stage = "align", cost = "heavy" }

[rule.qc]
input  = ["aligned/{sample}.bam"]
output = ["qc/{sample}_report.html"]
shell  = "fastqc {input} -o qc/"
tags   = { stage = "qc", speed = "fast" }
```

Pick your own keys. `stage`, `speed`, `cost` and `owner` are common, but
nothing is reserved. Each job's resolved wildcard values are merged into its
tag map too, so a job of `align` above carries
`{ sample = "NA12878", stage = "align", cost = "heavy" }`.

## Where Tags Show Up

**In the plan.** `ox plan --json` carries each job's `tags` map, so a script or
agent can select jobs by tag before deciding what to do:

```bash
ox plan --json | jq '.jobs[] | select(.tags.stage == "align") | .job_id'
```

**Selecting jobs to cancel.** `ox cancel --where KEY=VALUE` cancels the
running and pending jobs that carry every tag given. It is repeatable, and it
narrows `--rule` and `--session` rather than replacing them:

```bash
ox cancel --where stage=align                 # every job of that stage
ox cancel --where stage=align --where cost=heavy
ox cancel --rule align --where sample=NA12878
```

The tags it reads are the ones `state.db` recorded for the run that executes
the job, so a job is selected on what was submitted, not on what the
Oxymakefile would build today: editing a tag, or starting a second `ox run`,
does not change the tags of a job that is running. A filter that matches
nothing cancels nothing and says so; one that is not `KEY=VALUE`, or whose key
is empty, stops the command before anything is cancelled. `--where` cannot be
combined with job names or `--all`, which select jobs of their own.

A job registered by an earlier release has no tags recorded. `--where`
cannot judge it: the job is left alone and named on stderr, so it can be
cancelled by name or with `--rule`. Where an older `ox` shares the same
`state.db`, a job it runs keeps the tags last recorded for it, if any.

What `--where` selects is which jobs the command cancels. A *running local*
job is stopped by signalling the `ox run` that owns it, and that run stops
every job it has in flight — so `ox run -j 2 a.txt b.txt` followed by
`ox cancel --where stage=align` cancels the one job asked for and ends the
run, `b` with it. This is the local interruption described under
[`ox cancel`](../reference/commands.md#ox-cancel) and is the same for
`--rule` and for job names. A job with SLURM is taken back by its own
`scancel`, so there the selection is exact; a job that has not started is
simply never started.

**Following jobs by tag.** `ox subscribe --where KEY=VALUE` streams the events
of the jobs that carry every tag given:

```bash
ox subscribe --replay --where stage=align
```

The tags travel in `job_planned`, which the scheduler emits for every job of
the run before any of them starts; each later event is matched through the job
its `job_id` names. Events without a `job_id` are dropped by a filter: those of
the run, of a gate waiting for approval, `root_cause_detected` and
`executor_message`. In the log of an earlier release `job_planned` has no tags;
the command then says that it cannot judge those jobs.

## What Tags Do Not Do

Tags are a **labelling and observation** mechanism, not a job selector for
execution. There is no `ox run --tag` or `ox run --exclude-tag`. To run a
subset of the workflow, use the mechanisms that do exist:

```bash
ox run results/report.txt      # explicit targets
ox run --rule align            # a single rule
ox run --until merge_vcf        # stop at a rule
ox run --omit-from qc           # skip a subtree
```

`ox status --group-by` accepts `rule` and `stage` (an alias for rule name); it
does not group by tag.

## Use Cases

- **Reporting**: post-process `ox plan --json` to count work per stage.
- **Downstream scheduling**: an agent reads tags to decide which executor or
  queue a job belongs to.

## Next Steps

- [The Three Graphs](./three-graphs.md) -- how the DAG is built and viewed
- [Execution Modes](./execution-modes.md) -- how jobs are executed
