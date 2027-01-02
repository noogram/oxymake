# Materialization Policy

Each output of a rule may carry a `materialize` value, meant to say whether the
output has to be written to disk. It was aimed at `call` rules: a `shell`,
`run` or `script` rule writes its own files, whatever the value. Today every
executor writes every declared output, so no value saves a disk write.

```toml
[rule.compute_features]
input = [{ path = "data/{sample}.parquet", format = "parquet" }]
output = [{ path = "features/{sample}.parquet", format = "parquet", materialize = "always" }]
call = "pipeline.features:compute_features"
lang = "python"
```

The value belongs to the output, not to the rule, and no `ox run` option
overrides it.

## Every value writes the file

A declared output is written to disk and checked on every executor, whatever
its `materialize` says. The other three values are accepted, and each is
reported as saving no disk write.

| Value | Intended meaning | What every executor does |
|-------|------------------|--------------------------|
| `always` (default) | Write the output to disk | Written and checked |
| `auto` | Write it only if a later job needs a file | Written and checked; warned about |
| `never` | Never write it | Written and checked; warned about |
| `final` | Write it only if no other job reads it | Written and checked; warned about |

Nothing carries a value from one rule to the next except the declared file. A
`call` rule's wrapper writes what the function returns, with the output's codec,
over any file the function wrote there itself: a function that returns `None`
leaves `null` in a JSON output. A `shell`, `run` or `script` rule writes its own
files. A job whose declared output is missing at
the end fails, whatever the value. `ox run`, `ox plan`, `ox dag`, `ox lint`,
`ox explain` and `ox export` name each output whose value is not `always`:

```text
warning: Oxymakefile.toml: rule `one`: `materialize = "never"` on output
`mid.json` saves no disk write; the output is written to disk on every executor
```

The warning names the rule once, whatever the number of jobs the rule expands
to, and `ox lint --json` returns it in `warnings` rather than printing it.

Up to 0.11.0 a Ray `call` output that was not
`always` was put in Ray's object store and never written, while nothing passed
the reference on: a rule that read it failed with `FileNotFoundError`, and when
no rule read it the job was reported as completed without its output
([#105](https://github.com/noogram/oxymake/issues/105)). On the local executor
the four values always gave the same files
([#106](https://github.com/noogram/oxymake/issues/106)). SLURM refuses `call`
rules, and its other modes write their own files.

Passing a value through Ray's object store is not implemented. If you declared
`never` to save a disk write, nothing is saved: the file is written, and the
rule that reads it reads that file. Up to 0.11.0 a local run also read the
finished file back into memory and kept it there, which cost the size of the
output and saved no write
([#120](https://github.com/noogram/oxymake/issues/120)). Remove the value.

## Next Steps

- [Execution Modes](./execution-modes.md) -- the four ways rules execute
- [Cache](./cache.md) -- what makes a result reusable
