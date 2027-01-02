# Materialization Policy

Each output of a rule may carry a `materialize` value, which says whether the
output has to be written to disk. It is meant for `call` rules: a `shell`,
`run` or `script` rule writes its own files, whatever the value.

```toml
[rule.compute_features]
input = [{ path = "data/{sample}.parquet", format = "parquet" }]
output = [{ path = "features/{sample}.parquet", format = "parquet", materialize = "always" }]
call = "pipeline.features:compute_features"
lang = "python"
```

The value belongs to the output, not to the rule, and no `ox run` option
overrides it.

## Use `always`

`always` is the default, and the only value that does what its name says today.

| Value | Intended meaning | Local executor | Ray executor |
|-------|------------------|----------------|--------------|
| `always` (default) | Write the output to disk | Written | Written |
| `auto` | Write it only if a later job needs a file | Same as `always` | **Not written** |
| `never` | Never write it | Same as `always` | **Not written** |
| `final` | Write it only if no other job reads it | Same as `always` | **Not written** |

- **Local executor.** The four values give the same result: every output is
  written and cached. Nothing is saved ([#106](https://github.com/noogram/oxymake/issues/106)).
  A `never` output costs memory as well: the scheduler keeps a copy of it until
  the end of the run ([#120](https://github.com/noogram/oxymake/issues/120)).
- **Ray executor.** An output that is not `always` is put in the object store,
  but its reference is not passed on. A rule that reads it fails with
  `FileNotFoundError`. If no rule reads it, the job is reported as completed
  and the file does not exist ([#105](https://github.com/noogram/oxymake/issues/105)).
- **SLURM executor.** It refuses `call` rules, and the other modes write their
  own files.

## Next Steps

- [Execution Modes](./execution-modes.md) -- the four ways rules execute
- [Cache](./cache.md) -- what makes a result reusable
