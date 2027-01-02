# Expression Language

An Oxymakefile has two small languages: conditions, which decide whether a job
exists, and `{placeholders}`, which are replaced in commands and paths. Neither
has loops or side effects.

## Conditions (`when`)

The `when` field of a rule is a table with an `op` key:

```toml
[config]
selected_seeds = ["1", "3"]

[rule.expensive_model]
output = ["results/{seed}_{model}.txt"]
shell = "train --seed {seed} --model {model} > {output}"
when = { op = "in", field = "seed", values = ["@selected_seeds"] }
```

It is evaluated for each combination of wildcards when the graph is planned. If
it is false the job does not exist; a target that only this job could produce is
then an error.

| `op` | Other keys | True when |
|------|------------|-----------|
| `eq`, `not_eq` | `field`, `value` | the wildcard `field` equals, or does not equal, `value` |
| `in`, `not_in` | `field`, `values` | the wildcard is, or is not, in the list |
| `regex` | `field`, `pattern` | the wildcard matches the regular expression |
| `config_eq` | `key`, `value` | the `[config]` value `key` equals `value` |
| `env_set` | `var` | the environment variable is set and not empty |
| `env_eq` | `var`, `value` | the environment variable equals `value` |
| `file_exists` | `path` | the file exists |
| `and`, `or` | `conditions` | all, or at least one, of the conditions are true |
| `not` | `condition` | the condition is false |

`field` is the bare name of a wildcard. Every value is a string: write
`values = ["1", "3"]`, not `[1, 3]`. In `in` and `not_in`, `"@name"` stands for
the strings of the `[config]` list `name`. There is no ordering comparison
(`<`, `>=`).

Conditions nest:

```toml
when = { op = "and", conditions = [
  { op = "in", field = "sample", values = ["@fast_samples"] },
  { op = "not", condition = { op = "eq", field = "model", value = "linear" } },
] }
```

### What a condition may name

A condition that names something that does not exist used to read as `false`
— or as `true` under `not_in` and `not_eq`. The rule then produced no job, or
applied to every job, and said nothing. Four mistakes are now found before
any evaluation, at every depth of `and`, `or` and `not`:

| Written | Refused because |
|---------|-----------------|
| `values = ["@typo"]` | the configuration of the run has no list `typo` |
| `values = [1, 3]` | an element is not a string |
| `field = "nosuch"` | no output pattern of the rule has a wildcard `nosuch` |
| `pattern = "["` | the regular expression does not compile |

`field` is judged against the wildcards of the rule's **output** patterns,
`{config.X}` substituted, plus the names of its `wildcard_constraints`: those
are the names the evaluation binds. A rule with no output is never chosen as
a producer, so its condition is never evaluated and its `field` is not judged.

The list is judged against the configuration the command will really use: the
`[config]` of the file, the `[config]` of every included file, the `set` of
the `--profile` in effect, then `--set`. A list `--set` provides is not a
mistake — but note that `--set name=a,b` defines a list while `--set name=a`
defines a scalar, which `"@name"` does not read.

`ox lint` judges the file on its own, so it also accepts a list that one of
the file's profiles sets; a list that only `--set` provides is refused there,
and an empty or default value under `[config]` repairs it. Commands that take
neither `--set` nor `--profile`, such as `ox explain`, `ox query`, `ox dag` and
`ox cancel`, may be reading the file of a run that had them: a missing list is
a warning there, under both schemas, and the condition reads as it does without
the list.

Otherwise, under `format_version = "2"` each of the four refuses the file, naming the
file, the rule, the key and the value, with the exit code and the `--json`
envelope of the other errors of that kind. Under schema 1 each is a warning
on stderr, printed once per command, and the evaluation is unchanged. A rule
written in a schema 1 included file keeps schema 1's answer even when the
root file is schema 2.

## Placeholders

| Placeholder | Replaced by |
|-------------|-------------|
| `{input}`, `{output}` | the paths, separated by spaces |
| `{input[N]}`, `{output[N]}` | the path number N, from 0 |
| `{input.NAME}`, `{output.NAME}` | the path with that name |
| `{NAME}`, `{wildcards.NAME}` | the value of a wildcard |
| `{params.NAME}` | a parameter of the rule |
| `{config.NAME}` | a `[config]` value |
| `{resources.NAME}`, `{threads}` | a declared resource |
| `{log}` | the `stdout` path of the rule's `log` table |

## String Interpolation

In `shell`, `run`, and `script` fields, `{braces}` perform string
interpolation:

```toml
shell = "python process.py --input {input} --output {output} --sample {wildcards.sample}"
```

> **Shell safety.** In a `shell` field, interpolation is raw text inserted
> into the command passed to the configured shell with `-c`; it is not shell
> escaped and `{input}`/`{output}` lists are space-joined. Never interpolate
> third-party file names, wildcard values, or configuration values into
> `shell` without validating them for the shell context. See
> [SECURITY.md](https://github.com/noogram/oxymake/blob/main/SECURITY.md#shell-interpolation-is-a-datacode-boundary).

Any other text in braces is left as it is, so Python dictionaries are written
with single braces. Double braces are not an escape: `{{` stays `{{`.

```toml
run = """
result = {"key": "value"}
"""
```

## Design Philosophy

These languages are intentionally not Turing-complete. Complex
configuration logic should happen outside the Oxymakefile:

```bash
ox run --set "cutoff=$(python choose_cutoff.py)"   # One [config] value
python gen_workflow.py > Oxymakefile.gen.toml      # Or a whole workflow
ox run -f Oxymakefile.gen.toml
```

This preserves static parseability: any tool can read an Oxymakefile without
executing code.

## Next Steps

- [Oxymakefile Format](./format.md) -- complete format reference
- [Rules and Wildcards](../concepts/rules-and-wildcards.md) -- wildcard patterns
- [Tags and Filtering](../concepts/tags.md) -- tag-based job selection
