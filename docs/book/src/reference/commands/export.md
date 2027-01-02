# ox export

Export an Oxymakefile to another workflow format.

## Usage

```bash
ox export <FORMAT> [OPTIONS]
```

## Formats

| Format | Description |
|--------|-------------|
| `snakemake` | Export to Snakemake format (Snakefile + config.yaml) |
| `wdl` | Export to WDL 1.0, or refuse |

## Options

| Flag | Description |
|------|-------------|
| `-f, --file <FILE>` | Path to the Oxymakefile (default: `Oxymakefile.toml`) |
| `-o, --output <FILE>` | Write output to a file instead of stdout |

## Examples

```bash
# Export to stdout
ox export snakemake

# Export to file
ox export snakemake -o Snakefile

# Export a specific Oxymakefile
ox export snakemake -f pipelines/Oxymakefile.toml -o Snakefile
```

## Bidirectional Translation

OxyMake translates Snakemake and WDL workflows in both directions:

- **Import**: `ox translate Snakefile` or `ox translate workflow.wdl`
- **Export**: `ox export snakemake` or `ox export wdl`

## What the WDL export writes, and when it refuses

`ox export wdl` writes WDL 1.0 that means the same workflow, or it writes
nothing. There is no draft to adapt by hand: when a rule cannot be expressed,
the command fails, writes no file, and names every rule with its reason on
standard error.

What it expresses:

- a rule without wildcards, with a `shell` command and literal input and
  output paths;
- each input as a `File` input of the task, named after the port when it has
  a name, and each output as a `File` output with its literal path;
- `{input}`, `{input.name}`, `{input[N]}` as the declared inputs, `{output}`,
  `{output.name}`, `{output[N]}` as the literal paths, and `{threads}` and
  scalar `{config.x}` as their values — read exactly as a run reads them, so
  `${VAR}`, `{{…}}`, `awk '{…}'`, `~{` and `>>>` keep their shell meaning;
- a `mkdir -p` for each output directory, because a WDL task runs in a
  directory of its own;
- a link for an input the command names by its path (`cat a.txt`), because the
  engine puts the file elsewhere;
- each call wired to the calls that produce its inputs; an input nobody
  produces becomes one `File` input of the workflow, passed to each call that
  reads it;
- `docker` and `apptainer` images on the `docker:` line, and `cpu`, `mem`,
  `disk` and `gpu` on the `runtime` lines they had before; a memory size is
  written in the largest binary unit that divides it exactly (`16G` becomes
  `"16 GiB"`), because OxyMake reads `GB` and `GiB` alike as 2^30 bytes;
- rule names and identifiers that are WDL keywords, renamed without
  collision.

An `include` needs nothing special: the rules of an included file are already
part of the workflow when the export reads it, so they are written as tasks of
the same WDL document, with a comment naming the file.

A file the command reads without declaring it as an input, such as a script of
the project, is not in the directory of a WDL task, and the export cannot see
it: declare it.

What it refuses, naming the rule: a wildcard in a path, a `run`, `script` or
`call` rule, a `when` guard, a `uv`, `conda` or `nix` environment, declared
environment variables, a shell other than `/bin/bash`, a `cpu`, `gpu` or
memory value it cannot read, any placeholder it cannot resolve
(`{params.x}`, `{log}`, `{resources.x}`, an unknown `{config.x}`), and a
gate.

What it keeps as a comment in the file, because the workflow still computes
the same thing: a `timeout`, a retry count, a chosen executor, declared log
and benchmark paths, an output lifecycle, and a resource WDL does not
schedule.

## See Also

- [ox translate](./translate.md) -- import from Snakemake or WDL
- [ox cache-export](./cache-export.md) -- describe cached outputs for another machine
- [Oxymakefile Format](../format.md) -- the OxyMake workflow format
