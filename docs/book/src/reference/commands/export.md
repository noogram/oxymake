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
| `wdl` | Export to WDL 1.0 |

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

Review what comes out before using it. The WDL export in particular is a draft:
`{input[N]}` is left as it is, `{output}`, `{params}` and `{config}` names become
`~{…}` expressions to adapt, and the calls of the generated workflow are not
linked to each other.

## See Also

- [ox translate](./translate.md) -- import from Snakemake or WDL
- [ox cache-export](./cache-export.md) -- describe cached outputs for another machine
- [Oxymakefile Format](../format.md) -- the OxyMake workflow format
