# ox translate

Translate a Snakemake or WDL workflow into OxyMake TOML.

The `ox translate` command parses a Snakemake `Snakefile` or a `.wdl` file and
emits an equivalent `Oxymakefile.toml`. Use it to migrate existing workflows to
OxyMake without rewriting rules by hand.

## Usage

```bash
ox translate Snakefile                       # Writes Snakefile.translated.toml
ox translate Snakefile -o Oxymakefile.toml   # Writes a custom path
```

When `-o` is omitted, the translator writes two files next to the input:

- `<INPUT>.translated.toml` — the generated Oxymakefile
- `<INPUT>.translated.toml.escalations.toml` — written only when the IR
  contains escalations

Every run emits a one-line summary to stderr:

```
translated: N rules (X mechanical, Y with escalations); dropped: Z unsupported top-level constructs; includes: K files NOT followed
```

`ox translate` exits with status `2` when escalations were recorded so CI
or shell scripts can gate on a clean translation. The files are still
written; only the exit code changes.

## Arguments

| Argument | Description |
|----------|-------------|
| `<INPUT>` | Path to the workflow to translate: a Snakefile or a `.wdl` file |

## Options

| Flag | Description |
|------|-------------|
| `-o, --output <OUTPUT>` | Write the translated TOML to this path instead of the default `<INPUT>.translated.toml`. The escalation file lands at `<OUTPUT>.escalations.toml`. |
| `--from <snakemake\|wdl>` | Source format. Detected from the file extension when omitted. |
| `--lossy` | Continue past the constructs that have no equivalent (`checkpoint`, `module`, `pepfile`, `localrules`, `ruleorder`, `onsuccess`, `onerror`, `onstart`). Without it, one of them stops the translation: exit status `1`, no file written. |

## Translation Notes

The translator handles the most common Snakemake patterns:

- `rule NAME` blocks → `[rule.NAME]` tables
- `input`, `output` and `shell` keep their names
- `expand()` calls → OxyMake wildcard `{sample}` syntax
- `params` → the `params` table of the rule

In a WDL file, write each section (`command`, `input`, `output`) on several
lines: a section opened and closed on one line stops the command with a Rust
panic in this release ([#108](https://github.com/noogram/oxymake/issues/108)).

Complex Python logic inside Snakefiles (e.g., `run:` blocks, conditional
inputs, `lambda` wildcards) may require manual adjustment after translation.
Review the generated TOML and run `ox lint` to verify.

## Examples

```bash
# Quick migration — produces Snakefile.translated.toml
ox translate Snakefile
ox lint -f Snakefile.translated.toml   # Verify the result
ox plan -f Snakefile.translated.toml   # Check execution plan

# Custom output path
ox translate Snakefile -o Oxymakefile.toml

# CI gate: fail the job when escalations were emitted
ox translate Snakefile || echo "needs manual review"
```

## See Also

- [Oxymakefile Format](../format.md) — full TOML reference
- [ox lint](../commands.md#ox-lint) — validate the generated file
