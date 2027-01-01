# Configuration

The settings of a workflow live in its `Oxymakefile.toml`, and options of the
command line override them. Two preferences of a user may live in
`~/.config/oxymake/config.toml`.

## Workflow Configuration

The `[config]` section in `Oxymakefile.toml` defines variables for wildcard
expansion:

```toml
[config]
samples = ["A", "B", "C"]
models = ["linear", "ridge"]
```

These values drive wildcard resolution in rules.

## Named Profiles

Per-run defaults live in the Oxymakefile, as `[profile.NAME]` sections selected
with `--profile NAME`, for `ox run` and for `ox plan`:

```toml
[profile.cluster]
jobs = 32
executor = "slurm"
partition = "gpu"

[profile.ray]
executor = "ray"
ray_allow_pending = true
```

`ray_allow_pending` is the profile equivalent of `--ray-allow-pending`.
Explicit CLI flags take precedence over profile values, except that
`ray_allow_pending = true` cannot be disabled from the CLI: there is no
negative flag. Set it to `false` in the profile or select a different profile
to restore the feasibility check.

There is no project-level settings file. `ox init` creates `Oxymakefile.toml`
and an empty `.oxymake/` directory; it does not write a `config.toml`, and no
`.oxymake/config.toml` is read if you create one by hand.

## SLURM Executor Configuration

`[executor.slurm]` in the Oxymakefile configures the SLURM backend. It reads
these keys:

| Key | Default | Effect |
|-----|---------|--------|
| `partition` | cluster default | `#SBATCH --partition` |
| `account` | none | `#SBATCH --account` |
| `qos` | none | `#SBATCH --qos` |
| `staging_dir` | `.oxymake/runs` | Where each job's directory goes |
| `extra_flags` | `[]` | Extra `#SBATCH` lines, read as `sbatch` reads them; a rule overrides the resource options they name, any other option reaches the script as written |
| `omit_flags` | `[]` | SLURM options never sent, on either path; long names only, as in `["--mem"]` |
| `api_url` | none | `slurmrestd` URL; setting it selects REST mode |
| `token_cmd` | none | Command whose stdout is the `slurmrestd` JWT, for the address this file names |
| `poll_interval` | `30` | Seconds, 1 to 86 400: the shortest time between two questions one `ox` process asks SLURM. It grows to four times that while no job changes state |
| `job_array.enabled` | `true` | Whether a sweep of one rule is submitted as one job array |
| `job_array.max_concurrent` | none | How many tasks of one array may run at once (the `%<n>` of `--array`); at least 1. A sweep cut into several arrays may run that many for each |

`--partition`, `--account`, `--qos` and `--slurm-api` on `ox run` override the
file. In `staging_dir`, a leading `~` and each `$NAME` or `${NAME}` is replaced
from the environment, and a name that is not set is an error reported before
anything is submitted; a relative path is taken relative to the project
directory. `mode` is parsed and dropped. `max_submit`, `poll_interval_min` and
`poll_interval_max` are **not read**, and each says what replaces it —
`job_array.max_concurrent` for the first, `poll_interval` for the two others:
format 1 warns, format 2 refuses the key by the name of its replacement. See
[OxyMake × SLURM](../concepts/slurm-integration.md#configuration).

## User Global Config

`$XDG_CONFIG_HOME/oxymake/config.toml` (or `~/.config/oxymake/config.toml`) is
read for exactly two top-level keys:

```toml
cache_validation = "hash"   # default cache validation strategy
open_dashboard = true       # open the web dashboard on `ox run`
```

## Environment Variables

OxyMake reads the following environment variables:

| Variable | Description | Default |
|----------|-------------|---------|
| `OX_CACHE_VALIDATION` | Cache validation strategy (`mtime`, `mtime+hash`, `hash`) | `mtime+hash` |
| `OX_SHUTDOWN_GRACE_SECS` | Seconds a cancelled job may take to exit after `SIGTERM` before `ox run` sends `SIGKILL` to its process group. `0` escalates immediately. | `10` |
| `OX_SQLITE_JOURNAL` | Journal of `state.db` and `cache.db`: `wal` or `rollback` | chosen from the filesystem |

The [full list](https://github.com/noogram/oxymake/blob/main/docs/format/env-vars.md)
also has the variables that backends read. Everything else is set with a
command-line flag or in the Oxymakefile.

## Configuration Precedence

`cache_validation` — the one setting with a full resolution chain — is resolved
in order (later overrides earlier):

1. Built-in default (`mtime+hash`)
2. User global config (`~/.config/oxymake/config.toml`)
3. `cache_validation` under `[config]` in the Oxymakefile
4. `OX_CACHE_VALIDATION`
5. `--cache-validation` on the command line

## State Directory

The `.oxymake/` directory contains:

```
.oxymake/
  state.db          # SQLite execution state + audit log
  cache/            # Content-addressable output cache
  locks/            # One lock file per output path of a local job
  logs/             # Per-rule stdout/stderr
  events/           # NDJSON run event streams
  runs/             # Per-run staging: Ray drivers and task records,
                    # SLURM job directories (scripts, records, job logs)
```

`.oxymake/` is created in the directory `ox` is invoked from. Its location is
not configurable: no flag, config key, or environment variable relocates it.

The state database (`state.db`) and the cache database (`cache.db`) choose
their SQLite journal from the filesystem they are on: the write-ahead log on a
local disk, a rollback journal on a network filesystem (NFS, Lustre, GPFS,
CIFS/SMB, BeeGFS, CephFS, AFS, PanFS, 9p), where the log's shared memory does
not exist between hosts. `OX_SQLITE_JOURNAL=wal|rollback` forces the choice;
see [`docs/format/env-vars.md`](https://github.com/noogram/oxymake/blob/main/docs/format/env-vars.md).
What a shared filesystem has to provide is file locks that reach every host
opening the database. A mount that serves none makes both databases fail to
open, with a message naming the filesystem and what to ask the site for; `ox
run --executor slurm` stops there, while a local `ox run` warns and carries on
without cache and without history, as it does for any database it cannot open.
A mount whose locks stop at the node (`localflock`, `nolock`, `local_lock`) is
usable from one node only.

## Next Steps

- [Oxymakefile Format](./format.md) -- workflow definition reference
- [CLI Commands](./commands.md) -- command reference
- [Expression Language](./expressions.md) -- expression syntax
