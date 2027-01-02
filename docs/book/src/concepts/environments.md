# Environments

Real-world workflows need specific software packages, library versions, and
runtime configurations. OxyMake supports multiple **environment backends**
that isolate each rule's execution in a reproducible environment.

## Declaring an Environment

Add an `environment` field to any rule:

```toml
[rule.analyze]
input = ["data/{sample}.csv"]
output = ["results/{sample}.json"]
lang = "python"
environment = { uv = "pyproject.toml" }
run = """
import pandas as pd
df = pd.read_csv("{input}")
df.describe().to_json("{output}")
"""
```

The environment is resolved at execution time. OxyMake ensures the
environment is set up before the rule runs.

## Supported Backends

### uv (Python)

The recommended backend for Python workflows. Uses
[uv](https://docs.astral.sh/uv/) to create and manage virtual environments
from a `pyproject.toml` or `requirements.txt`.

```toml
environment = { uv = "pyproject.toml" }
```

The value is either a project file (`pyproject.toml`) or a
requirements-style file:

```toml
environment = { uv = "pyproject.toml" }      # project in the working directory
environment = { uv = "env/pyproject.toml" }  # project elsewhere
environment = { uv = "requirements.txt" }    # requirements file
```

For a requirements file, OxyMake runs the command as
`uv run --with-requirements <file> -- …`. For a project file in the working
directory it runs `uv run -- …` and lets uv find the project itself. uv looks
for a project from the working directory **upwards**, so a project file in a
sub-directory would not be found: when the declared path has a parent
directory, OxyMake passes `--project <parent>`. The working directory of the
command is the project directory either way.

Where the home directory is small — a common limit on HPC sites — give uv a
cache the compute nodes can read:

```toml
[env]
UV_CACHE_DIR = "/work/<project>/uv-cache"
```

A variable like this reaches the preparation as well as the job, so what the
preparation resolves is where the job looks for it.

Either way the declared file's **bytes** enter the cache key — and, for a
project file, the bytes of an adjacent `uv.lock` when one exists. Editing a
dependency therefore invalidates the affected outputs.

### conda

For workflows that need non-Python packages (C libraries, R, etc.):

```toml
environment = { conda = "my-pipeline.yaml" }
```

OxyMake creates or updates a conda environment from the YAML specification,
once per run, before the first job — several jobs updating one environment at
the same time destroy it. conda takes about half a minute for this even when
nothing changed; to avoid it, create the environment once and give its name or
its path instead of the file.

**The file gives the environment its name**, from its stem:
`configs/my-pipeline.yaml` becomes the environment `my-pipeline`. Two projects
whose files are both called `environment.yaml` therefore share one
environment, and each run rewrites it with the other's dependencies. Name the
file after the project.

A value that does not end in `.yaml` or `.yml` is an environment that must
already exist: its name, or its path when it is one (`/work/envs/ml`), which is
how a site with a small home directory usually names one. conda refuses a
*name* containing a separator, so a value with a `/` is passed as a path.
Before a SLURM run `ox run` checks on the submitting host that the environment
exists; a local run leaves that to `conda run`.

### Docker / OCI Containers

For maximum isolation and reproducibility:

```toml
environment = { docker = "python:3.11-slim" }
```

The job runs inside a container started with `docker run`, which the local
executor builds like this:

- **The project directory is bound at its own path and is the working
  directory.** A rule reads its inputs and writes its outputs exactly where
  the rest of the run looks for them. The files OxyMake writes for the job —
  the wrapper of a `call` rule, an in-memory input materialised to disk — are
  written in that directory too, so they are visible as well.
- **Nothing else is bound.** A file outside the project is yours to copy into
  it, or to bake into the image; `docker run` has no equivalent of
  `APPTAINER_BIND`, so a rule that must see another directory belongs on the
  `apptainer` backend or must write its own `docker run`. A project path that
  contains a `:` is refused by name before the job runs: `docker` reads it as
  the separator of `--volume`.
- **The command runs as the calling user** (`--user <uid>:<gid>`), or the
  outputs would belong to root on Linux. Under rootless Docker — detected once
  per run with `docker info` — that user is the container's root, and the
  command runs as `0:0`, whatever user the image names. For an image that does
  not know the calling user, `HOME` would be `/`, which nothing can write to;
  OxyMake sets it to `/tmp` inside the container unless the rule declares its
  own `HOME`. Not the project: a home there would fill the operator's
  directory with every tool's `.cache` and `.config`, two jobs at once would
  share them, and a later job would read what an earlier one wrote.
- **A stopped job leaves no container.** The container is started with
  `--init`, so its PID 1 passes SIGTERM on to the command, and it carries a
  name of its own; once the `docker` client is gone the executor removes the
  container by that name. Without this a job killed by its `timeout` — SIGKILL
  to the client — would leave the container writing into the project.
- **The declared variables are passed through** with `--env NAME`, which hands
  the container the value this run has.

The exit code and the streamed output are the container's, through the client.
The peak memory and CPU time OxyMake measures are those of the `docker`
**client**, not of the container: for a rule in a container, treat
`peak_memory_bytes` as meaningless and measure inside the command instead.

The cache key holds the image reference **as written**. A moving tag such as
`python:3.12` therefore keeps one key as the image behind it changes; pin a
digest (`python@sha256:…`) for a key that follows the image. Nothing pulls an
image that `docker` does not already have.

### Nix

For fully reproducible builds with Nix:

```toml
environment = { nix = "flake.nix#devShell" }
```

### Apptainer (Singularity)

For HPC environments where Docker is unavailable:

```toml
environment = { apptainer = "image.sif" }
```

### System (default)

No isolation: the command runs with whatever Python/R/tools are on `$PATH`.
This is what you get by **omitting** `environment` — there is no `system`
key, and an `environment` table naming no backend is a parse error.

## How Isolation Works

Each environment backend follows the same lifecycle:

1. **Resolve**: Determine the exact environment specification (lockfile
   hash, flake hash)
2. **Prepare**: Create or update the environment if needed (`uv run
   --with-requirements`, `conda env update`). Nothing pulls a Docker or
   Apptainer image: the host must already have it.
3. **Execute**: Run the job inside the environment
4. **Hash**: Include what the rule writes, and the bytes of the file it
   names, in the cache key

Step 4 is what makes a changed environment recompute. If you update a
dependency in `pyproject.toml` and the lockfile changes, all rules using that
environment will be recomputed. The key does not hold what a tool resolved
these to: a moving image tag, or a `conda` environment edited in place, does
*not* change it.

## Mixing Environments

Different rules can use different environments in the same workflow:

```toml
[rule.download]
shell = "wget {url} -O {output}"

[rule.analyze]
environment = { uv = "pyproject.toml" }
call = "analysis:run"
lang = "python"

[rule.visualize]
environment = { conda = "envs/plotting.yaml" }
lang = "Rscript"
script = "scripts/plot.R"
```

OxyMake manages each environment independently. There is no requirement
that all rules share the same environment.

## Environment and Executors

| Executor | Environment handling |
|----------|---------------------|
| Local | Resolved on this machine, by the wrapper around the command |
| SLURM | Prepared on the submitting host before the first `sbatch`; the job script enters the environment and resolves nothing |
| Ray | Entered on the worker by the same wrapper, which must find the tool there; an environment that has to be built is built once per run, per node and per content, under a lock |

On SLURM the environment and the project must be on a filesystem the compute
nodes can read, and the tool itself (`uv`, `conda`, `apptainer`, `nix`) must be
on the `PATH` of the shell that runs `ox run`: `sbatch` propagates that
environment to the job. `docker`, and an image named by a URI, are refused
before submission. The whole of it is in the
[SLURM chapter](slurm-integration.md#environment-support-on-hpc).

The project directory is mounted in the container. A GPU container needs `--nv`,
which the wrapper does not add; ask for it, and for any other directory the
container must see, through the rule's variables:

```toml
[rule.infer]
environment = { apptainer = "images/torch.sif" }
env = { APPTAINER_NV = "1", APPTAINER_BIND = "/work/data" }
```

Singularity 3 reads only the same names in `SINGULARITY_` (`SINGULARITY_NV`,
`SINGULARITY_BIND`).

## Environment Caching

Environment setup can be slow (minutes for large conda environments).
OxyMake caches the prepared environment and only re-creates it when the
specification changes:

- **uv**: Rebuilds when `uv.lock` changes
- **conda**: Rebuilds when the environment file changes
- **Docker**: never pulled by OxyMake — `docker run` uses the image the host
  has, and pulls it itself only when it has none
- **Nix**: `nix develop` is called for every job and reuses its own store. The
  cache key follows the flake the reference designates: its `flake.nix` and
  the `flake.lock` beside it, so `nix flake update` or an edited flake
  recomputes the rule. The `#attribute` and the `?query` are not part of the
  path, except `dir=`; a `path:` or `git+file:` prefix is accepted, and a directory with no `flake.nix` is
  searched upwards as Nix searches it, up to the one that holds `.git`. A
  reference that is not a local path (`github:…`, `nixpkgs#hello`) hashes its
  text alone. A file the flake `import`s is **not** read: declare it as an
  input of the rule when it must invalidate outputs
  ([#112](https://github.com/noogram/oxymake/issues/112))

This means the first run may be slow (environment setup), but subsequent
runs reuse the prepared environment instantly. What OxyMake itself keeps is
the cache key, not the environment: the tool (`uv`, `conda`, `nix`) is the one
that reuses its own work.
