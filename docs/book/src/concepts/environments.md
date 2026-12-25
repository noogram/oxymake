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

The job runs inside a container. OxyMake mounts the workspace and handles
input/output file staging. The image digest is included in the cache key.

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
   hash, image digest, flake hash)
2. **Prepare**: Create or update the environment if needed (`uv run
   --with-requirements`, `docker pull`, `conda env update`)
3. **Execute**: Run the job inside the environment
4. **Hash**: Include the environment specification hash in the cache key

The key insight is step 4: the environment specification is part of the
cache key. If you update a dependency in `pyproject.toml` and the lockfile
changes, all rules using that environment will be recomputed.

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
script = "scripts/plot.R"
```

OxyMake manages each environment independently. There is no requirement
that all rules share the same environment.

## Environment and Executors

| Executor | Environment handling |
|----------|---------------------|
| Local | Resolved on this machine, by the wrapper around the command |
| SLURM | Prepared on the submitting host before the first `sbatch`; the job script enters the environment and resolves nothing |
| K8s | Docker image used as the pod container |
| Ray | Environment resolved on Ray worker nodes |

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
- **Docker**: Re-pulls when the image tag resolves to a new digest
- **Nix**: Rebuilds when the flake lock changes

This means the first run may be slow (environment setup), but subsequent
runs reuse the prepared environment instantly. What OxyMake itself keeps is
the cache key, not the environment: the tool (`uv`, `conda`, `nix`) is the one
that reuses its own work.
