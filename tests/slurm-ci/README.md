# The SLURM suite

A one-node SLURM cluster from the distribution's packages, and a scenario that
drives `ox` against it. `.github/workflows/slurm.yml` runs both on pull
requests that touch the SLURM backend, every night, and on demand.

```bash
sudo apt-get install -y --no-install-recommends \
    slurm-wlm slurm-wlm-jwt-plugin slurmdbd slurmrestd mariadb-server munge jq
tests/slurm-ci/cluster-up.sh
cargo build --bin ox
OX=target/debug/ox tests/slurm-ci/scenario.sh
```

`cluster-up.sh` writes to `/etc/slurm`, `/etc/munge` and `/etc/mysql`, starts
four daemons and leaves them running: give it a machine you are willing to
reconfigure, not your workstation.

CI runs the scenario twice, because SLURM does not always tell the same
processes that their job is being stopped: with `OX_CI_TRACKING=cgroup`, SLURM's
default, the batch script and the tasks of `srun`; with
`OX_CI_TRACKING=linuxproc`, every process of the job.

Each step of `scenario.sh` asserts its own property and the run continues
whatever the earlier steps did, so that running it against an old release
tells you which steps that release fails. A step whose precondition did not
hold is a failure, never a pass: `OX=/bin/true tests/slurm-ci/scenario.sh`
must report no pass at all.

What is here does not replace a real site. For that, see
[Validate on a Real Cluster](../../docs/book/src/cookbook/slurm-validation.md).
