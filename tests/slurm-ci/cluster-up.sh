#!/usr/bin/env bash
# Bring up a one-node SLURM cluster from the distribution's packages, with
# accounting (so `sacct` answers) and slurmrestd reachable over HTTP on the
# loopback address.
#
# Packages expected: slurm-wlm slurm-wlm-jwt-plugin slurmdbd slurmrestd
# mariadb-server munge. The JWT plugin is a package of its own on Ubuntu:
# without it slurmctld and slurmdbd refuse to start with AuthAltTypes=auth/jwt,
# and slurmrestd cannot authenticate a request that arrives over TCP.
#
# Writes /etc/slurm, /etc/munge/munge.key and a MariaDB configuration, and
# leaves slurmdbd, slurmctld, slurmd and slurmrestd running. Nothing listens
# outside the host it runs on.
#
# The node is declared with two CPUs wherever this runs, so that a graph wider
# than two jobs has queued, running and completed jobs at the same time on a
# CI runner as in a container.
#
# OX_CI_TRACKING says how SLURM knows the processes of a job, which decides
# whom it tells at the time limit and on scancel:
#   cgroup     the batch script and the tasks of srun. SLURM's default, and the
#              default here where systemd runs, which gives slurmd its cgroup.
#   linuxproc  every process of the job. The default elsewhere: a container has
#              no cgroup of its own to give a job.
set -euo pipefail

host=$(hostname -s)
rest_port=${OX_CI_REST_PORT:-6820}
user=${SUDO_USER:-$(id -un)}
systemd=no
[ ! -d /run/systemd/system ] || systemd=yes
tracking=${OX_CI_TRACKING:-$([ "$systemd" = yes ] && echo cgroup || echo linuxproc)}
case "$tracking:$systemd" in
    cgroup:yes | linuxproc:*) ;;
    *)
        echo "cluster-up: OX_CI_TRACKING=$tracking is not linuxproc, nor cgroup on a host where systemd runs" >&2
        exit 2
        ;;
esac

as_root() { if [ "$(id -u)" -eq 0 ]; then "$@"; else sudo "$@"; fi; }
# A daemon's log must be opened by root, not by the shell that calls sudo.
as_root_bg() { as_root sh -c "$1"; }

# Not `sinfo -V` or `slurmctld -V`: with no slurm.conf yet, both go looking for
# a configuration source and exit before they print anything.
version=$(dpkg-query -W -f '${Version}' slurm-wlm 2> /dev/null || echo unknown)
echo "== cluster-up: SLURM $version, host $host, submitting user $user, processes tracked by $tracking"

# Where the packages install their own units, they start their own daemons at
# install time; those read a configuration this script has not written yet.
if command -v systemctl > /dev/null 2>&1; then
    for unit in slurmrestd slurmctld slurmd slurmdbd munge mariadb mysql; do
        as_root systemctl stop "$unit" > /dev/null 2>&1 || true
        as_root systemctl disable "$unit" > /dev/null 2>&1 || true
    done
fi

# --- munge: one key, one daemon ------------------------------------------------
as_root install -d -o munge -g munge -m 0700 /etc/munge /var/lib/munge /var/log/munge
as_root install -d -o munge -g munge -m 0755 /run/munge
if [ ! -f /etc/munge/munge.key ]; then
    as_root dd if=/dev/urandom of=/etc/munge/munge.key bs=1 count=1024 status=none
    as_root chown munge:munge /etc/munge/munge.key
    as_root chmod 400 /etc/munge/munge.key
fi
as_root pkill -x munged > /dev/null 2>&1 || true
as_root runuser -u munge -- /usr/sbin/munged --force
munge -n > /dev/null && echo "   munge answers"

# --- mariadb: the accounting database --------------------------------------------
as_root install -d -o mysql -g mysql /run/mysqld /var/log/mysql
as_root tee /etc/mysql/conf.d/ox-ci.cnf > /dev/null <<'CNF'
# A one-node test cluster writes a handful of rows; keep the server small
# enough to share a container with four SLURM daemons.
[mysqld]
innodb_buffer_pool_size = 32M
key_buffer_size = 8M
performance_schema = off
skip-name-resolve
CNF
if [ ! -d /var/lib/mysql/mysql ]; then
    as_root mariadb-install-db --user=mysql --auth-root-authentication-method=socket > /dev/null
fi
as_root pkill -x mariadbd > /dev/null 2>&1 || true
as_root_bg 'runuser -u mysql -- /usr/sbin/mariadbd --skip-networking >> /var/log/mysql/ox-ci.log 2>&1 &'
for _ in $(seq 60); do
    as_root mariadb-admin ping > /dev/null 2>&1 && break
    sleep 1
done
as_root mariadb -e "
    CREATE DATABASE IF NOT EXISTS slurm_acct_db;
    CREATE USER IF NOT EXISTS 'slurm'@'localhost' IDENTIFIED BY 'slurm';
    GRANT ALL ON slurm_acct_db.* TO 'slurm'@'localhost';
    FLUSH PRIVILEGES;"
echo "   accounting database ready"

# --- configuration ----------------------------------------------------------------
as_root install -d -m 0755 /etc/slurm
as_root install -d -o slurm -g slurm -m 0755 \
    /var/spool/slurmctld /var/spool/slurmd /var/log/slurm /run/slurm
# Only SlurmUser may read the JWT key, and only SlurmUser may reach it: a
# directory root keeps to itself makes the auth/jwt plugin fail to load.
as_root install -d -o slurm -g slurm -m 0700 /etc/slurm/jwt
if [ ! -f /etc/slurm/jwt/hs256.key ]; then
    as_root dd if=/dev/urandom of=/etc/slurm/jwt/hs256.key bs=32 count=1 status=none
    as_root chown slurm:slurm /etc/slurm/jwt/hs256.key
    as_root chmod 400 /etc/slurm/jwt/hs256.key
fi

as_root tee /etc/slurm/slurm.conf > /dev/null <<CONF
ClusterName=ox-ci
SlurmctldHost=$host
SlurmUser=slurm
AuthType=auth/munge
AuthAltTypes=auth/jwt
AuthAltParameters=jwt_key=/etc/slurm/jwt/hs256.key
StateSaveLocation=/var/spool/slurmctld
SlurmdSpoolDir=/var/spool/slurmd
SlurmctldPidFile=/run/slurm/slurmctld.pid
SlurmdPidFile=/run/slurm/slurmd.pid
SlurmctldLogFile=/var/log/slurm/slurmctld.log
SlurmdLogFile=/var/log/slurm/slurmd.log
MailProg=/bin/true
# The suite asserts on job states, on accounting and on what a program is told,
# never on an enforced limit.
ProctrackType=proctrack/$tracking
TaskPlugin=task/none
SelectType=select/cons_tres
SelectTypeParameters=CR_CPU_Memory
SchedulerType=sched/backfill
# A job that overruns its limit must be killed promptly: the suite gives one
# job the shortest limit SLURM enforces and waits for it.
KillWait=5
OverTimeLimit=0
SlurmctldTimeout=30
SlurmdTimeout=30
# The controller drops an ended job after this long, and only accounting still
# has it. The suite waits for that once.
MinJobAge=60
InactiveLimit=0
AccountingStorageType=accounting_storage/slurmdbd
AccountingStorageHost=localhost
AccountingStorageEnforce=associations
JobAcctGatherType=jobacct_gather/linux
JobAcctGatherFrequency=5
NodeName=$host CPUs=2 RealMemory=768 Features=oxfeature,slowdisk State=UNKNOWN
# The suite asks for oxpart on purpose: a partition that is not the default
# shows whether ox passed the flag on.
PartitionName=debug Nodes=ALL Default=YES MaxTime=10 State=UP
PartitionName=oxpart Nodes=ALL Default=NO MaxTime=10 State=UP
CONF

# Unless told otherwise, slurmd of 25.11 asks systemd for a scope for every
# slurmstepd and refuses to start where there is no session bus.
# SignalChildrenProcesses keeps its default, which is what a site has.
as_root tee /etc/slurm/cgroup.conf > /dev/null <<CONF
CgroupPlugin=$([ "$tracking" = cgroup ] && echo autodetect || echo disabled)
CONF

as_root tee /etc/slurm/slurmdbd.conf > /dev/null <<CONF
AuthType=auth/munge
AuthAltTypes=auth/jwt
AuthAltParameters=jwt_key=/etc/slurm/jwt/hs256.key
DbdHost=localhost
SlurmUser=slurm
StorageType=accounting_storage/mysql
StorageHost=localhost
StorageUser=slurm
StoragePass=slurm
StorageLoc=slurm_acct_db
LogFile=/var/log/slurm/slurmdbd.log
PidFile=/run/slurm/slurmdbd.pid
CONF
as_root chown slurm:slurm /etc/slurm/slurmdbd.conf
as_root chmod 600 /etc/slurm/slurmdbd.conf

# --- daemons -------------------------------------------------------------------
for daemon in slurmrestd slurmctld slurmd slurmdbd; do
    as_root pkill -x "$daemon" > /dev/null 2>&1 || true
done
sleep 1

started() {
    local name=$1 seconds=$2
    for _ in $(seq "$seconds"); do
        pgrep -x "$name" > /dev/null && return 0
        sleep 1
    done
    echo "   $name did not start:"
    as_root tail -5 "/var/log/slurm/$name.log" 2>&1 | sed 's/^/      /'
    return 1
}

as_root /usr/sbin/slurmdbd
started slurmdbd 15
for _ in $(seq 30); do
    as_root sacctmgr -i show cluster > /dev/null 2>&1 && break
    sleep 1
done
as_root sacctmgr -i add cluster ox-ci > /dev/null 2>&1 || true
as_root /usr/sbin/slurmctld
started slurmctld 15
if [ "$tracking" = cgroup ]; then
    # Its unit asks systemd to let it manage the cgroup it is given.
    as_root systemctl start slurmd ||
        as_root journalctl --no-pager -n 20 -u slurmd 2>&1 | sed 's/^/      /'
else
    as_root /usr/sbin/slurmd
fi
started slurmd 15

# The suite asks for an account that is not the user's default, for the same
# reason it asks for a partition that is not the default.
as_root sacctmgr -i add account oxdefault Cluster=ox-ci > /dev/null 2>&1 || true
as_root sacctmgr -i add account oxacct Cluster=ox-ci > /dev/null 2>&1 || true
as_root sacctmgr -i add user "$user" Cluster=ox-ci Account=oxdefault \
    DefaultAccount=oxdefault > /dev/null 2>&1 || true
as_root sacctmgr -i add user "$user" Cluster=ox-ci Account=oxacct > /dev/null 2>&1 || true

as_root scontrol update NodeName="$host" State=RESUME > /dev/null 2>&1 || true
for _ in $(seq 60); do
    case "$(sinfo -h -o '%T' 2> /dev/null | head -1)" in
        idle*) break ;;
    esac
    sleep 1
done

# --- slurmrestd --------------------------------------------------------------------
# slurmrestd refuses to run as root or as SlurmUser, so it runs as a user of its
# own and authenticates every request by its JWT.
id slurmrestd > /dev/null 2>&1 ||
    as_root useradd --system --no-create-home --shell /usr/sbin/nologin slurmrestd
as_root install -d -o slurmrestd -g slurmrestd -m 0755 /run/slurmrestd
restd="env SLURM_JWT=daemon runuser -u slurmrestd -- /usr/sbin/slurmrestd -a rest_auth/jwt 127.0.0.1:$rest_port"
as_root_bg "$restd >> /var/log/slurm/slurmrestd.log 2>&1 &"
sleep 3
if ! pgrep -x slurmrestd > /dev/null; then
    # slurmrestd unshares the System V IPC and file-descriptor namespaces at
    # startup; a container that holds no privilege to unshare them gets EPERM.
    if as_root tail -3 /var/log/slurm/slurmrestd.log 2> /dev/null | grep -q unshare; then
        echo "   slurmrestd could not unshare its namespaces; starting it without that step"
        as_root_bg "SLURMRESTD_SECURITY=disable_unshare_sysv,disable_unshare_files $restd >> /var/log/slurm/slurmrestd.log 2>&1 &"
        sleep 3
    fi
fi
if pgrep -x slurmrestd > /dev/null; then
    echo "   slurmrestd listens on 127.0.0.1:$rest_port"
else
    as_root tail -5 /var/log/slurm/slurmrestd.log 2>&1 | sed 's/^/      /'
fi

sinfo
echo "== cluster-up: done"
