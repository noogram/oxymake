# ADR-004: SQLite for State Persistence, Not Dolt

## Status
Accepted — **amended 2026-12-25: the journal follows the filesystem (#71)**

> **Amendment (2026-12-25, #71).** "Does NOT work on network filesystems" was
> too strong and said nothing an operator could act on. What WAL needs is
> memory shared between the processes that open the database, which a network
> filesystem does not provide between hosts; what the rollback journal needs
> is file locks. The databases now read the filesystem and choose
> accordingly, and the consequences below record what was measured on Lustre
> and what was not measured at all.

## Metadata

- **Kind:** `decision`
- **Family:** `COOP`
- **Supersedes:** `none`

## Context
OxyMake needs persistent state for execution tracking, caching metadata,
and audit trail. Options include SQLite, Dolt, PostgreSQL, flat files.

## Decision
Use SQLite (via rusqlite) as the single state store, with atomic job claiming
for cooperative multi-session. The journal depends on the filesystem the
database is on: WAL on a local disk, a rollback journal (`DELETE`) on a
network filesystem, because WAL needs memory shared between the processes that
open the database and a network filesystem does not provide it between hosts.
`OX_SQLITE_JOURNAL=wal|rollback` forces the choice.

## Consequences
- Zero setup — no server, no port, no daemon (daemon-free principle)
- Atomic transactions for concurrent job completion
- Schema versioning via `PRAGMA user_version` from day 1
- Single file (`.oxymake/state.db`) — easy to backup, delete, inspect
- **A network filesystem is supported as far as its file locks reach.** The
  databases take a rollback journal there, so several login nodes sharing one
  project work when locks work between them, and a database left in WAL mode
  is converted when it is next opened.
- **A mount that serves no lock does not stop a local run.** The databases
  fail to open, with a message naming the filesystem, the path and what to
  ask the site for; `ox run` then warns and carries on *without cache and
  without history*, which is what it already did for any unopenable database.
  Only a SLURM run stops there, because the submission has to be recorded,
  and the submission lock refuses outright. A mount whose locks stop at the
  node (`localflock`, `nolock`, `local_lock`) warns, and only one node may be
  used.
- **Measured, 2026-12-24, between two login nodes of Jean Zay (IDRIS)** on a
  Lustre filesystem mounted with `flock`, four writer processes started
  together: with the rollback journal, 2 000 transactions of 2 000 recorded,
  no error, no stale read, longest wait 2.8 s; with locks disabled as a
  control, 58 of 100. Switching a WAL database to `DELETE` was refused while
  the other node had it open and accepted once it was closed.
- **Checked with `ox` itself, 2026-12-25, on the same two nodes.** Two `ox run`
  started in the same second on one project, one per node: 60 jobs, each run
  once, 30 on each node, both databases sound. A database 0.9.2 had left in WAL
  mode was converted and nothing was recomputed; while 0.9.2 held it, `ox
  status` on the other node warned and answered in 22 ms. The price of the
  rollback journal there is about 40 ms a job: 5.5 s instead of 3.2 s for a
  graph of 61 empty jobs run from one node.
- **Not measured:** NFS, GPFS, and a crash during a write. WAL happened to
  report no error in the same test, which SQLite does not promise on a network
  filesystem; nothing here claims it works
- For team collaboration, a remote state backend (Dolt, PostgreSQL) can
  be added as a future plugin

## Alternatives Considered
- **Dolt**: powerful for versioning and collaboration but requires a server
- **PostgreSQL**: overkill for single-user, adds deployment complexity
- **Flat files** (Snakemake's `.snakemake/`): no schema versioning, fragile to corruption
- **sled/redb** (embedded Rust DBs): less mature than SQLite, no SQL query language
