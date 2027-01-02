# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Changed

- **The CLI reference describes every command and option `ox --help` has.**
  `ox explain`, `ox serve`, `ox check-consistency`, `ox guide` and `ox logo`
  had no entry, and neither had `ox run --touch`, `--open-dashboard`,
  `--ray-address`, `--set`, `--profile`, `--until`, `--omit-from`,
  `--cache-validation`, `--warm-workers` and the SLURM options,
  `ox status --ray-address`, `ox logs --db`, `--follow` and `--rule`,
  `ox clean --all` and `--state-only`, `ox init --force`, `ox top --db`,
  `--mock` and `--stdin`, `ox cache-export --output`, `ox snapshot create
  --message`, and the event types of `ox subscribe`

- **`ox export wdl` writes valid WDL 1.0 or refuses; it no longer writes a
  draft.** The command used to emit a file to adapt by hand. It now writes
  WDL that means the same workflow, or fails without writing anything — on
  stdout or with `-o` — naming every rule it cannot express with the reason.
  It refuses a wildcard in a path, a `run`, `script` or `call` rule, a `when`
  guard, a `uv`, `conda` or `nix` environment, declared environment
  variables, a shell other than `/bin/bash`, a placeholder it cannot resolve
  (`{params.x}`, `{log}`, `{resources.x}`, an unknown `{config.x}`) and a
  gate. A `timeout`, a retry count, an executor, log and benchmark
  paths, an output lifecycle and a resource WDL does not schedule stay as
  comments in the file: the workflow still computes the same thing. The rules
  of an included file are written as tasks of the one workflow. `ox export
  snakemake` is unchanged. The unstable Rust
  function `ox_translate::wdl::generator::generate_wdl` now takes the parsed
  `ox_format::parse::Workflow` and returns `Result<String, Vec<WdlRefusal>>`
  instead of taking the translation IR and returning a `String` (#109)

### Fixed

- **`ox run` now ends after `ox gate reject` when the held job has a rule
  depending on it.** A rejected gate cancelled the job it held, but left the
  jobs downstream of it pending: they never entered the ready frontier and the
  run waited for them until it was interrupted. A rejection now cancels the
  held job and everything that depends on it, the run ends by itself with code
  1, and the jobs that do not depend on the gate still run — the behaviour the
  held job without a dependent already had. A dependent is recorded as
  cancelled because the gate was rejected, not as the dependent of a failed
  job (#125)

- **The local scheduler no longer copies a file output into memory.** After a
  job it read back every output whose `materialize` was `never` and held the
  bytes for the rest of the run: one 40 MiB output took the peak memory of
  `ox run` from 12 to 92 MiB. The copy saved no write, and the local executor
  wrote it to a second file for the next rule. That rule now reads the
  declared file. With `--memory-budget`, an `auto` or `final` output on the
  critical path was read under the scheduler lock, and a development build
  stopped there; it is no longer read. Only an executor that produces an output
  in process can now hand its bytes over in memory, and no executor of `ox`
  does: `--memory-budget` is still accepted and caps nothing in an `ox` run, as
  its help and the book now say (#120)
- **`ox export wdl` names the declarations its commands use and links its
  calls.** The generated commands held `~{input}` and `~{output}`, which name
  nothing: the declarations are the task's own identifiers, and a WDL command
  cannot refer to an output at all. The calls were emitted bare, so a call
  never received the outputs of the calls producing its inputs and its
  required inputs stayed unset. Commands now use the declared input
  identifiers and the literal output paths, each call is wired to its
  producers, an input nobody produces becomes one `File` input of the
  workflow passed to every call that reads it, a nested output gets its
  `mkdir -p`, an input the command names by its path is linked there, and a
  name that is a WDL keyword or not an identifier is
  renamed without collision (#109)
- **`ox translate` reads a WDL section written on one line.** `task t {
  command { touch a } output { File o = "a" } }` is valid WDL, and the parser
  panicked on it: every section was read as the whole lines between its
  opening and its closing one, an invalid range when both delimiters sit on
  the same line. Sections are now sliced between the delimiters wherever they
  are — on one line, with text after the opener or before the closer, and
  `command <<< … >>>` on one line too — and they are found positionally, so a
  `output {` written inside a command body stays shell text. Several
  declarations on one line are several declarations, in `input`, `output`,
  `runtime` and `meta` alike, while a conditional default stays one
  declaration — `else y` at the end of a line is not a new one. A declaration
  the parser cannot read is reported with its line instead of being dropped in silence, and `unquote`
  no longer slices a lone quote away (#108)
- **A changed Nix flake invalidates the cache.** The key of a rule with
  `environment = { nix = "…" }` held the reference as written and, when the
  reference happened to be the path of a readable file, that file's bytes. It
  never held `flake.lock`, so `nix flake update` left the rule reported as up
  to date; and with an attribute — `nix = "flake.nix#devShell"`, the form the
  documentation shows — it held neither `flake.nix` nor `flake.lock`, so
  editing the flake invalidated nothing. The reference is now read as the
  flake reference it is: the `#attribute` and the `?query` are stripped, apart
  from `dir=`, a `path:` or `git+file:` prefix is accepted, a directory is
  searched for `flake.nix` and then its parents up to the one that holds
  `.git`, and the bytes of the flake and of the `flake.lock` beside it enter
  the key. A reference that is not a local
  path (`github:…`, `nixpkgs#hello`) still hashes its text alone, and a file
  that is not a flake still keeps its content in the key. No process is
  started and nothing is fetched to compute a key, so a file the flake
  `import`s is not read — declare it as an input of the rule when it must
  invalidate outputs. **The keys of Nix rules change once with this release**;
  the keys of every other rule are unchanged (#112)
- **On Ray, the DAG driver creates the parent directory of every declared
  output on the worker.** A rule whose output was in a directory that did not
  exist yet failed — `No such file or directory` for a `shell` rule,
  `FileNotFoundError` in the wrapper for a `call` rule — where the local executor creates it in
  `prepare_workspace`. The driver now creates it before the command and on
  each attempt; a directory it cannot create fails the job, is recorded like
  any other failure, and the error names the directory
  (`OutputDirectoryFailed`). The SLURM executor already did this in its job
  script (#118)
- **On Ray, a `call` rule imports a module that sits beside the Oxymakefile.**
  The wrapper is written under `.oxymake/runs/<run>/` and Python puts the
  directory of the script it runs first on `sys.path`, so a module beside the
  workflow was not importable and the job failed with `ModuleNotFoundError`;
  the workaround was `env = { PYTHONPATH = "." }`. The wrapper now puts its
  working directory, which is the project, first on `sys.path` before any
  import it makes — the precedence a local run has, where the wrapper lives in
  the project. `PYTHONPATH` keeps its place behind it, so a rule that sets
  `PYTHONPATH = "."` today keeps working, and a module of the same name named
  by `PYTHONPATH` no longer wins over the project's (#119)
- **On Ray, every declared output of a `call` rule is written and checked,
  whatever `materialize` says.** With `auto`, `never` or `final` the wrapper
  put the result in Ray's object store and wrote no file, and no code ever read
  the reference back: the rule that read the output failed with
  `FileNotFoundError`, and when no rule read it the job was recorded as
  completed with exit code 0 and its declared file did not exist. The wrapper
  now writes each declared output with its codec, and the driver stages, checks
  and finalizes each one as it already did for `always` — a job whose declared
  file is missing at the end fails with `OutputMissing` for all four values.
  `ray.put()` and the `object_manifest.json` every task wrote in the project
  directory are gone with the code that only served them; passing a value
  through Ray's object store remains unimplemented, and an `OutputRef::InMemory`
  *output* of a Ray `call` job is now refused instead of silently dropped (no
  workflow file produces one). The wrapper imports `ray` only to read an
  object-store input, so a `call` rule inside a declared environment no longer
  needs `ray` in that environment; it no longer calls `ray.init()` before it
  imports the function's module either, so a function that uses Ray itself
  calls it. As for `always`, and as on the local executor, what the function
  returns is written over a file it wrote there itself: a function that
  returned `None` and relied on `never` to keep its own file now leaves `null`
  in a JSON output (#105)
- **A `materialize` value that saves no disk write is named.** On every
  executor a declared output is written to disk, so `auto`, `never` and `final`
  save no disk write, and nothing said so. `ox run`, `ox plan`,
  `ox dag`, `ox lint`, `ox explain` and `ox export` now warn once per rule,
  naming the rule, the output and the value as written, under both schemas —
  for example, rule `one` with `materialize = "never"` on output `mid.json` is
  told that the value saves no disk write and the output is written to disk on
  every executor. A rule with several such outputs names each on that one
  line, with its own value, and a rule is named once whatever the number of
  jobs it expands to. The warning goes to stderr, never to the stdout of `--json`; `ox lint --json` returns it
  in `warnings`, the MCP tool `ox_lint` among its `diagnostics`, and `ox_plan`
  and `ox_explain` in `warnings`. `materialize = "always"`, written out, gets
  none. The value is still accepted, and it does not enter the cache key: a
  workflow that keeps or drops it keeps the entries it had (#106)
- **A `when` condition that can never match is refused.** A list `"@name"` the
  configuration does not hold, an element of `values` that is not a string, a
  `field` that is no wildcard of the rule, and a `pattern` that does not
  compile were all read as `false` — as `true` under `not_in` and `not_eq`.
  The rule then produced no job, or applied to every job, and nothing was
  said: `ox lint` called the file valid and `ox plan` reported that no rule
  produced the target. Every command that loads a workflow now checks the four
  at every depth of `and`, `or` and `not`, before any evaluation, against the
  configuration it will really resolve the rules with — the `[config]` of the
  file and of its includes, the `set` of the `--profile`, then `--set`. A list
  `--set name=a,b` provides is not a mistake; `--set name=a` defines a scalar,
  which `"@name"` does not read. `ox lint` also accepts a list that a profile
  of the file sets. The commands that take neither `--set` nor `--profile`,
  such as `ox explain`, `ox query`, `ox dag` and `ox cancel`, may be reading
  the file of a run that had them: for them a missing list is a warning, and
  the MCP tools `ox_plan` and `ox_explain` return it in a new `warnings`
  field. `field` is judged against the wildcards of
  the rule's output patterns, `{config.X}` substituted, and the names of its
  `wildcard_constraints`; a rule with no output is never chosen as a producer,
  so its condition is not judged. Under `format_version = "2"` each refuses
  the file, naming the file, the rule, the key and the value, and exits like
  the other errors of that kind. **If a schema 2 file of yours is now
  refused**, the condition never did what it reads as: declare the missing
  `[config]` list, or pass it with `--set name=a,b`; quote the elements of
  `values`; spell `field` like a wildcard of an `output` of the rule; or
  repair the regular expression. Under schema 1, which keeps accepting the
  files it accepts, each is a warning on stderr, printed once, and the
  evaluation is unchanged; a rule written in a schema 1 included file keeps
  that answer even under a schema 2 root
  ([#107](https://github.com/noogram/oxymake/issues/107)).
- **Schema 1 names the rule keys it ignores.** A file without
  `format_version = "2"` read `outputs` and `command` as unknown and dropped
  them in silence: `ox lint` called the file valid and `ox run` did nothing
  and exited 0. Each rule, and the root table, whose keys the reader does not
  know now gets one warning on stderr naming them, with the closest accepted
  name when one is close enough — `outputs` proposes `output`, `command`
  proposes nothing. The keys are the ones schema 2 already enforces, so the
  two schemas cannot drift apart. The warning about schema 1 itself also
  quotes the declaration as written, ``no `ox_version` declared`` or
  `` `ox_version = "0.1"` ``, instead of the Rust debug values `None` and
  `Some("0.1")`. Warnings stay on stderr and never reach the stdout of
  `--json` ([#110](https://github.com/noogram/oxymake/issues/110)).
- **`ox subscribe --where KEY=VALUE` returns the events of the matching jobs.**
  It filtered on the tags of `job_queued`, an event no executor emits, so the
  stream was always empty. `job_planned` now carries the tags of its job — the
  scheduler emits one for every job of the run before any of them starts — and
  every later event is matched through the job it names. The log is read from
  its start to learn the tags even without `--replay`, so a job planned before
  the subscription is recognised. A subscription under a filter also ends with
  the run instead of waiting for an event its filters drop, which `--event-type
  job_planned` alone was already enough to make it wait for forever; on a run
  that has already ended, `ox subscribe` returns and points to `--replay`
  instead of waiting. Events without a `job_id`, those of a gate included, are
  dropped by a filter, and a log written by an earlier release, which holds no
  tags, is named on stderr. A native remote DAG submission emitted no
  `job_planned` at all, since it does not run the scheduler; it now emits one
  per job, which is what gives a SLURM or Ray run's events their tags
  ([#111](https://github.com/noogram/oxymake/issues/111)).
- **`ox plan --no-optimize` lists every job of the graph**, those whose output
  is already up to date included, as its help says; those have `"status":
  "cached"` in `--json`. It printed the same plan as `ox plan`
  ([#115](https://github.com/noogram/oxymake/issues/115)).

### Removed

- **`ox dag --group-by` is gone.** It was accepted, with any value, and printed
  the same graph ([#115](https://github.com/noogram/oxymake/issues/115)).
  `ox status --group-by` is a different option and keeps working.
- **The `job_queued`, `run_failed` and `run_summary` events are gone.** No
  command emitted them: a job that enters the ready queue has `job_planned`
  then `job_started`, a failed run ends with `run_completed`, and the NDJSON
  stream carries events only, with no summary line of its own. In the
  `ox-report-json` crate, `JsonReporter::finish`, which wrote `run_summary`,
  now writes nothing. `ox subscribe --event-type` refuses the three names and
  accepts every event `ox run` does emit, `job_cancelled`,
  `root_cause_detected`, `executor_message` and `job_output` included
  ([#111](https://github.com/noogram/oxymake/issues/111)).
- The unstable Rust module `ox_exec_ray::object_store` — `ObjectStoreStrategy`,
  `strategy_for_policy`, `RayObjectRef`, `ObjectManifest`, `MANIFEST_FILENAME`
  and `read_manifest`. Nothing read an object reference back, so the mapping
  from `materialize` to an object-store strategy decided nothing (#105)

## [0.11.1] - 2027-01-02

0.11.0 with one fix to the program and a corrected documentation.

**Upgrading.** `state.db` moves to schema 16 the first time 0.11.1 opens it: one
column more, for the tags of each job. A job registered by an earlier release
has no tags recorded, so `ox cancel --where` leaves it alone and names it on
stderr; cancel it by name or with `--rule`. A database that 0.11.1 has opened
was read, run and its gates approved with 0.9.2 and 0.11.0; no older release was
tried. An `ox run` of 0.11.0 that waited at a gate while 0.11.1 moved the
database carried on and finished.

**Known defects.** These are in 0.11.1 and are fixed for the next minor
release: on Ray, an output whose `materialize` is not `always` is not written
([#105](https://github.com/noogram/oxymake/issues/105)), the parent directory of an output is not created ([#118](https://github.com/noogram/oxymake/issues/118)) and a
`call` rule does not find a module beside the Oxymakefile ([#119](https://github.com/noogram/oxymake/issues/119)); a `when` that names a list no configuration sets is accepted by `ox lint`: with
`op = "in"` the rule produces no job, with `op = "not_in"` it applies to every
job ([#107](https://github.com/noogram/oxymake/issues/107)); schema 1
ignores unknown rule keys without a word ([#110](https://github.com/noogram/oxymake/issues/110)); `ox subscribe --where`
returns nothing ([#111](https://github.com/noogram/oxymake/issues/111)); a changed Nix flake keeps the cache ([#112](https://github.com/noogram/oxymake/issues/112));
`ox plan --no-optimize` and `ox dag --group-by` have no effect ([#115](https://github.com/noogram/oxymake/issues/115));
`ox translate` stops on a WDL section written on one line ([#108](https://github.com/noogram/oxymake/issues/108)) and `ox export
wdl` writes WDL that does not validate ([#109](https://github.com/noogram/oxymake/issues/109)); a local run holds the outputs declared
`materialize = "never"` in memory, and the four values of `materialize` give the
same result there ([#106](https://github.com/noogram/oxymake/issues/106), [#120](https://github.com/noogram/oxymake/issues/120)). One more is open: after
`ox gate reject`, `ox run` does not end when a job the gate held has a dependent
of its own; stop it with Ctrl+C ([#125](https://github.com/noogram/oxymake/issues/125)).

### Fixed

- **`ox cancel --where KEY=VALUE` cancels the jobs that carry the tag.** The
  filter was parsed and never read, so every running and pending job was
  cancelled, those with SLURM included, whatever was asked for. Every release
  from 0.1.0 to 0.11.0 has the defect. The filter now selects on the tags
  `state.db` records for the run that executes a job: editing the Oxymakefile
  or starting a second `ox run` does not change the tags of a running job. It
  is repeatable, all the filters must match, and it narrows `--rule` and
  `--session`. A filter that is not `KEY=VALUE`, or whose key is empty, stops
  the command before any job is touched; one that matches nothing cancels
  nothing and says so; job names and `--all` refuse it. `--where` chooses the
  jobs to cancel: a running *local* job is still stopped by signalling the
  `ox run` that owns it, and that run stops every job it has in flight, as it
  does for `--rule` and for job names. A job with SLURM is taken back by its
  own `scancel` ([#113](https://github.com/noogram/oxymake/issues/113)).
- **The documentation describes the commands and keys that exist.** The reference,
  the README, `STATUS.md` and the getting-started pages were read line by line
  against 0.11.0. The main corrections: `when` is a table with an `op` key, not a
  string; `{{` is not an escape and `{rule}` is not a placeholder; `ox run` has
  neither `--config` nor `--where`; a failed job emits `job_failed`; a run ends
  with `run_completed`, and `job_queued`, `run_failed` and `run_summary` are never
  emitted; rule `env` and named resource classes are accepted under schema 2;
  `ox translate` and `ox export` also handle WDL. In the concept pages:
  `materialize` is only usable with `always`, so rules exchange files on every
  executor ([#105](https://github.com/noogram/oxymake/issues/105),
  [#106](https://github.com/noogram/oxymake/issues/106)); there is no
  `ox run --materialize`, no `ox invalidate --since` or `--run`, no Kubernetes
  executor and no task fusion; `gpu` becomes `--gpus` on SLURM; `ox subscribe
  --where` returns nothing
  ([#111](https://github.com/noogram/oxymake/issues/111)) and a changed Nix flake
  does not invalidate the cache
  ([#112](https://github.com/noogram/oxymake/issues/112)).

## [0.11.0] - 2026-12-28

### Breaking changes

- **`retries = N` now allows N executions after the first one, and not N in
  all.** A rule that keeps failing runs once more than before: `retries = 3`
  gives four executions where it gave three, and the last message says
  `(failed after 4 attempts)` where it said `exhausted 3 retries`. `retries = 0`
  still runs the command once, and `error_strategy = { retry = N }` means what
  `retries = N` means. Snakemake's `retries` counts the same way.
  `resume = { attempts = N }` is unchanged: it counts executions, and its name
  says so (#90).
- **Results a SLURM run recorded for a rule with a `shell_executable` of its own
  were computed by `bash`.** Outside a `uv`, `nix` or `apptainer` environment the
  declared shell was dropped from the job script, so a command written for `zsh`
  either failed or — worse — succeeded under `bash` and entered the cache as the
  rule's result. The cache key names the shell and has deliberately not changed:
  those entries are still found up to date. Recompute them with
  `ox run --forcerun <rule>` (#88).
- **A Ray run now enters the environment the rule declares, runs its command
  with the rule's shell (`/bin/bash` by default), and takes `lang` as the
  program to run.** A `script`, `run` or `call` rule's `lang` used to be
  mapped — `python` ran as `python3`, `r` as `Rscript`, `jl` as `julia`,
  anything else as the shell — and is now the program itself, as it already
  was locally: a worker whose `PATH` has `python3` but no `python` fails for
  `lang = "python"`. Until now the driver handed every command to `/bin/sh`
  and applied no `environment` at all: the command ran with whatever the Ray
  worker happened to have. A worker
  that does not have the tool a rule names (`uv`, `conda`, `docker`, `nix`,
  `apptainer`) now **fails** where it used to run the command outside the
  environment and succeed. Install the tool on the workers, or drop the
  `environment` from the rule.
- **Results a Ray run recorded before this change, for a rule with an
  `environment` or a `shell_executable` of its own, were computed outside
  it.** Nothing in a cache entry says which executor made it, and the cache
  key has deliberately not changed — changing it would recompute everything
  for everybody. Those entries are therefore still found up to date.
  Recompute them with `ox run --forcerun <rule>` (#86).

### Added

- **`resources = { exclusive = true }` gives a rule a node of its own.**
  `--exclusive` could only be set for the whole workflow, through
  `[executor.slurm] extra_flags`, where it charged a whole node to every small
  step as well. `"user"`, `"mcs"` and `"topo"` are the other values `sbatch`
  takes, and `false` drops the option the configuration set. The option reaches
  `slurmrestd` as well, as the `shared` field of the request. An exclusive job
  has every core and every GPU of its nodes, but only the memory it asked for. A
  local run accepts the key and does nothing with it. Jean Zay requires the
  option for CUDA MPS, next to the `mps` feature: the guide's IDRIS section has
  an example (#89).
- **`ox plan --set` and `ox plan --profile`**, with the meaning they have for
  `ox run`: the jobs of a run with other settings, and the worst case of its
  SLURM hours, can be read before it is submitted (#96).

### Fixed

- **The `ox_plan` tool of `ox serve --mcp` reads the cache.** It answered
  `to_run` for every job and `cached: 0` whatever the project held, so an agent
  that asked what a run would do was told to recompute everything, and its
  `rule` argument was not read at all. Each node now carries `status`
  (`cached` or `to_run`) and, for a job that would run, `reason` — the words
  `ox plan --json` uses — and `to_run` and `cached` count the nodes listed.
  `rule` keeps the jobs of the rules it names, by exact name or by `/regex/`;
  an expression that does not compile is an error naming it. The decision is
  the one `ox run` and `ox plan` make: it moved to `ox-api`, which both the
  command line and the server call. The server also enters its `--workdir`
  before serving, because the paths a rule declares and the cache key are read
  from the directory of the process; a `--workdir` it cannot enter stops it
  with an error naming the directory (#98).
- **A plan read from a cache opened read-only names a deleted output.** A
  missing output leaves a marker in the cache for the comparison made after the
  rebuild, and writing it failed on a store opened read-only — so `ox_plan` and
  `ox run --dry-run` reported `no cache entry` where `ox plan` reported `output
  missing: <path>`. A reader does not make that comparison and no longer writes
  the marker; what it reports is what `ox plan` reports (#98).
- **A rule's `shell_executable` runs the command on SLURM.** The job script now
  runs it as `<shell> -c <command>`, with the shell options and the SIGTERM trap
  it would otherwise have had from the script itself, so a stopped or a resumed
  job behaves as it does under `bash`. A rule that declares no shell keeps its
  job script byte for byte (#88).
- **A Python `run` block on SLURM has the objects it has elsewhere**: `input`,
  `output`, `params`, `wildcards`, `threads`, `resources` and `log`. The job
  script left them out, so the block stopped with a `NameError` after its wait
  in the queue. A `call` rule, which always failed there, is now refused before
  anything is submitted: `ox run` names the rule and what to write instead. A
  rule that is up to date, or that declares `executor = "local"`, stops nothing
  (#101).
- **A result is cached under the inputs it was computed from.** `ox run` hashed
  a job's inputs when it decided whether the job had to run and kept those
  hashes for the whole run. A job can start long after that decision — waiting
  for a slot, or in SLURM's queue — and an input that changed in between was
  computed with its new content and recorded under the old one; when the old
  content came back the next run called the job `cached` and kept the wrong
  output. A memoized input hash now counts only while the file still has the
  size and the modification time it was hashed with, and a job whose inputs
  changed between its last check and its end is **not** recorded: a warning
  names the job and the input, and the next run computes it again. The same
  holds from the submission on for a job of `--executor ray --follow`, and from
  the job's own start for one that a mixed run takes over from SLURM. An input
  that was only touched has the same content, so it costs nothing (#95).
- **`ox run` no longer says that a SLURM run ignores `retries`.** A **mixed**
  run — one with a rule that declares `executor = "local"` — is driven by the
  scheduler, which submits a failed job again and writes its `benchmark`; only a
  detached run applies neither. The warning is printed for a detached run alone,
  it now names `benchmark` too, and the guide says which run applies what
  (#88, #90).
- **The reference lists every key a rule accepts.** The table of rule fields
  held 18 of the 31, and said nothing about `description`, `error_strategy`,
  `expand`, `log`, `param_files`, `retries`, `shell_executable`, `source_line`
  or `timeout`. Each key now has a row saying which executors apply it, `retries`
  and `error_strategy` are documented with the delay between two attempts, and a
  test compares the table with the keys the format accepts in both directions
  (#91).
- **`--set` and `--profile` reach the default targets and the resources.** The
  rules were resolved with these options, and the targets with the `[config]`
  of the file. `ox run --set work=other` stopped, because no rule made the old
  path, and `ox run --set sample=c` built the samples of the file and
  exited 0. A target written with `{config.X}` had the same defect, and so had
  a resource: with `mem = "{config.mem}"`, `--set mem=8G` changed the command
  and not what the job asked for. `--set cache_validation=…` had no effect
  (#96).
- **A `--set` argument without `=` is refused, and one with a comma reaches a
  key that holds a single value.** Both used to be ignored: with `gpus = "0"`
  in the file, `--set gpus=0,1` ran the commands with `0` (#96).
- **A job `--forcerun` names gives `forced` as its reason.** It said
  `upstream rebuilt`, even without an upstream. The jobs that run because of
  it still do (#92).
- **A command that only reads creates nothing in a project that never ran.**
  `ox plan`, `ox run --dry-run`, `ox explain`, `ox query`,
  `ox check-consistency` and the tools of `ox serve --mcp` left an empty
  `.oxymake/cache/cache.db` behind (#92).
- **`ox run --json` writes nothing but JSON on stdout.** What it says about
  the cache, the selection and the files touched
  (`Cache: 1 of 3 job(s) up-to-date, skipping.`) went there too, so the output
  of a second run could not be parsed. It goes to stderr.
- **`--executor ray` applies `environment`, `shell`, `timeout` and
  `retries`.** They used to do nothing, without a word, while the result
  entered the cache under a key naming them. Now: the command is the one the
  local executor would run — the same shell, and the same interpreter for a
  `script`, a `run` or a `call` rule, decided in one place; an environment
  that has to be built (a conda YAML file, the virtual environment of a uv
  project) is built on the node once per run, per node and per content, under
  a lock, because several tasks building one environment at the same time
  destroy it; a `timeout` sends SIGTERM to the command's process group and
  SIGKILL to what is left of it after the grace period, and fails the task
  naming the limit; `retries = N` becomes
  Ray's own `max_retries = N` with `retry_exceptions=True`, for the same number
  of executions the local scheduler gives. `apptainer` or `singularity` is chosen
  by what the *worker* has. What is still not applied — `benchmark`, and
  `error_strategy = "ignore"` or `"finish"` (on Ray a failed task fails the
  tasks that depend on it, the independent rest of the graph still runs, and
  the run ends non-zero) — is named on stderr before the submission, with
  `--dry-run` too, as a SLURM run already did (#86).

- **A rule that declares `environment = { docker = … }` can read and write
  files.** The container used to be started with nothing bound and no working
  directory: a rule's output was written inside the container, `--rm` removed
  it, and the job failed with `output not produced`; an input was not visible
  either, so no rule with a file output could succeed. The project directory
  is now bound at its own path and is the working directory, the command runs
  as the calling user (so the outputs do not belong to root on Linux; that
  user is the container's root under rootless Docker, which `docker info`
  tells), `HOME` is set to `/tmp` inside the container unless the rule
  declares its own, and the container is started with `--init` and a name of
  its own so that a job stopped by its `timeout` or by Ctrl+C leaves none
  behind. A project path containing a `:` — which `docker` reads as the
  separator of `--volume` — is refused by name. Nothing else is bound: a file
  outside the project is yours to copy in or to bake into the image (#87).

- **`--warm-workers` keeps the rule's environment.** With `fork` or
  `persistent`, a `call` rule declaring `conda`, `docker`, `nix` or
  `apptainer` had its worker started as `python3 <script>` on the host — the
  function ran outside the environment while the result entered the cache
  under a key naming it, so a later run without the flag found that result up
  to date. The worker is now started by the same wrapper a cold job uses, with
  what each tool needs to pass the protocol's stdin and stdout on
  (`--no-capture-output` for `conda run`, `--interactive` for `docker run`).
  Only `uv` was right before. Recompute what a warm run produced for such a
  rule with `ox run --forcerun <rule>` (#93).

- **A mixed run records its SLURM jobs, so `ox cancel`, `ox status` and the
  next `ox run` find them.** A run where a rule declares `executor = "local"`
  is driven by the scheduler, and the number `sbatch` answered was only kept
  in memory: an `ox` that died left a job with SLURM that nothing could name —
  `ox status` knew nothing of it, `ox cancel` reported success without asking
  SLURM, and the next `ox run` submitted the same work a second time. Each job
  is now recorded the moment `sbatch` answers — number, log, and what the job
  computes — and the submission lock is held only for that moment. The same
  command then **takes the job over** rather than submitting it again: a job
  SLURM still has is waited for, one that ended meanwhile is settled and cached
  as after a detached run, and the refusals that protect a takeover (a changed
  rule, an input changed after the job started, `--forcerun`, an upstream that
  must run again) still apply, also to a job another `ox` submitted after this
  run had started. A run with another executor keeps refusing to start while a
  job of its graph is in flight, and so does one in which the job's rule has
  become `executor = "local"`. If the number cannot be recorded, or if another
  `ox` took the job over while this one was stopped, the job is cancelled at
  once and the run fails naming it (#85).
- **A run that submits elsewhere no longer takes over the jobs in flight.** The
  number of a job means something only to the SLURM that gave it. With another
  `--slurm-api` address than the earlier run, or with one of the two using
  `sbatch`, `ox run` moved the rows of the jobs in flight to its own address,
  where `ox status` and `ox cancel` then asked about other jobs. It now submits
  nothing and names both ways (#85).
- **An interrupted mixed run submits nothing more, and does not lose a job
  SLURM would not cancel.** After Ctrl+C the jobs that wait their turn are not
  submitted, and the one `sbatch` has at that moment is cancelled as soon as it
  has a number. A job whose cancellation SLURM refused or did not confirm stays
  recorded as running; the run says how many `may still be with SLURM`, and
  `ox status` and `ox cancel` reach them. SLURM is told once: the same
  `scancel` used to be repeated every ten seconds until the job had ended (#85).
- **Ctrl+C during a submission no longer loses a job.** A terminal sends Ctrl+C
  to `sbatch` as well, which could die after SLURM had taken the job and before
  printing its number: a job `ox` could not name. `sbatch` is now left to
  answer and its job is recorded. A run that hands its whole graph to SLURM
  then stops, says how many jobs were submitted and exits 130; a `SIGTERM` used
  to let it submit the rest. A second Ctrl+C stops `sbatch` too, and the run
  says so (#85).
- **`ox cancel <job>` reaches a SLURM job of a run that is still going.** It
  cancels the job by its number, with its dependents, and sends no signal on
  its behalf: the `ox` waiting for it keeps its other jobs and ends as a run
  with a cancelled job does. A job SLURM has completed by then is named and left
  to that `ox`. A job that runs on the submitting host keeps the `SIGTERM` it
  had. Both the summary line and `--json` now say what was done to each job
  (#85).
- **`ox cancel` of a job that has not started keeps it from starting.** The run
  in progress used to start it all the same when its turn came, on this host or
  on SLURM. It now ends the job as cancelled, with its dependents, and goes on
  with the others. The next `ox run` that wants the job runs it (#85).
- **A run with cancelled jobs exits 1**, as the documentation says. Only a
  failed job made it do so: a run whose gate had been rejected exited 0 without
  its targets (#85).
- **A cancelled job is not tried again.** SLURM reporting a job CANCELLED was
  read as an ordinary failure, so a rule with `retries` resubmitted it right
  after `ox cancel`. A cancellation is now terminal whatever the retry count,
  for the job and its dependents. A time limit, a lost node, a preemption and
  memory stay failures that `retries` applies to (#85).
- **While an `ox` waits for a job, it alone writes that job's end.**
  `ox status`, `ox cancel` and another `ox run` report what SLURM says about
  such a job and leave its row and its run open — `ox status` prints `ended at
  SLURM, not yet recorded`, and gives SLURM's answer as `slurm_state` in
  `--json --units` — instead of settling it under the process that is waiting
  for it. A cancellation `ox cancel` makes itself is still recorded by
  it, as before. The run of an `ox` that died is closed once a new run has
  taken its jobs over (#85).
- **`ox status` tells a queued SLURM job from an abandoned one.** A job waiting
  in SLURM's queue is `pending`, with its number, whether the `ox` that
  submitted it is alive or dead; `--units` names `local` as the executor of the
  jobs of a mixed run that run on this host, before they end too (#85).
- **The hours of a SLURM job in a mixed run come from accounting.** They are
  read with the job's end, so such a job counts in `hours_unknown` only when
  accounting reported no allocation, as a detached run's job does (#85).

## [0.10.0] - 2026-12-26

### Breaking changes

- **A rule's resources now override `[executor.slurm] extra_flags`.**
  `extra_flags` is configuration, and it used to be written last in the job
  script, so `sbatch` kept it and it beat the rule. An entry is now read the
  way `sbatch` reads the line — split into words, then walked as options,
  several per entry if you like — and whichever options of the resource table
  it names, in whatever spelling (`-C x`, `-Cx`, `--constraint x`,
  `--constraint=x`), apply at configuration precedence, so the rule wins. Any
  other option still reaches the script as written (#70).
- **A SLURM run asks the controller every 30 seconds, not every 5.** Both
  `ox run --follow` and a mixed run now wait `poll_interval` between two
  questions (30 seconds by default, growing to 120 while no job changes state),
  where the interval used to be a fixed 5 to 60 seconds. The cost is latency,
  not accuracy: the end of a job that takes two seconds is seen up to 30
  seconds after it happens. On a cluster of one's own, set
  `poll_interval = 5` — or lower — in `[executor.slurm]` (#70).
- **A `token_cmd` is no longer sent to an address its own file does not name.**
  `ox status`, `ox cancel` and `ox run` read every SLURM run of the project,
  whichever workflow file is on the command line, and they used to mint a token
  with that file's `token_cmd` for every recorded `api_url`. A file's
  `token_cmd` now authenticates only an address the file names, or any address
  when the file names none; for another address `SLURM_JWT` is used if it is
  set, and otherwise that address is not asked at all and the command names it.
  The runs at every other address are still read; a run whose own jobs sit at
  an unreadable address stops instead of running under them; `ox status --run`
  fails for such a run instead of reporting its jobs as pending; and
  `ox cancel` cancels the jobs at the other addresses, leaves these rows
  untouched and ends in an error, rather than mark a row `cancelled` while
  SLURM still runs the job. `--slurm-api` is the operator naming an address for
  that command, so `ox run` both submits to it and reads the jobs it left there
  with the file's `token_cmd`; `ox status` and `ox cancel` have no such option,
  and read a run sent elsewhere only with `SLURM_JWT` (#70).
- **A rule's `mem_gb` is now sent to SLURM**, as `--mem`. It used to be ignored,
  so a job ran with the memory of the partition. On a site that refuses this
  option, set `omit_flags = ["--mem"]` in `[executor.slurm]` (#70).
- **A SLURM job script no longer loads a module for the tool of an
  environment.** `module load conda || true` and `module load uv || true` are
  gone from the generated script. A site that provides `conda`, `uv`,
  `apptainer` or `nix` through a module system must now load it in the shell
  that runs `ox run`: `sbatch` propagates that environment to the job by
  default (`--export=ALL`), and `ox run` needs the tool on its own `PATH`
  anyway, to prepare the environment before submitting. With `slurmrestd`,
  which carries an explicit environment rather than the submitter's, name what
  the module sets in the rule's `env` table (#73).
- **A `conda` environment described by a YAML file is created once by
  `ox run`, not by every job.** The local wrapper used to run `conda env
  create … --yes || conda env update … --prune` in front of each command, and
  `--yes` *removes* an environment that is already there and builds it again —
  under the jobs still running in it. `ox run` now prepares a `conda` file
  once, before the first job, with `conda env update -f <file> -n <name>
  --prune` alone, local runs included; the command itself is the same
  `conda run --no-capture-output -n <name> …` as for a named environment. Not
  for an executor that builds the environment on its own workers — Ray and
  Kubernetes are given the file. A library caller that dispatches jobs without
  `ox run` must create the environment itself (#73).
- **`docker` and an image named by a URI are refused on SLURM.** A job that
  declared `docker = "…"` used to be submitted, write `WARNING: Docker executor
  on SLURM — using apptainer exec <image> instead` in its own log, and then run
  outside the image: the script set a variable nothing read. `ox run --executor
  slurm` now stops before the first `sbatch` and names the rule. An `apptainer`
  value that is a URI (`docker://…`) is refused the same way: pull the image to
  a file first. Both remain legal for the local executor and for a rule with
  `executor = "local"` (#73).
- **A SLURM job that does not write a declared output now fails.** It used to
  count as completed when its command exited 0, and SLURM started the jobs that
  needed the file. The job now checks its outputs, names the missing one in its
  log and exits 1, as a local run does. A rule that declares a file it does not
  always write no longer passes on SLURM (#73).

### Added

- **A sweep of one rule is submitted as one SLURM job array.** Several instances
  of one rule, submitted in the same run with the same `sbatch` options, now go
  to SLURM as a single `sbatch --array`, within the site's `MaxArraySize` (read
  from `scontrol show config`). Jobs join one array when they wait for exactly
  the same jobs — a training then its evaluations, or nothing at all, which is
  the plain sweep — or when each waits for a task of its own in one upstream
  array, which `aftercorr:` pairs task for task, the upstream's indexes and
  their holes included. The paired arrays have ten tasks at most, the number
  SLURM follows one by one: beyond it, a task whose upstream failed could start.
  Everything else keeps one `sbatch` per job, with `afterok:<array>_<index>`
  where the upstream is a task. Nothing else about a job changes: each task
  keeps its own directory, `job.sh`, `started`, `ended`, log, `state.db` row and
  cache entry, so `ox status`, `ox logs` and `ox cancel` work on one task,
  cancelling one leaves the others, and a later run submits again only the tasks
  that failed. A rule that declares `resume` may be submitted in an array. Turn
  arrays off with `[executor.slurm.job_array] enabled = false`, and cap how many
  tasks of each array run at once with `max_concurrent`. `--slurm-api` keeps one
  submission per job. A site that limits how many jobs one may submit at once
  counts every task of an array, and refuses an array over that limit whole: the
  message `ox` prints then says so, and names the setting that submits the rule
  one job at a time (#75).
- **A rule can say how many executions a SLURM job may use, so that work longer
  than one allocation resumes instead of being lost.**
  `resume = { attempts = 10, notice = "5m" }` beside a `time` resource bounds
  the hours one job may use — ten executions of twenty hours, and no more — and
  asks SLURM to tell the command five minutes before each limit. The directives
  carry `--requeue`, `--open-mode=append` and `--signal=B:USR1@300`, and a
  `slurmrestd` submission carries their REST fields. Each execution is given
  `OX_ATTEMPT`; once the notice has been received and the command has ended, the
  work is unfinished when the exit code is not zero or a declared output is
  missing, and then the script calls `scontrol requeue` and records nothing, so
  the job keeps its first inputs record, its outputs, its checkpoints and one
  log. A command still at work when the limit comes is stopped and resumed too.
  The script asks the controller whether the limit is what stops the job
  (`scontrol show job`, `Reason=TimeLimit`): a cancelled job is not resumed, a
  job whose limit was changed while it ran is, and a SIGUSR1 sent by hand long
  before the end asks for a checkpoint and nothing more. With no attempt left
  the job fails, whatever the command's exit code, and says
  `ox: time limit reached, 10 attempts of 10 used`. `ox plan` and
  `ox run --dry-run` give the worst case per rule, and `ox status` the last
  execution that started. `resume` is not part of the cache key, and only SLURM
  acts on it (#72).
- **The hours of a job SLURM ran more than once are those of every
  execution**, whether it was requeued after its time limit, a node failure or
  a preemption, or cancelled while it waited to run again. `ox history
  --run-id ID --json` gives the number of `executions`, and `state.db` holds it
  from schema version 15, empty on rows written before (#72).
- **`ox run --executor slurm` prepares the environment a rule declares, before
  the first submission.** Compute nodes on many sites, Jean Zay among them,
  have no internet access, while the submitting host has one and shares the
  project and the home directory with them. So the resolving and downloading
  happens there, once per distinct environment of the jobs about to be
  submitted — `uv run -- true` for a project, `uv run --with-requirements F --
  true` for a requirements file, `conda env update --prune` for a `conda`
  file, `conda run … true` for a `conda` environment that must already
  exist, given by name or by path, `nix develop EXPR -c true`, the existence of
  what an `apptainer` image names — and the job script
  then runs the command inside the environment with nothing left to resolve
  (`uv run --no-sync --offline`, `uv run --no-sync --offline
  --with-requirements`, `nix develop --offline`, `apptainer exec`, or
  `singularity exec` on a site that has only that name). A container is given
  the project directory (`--bind "$PWD"`). The variables the rule
  declares that a tool of the environment may read — `PATH`, `HOME`, and names
  beginning with `UV_`, `CONDA_`, `NIX_`, `APPTAINER_`, `SINGULARITY_` or
  `XDG_` — are given to the preparation too, so that a `UV_CACHE_DIR` naming a
  directory the nodes can read is the cache the job then reads from; two jobs
  share one preparation when their environment and those variables agree. A
  failure stops the run before the first `sbatch` and names the rule, the
  environment and the command; `ox run` prints one line per environment it
  prepares. A run whose jobs are all cache hits prepares nothing (#73).
- **`ox history` says how many GPU and CPU hours a run used.** `sacct` is now
  asked for `AllocTRES` and `TotalCPU`, so each SLURM job records the CPUs, the
  GPUs and the site's billing unit it was allocated, and how long it held them.
  `ox history --json` reports `cpu_hours`, `gpu_hours`, `billing_hours` and
  `hours_unknown` for a run, `ox history --run-id ID --json` the same three
  hours for each job, and the text output adds one `used:` line under a run
  that has any. A figure the source does not report is `null`, never zero, and
  a site's own accounting remains the reference: CPU hours follow the unit the
  site counts in, threads on a site with simultaneous multithreading and cores
  elsewhere. Jobs a time limit or a cancellation stopped count their hours like
  any other, and `ox status` now reads the accounting of a job `ox cancel`
  stopped, which fills in the node it ran on as well (#74).
- **A project on a shared filesystem is supported.** `state.db` and `cache.db`
  read the kind of filesystem they are on and take SQLite's rollback journal
  on a network one (NFS, Lustre, GPFS, CIFS/SMB, BeeGFS, CephFS, AFS, PanFS,
  9p) instead of the write-ahead log, which needs memory shared between the
  processes that open the database and so does not work between hosts. Several
  login nodes can therefore share one project, as far as that filesystem's
  file locks reach. A database left in WAL mode is converted the first time an
  `ox` command opens it alone; a command that finds another process using it
  says so once and carries on in WAL rather than refuse. `ox run` prints one
  line when the rollback journal is in use; the reading commands print
  nothing. Checked between two login nodes on Lustre mounted with `flock`: two
  `ox run` started together ran each job once, at a cost of about 40 ms a job;
  nothing was measured on NFS or GPFS (#71). **Upgrade every host of a shared
  project together:** 0.9.2 and earlier switch the database back to WAL every
  time they open it, so one old `ox` left on a login node undoes the
  conversion for everyone.
- **A mount that serves no file lock now says what to ask the site for.**
  SQLite answers a refused lock call with one of four extended codes
  (`SQLITE_IOERR_LOCK`, `_RDLOCK`, `_UNLOCK`, `_CHECKRESERVEDLOCK`), and only
  those: `ox` turns them into a message naming the filesystem, the path and
  what to ask for — the `flock` mount option on Lustre, the lock service
  (`lockd`, `statd`) or NFS version 4 on NFS. A full quota or a server that
  went away stays the error it is. The databases then fail to open, so a
  SLURM run stops and a local run goes on without cache or history. A mount
  whose locks stop at the node (`localflock`, `nolock`, `local_lock`) warns
  once: use one login node. The SLURM submission lock, which takes `flock`
  where SQLite takes `fcntl`, gives the same message and the same warning
  (#71).
- `OX_SQLITE_JOURNAL=wal|rollback` forces the journal of both databases, for a
  filesystem OxyMake does not recognise or to keep the write-ahead log on one
  it does. Any other value is an error. Unstable; see
  `docs/format/env-vars.md` (#71).
- `ox_core::filesystem`, a new module: the kind and mount options of the
  network filesystem a path is on, the journal that follows from it, and how
  far that mount's file locks reach. Unstable (#71).
- A rule can choose its SLURM account, node feature and threading: `account`,
  `constraint` and `hint` join the keys a rule's `resources` accepts, with the
  same precedence as `partition` and `qos` — the rule overrides
  `[executor.slurm]`. `hint` takes any value `sbatch` takes; a run submitting
  through `slurmrestd` accepts only `"nomultithread"`, the one hint that API can
  be given. A workflow can therefore prepare data on CPU nodes and train on GPU
  nodes of a named generation, charged to different accounts (#70).
- A rule's resources now reach SLURM through `slurmrestd` as well. A job is
  submitted with one option list, computed once from the configuration and then
  the rule; the job script writes it as `#SBATCH` directives and a REST request
  fills `cpus_per_task`, `memory_per_node`, `memory_per_cpu`, `time_limit`,
  `tasks`, `tasks_per_node`, `nodes`, `constraints`, `account`,
  `threads_per_core`, `tres_per_job` and `tres_per_node` from the same values.
  Until now a REST submission carried only the partition, account and QoS of
  `[executor.slurm]`, and every job ran with the partition's defaults (#70).
- `ox run --executor slurm` names, once per rule and per key, every key of a
  rule's `resources` that the SLURM backend does not use, with or without
  `--dry-run`. It is a warning, not an error: a named token such as `api_slots`
  is a legitimate resource that a local run and `--resource-budget` still
  count. A run that reaches `slurmrestd` also says, once, which `extra_flags`
  entries it cannot send (#70).
- `ox run --dry-run --executor slurm` shows the SLURM options of each job, as a
  `slurm:` line in the text output and as `slurm_options` in the `dry_run_job`
  event of `--json` (#70).
- `poll_interval` in `[executor.slurm]`: seconds, a whole number of at least 1,
  30 by default. It is the shortest time between two questions one `ox` process
  asks SLURM, for `--follow` and for a mixed run alike, and the time grows to
  four times it while no job changes state. Anything that is not a whole number
  of at least one second is an error when the Oxymakefile is read (#70).
- `omit_flags` in `[executor.slurm]`: SLURM options this site refuses, never
  sent on either path. For instance Jean Zay rejects `--mem` and
  `--mem-per-cpu`, where memory follows the cores, so
  `omit_flags = ["--mem", "--mem-per-cpu"]` lets a graph that declares its
  memory run there; the rule keeps the value for a local run and for
  `--resource-budget`. Each entry is one long option name with no value, and
  anything else is an error when the Oxymakefile is read. Dropping an option
  this way is silent and `--dry-run` does not show it (#70).
- A SLURM run (`ox run --executor slurm`) refuses a resource value it cannot
  turn into an option before submitting anything, instead of dropping it: a
  memory size or time limit it cannot read, a value holding a line break, or —
  with `api_url` only — a `hint` other than `"nomultithread"` (#70).
- A job with no time limit is submitted as one: `time = 0`, `"UNLIMITED"` and
  `"INFINITE"` all mean no limit, written `--time=UNLIMITED` on the script and
  as an infinite `time_limit` through `slurmrestd` (#70).
- A SLURM run can be submitted, left, and resumed. `ox run --executor slurm`
  returns once the jobs are with the cluster, and nothing has to stay alive on
  the login node. `ox status`, `ox cancel` and the next `ox run` each ask SLURM
  what became of the jobs recorded in `.oxymake/state.db`, record how they
  ended — exit code, times, node, peak memory — in state and in `ox history`,
  and close the run once its last job has ended (#68).
- A job that SLURM completed is recorded in the cache, so the next run skips it
  instead of recomputing it. The entry is written only when the job's
  definition is still the one submitted, its inputs have not changed since it
  started and its outputs are still those it left. `ox run --follow` records it
  as the job ends; a detached run's jobs are recorded by the next `ox run`.
  `ox status` never writes to the cache (#67).
- `ox run --executor slurm` adopts the jobs an earlier run left with SLURM
  rather than submitting them again, and makes the new jobs that need them
  depend on them. With `--json`, `run_submitted` counts them as
  `in_flight_jobs` (#68).
- `ox cancel` records the jobs SLURM has already finished, then cancels the
  rest with `scancel` before it marks any job cancelled locally, so a refused
  `scancel` fails the command and leaves the jobs findable. It reports how many
  it cancelled, as `slurm_cancelled` with `--json` (#68).
- `ox logs <job>` shows a SLURM job's own output, while it runs and after it
  ends, and `ox logs -f` follows it (#68).
- `staging_dir` expands a leading `~` and each `$VAR` or `${VAR}`. A name that
  is not set is an error reported before anything is submitted, instead of a
  directory literally named `$VAR` (#68).
- `ox clean` refuses to clear the execution state while `state.db` holds jobs
  submitted to SLURM that have not ended: it names them and points to
  `ox status` and `ox cancel`. No cluster is queried to decide it. `--force`
  clears them anyway — the way out for a copy of a project that no longer
  belongs to that cluster. `ox clean --state`, the escape hatch for a corrupt
  database, is unchanged (#67).

### Changed

- A mixed SLURM run asks about all its jobs at once. A rule with
  `executor = "local"` keeps `ox` alive and gives every SLURM job its own wait,
  and each of those waits used to run `sacct` for its one job: seven jobs made
  more than one query a second on a controller shared by a whole site. The jobs
  in flight now share one round — whichever of them finds the last answer too
  old asks about all of them, and the others read that answer. A job submitted
  between two rounds waits for the next one, a failed query still says nothing
  about any job, and a job neither `sacct` nor `squeue` knows is still asked
  about in two rounds before it is declared lost, counted per job and per round
  (#70).
- A SLURM `--time` directive is written from the limit in whole minutes
  (`01:30:00` for `time = "90"`), and seconds round up rather than down. SLURM's
  own limit counts whole minutes, so a job keeps at least the time it asked for.
  A memory size that is not a whole number of megabytes rounds up the same way,
  as `sbatch` rounds up a size in kibibytes (#70).
- `resource_mapper` is gone from `ox-exec-slurm` (unstable); `job_options`
  replaces it, and computes one option list per job for both submission paths.
  `SlurmDirective` moved with it. `SubmitParams` and `ArraySubmitParams` carry
  an `options` field, and `JobDescription` gained the fields listed above (#70).
- `StateBackend::register_edges` (unstable) takes the jobs of the graph being
  registered as well as its edges, and replaces the edges into those jobs. An
  implementation keeps the insert and adds the delete; a caller passes the job
  ids it registered (#67).
- The default SLURM staging directory moves from `/tmp/oxymake-slurm` to
  `.oxymake/runs` inside the project. `/tmp` is local to one host on most
  clusters, which put a detached run's scripts and logs where the submitting
  host could not read them. `SlurmConfig::default()` carries the same path,
  relative to the working directory. **After upgrading**, check that the compute
  nodes can read the project directory; if they cannot, set `staging_dir` to a
  path they can (#68).
- A SLURM job now writes one log, `slurm-<slurm-job-id>.log`, holding standard
  output and standard error together, where it used to write
  `slurm-<slurm-job-id>.out` and `.err` side by side. `ox logs` reads it through
  the path recorded at submission (#68).
- When SLURM cannot be read and a job of the graph may still be out there,
  `ox run` runs nothing and changes nothing in `state.db`, whatever executor it
  was asked for. Those jobs will still write their outputs, and the submission
  IDs in `state.db` are the only way back to them. The error names the jobs and
  `ox clean --state-only --force`, which forgets them for a copy of the project
  that no longer belongs to that cluster. A run with another executor also
  refuses when SLURM answers that it still has a job of the graph. A run that
  would re-run a job still in flight — because of `--forcerun`, a changed rule,
  an input changed after the job started, or an upstream job that has to run
  again — stops before submitting anything and names the job and
  `ox cancel <job>` (#67, #68).
- The dependents of a failed job are cancelled by SLURM
  (`--kill-on-invalid-dep=yes`) instead of waiting in the queue for ever with
  `DependencyNeverSatisfied`. The next run submits the failed job and its
  dependents again, and skips the jobs that succeeded (#68).
- A submission that a site limit cuts short no longer loses what SLURM already
  accepted: those jobs keep running, the error says how many there were, and
  running the same command again submits only the others (#68).
- `ox-exec-slurm` (unstable): `JobArraySpec`, `job_script::generate_array`,
  `slurm_cli::sbatch_with_deps` and `slurm_cli::sacct_array` are gone.
  `slurm_cli::submit` takes the dependencies of a submission, arrays included;
  `job_script::array_script` writes an array's script; `job_array` exports
  `Candidate`, `Task` and `Unit` beside `JobArrayConfig`, whose `enabled` is now
  true by default and which gained `max_array_size`. The SLURM job identifier of
  `SacctRecord`, `Submission`, `SlurmError::JobNotFound` and
  `SlurmError::NodeFail` is a `SubmissionId` rather than a `u32`.
  `ox-format`'s `SlurmExecutorToml` gained a `job_array` field, and
  `ox-state`'s `StateDb` a `record_submissions` method, which records the
  submissions of one `sbatch` in one transaction: `SubmissionContext`'s
  `on_submitted` is called once per `sbatch` with all of them, rather than once
  per job (#75).
- **`[executor.slurm] max_submit`, `poll_interval_min` and `poll_interval_max`
  now say what replaces them.** They were documented and never read; a workflow
  in format 1 ignored them in silence and format 2 refused them as unknown
  keys. Format 1 now warns and names the replacement, and format 2 refuses the
  key by that name: `max_submit` became `[executor.slurm.job_array]
  max_concurrent`, which caps the tasks of one array rather than the
  submissions of a run, and the two `poll_interval_*` keys became
  `poll_interval` (#75).
- **The submission identifier `ox` records for a SLURM job may be a job array
  task.** `state.db` has always stored it as text; it is now read as `1234` or
  as `1234_7`, which is how SLURM names one task of an array and what `sacct`,
  `squeue -r`, `scancel`, `scontrol` and `--dependency=afterok:` all take. A row
  of any other shape no longer passes as a job: `ox cancel` stops and names the
  row rather than mark it cancelled without reaching SLURM. `ox` asks the queue
  with `squeue -r`, so a task answers for itself instead of the range its array
  still has pending. A task that an upstream failure removed from an array —
  which `aftercorr` with `--kill-on-invalid-dep=yes` never creates — or one of
  an array cancelled before it started, is recorded as cancelled rather than as
  a job SLURM lost. Accounting holds one row for a whole range of tasks that
  never started, `36_[0-4]`, which a question about `36_1` never finds, so `ox`
  asks `sacct --array` about the array of a task no query answered for; and a
  task that answers none of them, and whose log SLURM never opened, did not run.
  A task that ran is judged on its own record, exactly as a job of its own is
  (#75).

### Removed

- `ox_exec_slurm::job_script::unapplied_environment` is gone: there is no
  longer an environment a job script does not apply. What command enters an
  environment is answered by the new unstable `ox_core::environment` module,
  which both backends ask (#73).
- `SlurmExecutor::poll_status_with_record` is folded into `poll_status`, its
  only caller. `meta.json` no longer carries `job_mapping`: submission IDs live
  in `state.db`, which is what every command reads (#67).
- `OX_JOB_ID` and `OX_WC_<wildcard>` are no longer documented as variables a
  command may read. No job ever had them: they were written by a script no
  command submitted. Declare what the command needs, `env = { SAMPLE =
  "{sample}" }` (#75).

### Fixed

- **A signal to the batch shell now reaches the program, wherever it stands.**
  A job asked for a checkpoint with `--signal=B:USR1@<notice>` or `scancel
  --batch --signal=USR1` used to be stopped by it: the script ran the command
  itself, so the signal ended the script, and the program with it. The script
  now gives `HUP`, `INT`, `QUIT`, `USR1` and `USR2` once to each program of the
  command that catches, blocks or ignores it — under `cd data && python
  train.py`, `bash train.sh`, a pipeline, a launcher of several processes, or
  a declared environment, whose wrapper is not a program of the command — and
  stops the whole command when none of them has decided anything. Nothing is
  recorded while a program the script told is still alive (#72).
- **A program is told that its SLURM job is being stopped, and has time to save
  — a rule whose command runs a script included.** Where SLURM tracks processes
  by cgroup, its default, it sends `SIGTERM` to the batch script and to the
  tasks of `srun`, and to nothing else: at the time limit and on `scancel`, the
  script used to end at once and the program was killed without a word. The
  script now passes the signal on in order. The programs that handle it are told
  first and waited for, until SLURM's `SIGKILL`. The shells above them —
  `bash train.sh`, a sub-shell, the shell of a wrapper — are held with `SIGSTOP`
  while those programs save, so that no `trap … EXIT` copies results back or
  deletes a scratch directory under a program that is still writing, and no next
  command of the script runs; each is given `SIGTERM` and then `SIGCONT` once
  the programs have ended, and its `trap … EXIT` runs there. What reads a
  program's output — `| tee log`, `| gzip > log.gz`, `python train.py | zstd >
  ckpt.zst` — is left to end by itself, so its last line is written. A monitor in
  the background is stopped last, rather than hold the node. `srun` is waited for
  and never told. Where SLURM tells every process itself the script passes
  nothing on, and waits for everything left in its process group instead of
  ending while a program still writes. The shell `ox` puts inside a wrapper
  carries `trap "exit 143" TERM` for the same reason (#72).
- **A `uv` project in a sub-directory is entered.** `environment = { uv =
  "env/pyproject.toml" }` left the command outside the project on both
  executors: uv looks for a project from the working directory upwards and
  found none, so the interpreter was the one on `PATH`. When the declared path
  has a parent directory, `--project <parent>` is passed — to the command, to
  the preparation and to a warm worker alike — and the working directory is
  unchanged. A declared project file must exist on the submitting host of a
  SLURM run, as a requirements file must — a local run still leaves that to uv
  (#73).
- **`conda run` is given an option it has.** The local executor ran
  `conda run --no-banner …`, which conda refuses (`unrecognized arguments`,
  exit code 2), so a rule with a `conda` environment never ran locally at all.
  It now runs `conda run --no-capture-output -n <name> …`: without that option
  `conda run` holds the command's output until it ends (#73).
- **A container run locally always sees the project directory.** `apptainer
  exec` mounts the current directory only when its path is in the image or can
  be made there, and otherwise starts the command in the home directory, where
  the outputs land. The wrapper now passes `--bind "$PWD"` (#73).
- **A SLURM job runs in the environment its rule declares, and its outputs are
  cached.** The job script wrapped nothing but `conda`, so the command ran
  outside the declared environment — or the job tried to install packages from
  a node with no network. The script now enters the environment, and these jobs
  are cached like any other. A `conda` value naming a YAML file used to be
  activated as if it were an environment name, which fails; the environment the
  file describes is now created before submission and activated by its own name
  (#73).
- `ox status` reads SLURM whatever `staging_dir` is set to, and shows a job as
  running or as queued with its SLURM job ID. It used to leave every job of a
  detached run `pending` for ever, whatever the cluster said (#68).
- `ox cancel <job>` reaches a job whatever the workflow's default targets
  select, and cancels the dependents that were submitted with it. Selecting by
  name used to rebuild the graph of the default targets alone: a job submitted
  through an explicit target could not be cancelled by name at all, and a job
  inside that graph was cancelled while its dependents outside it stayed
  queued — with SLURM, an allocation left in the queue that nothing could
  reach. A name is now read against `state.db` first, any other name resolved
  with that path as the target, and the cascade follows the edges `state.db`
  recorded at submission. Registering a graph replaces the edges into its own
  jobs, so a dependency the workflow no longer declares stops making the
  cascade reach a job that never waited for it (#67).
- A failed job carries the node it ran on, in `ox status --json --units` and
  in `ox history`: the node was recorded for completed jobs only, so the first
  thing one looks for after a failure on a cluster was missing (#67).
- A SLURM state of `CANCELLED by <uid>`, which is what a real `sacct` prints, is
  read as cancelled. It used to read as running, so `--follow` never ended (#68).
- `ox history` no longer closes a detached SLURM run a second after submission
  with zero succeeded and zero failed; the run is closed when its jobs end, with
  the counts they reached (#68).
- Elapsed times of a day or more (`1-02:03:04`), decimal memory values
  (`1.50G`, `1536.50M`) and the node name from `sacct` are recorded correctly
  in `ox history`. Durations past a day were off by orders of magnitude,
  decimal memory was dropped, and the node was never stored (#74).
- Two `ox run --executor slurm` of the same project no longer submit every job
  twice. A run holds `.oxymake/slurm-submit.lock` from the moment it asks SLURM
  what it still has until the whole graph is submitted; a second one prints
  `Waiting for another 'ox' process to finish submitting to SLURM…` and then
  adopts the jobs the first submitted. `ox cancel` takes the same lock, so a
  job submitted while it works is cancelled with the others instead of being
  left running with a row that says `cancelled`. A filesystem on which the lock
  cannot be taken is an error raised before anything is submitted (#67).
- A job submitted by 0.9.2 left no log path in `state.db`, so the record it
  wrote on the compute node cannot be found. `ox status` still settles such a
  job correctly, but the first `ox run --executor slurm` after the upgrade
  submits it once more instead of taking its outputs into the cache (#68).
- `token_cmd` output of the form `SLURM_JWT=<token>`, which is what the
  documented `scontrol token lifespan=3600` prints, is read as the token. It
  used to be sent verbatim, making a malformed `X-SLURM-USER-TOKEN` header on
  every REST submission. A command that prints a bare token is unaffected.

### Security

- `serde_json` is updated to 1.0.157 for RUSTSEC-2026-0649 (`RawValue`
  deserialized from a map skipped JSON validation), RUSTSEC-2026-0650 (stack
  overflow when parsing a deeply nested `Value` from untrusted input) and
  RUSTSEC-2026-0659 (non-UTF-8 error message for a `bool` map key). OxyMake
  does not use `RawValue`; it parses JSON it reads back from its own event
  logs, run state and remote cache entries.

## [0.9.2] - 2026-12-05

### Security

- `url` is updated to 2.5.9 for RUSTSEC-2026-0592, a stack overflow in
  `Url::origin()` on nested `blob:` URLs. OxyMake does not call
  `Url::origin()` itself; the crate comes in through `reqwest` (Ray and
  SLURM clients) and `wiremock` (tests). `form_urlencoded` moves to 1.2.3
  with it.
- `pin-project-lite` is updated from the yanked 0.2.17 to 0.2.19.

## [0.9.1] - 2026-11-11

### Fixed

- `ox-cli` builds again with warnings denied on the current stable toolchain:
  the remote-restore staging counter no longer calls
  `AtomicU64::fetch_update`, deprecated there, and keeps its behaviour.
  The `v0.9.0` tag has no published release because its build failed for
  this reason; 0.9.1 is the first release with the 0.9.0 changes below.

## [0.9.0] - 2026-11-11

### Breaking changes

- With the default `clean_outputs = "always"`, Ray shell, script and inline
  `run` tasks now remove existing declared outputs before execution, as the
  local executor does; they also clear stale `.oxytmp` files under every
  policy. 0.8.0 left those outputs in place until a failure. A task that
  refuses to overwrite an existing file now rebuilds instead of failing and
  losing the file (#65). To keep existing outputs available to the command,
  declare `clean_outputs = "on-failure"` or `"never"` on the rule.
- Building from source now requires Rust 1.89 or later (was 1.85). The
  patched SQLite bindings (`rusqlite` 0.41) require it. Update the toolchain
  with `rustup update stable` before `cargo install`. Prebuilt binaries are
  unaffected.

### Added

- `--cache-remote` publishes one computation entry per recorded unit, after
  its blobs (ADR-022). A run with fresh local state, the same workflow and the
  same raw inputs restores and skips completed units, including those
  recorded before an interruption; under Ray, entries are published while
  `--follow` reads task records. Restored outputs are hash-verified and
  always written to the local declared paths. An entry whose kind, version,
  key, job specification, platform scope, input provenance or output set does
  not match is a miss, with one warning per kind of defect; an entry of a
  newer format version is never overwritten. Restored rows keep the local
  rule's reproducibility class, so `ox cache-export` refusals still hold, and
  are marked as restored, distinct from `ox cache-import` adoption. Forced
  jobs and jobs excluded by `--until` or `--omit-from` are not restored.
  Writers of the remote directory are trusted producers. Dry-runs read no
  remote entries and explain that listed jobs may be restored instead of
  executed. `ox invalidate --cache-remote DIR` recalls entries for invalidated local
  keys (including historical keys) and calculable current keys of selected
  workflow jobs, even with fresh local state. `--all` preserves unrelated
  remote entries; blobs are never removed. `--dry-run` lists entries without
  deletion, `--json` includes them, and explicit recall removes newer entry
  versions too, reporting their version when readable. Recall requires an
  existing remote directory and skips symlinks and special files. A selected
  target with unavailable inputs no longer blocks recall of the others.
  Remote entry reads reject symlinks and special files as warned misses (#66).
- Before dispatch, `ox run` warns when planned jobs have all declared file
  outputs present but no cache entry, listing up to ten job ids. This also
  applies to `--dry-run` and every executor; explicitly forced jobs are
  excluded (#65).

### Changed

- After a local or Ray shell, script or inline `run` task fails,
  `clean_outputs = "on-failure"` (and failure cleanup under `always`) removes
  only outputs created or changed by that attempt, comparing device, inode,
  size and nanosecond mtime after pre-cleanup. Unchanged preexisting outputs
  are retained and named in the failure diagnostic, including missing-output
  failures. The unstable library error `ExecLocalError::OutputMissing` now
  includes a `kept` diagnostic field. `never` is unchanged (#65).
- Update `hyper` to 1.12, which no longer depends on the unmaintained
  `pin-utils` (RUSTSEC-2026-0441).
- Remove the unused `askama` dependency from `ox-dashboard`, and with it the
  unmaintained `basic-toml` (RUSTSEC-2026-0374) and its dated advisory
  exception.

### Fixed

- Remote restore cleans old staging files only for the output being restored,
  preserving unrelated siblings and declared workflow data, parameter files,
  scripts and workflow sources even when their names resemble staging files.
- `ox run --dry-run` checks cache-entry presence without invalidating cache rows.
  Stale outputs no longer cause a dry run to
  delete the historical keys needed for remote recall.
- Restoring outputs from an existing local cache row now discards memoized
  input hashes before downstream jobs are keyed. This prevents publishing a
  remote entry for bytes those jobs did not consume. Discard local and remote
  entries from affected runs before reuse.
- After an upstream job rebuilds an input, downstream cache keys and
  provenance now use its new content hash. Previously, a hash memoized
  before execution could associate the new outputs with the old key in
  both the local cache and published remote entries. For affected runs,
  discard both local and remote cache entries before reuse.
- Ray `--follow` now names the failed dependency for a task that could not
  run, instead of attributing the shared driver's error trace to that task.
  Per-task records take precedence when the driver reaches a terminal state (#65).

### Security

- Update the bundled SQLite from 3.46.0 to 3.54.1 (`rusqlite` 0.32 to 0.41,
  `libsqlite3-sys` 0.30 to 0.39) for RUSTSEC-2026-0459 (CVE-2026-119375).
  Existing `state.db` (schema v13) and `cache.db` files open and are read
  without migration.

## [0.8.0] - 2026-11-02

### Breaking changes

- `ox run` now checks every resolved file output before dry-run reporting,
  cache restoration and dispatch, for local, Ray and Slurm execution. Outputs
  must normalize under the project directory or an absolute scalar config
  value after profiles and `--set`. Ray and Slurm previously accepted outputs
  outside these roots. To migrate, declare `[config] outdir = "/absolute/dir"`
  (or pass `--set outdir=/absolute/dir`) and use `{config.outdir}/file`.
  Absolute outputs inside the project and relative outputs under config roots
  are accepted. The disk writer under `--memory-budget` uses the same roots
  and retains its canonical symlink check. Library callers can use the new
  unstable `ox_core::output_path` validators before cache restoration and
  dispatch, and `spawn_disk_writer_with_roots` for materialization.
  `ExecLocalError::OutputPath` replaces `OutputPathEscapesRoot` and carries
  the shared diagnostic.

### Added

- Acceptance coverage and Ray guide example for caching declared absolute file
  outputs outside the project: `--follow --cache-remote` publishes their blobs,
  the same local state skips completed units, and fresh local state re-executes
  because the remote directory does not carry cache-hit metadata.

### Fixed

- A completed task whose output was written on another host is cached again
  when the output is not yet visible locally. On an NFS client the absence of
  a path stays cached for up to the directory attribute cache time (30 to
  60 s by default on Linux), so Ray tasks shorter than that under `--follow` created
  neither a cache entry nor a `--cache-remote` blob. The cache check and the
  recording of a completed job now read an output's parent directory before
  reporting it missing, and recording waits up to 5 s for a missing output.
  An output still missing after that is named in a `warning: not caching job`
  line instead of being skipped silently. Library callers can use the
  unstable `ox_core::output_visibility` helpers for the same check.

## [0.7.0] - 2026-10-31

### Known limitations

- Output paths are not yet checked before dispatch on the Ray and Slurm
  executors. Declare outputs under the project root; ADR-021 fixes the policy
  and the shared check follows in a later release. The local executor already
  refuses outputs outside the project.

### Changed

- Update indicatif to 0.18 to remove unmaintained `number_prefix`
  (RUSTSEC-2025-0119) and its expired advisory exception. Track unmaintained
  `basic-toml` (RUSTSEC-2026-0374, via Askama) with a dated exception through
  2027-01-26 while retaining Rust 1.85 compatibility.

- Ray DAG submission now chooses the highest rule `priority` among ready jobs
  (default `0`), then graph insertion order. Independent targets with equal
  priorities follow their command-line order. Dependencies remain mandatory;
  Ray still determines task execution order. Other executors are unchanged.

- Snakemake `configfile:` translation now uses saphyr instead of
  serde_yaml_ng, removing the unmaintained `unsafe-libyaml` dependency
  (RUSTSEC-2024-0449).

### Fixed

- `ox status --json --units --run ID` retains terminal units and job counts
  after later runs re-register the same jobs, including partial overlap.
  State schema v13 preserves terminal status, cache hits and submission IDs
  in history. Older history uses exit codes to derive completed/failed states;
  missing exits render as `unknown`, with null cache hits and submission IDs.
  The unstable Rust `UnitView::cache_hit` exposes this nullable observation;
  `EffectiveCounts::other` includes unknown states in totals.

- `ox clean --events` refuses removal while sessions are live unless `--force`
  is supplied. It also removes event-log temporaries older than 300 seconds,
  lists them under `--dry-run`, and includes them in the removed event count.
- A job excluded by `--until` or `--omit-from` is no longer reported as a
  cache hit when the run executes other jobs. Its `job_skipped` reason is
  `not selected` (it was `cached`), `run_started.cached` no longer counts it,
  and a run that executed nothing is `success` rather than `all_cached` when
  some jobs were excluded. In `state.db` the job is recorded as `skipped`, not
  as a cached completion: `ox status --json --units` reports `cache_hit:
  false` for it, and `ox history` shows no start time or exit code. Fully
  cached runs already used `not selected` in events; their state rows are now
  recorded the same way. Library callers of the scheduler mark such jobs with
  the new `SchedulerConfig::not_selected` set.
- `ox run --help`, `docs/design/output-integrity.md` and the README no longer
  say that outputs are written atomically or that a crash never leaves partial
  files. Commands write to the final output paths; only the post-success
  verification and staging use renames, so a hard kill can leave a partial
  file. The default cache validation modes do not accept such a file;
  `--cache-validation=mtime` can, and its documentation now says so.
- `ox run --executor ray --follow` now records each completed Ray task in the
  local cache under the same computation key as a local run, and stores its
  output blobs in `--cache-remote` when set. A resubmission after a killed
  driver skips the units that had completed. A run that is not followed does
  not enter the cache: `ox status` synchronises its task records into state,
  history and events, but it does not have the submitted job graph the key is
  computed from (#59).
- Ray shell, script, inline tasks and materialized call-mode files now verify
  declared file outputs and
  finalize them through `.oxytmp` renames, like local execution. Failed commands
  and missing outputs clean up final files and scratch; `clean_outputs = "never"`
  preserves final files and skips staging. Hard kills during writing can still
  leave partial files because finalization cannot run (#60).

### Added

- `ox run --metadata KEY=VALUE` attaches repeatable labels to Ray submission
  metadata, the `run_started` journal event, and `ox history --json` run
  records, including fully cached runs. Labels are excluded from cache
  identity. Keys use `[a-z0-9_.-]{1,64}`; duplicate keys, the reserved
  `oxymake_` prefix and values over 1024 UTF-8 bytes are rejected. Empty
  values are allowed. SLURM comment propagation is not supported (#53).
- Unstable Rust run-label APIs: `StateDb::begin_run_with_metadata`,
  `RunRecord::metadata`, and `JsonReporter::with_metadata`. Legacy run rows
  migrate to empty labels; existing `begin_run` callers remain supported.

- The unstable Rust helper `ox_core::atomic_output::{temp_path,
  ATOMIC_TEMP_SUFFIX}` shares output staging paths between local and Ray
  executors.

### Added

- `ox run --ray-python PATH` selects the Python executable for the Ray DAG
  driver and call-mode wrappers, including wrappers inside a DAG. Use the
  environment where Ray is installed when the head node's default Python
  cannot import it; the default remains `python3`. Executable and wrapper
  paths are shell-quoted, including spaces and apostrophes (#61).

- `ox status --json` now versions every success object with `schema_version: 1`,
  including absent state, selected/grouped runs, and Ray summaries.
  `ox history --json` versions each run and job record likewise. The two
  schemas evolve independently of each other and of run events; non-additive
  changes increment the affected version. History JSON without state now
  emits an empty stream instead of human-readable text (#54).

- Executing `ox run` invocations now mint one opaque
  `run-<lowercase-hyphenated-UUIDv4>` identity and carry it unchanged through
  state, events, executor metadata, and run artifacts. Existing run IDs and
  artifact names remain valid and are not migrated.
- Versioned, timestamped NDJSON run-event envelopes, planned-job events, and
  explicit terminal statuses; fully cached runs now write default event logs.
- `ox clean --events` for deliberate removal of retained NDJSON event logs.

### Breaking changes
- `{threads}` now expands from either documented CPU spelling, `cpu` or `cpus`.
  Workflows using `cpus` with `{threads}` rerun once because their corrected
  command has a new cache key; workflows using `cpu` keep their existing key
  byte-for-byte (#47).
- Validation now rejects `{resources.NAME}` and `{params.NAME}` when `NAME` is
  undeclared, plus `{threads}` without a CPU resource and `{log}` without a
  stdout log path. An unknown `{config.NAME}` in a command is rejected by the
  resolver, one step later, because `--set` may supply a key no `[config]`
  section declares. A workflow that previously sent one of these literal
  placeholders to the command now fails instead of running (#47).
- Schema 2 (`format_version = "2"`) requires `ox_version = ">=MAJOR.MINOR.PATCH"`:
  the minimum capable binary is checked in every included file before config
  sources, planning, claims, submission or cache adoption. Unknown schemas and
  unknown structural keys are errors. Schema 1 remains compatible and warns
  that its binary requirement is not enforced. The next release version is
  0.7.0 for this contract (#42).

### Added
- Workflow-level `[env]` and rule-level `env = { ... }` tables declare job
  environment variables for local, Ray, and SLURM execution. Rule values
  override workflow values, placeholders use command interpolation, and the
  resolved set enters cache identity without changing keys for workflows that
  declare no variables. Library-specific thread lists, canonical memory
  exports, and cache opt-outs remain user-controlled rather than implicit
  (#44; supersedes #45).
- `ox run --dry-run` now shows each job's expanded execution block in human
  output and in the NDJSON `dry_run_job.execution` field. Shell and inline
  commands preserve multi-line text; script and call rules expose their
  resolved invocation details, making unexpanded placeholders visible before
  execution (#48).
- Schema 2 supports root-level `[resource_classes.NAME]` declarations and
  rule-level `resource_class = "NAME"`. Classes resolve across includes before
  interpolation, while inline `resources` override individual canonical
  dimensions; cache identity continues to follow resolved command text (#43).
- `ox migrate --to-format 2` reports an entire include-graph migration without
  writing. `--write` applies only a fully resolved migration, preserving command
  bytes and software environments. Generated markers `0.1` and `0.3` become
  `>=0.7.0`; ambiguous declarations and unknown keys require manual resolution.
  Migration preserves cache identity; future execution-semantics changes will
  document their own cache consequences. Document formatting, including line
  endings, may be normalized (#42).
- The unstable Rust API exposes `Workflow::warnings` for per-file legacy
  diagnostics and `ox_format::migrate` for preparing and applying migrations.
- Ray DAG runs record each task's peak RSS, user + system CPU time, wall time,
  start and end, and the node it ran on. Each task writes
  `.oxymake/runs/<run>/tasks/<job>.json` as soon as its command exits, so the
  tasks that finished are no longer lost when the driver is killed. `ox status`
  and `ox run --follow` synchronise these records into job state, history and
  the run's event log, once per job (#58).
- `ox history --run-id ID --json` reports `cpu_time_ms` and `node` for each
  job, `null` when unmeasured. Local cold and warm-fork jobs now record in
  history the CPU time that was previously only in benchmark TSV (#58).
- `job_completed` events carry `cpu_time_ms` and `node` (#58).
- `job_started` and `job_completed` events carry `endpoint` (local host name,
  Ray dashboard address) and `submission_id` (Ray submission ID); `job_started`
  also carries `node`, always `null` because no executor knows it at dispatch.
  Each is `null` when the executor reports none (additive; the event
  `schema_version` stays 1). Ray DAG runs emit no `job_started` and SLURM DAG
  runs emit no job events, so those carry the fields only in
  `ox status --json --units` (#62).
- `ox status --json --units` adds a `units` array with one record per unit of
  the run: `job_id`, `rule`, `wildcards`, `outputs`, `state`, `executor`,
  `endpoint`, `submission_id`, `node`, `started_at`, `ended_at`, `exit_code`
  and `cache_hit` (#62).

### Changed
- `ox status --run ID` and `ox history --run-id ID` now require an exact,
  case-sensitive local run ID. Missing IDs fail without prefix matching,
  normalization, or unrelated Ray discovery; a known run with no history is
  still a successful selection. `ox cancel` selectors are unchanged.
- The unstable Rust `Workflow`, `Rule`, and `ConcreteJob` structs expose the
  declared and resolved environment-variable maps; downstream struct literals
  must initialize the new fields (#44).
- The unstable Rust `Workflow` struct adds `resource_classes`,
  `resource_class_origins`, and `rule_resource_classes`; downstream struct
  literals must initialize these fields (#43).
- Schema-2 resource values must be integers, floats, or strings. Class alias
  errors name the source file, and schema-1 files warn when class declarations
  or references are ignored (#43).
- The unstable Rust `ox_core::model::Event` enum gains a `JobPlanned` variant;
  downstream exhaustive `match` expressions must handle it.
- The `dry_run_summary`, `dry_run_job`, `run_submitted`, and
  `run_follow_stopped` NDJSON lines now carry `schema_version` and `ts` like
  every other event.
- `job_completed` always carries `peak_memory_bytes`, `cpu_time_ms` and
  `node`; an unmeasured value is `null`, where `peak_memory_bytes` used to be
  omitted (#58).
- `ox run --executor ray --follow` settles each job when its task's record
  appears instead of when the driver ends, and emits its `job_completed` or
  `job_failed` event. A Ray DAG run's event log is created, empty, at
  submission; `ox status` appends the job events it synchronises. Event logs
  are written in append mode, one write per line (#58).
- The unstable Rust `Event::JobCompleted` variant and `JobHistoryEntry` gain
  `cpu_time_ms` and `node`; downstream struct literals must initialise them.
  `StateDb::finalize_job_history_with_executors` takes CPU-time and node maps
  and skips jobs that already have a history row for the run. The state
  database schema is now version 11 (#58).

### Fixed
- Class overrides keep the inherited resource spelling, so a rule's `cpus`
  override of class `cpu` works with `{threads}` and `{resources.cpu}`.
  Inline `cpus` now also expands `{threads}` (#43, #47).
- The format reference now documents `materialize` on an output descriptor,
  matching the schema-2 form accepted by `ox lint` (#42).
- A first Ctrl+C or SIGTERM received while `ox run` was dispatching a job
  (including hashing its inputs for the cache check) or handling a completion
  was lost: the run kept dispatching and a job that ignores SIGTERM was never
  cancelled, so only a second signal, which force-exits, ended the run. The
  signal now takes effect: no new job is launched and the running jobs go
  through the graceful shutdown.

## [0.6.1] - 2026-09-29

The published Linux binary did not run on Rocky Linux 8 or any RHEL 8
derivative: built on `ubuntu-latest`, it required that image's glibc (2.39),
while those distributions ship 2.28. A user had to build from source.

### Fixed
- The release now also publishes `ox-x86_64-unknown-linux-musl.tar.gz`, a
  statically linked binary with no glibc floor, so the download works on an
  older distribution. The dynamically linked `x86_64-unknown-linux-gnu` asset
  is unchanged and remains the right choice on a current distribution. CI
  builds the static target on every pull request and asserts the result is
  static, so a release is not the first time it is compiled (issue #40).

## [0.6.0] - 2026-09-29

Declared resources now reach the executor that runs the job, OxyMake measures
what a job actually consumed instead of guessing, and a Ray cluster behind a
token is reachable. Most of this came from running real workflows on two
shared machines and finding out what was declared but never honoured.

**Two declarations that were silently ignored now take effect** — and one of
them stops workflows that were wrong all along:

- `[rule.*.resources]` reached no admission mechanism outside SLURM. It now
  gates local dispatch through `ox run --resource-budget`, and reaches Ray
  tasks as real requests. Under Ray, a declaration Ray cannot honour is an
  error instead of a silent reinterpretation: two spellings of one resource,
  a malformed memory value, a fractional GPU above 1. `mem_mb` and `mem_gb`
  now mean memory, where Ray previously turned them into custom tokens no
  cluster provides — a rule declaring `mem_mb = 24000` was waiting forever.
- A rule's `executor` field only labelled an event. `executor = "local"` now
  runs the job on the submitting host inside a SLURM run; **every other value
  is a parse error**, which is the breaking change in this release.

**Resource statistics are measured or absent, never guessed.** The per-job
memory and CPU figures published before came from a process-wide counter: a
`printf` rule was credited with 270 MB while an allocator ran beside it. They
are now measured per child with `wait4`, and what cannot be attributed —
persistent warm workers, the SLURM REST backend — reports nothing rather than
a plausible number.

Highlights:
- **`ox run --resource-budget cpu=6,mem_gb=32`**, local, opt-in, empty by
  default (#25).
- **Ray tasks carry custom resources and memory**, with a pre-submission check
  against live node capacity and `--ray-allow-pending` to bypass it (#25).
- **`RAY_AUTH_MODE=token`** makes a token-protected cluster reachable (#27).
- **Per-job peak RSS and CPU time** for local children and warm fork
  dispatches, and `sacct` MaxRSS in `ox history` (#24).
- **`ox run --follow` stops** instead of polling a dead endpoint forever, and
  honours the first Ctrl+C (#33).

### Breaking changes
- Rule `executor` accepts only `"local"`. Previously accepted values such as
  `"ray"`, `"slurm"`, site names and typos now fail parsing (including
  `ox lint`), naming the rule and directing backend selection to
  `ox run --executor` (#37).

### Added
- Local cold launches on Linux and macOS now measure peak RSS and user + system
  CPU time with `wait4` on each child, including under concurrent execution.
  Buffered and streaming paths publish measurements in benchmark TSV; history
  records peak RSS in whole MiB, and local `job_completed` JSON events now
  include `peak_memory_bytes`. The observation includes already-reaped
  descendants, not a simultaneous tree total; background or daemonised work
  can escape it. Collection wakes on SIGCHLD without a fixed polling delay in
  short jobs' wall times (issue #24).
- Local `--warm-workers fork` dispatches now record the forked child's peak RSS
  and user + system CPU time from the template's `os.wait4`, publishing them to
  benchmark TSV and peak RSS to history. Two dispatches through one retained
  template remain separately attributed, but each child's RSS high-water mark
  includes the warm template footprint inherited at fork. Only the memory above
  that baseline was added by the dispatch; a large NumPy or PyTorch import can
  dominate a small dispatch's reported peak. `--warm-workers persistent` stays
  unmeasured because one process serves every dispatch and has no per-dispatch
  RSS peak or independently attributable CPU interval (issue #24).
- `ox-exec-slurm`: the unstable `SlurmExecutor::poll_status_with_record` API
  preserves accounting alongside status, including absence on squeue fallback
  (issue #24).
- `job_completed` events optionally include the finishing attempt's executor
  `peak_memory_bytes` observation. The scheduler also emits this event for
  a failed attempt accepted by `ErrorStrategy::Ignore`; earlier failed
  attempts and cancellations do not supply memory (issue #24).
- Ray dashboard token authentication is enabled with `RAY_AUTH_MODE=token`.
  OxyMake uses Ray's token precedence, authenticates submission and lifecycle
  requests, trims surrounding token whitespace, reports unreadable or malformed
  sources directly, and passes only the mode (never the token) to native DAG
  and call-mode drivers (issue #27).
- Rust callers can validate local admission before skipping cached execution
  with the unstable `ox_core::scheduler::validate_resource_budget` API (#26).
- `ox run --resource-budget KEY=VALUE` now opts the local executor into
  per-run resource admission. It accepts repeatable, comma-separated portable
  resource capacities (for example `cpu=6,mem_gb=32`) without changing `-j` or
  `--memory-budget`; pure remote runs reject the local-only flag (issue #25).
- Ray DAG submission now checks each task's complete CPU, GPU, memory and custom
  request against live node total capacity before submission. The Ray-only
  `--ray-allow-pending` flag allows waiting for future nodes. Inspection fails
  closed with a fixed 10-second deadline (issue #25).
- Native Ray DAG tasks now reserve normalized whole-byte memory for all four
  execution kinds and memory spellings. Memory is logical Ray admission, not
  hard RSS containment; the per-job Jobs API and array paths still do not make
  memory reservations (issue #25).

### Changed
- `ox-exec-local`'s unstable `WorkerPool::dispatch` Rust API now returns the new
  public `DispatchUsage` struct instead of `()`, and
  `WorkerError::PythonError(String)` is now the struct variant
  `PythonError { message }`. Successful fork dispatches expose optional child
  peak RSS and CPU time; callers must continue treating absent values as
  unmeasured (issue #24).
- `ox-state`: `StateDb::finalize_job_history` and the unstable `StateBackend`
  method now accept a per-job peak-memory byte map (issue #24).
- **A resource declaration that Ray cannot honour is now an error instead of a
  silent reinterpretation** (issue #25). Under `--executor ray`, these used to
  run and now stop the run: two spellings of one resource (`cpu` and `cpus`
  together, even with equal values — previously last-one-wins), a malformed
  memory value (`memory = "1XB"` previously became 1 byte), a negative or
  fractional byte count, and `gpu` above 1 with a fraction (`gpu = 1.5`),
  which Ray itself does not accept. `mem_mb` and `mem_gb` now mean memory
  rather than a custom resource of that name. Local and SLURM runs are
  unaffected by this step. Fix the declaration, or name a genuine custom
  token explicitly with `custom:`.
- `ox logs --failed` prints full logs under `==> id <==` headers. A missing
  local log is reported and the remaining failed jobs are still shown (#26).
- Ray admission now warns and submits when the cluster reports no live nodes,
  because an empty snapshot cannot prove infeasibility during scale-up. Visible
  nodes that cannot satisfy a complete request are still rejected (issue #25).
- Profiles can set `ray_allow_pending = true`; an explicit
  `--ray-allow-pending` flag enables it, but no CLI flag disables a profile
  value of `true` (issue #25).
- Ray rejects custom token names with leading or trailing whitespace (names
  are not trimmed), and names colliding with built-ins or reserved `node:` /
  `accelerator_type:` prefixes, including explicit `custom:` declarations.
  SLURM-only `time` is documented separately from portable resources
  (issue #25).

### Fixed
- Mixed SLURM runs announce scheduler dispatch, the current `--jobs` limit
  (default 1), and the need to keep `ox` alive. Pruned or cached local rules
  no longer force scheduler dispatch or block Ray. `--resource-budget` now
  admits only locally routed jobs in mixed SLURM runs; remote requests remain
  with SLURM. The routing adapter preserves backend error text and forwards
  the stricter concurrency limit. Its unstable `LocalOverrideError` type and
  `Executor::uses_resource_budget` method support these semantics (#37).
- `executor = "local"` actually runs on the submitting host in SLURM runs.
  A mixed graph uses the scheduler and waits for completion, preserving its
  cache, dependency, retry, logging and cancellation paths. Pure SLURM graphs
  retain DAG submission. Local overrides in local runs remain a no-op.
  Ray DAG runs reject local overrides before submission because the remote
  driver cannot execute on the submitting host (#37).
- Job-start events and JSON now identify the selected backend; history stores
  that observation per executed job and its text view includes an executor
  column. Unidentified third-party executors report `unknown` (#37).
- Ray and SLURM `ox run --follow` now stop after three consecutive poll rounds
  with errors (exit `1`, endpoint and last error included). Successful rounds
  reset the retry counter. The first Ctrl+C or SIGTERM stops follow promptly
  with exit `130` and last known counts. Interrupting Ray follow also stops its
  driver; a failed cancellation is reported explicitly. SLURM interruption and
  endpoint loss do not cancel remote jobs; use `ox status` and `ox cancel` to
  inspect or stop them. Stopped follows print requested `--timings`, record the
  session as `interrupted`, and suppress the completion summary; JSON output
  uses `run_follow_stopped` (#33).
- Ray native-DAG driver submissions now use an absolute path under the
  Oxymakefile's `.oxymake/runs/` directory, including with `ox run -f PATH`.
  Paths are shell-quoted, including spaces, apostrophes and shell metacharacters,
  and symlinks are resolved. Staging failures report the affected path and IO
  error. The Ray cluster must share that working directory with OxyMake
  (issue #30).
- `ox run --executor slurm --follow` now persists terminal job state and
  accounting for `ox history`. Memory uses the maximum `sacct` MaxRSS across
  job steps, with allocation status retained. Zero or missing MaxRSS stays
  unavailable (`-` in text, `null` in JSON). History labels whole MiB rounded
  up as `MEM MiB`; benchmark TSV uses MiB with two decimals. Mock CLI tests
  verify SQLite persistence; a live SLURM cluster has not verified this change
  and that check remains with an operator who has one (issue #24).
- Local benchmark TSV files no longer publish per-job memory and CPU figures
  derived from process-wide child counters. Those values could belong to other
  concurrent or earlier jobs, so `max_rss` and `cpu_time` are now `-` until a
  per-job measurement exists; measured `max_rss` values use MiB (issue #24).
- Local admission validates declarations even on fully cached runs and omits
  success summaries on admission errors. Memory diagnostics retain the declared
  unit. Resource flag usage errors exit 2 with a trailing newline, and retry
  backoff stays interruptible with or without a resource budget (#26).
- Native Ray DAG tasks now reserve their custom resources for shell, script,
  inline run and call mode; resource names are serialized as data. Drivers
  reserve zero logical CPUs, allowing their own tasks to use a single-CPU
  cluster. Failed drivers remain visible through follow, status and logs;
  cancelling a queued Ray DAG stops its driver (issue #25).
- Local scheduler budgets configured through `SchedulerConfig.resource_budget`
  now enforce canonical resource aliases, exact fractional tokens and whole
  memory bytes. Impossible selected jobs fail before claims or output cleanup;
  attempt permits survive cancellation until task completion and are returned
  before interruptible retry backoff. Empty budgets retain unconstrained admission.
  Budgets do not provide host-wide coordination (issue #25).
- Resource keys and values now have one checked normalization path for Ray and
  local admission: `mem_mb` and `mem_gb` are binary memory aliases,
  duplicate aliases and malformed values fail instead of overwriting or
  falling back, and token counts retain four decimal places exactly. Raw rule
  and job declarations, serialization, and cache keys are unchanged (issue
  #25).

## [0.5.0] - 2026-09-17

Three cache and resolution defects found while using 0.4.0: a uv interpreter
pin that changed nothing, work re-run for no reason, and a deleted wildcard
intermediate that was never rebuilt.

**Upgrading invalidates your cache.** A uv environment now contributes the
bytes of the `.python-version` files uv can select to the cache key, so the
key format moves from v6 to v7: the first run after this upgrade recomputes
everything, once.

**Two behaviour changes to know about** (both detailed under Changed): an
existing file matching a wildcard rule output is owned by that rule, and
`ox run --no-cache` no longer accepts an imported adopted output as a source.

Highlights:
- **Changing `.python-version` invalidates the outputs it produced** (issue #18).
- **A job rebuilt with the bytes it produced before no longer re-runs its
  consumers** (issue #19).
- **A deleted wildcard intermediate is rebuilt** even when the final targets
  still exist, on the CLI, the Rust API and MCP (issue #22).

### Fixed
- **Changing a uv environment's `.python-version` now invalidates its
  outputs.** `uv run` starts from the workflow root, so OxyMake hashes every
  `.python-version` there and in each parent directory, without invoking uv.
  This covers the pin uv selects in every project and workspace layout; a
  change to a pin uv ignores costs one re-run. `UV_PYTHON` overrides and
  changes to installed interpreters remain outside the cache key (issue #18).
- **A job rebuilt with the bytes it produced before no longer re-runs its
  consumers.** When a job re-runs under an unchanged cache key (a deleted
  output, `--forcerun`, a failure then a restored recipe) and its outputs match
  the hashes recorded under that key, consumers go through their normal cache
  check instead of being forced. A changed output, a changed producer key,
  `--no-cache` and `mtime` validation still force consumers. `ox plan` cannot
  predict rebuilt bytes, so it now reports an upper bound of what `ox run`
  executes (issue #19).
- A cache entry kept for an output that went missing is verified by content
  hash before reuse, even if a restored file has the old size and modification
  time; and a job that runs reports its own reason (`output_missing`, `stale`,
  cache miss) instead of `upstream_rebuilt` when its upstream was rebuilt
  identically (issue #19).
- **A deleted intermediate of a wildcard rule is rebuilt when the final
  targets still exist.** The targets were counted as source files, so
  resolution never walked back through the rules and `ox plan` reported zero
  jobs. Rule outputs are now recognised by matching each existing file against
  the compiled output patterns, so an explicit target may use a wildcard value
  absent from the config lists. A hand-maintained file stays a source when its
  own producer cannot resolve its inputs; a missing source deeper in the graph
  is still an error, with or without a cache. The CLI, the Rust API and
  `ox serve --mcp` share one implementation, so `ox_plan` and `ox_explain`
  answer like the CLI (issue #22).
- Source discovery prefilters output patterns by literal prefix in a single
  scan, which keeps planning on large trees close to its previous cost
  (issue #22).

### Changed
- An existing file matching a wildcard rule output is owned by that rule when
  its inputs resolve: `ox run` can regenerate and overwrite even a hand-written
  file. Use `wildcard_constraints` to exclude hand-maintained names (issue #22).
- `ox run --no-cache` now errors on an imported adopted wildcard output when
  its original inputs are missing; it previously accepted that output as a
  source. Restore the inputs or omit `--no-cache` to use verified adoption
  (issue #22).
- `ox-core`: `CacheCheck` gains defaulted `recorded_output_hashes`,
  `check_with_reason` and `record_with_hashes` methods and an `OutputHashes`
  type; `resolve_with_source_fallback` lets a caller refuse the existing-file
  fallback for a known generated output. `ox-cache`:
  `CacheStore::record_with_hashes` accepts precomputed output hashes, and
  `check_cached` keeps the entry when an output is missing. Existing
  implementations keep the previous conservative behaviour. Unstable Rust API
  (issues #19, #22).

## [0.4.0] - 2026-09-14

A workflow started on one machine can be continued on another, `ox plan` and
`ox run` agree on what will run, uv environments behave as documented, and the
state database records enough to substantiate a cache decision after the fact.

**Upgrading invalidates your cache.** A uv environment now contributes the
bytes of the file it declares — including a `pyproject.toml` project file and
its adjacent `uv.lock` — to the cache key, so the key format moves from v5 to
v6: the first run after this upgrade recomputes everything, once.

**Workflows that relied on an ignored `environment` key no longer parse.**
An unknown key in an `environment` table is now an error (issue #10, below).

Highlights:
- **`ox cache-export` / `ox cache-import`** with `cache_platform = "any"`
  move verified artefacts between machines so downstream jobs continue there
  without the producer's raw inputs (issue #7).
- **`ox plan` reports what `ox run` will do**: zero jobs on a warm cache, the
  full rebuild graph when an intermediate is missing (issue #11).
- **uv environments work and invalidate correctly** (issues #8, #9, #10).
- **`job_history` carries the hashes and host behind each cache decision**
  (issue #12).

### Added
- **Verified cross-machine continuation with `cache_platform = "any"`,
  `ox cache-export <targets> [-o <path>]`, and `ox cache-import <manifest>`.**
  Export writes a versioned manifest of output hashes and provenance; after
  the outputs are copied, import re-hashes them before changing the cache and
  lets downstream jobs continue without the producer's raw inputs. The default
  remains `"exact"`; non-reproducible rules, mismatches, and cross-platform
  imports without the explicit opt-in are rejected. Cache entries record the
  producing platform and scope so opted-in artefacts can be audited and
  enumerated for invalidation. OxyMake cannot verify that an opted-in rule's
  outputs are truly platform-independent. The existing `ox export` command is
  unchanged (issue #7, #17).

### Changed
- `ox history <run> --json` now also emits `input_hashes`, `output_hashes`,
  `params_hash`, `env_hash`, `reproducibility_class` and
  `artifact_provenance` for each job (issue #12, #15).
- `ox-state`: `StateDb::finalize_job_history` takes an additional
  `provenance` map, `StateDb::record_job_cache_keys` is new, and
  `StateDb::skip_job` now also accepts an already-`completed` row.
  `ox_state::host` exposes the resolved host name. Unstable surface
  (issue #12, #15).

### Fixed
- **`ox plan` and `ox run` now resolve the same graph and apply the same
  cache pass.** `ox plan`, `ox run`, `ox explain`, `ox query`, `ox cancel`,
  `ox test`, and `ox check-consistency` resolve through existing generated
  outputs instead of mistaking them for source files, so a missing
  intermediate produces the complete rebuild graph. `ox plan` then applies the
  same cache and transitive staleness analysis as `ox run`, reports zero jobs
  for a warm cache, and includes each selected job's execution reason
  (issue #11, #16).
- **`environment = { uv = "pyproject.toml" }` now invalidates outputs when a
  dependency changes.** The project file reference was dropped at parse time,
  so editing `dependencies` left `ox run` reporting the rule up-to-date and
  keeping outputs built with the old dependency set. The key now hashes the
  project file and, when present, the `uv.lock` beside it. The executor still
  passes no requirements flag for a project file: uv discovers it
  (issue #8, #13).
- **`environment = { uv = "requirements.txt" }` now runs.** The local
  executor wrapped the command as `uv run -r <file>`, and `uv run` has no
  `-r` flag, so every such rule failed before its command started. The flag is
  now `--with-requirements <file>`, on both the shell wrapper and the
  warm-worker argv. The SLURM job script had the same shape and now emits
  `uv pip install -r <file>` (issue #9, #13).
- **An `environment` table naming no known backend is now rejected.**
  `environment = { type = "uv", requirements = "…" }` was silently dropped:
  the rule ran on the host, its cache key recorded no environment, and
  `ox lint` reported the workflow as valid. Such a table, and any unrecognised
  key alongside a recognised backend, is now a parse error naming the accepted
  keys (`uv`, `conda`, `docker`, `nix`, `apptainer`). If you relied on an
  ignored key, remove it or spell the backend as its own key
  (issue #10, #13).
- **The state database can now substantiate a cache decision**
  (issue #12, #15):
  - `job_history.input_hashes`, `output_hashes`, `params_hash`, `env_hash`,
    `reproducibility_class` and `artifact_provenance_json` carry the hashes
    the cache layer keyed the job on, instead of `NULL`. A job the cache
    layer never keyed (`--no-cache`, `cache.validation = "mtime"`) still
    records `NULL`. `peak_mem_mb` stays `NULL` on purpose: the only figure
    available, `getrusage(RUSAGE_CHILDREN)`, is process-wide and cannot be
    attributed to one job under `-j N`.
  - `job_history.hostname` and `sessions.hostname` record the real machine
    name instead of the literal `"localhost"`.
  - `jobs.cached` is set and `jobs.cache_key` is filled on every cache hit,
    not only on the first run, so the table agrees with the console.
  - A run that ends in an error records the job counts it knows instead of
    `0/0/0`.

## [0.3.0] - 2026-09-09

An interruption now leaves the ledger describing a state that still exists,
every reader tells apart a job that is running from one that was abandoned,
and a rule can own an incremental cache of an external source.

**Upgrading invalidates your cache.** The per-rule output cleanup policy is
part of a job's identity, so the cache key format moves from v4 to v5: the
first run after this upgrade recomputes everything, once.

Highlights:
- **A Ctrl+C is bounded.** `SIGTERM` escalates to `SIGKILL` after a grace
  period, the force-exit writes before it exits, and a signal during the
  post-failure wait is honoured — so no run leaves a `running` row behind or
  a job process alive (issue #4).
- **`ox status`, `ox top` and the dashboard report orphaned jobs as
  orphaned**, from one read-only derivation shared by every reader: a job is
  running only while its session is alive (issue #5).
- **`clean_outputs = "always" | "on-failure" | "never"`** lets a script own
  its outputs, so an interrupted 4 GB download is not discarded on the next
  run (issue #6).

### Fixed
- **An interrupted `ox run` no longer leaves `running` rows behind** (issue #4).
  Graceful shutdown is now bounded: after `SIGTERM`, the scheduler escalates to
  `SIGKILL` on the job's process group once a grace period elapses (default 10 s,
  overridable with `OX_SHUTDOWN_GRACE_SECS`), so a child that traps or ignores
  `SIGTERM` can no longer hold the run open without bound. The force-exit path
  (second `SIGINT`/`SIGTERM`) now cancels this session's still-`running` rows
  before calling `exit(130)` instead of exiting silently. In-flight jobs of an
  interrupted run are recorded `cancelled` rather than `failed`, and the run
  exits `130`. All writes stay scoped by `session_id`, so a live peer's row is
  never terminalized (ADR-012). `ox cancel` inherits the same contract.
- **Ctrl+C is honoured while a run winds down after a failure.** Without
  `--keep-going`, a failed job stops new dispatches and the jobs already
  running are left to finish; a signal in that phase used to be ignored until
  the force-exit second signal, leaving a `SIGTERM`-deaf sibling alive and its
  row `running`. It now takes the same bounded shutdown path (#4).
- **`ox status`, `ox top` and the dashboard no longer report abandoned jobs as
  running.** A job row left at `running` by a session that was interrupted,
  completed, or that stopped heartbeating is now reported as **orphaned**,
  with its age and the reason — instead of "Sessions: 0 active" printed next
  to "1 running" on the same screen (#5). The rule is the claim protocol's
  own: a job is running only while its session is `active` with a heartbeat
  younger than the lease (90 s, `OX_SESSION_LEASE_SECS` overrides). Readers
  stay read-only — reclaiming still happens at the start of the next
  `ox run`.
- **The dashboard no longer counts an abandoned job's age as time spent
  working.** A rule's `earliest_started_at` in `GET /api/stats/rules` now
  ignores orphaned rows, so the per-rule strip — and the header's elapsed
  clock and throughput, which are derived from it — date a rule from work
  that is actually progressing. The per-rule strip also names the orphans
  instead of leaving them to look like a rule that is merely behind, and the
  timeline's rule-colour legend gained an `orphaned` key: those bars override
  the rule colour, so without it a purple bar read as just another rule.
- The dashboard serves an inline icon, so a page load no longer logs a 404 for
  `/favicon.ico`.

### Added

- **Per-rule `clean_outputs = "always" | "on-failure" | "never"`** (#6). By
  default OxyMake deletes a job's declared outputs before rerunning it, which
  makes an incremental cache of an external source impossible: editing the
  extraction script re-downloads the whole dataset. `"never"` hands the
  outputs to the script — they survive both the rerun and a failure, so a
  transient error partway through does not discard what was already
  fetched — and `"on-failure"` keeps them before the run but still cleans up
  after a failure. Three lifecycles, so the field is not a boolean. Local
  executor only; the default is unchanged, and `"never"` transfers the
  staleness guarantee to the script (see the format reference).
  **Cache keys include the policy (format v5), so upgrading invalidates every
  existing cache entry and the first run after it recomputes.**
- `OX_SHUTDOWN_GRACE_SECS` — seconds a cancelled job may take to exit before
  `ox run` kills it (default `10`; `0` escalates immediately).
- **`ox_state::effective`** — the one read-side derivation every reader
  consumes: `effective_status()`, `EffectiveStatus` (with an `Orphaned {
  since, reason }` variant), `OrphanReason`, `SessionLiveness`,
  `lease_secs_from_env()`, and the `StateDb::job_views` /
  `effective_job_counts` / `pending_job_views` queries that LEFT JOIN `jobs`
  to `sessions` (#5). Documented in
  [ADR-012](docs/adr/012-cooperative-multi-session.md).
- **`ox status --json` gains `jobs.orphaned`**, an `orphaned_jobs` array
  (`reason`, `reason_description`, `declared_status`, `session_id`,
  `elapsed_secs`) and `waiting_for_orphaned` on each pending job; pending
  lines now name an orphaned upstream as such (#5).
- **Dashboard**: `orphaned` count in `GET /api/status` and the SSE stream
  (`running` excludes it), effective `status` plus `declared_status` /
  `orphan_reason` in `GET /api/jobs`, `GET /api/dag` and `GET /api/job/:id`,
  a per-rule `orphaned` in `GET /api/stats/rules`, and a distinct badge and
  card in the UI — the ETA and jobs/sec strip no longer treat orphaned rows
  as in flight (#5).

## [0.2.0] - 2026-09-05

Gates now hold, two sessions never execute the same job twice, and outputs can
be shared through a directory remote cache. This release also carries the paper
revision (arXiv v3) and the corrections it forced on the documentation.

Highlights:
- **Gates are enforced.** `[gate.<name>]` pauses the rules it guards until
  `ox gate approve <name>`; a rejected gate cancels them. Declared but unwired
  in 0.1.0 (issue #2).
- **One execution per job across sessions.** The cooperative claim protocol
  (ADR-012) is the scheduling gate: a second `ox run` waits for its peer's result
  instead of racing it; a crashed owner's lease is reclaimed (issue #3).
- **`ox run --cache-remote <dir>`** — a directory blob store shared between
  checkouts on the same platform.
- **`state.db` schema v10** (migrated in place, serialised): gates carry a name
  and a run id; sessions heartbeat.


### Changed
- **Two `ox run` on the same job execute it once.** The cooperative claim
  protocol of `state.db` (ADR-012) is now the scheduling gate: a job is
  claimed before it is dispatched, and a session that loses the claim
  waits for the owning session's result instead of running the job — or
  failing it. Both sessions report the job done; a peer's failure or
  cancellation is mirrored while that peer is live. Sessions now heartbeat
  (every third of a 90 s lease, `OX_SESSION_LEASE_SECS` overrides); a
  session killed mid-job is taken over by its waiter once the lease has
  expired. `running`, `failed` and `cancelled` rows left in `state.db` by
  sessions that are no longer live are reset when a run starts, and an old
  completion is reset when a job that executes claims it, so a fresh run
  re-evaluates them (a completion recorded by a peer after this run
  started is consumed instead). The
  per-output-path `flock` locks of #2 stay as defence in depth; the
  `ConcurrentExecution` error is only reached when a reclaimed job's
  orphaned shell is still writing (#3).

### Fixed
- A waiting session no longer takes over a live peer's job on a stale
  observation: the reclaim of a dead session's running jobs is one
  `state.db` transaction guarded by the peer's *current* heartbeat
  (`StateDb::reclaim_stale_jobs_if_stale`), so a heartbeat landing between
  the waiter's read and its reclaim keeps the owner's rows and session
  intact. Previously the two steps were separate and both sessions could
  end up executing the job (#3, round-1 QA finding 1). `ox clean` uses the
  same guarded reclaim.
- A warm `ox run` over a large graph no longer pays for the claim
  protocol: the run-start reset of stale rows is one transaction and
  leaves completed rows alone (they are reset lazily when a job that
  executes claims them), so the 999 cache-hit writes of a 1001-job warm
  run are no-ops again. Measured against the direct parent of the change
  on the 1001-job bench fixture, a warm run with one invalidated job is
  now within noise of the parent (#3, round-1 QA finding 4).
- A run that stops waiting on a peer (Ctrl+C) no longer cancels the
  peer's running job in `state.db`; it records its own session as
  `interrupted` at the first signal and closes the session at exit (#3).
- **Gates now block.** A `[gate.<name>]` whose `before` names a rule holds
  that rule's jobs until `ox gate approve <name>`; `ox gate reject <name>`
  cancels them. Previously the gate was parsed and listed but the scheduler
  ran without a gate checker, so guarded rules executed immediately and
  `ox gate list` stayed empty (#2). `ox run` waits while a gate is pending
  (polling every 500 ms) and prints the gate message once. Gated workflows
  are refused on `--executor slurm` / `--executor ray`, which submit the DAG
  without the scheduler. Gate records are scoped to a run: each `ox run`
  that reaches a gate asks for a fresh decision. A run blocked on a gate
  now stops on the first Ctrl+C / SIGTERM (the guarded jobs are cancelled)
  instead of ignoring it until the force-exit second signal.
- `ox gate approve` / `ox gate reject` accept the gate **name** (as the
  documentation always showed) as well as the numeric id from `ox gate list`;
  the listing now shows the gate name, status, run and decider, and `--json`
  emits a JSON array.
- `state.db` schema v10: the `gates` table gains `name` and `run_id`
  (unique per `(name, run_id)`); existing rows are migrated with
  `name = rule_name`. Migration runs automatically on the next open.
- Paper: applied the round-5 outside-seat review (a citation audit of every
  `\cite` against its primary source, and a general referee read). Corrections
  include a quotation that Goble et al. do not contain, the "Goble three-layer
  model" now stated as our own reading of the four workflow forms they
  describe, what the Newcombe et al. table actually reports, petgraph's
  topological sort described as depth-first rather than Kahn's algorithm, the
  Mokhov et al. (2020) section locator, PiGx no longer cited as a CWL
  workflow, the cold-path work attributed to OxyMake alone, and end-to-end
  times described as single runs rather than medians of three. Each is
  recorded with its superseded wording in `docs/paper/ERRATUM.md` §F.
  `bench/snakemake-vs-oxymake/RESULTS.md` now states the binary invocation and
  commit actually used; no measured number changed.
- Paper title finalized as "OxyMake: A Content-Addressed Workflow Engine"
  (dropping "Convergent," and "with Model-Checked State Protocols" from the
  intermediate title, and superseding the original "Formally-Specified,
  Content-Addressable" one). The title and its echoes are aligned across
  `CITATION.cff`, `README.md`, the packaging metadata (npm, PyPI, Homebrew,
  crates.io name-reservation crate), and the rebuilt PDF and arXiv tarball.

### Added
- A `[gate.<name>]` whose `before` or `after` names a rule that the
  Oxymakefile does not define is now a validation **error**: `ox lint` fails
  and `ox run` refuses to start, naming the gate and the unknown rule. A
  misspelled `before` previously attached the gate to nothing and the rule it
  meant to guard ran unapproved (#2). The "gate enforcement is not wired"
  lint warning of the interim release is gone: gates block now.
- `docs/paper/ERRATUM.md` — an append-only record of every paper claim
  corrected after publication, with the superseded wording and the primary
  source for each correction. The paper carries a matching "Revision note
  (erratum)" section in its front matter.
- `ox run --cache-remote <dir>` stores output blobs in and restores missing
  outputs from a shared, content-verifying directory blob store. Remote-cache
  validation is always content-hash based. The backend transports blobs only:
  the local SQLite index that maps computation keys to output paths and hashes
  does not travel, so restoring in a fresh checkout additionally requires that
  local index (a remote computation-key manifest is future work).

### Fixed
- A gate whose ledger record cannot be written no longer opens. The run
  reports that the gate "could not be registered", keeps the guarded jobs
  blocked and retries the registration on every poll; previously the
  registration error was swallowed and the absent record was treated as an
  approval (#2).
- Two `ox run` starting together in a fresh directory no longer race the
  `state.db` schema migration (one of them failed with "duplicate column
  name"): the version is read and all migrations are applied under a single
  write transaction, so the second run waits and finds the schema ready. The
  WAL switch of both `state.db` and the cache manifest, which SQLite does
  not cover with the busy timeout, is retried instead of failing the open
  with "database is locked".
- Two `ox run` approved for the same gate no longer risk committing a mixed
  output set. The claim protocol is not yet the scheduling gate (known
  limitation, ADR-012), so both sessions reach the guarded job; a previous
  release had the losing session *adopt* its peer's committed outputs, which
  for a non-deterministic or multi-output rule could commit a set mixing
  files from two physical executions and report success. That adoption is
  reverted. The local executor now fails closed: it takes an exclusive
  `flock(2)` lock on **each output path** of the job (under
  `.oxymake/locks/`), so the session that wins executes and commits while a
  concurrent session aborts that job with an error naming the holder and the
  locked path (`already being executed by another session (pid N): output
  '<path>' is locked`). Jobs contend as soon as their output sets overlap,
  including through a symlinked directory. The job's subprocess inherits the
  locks, so a session killed mid-job (`kill -9`) does not free them while
  its orphaned job can still write: a replacement run fails closed, naming
  the exited session, until that job exits. **Scope:** the guarantee holds
  on local filesystems with a working `flock(2)`; on NFS and other
  distributed filesystems the lock may not be visible between hosts and `ox`
  cannot detect that. On platforms without `flock` (non-Unix) a job with file
  outputs is refused (`cannot lock the outputs of job`) instead of running
  unprotected. Library users: `ox_core::traits::executor::Workspace::state`
  borrows the private state, and `ox_exec_local::process::spawn_shell_with_callback`
  / `spawn_shell_streaming` take an `inherit_fds` parameter (#2).
- `ox gate reject` confirms with "rejected by", not "rejectd by".
- The terminal progress summary now counts cancelled jobs (gate rejected,
  interrupted) as `N cancelled` instead of folding them into `N skipped`;
  the `run_summary` line of `--report-json` gains a `cancelled` field.
- Paper and docs: corrected a fourth contradicted claim, raised by a review
  panel and verified against the code before any text moved
  (`ops/audits/panel-findings-verification-2026-08.md`, which also records the
  three other panel findings and their verdicts). The paper's local-disk
  requirement on `.oxymake/` was published as if the state directory could be
  placed apart from the project tree — the book's SLURM chapter drew exactly
  that split, `state.db` on local disk and `project/` on NFS/Lustre/GPFS. It
  has no code path: `.oxymake` is a bare relative `PathBuf` at every state,
  cache, log and event site (`crates/ox-cli/src/commands/run.rs:1018`, `:1101`,
  `:1423`, `:1436`; `clean.rs:58`; `invalidate.rs:77`; `status.rs:84`;
  `init.rs:56`), and a rule's inputs and outputs resolve against the same
  working directory, so the two cannot be separated. `OXYMAKE_CACHE_DIR`,
  `OXYMAKE_JOBS`, `OXYMAKE_EXECUTOR` and `OXYMAKE_LOG` were documented in the
  book's configuration reference but appear in no `.rs` file, as does the
  `.oxymake/config.toml` described there as the store of project defaults (only
  `$XDG_CONFIG_HOME/oxymake/config.toml` is read, for `cache_validation` and
  `open_dashboard`). The requirement stands and still discharges
  `StateDbAtomicCommit`; the paper now states it as a constraint on the whole
  workspace and names the missing relocation mechanism as a limitation.
  Recorded in `docs/paper/ERRATUM.md` section D.
- Book reference (`reference/format.md`): the environment section documented
  `[env.NAME]` blocks with `type = "uv"` and a rule-level `env = "NAME"`.
  `RawRule` carries no `deny_unknown_fields` (`crates/ox-format/src/parse.rs:239`),
  so all three were parsed and silently discarded — a rule documented as
  running under `uv` ran without it, and its cache key omitted the environment.
  The supported spelling is `environment = { uv = "requirements.txt" }`, keyed
  by backend (`parse.rs:1277`). Reference corrected, and the SLURM backend's
  user-facing warning string, which advertised the same non-existent
  `type = "apptainer"` form, corrected with it.
- Book SLURM chapter and `README.md`: the chapter claimed OxyMake "automatically
  falls back to Apptainer" on SLURM and showed `apptainer exec <image>` as the
  generated command. `crates/ox-exec-slurm/src/job_script.rs:353,359` emits an
  `OXYMAKE_CONTAINER_CMD="apptainer exec …"` assignment that nothing expands —
  the rule command is appended verbatim (`job_script.rs:104-106`), so the job
  runs uncontained while the cache key still records the container
  (`crates/ox-cache/src/key.rs:185-220`). `nix` is an explicit no-op on SLURM
  and `uv` emits `uv sync` without `uv run`; only `conda` takes effect. The
  local executor wraps all five correctly
  (`crates/ox-exec-local/src/executor.rs:376-441`). Documented as a known
  limitation with a workaround; the backend defect is not fixed here.
- Paper and docs: corrected three claims the repository contradicts, the same
  class of error the CWL review (issue #1) found — this time about OxyMake
  itself. (1) The MCP surface: the paper claimed an agent can call `run`,
  `plan`, `status` and gate approval as tools; `crates/ox-mcp/src/tools.rs`
  registers eight tools (`ox_status`, `ox_plan`, `ox_dag`, `ox_logs`,
  `ox_history`, `ox_lint`, `ox_explain`, `ox_clean`) with no `ox_run` and no
  gate tool — read-only inspection plus a destructive `ox_clean`. Corrected in
  the paper, `AGENTS.md`/`CLAUDE.md`, `ox guide` and `ox-guide(1)`, plus a
  stale `ox_run` hint in `ox-mcp` and a comment naming a nonexistent
  `ox_subscribe` tool. (2) Snakemake translation: "All four translated without
  manual intervention" contradicted `benchmark/snakemake-compat/RESULTS.md`,
  which records 3–5 manual fixes per workflow and "All 4 workflows execute to
  completion after manual fixes"; the paper now names the interventions, cites
  the benchmark directory it actually evaluated, and calls `ox translate` a
  migration aid rather than a drop-in transpiler. (3) The `tags` rule field:
  documented as an array of strings, but `crates/ox-format/src/parse.rs:255`
  declares `BTreeMap<String, String>`, making the array form a hard parse error
  — so the flagship bioinformatics cookbook could not be loaded. All three are
  recorded in `docs/paper/ERRATUM.md` (new section D).
- Book: `concepts/tags.md` rewritten. It documented `ox run --tag`,
  `ox run --exclude-tag` and `ox dag --group-by tag`; none select jobs (no such
  `run` flags exist, and `dag`'s `--group-by` is accepted but unused). Tags are
  now described as they behave: key/value labels surfaced in `ox plan --json`
  and in `job_queued` events, filterable with `ox subscribe --where KEY=VALUE`.
- Cookbooks: both workflows now lint and run to completion (22/22 and 40/40
  jobs), verified end-to-end. Fixed an ambiguous producer between
  `call_variants` and `merge_vcf`, two aggregation rules missing
  `expand = "product"`, a `chromosomes` config key that cannot resolve a
  `{chrom}` wildcard, TOML-escaped `\t`/`\n` breaking an embedded `awk`
  program, a multi-line inline table (invalid TOML), and `asorti` — a GNU awk
  extension absent from the BSD awk on macOS. Stale sample `ox plan`
  transcripts replaced with real output.
- Cache keys now name workflow inputs relative to the workflow root (the
  invocation directory), allowing identical checkouts at different absolute
  paths to reuse cache entries. Key format v4: relative paths are interpreted
  from the root, `.`/`..` components are resolved lexically, and existing
  paths are canonicalized so a path escaping the root — by absolute spelling,
  `..` prefix, or symlink — enters the key as a normalized absolute path.
  Existing caches are cleanly invalidated by the format-version bump.
- Cache documentation now describes the shipped directory remote cache rather
  than unsupported S3 and GCS URLs.
- Paper (revision v3.1): corrected external-system claims about CWL, `cwltool`,
  Nextflow, Snakemake 7, Galaxy, Cromwell, WDL, Ray, Airflow/Argo, Bazel/Buck
  and Nix/Guix against primary sources, and narrowed OxyMake's own delivery
  claims (default `mtime+hash` verification depth, opt-in rather than
  default shared cache, self-contained rather than statically-linked binary,
  Kubernetes executor as planned). The standalone arXiv abstract, which had
  gone stale against the paper, is regenerated from the corrected TeX abstract.
- ADR-018's `cwltool` cache summary now reflects the current implementation,
  including the `(size, mtime)` fallback when no checksum is available.

## [0.1.0] - 2026-06-17

### Added
- Docs: a **Crate Graph** architecture page
  (`docs/book/src/architecture/crate-graph.md`) giving first-time contributors
  a mental model of the ~24 `ox-*` crates — the hexagonal, `ox-core`-centered
  structure, a per-crate role table, and the exact inter-crate edges verified
  against `cargo tree`. Added an **Architecture** section to the book ToC
  (between Concepts and Cookbook), linked it from `README.md`, and added a
  `docs/architecture/README.md` index alongside the existing `boundary.md`.
- `ox guide` and `ox help guide` — a concise operator handbook (orientation +
  pointers to the canonical docs). Shipped as `ox-guide(1)`.
- `oxymake(1)` man page for the alias binary, so `man oxymake` resolves
  (the `oxymake` and `ox` binaries share the same CLI surface).
- Man pages generated from the clap definitions (`just man` →
  `docs/man/*.1`; install with `just man-install`). `ox(1)` and
  `ox-run(1)` document exit codes, the `--json`/NDJSON machine interfaces,
  and the full `--cache-validation` resolution chain.
- `ox --help` and `ox run --help` now document exit codes (0/1/2) and the
  machine-readable interfaces (`--json`, `--report-json`, `ox.lock`).

### Changed
- Launch hygiene (MINOR polish batch): single-sourced the canonical project
  homepage on **`oxymake.dev`** — the domain the docs site actually deploys to.
  `CITATION.cff` (`url`), the packaging publish-metadata (`crates/oxymake`
  Cargo.toml `homepage`, `packaging/pypi` `Homepage`, the npm/crate reservation
  READMEs, `RESERVE-NAMES.md`, `RELEASING.md`'s `gh repo edit --homepage`), and
  the paper's availability URL no longer point at the stale `noogram.org/oxymake`
  third home. The GitHub repository URL (`github.com/noogram/oxymake`) is
  unchanged — it is the source location, not the homepage. The released
  CHANGELOG history entry that records the org transfer is left intact.
- `just ci` now runs `cargo check --workspace` as its first gate
  (`ci: check fmt-check lint test doc demo-ci`), matching CONTRIBUTING's
  "five gates" Definition of Done (build was the one gate the recipe skipped);
  added a `just check` recipe.
- Docs: the Google Cloud SLURM cookbook is renamed **Cloud HPC with SLURM** in
  the nav and page title, and now frames Google Cloud as *one* concrete worked
  example (OxyMake targets any SLURM cluster — on-prem, academic, or cloud)
  rather than a preferred provider. The concrete `gcloud` recipe is unchanged.
- README: the empty `HIBERNATION-BANNER` region is now self-documenting
  (`auto-managed region; empty while the project is awake`) so a first-time
  visitor reading the raw source sees intent, not an orphan comment. The
  START/END markers are kept — the hibernation protocol inserts the banner
  inside that region (see `docs/HIBERNATION.md`).
- README first screen and claim-framing pass for the public launch. The
  best-effort maintenance block moved off the hero (it was the second thing a
  visitor read) down to sit immediately before `## Project Status`, leaving a
  one-line pointer near the top. The Features benchmark bullet now leads with a
  crisp, honest claim — "33× faster DAG *resolution*" (qualified as
  resolution-only; cold end-to-end is slower) with the dense cold/warm/scale
  numbers and the version string left to the linked benchmark of record. The
  "no phantom re-runs" phrasing is scoped to the content-addressed `hash` mode
  (Snakemake 7.32.4 does not phantom-re-run on mtime churn either — see
  `bench/.../RESULTS.md`). The install section now leads with the Cargo paths
  that work today (`cargo install --git … ox-cli` and `--path crates/ox-cli`)
  and clearly marks Homebrew/PyPI/prebuilt-release binaries as available only
  from the first tagged release; `cargo install oxymake` is documented as a
  name-reservation placeholder (library-only, no binary), not an install path.
- Agent onboarding: scrubbed the maintainer-private cosmon surface from the
  public agent-facing entrypoints so a stranger's agent is no longer routed to
  tooling it lacks. `AGENTS.md` (and its `CLAUDE.md` symlink) now gates the
  Cosmon section behind an explicit "(maintainer-only; external contributors
  can ignore)" marker, makes the public chain (CONTRIBUTING.md → `ox help` /
  `ox guide` → `ox serve --mcp`) self-sufficient, and documents that the only
  tracked `.cosmon/` file (`artifact-map.toml`, a curated CI input per ADR-017)
  is intentional while `.cosmon/state/` is local-only. The `ox guide` handbook
  tail and the `Guide` doc-comment no longer end on `cs help` / `cs help guide`.
- Docs: the machine-facing reference pointer now resolves to
  `docs/book/src/reference/` everywhere. `CONTRIBUTING.md`, `STATUS.md`,
  and `docs/AUDIT-REPORT.md` previously pointed contributors at a
  `docs/agent/` tree that is not part of the public repo; those five
  references and the two stale "Present" audit rows now point at the
  book's reference chapter, which is the canonical machine-facing reference.
- `ox run --cache-validation` help now spells out the strategies and the
  resolution order (flag → `OX_CACHE_VALIDATION` → Oxymakefile `[config]`
  → `~/.config/oxymake/config.toml` → default `mtime+hash`).
- Requesting a target that no rule produces and that does not exist on disk
  now fails with an actionable message ("add a rule whose `output` matches
  it, or create it as a source file") instead of the bare "no rule produces
  output matching" error.

### Removed
- `ox run --where` and `ox run --materialize`: these flags were parsed but
  never wired to any behavior (silent no-ops). Use a target or `--rule` to
  filter, and the per-output `materialize` field in the Oxymakefile.

### Fixed
- README: the license badge linked only to `LICENSE-MIT` despite reading
  "MIT/Apache-2.0"; it now points at the `## License` section (both
  `LICENSE-MIT` and `LICENSE-APACHE` ship). The paper threat-model citation
  named a wrong, non-existent section number (`§3.1`); it now uses a stable
  named reference (the threat-model subsection) since the paper ships as
  `.tex` with no numbered PDF. The "Coming from Snakemake?" headline figure
  (`64 ms`) is corrected to `69 ms` to match the benchmark of record.
- Book: the flagship `getting-started/first-workflow.md` tutorial crashed on
  the first `ox run` a newcomer issues. Its Python `run` block wrote a dict as
  `stats = {{ ... }}`; OxyMake's interpolation does not unescape `{{`/`}}`, so
  the literal braces produced a Python set-of-dict and `TypeError: unhashable
  type: 'dict'`. Uses a plain dict literal (`{ ... }`) now and runs green
  end-to-end. A note documents that only recognized `{…}` placeholders are
  substituted and `{{`/`}}` are not escapes.
- Book: replaced invented CLI transcripts (`[1/3] … done`, `3/3 jobs completed
  successfully`, `Critical path: …`, `0 jobs to run`) with real binary output
  (`Completed: N succeeded, N failed, N skipped, N cancelled`, `Plan: N rules,
  N jobs, N source files`) across `output.md`, `first-workflow.md`,
  `reference/commands.md`, `concepts/{three-graphs,idempotent-execution,
  ray-integration,slurm-integration}.md`, and the bioinformatics/climate
  cookbooks. The JSON event examples now use the real `"event"`/`"job_id"`
  schema. Reference fixes: `--executor` lists `local`/`slurm`/`ray` (no `k8s`),
  exit codes are `0`/`1`/`2`, `ox query` operates on job-ids, and the removed
  `--tag`/`--where`/`--materialize` flags are gone from examples.
- Book: `installation.md` showed `oxymake 0.1.0` and `Created Oxymakefile.toml`;
  corrected to the real `ox 0.1.0` and `Initialized OxyMake project in .`.
- ADR index trinity reconciled: disk (17 ADRs), `docs/adr/README.md`, and
  `docs/adr/STATE.md` disagreed on the ADR set. ADR-016 and ADR-017 were on
  disk but missing from the README index, and `STATE.md` stopped at 015; all
  three now agree on 001–017. ADR-011's index title was realigned to its body
  ("Three-Stage State Pipeline"; the filename keeps the historical
  `three-layer` slug per the no-rename rule, noted inline).

### Docs / CI
- ADR `STATE.md` drift is now gated in CI: a new `adr-state` job regenerates
  `scripts/adr-lint.py --emit-state` and fails the build if the committed
  `docs/adr/STATE.md` is stale, so the index projection cannot silently drift.
- `getting-started/quickstart.md` (the most accurate getting-started page) is
  now listed in `SUMMARY.md`, so mdBook renders it.
- `mdbook-mermaid` is wired into `docs/book/book.toml` (preprocessor + JS/CSS
  assets), so ```mermaid``` fences render as diagrams instead of raw code. The
  docs-deploy workflow installs `mdbook-mermaid` 0.14.x (the version that
  targets mdBook 0.4.x). Relabeled `csv`/`jsonl`/`ssh-config` fences to
  `text`/`json` to silence highlight.js "unknown language" warnings.
- Added a golden-file transcript test (`ox-cli/tests/doc_transcript_golden.rs`,
  runs under `cargo test --workspace`) that pins the documented `ox plan`,
  `ox run`, `ox run --json`, `ox --version`, and `ox init` output formats, so
  doc/binary drift fails CI instead of shipping.

## [0.1.0-alpha] - 2026-06-02

First public release. OxyMake is a formally-specified, content-addressable
workflow engine shipped as a single static `ox` binary: it keeps Snakemake's
rule model but replaces the mtime heuristic with a BLAKE3 content-addressable
cache key, adds daemon-free cooperative multi-session execution, and specifies
its cross-session safety properties in TLA+. Prebuilt binaries for Linux and
macOS are attached to this release; the `oxymake` name is reserved on crates.io
(the binary ships via GitHub Releases — see RELEASING.md).

### Changed
- Repository moved to `github.com/noogram/oxymake` and the project home to
  `noogram.org/oxymake` (org transfer). Update clone/remote URLs accordingly.
  Maintainer contact is now `emmanuel@serie-research.dev` (Independent
  researcher).

### Added
- `STATUS.md` — per-surface stability declarations for the seven public
  surfaces (CLI, `Oxymakefile.toml`, `.oxymake/state.db`, NDJSON event
  stream, plugin Rule API, environment variables, `ox.lock`). Documents
  what is stable, what is unstable, and the SemVer contract for each.
  Per the §M8 public-contracts decision (2026-05-27, Q6 robustesse contracts publics).
- `CONTRIBUTING.md` — contributor guide referencing `STATUS.md`, the
  definition of done, TDD policy, and CHANGELOG discipline.
- `docs/format/env-vars.md` — canonical reference for environment
  variables OxyMake reads and sets. Declares the stability tier of each.
- `format_version` top-level field in `Oxymakefile.toml`. Optional today
  with default `"1"`. Versions the Oxymakefile schema independently of
  the `ox` binary version. Exposed as `Workflow::format_version` and
  `ox_format::parse::DEFAULT_FORMAT_VERSION` in the `ox-format` crate.
  The `ox init` starter template now writes it.
- Project scaffolding: Cargo workspace with 14 crates
- Founding thesis document (OXYMAKE-THESIS.md)
