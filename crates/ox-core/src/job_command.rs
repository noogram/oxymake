//! The command a rule's execution block means, before any environment.
//!
//! One function answers it for every executor: the local one runs it on this
//! host, and the Ray driver hands the same command to its workers, so that a
//! `script`, a `run` or a `call` rule reaches the same interpreter wherever
//! it is computed (#86). A `call` rule has no command here — each executor
//! generates its own wrapper script and runs that.

use crate::model::{ConcreteJob, ExecutionBlock, OutputRef};

/// The shell command a job's execution block means, or `None` for a `call`
/// rule, whose wrapper the executor generates itself.
pub fn command(job: &ConcreteJob) -> Option<String> {
    match &job.execution {
        ExecutionBlock::Shell { command } => Some(command.clone()),
        ExecutionBlock::Run { code, lang } => {
            // Execute inline code via the language interpreter. For Python
            // `run:` blocks (the Snakemake-translation path), inject a
            // preamble defining `input`, `output`, `params`, `wildcards`,
            // `threads`, `log`, and `resources` so the user code sees the
            // same injected objects Snakemake provides.
            let full = if is_python_lang(lang) {
                format!("{}\n{code}", python_run_preamble(job))
            } else {
                code.clone()
            };
            Some(format!("{lang} -c {}", shell_escape(&full)))
        }
        ExecutionBlock::Script { path, lang } => {
            let interpreter = lang.as_deref().unwrap_or("sh");
            Some(format!("{interpreter} {}", path.display()))
        }
        ExecutionBlock::Call { .. } => None,
    }
}

/// Minimally escape a string for safe embedding in a shell single-quote context.
pub fn shell_escape(s: &str) -> String {
    format!("'{}'", s.replace('\'', "'\\''"))
}

/// Returns `true` if the `run:` block's language is Python (the only language
/// for which we inject a Snakemake-compatible preamble).
fn is_python_lang(lang: &str) -> bool {
    let l = lang.trim();
    l == "python" || l == "python3" || l.starts_with("python")
}

/// Render a Python string literal that safely embeds `s` (handles quotes,
/// backslashes, newlines). JSON string syntax is a subset of Python's, so a
/// JSON-encoded string is a valid Python `str` literal.
fn py_str(s: &str) -> String {
    // serde_json always emits a double-quoted, fully-escaped string.
    serde_json::to_string(s).unwrap_or_else(|_| "\"\"".to_string())
}

/// File path of an input/output reference, if it is a concrete file.
fn ref_file_str(reference: &OutputRef) -> Option<String> {
    match reference {
        OutputRef::File(p) => Some(p.display().to_string()),
        _ => None,
    }
}

/// Build the Snakemake-compatible Python preamble for a `run:` block.
///
/// Defines `input`, `output`, `log` (list-like, with attribute access for
/// named entries and a space-joined `str()`), `params`, `wildcards`,
/// `resources` (dict-like with attribute access), and `threads` (int) so the
/// translated Snakemake `run:` body executes against the same namespace it
/// expects.
fn python_run_preamble(job: &ConcreteJob) -> String {
    // Positional file lists.
    let input_paths: Vec<String> = job
        .inputs
        .iter()
        .filter_map(|i| ref_file_str(&i.reference))
        .map(|s| py_str(&s))
        .collect();
    let output_paths: Vec<String> = job
        .outputs
        .iter()
        .filter_map(|o| ref_file_str(&o.reference))
        .map(|s| py_str(&s))
        .collect();

    // Named entries.
    let input_named: Vec<String> = job
        .inputs
        .iter()
        .filter_map(|i| {
            let name = i.name.as_ref()?;
            let path = ref_file_str(&i.reference)?;
            Some(format!("{}: {}", py_str(name), py_str(&path)))
        })
        .collect();
    let output_named: Vec<String> = job
        .outputs
        .iter()
        .filter_map(|o| {
            let name = o.name.as_ref()?;
            let path = ref_file_str(&o.reference)?;
            Some(format!("{}: {}", py_str(name), py_str(&path)))
        })
        .collect();

    // Log paths (stdout + stderr, in that order).
    let mut log_paths: Vec<String> = Vec::new();
    if let Some(ref s) = job.log.stdout {
        log_paths.push(py_str(s));
    }
    if let Some(ref s) = job.log.stderr {
        log_paths.push(py_str(s));
    }

    // params / wildcards as string-keyed dicts.
    let params: Vec<String> = job
        .params
        .iter()
        .map(|(k, v)| format!("{}: {}", py_str(k), py_str(v)))
        .collect();
    let wildcards: Vec<String> = job
        .wildcards
        .iter()
        .map(|(k, v)| format!("{}: {}", py_str(k), py_str(v)))
        .collect();

    // resources as a dict; threads derived from `cpu` (default 1).
    let resources: Vec<String> = job
        .resources
        .iter()
        .map(|(k, v)| {
            let val = match v {
                crate::model::ResourceValue::Int(n) => n.to_string(),
                crate::model::ResourceValue::Float(f) => f.0.to_string(),
                crate::model::ResourceValue::Str(s) => py_str(s),
            };
            format!("{}: {}", py_str(k), val)
        })
        .collect();
    let threads = job
        .resources
        .get("cpu")
        .and_then(|v| v.as_u64())
        .filter(|n| *n > 0)
        .unwrap_or(1);

    format!(
        r#"class _OxyIO(list):
    def __init__(self, items, names):
        list.__init__(self, items)
        self._names = names
        for _k, _v in names.items():
            setattr(self, _k, _v)
    def __str__(self):
        return " ".join(str(_x) for _x in self)
    def get(self, _k, _d=None):
        return self._names.get(_k, _d)
class _OxyNS(dict):
    def __init__(self, d):
        dict.__init__(self, d)
        for _k, _v in d.items():
            setattr(self, _k, _v)
    def __getattr__(self, _k):
        try:
            return self[_k]
        except KeyError:
            raise AttributeError(_k)
input = _OxyIO([{input_list}], {{{input_named}}})
output = _OxyIO([{output_list}], {{{output_named}}})
log = _OxyIO([{log_list}], {{}})
params = _OxyNS({{{params}}})
wildcards = _OxyNS({{{wildcards}}})
resources = _OxyNS({{{resources}}})
threads = {threads}"#,
        input_list = input_paths.join(", "),
        input_named = input_named.join(", "),
        output_list = output_paths.join(", "),
        output_named = output_named.join(", "),
        log_list = log_paths.join(", "),
        params = params.join(", "),
        wildcards = wildcards.join(", "),
        resources = resources.join(", "),
        threads = threads,
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::*;
    use std::collections::BTreeMap;
    use std::path::PathBuf;

    fn run_job(
        code: &str,
        inputs: Vec<ResolvedInput>,
        outputs: Vec<ResolvedOutput>,
    ) -> ConcreteJob {
        ConcreteJob {
            resume: None,
            id: JobId::from("run-test"),
            rule: RuleName::from("analyze"),
            wildcards: BTreeMap::from([("sample".into(), "s1".into())]),
            tags: BTreeMap::new(),
            inputs,
            outputs,
            execution: ExecutionBlock::Run {
                code: code.into(),
                lang: "python".into(),
            },
            resources: BTreeMap::from([("cpu".into(), ResourceValue::Int(4))]),
            env: Default::default(),
            environment: None,
            error_strategy: ErrorStrategy::default(),
            timeout: None,
            executor: None,
            priority: None,
            benchmark: None,
            params: BTreeMap::from([("seed".into(), "42".into())]),
            param_files: Vec::new(),
            log: LogConfig::default(),
            shell_executable: None,
            clean_outputs: Default::default(),
            platform_scope: Default::default(),
            reproducibility: ReproducibilityClass::default(),
        }
    }

    /// Every executor asks this one function, so the command of each kind of
    /// execution block is pinned here (#86).
    #[test]
    fn each_execution_block_has_one_command() {
        let mut job = run_job("pass", vec![], vec![]);
        job.execution = ExecutionBlock::Shell {
            command: "echo hi".into(),
        };
        assert_eq!(command(&job).as_deref(), Some("echo hi"));

        job.execution = ExecutionBlock::Script {
            path: PathBuf::from("scripts/plot.R"),
            lang: Some("Rscript".into()),
        };
        assert_eq!(command(&job).as_deref(), Some("Rscript scripts/plot.R"));

        // No language named: the interpreter is `sh`, as it has always been.
        job.execution = ExecutionBlock::Script {
            path: PathBuf::from("scripts/go.sh"),
            lang: None,
        };
        assert_eq!(command(&job).as_deref(), Some("sh scripts/go.sh"));

        job.execution = ExecutionBlock::Run {
            code: "print(1)".into(),
            lang: "julia".into(),
        };
        assert_eq!(command(&job).as_deref(), Some("julia -c 'print(1)'"));

        // Python is the one language whose code is given the preamble.
        job.execution = ExecutionBlock::Run {
            code: "print(threads)".into(),
            lang: "python".into(),
        };
        let python = command(&job).unwrap();
        assert!(
            python.starts_with("python -c 'class _OxyIO(list):"),
            "{python}"
        );
        assert!(python.ends_with("\nprint(threads)'"), "{python}");

        // A `call` rule has no command: each executor writes its own wrapper.
        job.execution = ExecutionBlock::Call {
            function: "study:compute".into(),
            lang: "python".into(),
        };
        assert_eq!(command(&job), None);
    }

    #[test]
    fn is_python_lang_variants() {
        assert!(is_python_lang("python"));
        assert!(is_python_lang("python3"));
        assert!(is_python_lang("python3.12"));
        assert!(is_python_lang(" python "));
        assert!(!is_python_lang("bash"));
        assert!(!is_python_lang("Rscript"));
    }

    #[test]
    fn py_str_escapes_quotes_and_backslashes() {
        assert_eq!(py_str("a"), "\"a\"");
        assert_eq!(py_str("a\"b"), "\"a\\\"b\"");
        assert_eq!(py_str("a\\b"), "\"a\\\\b\"");
    }

    #[test]
    fn python_run_preamble_defines_snakemake_objects() {
        let job = run_job(
            "pass",
            vec![ResolvedInput {
                reference: OutputRef::File(PathBuf::from("data/s1.csv")),
                name: Some("table".into()),
                format: None,
            }],
            vec![ResolvedOutput {
                reference: OutputRef::File(PathBuf::from("results/s1.json")),
                name: None,
                format: None,
                lifecycle: OutputLifecycle::default(),
                materialize: MaterializePolicy::default(),
            }],
        );
        let preamble = python_run_preamble(&job);
        assert!(
            preamble.contains(r#"input = _OxyIO(["data/s1.csv"]"#),
            "{preamble}"
        );
        assert!(preamble.contains(r#""table": "data/s1.csv""#), "{preamble}");
        assert!(
            preamble.contains(r#"output = _OxyIO(["results/s1.json"]"#),
            "{preamble}"
        );
        assert!(preamble.contains(r#""seed": "42""#), "{preamble}");
        assert!(preamble.contains(r#""sample": "s1""#), "{preamble}");
        assert!(preamble.contains("threads = 4"), "{preamble}");
        assert!(
            preamble.contains(r#"resources = _OxyNS({"cpu": 4})"#),
            "{preamble}"
        );
        // An unnamed output contributes no entry to the named dict.
        assert!(
            preamble.contains("output = _OxyIO([\"results/s1.json\"], {})"),
            "{preamble}"
        );
    }

    /// The other half of the preamble: an unnamed input, a named output, a
    /// reference that is not a file, and `threads` without a `cpu`.
    #[test]
    fn the_preamble_names_what_is_named_and_counts_what_is_counted() {
        let mut job = run_job(
            "pass",
            vec![
                ResolvedInput {
                    reference: OutputRef::File(PathBuf::from("data/plain.csv")),
                    name: None,
                    format: None,
                },
                // Not a file: it has no path to put in the list.
                ResolvedInput {
                    reference: OutputRef::InMemory { type_hint: None },
                    name: Some("held".into()),
                    format: None,
                },
            ],
            vec![ResolvedOutput {
                reference: OutputRef::File(PathBuf::from("results/named.json")),
                name: Some("report".into()),
                format: None,
                lifecycle: OutputLifecycle::default(),
                materialize: MaterializePolicy::default(),
            }],
        );
        let preamble = python_run_preamble(&job);
        assert!(
            preamble.contains("input = _OxyIO([\"data/plain.csv\"], {})"),
            "{preamble}"
        );
        assert!(
            preamble.contains(
                "output = _OxyIO([\"results/named.json\"], {\"report\": \"results/named.json\"})"
            ),
            "{preamble}"
        );

        // `threads` is the rule's `cpu`, and 1 when it declares none.
        job.resources.remove("cpu");
        assert!(python_run_preamble(&job).contains("threads = 1"));
        // A `cpu` of zero is no threads at all: one is the floor.
        job.resources.insert("cpu".into(), ResourceValue::Int(0));
        assert!(python_run_preamble(&job).contains("threads = 1"));
        job.resources.insert("cpu".into(), ResourceValue::Int(7));
        assert!(python_run_preamble(&job).contains("threads = 7"));

        // Every kind of resource value reaches the dict in its own form.
        job.resources
            .insert("gpu_memory".into(), ResourceValue::Float(2.5.into()));
        job.resources
            .insert("queue".into(), ResourceValue::Str("gpu".into()));
        assert!(
            python_run_preamble(&job)
                .contains(r#"resources = _OxyNS({"cpu": 7, "gpu_memory": 2.5, "queue": "gpu"})"#),
            "{}",
            python_run_preamble(&job)
        );
    }

    /// The log entries are the job's stdout and stderr, in that order.
    #[test]
    fn the_preamble_lists_the_logs_in_order() {
        let mut job = run_job("pass", vec![], vec![]);
        job.log.stdout = Some("logs/out.txt".into());
        job.log.stderr = Some("logs/err.txt".into());
        assert!(
            python_run_preamble(&job)
                .contains("log = _OxyIO([\"logs/out.txt\", \"logs/err.txt\"], {})")
        );
        job.log.stdout = None;
        assert!(python_run_preamble(&job).contains("log = _OxyIO([\"logs/err.txt\"], {})"));
    }

    #[test]
    fn shell_escape_quotes_what_a_shell_would_split() {
        assert_eq!(shell_escape("my file.txt"), "'my file.txt'");
        assert_eq!(shell_escape("it's a file"), "'it'\\''s a file'");
    }
}
