//! Call-mode wrapper script generation for Ray.
//!
//! Generates a Python script that runs inside a Ray job and:
//! 1. Retrieves `InMemory` inputs from the Ray object store via `ray.get()`
//! 2. Reads `File` inputs from disk using auto-detected codecs
//! 3. Imports and calls the target function
//! 4. Writes every declared output to the shared filesystem with its codec
//!
//! The project directory comes first on `sys.path`, before any import the
//! wrapper makes: a local run's wrapper lives in the project, and a module
//! beside the Oxymakefile must be found on Ray too (#119).
//!
//! A declared file is written whatever the output's `materialize` says: no
//! executor can keep it off the disk, and nothing else carries the value to
//! the next rule (#105, #106). The wrapper no longer calls `ray.put()` and
//! writes no object manifest: no code ever read the references back, and
//! every task wrote the same file in the user's project.

use std::collections::BTreeMap;
use std::fmt::Write;
use std::path::Path;

use ox_codec_core::codec::FormatCodec;
use ox_codec_core::registry;
use ox_core::model::{ConcreteJob, ExecutionBlock, OutputRef};

use crate::error::RayError;

/// Input descriptor for the Ray call-mode wrapper.
struct InputArg<'a> {
    /// Variable name in the generated Python script.
    var_name: String,
    /// Source: either a file path or an object ref env var.
    source: InputSource<'a>,
    /// Optional named argument for the function call.
    param_name: Option<&'a str>,
}

enum InputSource<'a> {
    /// Read from disk via codec.
    File {
        file_path: &'a Path,
        codec: &'static FormatCodec,
    },
    /// Retrieve from Ray object store.
    ObjectStore {
        /// Environment variable containing the hex-encoded object ref.
        env_var: String,
    },
}

/// Output descriptor for the Ray call-mode wrapper.
struct OutputArg<'a> {
    /// Output name, which names the key of a multi-output return.
    name: Option<&'a str>,
    /// Where the output is written.
    file_path: &'a Path,
    /// Codec the output is written with.
    codec: &'static FormatCodec,
}

/// Generate a Python wrapper script for a call-mode Ray job.
///
/// The generated script handles:
/// - Reading inputs from disk, or from the object store (`ray.get()`), which
///   needs `ray.init()` and is the only reason the wrapper imports `ray`
/// - Calling the target function
/// - Writing every declared output to the shared filesystem with its codec
pub fn generate_wrapper(job: &ConcreteJob) -> Result<String, RayError> {
    let (function, _lang) = match &job.execution {
        ExecutionBlock::Call { function, lang } => (function.as_str(), lang.as_str()),
        _ => {
            return Err(RayError::CallModeError(
                "generate_wrapper called on non-Call execution block".into(),
            ));
        }
    };

    let (module_path, func_name) = parse_function_ref(function)?;
    let inputs = resolve_inputs(&job.inputs)?;
    let outputs = resolve_outputs(&job.outputs)?;

    // Collect codec imports needed for file I/O.
    let mut codecs_used: Vec<&FormatCodec> = Vec::new();
    for inp in &inputs {
        if let InputSource::File { codec, .. } = &inp.source {
            codecs_used.push(codec);
        }
    }
    for out in &outputs {
        codecs_used.push(out.codec);
    }
    let codec_imports = registry::collect_imports(&codecs_used);

    let mut script = String::with_capacity(4096);

    // Header.
    writeln!(script, "#!/usr/bin/env python3").unwrap();
    writeln!(
        script,
        "\"\"\"Auto-generated Ray call-mode wrapper by OxyMake.\"\"\""
    )
    .unwrap();
    writeln!(script, "import json").unwrap();
    writeln!(script, "import os").unwrap();
    writeln!(script, "import sys").unwrap();
    // The working directory is the project on every path that starts this
    // wrapper. Python puts the directory of the script it runs first on
    // `sys.path`, which on Ray is the staging directory under
    // `.oxymake/runs/`; a local run writes the wrapper into the project
    // itself, so the project comes first there. Put it first here too, ahead
    // of `PYTHONPATH`, so the same module is found on both executors (#119).
    writeln!(script, "sys.path.insert(0, os.getcwd())").unwrap();
    // Only an object-store input needs Ray inside the wrapper; a wrapper that
    // reads and writes files is an ordinary subprocess, and a declared
    // environment then does not have to hold `ray` itself.
    let from_object_store = inputs
        .iter()
        .any(|inp| matches!(inp.source, InputSource::ObjectStore { .. }));
    if from_object_store {
        writeln!(script, "import ray").unwrap();
    }
    writeln!(script).unwrap();

    // Codec imports.
    for imp in &codec_imports {
        writeln!(script, "{imp}").unwrap();
    }
    if !codec_imports.is_empty() {
        writeln!(script).unwrap();
    }

    if from_object_store {
        // Connecting is what makes `ray.get()` possible.
        writeln!(script, "# Connect to the Ray runtime").unwrap();
        writeln!(script, "ray.init()").unwrap();
        writeln!(script).unwrap();
    }

    // Import the target function.
    writeln!(script, "# Import the target function").unwrap();
    writeln!(script, "from {module_path} import {func_name}").unwrap();
    writeln!(script).unwrap();

    // Deserialize / retrieve inputs.
    writeln!(script, "# Load inputs").unwrap();
    for inp in &inputs {
        match &inp.source {
            InputSource::File { file_path, codec } => {
                let read_expr = codec
                    .python_read
                    .replace("{path}", &format!("{:?}", file_path.display()));
                writeln!(script, "{} = {}", inp.var_name, read_expr).unwrap();
            }
            InputSource::ObjectStore { env_var } => {
                writeln!(
                    script,
                    "{var} = ray.get(ray.ObjectRef(bytes.fromhex(os.environ[\"{env_var}\"])))",
                    var = inp.var_name,
                )
                .unwrap();
            }
        }
    }
    writeln!(script).unwrap();

    // Call the function.
    writeln!(script, "# Call the function").unwrap();
    let call_args = build_call_args(&inputs, &job.params);
    if outputs.len() <= 1 {
        writeln!(script, "_result = {func_name}({call_args})").unwrap();
    } else {
        writeln!(script, "_result = {func_name}({call_args})").unwrap();
        writeln!(script).unwrap();
        writeln!(script, "# Unpack multiple return values").unwrap();
        let has_named = outputs.iter().any(|o| o.name.is_some());
        if has_named {
            for (i, out) in outputs.iter().enumerate() {
                let key = match out.name {
                    Some(n) => n.to_string(),
                    None => i.to_string(),
                };
                writeln!(script, "_out_{i} = _result[\"{key}\"]").unwrap();
            }
        } else {
            let vars: Vec<String> = (0..outputs.len()).map(|i| format!("_out_{i}")).collect();
            writeln!(script, "{} = _result", vars.join(", ")).unwrap();
        }
    }
    writeln!(script).unwrap();

    // Write every declared output, whatever its `materialize` says: the
    // driver checks the same files afterwards, and a value other than
    // `always` asked for a saving no executor makes (#105, #106).
    writeln!(script, "# Write outputs").unwrap();
    writeln!(script).unwrap();

    for (i, out) in outputs.iter().enumerate() {
        let result_var = if outputs.len() == 1 {
            "_result".to_string()
        } else {
            format!("_out_{i}")
        };
        let write_stmt = out
            .codec
            .python_write
            .replace("{obj}", &result_var)
            .replace("{path}", &format!("{:?}", out.file_path.display()));
        writeln!(script, "{write_stmt}").unwrap();
        writeln!(script).unwrap();
    }
    writeln!(
        script,
        "print(\"OxyMake: call-mode job completed successfully\")"
    )
    .unwrap();

    Ok(script)
}

/// Parse a function reference like `"pipeline.features:compute"`.
fn parse_function_ref(function: &str) -> Result<(&str, &str), RayError> {
    let (module, func) = function.split_once(':').ok_or_else(|| {
        RayError::CallModeError(format!(
            "call mode function {function:?} must be in 'module:function' format"
        ))
    })?;
    if module.is_empty() || func.is_empty() {
        return Err(RayError::CallModeError(format!(
            "call mode function {function:?} has empty module or function name"
        )));
    }
    Ok((module, func))
}

/// Resolve inputs to their wrapper-script descriptors.
fn resolve_inputs(inputs: &[ox_core::model::ResolvedInput]) -> Result<Vec<InputArg<'_>>, RayError> {
    let mut args = Vec::with_capacity(inputs.len());

    for (i, input) in inputs.iter().enumerate() {
        let var_name = match &input.name {
            Some(name) => format!("_inp_{name}"),
            None => format!("_inp_{i}"),
        };

        let source = match &input.reference {
            OutputRef::File(p) => {
                let codec =
                    registry::lookup(p.as_path(), input.format.as_deref()).map_err(|e| {
                        RayError::CallModeError(format!(
                            "cannot detect format for input {}: {e}",
                            p.display()
                        ))
                    })?;
                InputSource::File {
                    file_path: p.as_path(),
                    codec,
                }
            }
            OutputRef::InMemory { .. } => {
                let env_var = format!("OXYMAKE_OBJREF_{}", i);
                InputSource::ObjectStore { env_var }
            }
            OutputRef::Virtual { id, .. } => {
                return Err(RayError::CallModeError(format!(
                    "virtual inputs are not supported in Ray call mode: {id}"
                )));
            }
        };

        args.push(InputArg {
            var_name,
            source,
            param_name: input.name.as_deref(),
        });
    }

    Ok(args)
}

/// Resolve outputs to their wrapper-script descriptors.
fn resolve_outputs(
    outputs: &[ox_core::model::ResolvedOutput],
) -> Result<Vec<OutputArg<'_>>, RayError> {
    let mut args = Vec::with_capacity(outputs.len());

    for output in outputs {
        // `materialize` is not read here: every declared file is written, and
        // the driver then checks it. An output with no path of its own is
        // refused rather than dropped in silence, which is what #105 was.
        let (file_path, codec) = match &output.reference {
            OutputRef::File(p) => {
                let codec =
                    registry::lookup(p.as_path(), output.format.as_deref()).map_err(|e| {
                        RayError::CallModeError(format!(
                            "cannot detect format for output {}: {e}",
                            p.display()
                        ))
                    })?;
                (p.as_path(), codec)
            }
            OutputRef::InMemory { type_hint } => {
                return Err(RayError::CallModeError(format!(
                    "an in-memory output is not supported in Ray call mode: {}",
                    type_hint.as_deref().unwrap_or("unnamed")
                )));
            }
            OutputRef::Virtual { id, .. } => {
                return Err(RayError::CallModeError(format!(
                    "virtual outputs are not supported in Ray call mode: {id}"
                )));
            }
        };

        args.push(OutputArg {
            name: output.name.as_deref(),
            file_path,
            codec,
        });
    }

    Ok(args)
}

/// Build the function call argument string.
///
/// Params from the job configuration are appended as additional keyword arguments.
fn build_call_args(inputs: &[InputArg<'_>], params: &BTreeMap<String, String>) -> String {
    // Python requires positional arguments before keyword arguments:
    // emitting inputs in declaration order would generate `f(name=a, b)`
    // (a SyntaxError) whenever a named input precedes an anonymous one.
    let mut parts: Vec<String> = inputs
        .iter()
        .filter(|inp| inp.param_name.is_none())
        .map(|inp| inp.var_name.clone())
        .collect();
    parts.extend(inputs.iter().filter_map(|inp| {
        inp.param_name
            .map(|name| format!("{name}={}", inp.var_name))
    }));

    // Append params as keyword arguments.
    for (key, value) in params {
        if value.parse::<i64>().is_ok() || value.parse::<f64>().is_ok() {
            parts.push(format!("{key}={value}"));
        } else if value == "true" || value == "false" {
            let py_bool = if value == "true" { "True" } else { "False" };
            parts.push(format!("{key}={py_bool}"));
        } else {
            parts.push(format!("{key}={value:?}"));
        }
    }

    parts.join(", ")
}

/// Build the shell command to execute the call-mode wrapper script.
pub fn wrapper_command(script_path: &Path) -> String {
    wrapper_command_with_python(script_path, "python3")
}

/// Build a wrapper command using one Python executable, with shell-quoted paths.
/// The interpreter is a path or executable name, not a shell command.
pub(crate) fn wrapper_command_with_python(script_path: &Path, python: &str) -> String {
    let interpreter = if python == "python3" {
        "python3".to_string()
    } else {
        format!("'{}'", python.replace('\'', "'\\''"))
    };
    format!(
        "{interpreter} '{}'",
        script_path.to_string_lossy().replace('\'', "'\\''")
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use ox_core::model::*;
    use std::collections::BTreeMap;
    use std::path::PathBuf;

    /// H26: Python requires positional arguments before keyword arguments.
    /// A named input listed before an anonymous one must not generate
    /// `f(name=a, b)` — that is a SyntaxError.
    #[test]
    fn call_args_positionals_before_keywords() {
        let codec = registry::lookup(Path::new("x.parquet"), None).unwrap();
        let inputs = vec![
            InputArg {
                var_name: "_inp_cfg".into(),
                source: InputSource::File {
                    file_path: Path::new("cfg.parquet"),
                    codec,
                },
                param_name: Some("cfg"),
            },
            InputArg {
                var_name: "_inp_1".into(),
                source: InputSource::ObjectStore {
                    env_var: "OX_OBJ_1".into(),
                },
                param_name: None,
            },
        ];
        let args = build_call_args(&inputs, &BTreeMap::new());
        assert_eq!(args, "_inp_1, cfg=_inp_cfg");
    }

    fn call_job(
        function: &str,
        inputs: Vec<ResolvedInput>,
        outputs: Vec<ResolvedOutput>,
    ) -> ConcreteJob {
        ConcreteJob {
            resume: None,
            id: JobId::from("test-call-1"),
            rule: RuleName::from("test-rule"),
            wildcards: BTreeMap::new(),
            tags: BTreeMap::new(),
            inputs,
            outputs,
            execution: ExecutionBlock::Call {
                function: function.to_string(),
                lang: "python".into(),
            },
            resources: BTreeMap::new(),
            env: Default::default(),
            environment: None,
            error_strategy: ErrorStrategy::default(),
            timeout: None,
            executor: None,
            priority: None,
            benchmark: None,
            params: BTreeMap::new(),
            param_files: Vec::new(),
            log: LogConfig::default(),
            shell_executable: None,
            clean_outputs: Default::default(),
            platform_scope: Default::default(),
            reproducibility: ReproducibilityClass::default(),
        }
    }

    /// Regression (#119): the wrapper is written under `.oxymake/runs/`, so
    /// `sys.path[0]` is the staging directory and a module beside the
    /// Oxymakefile was not importable. The project comes first, before every
    /// import the wrapper makes — the codecs' and the function's.
    #[test]
    fn the_project_comes_first_on_the_path_before_any_import() {
        let job = call_job(
            "pipeline.features:compute",
            vec![ResolvedInput {
                reference: OutputRef::File(PathBuf::from("data/prices.parquet")),
                name: Some("prices".into()),
                format: None,
            }],
            vec![ResolvedOutput {
                reference: OutputRef::File(PathBuf::from("features/signal.parquet")),
                name: None,
                lifecycle: OutputLifecycle::Permanent,
                materialize: MaterializePolicy::Always,
                format: None,
            }],
        );
        let script = generate_wrapper(&job).unwrap();
        let first = script
            .find("sys.path.insert(0, os.getcwd())")
            .unwrap_or_else(|| panic!("the wrapper does not put the project first: {script}"));
        for line in script.lines().filter(|line| {
            line.starts_with("import ") || line.starts_with("from ") || line.contains(" import ")
        }) {
            let at = script.find(line).unwrap();
            let standard = ["import json", "import os", "import sys"].contains(&line);
            assert!(
                standard || at > first,
                "{line:?} is imported before the project is on the path: {script}"
            );
        }
    }

    #[test]
    fn test_generate_wrapper_file_io() {
        let job = call_job(
            "pipeline.features:compute",
            vec![ResolvedInput {
                reference: OutputRef::File(PathBuf::from("data/prices.parquet")),
                name: Some("prices".into()),
                format: None,
            }],
            vec![ResolvedOutput {
                reference: OutputRef::File(PathBuf::from("features/signal.parquet")),
                name: None,
                lifecycle: OutputLifecycle::Permanent,
                materialize: MaterializePolicy::Always,
                format: None,
            }],
        );

        let script = generate_wrapper(&job).unwrap();
        assert!(script.contains("from pipeline.features import compute"));
        assert!(script.contains("_inp_prices"));
        assert!(script.contains(".to_parquet("));
        // Nothing of this wrapper touches the object store.
        assert!(!script.contains("import ray"), "{script}");
        assert!(!script.contains("ray.put("), "{script}");
        assert!(!script.contains("object_manifest.json"), "{script}");
    }

    /// An object-store input is the one thing that still needs Ray inside the
    /// wrapper. No workflow file produces one: `ox_core::resolver` only ever
    /// builds `OutputRef::File`.
    #[test]
    fn test_generate_wrapper_in_memory_input() {
        let job = call_job(
            "pipeline.transform:run",
            vec![ResolvedInput {
                reference: OutputRef::InMemory {
                    type_hint: Some("DataFrame".into()),
                },
                name: Some("data".into()),
                format: None,
            }],
            vec![ResolvedOutput {
                reference: OutputRef::File(PathBuf::from("output/result.parquet")),
                name: None,
                lifecycle: OutputLifecycle::Temporary,
                materialize: MaterializePolicy::Never,
                format: None,
            }],
        );

        let script = generate_wrapper(&job).unwrap();
        assert!(script.contains("import ray"));
        assert!(script.contains("ray.init()"));
        assert!(script.contains("ray.get(ray.ObjectRef(bytes.fromhex("));
        assert!(script.contains("OXYMAKE_OBJREF_0"));
        // The declared file is written, `never` or not.
        assert!(script.contains(".to_parquet("));
        assert!(!script.contains("ray.put("), "{script}");
    }

    /// An output with no path of its own would be written nowhere and carried
    /// nowhere: refused, not dropped in silence (#105).
    #[test]
    fn test_generate_wrapper_refuses_an_in_memory_output() {
        let job = call_job(
            "pipeline.transform:run",
            vec![],
            vec![ResolvedOutput {
                reference: OutputRef::InMemory {
                    type_hint: Some("DataFrame".into()),
                },
                name: None,
                lifecycle: OutputLifecycle::Temporary,
                materialize: MaterializePolicy::Never,
                format: None,
            }],
        );

        let message = generate_wrapper(&job).unwrap_err().to_string();
        assert!(message.contains("in-memory output"), "{message}");
        assert!(message.contains("DataFrame"), "{message}");
    }

    /// Each of the four values writes the same file with the same codec.
    #[test]
    fn test_generate_wrapper_writes_the_file_for_every_policy() {
        for materialize in [
            MaterializePolicy::Always,
            MaterializePolicy::Auto,
            MaterializePolicy::Never,
            MaterializePolicy::Final,
        ] {
            let job = call_job(
                "pipeline.features:compute",
                vec![ResolvedInput {
                    reference: OutputRef::File(PathBuf::from("data/input.parquet")),
                    name: None,
                    format: None,
                }],
                vec![ResolvedOutput {
                    reference: OutputRef::File(PathBuf::from("output/result.parquet")),
                    name: None,
                    lifecycle: OutputLifecycle::Permanent,
                    materialize,
                    format: None,
                }],
            );

            let script = generate_wrapper(&job).unwrap();
            assert!(script.contains(".to_parquet("), "{materialize}: {script}");
            assert!(!script.contains("ray.put("), "{materialize}: {script}");
            assert!(
                !script.contains("object_manifest.json"),
                "{materialize}: {script}"
            );
        }
    }

    #[test]
    fn test_generate_wrapper_multiple_outputs() {
        let job = call_job(
            "pipeline.split:run",
            vec![ResolvedInput {
                reference: OutputRef::File(PathBuf::from("data/combined.csv")),
                name: None,
                format: None,
            }],
            vec![
                ResolvedOutput {
                    reference: OutputRef::File(PathBuf::from("output/train.csv")),
                    name: Some("train".into()),
                    lifecycle: OutputLifecycle::Permanent,
                    materialize: MaterializePolicy::Always,
                    format: None,
                },
                ResolvedOutput {
                    reference: OutputRef::File(PathBuf::from("output/test.csv")),
                    name: Some("test".into()),
                    lifecycle: OutputLifecycle::Permanent,
                    materialize: MaterializePolicy::Always,
                    format: None,
                },
            ],
        );

        let script = generate_wrapper(&job).unwrap();
        assert!(script.contains("_result[\"train\"]"));
        assert!(script.contains("_result[\"test\"]"));
        assert!(script.contains("_out_0.to_csv("), "{script}");
        assert!(script.contains("_out_1.to_csv("), "{script}");
    }

    #[test]
    fn test_parse_function_ref() {
        let (m, f) = parse_function_ref("pipeline.features:compute").unwrap();
        assert_eq!(m, "pipeline.features");
        assert_eq!(f, "compute");
    }

    #[test]
    fn test_parse_function_ref_invalid() {
        assert!(parse_function_ref("no_colon").is_err());
        assert!(parse_function_ref(":func").is_err());
        assert!(parse_function_ref("module:").is_err());
    }

    #[test]
    fn test_non_call_block_rejected() {
        let mut job = call_job("mod:func", vec![], vec![]);
        job.execution = ExecutionBlock::Shell {
            command: "echo hi".into(),
        };
        assert!(generate_wrapper(&job).is_err());
    }
}
