//! `when` conditions that can never match what they name (#107).
//!
//! [`evaluate_guard`](ox_core::resolver::evaluate_guard) reads a missing list,
//! an unknown wildcard or a regular expression that does not compile as
//! `false` — or as `true` for `not_in` and `not_eq`. The rule then silently
//! produces no job, or applies to everything. This module finds those
//! mistakes before any evaluation, at every depth of `and`, `or` and `not`.
//!
//! The judgement is made on the configuration the command will really use:
//! the file's own `[config]`, the lists of the included files, the values of
//! a `--profile`, and those of `--set`. A list `--set` provides is not a
//! mistake.
//!
//! Under `format_version = "2"` each defect refuses the file. Under schema 1,
//! which must keep accepting the files it accepts, each is a warning and the
//! evaluation stays as it is.

use std::collections::BTreeSet;
use std::fmt;
use std::path::{Path, PathBuf};

use ox_core::error::ParseError;
use ox_core::model::{GuardExpr, Rule};
use ox_core::resolver::Config;
use ox_core::wildcard::Pattern;
use regex::Regex;

use crate::parse::Workflow;

/// A `when` condition naming something the rule or the configuration does not
/// hold, so the rule either never applies or always does.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Defect {
    /// The file the rule is written in — an included file keeps its own name.
    pub file: PathBuf,
    /// The rule that holds the condition.
    pub rule: String,
    /// The key at fault, for example `when.values`.
    pub key: String,
    /// The value as written.
    pub value: String,
    /// Why the condition can never match.
    pub reason: String,
    /// The list the configuration does not hold, when that is the mistake:
    /// the only one of the four that `--set` or a `--profile` can repair.
    pub missing_list: Option<String>,
}

/// How a command judges a list `"@name"` its configuration does not hold.
///
/// The other mistakes do not depend on the configuration a run is given, and
/// every command answers them the same.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MissingList {
    /// The configuration is the one the rules are resolved with: a defect.
    Refused,
    /// The file is judged on its own, before any run: a defect, unless one of
    /// its profiles sets the list.
    RefusedUnlessInProfile,
    /// The command has neither `--set` nor `--profile`, and may be reading
    /// the file of a run that had them: a warning, whatever the schema.
    Warned,
}

impl fmt::Display for Defect {
    /// Without the file: the error wraps this with the file it refuses, and
    /// the warning prefixes it with the same name.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "rule `{}`: `{}` = {}: {}",
            self.rule, self.key, self.value, self.reason
        )
    }
}

impl Defect {
    /// The one-line warning a schema 1 file gets, file included.
    pub fn warning(&self) -> String {
        format!("{}: {self}", self.file.display())
    }
}

/// Check every `when` of `workflow` against the configuration `config` that
/// the command will resolve the rules with.
///
/// Returns the warnings to print when the rule's own file is schema 1, and
/// the first defect as an error when it is schema 2. Run once per command,
/// after `--profile` and `--set` are applied; every surface that loads a
/// workflow calls this same function, and says with `missing_list` what a
/// list absent from `config` means to it.
pub fn check(
    workflow: &Workflow,
    config: &Config,
    missing_list: MissingList,
) -> Result<Vec<String>, ParseError> {
    let mut warnings = Vec::new();
    for defect in defects(workflow, config) {
        let mut refused = workflow.rule_format_version(&defect.rule) == "2";
        if let Some(list) = &defect.missing_list {
            match missing_list {
                MissingList::Refused => {}
                MissingList::RefusedUnlessInProfile if set_by_a_profile(workflow, list) => continue,
                MissingList::RefusedUnlessInProfile => {}
                MissingList::Warned => refused = false,
            }
        }
        if refused {
            return Err(crate::schema::error(&defect.file, defect.to_string()));
        }
        warnings.push(defect.warning());
    }
    Ok(warnings)
}

/// Whether a profile of the file defines `list`: a comma makes a list of a
/// `set` value, as it does for `--set`.
fn set_by_a_profile(workflow: &Workflow, list: &str) -> bool {
    workflow
        .profiles
        .values()
        .any(|profile| profile.set.get(list).is_some_and(|v| v.contains(',')))
}

/// Every defect of every rule, in rule order, whatever the schema.
pub fn defects(workflow: &Workflow, config: &Config) -> Vec<Defect> {
    let mut out = Vec::new();
    for rule in &workflow.rules {
        let name = rule.name.as_str();
        let file = workflow.rule_file(name);
        // What the parser could not keep: an element of `values` that is not
        // a string is dropped before the rule exists.
        out.extend(
            workflow
                .guard_defects
                .iter()
                .filter(|d| d.rule == name)
                .cloned(),
        );
        let Some(guard) = &rule.when else {
            continue;
        };
        let fields = bound_fields(rule, config);
        walk(guard, name, &file, fields.as_ref(), config, &mut out);
    }
    out
}

/// The wildcard names the evaluation really sees.
///
/// The resolver binds them by matching a target against the rule's **output**
/// patterns, `{config.X}` substituted first, exactly as `ProducerIndex` does;
/// `wildcard_constraints` names the same wildcards and is accepted with them.
/// `None` means no name can be judged: a rule with no output is never found
/// as a producer, so its guard is never evaluated, and a pattern the wildcard
/// parser rejects is reported by the resolver, not here.
fn bound_fields(rule: &Rule, config: &Config) -> Option<BTreeSet<String>> {
    if rule.outputs.is_empty() {
        return None;
    }
    let mut names = BTreeSet::new();
    for output in &rule.outputs {
        let expanded =
            crate::targets::substitute_config_refs(output.pattern.as_str(), &config.scalars);
        let pattern = Pattern::parse(&expanded).ok()?;
        names.extend(pattern.wildcard_names().into_iter().map(str::to_owned));
    }
    names.extend(rule.wildcard_constraints.keys().cloned());
    Some(names)
}

fn walk(
    guard: &GuardExpr,
    rule: &str,
    file: &Path,
    fields: Option<&BTreeSet<String>>,
    config: &Config,
    out: &mut Vec<Defect>,
) {
    let defect = |key: &str, value: String, reason: String| Defect {
        file: file.to_path_buf(),
        rule: rule.to_owned(),
        key: key.to_owned(),
        value,
        reason,
        missing_list: None,
    };
    let check_field = |field: &String, out: &mut Vec<Defect>| {
        let Some(fields) = fields else { return };
        if fields.contains(field) {
            return;
        }
        let known = if fields.is_empty() {
            "the rule has no wildcard".to_owned()
        } else {
            format!(
                "the rule has {}",
                fields
                    .iter()
                    .map(|n| format!("`{n}`"))
                    .collect::<Vec<_>>()
                    .join(", ")
            )
        };
        out.push(defect(
            "when.field",
            format!("{field:?}"),
            format!("no wildcard `{field}` in the outputs of the rule; {known}"),
        ));
    };
    match guard {
        GuardExpr::In { field, values } | GuardExpr::NotIn { field, values } => {
            check_field(field, out);
            for value in values {
                let Some(list) = value.strip_prefix('@') else {
                    continue;
                };
                if !config.lists.contains_key(list) {
                    out.push(Defect {
                        missing_list: Some(list.to_owned()),
                        ..defect(
                            "when.values",
                            format!("{value:?}"),
                            format!("no list `{list}` in the configuration of this run"),
                        )
                    });
                }
            }
        }
        GuardExpr::Eq { field, .. } | GuardExpr::NotEq { field, .. } => check_field(field, out),
        GuardExpr::Regex { field, pattern } => {
            check_field(field, out);
            if let Err(error) = Regex::new(pattern) {
                let message = error.to_string().replace('\n', " ");
                out.push(defect(
                    "when.pattern",
                    format!("{pattern:?}"),
                    format!("not a regular expression: {}", message.trim()),
                ));
            }
        }
        GuardExpr::And { conditions } | GuardExpr::Or { conditions } => {
            for condition in conditions {
                walk(condition, rule, file, fields, config, out);
            }
        }
        GuardExpr::Not { condition } => walk(condition, rule, file, fields, config, out),
        GuardExpr::ConfigEq { .. }
        | GuardExpr::EnvSet { .. }
        | GuardExpr::EnvEq { .. }
        | GuardExpr::FileExists { .. } => {}
    }
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use super::*;
    use crate::parse::parse_workflow;
    use crate::targets::workflow_config;

    fn parse(source: &str) -> Workflow {
        parse_workflow(source, Path::new("Oxymakefile.toml")).unwrap()
    }

    fn reasons(source: &str) -> Vec<String> {
        let workflow = parse(source);
        let config = workflow_config(&workflow);
        defects(&workflow, &config)
            .iter()
            .map(Defect::to_string)
            .collect()
    }

    const VALID: &str = r#"
[config]
picked = ["1"]
[rule.a]
output = ["{s}.txt"]
shell = "echo {s} > {output}"
"#;

    #[test]
    fn a_list_the_configuration_does_not_hold_is_a_defect() {
        let source =
            format!("{VALID}when = {{ op = \"in\", field = \"s\", values = [\"@typo\"] }}\n");
        let found = reasons(&source);
        assert_eq!(found.len(), 1, "{found:?}");
        assert!(found[0].contains("no list `typo`"), "{found:?}");
    }

    #[test]
    fn a_list_the_configuration_holds_is_not_a_defect() {
        let source =
            format!("{VALID}when = {{ op = \"in\", field = \"s\", values = [\"@picked\"] }}\n");
        assert!(reasons(&source).is_empty());
    }

    #[test]
    fn a_list_only_the_command_line_provides_is_not_a_defect() {
        let source =
            format!("{VALID}when = {{ op = \"in\", field = \"s\", values = [\"@given\"] }}\n");
        let workflow = parse(&source);
        let mut config = workflow_config(&workflow);
        config
            .lists
            .insert("given".into(), vec!["1".into(), "2".into()]);
        assert!(defects(&workflow, &config).is_empty());
    }

    #[test]
    fn a_field_that_is_no_wildcard_of_the_rule_is_a_defect() {
        let source =
            format!("{VALID}when = {{ op = \"eq\", field = \"nosuch\", value = \"1\" }}\n");
        let found = reasons(&source);
        assert_eq!(found.len(), 1, "{found:?}");
        assert!(found[0].contains("no wildcard `nosuch`"), "{found:?}");
    }

    #[test]
    fn a_wildcard_a_config_reference_hides_is_not_a_defect() {
        let source = r#"
[config]
prefix = "out"
[rule.a]
output = ["{config.prefix}/{s}.txt"]
shell = "echo {s} > {output}"
when = { op = "eq", field = "s", value = "1" }
"#;
        assert!(reasons(source).is_empty());
    }

    /// A name only the constraints declare is accepted: the rule names it as
    /// one of its wildcards, and refusing it would refuse a file that works.
    #[test]
    fn a_wildcard_only_the_constraints_name_is_not_a_defect() {
        let source = r#"
[rule.a]
output = ["{s}.txt"]
shell = "echo {s} > {output}"
when = { op = "eq", field = "t", value = "1" }
[rule.a.wildcard_constraints]
t = "[0-9]+"
"#;
        assert!(reasons(source).is_empty());
    }

    #[test]
    fn a_rule_without_output_is_not_judged_on_its_fields() {
        let source = r#"
[rule.all]
input = ["a.txt"]
when = { op = "eq", field = "s", value = "1" }
"#;
        assert!(reasons(source).is_empty());
    }

    #[test]
    fn a_pattern_that_does_not_compile_is_a_defect() {
        let source =
            format!("{VALID}when = {{ op = \"regex\", field = \"s\", pattern = \"[\" }}\n");
        let found = reasons(&source);
        assert_eq!(found.len(), 1, "{found:?}");
        assert!(found[0].contains("not a regular expression"), "{found:?}");
    }

    #[test]
    fn an_element_of_values_that_is_not_a_string_is_a_defect() {
        let source = format!("{VALID}when = {{ op = \"in\", field = \"s\", values = [1, 3] }}\n");
        let found = reasons(&source);
        assert_eq!(found.len(), 2, "{found:?}");
        assert!(found[0].contains("not a string"), "{found:?}");
    }

    #[test]
    fn a_mistake_nested_in_not_inside_and_is_found() {
        let source = format!(
            "{VALID}when = {{ op = \"and\", conditions = [ \
             {{ op = \"eq\", field = \"s\", value = \"1\" }}, \
             {{ op = \"not\", condition = {{ op = \"in\", field = \"s\", values = [\"@typo\"] }} }} ] }}\n"
        );
        let found = reasons(&source);
        assert_eq!(found.len(), 1, "{found:?}");
        assert!(found[0].contains("no list `typo`"), "{found:?}");
    }

    #[test]
    fn every_op_that_reads_no_wildcard_and_no_list_is_accepted() {
        let source = format!(
            "{VALID}when = {{ op = \"or\", conditions = [ \
             {{ op = \"config_eq\", key = \"mode\", value = \"x\" }}, \
             {{ op = \"env_set\", var = \"CI\" }}, \
             {{ op = \"env_eq\", var = \"STAGE\", value = \"prod\" }}, \
             {{ op = \"file_exists\", path = \"a.txt\" }}, \
             {{ op = \"not_eq\", field = \"s\", value = \"1\" }}, \
             {{ op = \"not_in\", field = \"s\", values = [\"@picked\", \"1\"] }}, \
             {{ op = \"regex\", field = \"s\", pattern = \"^[0-9]+$\" }} ] }}\n"
        );
        assert!(reasons(&source).is_empty());
    }

    /// Schema 2 refuses; schema 1 keeps reading the file and warns.
    #[test]
    fn the_schema_of_the_file_decides_between_error_and_warning() {
        let body = "[config]\npicked = [\"1\"]\n[rule.a]\noutput = [\"{s}.txt\"]\nshell = \"echo {s} > {output}\"\nwhen = { op = \"in\", field = \"s\", values = [\"@typo\"] }\n";
        let legacy = parse(body);
        let warnings = check(&legacy, &workflow_config(&legacy), MissingList::Refused).unwrap();
        assert_eq!(warnings.len(), 1, "{warnings:?}");
        assert!(warnings[0].contains("no list `typo`"), "{warnings:?}");
        assert!(
            warnings[0].starts_with("Oxymakefile.toml: rule `a`"),
            "{warnings:?}"
        );

        let strict = parse(&format!(
            "format_version = \"2\"\nox_version = \">=0.1.0\"\n{body}"
        ));
        let error = check(&strict, &workflow_config(&strict), MissingList::Refused).unwrap_err();
        assert!(error.to_string().contains("no list `typo`"), "{error}");
        assert!(error.to_string().contains("rule `a`"), "{error}");
        assert!(error.to_string().contains("Oxymakefile.toml"), "{error}");
    }

    /// Only a missing list depends on what a run is given.
    #[test]
    fn a_missing_list_is_judged_by_what_the_command_can_be_given() {
        let strict = |extra: &str, when: &str| {
            parse(&format!(
                "format_version = \"2\"\nox_version = \">=0.1.0\"\n{extra}[rule.a]\noutput = [\"{{s}}.txt\"]\nshell = \"echo {{s}} > {{output}}\"\nwhen = {when}\n"
            ))
        };
        let judge = |workflow: &Workflow, how| check(workflow, &workflow_config(workflow), how);
        let missing = r#"{ op = "in", field = "s", values = ["@given"] }"#;

        let nowhere = strict("", missing);
        assert!(judge(&nowhere, MissingList::Refused).is_err());
        assert!(judge(&nowhere, MissingList::RefusedUnlessInProfile).is_err());
        assert_eq!(judge(&nowhere, MissingList::Warned).unwrap().len(), 1);

        let profile = strict("[profile.big]\nset = { given = \"1,2\" }\n", missing);
        assert!(judge(&profile, MissingList::Refused).is_err());
        let found = judge(&profile, MissingList::RefusedUnlessInProfile).unwrap();
        assert!(found.is_empty(), "{found:?}");

        // Without a comma the profile sets a scalar, which `@given` does not read.
        let scalar = strict("[profile.big]\nset = { given = \"1\" }\n", missing);
        assert!(judge(&scalar, MissingList::RefusedUnlessInProfile).is_err());

        let pattern = strict("", r#"{ op = "regex", field = "s", pattern = "[" }"#);
        assert!(judge(&pattern, MissingList::Warned).is_err());
    }
}
