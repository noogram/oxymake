//! A WDL section written on one line is parsed, and no input panics (#108).
//!
//! `parse_section` and `parse_command_section` used to slice the whole lines
//! between the opening and the closing one, which is an empty-or-inverted
//! range when both delimiters sit on the same line.

use ox_translate::ir::{DiagLevel, ExecutionIR};
use ox_translate::wdl::parser::parse_wdl;

/// The document of issue #108, verbatim.
const ISSUE_108: &str = "version 1.0\n\
                         task t {\n  \
                         command { touch a }\n  \
                         output { File o = \"a\" }\n\
                         }\n";

#[test]
fn one_line_sections_of_issue_108_are_translated() {
    let ir = parse_wdl(ISSUE_108).expect("parse");
    assert_eq!(ir.rules.len(), 1, "one task");
    let rule = &ir.rules[0];
    assert_eq!(rule.name, "t");
    assert_eq!(rule.execution, ExecutionIR::Shell("touch a".into()));
    assert_eq!(rule.outputs.len(), 1);
    assert_eq!(rule.outputs[0].pattern, "a");
    assert_eq!(rule.outputs[0].name.as_deref(), Some("o"));
}

#[test]
fn a_whole_task_on_one_line_is_translated() {
    let wdl = "version 1.0\n\
               task t { input { File a } command { cat ~{a} > b.txt } \
               output { File o = \"b.txt\" } runtime { docker: \"img:1\" cpu: 4 } }\n";
    let ir = parse_wdl(wdl).expect("parse");
    assert_eq!(ir.rules.len(), 1);
    let rule = &ir.rules[0];
    assert_eq!(rule.inputs.len(), 1, "one declared input");
    assert_eq!(rule.inputs[0].name.as_deref(), Some("a"));
    assert_eq!(rule.execution, ExecutionIR::Shell("cat {a} > b.txt".into()));
    assert_eq!(rule.outputs[0].pattern, "b.txt");
    // Two runtime entries written on one line are two entries.
    assert!(
        matches!(rule.environment, Some(ox_translate::ir::EnvironmentIR::Container(ref i)) if i == "docker://img:1"),
        "docker read: {:?}",
        rule.environment
    );
    assert_eq!(
        rule.threads,
        Some(ox_translate::ir::ThreadsIR::Literal(4)),
        "cpu read from the same line as docker"
    );
}

#[test]
fn several_declarations_on_one_line_are_several_declarations() {
    let wdl = "version 1.0\n\
               task t {\n  \
               input { File a File b }\n  \
               command { cat ~{a} ~{b} }\n  \
               output { File x = \"x.txt\" File y = \"y.txt\" }\n\
               }\n";
    let ir = parse_wdl(wdl).expect("parse");
    let rule = &ir.rules[0];
    let names: Vec<_> = rule.inputs.iter().filter_map(|p| p.name.clone()).collect();
    assert_eq!(names, vec!["a".to_string(), "b".to_string()]);
    let outs: Vec<_> = rule.outputs.iter().map(|p| p.pattern.clone()).collect();
    assert_eq!(outs, vec!["x.txt".to_string(), "y.txt".to_string()]);
}

#[test]
fn a_default_value_does_not_split_a_declaration() {
    let wdl = "version 1.0\n\
               task t {\n  \
               input { Boolean b = true Boolean c = false }\n  \
               command { echo hi }\n\
               }\n";
    let ir = parse_wdl(wdl).expect("parse");
    let rule = &ir.rules[0];
    let names: Vec<_> = rule.params.iter().map(|p| p.name.clone()).collect();
    assert_eq!(names, vec!["b".to_string(), "c".to_string()]);
}

#[test]
fn a_heredoc_command_on_one_line_is_translated() {
    let wdl = "version 1.0\n\
               task t { command <<< echo hi >>> output { File o = \"o.txt\" } }\n";
    let ir = parse_wdl(wdl).expect("parse");
    assert_eq!(ir.rules.len(), 1);
    assert_eq!(ir.rules[0].execution, ExecutionIR::Shell("echo hi".into()));
    assert_eq!(ir.rules[0].outputs[0].pattern, "o.txt");
}

#[test]
fn a_section_keyword_inside_a_command_stays_shell_text() {
    let wdl = "version 1.0\n\
               task t {\n  \
               command <<<\n\
               output { not a section }\n\
               >>>\n  \
               output { File o = \"real.txt\" }\n\
               }\n";
    let ir = parse_wdl(wdl).expect("parse");
    let rule = &ir.rules[0];
    assert_eq!(rule.outputs.len(), 1);
    assert_eq!(rule.outputs[0].pattern, "real.txt");
}

#[test]
fn a_declaration_the_parser_cannot_read_is_reported() {
    let wdl = "version 1.0\n\
               task t {\n  \
               input { ??? }\n  \
               command { echo hi }\n\
               }\n";
    let ir = parse_wdl(wdl).expect("parse");
    let reported = ir
        .diagnostics
        .iter()
        .any(|d| d.level != DiagLevel::Info && d.line.is_some() && d.message.contains("???"));
    assert!(reported, "diagnostics: {:?}", ir.diagnostics);
}

// ---------------------------------------------------------------------------
// No input panics
// ---------------------------------------------------------------------------

/// Documents whose every byte-prefix is fed to the parser, so every way of
/// cutting a delimiter, a quote or a multi-byte character is covered.
const TRUNCATABLE: &[&str] = &[
    "version 1.0\ntask t { command { touch é } output { File o = \"é\" } }\n",
    "version 1.0\ntask t {\n  command <<<\n  echo 'ü' | awk '{print $1}'\n  >>>\n}\n",
    "version 1.0\nworkflow w { input { File f } call t { input: x = f } }\n",
];

/// Inputs that used to reach an index, a slice or an `unwrap` that depends on
/// the text of the file.
const MALFORMED: &[&str] = &[
    "",
    "\n",
    "   ",
    "version 1.0",
    "task",
    "task t",
    "task t {",
    "task t {}",
    "task t { }",
    "task t { command { } }",
    "task t { command {} output {} runtime {} meta {} }",
    "task t { command <<< }",
    "task t { command <<< >>> }",
    "task t { output { File o = \" } }",
    "task t { runtime { docker: \" } }",
    "task t { runtime { docker: ' } }",
    "task t { meta { author: \" } }",
    "task t { input { File } }",
    "task t { input { File a",
    "task t { input {{{{ } }",
    "task t { } } } }",
    "}}}}",
    "{{{{",
    "task é { command { echo é } }",
    "task t { command { echo \u{1F600} } output { File o = \"\u{1F600}\" } }",
    "task t { runtime { memory: \"\u{1F600}\" } }",
    "task t{command{echo}output{File o=\"a\"}}",
    "workflow w {",
    "workflow w { scatter (x in y) { call t } }",
    "workflow w { scatter (x in y) { scatter (z in w) { call t } } }",
    "import \"",
    "import \"x.wdl\"\ntask t { command { echo } }",
];

#[test]
fn no_input_makes_the_parser_panic() {
    for doc in MALFORMED {
        let _ = parse_wdl(doc);
    }
    for doc in TRUNCATABLE {
        for cut in 0..=doc.len() {
            if !doc.is_char_boundary(cut) {
                continue;
            }
            let _ = parse_wdl(&doc[..cut]);
        }
    }
}

#[test]
fn a_lone_quote_does_not_panic() {
    // `unquote` sliced `s[1..s.len() - 1]` on a one-character string.
    let ir = parse_wdl("task t { runtime { docker: \" } }").expect("parse");
    assert!(ir.rules.len() <= 1);
}

#[test]
fn a_conditional_default_stays_one_declaration() {
    // `else y` looks like `Type name` at the end of a line: cutting there
    // invented a second declaration and lost the first one's value.
    let wdl = "version 1.0\n\
               task t {\n  \
               input { String s = if b then \"a\" else c }\n  \
               command { echo hi }\n  \
               output { File o = if b then \"x.txt\" else \"y.txt\" }\n\
               }\n";
    let ir = parse_wdl(wdl).expect("parse");
    let rule = &ir.rules[0];
    let params: Vec<_> = rule.params.iter().map(|p| p.name.clone()).collect();
    assert!(
        params.is_empty(),
        "String is an input, not a param: {params:?}"
    );
    let names: Vec<_> = rule.inputs.iter().filter_map(|p| p.name.clone()).collect();
    assert_eq!(names, vec!["s".to_string()], "one declaration");
    assert_eq!(rule.outputs.len(), 1, "one output: {:?}", rule.outputs);
    assert_eq!(rule.outputs[0].name.as_deref(), Some("o"));
}

/// A section that is only written in a comment does not hide the real one.
#[test]
fn a_section_written_in_a_comment_is_not_read() {
    let wdl = "version 1.0\ntask t {\n  # output { File old = \"old.txt\" }, it's gone\n  \
               command { touch a }\n  output { File o = \"a\" }\n}\n";
    let ir = parse_wdl(wdl).expect("parse");
    let outputs: Vec<&str> = ir.rules[0]
        .outputs
        .iter()
        .map(|port| port.pattern.as_str())
        .collect();
    assert_eq!(outputs, ["a"]);
}
