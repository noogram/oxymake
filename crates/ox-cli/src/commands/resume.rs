//! What `resume` costs at worst, for `ox plan` and `ox run --dry-run`.
//!
//! A rule that resumes asks for its time limit again at every attempt, so the
//! hours it can take are the ones a reader of a plan wants before a run, not
//! after: `up to 10 × 20:00:00, 200 h per job (1600 GPU h)`.

use ox_core::model::{ConcreteJob, ResourceValue, Resume};
use ox_core::resource::time_limit_minutes;

/// The worst case of one rule that resumes: every attempt taken, each using
/// its whole time limit.
#[derive(Debug, Clone, PartialEq)]
pub(super) struct WorstCase {
    pub attempts: u32,
    /// The time limit as the rule declares it, for a reader who wrote it.
    pub time: String,
    /// `attempts` × the time limit, in hours.
    pub hours: f64,
    /// The same, multiplied by the GPUs of the rule. Absent when it asks for
    /// none.
    pub gpu_hours: Option<f64>,
}

impl WorstCase {
    /// `resume: up to 10 × 20:00:00, 200 h per job (1600 GPU h)`.
    pub(super) fn line(&self) -> String {
        let mut line = format!(
            "resume: up to {} × {}, {} h per job",
            self.attempts,
            self.time,
            round(self.hours)
        );
        if let Some(gpu_hours) = self.gpu_hours {
            line.push_str(&format!(" ({} GPU h)", round(gpu_hours)));
        }
        line
    }
}

/// Hours a reader would write: `200`, not `200.0000001`, and `1.5` when it is.
fn round(hours: f64) -> String {
    let rounded = (hours * 10.0).round() / 10.0;
    if (rounded - rounded.trunc()).abs() < f64::EPSILON {
        format!("{}", rounded.trunc() as i64)
    } else {
        format!("{rounded}")
    }
}

/// The worst case of `job`, when its rule resumes and declares a time limit.
/// Both are checked when the workflow is read, so `None` here means the rule
/// does not resume.
pub(super) fn worst_case(job: &ConcreteJob) -> Option<WorstCase> {
    let Resume { attempts, .. } = job.resume?;
    // A time limit is a string for SLURM; a bare number of minutes may come
    // as an integer.
    let time = match job.resources.get("time")? {
        ResourceValue::Str(text) => text.clone(),
        ResourceValue::Int(minutes) => minutes.to_string(),
        ResourceValue::Float(_) => return None,
    };
    let minutes = time_limit_minutes(&time)?;
    let hours = f64::from(attempts) * minutes as f64 / 60.0;
    // Both spellings, as `job_options` reads them for `--gpus`.
    let gpus = ["gpus", "gpu"]
        .iter()
        .find_map(|key| job.resources.get(*key))
        .and_then(|value| value.as_u64())
        .filter(|gpus| *gpus > 0);
    Some(WorstCase {
        attempts,
        time,
        hours,
        gpu_hours: gpus.map(|gpus| hours * gpus as f64),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use ox_core::model::{ExecutionBlock, JobId, RuleName};
    use std::time::Duration;

    fn job(resume: Option<Resume>, resources: &[(&str, ResourceValue)]) -> ConcreteJob {
        ConcreteJob {
            resume,
            id: JobId("train-s01".into()),
            rule: RuleName("train".into()),
            wildcards: Default::default(),
            tags: Default::default(),
            inputs: vec![],
            outputs: vec![],
            execution: ExecutionBlock::Shell {
                command: "true".into(),
            },
            resources: resources
                .iter()
                .map(|(key, value)| ((*key).to_string(), value.clone()))
                .collect(),
            env: Default::default(),
            environment: None,
            error_strategy: Default::default(),
            timeout: None,
            executor: None,
            priority: None,
            benchmark: None,
            params: Default::default(),
            param_files: Vec::new(),
            log: Default::default(),
            shell_executable: None,
            clean_outputs: Default::default(),
            platform_scope: Default::default(),
            reproducibility: Default::default(),
        }
    }

    #[test]
    fn the_worst_case_is_every_attempt_at_the_whole_limit() {
        let case = worst_case(&job(
            Some(Resume {
                attempts: 10,
                notice: Duration::from_secs(300),
            }),
            &[
                ("time", ResourceValue::Str("20:00:00".into())),
                ("gpus", ResourceValue::Int(8)),
            ],
        ))
        .expect("the rule resumes");
        assert_eq!(
            case.line(),
            "resume: up to 10 × 20:00:00, 200 h per job (1600 GPU h)"
        );
    }

    #[test]
    fn a_rule_without_gpus_says_only_its_hours() {
        let case = worst_case(&job(
            Some(Resume {
                attempts: 3,
                notice: Duration::from_secs(300),
            }),
            &[("time", ResourceValue::Str("0:30:00".into()))],
        ))
        .expect("the rule resumes");
        assert_eq!(case.line(), "resume: up to 3 × 0:30:00, 1.5 h per job");
        assert_eq!(case.gpu_hours, None);
    }

    #[test]
    fn a_rule_that_does_not_resume_has_no_worst_case() {
        assert!(
            worst_case(&job(
                None,
                &[("time", ResourceValue::Str("1:00:00".into()))]
            ))
            .is_none()
        );
    }
}
