//! The identifier SLURM gives a submission.

use std::fmt;

/// What `sbatch` answered for one submission: `1234` for a job of its own,
/// `1234_7` for one task of a job array.
///
/// `sacct`, `squeue -r`, `scancel`, `scontrol` and `--dependency=afterok:`
/// take it as it is, and `state.db` stores it as text. It is read in one
/// place, [`SubmissionId::parse`], so that no other shape reaches SLURM.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct SubmissionId(String);

/// A whole number SLURM printed, without sign or leading symbol.
fn number(value: &str) -> Option<u32> {
    if value.is_empty() || !value.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    value.parse().ok()
}

impl SubmissionId {
    /// Read an identifier SLURM printed, or nothing.
    ///
    /// Any other shape is not a submission `ox` tracks: a heterogeneous
    /// component (`12+0`), the range of an array still pending (`12_[0-4]`),
    /// a step (`12.batch`), a word.
    pub fn parse(text: &str) -> Option<Self> {
        match text.split_once('_') {
            Some((array, task)) => {
                number(array)?;
                number(task)?;
            }
            None => {
                number(text)?;
            }
        }
        Some(Self(text.to_string()))
    }

    /// The identifier of a job SLURM numbered, for the paths that have a
    /// number and nothing else to give.
    pub fn of_job(slurm_job_id: u32) -> Self {
        Self(slurm_job_id.to_string())
    }

    /// Task `index` of the array `array`.
    pub fn of_task(array: u32, index: u32) -> Self {
        Self(format!("{array}_{index}"))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// The array this submission is a task of, and its index. `None` for a
    /// job of its own.
    pub fn task(&self) -> Option<(&str, u32)> {
        let (array, index) = self.0.split_once('_')?;
        Some((array, index.parse().ok()?))
    }

    /// The number `slurmrestd` takes, which has no form for a task: inside an
    /// array, that number is the array's and names every task of it.
    pub fn number(&self) -> Option<u32> {
        number(&self.0)
    }
}

impl fmt::Display for SubmissionId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_job_and_a_task_are_both_identifiers() {
        let job = SubmissionId::parse("1234").unwrap();
        assert_eq!(job.as_str(), "1234");
        assert_eq!(job.task(), None);
        assert_eq!(job.number(), Some(1234));

        let task = SubmissionId::parse("1234_7").unwrap();
        assert_eq!(task.as_str(), "1234_7");
        assert_eq!(task.task(), Some(("1234", 7)));
        // slurmrestd has no endpoint for one task: its number is the array's.
        assert_eq!(task.number(), None);
    }

    /// Every other shape `sacct` prints is skipped, as it was when the
    /// identifier was a number: a heterogeneous component, the range of an
    /// array still pending, a step row, a word.
    #[test]
    fn nothing_else_is_an_identifier() {
        for text in [
            "12+0",
            "12_[0-4]",
            "12.batch",
            "12_3.batch",
            "",
            "_",
            "1_",
            "_1",
            "+12",
            "12_+3",
            "abc",
            "1 2",
            "99999999999",
        ] {
            assert_eq!(SubmissionId::parse(text), None, "{text} is no submission");
        }
    }

    #[test]
    fn a_task_is_built_from_its_array_and_its_index() {
        assert_eq!(SubmissionId::of_task(36, 1).as_str(), "36_1");
        assert_eq!(SubmissionId::of_job(36).as_str(), "36");
        assert_eq!(
            SubmissionId::of_task(36, 1),
            SubmissionId::parse("36_1").unwrap()
        );
    }
}
