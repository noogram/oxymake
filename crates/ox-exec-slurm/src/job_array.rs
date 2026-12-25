//! Which jobs of a run SLURM takes as one job array.
//!
//! A sweep is N instances of one rule with the same `sbatch` options. Sites
//! limit how many jobs one may submit and ask for arrays instead, and an
//! array also caps how many of its tasks run at once (`--array=0-99%10`).
//!
//! [`plan`] reads the jobs a run is about to submit, in topological order,
//! and answers with the submissions to make: a job of its own, or an array
//! of them. Everything else about a job is unchanged — its directory, its
//! `job.sh`, its log, its row in `state.db`: an array only changes how the
//! jobs reach SLURM.

use std::collections::{BTreeSet, HashMap};

use ox_core::model::{JobId, RuleName};

use crate::job_options::JobOptions;

/// The site's own limit when `scontrol show config` cannot be read. SLURM's
/// default `MaxArraySize` is 1001, and the index of a task must stay below
/// it (`sbatch(1)`).
pub const DEFAULT_MAX_ARRAY_SIZE: usize = 1001;

/// `[executor.slurm.job_array]`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JobArrayConfig {
    /// Whether a sweep is submitted as one array. On by default.
    pub enabled: bool,
    /// `MaxArraySize` of the site, read from `scontrol show config`. A longer
    /// sweep is cut into several arrays.
    pub max_array_size: Option<usize>,
    /// How many tasks of one array may run at once (`--array=0-N%max`).
    pub max_concurrent: Option<usize>,
}

impl Default for JobArrayConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            max_array_size: None,
            max_concurrent: None,
        }
    }
}

/// One job a run is about to submit, as the grouping reads it.
#[derive(Debug, Clone)]
pub struct Candidate {
    pub job: JobId,
    pub rule: RuleName,
    /// What `job_options::compute` gives for this job. The jobs of one array
    /// are submitted with one option list, so theirs must be equal.
    pub options: JobOptions,
    /// The jobs it waits for among those this run submits or has in flight,
    /// in the order the graph gives them.
    pub after: Vec<JobId>,
}

/// One task of an array, or the only job of a plain submission.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Task {
    pub job: JobId,
    /// `SLURM_ARRAY_TASK_ID`, and the name of this task's link in the
    /// array's directory.
    pub index: u32,
}

/// What one `sbatch` submits.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Unit {
    /// The rule every job of the unit belongs to.
    pub rule: RuleName,
    /// The jobs, by their array index, lowest first.
    pub tasks: Vec<Task>,
    /// Jobs every task waits for, as `afterok:`.
    pub after: Vec<JobId>,
    /// A job of the upstream array whose task of the same index each task of
    /// this one waits for, as `aftercorr:`. SLURM pairs equal indexes, so
    /// this unit took the upstream's, holes included.
    pub corresponds_to: Option<JobId>,
}

impl Unit {
    /// Whether this unit is submitted as an array. One job is one `sbatch`,
    /// as it was before arrays.
    pub fn is_array(&self) -> bool {
        self.tasks.len() > 1
    }

    pub fn jobs(&self) -> impl Iterator<Item = &JobId> {
        self.tasks.iter().map(|task| &task.job)
    }

    /// The `--array` value: the indexes, and the cap on how many run at once.
    pub fn array_flag(&self, max_concurrent: Option<usize>) -> String {
        let indexes = self
            .tasks
            .iter()
            .map(|task| task.index.to_string())
            .collect::<Vec<_>>()
            .join(",");
        match max_concurrent {
            Some(cap) if cap > 0 => format!("{indexes}%{cap}"),
            _ => indexes,
        }
    }
}

/// The submissions `candidates` becomes, in the order they are submitted.
///
/// `candidates` is in topological order, so every upstream a job names has
/// already been planned, is cached, or is in flight from an earlier run.
/// Jobs join one array when they are of one rule, with one option list, and
///
/// - either they wait for exactly the same jobs — one training then its
///   evaluations is the usual case, and the array carries that one
///   `afterok:` — possibly for none, which is the plain sweep;
/// - or each waits for one task of a single upstream array, at an index of
///   its own, and for the same other jobs besides: the array takes the
///   upstream's indexes and `aftercorr:` pairs them.
///
/// Everything else keeps one `sbatch` per job, with `afterok:<array>_<i>`
/// where the upstream is a task.
pub fn plan(candidates: &[Candidate], config: &JobArrayConfig) -> Vec<Unit> {
    let longest = config
        .max_array_size
        .unwrap_or(DEFAULT_MAX_ARRAY_SIZE)
        .max(1);
    let mut units: Vec<Unit> = Vec::new();
    // Each job already planned: the unit that holds it, and its index in it.
    let mut placed: HashMap<JobId, (usize, u32)> = HashMap::new();
    let mut taken = vec![false; candidates.len()];

    for seed in 0..candidates.len() {
        if taken[seed] {
            continue;
        }
        let (unit, members) = if config.enabled {
            group(candidates, &taken, &placed, &units, seed, longest)
        } else {
            (alone(&candidates[seed]), vec![seed])
        };
        for (position, task) in members.iter().zip(&unit.tasks) {
            taken[*position] = true;
            placed.insert(task.job.clone(), (units.len(), task.index));
        }
        units.push(unit);
    }
    units
}

/// The unit of a job submitted on its own.
fn alone(candidate: &Candidate) -> Unit {
    Unit {
        rule: candidate.rule.clone(),
        tasks: vec![Task {
            job: candidate.job.clone(),
            index: 0,
        }],
        after: candidate
            .after
            .iter()
            .cloned()
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect(),
        corresponds_to: None,
    }
}

/// How a job's upstreams read for the grouping: the single task of an array
/// it could be paired with, and every other job it waits for.
///
/// Two upstream tasks pair with no array: `aftercorr` names one of them, and
/// the jobs then wait for both as `afterok:`.
fn shape<'a>(
    after: &'a [JobId],
    placed: &HashMap<JobId, (usize, u32)>,
    units: &[Unit],
) -> (Option<(usize, u32, &'a JobId)>, BTreeSet<JobId>) {
    let tasks: Vec<(usize, u32, &JobId)> = after
        .iter()
        .filter_map(|job| placed.get(job).map(|&(unit, index)| (unit, index, job)))
        .filter(|&(unit, _, _)| units[unit].is_array())
        .collect();
    let paired = (tasks.len() == 1).then(|| tasks[0]);
    let rest = after
        .iter()
        .filter(|job| paired.is_none_or(|(_, _, one)| *job != one))
        .cloned()
        .collect();
    (paired, rest)
}

/// The unit the job at `seed` starts, and the candidates it took, in the
/// order of its tasks.
fn group(
    candidates: &[Candidate],
    taken: &[bool],
    placed: &HashMap<JobId, (usize, u32)>,
    units: &[Unit],
    seed: usize,
    longest: usize,
) -> (Unit, Vec<usize>) {
    let first = &candidates[seed];
    let (paired, rest) = shape(&first.after, placed, units);
    let mut members = vec![(seed, paired.map_or(0, |(_, index, _)| index))];
    let mut indexes: BTreeSet<u32> = members.iter().map(|&(_, index)| index).collect();

    for other in seed + 1..candidates.len() {
        if members.len() >= longest {
            break;
        }
        let candidate = &candidates[other];
        if taken[other] || candidate.rule != first.rule || candidate.options != first.options {
            continue;
        }
        let (its_paired, its_rest) = shape(&candidate.after, placed, units);
        if its_rest != rest {
            continue;
        }
        let index = match (paired, its_paired) {
            // Its own task of the same upstream array gives it its index.
            (Some((array, _, _)), Some((same, index, _))) if same == array => {
                if index as usize >= longest || !indexes.insert(index) {
                    continue;
                }
                index
            }
            // Jobs that wait for the same thing, numbered as they come.
            (None, None) => {
                let index = members.len() as u32;
                indexes.insert(index);
                index
            }
            _ => continue,
        };
        members.push((other, index));
    }

    if members.len() == 1 {
        return (alone(first), vec![seed]);
    }
    members.sort_by_key(|&(_, index)| index);
    let unit = Unit {
        rule: first.rule.clone(),
        tasks: members
            .iter()
            .map(|&(position, index)| Task {
                job: candidates[position].job.clone(),
                index,
            })
            .collect(),
        after: rest.into_iter().collect(),
        corresponds_to: paired.map(|(_, _, job)| job.clone()),
    };
    (
        unit,
        members.into_iter().map(|(position, _)| position).collect(),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn candidate(job: &str, rule: &str, after: &[&str]) -> Candidate {
        Candidate {
            job: JobId::from(job),
            rule: RuleName::from(rule),
            options: JobOptions::default(),
            after: after.iter().map(|job| JobId::from(*job)).collect(),
        }
    }

    /// Each unit as `<rule>:<job>@<index>,…`, with the jobs it waits for.
    fn shown(units: &[Unit]) -> Vec<String> {
        units
            .iter()
            .map(|unit| {
                let tasks: Vec<String> = unit
                    .tasks
                    .iter()
                    .map(|task| format!("{}@{}", task.job, task.index))
                    .collect();
                let after: Vec<&str> = unit.after.iter().map(JobId::as_str).collect();
                let corresponds = unit
                    .corresponds_to
                    .as_ref()
                    .map(|job| format!(" aftercorr={job}"))
                    .unwrap_or_default();
                format!(
                    "{}:{} after=[{}]{corresponds}",
                    unit.rule,
                    tasks.join(","),
                    after.join(",")
                )
            })
            .collect()
    }

    /// A sweep of five independent instances of one rule is one array.
    #[test]
    fn a_sweep_of_one_rule_is_one_array() {
        let jobs: Vec<Candidate> = ["s-1", "s-2", "s-3", "s-4", "s-5"]
            .iter()
            .map(|job| candidate(job, "sweep", &[]))
            .collect();
        let units = plan(&jobs, &JobArrayConfig::default());
        assert_eq!(
            shown(&units),
            ["sweep:s-1@0,s-2@1,s-3@2,s-4@3,s-5@4 after=[]"]
        );
        assert!(units[0].is_array());
        assert_eq!(units[0].array_flag(None), "0,1,2,3,4");
        assert_eq!(units[0].array_flag(Some(2)), "0,1,2,3,4%2");
    }

    /// One training then its evaluations: the training is one `sbatch`, the
    /// evaluations one array that waits for it.
    #[test]
    fn jobs_with_the_same_upstream_are_one_array() {
        let jobs = vec![
            candidate("train", "train", &[]),
            candidate("eval-1", "eval", &["train"]),
            candidate("eval-2", "eval", &["train"]),
            candidate("eval-3", "eval", &["train"]),
        ];
        assert_eq!(
            shown(&plan(&jobs, &JobArrayConfig::default())),
            [
                "train:train@0 after=[]",
                "eval:eval-1@0,eval-2@1,eval-3@2 after=[train]",
            ]
        );
    }

    /// Two sweeps that correspond one for one: the second takes the first's
    /// indexes, and `aftercorr` pairs them.
    #[test]
    fn two_corresponding_sweeps_are_two_arrays() {
        let mut jobs: Vec<Candidate> = (1..=3)
            .map(|n| candidate(&format!("a-{n}"), "a", &[]))
            .collect();
        jobs.extend((1..=3).map(|n| {
            let upstream = format!("a-{n}");
            let mut job = candidate(&format!("b-{n}"), "b", &[]);
            job.after = vec![JobId::from(upstream.as_str())];
            job
        }));
        assert_eq!(
            shown(&plan(&jobs, &JobArrayConfig::default())),
            [
                "a:a-1@0,a-2@1,a-3@2 after=[]",
                "b:b-1@0,b-2@1,b-3@2 after=[] aftercorr=a-1",
            ]
        );
    }

    /// An upstream array with holes: the downstream takes those indexes, not
    /// 0, 1, 2, because SLURM pairs equal indexes and nothing else.
    #[test]
    fn a_corresponding_array_takes_the_upstream_indexes() {
        let jobs = vec![
            candidate("a-1", "a", &[]),
            candidate("a-2", "a", &[]),
            candidate("a-3", "a", &[]),
            // Only two of the three have work downstream.
            candidate("b-1", "b", &["a-1"]),
            candidate("b-3", "b", &["a-3"]),
        ];
        assert_eq!(
            shown(&plan(&jobs, &JobArrayConfig::default())),
            [
                "a:a-1@0,a-2@1,a-3@2 after=[]",
                "b:b-1@0,b-3@2 after=[] aftercorr=a-1",
            ]
        );
    }

    /// An upstream shared by every task, beside the one that pairs them,
    /// comes as `afterok:`.
    #[test]
    fn a_shared_upstream_joins_the_correspondence() {
        let jobs = vec![
            candidate("setup", "setup", &[]),
            candidate("a-1", "a", &[]),
            candidate("a-2", "a", &[]),
            candidate("b-1", "b", &["a-1", "setup"]),
            candidate("b-2", "b", &["a-2", "setup"]),
        ];
        assert_eq!(
            shown(&plan(&jobs, &JobArrayConfig::default())),
            [
                "setup:setup@0 after=[]",
                "a:a-1@0,a-2@1 after=[]",
                "b:b-1@0,b-2@1 after=[setup] aftercorr=a-1",
            ]
        );
    }

    /// Jobs whose upstreams differ otherwise keep one `sbatch` each.
    #[test]
    fn jobs_that_wait_for_different_things_are_not_an_array() {
        let jobs = vec![
            candidate("x", "x", &[]),
            candidate("y", "y", &[]),
            candidate("c-1", "c", &["x"]),
            candidate("c-2", "c", &["y"]),
        ];
        assert_eq!(
            shown(&plan(&jobs, &JobArrayConfig::default())),
            [
                "x:x@0 after=[]",
                "y:y@0 after=[]",
                "c:c-1@0 after=[x]",
                "c:c-2@0 after=[y]",
            ]
        );
    }

    /// Options that differ — a rule whose instances ask for different
    /// resources — are different submissions: an array has one option list.
    #[test]
    fn jobs_with_different_options_are_not_an_array() {
        let mut jobs = vec![
            candidate("s-1", "sweep", &[]),
            candidate("s-2", "sweep", &[]),
            candidate("s-3", "sweep", &[]),
        ];
        jobs[1].options.cpus_per_task = Some(4);
        assert_eq!(
            shown(&plan(&jobs, &JobArrayConfig::default())),
            ["sweep:s-1@0,s-3@1 after=[]", "sweep:s-2@0 after=[]",]
        );
    }

    /// An array longer than the site allows is cut, and the rest is another
    /// array.
    #[test]
    fn an_array_is_cut_at_the_sites_limit() {
        let jobs: Vec<Candidate> = (1..=5)
            .map(|n| candidate(&format!("s-{n}"), "sweep", &[]))
            .collect();
        let config = JobArrayConfig {
            max_array_size: Some(2),
            ..JobArrayConfig::default()
        };
        assert_eq!(
            shown(&plan(&jobs, &config)),
            [
                "sweep:s-1@0,s-2@1 after=[]",
                "sweep:s-3@0,s-4@1 after=[]",
                "sweep:s-5@0 after=[]",
            ]
        );
    }

    /// One job is one `sbatch`, as it was before arrays.
    #[test]
    fn one_job_is_no_array() {
        let units = plan(
            &[candidate("only", "sweep", &[])],
            &JobArrayConfig::default(),
        );
        assert!(!units[0].is_array());
        assert_eq!(units[0].tasks[0].index, 0);
    }

    /// `enabled = false` keeps one `sbatch` per job, dependencies included.
    #[test]
    fn arrays_turned_off_submit_one_job_at_a_time() {
        let jobs = vec![
            candidate("s-1", "sweep", &[]),
            candidate("s-2", "sweep", &[]),
            candidate("after", "after", &["s-1", "s-2"]),
        ];
        let config = JobArrayConfig {
            enabled: false,
            ..JobArrayConfig::default()
        };
        assert_eq!(
            shown(&plan(&jobs, &config)),
            [
                "sweep:s-1@0 after=[]",
                "sweep:s-2@0 after=[]",
                "after:after@0 after=[s-1,s-2]",
            ]
        );
    }

    /// A job downstream of a whole array, not of one of its tasks, waits for
    /// every task as `afterok:`.
    #[test]
    fn a_job_under_a_whole_array_waits_for_every_task() {
        let jobs = vec![
            candidate("s-1", "sweep", &[]),
            candidate("s-2", "sweep", &[]),
            candidate("gather", "gather", &["s-1", "s-2"]),
        ];
        assert_eq!(
            shown(&plan(&jobs, &JobArrayConfig::default())),
            [
                "sweep:s-1@0,s-2@1 after=[]",
                "gather:gather@0 after=[s-1,s-2]",
            ]
        );
    }
}
