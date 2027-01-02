#!/usr/bin/env bash
# The SLURM scenario: every step asserts the property it is named after against
# a real controller, a real slurmd and a real accounting database.
#
# Needs a running cluster (tests/slurm-ci/cluster-up.sh) and an `ox` to test.
#   OX              the binary under test                     (default: ox)
#   OX_CI_WORK      where the projects are built               (default: a temp dir)
#   OX_CI_REST_PORT the slurmrestd port                        (default: 6820)
#   OX_CI_PARTITION a partition that is not the default        (default: oxpart)
#   OX_CI_ACCOUNT   an account that is not the user's default  (default: oxacct)
#   OX_CI_FEATURE   a node feature to constrain on             (default: oxfeature)
#   OX_CI_REQUIRE_REST  yes = a missing slurmrestd fails the suite
#   OX_CI_REQUIRE_UV    yes = a missing uv fails the suite
#
# Every step runs whatever the earlier ones did, and the report at the end
# lists each one PASS, FAIL or SKIP: running this against an old release is how
# one learns which steps fail, so it must not stop at the first. A step whose
# precondition did not hold is a FAIL, never a PASS: with OX=/bin/true the
# report must contain no PASS at all.
set -u

OX=${OX:-ox}
WORK=${OX_CI_WORK:-$(mktemp -d)}
REST_PORT=${OX_CI_REST_PORT:-6820}
PARTITION=${OX_CI_PARTITION:-oxpart}
ACCOUNT=${OX_CI_ACCOUNT:-oxacct}
FEATURE=${OX_CI_FEATURE:-oxfeature}
REST_URL="http://127.0.0.1:$REST_PORT"

mkdir -p "$WORK"
REPORT=$WORK/report.txt
: > "$REPORT"

say() { printf '\n=== %s\n' "$*"; }
ok() {
    printf 'PASS %s\n' "$1" >> "$REPORT"
    printf '  PASS %s\n' "$1"
}
ko() {
    printf 'FAIL %s :: %s\n' "$1" "$2" >> "$REPORT"
    printf '  FAIL %s :: %s\n' "$1" "$2"
}
# Only for what the environment cannot run at all. CI sets
# OX_CI_REQUIRE_REST=yes so that a missing slurmrestd fails there.
skip() {
    printf 'SKIP %s :: %s\n' "$1" "$2" >> "$REPORT"
    printf '  SKIP %s :: %s\n' "$1" "$2"
}
listening() { (exec 3<> "/dev/tcp/127.0.0.1/$1") 2> /dev/null; }

# --- SLURM, read without ever inventing a job id --------------------------------

# The number the controller gives the next submission. It is the only count that
# misses none: without -j, sacct leaves out a job that never became eligible,
# such as a dependent still waiting, or cancelled with what it waited for.
next_id() { scontrol show config 2> /dev/null | sed -n 's/^NEXT_JOB_ID *= *//p'; }
# The ids submitted since next_id printed $1. If either cannot be read, one word
# that is no id, so that no step takes silence for "nothing was submitted".
added() {
    local next
    next=$(next_id)
    case "${1:-}:$next" in
        *[!0-9:]* | :* | *:) echo unreadable && return ;;
    esac
    [ "$next" -gt "$1" ] && seq "$1" "$((next - 1))"
}

# One field of one job: sacct's column $2, or squeue's $3 while accounting has
# yet to hear of the job. Prints nothing and fails when the id is empty or
# unknown, so that a step cannot pass on a job that does not exist.
field_of() {
    [ -n "${1:-}" ] || return 1
    local value
    value=$(sacct -X -n -P -j "$1" -o "$2" 2> /dev/null | head -1)
    [ -n "$value" ] || value=$(squeue -h -t all -j "$1" -o "$3" 2> /dev/null | head -1)
    [ -n "$value" ] || return 1
    printf '%s' "$value"
}
state_of() { field_of "${1:-}" State %T; }
is_state() {
    local state
    state=$(state_of "${1:-}") || return 1
    case "$state" in "$2"*) return 0 ;; *) return 1 ;; esac
}
is_over() {
    local state
    state=$(state_of "${1:-}") || return 1
    case "$state" in
        COMPLETED* | FAILED* | CANCELLED* | TIMEOUT* | OUT_OF_MEMORY* | NODE_FAIL* | BOOT_FAIL*) return 0 ;;
        *) return 1 ;;
    esac
}
# The submissions SLURM took since next_id printed $1: jobs of their own, and
# arrays. A task of an array takes a number when it starts, so a number may
# belong to an array, and to one submitted before.
submissions() {
    local id array
    for id in $(added "$1"); do
        array=$(field_of "$id" JobID %F) || array=$id
        array=${array%%_*}
        [ "$id" != unreadable ] && [ "$array" -lt "$1" ] || echo "$array"
    done | sort -u
}
# How many jobs these submissions hold, an array counting for its tasks.
jobs_since() {
    local ids
    ids=$(submissions "$1" | paste -sd, -)
    [ -n "$ids" ] || { echo 0 && return; }
    squeue -h -r -t all -j "$ids" -o '%i' 2> /dev/null | sort -u | grep -c .
}
# A job SLURM cancelled. A task of an array cancelled before it started leaves
# no record at all: the queue lists its array without it.
is_cancelled() {
    local tasks
    is_state "$1" CANCELLED && return 0
    case "$1" in *_*) ;; *) return 1 ;; esac
    tasks=$(squeue -h -r -t all -j "${1%_*}" -o '%i' 2> /dev/null)
    [ -n "$tasks" ] && ! grep -qxF "$1" <<< "$tasks"
}
# The first job or array of the rule $2 among the ids submitted since $1: a job
# is named ox_<rule>_<job>, an array ox_<rule>.
job_named() {
    local since=$1 rule=$2 id
    for id in $(added "$since"); do
        case "$(field_of "$id" JobName %j)" in
            "ox_$rule" | "ox_${rule}_"*) printf '%s' "$id" && return 0 ;;
        esac
    done
    return 1
}
# The controller has dropped the job. squeue names the id it does not find: any
# other failure of squeue proves nothing.
forgotten() { squeue -h -t all -j "$1" 2>&1 | grep -q 'Invalid job id'; }
# Whether SLURM tracks the processes of a job by cgroup: it then sends SIGTERM to the
# batch shell and to the tasks of `srun` alone, and to every process otherwise.
cgroup_tracked() {
    [ "$(scontrol show config 2> /dev/null | sed -n 's/^ProctrackType *= *//p')" = proctrack/cgroup ]
}
# Whether the processes of a stopped job have ended. Accounting says CANCELLED before
# they have; until then the queue says COMPLETING.
has_left() { [ "$(squeue -h -t all -j "$1" -o '%T' 2> /dev/null)" != COMPLETING ]; }
queue_empty() { [ "$(squeue -h -u "$(id -un)" -o '%i' 2> /dev/null | wc -l)" -eq 0 ]; }

# Whether a process this shell started has ended.
ended_on_its_own() { ! kill -0 "$1" 2> /dev/null; }

# Poll, never sleep for a fixed time.
until_true() {
    local seconds=$1 waited=0
    shift
    while [ "$waited" -lt "$seconds" ]; do
        "$@" > /dev/null 2>&1 && return 0
        sleep 2
        waited=$((waited + 2))
    done
    return 1
}

# --- ox, read through the JSON it documents ---------------------------------------
# `ox status --json --units` gives .jobs.{total,running,pending,completed,…} and
# one .units[] record per unit, with its state, submission_id and node.
status_json() { (cd "$1" && "$OX" status --json --units 2> /dev/null); }
jqr() { jq -r "$2" 2> /dev/null <<< "$1"; }
# Every unit of the current run as rule=state, in one line.
units_say() { jqr "$(status_json "$1")" '[.units[]? | "\(.rule)=\(.state)"] | sort | join(" ")'; }
# Over all the runs of a project: jobs succeeded, jobs failed, runs left open.
history_sums() {
    (cd "$1" && "$OX" history --json 2> /dev/null) | jq -rs '
        "\([.[].succeeded // 0] | add) \([.[].failed // 0] | add) " +
        "\([.[] | select(.completed_at == null)] | length)"' 2> /dev/null
}

# The CPU hours ox recorded for one job, over every run of the project. A job
# the second run took over has its row in the run that saw its end.
cpu_hours_of() {
    local runs run rows=''
    runs=$( (cd "$1" && "$OX" history --json 2> /dev/null) | jq -r '.run_id' 2> /dev/null)
    for run in $runs; do
        rows="$rows$( (cd "$1" && "$OX" history --run-id "$run" --json 2> /dev/null) )
"
    done
    jq -rs --arg job "$2" \
        '[.[] | select(.job_id == $job and .cpu_hours != null) | .cpu_hours] | first // empty' \
        2> /dev/null <<< "$rows"
}

# How far along a state is. ox is read before SLURM, so ox may be behind it but
# never ahead, except for the seconds accounting takes to follow the controller.
rank_ox() {
    case "$1" in
        pending) echo 0 ;;
        running) echo 1 ;;
        completed | failed | cancelled | skipped) echo 2 ;;
        *) echo -1 ;;
    esac
}
rank_slurm() {
    case "$1" in
        PENDING* | CONFIGURING* | REQUEUED*) echo 0 ;;
        RUNNING* | COMPLETING* | SUSPENDED*) echo 1 ;;
        COMPLETED* | FAILED* | CANCELLED* | TIMEOUT* | OUT_OF_MEMORY* | NODE_FAIL* | BOOT_FAIL*) echo 2 ;;
        *) echo -1 ;;
    esac
}
slurm_reached() { [ "$(rank_slurm "$(state_of "$1")")" -ge "$2" ]; }
ox_state_for() {
    case "$1" in
        COMPLETED*) echo completed ;;
        FAILED* | TIMEOUT* | OUT_OF_MEMORY* | NODE_FAIL* | BOOT_FAIL*) echo failed ;;
        CANCELLED* | PREEMPTED* | REVOKED*) echo cancelled ;;
        *) echo '' ;;
    esac
}

# $3 is the extra_flags list, as TOML. Unset gives the constraint; an empty
# string writes none, for a graph whose rules carry their own (#70).
project() {
    local dir=$1 rest=${2:-no} flags=${3-"[\"--constraint=$FEATURE\"]"}
    mkdir -p "$dir"
    {
        echo 'format_version = "2"'
        echo 'ox_version = ">=0.7.0"'
        echo
        echo '[executor.slurm]'
        echo "partition = \"$PARTITION\""
        echo "account = \"$ACCOUNT\""
        echo "staging_dir = \"$dir/.oxymake/runs\""
        [ -n "$flags" ] && echo "extra_flags = $flags"
        if [ "$rest" = rest ]; then
            echo "api_url = \"$REST_URL\""
            # As the guide gives it: it prints SLURM_JWT=<token>.
            echo 'token_cmd = "scontrol token lifespan=3600"'
        fi
        echo
    } > "$dir/Oxymakefile.toml"
}

# A job that fails after writing to its log, and a job that needs its output.
failing_graph() {
    project "$1"
    cat >> "$1/Oxymakefile.toml" <<'TOML'
[rule.boom]
output = ["boom.txt"]
resources = { cpus = 1, mem_mb = 128, time = "0:05:00" }
shell = """
echo "the job said this before it failed"
exit 3
"""

[rule.after_boom]
input = ["boom.txt"]
output = ["after.txt"]
resources = { cpus = 1, mem_mb = 128, time = "0:05:00" }
shell = """
cp -f {input} {output}
"""
TOML
}

# =================================================================================
# Two graphs submitted first and read last. One minute is the shortest limit
# SLURM enforces; and the controller takes MinJobAge to forget a job.
# =================================================================================
say "submitted now, read last: a job over its time limit, a graph SLURM will forget"
TIMEOUT_DIR=$WORK/timeout
project "$TIMEOUT_DIR"
cat >> "$TIMEOUT_DIR/Oxymakefile.toml" <<'TOML'
[rule.slow]
output = ["slow.txt"]
resources = { cpus = 1, mem_mb = 128, time = "0:01:00" }
shell = """
sleep 180
echo done > {output}
"""
TOML
before_timeout=$(next_id)
(cd "$TIMEOUT_DIR" && "$OX" run slow.txt --executor slurm > run.log 2>&1)
TIMEOUT_JOB=$(job_named "$before_timeout" slow || true)

LATE=$WORK/late
failing_graph "$LATE"
before_late=$(next_id)
(cd "$LATE" && "$OX" run after.txt --executor slurm > run.log 2>&1)
late_boom=$(job_named "$before_late" boom || true)
late_dep=$(job_named "$before_late" after_boom || true)
echo "   time limit: job ${TIMEOUT_JOB:-none}; to forget: jobs ${late_boom:-none} and ${late_dep:-none}"

# =================================================================================
# 1. A graph submitted without --follow, read back after ox has gone.
# =================================================================================
say "detached submission: ox ends, ox status still reads SLURM"
GRAPH=$WORK/graph
# No extra_flags: `gen` asks for the feature itself, so what sacct reports
# below is the rule's own constraint (#70).
project "$GRAPH" no ""
cat >> "$GRAPH/Oxymakefile.toml" <<TOML
[config]
samples = ["a", "b", "c", "d"]

[rule.gen]
output = ["data/{sample}.csv"]
wildcard_constraints = { sample = "a|b|c|d" }
resources = { cpus = 1, mem_mb = 128, time = "0:05:00", constraint = "$FEATURE" }
shell = """
mkdir -p data
sleep 25
echo "{sample}" > {output}
"""

[rule.sum]
input = ["data/{sample}.csv"]
output = ["sum.txt"]
expand = "product"
resources = { cpus = 1, mem_mb = 128, time = "0:05:00" }
shell = """
cat {input} > {output}
"""
TOML
before_graph=$(next_id)
(cd "$GRAPH" && "$OX" run sum.txt --executor slurm > run.log 2>&1)
graph_rc=$?
graph_jobs=$(submissions "$before_graph")
graph_count=$(jobs_since "$before_graph")

if [ "$graph_rc" -ne 0 ] || [ "$graph_count" -ne 5 ]; then
    ko detached-submission \
        "ox run exited $graph_rc (expected 0) and SLURM received $graph_count of the graph's 5 jobs: $(tail -3 "$GRAPH/run.log" | tr '\n' ' ')"
    ko status-agrees-with-slurm "nothing was submitted to read back"
else
    ok detached-submission
    # No ox process is left: what follows comes from SLURM through ox status.
    seen=''
    disagreement=''
    missing=' pending running completed'
    for _ in $(seq 60); do
        json=$(status_json "$GRAPH")
        pairs=$(jqr "$json" '.units[]? | select(.submission_id != null) | "\(.submission_id) \(.state)"')
        [ -n "$pairs" ] || {
            sleep 3
            continue
        }
        disagreement=''
        while read -r sub st; do
            [ -n "$sub" ] || continue
            rank=$(rank_ox "$st")
            until_true 20 slurm_reached "$sub" "$rank" || true
            slurm=$(state_of "$sub" || echo nothing)
            if [ "$rank" -lt 0 ] || [ "$rank" -gt "$(rank_slurm "$slurm")" ] ||
                { [ "$rank" -eq 2 ] && [ "$st" != "$(ox_state_for "$slurm")" ]; }; then
                disagreement="ox says '$st' for submission $sub, SLURM says '$slurm'"
                break
            fi
        done <<< "$pairs"
        [ -n "$disagreement" ] && break
        seen=$(printf '%s\n%s' "$seen" "$(jqr "$json" '.units[]?.state')" |
            sort -u | grep -v '^$' | tr '\n' ' ')
        missing=''
        for want in pending running completed; do
            case " $seen" in *" $want "*) ;; *) missing="$missing $want" ;; esac
        done
        [ -z "$missing" ] && break
        sleep 3
    done
    if [ -n "$disagreement" ]; then
        ko status-agrees-with-slurm "$disagreement"
    elif [ -z "$missing" ]; then
        ok status-agrees-with-slurm
    else
        ko status-agrees-with-slurm \
            "ox status never showed a$missing job; it showed: $seen"
    fi
fi

# =================================================================================
# 2. A second ox run while SLURM still has the jobs.
# =================================================================================
say "no second submission: ox run again while a job of the graph is in flight"
in_flight=0
for id in $graph_jobs; do
    is_over "$id" || in_flight=$((in_flight + 1))
done
before_second=$(next_id)
(cd "$GRAPH" && "$OX" run sum.txt --executor slurm > run2.log 2>&1)
again=$(submissions "$before_second" | grep -c . || true)
if [ "$graph_count" -ne 5 ]; then
    ko no-second-submission "the graph was never submitted, so there was nothing SLURM could still have"
elif [ "$in_flight" -eq 0 ]; then
    ko no-second-submission "no job of the graph was still in flight when ox run was called again"
elif [ "$again" -eq 0 ]; then
    ok no-second-submission
else
    ko no-second-submission "SLURM received $again more submission(s): $(submissions "$before_second" | tr '\n' ' ')"
fi

# =================================================================================
# 3. After the end: cached, nothing submitted, the run closed with true counts.
# =================================================================================
say "cache and closure: everything cached once SLURM has finished"
until_true 420 queue_empty || echo "   the graph was still in flight after 420 s"
ended=$(status_json "$GRAPH")
before_third=$(next_id)
(cd "$GRAPH" && "$OX" run sum.txt --executor slurm > run3.log 2>&1)
third_rc=$?
third=$(submissions "$before_third" | grep -c . || true)
json=$(status_json "$GRAPH")
cached=$(jqr "$json" '.jobs.cached // 0')
total=$(jqr "$json" '.jobs.total // 0')
if [ "$graph_count" -ne 5 ]; then
    ko cache-after-end "the graph was never submitted"
elif [ "$third" -ne 0 ]; then
    ko cache-after-end "SLURM received $third job(s) for a graph it had finished"
elif [ "$third_rc" -ne 0 ]; then
    ko cache-after-end "ox run exited $third_rc: $(tail -3 "$GRAPH/run3.log" | tr '\n' ' ')"
elif [ "${cached:-0}" -ne "${total:-0}" ] || [ "${total:-0}" -eq 0 ]; then
    ko cache-after-end "ox status reports $cached of $total units cached"
else
    ok cache-after-end
fi

# The second run took over the jobs the first had not seen end, and the third
# found everything cached: each job counts once, in the run that saw its end.
sums=$(history_sums "$GRAPH")
if [ "$sums" = "5 0 0" ]; then
    ok run-closed-in-history
else
    ko run-closed-in-history \
        "over all runs, history counts '$sums' (succeeded, failed, runs left open), expected '5 0 0'"
fi

# The node of each unit the second run saw end, against the node accounting
# reports for its submission. A unit cached by a run ran nowhere in that run.
node_problem=''
checked=0
for pair in $(jqr "$ended" '.units[]? | select(.submission_id != null and .cache_hit != true) | "\(.submission_id):\(.node // "")"'); do
    sub=${pair%%:*}
    node=${pair#*:}
    slurm_node=$(sacct -X -n -P -j "$sub" -o NodeList | head -1)
    checked=$((checked + 1))
    if [ -z "$node" ] || [ "$node" != "$slurm_node" ]; then
        node_problem="ox says node '$node' for submission $sub, accounting says '$slurm_node'"
        break
    fi
done
if [ "$checked" -eq 0 ]; then
    ko node-recorded "no unit that ended in the run carries a submission id"
elif [ -n "$node_problem" ]; then
    ko node-recorded "$node_problem"
else
    ok node-recorded
fi

# The CPU hours of each unit the second run saw end, against accounting's own
# CPUTimeRAW, which is allocated CPUs times elapsed seconds (#74). The two must
# agree to the second: ox divides the same product by 3600.
hours_problem=''
hours_checked=0
hours_largest=0
for pair in $(jqr "$ended" '.units[]? | select(.submission_id != null and .cache_hit != true) | "\(.submission_id):\(.job_id)"'); do
    sub=${pair%%:*}
    job=${pair#*:}
    raw=$(sacct -X -n -P -j "$sub" -o CPUTimeRAW 2> /dev/null | head -1)
    got=$(cpu_hours_of "$GRAPH" "$job")
    hours_checked=$((hours_checked + 1))
    if [ -z "$raw" ] || [ -z "$got" ]; then
        hours_problem="ox says '$got' CPU hours for job $job, accounting CPUTimeRAW '$raw'"
        break
    fi
    if ! awk -v raw="$raw" -v got="$got" \
        'BEGIN { d = got * 3600 - raw; exit !(d < 1 && d > -1) }'; then
        hours_problem="ox says $got CPU hours for job $job, accounting CPUTimeRAW $raw"
        break
    fi
    [ "$raw" -gt "$hours_largest" ] && hours_largest=$raw
done
# A job of under a second has CPUTimeRAW 0, and agreeing on zero proves
# nothing: one job of the graph sleeps, so one figure must be above zero.
if [ "$hours_checked" -eq 0 ]; then
    ko cpu-hours-match-accounting "no unit that ended in the run carries a submission id"
elif [ -n "$hours_problem" ]; then
    ko cpu-hours-match-accounting "$hours_problem"
elif [ "$hours_largest" -eq 0 ]; then
    ko cpu-hours-match-accounting \
        "accounting reports CPUTimeRAW 0 for every one of the $hours_checked units"
else
    ok cpu-hours-match-accounting
fi

# =================================================================================
# 4. A failing job and its dependents.
# =================================================================================
say "failure: SLURM cancels the dependents, ox shows the output, ox run resubmits both"
FAIL=$WORK/fail
failing_graph "$FAIL"
before_fail=$(next_id)
(cd "$FAIL" && "$OX" run after.txt --executor slurm > run.log 2>&1)
boom_job=$(job_named "$before_fail" boom || true)
dep_job=$(job_named "$before_fail" after_boom || true)
until_true 180 queue_empty || echo "   the failing graph was still in flight after 180 s"
says=$(units_say "$FAIL")
boom_node=$(jqr "$(status_json "$FAIL")" '.units[]? | select(.job_id == "boom") | .node // empty')

if [ -z "$boom_job" ]; then
    ko failed-job-reported "the failing job was never submitted: $(tail -3 "$FAIL/run.log" | tr '\n' ' ')"
elif is_state "$boom_job" FAILED && [[ " $says " == *" boom=failed "* ]]; then
    ok failed-job-reported
else
    ko failed-job-reported "SLURM says '$(state_of "$boom_job" || echo nothing)' for job $boom_job, ox says '$says'"
fi
if [ -z "$boom_job" ]; then
    ko failed-job-has-its-node "the failing job was never submitted"
elif [ -n "$boom_node" ] &&
    [ "$boom_node" = "$(sacct -X -n -P -j "$boom_job" -o NodeList | head -1)" ]; then
    ok failed-job-has-its-node
else
    ko failed-job-has-its-node "ox says node '$boom_node' for job $boom_job"
fi
if [ -z "$dep_job" ]; then
    ko dependent-cancelled-by-slurm "the dependent was never submitted"
elif is_state "$dep_job" CANCELLED && [[ " $says " == *" after_boom=cancelled "* ]]; then
    ok dependent-cancelled-by-slurm
else
    ko dependent-cancelled-by-slurm "SLURM says '$(state_of "$dep_job" || echo nothing)' for job $dep_job, ox says '$says'"
fi
if [ -z "$boom_job" ]; then
    ko logs-show-the-output "no failing job to read the log of"
elif (cd "$FAIL" && "$OX" logs --failed 2>&1) |
    grep -q 'the job said this before it failed'; then
    ok logs-show-the-output
else
    ko logs-show-the-output "ox logs --failed does not show what the failing job printed"
fi
before_retry=$(next_id)
(cd "$FAIL" && "$OX" run after.txt --executor slurm > run2.log 2>&1)
retried=$(added "$before_retry" | grep -c . || true)
if [ -z "$boom_job" ]; then
    ko resubmits-only-the-failed-and-its-dependents "nothing had been submitted"
elif [ "$retried" -eq 2 ] &&
    job_named "$before_retry" boom > /dev/null &&
    job_named "$before_retry" after_boom > /dev/null; then
    ok resubmits-only-the-failed-and-its-dependents
else
    ko resubmits-only-the-failed-and-its-dependents \
        "$retried job(s) submitted, expected the failing job and its dependent"
fi
until_true 180 queue_empty || true

# =================================================================================
# 5. Cancellation, named job by job.
# =================================================================================
say "cancellation: ox cancel a running job and a queued one"
CANCEL=$WORK/cancel
project "$CANCEL"
cat >> "$CANCEL/Oxymakefile.toml" <<'TOML'
[config]
samples = ["a", "b", "c", "d"]

# What a run without a target would build. The jobs cancelled below are outside
# it, as any job submitted through an explicit target may be.
[rule.all]
input = ["something-else.txt"]

[rule.something_else]
output = ["something-else.txt"]
shell = "touch {output}"

[rule.hold]
output = ["hold/{sample}.txt"]
wildcard_constraints = { sample = "a|b|c|d" }
resources = { cpus = 1, mem_mb = 128, time = "0:05:00" }
shell = """
mkdir -p hold
sleep 240
echo "{sample}" > {output}
"""
TOML
before_cancel=$(next_id)
(cd "$CANCEL" && "$OX" run --executor slurm hold/a.txt hold/b.txt hold/c.txt hold/d.txt > run.log 2>&1)
cancel_count=$(jobs_since "$before_cancel")
running_unit='' queued_unit='' running_sub='' queued_sub=''
if [ "$cancel_count" -ge 2 ]; then
    for _ in $(seq 40); do
        json=$(status_json "$CANCEL")
        running_unit=$(jqr "$json" '[.units[]? | select(.state == "running" and .submission_id != null)][0].job_id // empty')
        running_sub=$(jqr "$json" '[.units[]? | select(.state == "running" and .submission_id != null)][0].submission_id // empty')
        queued_unit=$(jqr "$json" '[.units[]? | select(.state == "pending" and .submission_id != null)][0].job_id // empty')
        queued_sub=$(jqr "$json" '[.units[]? | select(.state == "pending" and .submission_id != null)][0].submission_id // empty')
        [ -n "$running_unit" ] && [ -n "$queued_unit" ] && break
        sleep 3
    done
fi
if [ -z "$running_unit" ] || [ -z "$queued_unit" ]; then
    ko cancel-a-running-job "ox status showed no running unit with a submission id"
    ko cancel-a-queued-job "ox status showed no pending unit with a submission id"
else
    (cd "$CANCEL" && "$OX" cancel "$running_unit" "$queued_unit" > cancel.log 2>&1)
    cancel_rc=$?
    until_true 120 is_over "$running_sub" || true
    until_true 120 is_cancelled "$queued_sub" || true
    if is_state "$running_sub" CANCELLED; then
        ok cancel-a-running-job
    else
        ko cancel-a-running-job \
            "accounting says '$(state_of "$running_sub" || echo unknown)' for the running job $running_sub (ox cancel exited $cancel_rc: $(tail -2 "$CANCEL/cancel.log" | tr '\n' ' '))"
    fi
    if is_cancelled "$queued_sub"; then
        ok cancel-a-queued-job
    else
        ko cancel-a-queued-job \
            "SLURM says '$(state_of "$queued_sub" || echo nothing)' for the queued job $queued_sub"
    fi
    # By tag, among the two jobs left: a wildcard of a job is one of its tags.
    left=$(jqr "$(status_json "$CANCEL")" \
        "[.units[]? | select(.rule == \"hold\" and .submission_id != null and .job_id != \"$running_unit\" and .job_id != \"$queued_unit\")] | sort_by(.job_id) | .[] | \"\(.job_id) \(.submission_id)\"")
    { read -r tagged_unit tagged_sub && read -r _ other_sub; } <<< "$left" || true
    if [ -z "${tagged_sub:-}" ] || [ -z "${other_sub:-}" ]; then
        ko cancel-where "ox status did not show the two jobs left: $left"
    else
        (cd "$CANCEL" && "$OX" cancel --where sample=nosuch > where-none.log 2>&1) || true
        sleep 3
        if is_over "$tagged_sub" || is_over "$other_sub"; then
            ko cancel-where-without-a-match "a job ended: $(tail -2 "$CANCEL/where-none.log" | tr '\n' ' ')"
        else
            ok cancel-where-without-a-match
        fi
        (cd "$CANCEL" && "$OX" cancel --where "sample=${tagged_unit##*-}" > where.log 2>&1) || true
        until_true 120 is_cancelled "$tagged_sub" || true
        if is_cancelled "$tagged_sub" && ! is_over "$other_sub"; then
            ok cancel-where
        else
            ko cancel-where \
                "asked for $tagged_unit: '$(state_of "$tagged_sub" || echo nothing)' for $tagged_sub, '$(state_of "$other_sub" || echo nothing)' for the other, $other_sub: $(tail -2 "$CANCEL/where.log" | tr '\n' ' ')"
        fi
    fi
fi
(cd "$CANCEL" && "$OX" cancel --all > /dev/null 2>&1) || true
until_true 120 queue_empty || true

# =================================================================================
# 6. Account, partition and constraint, as the site sees them.
# =================================================================================
say "submission flags: what sacct reports for account, partition and constraint"
flag_job=$(job_named "$before_graph" gen || true)
if [ -z "$flag_job" ]; then
    for name in account-used partition-used constraint-used; do
        ko "$name" "no job of the graph reached accounting"
    done
else
    got_account=$(sacct -X -n -P -j "$flag_job" -o Account | head -1)
    got_partition=$(sacct -X -n -P -j "$flag_job" -o Partition | head -1)
    got_constraint=$(sacct -X -n -P -j "$flag_job" -o Constraints | head -1)
    echo "   job $flag_job: account=$got_account partition=$got_partition constraints=$got_constraint"
    if [ "$got_account" = "$ACCOUNT" ]; then
        ok account-used
    else
        ko account-used "sacct reports account '$got_account', expected '$ACCOUNT'"
    fi
    if [ "$got_partition" = "$PARTITION" ]; then
        ok partition-used
    else
        ko partition-used "sacct reports partition '$got_partition', expected '$PARTITION'"
    fi
    case "$got_constraint" in
        *"$FEATURE"*) ok constraint-used ;;
        *) ko constraint-used "sacct reports constraints '$got_constraint', expected '$FEATURE'" ;;
    esac
fi

# =================================================================================
# A rule's own shell runs the command on SLURM too, with the options and the
# SIGTERM trap the job script would otherwise have given it. A rule that
# declares none keeps the script it had: its command still runs in the job
# script's own bash (#88).
# =================================================================================
say "the declared shell: a rule whose shell is not bash runs under it"
shell_names="declared-shell-runs default-shell-unchanged"
OWNSHELL=
for candidate in /bin/dash /bin/zsh /bin/ksh; do
    [ -x "$candidate" ] && OWNSHELL=$candidate && break
done
if [ -z "$OWNSHELL" ]; then
    # Never a SKIP: a runner with bash alone cannot answer the question this
    # step asks, and the answer is what the release depends on.
    for name in $shell_names; do
        ko "$name" "no shell besides bash on this runner (tried /bin/dash /bin/zsh /bin/ksh)"
    done
else
    SHDIR=$WORK/ownshell
    project "$SHDIR"
    cat >> "$SHDIR/Oxymakefile.toml" <<TOML
[rule.own]
output = ["own.txt"]
shell_executable = "$OWNSHELL"
resources = { cpus = 1, mem_mb = 128, time = "0:05:00" }
shell = """
echo "\$0" > {output}
"""

[rule.plain]
output = ["plain.txt"]
resources = { cpus = 1, mem_mb = 128, time = "0:05:00" }
shell = """
echo "\$0" > {output}
"""
TOML
    before_shell=$(next_id)
    (cd "$SHDIR" && "$OX" run own.txt plain.txt --executor slurm > run.log 2>&1)
    shell_rc=$?
    until_true 300 queue_empty || echo "   the declared-shell graph was still in flight after 300 s"
    own_said=$(cat "$SHDIR/own.txt" 2> /dev/null || true)
    plain_said=$(cat "$SHDIR/plain.txt" 2> /dev/null || true)
    echo "   ox run exited $shell_rc; own.txt=$own_said plain.txt=$plain_said"
    if [ "$own_said" = "$OWNSHELL" ]; then
        ok declared-shell-runs
    else
        ko declared-shell-runs \
            "the command wrote '$own_said' for \$0, expected '$OWNSHELL': $(tail -3 "$SHDIR/run.log" | tr '\n' ' ')"
    fi
    # The job script runs this command itself, so $0 is the batch script SLURM
    # ran (its own copy, usually .../slurm_script) and not a shell started for
    # the command. Whatever that path is, it is not the declared shell: the two
    # rules differ by nothing else. The script's own shape is pinned byte for
    # byte by the fixtures of ox-exec-slurm.
    if [ -n "$plain_said" ] && [ "$plain_said" != "$OWNSHELL" ]; then
        ok default-shell-unchanged
    else
        ko default-shell-unchanged \
            "a rule with no declared shell wrote '$plain_said' for \$0, expected the batch script and not '$OWNSHELL'"
    fi
fi

# =================================================================================
# A rule asks for a node of its own. `scontrol show job` prints OverSubscribe=NO
# for an exclusive job and OK for one that did not ask, in both submission
# modes: the field is read while the controller still has the job (#89).
# =================================================================================
say "exclusive: one rule takes a whole node, the other does not, in both modes"
# The exclusive job holds the single node of this cluster, so its neighbour
# waits for it; both are in the controller while `scontrol` is read.
over_subscribe_of() {
    scontrol show job "$1" 2> /dev/null | tr ' ' '\n' | sed -n 's/^OverSubscribe=//p' | head -1
}
exclusive_graph() {
    project "$1" "${2:-no}"
    cat >> "$1/Oxymakefile.toml" <<'TOML'
[rule.whole]
output = ["whole.txt"]
resources = { cpus = 1, mem_mb = 128, time = "0:05:00", exclusive = true }
shell = """
sleep 20
echo whole > {output}
"""

[rule.share]
input = ["whole.txt"]
output = ["share.txt"]
resources = { cpus = 1, mem_mb = 128, time = "0:05:00" }
shell = """
cp -f {input} {output}
"""
TOML
}
# $1 names the mode for the report, $2 and the rest are the run's own options.
exclusive_step() {
    local mode=$1 dir=$WORK/exclusive-$1 before whole_job share_job whole_over share_over rc
    shift
    exclusive_graph "$dir" "$mode"
    before=$(next_id)
    (cd "$dir" && "$OX" run share.txt --executor slurm "$@" > run.log 2>&1)
    rc=$?
    whole_job=$(job_named "$before" whole || true)
    share_job=$(job_named "$before" share || true)
    whole_over=$(over_subscribe_of "$whole_job")
    share_over=$(over_subscribe_of "$share_job")
    echo "   $mode: ox run exited $rc; whole=$whole_job($whole_over) share=$share_job($share_over)"
    if [ "$whole_over" = NO ]; then
        ok "exclusive-asked-$mode"
    else
        ko "exclusive-asked-$mode" \
            "scontrol says OverSubscribe='$whole_over' for the exclusive job $whole_job, expected NO: $(tail -3 "$dir/run.log" | tr '\n' ' ')"
    fi
    if [ -n "$share_over" ] && [ "$share_over" != NO ]; then
        ok "exclusive-not-asked-$mode"
    else
        ko "exclusive-not-asked-$mode" \
            "scontrol says OverSubscribe='$share_over' for the ordinary job $share_job, which does not tell it from the exclusive one"
    fi
    until_true 300 queue_empty || echo "   the $mode exclusive graph was still in flight after 300 s"
}
exclusive_step sbatch
if ! listening "$REST_PORT" && [ "${OX_CI_REQUIRE_REST:-no}" != yes ]; then
    for name in exclusive-asked-rest exclusive-not-asked-rest; do
        skip "$name" "nothing listens on $REST_URL"
    done
else
    # `project … rest` gives the file its `api_url` and `token_cmd`, as the
    # slurmrestd step below does.
    exclusive_step rest
fi

# =================================================================================
# 7. The environment a rule declares, prepared here and entered there. The
# compute nodes of many sites have no route to the network: the job script must
# neither resolve nor download anything (#73).
# =================================================================================
say "environments: a uv project is prepared before submission and entered in the job"
env_names="uv-prepared-before-submission uv-job-installs-nothing uv-job-completes uv-job-cached"
if ! command -v uv > /dev/null; then
    for name in $env_names; do
        if [ "${OX_CI_REQUIRE_UV:-no}" = yes ]; then
            ko "$name" "uv is not installed on this runner"
        else
            skip "$name" "uv is not installed on this runner"
        fi
    done
else
    UVDIR=$WORK/uvenv
    project "$UVDIR"
    cat >> "$UVDIR/Oxymakefile.toml" <<'TOML'
[rule.version]
output = ["version.txt"]
environment = { uv = "pyproject.toml" }
resources = { cpus = 1, mem_mb = 256, time = "0:05:00" }
# The import is the proof: iniconfig is in the project, not in the system's
# Python, so the command only finds it inside the environment the rule names.
shell = """
python -c 'import iniconfig; print(iniconfig.__file__)' > version.txt
"""
TOML
    cat > "$UVDIR/pyproject.toml" <<'TOML'
[project]
name = "ox-slurm-ci"
version = "0.1.0"
requires-python = ">=3.8"
dependencies = ["iniconfig"]
TOML
    uv_before=$(next_id)
    (cd "$UVDIR" && "$OX" run --executor slurm > run.log 2>&1)
    uv_rc=$?
    if grep -q 'Preparing .*uv project' "$UVDIR/run.log"; then
        ok uv-prepared-before-submission
    else
        ko uv-prepared-before-submission \
            "ox run said nothing about preparing it: $(tail -3 "$UVDIR/run.log" | tr '\n' ' ')"
    fi
    uv_script=$(find "$UVDIR/.oxymake/runs" -name job.sh | head -1)
    if [ -z "$uv_script" ]; then
        ko uv-job-installs-nothing "no job script was written (ox run exited $uv_rc)"
    elif grep -qE 'uv (pip install|sync)|module load' "$uv_script"; then
        ko uv-job-installs-nothing "the script resolves on the node: $(grep -nE 'uv (pip install|sync)|module load' "$uv_script" | tr '\n' ' ')"
    elif ! grep -q 'uv run --no-sync --offline' "$uv_script"; then
        ko uv-job-installs-nothing "the script does not enter the project: $(grep -n 'uv run' "$uv_script" | tr '\n' ' ')"
    else
        ok uv-job-installs-nothing
    fi
    uv_job=$(added "$uv_before" | head -1)
    if [ "$uv_job" = unreadable ] || [ -z "$uv_job" ]; then
        ko uv-job-completes "nothing was submitted: $(tail -3 "$UVDIR/run.log" | tr '\n' ' ')"
        ko uv-job-cached "nothing was submitted"
    else
        until_true 300 is_over "$uv_job" || echo "   it had not ended after 300 s"
        if is_state "$uv_job" COMPLETED && [ -s "$UVDIR/version.txt" ]; then
            ok uv-job-completes
        else
            ko uv-job-completes \
                "state $(state_of "$uv_job" || echo unknown), output $(wc -c < "$UVDIR/version.txt" 2> /dev/null || echo 0) bytes"
        fi
        # The job ran in the environment its cache key names, so the next run
        # is a cache hit rather than a second submission.
        again=$(next_id)
        (cd "$UVDIR" && "$OX" run --executor slurm > again.log 2>&1)
        if [ "$(added "$again" | head -1)" = "" ]; then
            ok uv-job-cached
        else
            ko uv-job-cached "it was submitted a second time: $(tail -3 "$UVDIR/again.log" | tr '\n' ' ')"
        fi
    fi
fi

# =================================================================================
# 7b. The notice before the time limit has to reach the program itself, not the
# shell that started it, and the job must record nothing until the program has
# ended (#72).
# =================================================================================
say "signals: the notice reaches the program, under srun and inside a uv project"
# It waits for USR1, then takes five seconds to finish: a record written before
# the program ended carries an earlier time than the program's own.
notice_program() {
    cat > "$1/notice.py" <<'PY'
import signal, sys, time
seen = 0


def got(*_):
    global seen
    seen += 1


signal.signal(signal.SIGUSR1, got)
end = time.time() + 150
while time.time() < end and not seen:
    time.sleep(0.2)
time.sleep(5)
open(sys.argv[1], 'w').write('%d %d\n' % (seen, int(time.time())))
PY
}
# The time in the job's own record of its end, "<exit code> <epoch>".
ended_at() {
    local record
    record=$(find "$1/.oxymake/runs" -name ended 2> /dev/null | head -1)
    [ -n "$record" ] || return 1
    head -1 "$record" | cut -d' ' -f2
}
# <project> <name prefix>: the program was told once, and the record came after
# it. Both are FAIL when the program wrote nothing, never SKIP.
told_once() {
    local saved=$1/saved.txt seen when ended
    if [ ! -s "$saved" ]; then
        ko "$2-program-told-once" "the program wrote nothing (state $(state_of "$3" || echo unknown))"
        ko "$2-recorded-after-the-program" "the program wrote nothing"
        return
    fi
    seen=$(cut -d' ' -f1 "$saved")
    when=$(cut -d' ' -f2 "$saved")
    if [ "$seen" = 1 ]; then
        ok "$2-program-told-once"
    else
        ko "$2-program-told-once" "the program was told $seen times"
    fi
    ended=$(ended_at "$1") || ended=''
    case "${ended:-x}${when:-x}" in
        *[!0-9]*) ko "$2-recorded-after-the-program" "no times to compare: record '${ended:-none}', program '${when:-none}'" ;;
        *)
            if [ "$ended" -ge "$when" ]; then
                ok "$2-recorded-after-the-program"
            else
                ko "$2-recorded-after-the-program" "recorded at $ended, the program ended at $when"
            fi
            ;;
    esac
}

SIGDIR=$WORK/signal
project "$SIGDIR" no "[\"--constraint=$FEATURE\", \"--signal=B:USR1@60\"]"
notice_program "$SIGDIR"
cat >> "$SIGDIR/Oxymakefile.toml" <<'TOML'
[rule.notice]
output = ["saved.txt"]
resources = { cpus = 1, mem_mb = 256, time = "0:02:00" }
shell = """
cd . && srun python3 notice.py {output}
"""
TOML
sig_before=$(next_id)
(cd "$SIGDIR" && "$OX" run --executor slurm > run.log 2>&1)
sig_job=$(job_named "$sig_before" notice || true)

UVSIGDIR=$WORK/signal-uv
uv_sig_job=''
if command -v uv > /dev/null; then
    project "$UVSIGDIR" no "[\"--constraint=$FEATURE\", \"--signal=B:USR1@60\"]"
    notice_program "$UVSIGDIR"
    cat > "$UVSIGDIR/pyproject.toml" <<'TOML'
[project]
name = "ox-slurm-ci-signal"
version = "0.1.0"
requires-python = ">=3.8"
dependencies = []
TOML
    cat >> "$UVSIGDIR/Oxymakefile.toml" <<'TOML'
[rule.notice]
output = ["saved.txt"]
environment = { uv = "pyproject.toml" }
resources = { cpus = 1, mem_mb = 256, time = "0:02:00" }
shell = """
cd . && python notice.py {output}
"""
TOML
    uv_sig_before=$(next_id)
    (cd "$UVSIGDIR" && "$OX" run --executor slurm > run.log 2>&1)
    uv_sig_job=$(job_named "$uv_sig_before" notice || true)
fi

if [ -z "$sig_job" ]; then
    ko signal-srun-program-told-once "nothing was submitted: $(tail -3 "$SIGDIR/run.log" | tr '\n' ' ')"
    ko signal-srun-recorded-after-the-program "nothing was submitted"
else
    until_true 300 is_over "$sig_job" || echo "   job $sig_job had not ended after 300 s"
    told_once "$SIGDIR" signal-srun "$sig_job"
fi
if ! command -v uv > /dev/null; then
    for name in signal-uv-program-told-once signal-uv-recorded-after-the-program; do
        if [ "${OX_CI_REQUIRE_UV:-no}" = yes ]; then
            ko "$name" "uv is not installed on this runner"
        else
            skip "$name" "uv is not installed on this runner"
        fi
    done
elif [ -z "$uv_sig_job" ]; then
    ko signal-uv-program-told-once "nothing was submitted: $(tail -3 "$UVSIGDIR/run.log" | tr '\n' ' ')"
    ko signal-uv-recorded-after-the-program "nothing was submitted"
else
    until_true 300 is_over "$uv_sig_job" || echo "   job $uv_sig_job had not ended after 300 s"
    told_once "$UVSIGDIR" signal-uv "$uv_sig_job"
fi

# =================================================================================
# 7c. A rule that resumes after its time limit: one submission, two executions,
# the hours of both, and a dependent released once (#72).
# =================================================================================
say "resume: two jobs that need two executions, and one cancelled after its notice"
# Each program keeps its own files beside its output: <output>.attempts has one
# line per execution, <output>.state is its checkpoint. An execution that finds
# the checkpoint writes the output at once.
#   pause.py  ends when it is told, with exit code 0 and without its output:
#             the missing output is what says that the work is unfinished
#   work.py   saves when it is told and works on until SLURM stops it at the
#             limit, as a program that trains and writes checkpoints does;
#             <output>.stopped then has one line per SIGTERM
resuming_programs() {
    cat > "$1/pause.py" <<'PY'
import os, signal, sys, time

output = sys.argv[1]
attempt = os.environ.get('OX_ATTEMPT', 'none')
with open(output + '.attempts', 'a') as record:
    record.write(attempt + '\n')
if os.path.exists(output + '.state'):
    with open(output, 'w') as result:
        result.write('done at attempt ' + attempt + '\n')
    sys.exit(0)

told = False


def notice(*_):
    global told
    told = True


signal.signal(signal.SIGUSR1, notice)
while not told:
    time.sleep(0.2)
with open(output + '.state', 'w') as state:
    state.write('checkpoint\n')
PY
    cat > "$1/work.py" <<'PY'
import os, signal, sys, time

output = sys.argv[1]
attempt = os.environ.get('OX_ATTEMPT', 'none')
with open(output + '.attempts', 'a') as record:
    record.write(attempt + '\n')
if os.path.exists(output + '.state'):
    with open(output, 'w') as result:
        result.write('done at attempt ' + attempt + '\n')
    sys.exit(0)


def notice(*_):
    with open(output + '.state', 'w') as state:
        state.write('checkpoint\n')


signal.signal(signal.SIGUSR1, notice)
stopped = []
signal.signal(signal.SIGTERM, lambda *_: stopped.append(time.time()))
while not stopped or time.time() < stopped[0] + 2:
    time.sleep(0.1)
with open(output + '.stopped', 'w') as record:
    record.writelines('%d\n' % when for when in stopped)
sys.exit(1)
PY
}
# The executions one output took, as `OX_ATTEMPT` named them: "1 2".
attempts_of() { paste -sd' ' "$1.attempts" 2> /dev/null; }
# A job its time limit stopped is TIMEOUT in accounting before its script has
# asked for the next execution, so TIMEOUT is no end for a job that resumes.
resumed_to_its_end() { is_state "$1" COMPLETED || is_state "$1" FAILED; }

# The node has two CPUs. The job to cancel goes first, because it has to be
# cancelled between its notice and its limit: `ox cancel` takes every job of a
# project, so this one has a project of its own.
CANDIR=$WORK/resume-cancel
project "$CANDIR"
resuming_programs "$CANDIR"
cat >> "$CANDIR/Oxymakefile.toml" <<'TOML'
[rule.stopped]
output = ["stopped.txt"]
resources = { cpus = 1, mem_mb = 256, time = "0:02:00" }
resume = { attempts = 3, notice = "30s" }
shell = """
cd . && python3 work.py {output}
"""
TOML
RESDIR=$WORK/resume
project "$RESDIR"
resuming_programs "$RESDIR"
cat >> "$RESDIR/Oxymakefile.toml" <<'TOML'
[rule.pauses]
output = ["paused.txt"]
resources = { cpus = 1, mem_mb = 256, time = "0:02:00" }
resume = { attempts = 3, notice = "30s" }
shell = """
cd . && python3 pause.py {output}
"""

[rule.after_pauses]
input = ["paused.txt"]
output = ["paused-after.txt"]
resources = { cpus = 1, mem_mb = 128, time = "0:01:00" }
shell = "cp {input} {output}"

[rule.works]
output = ["worked.txt"]
resources = { cpus = 1, mem_mb = 256, time = "0:02:00" }
resume = { attempts = 3, notice = "30s" }
shell = """
cd . && python3 work.py {output}
"""

[rule.after_works]
input = ["worked.txt"]
output = ["worked-after.txt"]
resources = { cpus = 1, mem_mb = 128, time = "0:01:00" }
shell = "cp {input} {output}"
TOML

can_before=$(next_id)
(cd "$CANDIR" && "$OX" run --executor slurm > run.log 2>&1)
can_job=$(job_named "$can_before" stopped || true)
res_before=$(next_id)
(cd "$RESDIR" && "$OX" run paused-after.txt worked-after.txt --executor slurm > run.log 2>&1)

# A job cancelled once its program was told stays cancelled: the script gets the
# same SIGTERM as at the time limit, and must not take one for the other.
cancelled_at=
if [ -z "$can_job" ]; then
    echo "   nothing was submitted: $(tail -3 "$CANDIR/run.log" | tr '\n' ' ')"
elif until_true 300 test -s "$CANDIR/stopped.txt.state"; then
    (cd "$CANDIR" && "$OX" cancel > cancel.log 2>&1) || true
    cancelled_at=$(date +%s)
else
    echo "   job $can_job was never told (state $(state_of "$can_job" || echo unknown))"
fi

# <step name> <rule> <output>: one submission, executions 1 then 2, the hours of
# both, and the dependent that read the output.
resumed() {
    local job after id submitted=0 rows held got attempts
    job=$(job_named "$res_before" "$2" || true)
    after=$(job_named "$res_before" "after_$2" || true)
    if [ -z "$job" ]; then
        for id in two-executions one-submission hours-add-up dependent-ran; do
            ko "$1-$id" "nothing was submitted: $(tail -3 "$RESDIR/run.log" | tr '\n' ' ')"
        done
        return
    fi
    until_true 600 resumed_to_its_end "$job" ||
        echo "   job $job had not ended after 600 s (state $(state_of "$job" || echo unknown))"
    [ -n "$after" ] && { until_true 120 is_over "$after" || true; }
    attempts=$(attempts_of "$RESDIR/$3")
    if [ "$attempts" = "1 2" ]; then
        ok "$1-two-executions"
    else
        ko "$1-two-executions" "the program ran as attempts '$attempts' (state $(state_of "$job" || echo unknown))"
    fi
    for id in $(added "$res_before"); do
        case "$(field_of "$id" JobName %j)" in
            "ox_$2_"*) submitted=$((submitted + 1)) ;;
        esac
    done
    if [ "$submitted" = 1 ]; then
        ok "$1-one-submission"
    else
        ko "$1-one-submission" "the rule was submitted $submitted times"
    fi
    # Accounting has one row per execution: their sum is what the job used, and
    # the last row alone is not.
    rows=$(sacct -X -n -P --duplicates -j "$job" -o State,CPUTimeRAW 2> /dev/null)
    held=$(awk -F'|' '{ total += $2 } END { print total + 0 }' <<< "$rows")
    got=$(cpu_hours_of "$RESDIR" \
        "$(jqr "$(status_json "$RESDIR")" '.units[]? | select(.rule == "'"$2"'") | .job_id' | head -1)")
    echo "   job $job in accounting: $(tr '\n' ' ' <<< "$rows")"
    if [ "$(grep -c . <<< "$rows")" -lt 2 ]; then
        ko "$1-hours-add-up" "accounting holds one execution of job $job, not two: $rows"
    elif [ -z "$got" ]; then
        ko "$1-hours-add-up" "ox has no hours for job $job, accounting has $held s"
    elif awk -v raw="$held" -v got="$got" \
        'BEGIN { d = got * 3600 - raw; exit !(d < 1 && d > -1) }'; then
        ok "$1-hours-add-up"
    else
        ko "$1-hours-add-up" "ox says $got CPU hours, the executions sum to $held s"
    fi
    if [ -s "$RESDIR/${3%.txt}-after.txt" ]; then
        ok "$1-dependent-ran"
    else
        ko "$1-dependent-ran" "it produced nothing (job ${after:-none}, state $(state_of "${after:-}" || echo unknown))"
    fi
}
resumed resume-after-the-notice pauses paused.txt
resumed resume-after-the-limit works worked.txt

# <step name> <project> <output>: a program at work when SLURM stops the job is
# told once, whether SLURM tells it or the script does, and has time to save.
stopped_once() {
    local seen
    seen=$(grep -c . "$2/$3.stopped" 2> /dev/null) || seen=0
    if [ "$seen" = 1 ]; then ok "$1"; else ko "$1" "the program saved with $seen SIGTERM seen"; fi
}
stopped_once resume-program-told-at-the-limit "$RESDIR" worked.txt
if [ -n "$cancelled_at" ]; then
    stopped_once resume-program-told-on-cancel "$CANDIR" stopped.txt
else
    ko resume-program-told-on-cancel "no job was cancelled between its notice and its limit"
fi

# SLURM starts a requeued job about two minutes later: look at the cancelled one
# once that time has gone.
if [ -z "$cancelled_at" ]; then
    ko resume-cancelled-stays-cancelled "no job was cancelled between its notice and its limit"
else
    while [ $(($(date +%s) - cancelled_at)) -lt 180 ]; do sleep 5; done
    attempts=$(attempts_of "$CANDIR/stopped.txt")
    if is_state "$can_job" CANCELLED && [ "$attempts" = 1 ]; then
        ok resume-cancelled-stays-cancelled
    else
        ko resume-cancelled-stays-cancelled \
            "the job is $(state_of "$can_job" || echo unknown) after attempts '$attempts': $(tail -3 "$CANDIR/cancel.log" 2> /dev/null | tr '\n' ' ')"
    fi
fi

# =================================================================================
# 7d. A program is told that its job is being stopped, and what reads its output
# lives until it has saved (#72). Where SLURM tells every process itself, it
# stops `tee` with the rest and `srun` kills its tasks: nothing to assert there.
# =================================================================================
say "scancel: a program behind a pipe and one started by srun save before the job ends"
# It writes how many SIGTERM it was given, then prints: a reader stopped with it
# loses that line.
saving_program() {
    cat > "$1/save.py" <<'PY'
import signal, sys, time

output, told = sys.argv[1], []
signal.signal(signal.SIGTERM, lambda *_: told.append(time.time()))
open(output + '.ready', 'w').close()
while not told or time.time() < told[0] + 2:
    time.sleep(0.1)
with open(output + '.saved', 'w') as saved:
    saved.write('%d\n' % len(told))
print('saved', flush=True)
PY
}
stop_names="cancel-program-behind-a-pipe-saves cancel-program-under-srun-saves"
if ! cgroup_tracked; then
    for name in $stop_names; do skip "$name" "SLURM tells every process on this cluster"; done
else
    STOPDIR=$WORK/stop
    project "$STOPDIR"
    saving_program "$STOPDIR"
    cat >> "$STOPDIR/Oxymakefile.toml" <<'TOML'
[rule.piped]
output = ["piped.txt"]
resources = { cpus = 1, mem_mb = 256, time = "0:03:00" }
shell = """
cd . && python3 save.py {output} | tee {output}.log
"""

[rule.stepped]
output = ["stepped.txt"]
resources = { cpus = 1, mem_mb = 256, time = "0:03:00" }
shell = """
cd . && srun python3 save.py {output} | tee {output}.log
"""
TOML
    stop_before=$(next_id)
    (cd "$STOPDIR" && "$OX" run piped.txt stepped.txt --executor slurm > run.log 2>&1)
    both_ready() { [ -e "$STOPDIR/piped.txt.ready" ] && [ -e "$STOPDIR/stepped.txt.ready" ]; }
    until_true 180 both_ready ||
        echo "   the two programs did not start: $(tail -3 "$STOPDIR/run.log" | tr '\n' ' ')"
    (cd "$STOPDIR" && "$OX" cancel > cancel.log 2>&1) || true
    # <step name> <rule>: told once, its last line read, its file written.
    saved_before_the_end() {
        local job seen
        job=$(job_named "$stop_before" "$2" || true)
        until_true 60 has_left "$job" || echo "   job $job was still completing after 60 s"
        seen=$(cat "$STOPDIR/$2.txt.saved" 2> /dev/null || echo none)
        if [ "$seen" = 1 ] && grep -q saved "$STOPDIR/$2.txt.log"; then
            ok "$1"
        else
            ko "$1" "job ${job:-none} ($(state_of "${job:-}" || echo unknown)): it saved with '$seen' SIGTERM seen, tee read '$(tr '\n' ' ' < "$STOPDIR/$2.txt.log" 2> /dev/null)'"
        fi
    }
    saved_before_the_end cancel-program-behind-a-pipe-saves piped
    saved_before_the_end cancel-program-under-srun-saves stepped
fi

# =================================================================================
# 7e. A sweep of one rule as one job array: one submission, a task that fails, a
# task cancelled with SLURM's own message in its log, a signal that reaches one
# task alone, and a resumed task that does not restart the others (#75).
# =================================================================================
say "job arrays: one submission for a sweep, and every task read on its own"
ARRDIR=$WORK/array
project "$ARRDIR"
mkdir -p "$ARRDIR/in"
for sample in a b c d e; do printf '%s\n' "$sample" > "$ARRDIR/in/$sample.txt"; done
# `grep -v fail` selects no line for sample c: that task writes nothing and
# exits 1 where the four others succeed.
printf 'fail\n' > "$ARRDIR/in/c.txt"
cat >> "$ARRDIR/Oxymakefile.toml" <<'TOML'
[config]
samples = ["a", "b", "c", "d", "e"]

[rule.sweepone]
input = ["in/{sample}.txt"]
output = ["out/{sample}.txt"]
resources = { cpus = 1, mem_mb = 128, time = "0:05:00" }
shell = "mkdir -p out && grep -v fail {input} > {output}"
TOML

arr_before=$(next_id)
(cd "$ARRDIR" && "$OX" run --executor slurm > run.log 2>&1)
arr_job=$(job_named "$arr_before" sweepone || true)
# <dir> <pattern>: true once a file of that name is there. `until_true` runs
# this again at each turn, which a command substitution would not.
some_file() { [ -n "$(find "$1" -name "$2" 2> /dev/null | head -1)" ]; }

# True once two tasks of the array are running at once, and their programs at
# work: a signal sent before a program has its handler stops its job.
two_at_work() {
    [ "$(squeue -h -r -t running -j "$1" -o '%i' 2> /dev/null | grep -c .)" -ge 2 ] &&
        [ "$(find "$2/out" -name '*.attempts' 2> /dev/null | grep -c .)" -ge 2 ]
}

# Two tasks of the sweep have finished, each with its own output file.
two_outputs() { [ "$(find "$1/out" -name '?.txt' 2> /dev/null | grep -c .)" = 2 ]; }

# The job `ox` gave one submission.
job_of_submission() { jqr "$(status_json "$1")" '[.units[]? | select(.submission_id == "'"$2"'") | .job_id] | first // empty'; }

if [ -z "$arr_job" ]; then
    for id in array-one-submission array-four-completed array-task-failed; do
        ko "$id" "nothing was submitted as an array: $(tail -3 "$ARRDIR/run.log" | tr '\n' ' ')"
    done
else
    submitted=$(submissions "$arr_before" | grep -c .)
    tasks=$(jobs_since "$arr_before")
    if [ "$submitted" = 1 ] && [ "$tasks" = 5 ]; then
        ok array-one-submission
    else
        ko array-one-submission "the sweep of five took $submitted submission(s) for $tasks job(s)"
    fi
    until_true 420 queue_empty || echo "   the queue was not empty after 420 s"
    done_ok=0
    for sample in a b d e; do
        [ -s "$ARRDIR/out/$sample.txt" ] && done_ok=$((done_ok + 1))
    done
    if [ "$done_ok" = 4 ]; then
        ok array-four-completed
    else
        ko array-four-completed "only $done_ok of the four tasks with an input wrote their output"
    fi
    # The task of sample c failed, and `ox` has it as one job, by itself.
    states=$(units_say "$ARRDIR")
    case "$states" in
        *"sweepone=failed"*) ok array-task-failed ;;
        *) ko array-task-failed "the states of the sweep are '$states'" ;;
    esac
fi

# A second run submits the failed task alone, not the whole sweep again.
printf 'c\n' > "$ARRDIR/in/c.txt"
arr_again=$(next_id)
(cd "$ARRDIR" && "$OX" run --executor slurm > rerun.log 2>&1)
resubmitted=$(jobs_since "$arr_again")
if [ "$resubmitted" = 1 ]; then
    ok array-only-the-failed-task-again
else
    ko array-only-the-failed-task-again "the second run submitted $resubmitted jobs of the rule"
fi
until_true 300 queue_empty || echo "   the queue was not empty after 300 s"

# --- a task cancelled on its own, with SLURM's message in its log ----------------
# The whole point of the link per task: SLURM writes the log in the task's own
# directory, so its own messages land where `ox logs` reads them.
CANARRDIR=$WORK/array-cancel
project "$CANARRDIR"
mkdir -p "$CANARRDIR/in"
for sample in a b c; do printf '%s\n' "$sample" > "$CANARRDIR/in/$sample.txt"; done
resuming_programs "$CANARRDIR"
# The time limit is never reached: every task is cancelled well before it.
cat >> "$CANARRDIR/Oxymakefile.toml" <<'TOML'
[config]
samples = ["a", "b", "c"]

[rule.waitsweep]
input = ["in/{sample}.txt"]
output = ["out/{sample}.txt"]
resources = { cpus = 1, mem_mb = 256, time = "0:10:00" }
shell = """
mkdir -p out && cd . && python3 work.py {output}
"""
TOML
can_arr_before=$(next_id)
(cd "$CANARRDIR" && "$OX" run --executor slurm > run.log 2>&1)
can_arr=$(job_named "$can_arr_before" waitsweep || true)
if [ -z "$can_arr" ]; then
    ko array-signal-reaches-one-task "nothing was submitted: $(tail -3 "$CANARRDIR/run.log" | tr '\n' ' ')"
    ko array-cancelled-task-log "nothing was submitted"
else
    # The node has two CPUs, so two of the three tasks run at a time.
    until_true 300 two_at_work "$can_arr" "$CANARRDIR" ||
        echo "   fewer than two tasks of array $can_arr were at work after 300 s"
    told_task=$(squeue -h -r -t running -j "$can_arr" -o '%i' 2> /dev/null | sed -n 1p)
    victim_task=$(squeue -h -r -t running -j "$can_arr" -o '%i' 2> /dev/null | sed -n 2p)
    if [ -n "$told_task" ] && [ -n "$victim_task" ]; then
        # `scancel --batch --signal=USR1 <array>_<index>` reaches the batch
        # shell of one task, and its relay the program of that task alone.
        scancel --batch --signal=USR1 "$told_task" 2> /dev/null
        until_true 120 some_file "$CANARRDIR/out" '*.state' ||
            echo "   no task wrote a checkpoint after the signal"
        told=$(find "$CANARRDIR/out" -name '*.state' 2> /dev/null | wc -l | tr -d ' ')
        if [ "$told" = 1 ]; then
            ok array-signal-reaches-one-task
        else
            ko array-signal-reaches-one-task \
                "$told tasks wrote a checkpoint after one scancel --batch --signal=USR1 of $told_task"
        fi

        # The other running task, cancelled by itself: SLURM's own message
        # lands in the log of that task, which is where `ox logs` reads.
        victim_job=$(job_of_submission "$CANARRDIR" "$victim_task")
        if [ -n "$victim_job" ]; then
            (cd "$CANARRDIR" && "$OX" cancel "$victim_job" > cancel.log 2>&1) || true
            until_true 180 is_over "$victim_task" ||
                echo "   task $victim_task had not ended after 180 s"
            log=$( (cd "$CANARRDIR" && "$OX" logs "$victim_job" 2> /dev/null) )
            case "$log" in
                *CANCELLED* | *slurmstepd*)
                    ok array-cancelled-task-log ;;
                *)
                    ko array-cancelled-task-log \
                        "the log of task $victim_task (job $victim_job) holds no message of SLURM: $(tr '\n' ' ' <<< "$log" | cut -c1-160)" ;;
            esac
        else
            ko array-cancelled-task-log "ox has no job for task $victim_task"
        fi
    else
        ko array-signal-reaches-one-task \
            "the array had fewer than two tasks running (state $(state_of "$can_arr" || echo unknown))"
        ko array-cancelled-task-log "the array had fewer than two tasks running"
    fi
fi
(cd "$CANARRDIR" && "$OX" cancel --all > cancel-all.log 2>&1) || true
until_true 180 queue_empty || echo "   the queue was not empty after 180 s"

# --- submitted now, read in 7f: a time limit lowered while the job runs ----------
# Its second execution comes two minutes after the first, as that of the array
# below does: the two wait together. `SLURM_JOB_END_TIME` in the job's environment
# still names the end the first limit gave, so only the controller knows that the
# limit is what stops the job (#72).
LOWDIR=$WORK/lowered
project "$LOWDIR"
resuming_programs "$LOWDIR"
cat >> "$LOWDIR/Oxymakefile.toml" <<'TOML'
[rule.lowered]
output = ["lowered.txt"]
resources = { cpus = 1, mem_mb = 256, time = "0:10:00" }
resume = { attempts = 3, notice = "30s" }
shell = """
cd . && python3 work.py {output}
"""
TOML
low_before=$(next_id)
(cd "$LOWDIR" && "$OX" run lowered.txt --executor slurm > run.log 2>&1)
low_job=$(job_named "$low_before" lowered || true)
if [ -n "$low_job" ] && until_true 300 test -s "$LOWDIR/lowered.txt.attempts"; then
    scontrol update "JobId=$low_job" TimeLimit=1 > "$LOWDIR/update.log" 2>&1 ||
        echo "   scontrol update failed: $(tr '\n' ' ' < "$LOWDIR/update.log")"
fi

# --- resume inside an array ------------------------------------------------------
# One task of every array has SLURM_JOB_ID equal to the array's own number — the
# last one SLURM starts. A requeue by that number would restart every task, so
# the script names the task, `<array>_<index>`.
RESARRDIR=$WORK/array-resume
project "$RESARRDIR"
mkdir -p "$RESARRDIR/in"
for sample in a b; do printf '%s\n' "$sample" > "$RESARRDIR/in/$sample.txt"; done
resuming_programs "$RESARRDIR"
# One task of the array has SLURM_JOB_ID equal to SLURM_ARRAY_JOB_ID, and only
# that one waits for its notice: the others write their checkpoint before they
# start, so `pause.py` finishes them at their first execution. A requeue of the
# array's own number would run those again, which their line count shows.
cat >> "$RESARRDIR/Oxymakefile.toml" <<'TOML'
[config]
samples = ["a", "b"]

[rule.resumesweep]
input = ["in/{sample}.txt"]
output = ["out/{sample}.txt"]
resources = { cpus = 1, mem_mb = 256, time = "0:02:00" }
resume = { attempts = 3, notice = "30s" }
shell = """
mkdir -p out
cd .
if [ "$SLURM_JOB_ID" != "$SLURM_ARRAY_JOB_ID" ]; then : > {output}.state; fi
python3 pause.py {output}
"""
TOML
res_arr_before=$(next_id)
(cd "$RESARRDIR" && "$OX" run --executor slurm > run.log 2>&1)
res_arr=$(job_named "$res_arr_before" resumesweep || true)
if [ -z "$res_arr" ]; then
    ko array-resume-one-task "nothing was submitted: $(tail -3 "$RESARRDIR/run.log" | tr '\n' ' ')"
    ko array-resume-leaves-the-others "nothing was submitted"
else
    # The task that waits for its notice writes a checkpoint and exits 0
    # without its output, so it asks for a second execution. SLURM starts a
    # requeued job about two minutes later.
    until_true 600 two_outputs "$RESARRDIR" ||
        echo "   the two tasks had not finished after 600 s (states $(units_say "$RESARRDIR"))"
    attempts_a=$(attempts_of "$RESARRDIR/out/a.txt")
    attempts_b=$(attempts_of "$RESARRDIR/out/b.txt")
    # The task that waited for its notice took two executions.
    if [ "$attempts_a" = "1 2" ] || [ "$attempts_b" = "1 2" ]; then
        ok array-resume-one-task
    else
        ko array-resume-one-task \
            "no task resumed: a ran '$attempts_a', b ran '$attempts_b'"
    fi
    # The other ran once and once only. Requeueing SLURM_JOB_ID, which is the
    # array's own number for the task that resumed, would have run it again.
    if [ "$attempts_a" = 1 ] || [ "$attempts_b" = 1 ]; then
        ok array-resume-leaves-the-others
    else
        ko array-resume-leaves-the-others \
            "every task ran twice: a ran '$attempts_a', b ran '$attempts_b'"
    fi
fi

# --- a sweep of trainings, each followed by its evaluations ----------------------
# The evaluations of one training wait for one task of the array of trainings,
# and are an array of their own. When that training fails, SLURM cancels their
# array before any of its tasks has started: accounting then holds one row for
# all of them, which a question about one task never finds.
TREEDIR=$WORK/array-tree
project "$TREEDIR"
mkdir -p "$TREEDIR/in"
printf 'a\n' > "$TREEDIR/in/a.txt"
printf 'fail\n' > "$TREEDIR/in/b.txt"
cat >> "$TREEDIR/Oxymakefile.toml" <<'TOML'
[rule.treetrain]
input = ["in/{model}.txt"]
output = ["models/{model}.txt"]
resources = { cpus = 1, mem_mb = 128, time = "0:05:00" }
shell = "mkdir -p models && grep -v fail {input} > {output}"

[rule.treeeval]
input = ["models/{model}.txt"]
output = ["scores/{model}/{point}.txt"]
resources = { cpus = 1, mem_mb = 128, time = "0:05:00" }
shell = "mkdir -p scores/{model} && cp {input} {output}"
TOML
tree_before=$(next_id)
(cd "$TREEDIR" && "$OX" run scores/a/1.txt scores/a/2.txt scores/a/3.txt \
    scores/b/1.txt scores/b/2.txt scores/b/3.txt --executor slurm > run.log 2>&1)
tree_submitted=$(submissions "$tree_before" | grep -c .)
tree_tasks=$(jobs_since "$tree_before")
if [ "$tree_submitted" = 3 ] && [ "$tree_tasks" = 8 ]; then
    ok array-tree-one-array-per-training
else
    ko array-tree-one-array-per-training \
        "two trainings and six evaluations took $tree_submitted submission(s) for $tree_tasks job(s): $(tail -3 "$TREEDIR/run.log" | tr '\n' ' ')"
fi
until_true 300 queue_empty || echo "   the queue was not empty after 300 s"
tree_states=$(units_say "$TREEDIR" | tr ' ' '\n' | uniq -c | awk '{print $1, $2}' | paste -sd' ' -)
tree_expected="3 treeeval=cancelled 3 treeeval=completed 1 treetrain=completed 1 treetrain=failed"
if [ "$tree_states" = "$tree_expected" ] && [ ! -e "$TREEDIR/scores/b" ]; then
    ok array-tree-failed-training
else
    ko array-tree-failed-training \
        "expected '$tree_expected', read '$tree_states'; scores: $(ls "$TREEDIR/scores" 2> /dev/null | tr '\n' ' ')"
fi

# --- two sweeps paired task for task, longer than SLURM follows one by one -------
# Under `aftercorr` the controller looks at ten waiting tasks of an array one by
# one, and at the rest of it as a whole. Once it has forgotten the upstream array
# (MinJobAge), nothing holds that rest any more: the task whose own upstream
# failed would run as well, on whatever file the failure left behind.
PAIRDIR=$WORK/array-pair
project "$PAIRDIR"
mkdir -p "$PAIRDIR/in"
pair_targets=""
for sample in a b c d e f g h i j k l; do
    printf '%s\n' "$sample" > "$PAIRDIR/in/$sample.txt"
    pair_targets="$pair_targets out/$sample.txt"
done
# The last of the twelve tasks upstream writes its file and then fails.
cat >> "$PAIRDIR/Oxymakefile.toml" <<'TOML'
[rule.pairfirst]
input = ["in/{sample}.txt"]
output = ["mid/{sample}.txt"]
resources = { cpus = 1, mem_mb = 128, time = "0:05:00" }
shell = """
mkdir -p mid
cp {input} {output}
if [ "$SLURM_ARRAY_TASK_ID" = 11 ]; then echo {sample} > failed; exit 1; fi
"""

[rule.pairsecond]
input = ["mid/{sample}.txt"]
output = ["out/{sample}.txt"]
resources = { cpus = 2, mem_mb = 128, time = "0:05:00" }
shell = "mkdir -p out && cp {input} {output}"
TOML
# One of the node's two CPUs is held, and every task downstream asks for both:
# none starts before the controller has forgotten the array upstream.
pair_site="--partition=$PARTITION --account=$ACCOUNT"
# shellcheck disable=SC2086 # two options
holder=$(sbatch --parsable $pair_site --job-name=holder --cpus-per-task=1 --mem=64M --time=0:10:00 \
    --output=/dev/null --wrap "sleep 600")
pair_doubt=""
until_true 120 is_state "$holder" RUNNING ||
    pair_doubt="the job that holds a CPU is $(state_of "$holder" || echo unknown)"
pair_before=$(next_id)
# shellcheck disable=SC2086 # each word is a target
(cd "$PAIRDIR" && "$OX" run $pair_targets --executor slurm > run.log 2>&1)
pair_first=$(job_named "$pair_before" pairfirst || true)
if [ -z "$pair_first" ]; then
    pair_doubt="nothing was submitted: $(tail -3 "$PAIRDIR/run.log" | tr '\n' ' ')"
fi
if [ -z "$pair_doubt" ]; then
    # The control: the same pairing in one array of eleven, submitted without
    # ox. SLURM starts its last task, whose upstream failed.
    # shellcheck disable=SC2086
    sbatch --parsable $pair_site --job-name=plainpair --array=1-11 --cpus-per-task=2 --mem=64M \
        --time=0:05:00 --output=/dev/null --dependency="aftercorr:$pair_first" \
        --kill-on-invalid-dep=yes --wrap "touch '$PAIRDIR'/plain.\$SLURM_ARRAY_TASK_ID" > /dev/null
    until_true 400 forgotten "$pair_first" ||
        pair_doubt="the controller still had array $pair_first after 400 s"
    is_state "$holder" RUNNING ||
        pair_doubt="the job that holds a CPU was $(state_of "$holder" || echo unknown) before the end"
    [ ! -e "$PAIRDIR/out" ] || pair_doubt="a task downstream started before the array was forgotten"
    [ -s "$PAIRDIR/failed" ] || pair_doubt="no task upstream failed"
fi
[ -z "$holder" ] || scancel "$holder" 2> /dev/null
until_true 300 queue_empty || echo "   the queue was not empty after 300 s"
if [ -n "$pair_doubt" ]; then
    for id in array-pair-why-ten array-pair-failed-upstream array-pair-the-others-ran; do
        ko "$id" "$pair_doubt"
    done
else
    if [ -e "$PAIRDIR/plain.11" ]; then
        ok array-pair-why-ten
    else
        ko array-pair-why-ten \
            "SLURM did not start the last task of a plain array of eleven whose upstream failed: is the limit of ten still needed?"
    fi
    pair_failed=$(cat "$PAIRDIR/failed")
    pair_states=$(units_say "$PAIRDIR" | tr ' ' '\n')
    if [ ! -e "$PAIRDIR/out/$pair_failed.txt" ] &&
        [ "$(grep -c '^pairsecond=cancelled$' <<< "$pair_states")" = 1 ]; then
        ok array-pair-failed-upstream
    else
        ko array-pair-failed-upstream \
            "the task after the failed one ($pair_failed) ran: $(ls "$PAIRDIR/out" 2> /dev/null | tr '\n' ' '), states $(sort <<< "$pair_states" | uniq -c | tr '\n' ' ')"
    fi
    pair_ran=$(grep -c '^pairsecond=completed$' <<< "$pair_states")
    if [ "$pair_ran" = 11 ]; then
        ok array-pair-the-others-ran
    else
        ko array-pair-the-others-ran "$pair_ran of the 11 tasks whose upstream succeeded completed"
    fi
fi

# =================================================================================
# 7f. A rule whose command runs a script, and what SLURM is asked when a job
# stops: the program saves before the job script ends, a limit lowered while the
# job runs still resumes it, and a SIGUSR1 sent by hand is not the notice (#72).
# =================================================================================
say "nested scripts: a program saves, a lowered limit resumes, a hand-sent notice does not"
# --- a cancelled job whose command is `bash train.sh` ----------------------------
NESTDIR=$WORK/nested
project "$NESTDIR"
saving_program "$NESTDIR"
# The three things a script does around its program: it copies the finished
# checkpoint back when it ends, it packs what the program prints, and it has a
# next command that must not run once the job is being stopped. `gzip` catches
# SIGTERM itself, to remove a file it has not finished.
cat > "$NESTDIR/train.sh" <<'SCRIPT'
trap 'cp -f "$1.saved" "$1.back" 2> /dev/null || true' EXIT
python3 save.py "$1" | gzip > "$1.copy.gz"
echo next > "$1.next"
SCRIPT
cat >> "$NESTDIR/Oxymakefile.toml" <<'TOML'
[rule.nested]
output = ["nested.txt"]
resources = { cpus = 1, mem_mb = 256, time = "0:03:00" }
shell = """
cd . && bash train.sh {output}
"""
TOML
nest_before=$(next_id)
(cd "$NESTDIR" && "$OX" run nested.txt --executor slurm > run.log 2>&1)
if ! until_true 180 test -e "$NESTDIR/nested.txt.ready"; then
    echo "   the program did not start: $(tail -3 "$NESTDIR/run.log" | tr '\n' ' ')"
fi
(cd "$NESTDIR" && "$OX" cancel > cancel.log 2>&1) || true
nest_job=$(job_named "$nest_before" nested || true)
until_true 60 has_left "$nest_job" || echo "   job $nest_job was still completing after 60 s"
nest_saved=$(cat "$NESTDIR/nested.txt.saved" 2> /dev/null || echo none)
nest_state=$(state_of "${nest_job:-}" || echo unknown)
if [ "$nest_saved" = 1 ]; then
    ok nested-program-saves
else
    ko nested-program-saves "job ${nest_job:-none} ($nest_state): it saved with '$nest_saved' SIGTERM seen"
fi
if [ ! -e "$NESTDIR/nested.txt.next" ]; then
    ok nested-next-command-does-not-run
else
    ko nested-next-command-does-not-run "job ${nest_job:-none} ($nest_state): the script ran its next command"
fi
if ! cgroup_tracked; then
    for name in nested-exit-trap-copies-the-checkpoint nested-reader-reads-everything; do
        skip "$name" "SLURM tells every process on this cluster"
    done
else
    nest_back=$(cat "$NESTDIR/nested.txt.back" 2> /dev/null || echo none)
    if [ "$nest_back" = 1 ]; then
        ok nested-exit-trap-copies-the-checkpoint
    else
        ko nested-exit-trap-copies-the-checkpoint \
            "job ${nest_job:-none} ($nest_state): the EXIT trap copied '$nest_back', not the finished checkpoint"
    fi
    nest_copy=$(gzip -dc "$NESTDIR/nested.txt.copy.gz" 2>&1 | tr '\n' ' ')
    if [ "$nest_copy" = "saved " ]; then
        ok nested-reader-reads-everything
    else
        ko nested-reader-reads-everything \
            "job ${nest_job:-none} ($nest_state): gzip packed '$nest_copy'"
    fi
fi

# --- the job whose limit was lowered, submitted in 7e ----------------------------
if [ -z "$low_job" ]; then
    ko lowered-limit-still-resumes "nothing was submitted: $(tail -3 "$LOWDIR/run.log" | tr '\n' ' ')"
else
    until_true 420 resumed_to_its_end "$low_job" ||
        echo "   job $low_job had not ended after 420 s"
    low_attempts=$(attempts_of "$LOWDIR/lowered.txt")
    case "$low_attempts" in
        "1 2"*) ok lowered-limit-still-resumes ;;
        *) ko lowered-limit-still-resumes \
            "the program ran as attempts '$low_attempts' (state $(state_of "$low_job" || echo unknown))" ;;
    esac
fi

# --- a SIGUSR1 sent by hand, long before the limit -------------------------------
HANDDIR=$WORK/hand-notice
project "$HANDDIR"
# It records its execution, waits for a signal, then fails: an ordinary failure
# after a checkpoint someone asked for by hand is a failure, not a time limit.
cat > "$HANDDIR/asked.py" <<'PY'
import os, signal, sys, time

output = sys.argv[1]
with open(output + '.attempts', 'a') as record:
    record.write(os.environ.get('OX_ATTEMPT', 'none') + '\n')
told = []


def notice(*_):
    told.append(time.time())
    open(output + '.told', 'w').close()


signal.signal(signal.SIGUSR1, notice)
open(output + '.ready', 'w').close()
end = time.time() + 120
while not told and time.time() < end:
    time.sleep(0.2)
time.sleep(1)
sys.exit(3)
PY
cat >> "$HANDDIR/Oxymakefile.toml" <<'TOML'
[rule.asked]
output = ["asked.txt"]
resources = { cpus = 1, mem_mb = 256, time = "0:10:00" }
resume = { attempts = 3, notice = "30s" }
shell = """
cd . && python3 asked.py {output}
"""
TOML
hand_before=$(next_id)
(cd "$HANDDIR" && "$OX" run asked.txt --executor slurm > run.log 2>&1)
hand_job=$(job_named "$hand_before" asked || true)
if [ -z "$hand_job" ]; then
    for name in hand-notice-fails-the-job hand-notice-runs-once; do
        ko "$name" "nothing was submitted: $(tail -3 "$HANDDIR/run.log" | tr '\n' ' ')"
    done
elif ! until_true 300 test -e "$HANDDIR/asked.txt.ready"; then
    for name in hand-notice-fails-the-job hand-notice-runs-once; do
        ko "$name" "job $hand_job never ran (state $(state_of "$hand_job" || echo unknown))"
    done
else
    scancel --batch --signal=USR1 "$hand_job" > "$HANDDIR/signal.log" 2>&1 ||
        echo "   scancel --signal=USR1 failed: $(tr '\n' ' ' < "$HANDDIR/signal.log")"
    until_true 180 is_over "$hand_job" ||
        echo "   job $hand_job had not ended after 180 s (state $(state_of "$hand_job" || echo unknown))"
    hand_state=$(state_of "$hand_job" || echo unknown)
    hand_told=no
    [ ! -e "$HANDDIR/asked.txt.told" ] || hand_told=yes
    case "$hand_told:$hand_state" in
        yes:FAILED*) ok hand-notice-fails-the-job ;;
        *) ko hand-notice-fails-the-job \
            "job $hand_job was told: $hand_told, and ended $hand_state, not FAILED" ;;
    esac
    hand_attempts=$(attempts_of "$HANDDIR/asked.txt")
    if [ "$hand_attempts" = 1 ]; then
        ok hand-notice-runs-once
    else
        ko hand-notice-runs-once "the program ran as attempts '$hand_attempts' (state $hand_state)"
    fi
fi

# =================================================================================
# 8. The same work through slurmrestd.
# =================================================================================
say "slurmrestd: submission, completion, cache, and a dependent of a failing job"
rest_names="rest-submits rest-job-completes rest-dependent-cancelled rest-cache-on-the-second-run
rest-resources-applied"
if ! listening "$REST_PORT" && [ "${OX_CI_REQUIRE_REST:-no}" != yes ]; then
    for name in $rest_names; do
        skip "$name" "nothing listens on $REST_URL"
    done
else
    REST=$WORK/rest
    project "$REST" rest
    cat >> "$REST/Oxymakefile.toml" <<'TOML'
[rule.rbase]
output = ["rbase.txt"]
resources = { cpus = 2, mem_mb = 512, time = "0:04:00" }
shell = """
echo base > {output}
"""

[rule.rboom]
input = ["rbase.txt"]
output = ["rboom.txt"]
resources = { cpus = 1, mem_mb = 128, time = "0:04:00" }
shell = """
exit 4
"""

[rule.rafter]
input = ["rboom.txt"]
output = ["rafter.txt"]
resources = { cpus = 1, mem_mb = 128, time = "0:04:00" }
shell = """
cp -f {input} {output}
"""
TOML
    before_rest=$(next_id)
    # The token goes to ox alone: exported, it would send every later sacct and
    # squeue of this script through JWT as well.
    (cd "$REST" && "$OX" run rafter.txt --executor slurm --slurm-api "$REST_URL" > run.log 2>&1)
    rest_rc=$?
    rest_count=$(added "$before_rest" | grep -c . || true)
    if [ "$rest_rc" -eq 0 ] && [ "$rest_count" -eq 3 ]; then
        ok rest-submits
    else
        ko rest-submits \
            "ox run exited $rest_rc and $REST_URL took $rest_count of 3 jobs: $(tail -3 "$REST/run.log" | tr '\n' ' ')"
    fi
    until_true 300 queue_empty || echo "   the REST graph was still in flight after 300 s"
    rbase_job=$(job_named "$before_rest" rbase || true)
    rafter_job=$(job_named "$before_rest" rafter || true)
    says=$(units_say "$REST")
    if [ -z "$rbase_job" ]; then
        ko rest-job-completes "no job of the REST graph was submitted"
    elif is_state "$rbase_job" COMPLETED && [[ " $says " == *" rbase=completed "* ]]; then
        ok rest-job-completes
    else
        ko rest-job-completes "SLURM says '$(state_of "$rbase_job" || echo nothing)' for job $rbase_job, ox says '$says'"
    fi
    if [ -z "$rafter_job" ]; then
        ko rest-dependent-cancelled "the dependent of the failing REST job was never submitted"
    elif is_state "$rafter_job" CANCELLED && [[ " $says " == *" rafter=cancelled "* ]]; then
        ok rest-dependent-cancelled
    else
        ko rest-dependent-cancelled \
            "SLURM says '$(state_of "$rafter_job" || echo nothing)' for the dependent of the failing REST job, ox says '$says'; KILL_INVALID_DEPENDENCY should have cancelled it"
    fi
    before_rest2=$(next_id)
    (cd "$REST" && "$OX" run rbase.txt --executor slurm --slurm-api "$REST_URL" > run2.log 2>&1)
    rest_again=$(added "$before_rest2" | grep -c . || true)
    if [ -z "$rbase_job" ]; then
        ko rest-cache-on-the-second-run "nothing had been submitted through slurmrestd"
    elif [ "$rest_again" -eq 0 ]; then
        ok rest-cache-on-the-second-run
    else
        ko rest-cache-on-the-second-run \
            "SLURM received $rest_again job(s) for work it had already finished"
    fi
    # #70: a REST submission carries the rule's resources. `rbase` asks for
    # 2 CPUs, 512 MB and 4 minutes, and the configuration for the feature.
    if [ -z "$rbase_job" ]; then
        ko rest-resources-applied "nothing had been submitted through slurmrestd"
    else
        rest_asked=$(sacct -X -n -P -j "$rbase_job" -o ReqCPUS,ReqMem,Timelimit,Constraints)
        echo "   job $rbase_job: ReqCPUS|ReqMem|Timelimit|Constraints = $rest_asked"
        rest_wrong=""
        case "$rest_asked" in
            2'|'*) ;;
            *) rest_wrong="CPUs" ;;
        esac
        case "$rest_asked" in
            *'|'512M*) ;;
            *) rest_wrong="$rest_wrong memory" ;;
        esac
        case "$rest_asked" in
            *'|'00:04:00'|'*) ;;
            *) rest_wrong="$rest_wrong time limit" ;;
        esac
        case "$rest_asked" in
            *"$FEATURE"*) ;;
            *) rest_wrong="$rest_wrong constraint" ;;
        esac
        if [ -z "$rest_wrong" ]; then
            ok rest-resources-applied
        else
            ko rest-resources-applied \
                "slurmrestd did not get the$rest_wrong the rule asked for: $rest_asked"
        fi
    fi
fi

# =================================================================================
# 9. What this SLURM prints where the code assumes a shape.
# =================================================================================
say "observations the code depends on"
finished=${rbase_job:-$boom_job}
if [ -n "${finished:-}" ]; then
    echo "   squeue -h -t all -j $finished -o '%i|%T' for a finished job:"
    squeue -h -t all -j "$finished" -o '%i|%T' 2>&1 | sed 's/^/      /'
fi
if [ -n "${queued_sub:-}" ]; then
    echo "   sacct on $queued_sub, a task cancelled before it started, then on its array with --array:"
    SLURM_TIME_FORMAT=%s sacct -X -n -P -j "$queued_sub" -o JobID,State,Start,End 2>&1 | sed 's/^/      /'
    SLURM_TIME_FORMAT=%s sacct -X -n -P --array -j "${queued_sub%_*}" -o JobID,State,Start,End 2>&1 | sed 's/^/      /'
fi
if [ -n "${boom_job:-}" ] && [ -n "${dep_job:-}" ]; then
    echo "   sacct State for the failing job and its cancelled dependent:"
    sacct -X -n -P -j "$boom_job,$dep_job" -o JobIDRaw,State,ExitCode 2>&1 | sed 's/^/      /'
    echo "   and without -j, for every job so far:"
    sacct -X -n -P -o JobIDRaw,State 2>&1 | tr '\n' ' ' | sed 's/^/      /'
    echo
    scontrol show job "$dep_job" 2>&1 | grep -o 'JobState=.*' | sed 's/^/      scontrol on the dependent: /'
fi
echo "   ox history of the graph run three times:"
(cd "$GRAPH" && "$OX" history 2>&1) | sed 's/^/      /'

# =================================================================================
# The time limit, read at last.
# =================================================================================
say "time limit: the job that asked for one minute"
if [ -z "${TIMEOUT_JOB:-}" ]; then
    ko time-limit-reported-failed "the job was never submitted: $(tail -3 "$TIMEOUT_DIR/run.log" | tr '\n' ' ')"
else
    until_true 240 is_over "$TIMEOUT_JOB" || echo "   it had not ended after 240 s"
    timeout_state=$(state_of "$TIMEOUT_JOB" || echo unknown)
    json=$(status_json "$TIMEOUT_DIR")
    ox_says=$(jqr "$json" '[.units[]? | select((.submission_id // "" | tostring) == "'"$TIMEOUT_JOB"'")][0].state // empty')
    case "$timeout_state" in
        TIMEOUT*)
            if [ "$ox_says" = failed ]; then
                ok time-limit-reported-failed
            else
                ko time-limit-reported-failed \
                    "SLURM says TIMEOUT, ox status says '${ox_says:-nothing}'"
            fi
            ;;
        *) ko time-limit-reported-failed "accounting says '$timeout_state', expected TIMEOUT" ;;
    esac
fi

# =================================================================================
# What the controller has forgotten. ox has not read this graph since it was
# submitted, as when one comes back the next day.
# =================================================================================
say "forgotten: accounting is all that is left of a failed job and its dependent"
if [ -z "$late_boom" ] || [ -z "$late_dep" ]; then
    ko reads-what-slurm-forgot "the graph was never submitted: $(tail -3 "$LATE/run.log" | tr '\n' ' ')"
elif ! until_true 300 forgotten "$late_boom" || ! until_true 120 forgotten "$late_dep"; then
    ko reads-what-slurm-forgot "the controller still has jobs $late_boom and $late_dep"
else
    says=$(units_say "$LATE")
    sums=$(history_sums "$LATE")
    if [ "$says" = "after_boom=cancelled boom=failed" ] && [ "$sums" = "0 1 0" ]; then
        ok reads-what-slurm-forgot
    else
        ko reads-what-slurm-forgot \
            "ox status says '$says', ox history '$sums' (succeeded, failed, runs left open)"
    fi
fi

# =================================================================================
# A mixed run: one rule on the submitting host, the rest with SLURM. Such a run
# is driven by the scheduler and `ox` stays alive for it, so killing `ox` is
# what shows whether the number `sbatch` answered was recorded (#85).
# =================================================================================
say "mixed run: killed and taken over, and one job cancelled by name"

# A killed `ox` keeps its claim on the rows until its lease ends, and until
# then no other command settles the job it was waiting for. Five seconds, so
# that the steps below read a settled job rather than wait out the default.
export OX_SESSION_LEASE_SECS=5

# `prep` runs here and writes what the SLURM rules read. The SLURM rules sleep,
# so `ox` can be killed while its job is still queued or has just started —
# which of the two depends on how busy the cluster is, and both are asserted
# below. `tail` runs here as well, after `train`: a run that still has it to do
# when `prep` is done is a mixed run again.
mixed_project() {
    project "$1"
    # Still inside [executor.slurm]: the default 30 s would make every step of
    # this section wait for it.
    echo 'poll_interval = 5' >> "$1/Oxymakefile.toml"
    cat >> "$1/Oxymakefile.toml" <<TOML

[rule.prep]
output = ["prep.txt"]
executor = "local"
shell = "echo prepared > prep.txt"

[rule.train]
input = ["prep.txt"]
output = ["train.txt"]
resources = { cpus = 1, mem_mb = 256, time = "0:10:00" }
shell = "sleep 20 && cat prep.txt > train.txt"

[rule.eval]
input = ["prep.txt"]
output = ["eval.txt"]
resources = { cpus = 1, mem_mb = 256, time = "0:10:00" }
shell = "sleep 20 && cat prep.txt > eval.txt"

[rule.tail]
input = ["train.txt"]
output = ["tail.txt"]
executor = "local"
shell = "cat train.txt > tail.txt"
TOML
}

# Start a mixed run, wait until `ox` has recorded `$3` submission(s), then
# SIGKILL it by the pid this shell started — never by name. `exec` makes that
# pid `ox`'s own: killing a subshell around it would leave the run alive.
kill_mixed_run() {
    local dir=$1 target=$2 wanted=$3 pid
    (cd "$dir" && exec "$OX" run "$target" --executor slurm > "run-$4.log" 2>&1) &
    pid=$!
    until_true 180 recorded_submissions "$dir" "$wanted" || true
    kill -KILL "$pid" 2> /dev/null
    wait "$pid" 2> /dev/null
}
# Whether `ox` reports rule $2 of project $1 as completed, which it can only
# do once the lease of the killed run has passed and a later run has settled
# the job.
ox_completed() {
    case " $(units_say "$1") " in
        *" $2=completed "*) return 0 ;;
        *) return 1 ;;
    esac
}
# How many submission ids `ox status` shows for the project.
recorded_submissions() {
    [ "$(jqr "$(status_json "$1")" '[.units[]? | select(.submission_id != null)] | length')" \
        -ge "$2" ] 2> /dev/null
}
submission_for() { jqr "$(status_json "$1")" '[.units[]? | select(.rule == "'"$2"'") | .submission_id] | first // empty'; }

# --- killed while the job is pending ---------------------------------------------
MIXKILL=$WORK/mixed-killed
mixed_project "$MIXKILL"
mix_before=$(next_id)
kill_mixed_run "$MIXKILL" train.txt 1 un
mix_sub=$(submission_for "$MIXKILL" train)
echo "   job ${mix_sub:-none} was $(state_of "${mix_sub:-}" || echo unreadable) when ox was killed"
if [ -z "$mix_sub" ]; then
    ko mixed-killed-records-its-job \
        "ox recorded no submission: $(tail -3 "$MIXKILL/run-un.log" | tr '\n' ' ')"
    ko mixed-killed-submits-once "ox recorded no submission"
    ko mixed-killed-caches-its-output "ox recorded no submission"
else
    ok mixed-killed-records-its-job
    # The same command again: it takes the job over, waits for its end and
    # caches what it computed. One submission in accounting, not two.
    (cd "$MIXKILL" && "$OX" run train.txt --executor slurm > run-deux.log 2>&1) || true
    until_true 300 is_over "$mix_sub" || echo "   job $mix_sub had not ended after 300 s"
    mix_jobs=$(jobs_since "$mix_before")
    if [ "$mix_jobs" = 1 ]; then
        ok mixed-killed-submits-once
    else
        ko mixed-killed-submits-once \
            "$mix_jobs job(s) in accounting since the kill, expected 1"
    fi
    until_true 120 ox_completed "$MIXKILL" train ||
        echo "   ox did not report train completed after 120 s"
    mix_says=$(units_say "$MIXKILL")
    if [ -s "$MIXKILL/train.txt" ] && [ "${mix_says#*train=completed}" != "$mix_says" ]; then
        ok mixed-killed-caches-its-output
    else
        ko mixed-killed-caches-its-output \
            "train.txt is $(wc -c < "$MIXKILL/train.txt" 2> /dev/null || echo absent) byte(s), ox status says '$mix_says'"
    fi
fi

# --- killed while the job runs ---------------------------------------------------
# `tail` makes the second run a mixed one too, so it is the scheduler that takes
# the job over here; above, it was the submission of a whole graph.
MIXRUN=$WORK/mixed-killed-running
mixed_project "$MIXRUN"
mixrun_before=$(next_id)
(cd "$MIXRUN" && exec "$OX" run tail.txt --executor slurm > run-un.log 2>&1) &
mixrun_pid=$!
until_true 180 recorded_submissions "$MIXRUN" 1 || true
mixrun_sub=$(submission_for "$MIXRUN" train)
if [ -z "$mixrun_sub" ]; then
    kill -KILL "$mixrun_pid" 2> /dev/null
    wait "$mixrun_pid" 2> /dev/null
    ko mixed-killed-running-submits-once \
        "ox recorded no submission: $(tail -3 "$MIXRUN/run-un.log" | tr '\n' ' ')"
else
    until_true 180 slurm_reached "$mixrun_sub" 1 ||
        echo "   job $mixrun_sub was not running after 180 s"
    kill -KILL "$mixrun_pid" 2> /dev/null
    wait "$mixrun_pid" 2> /dev/null
    (cd "$MIXRUN" && "$OX" run tail.txt --executor slurm > run-deux.log 2>&1) || true
    until_true 300 is_over "$mixrun_sub" || echo "   job $mixrun_sub had not ended after 300 s"
    until_true 120 ox_completed "$MIXRUN" train ||
        echo "   ox did not report train completed after 120 s"
    mixrun_jobs=$(jobs_since "$mixrun_before")
    mixrun_says=$(units_say "$MIXRUN")
    if [ "$mixrun_jobs" = 1 ] && [ -s "$MIXRUN/tail.txt" ] &&
        [ "${mixrun_says#*train=completed}" != "$mixrun_says" ]; then
        ok mixed-killed-running-submits-once
    else
        ko mixed-killed-running-submits-once \
            "$mixrun_jobs job(s) since the kill, ox status says '$mixrun_says': $(tail -3 "$MIXRUN/run-deux.log" | tr '\n' ' ')"
    fi
fi

# --- one job of a living mixed run cancelled by name -----------------------------
# `ox` is alive here: `ox cancel train` must reach SLURM, leave the `ox`
# process alone, and let `eval` finish.
MIXCANCEL=$WORK/mixed-cancel
mixed_project "$MIXCANCEL"
(cd "$MIXCANCEL" && exec "$OX" run train.txt eval.txt --executor slurm -j 4 > run.log 2>&1) &
mixcancel_pid=$!
until_true 180 recorded_submissions "$MIXCANCEL" 2 || true
mixcancel_train=$(submission_for "$MIXCANCEL" train)
mixcancel_eval=$(submission_for "$MIXCANCEL" eval)
if [ -z "$mixcancel_train" ] || [ -z "$mixcancel_eval" ]; then
    kill -KILL "$mixcancel_pid" 2> /dev/null
    wait "$mixcancel_pid" 2> /dev/null
    ko mixed-cancel-one-job \
        "ox recorded $(recorded_submissions "$MIXCANCEL" 2 && echo 2 || echo "fewer than 2") submissions: $(tail -3 "$MIXCANCEL/run.log" | tr '\n' ' ')"
else
    (cd "$MIXCANCEL" && "$OX" cancel train > cancel.log 2>&1) || true
    until_true 180 is_cancelled "$mixcancel_train" ||
        echo "   job $mixcancel_train was not cancelled after 180 s"
    # The run goes on and ends on its own: a cancelled job is not a signal to
    # the process. A kill here would hide exactly what the step asserts.
    until_true 300 ended_on_its_own "$mixcancel_pid" ||
        kill -KILL "$mixcancel_pid" 2> /dev/null
    wait "$mixcancel_pid" 2> /dev/null
    mixcancel_says=$(units_say "$MIXCANCEL")
    if is_cancelled "$mixcancel_train" && [ -s "$MIXCANCEL/eval.txt" ] &&
        [ "${mixcancel_says#*eval=completed}" != "$mixcancel_says" ]; then
        ok mixed-cancel-one-job
    else
        ko mixed-cancel-one-job \
            "train is $(state_of "$mixcancel_train" || echo unknown), ox status says '$mixcancel_says'"
    fi
fi
(cd "$MIXCANCEL" && "$OX" cancel --all > cancel-all.log 2>&1) || true
until_true 180 queue_empty || echo "   the queue was not empty after 180 s"
unset OX_SESSION_LEASE_SECS

# =================================================================================
say "report"
cat "$REPORT"
failed=$(grep -c '^FAIL ' "$REPORT" || true)
passed=$(grep -c '^PASS ' "$REPORT" || true)
skipped=$(grep -c '^SKIP ' "$REPORT" || true)
printf '\n%s passed, %s failed, %s skipped, work in %s\n' \
    "$passed" "$failed" "$skipped" "$WORK"
[ "$failed" -eq 0 ]
