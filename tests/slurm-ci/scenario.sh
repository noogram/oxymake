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
# The job whose name starts with ox_$2_, among the ids submitted since $1.
job_named() {
    local since=$1 rule=$2 id
    for id in $(added "$since"); do
        case "$(field_of "$id" JobName %j)" in
            "ox_${rule}_"*) printf '%s' "$id" && return 0 ;;
        esac
    done
    return 1
}
# The controller has dropped the job. squeue names the id it does not find: any
# other failure of squeue proves nothing.
forgotten() { squeue -h -t all -j "$1" 2>&1 | grep -q 'Invalid job id'; }
queue_empty() { [ "$(squeue -h -u "$(id -un)" -o '%i' 2> /dev/null | wc -l)" -eq 0 ]; }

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
graph_jobs=$(added "$before_graph")
graph_count=$(printf '%s\n' "$graph_jobs" | grep -c . || true)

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
again=$(added "$before_second" | grep -c . || true)
if [ "$graph_count" -ne 5 ]; then
    ko no-second-submission "the graph was never submitted, so there was nothing SLURM could still have"
elif [ "$in_flight" -eq 0 ]; then
    ko no-second-submission "no job of the graph was still in flight when ox run was called again"
elif [ "$again" -eq 0 ]; then
    ok no-second-submission
else
    ko no-second-submission "SLURM received $again more job(s): $(added "$before_second" | tr '\n' ' ')"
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
third=$(added "$before_third" | grep -c . || true)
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
cancel_jobs=$(added "$before_cancel")
cancel_count=$(printf '%s\n' "$cancel_jobs" | grep -c . || true)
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
    until_true 120 is_over "$queued_sub" || true
    if is_state "$running_sub" CANCELLED; then
        ok cancel-a-running-job
    else
        ko cancel-a-running-job \
            "accounting says '$(state_of "$running_sub" || echo unknown)' for the running job $running_sub (ox cancel exited $cancel_rc: $(tail -2 "$CANCEL/cancel.log" | tr '\n' ' '))"
    fi
    if is_state "$queued_sub" CANCELLED; then
        ok cancel-a-queued-job
    else
        ko cancel-a-queued-job \
            "accounting says '$(state_of "$queued_sub" || echo unknown)' for the queued job $queued_sub"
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

say "resume: a job of one minute that needs two executions, and its dependent"
# The program finishes nothing on its first execution: it waits for the notice,
# writes a checkpoint and exits 0 without its declared output. `resume` is what
# decides there, so SLURM runs the job again; the second execution finds the
# checkpoint and writes the output at once.
RESDIR=$WORK/resume
project "$RESDIR"
cat > "$RESDIR/step.py" <<'PY'
import os, signal, sys, time

attempt = int(os.environ.get('OX_ATTEMPT', '0'))
open('attempts.txt', 'a').write('%d\n' % attempt)
if os.path.exists('state.txt'):
    open(sys.argv[1], 'w').write('done at attempt %d\n' % attempt)
    sys.exit(0)

seen = 0


def got(*_):
    global seen
    seen = 1


signal.signal(signal.SIGUSR1, got)
end = time.time() + 120
while time.time() < end and not seen:
    time.sleep(0.2)
open('state.txt', 'w').write('checkpoint\n')
sys.exit(0)
PY
cat >> "$RESDIR/Oxymakefile.toml" <<'TOML'
[rule.long]
output = ["done.txt"]
resources = { cpus = 1, mem_mb = 256, time = "0:02:00" }
resume = { attempts = 3, notice = "30s" }
shell = """
cd . && python3 step.py {output}
"""

[rule.after]
input = ["done.txt"]
output = ["after.txt"]
shell = "cp {input} {output}"
TOML
# A program that saves what it has when told and keeps working until SLURM
# stops it at the limit: the case a checkpointing trainer is in.
working_program() {
    cat > "$1/work.py" <<'PY'
import os, signal, sys, time

attempt = int(os.environ.get('OX_ATTEMPT', '0'))
open('attempts.txt', 'a').write('%d\n' % attempt)
if os.path.exists('state.txt'):
    open(sys.argv[1], 'w').write('done at attempt %d\n' % attempt)
    sys.exit(0)


def got(*_):
    open('state.txt', 'w').write('checkpoint\n')


signal.signal(signal.SIGUSR1, got)
while True:
    time.sleep(1)
PY
}

cat >> "$RESDIR/Oxymakefile.toml" <<'TOML'

[rule.keeps]
output = ["kept.txt"]
resources = { cpus = 1, mem_mb = 256, time = "0:02:00" }
resume = { attempts = 3, notice = "30s" }
shell = """
cd . && python3 work.py {output}
"""

[rule.kept_after]
input = ["kept.txt"]
output = ["kept-after.txt"]
shell = "cp {input} {output}"
TOML
working_program "$RESDIR"

# `ox cancel` is a project-wide gesture, so the cancelled job has a project of
# its own, submitted at the same time as the others.
CANDIR=$WORK/resume-cancel
project "$CANDIR"
working_program "$CANDIR"
cat >> "$CANDIR/Oxymakefile.toml" <<'TOML'
[rule.stopped]
output = ["stopped.txt"]
resources = { cpus = 1, mem_mb = 256, time = "0:02:00" }
resume = { attempts = 3, notice = "30s" }
shell = """
cd . && python3 work.py {output}
"""
TOML

res_before=$(next_id)
(cd "$RESDIR" && "$OX" run --executor slurm > run.log 2>&1)
can_before=$(next_id)
(cd "$CANDIR" && "$OX" run --executor slurm > run.log 2>&1)
res_job=$(job_named "$res_before" long || true)
res_dep=$(job_named "$res_before" after || true)
keeps_job=$(job_named "$res_before" keeps || true)
keeps_dep=$(job_named "$res_before" kept_after || true)
can_job=$(job_named "$can_before" stopped || true)

if [ -z "$res_job" ]; then
    for name in resume-two-executions resume-one-job resume-dependent-ran; do
        ko "$name" "nothing was submitted: $(tail -3 "$RESDIR/run.log" | tr '\n' ' ')"
    done
else
    # Two executions of up to a minute, plus the queue: 600 s is generous.
    until_true 600 is_over "$res_job" || echo "   job $res_job had not ended after 600 s"
    [ -n "$res_dep" ] && { until_true 300 is_over "$res_dep" || true; }
    attempts=$(tr -d ' \n' < "$RESDIR/attempts.txt" 2> /dev/null || true)
    case "$attempts" in
        12) ok resume-two-executions ;;
        *) ko resume-two-executions "the program recorded attempts '${attempts:-none}', not '12' (state $(state_of "$res_job" || echo unknown))" ;;
    esac
    # One submission, however many executions it took.
    submitted=0
    for id in $(added "$res_before"); do
        case "$(field_of "$id" JobName %j)" in
            ox_long_*) submitted=$((submitted + 1)) ;;
        esac
    done
    if [ "$submitted" = 1 ]; then
        ok resume-one-job
    else
        ko resume-one-job "the rule was submitted $submitted times"
    fi
    # The hours of a resumed job are the hours of all its executions: ox must
    # agree with the sum of the `sacct --duplicates` rows, not with the last
    # one alone (#72).
    raw_sum=$(sacct -X -n -P --duplicates -j "$res_job" -o CPUTimeRAW 2> /dev/null \
        | awk '{ total += $1 } END { print total + 0 }')
    rows=$(sacct -X -n -P --duplicates -j "$res_job" -o JobID 2> /dev/null | wc -l | tr -d ' ')
    got=$(cpu_hours_of "$RESDIR" "$(jqr "$(cd "$RESDIR" && "$OX" status --json --units)" \
        '.units[]? | select(.rule == "long") | .job_id' | head -1)")
    if [ "$rows" -lt 2 ]; then
        ko resume-hours-add-up "accounting holds $rows row(s) for job $res_job, not several"
    elif [ -z "$got" ] || [ -z "$raw_sum" ]; then
        ko resume-hours-add-up "ox says '$got' CPU hours, accounting '$raw_sum'"
    elif awk -v raw="$raw_sum" -v got="$got" \
        'BEGIN { d = got * 3600 - raw; exit !(d < 1 && d > -1) }'; then
        ok resume-hours-add-up
    else
        ko resume-hours-add-up "ox says $got CPU hours for the resumed job, the $rows rows of accounting sum to $raw_sum"
    fi
    if [ -s "$RESDIR/after.txt" ]; then
        ok resume-dependent-ran
    else
        ko resume-dependent-ran "the dependent produced nothing (job ${res_dep:-none}, state $(state_of "${res_dep:-0}" || echo unknown))"
    fi
fi

# A program stopped at the limit, which keeps what it saved and is resumed.
if [ -z "$keeps_job" ]; then
    for name in resume-stopped-two-executions resume-stopped-one-job resume-stopped-dependent-ran; do
        ko "$name" "nothing was submitted: $(tail -3 "$RESDIR/run.log" | tr '\n' ' ')"
    done
else
    until_true 600 is_over "$keeps_job" || echo "   job $keeps_job had not ended after 600 s"
    [ -n "$keeps_dep" ] && { until_true 300 is_over "$keeps_dep" || true; }
    kept=$(tr -d ' \n' < "$RESDIR/attempts.txt" 2> /dev/null || true)
    case "$kept" in
        12) ok resume-stopped-two-executions ;;
        *) ko resume-stopped-two-executions "the program recorded attempts '${kept:-none}', not '12' (state $(state_of "$keeps_job" || echo unknown))" ;;
    esac
    stopped_ids=0
    for id in $(added "$res_before"); do
        case "$(field_of "$id" JobName %j)" in
            ox_keeps_*) stopped_ids=$((stopped_ids + 1)) ;;
        esac
    done
    if [ "$stopped_ids" = 1 ]; then
        ok resume-stopped-one-job
    else
        ko resume-stopped-one-job "the rule was submitted $stopped_ids times"
    fi
    if [ -s "$RESDIR/kept-after.txt" ]; then
        ok resume-stopped-dependent-ran
    else
        ko resume-stopped-dependent-ran "the dependent produced nothing (job ${keeps_dep:-none}, state $(state_of "${keeps_dep:-0}" || echo unknown))"
    fi
fi

# A job cancelled once its program has been told stays cancelled: the script
# must not undo `ox cancel` by asking for another execution.
say "resume: a job cancelled after the notice is not resumed"
if [ -z "$can_job" ]; then
    ko resume-cancelled-stays-cancelled "nothing was submitted: $(tail -3 "$CANDIR/run.log" | tr '\n' ' ')"
    ko resume-cancelled-one-execution "nothing was submitted"
elif until_true 420 test -s "$CANDIR/state.txt"; then
    (cd "$CANDIR" && "$OX" cancel > cancel.log 2>&1) || true
    # A requeued job starts about two minutes later: look again after that.
    sleep 180
    if is_state "$can_job" CANCELLED; then
        ok resume-cancelled-stays-cancelled
    else
        ko resume-cancelled-stays-cancelled "the job is $(state_of "$can_job" || echo unknown)"
    fi
    runs=$(tr -d ' \n' < "$CANDIR/attempts.txt" 2> /dev/null || true)
    case "$runs" in
        1) ok resume-cancelled-one-execution ;;
        *) ko resume-cancelled-one-execution "the program recorded attempts '${runs:-none}', not '1'" ;;
    esac
else
    ko resume-cancelled-stays-cancelled "the program was never told (state $(state_of "$can_job" || echo unknown))"
    ko resume-cancelled-one-execution "the program was never told"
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
    echo "   sacct Start and End with SLURM_TIME_FORMAT=%s for a job cancelled before it started:"
    SLURM_TIME_FORMAT=%s sacct -X -n -P -j "$queued_sub" -o JobIDRaw,State,Start,End 2>&1 | sed 's/^/      /'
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
say "report"
cat "$REPORT"
failed=$(grep -c '^FAIL ' "$REPORT" || true)
passed=$(grep -c '^PASS ' "$REPORT" || true)
skipped=$(grep -c '^SKIP ' "$REPORT" || true)
printf '\n%s passed, %s failed, %s skipped, work in %s\n' \
    "$passed" "$failed" "$skipped" "$WORK"
[ "$failed" -eq 0 ]
