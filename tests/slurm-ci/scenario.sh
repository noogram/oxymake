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
SUITE_START=$(date '+%Y-%m-%dT%H:%M:%S')
export SLURM_TIME_FORMAT=%s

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

# Every job id accounting knows about since the suite started.
ids() { sacct -X -n -P -o JobIDRaw -S "$SUITE_START" 2> /dev/null | sort -u; }
# The ids that appeared since the snapshot in $1.
added() { comm -13 "$1" <(ids); }

# The state of one job. Prints nothing and fails when the id is empty or
# unknown, so that a step cannot pass on a job that does not exist.
state_of() {
    [ -n "${1:-}" ] || return 1
    local state
    state=$(sacct -X -n -P -j "$1" -o State 2> /dev/null | head -1)
    [ -n "$state" ] || return 1
    printf '%s' "$state"
}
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
# The job of $2 whose name starts with ox_<rule>_, among the ids $1 added.
job_named() {
    local snapshot=$1 rule=$2 id
    for id in $(added "$snapshot"); do
        case "$(sacct -X -n -P -j "$id" -o JobName | head -1)" in
            "ox_${rule}_"*) printf '%s' "$id" && return 0 ;;
        esac
    done
    return 1
}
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

# How far along a state is, so that ox may be behind SLURM but never ahead.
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
ox_state_for() {
    case "$1" in
        COMPLETED*) echo completed ;;
        FAILED* | TIMEOUT* | OUT_OF_MEMORY* | NODE_FAIL* | BOOT_FAIL*) echo failed ;;
        CANCELLED* | PREEMPTED* | REVOKED*) echo cancelled ;;
        *) echo '' ;;
    esac
}

project() {
    local dir=$1 rest=${2:-no}
    mkdir -p "$dir"
    {
        echo 'ox_version = "0.1"'
        echo
        echo '[executor.slurm]'
        echo "partition = \"$PARTITION\""
        echo "account = \"$ACCOUNT\""
        echo "staging_dir = \"$dir/.oxymake/runs\""
        echo "extra_flags = [\"--constraint=$FEATURE\"]"
        if [ "$rest" = rest ]; then
            echo "api_url = \"$REST_URL\""
            echo 'token_cmd = "scontrol token lifespan=3600"'
        fi
        echo
    } > "$dir/Oxymakefile.toml"
}

# =================================================================================
# The job that exceeds its time limit is submitted first and read last: one
# minute is the shortest limit SLURM enforces.
# =================================================================================
say "time limit: submit a job that asks for one minute and sleeps for three"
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
before_timeout=$WORK/ids-timeout
ids > "$before_timeout"
(cd "$TIMEOUT_DIR" && "$OX" run slow.txt --executor slurm > run.log 2>&1)
TIMEOUT_JOB=$(job_named "$before_timeout" slow || true)
echo "   job ${TIMEOUT_JOB:-none submitted}"

# =================================================================================
# 1. A graph submitted without --follow, read back after ox has gone.
# =================================================================================
say "detached submission: ox ends, ox status still reads SLURM"
GRAPH=$WORK/graph
project "$GRAPH"
cat >> "$GRAPH/Oxymakefile.toml" <<'TOML'
[config]
samples = ["a", "b", "c", "d"]

[rule.gen]
output = ["data/{sample}.csv"]
wildcard_constraints = { sample = "a|b|c|d" }
resources = { cpus = 1, mem_mb = 128, time = "0:05:00" }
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
before_graph=$WORK/ids-graph
ids > "$before_graph"
(cd "$GRAPH" && "$OX" run sum.txt --executor slurm > run.log 2>&1)
graph_rc=$?
graph_jobs=$(added "$before_graph")
graph_count=$(printf '%s\n' "$graph_jobs" | grep -c . || true)
GRAPH_RUN=$(jqr "$(status_json "$GRAPH")" '.run_id // empty')

if [ "$graph_rc" -ne 0 ] || [ "$graph_count" -ne 5 ]; then
    ko detached-submission \
        "ox run exited $graph_rc and put $graph_count job(s) in accounting, expected 0 and the 5 of the graph: $(tail -3 "$GRAPH/run.log" | tr '\n' ' ')"
    ko status-agrees-with-slurm "nothing was submitted to read back"
else
    ok detached-submission
    # No ox process is left: what follows comes from SLURM through ox status.
    seen=''
    disagreement=''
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
            slurm=$(state_of "$sub") || {
                disagreement="accounting does not know submission $sub"
                break
            }
            if [ "$(rank_ox "$st")" -gt "$(rank_slurm "$slurm")" ]; then
                disagreement="ox says '$st' for submission $sub while SLURM says '$slurm'"
                break
            fi
            if [ "$(rank_ox "$st")" -eq 2 ] && [ "$(rank_slurm "$slurm")" -eq 2 ] &&
                [ "$st" != "$(ox_state_for "$slurm")" ]; then
                disagreement="ox says '$st' for submission $sub, SLURM '$slurm'"
                break
            fi
        done <<< "$pairs"
        [ -n "$disagreement" ] && break
        seen=$(printf '%s\n%s' "$seen" "$(jqr "$json" '.units[]?.state')" | sort -u | grep -v '^$' | tr '\n' ' ')
        case "$seen" in
            *pending*)
                case "$seen" in
                    *running*)
                        case "$seen" in *completed*) break ;; esac
                        ;;
                esac
                ;;
        esac
        sleep 3
    done
    if [ -n "$disagreement" ]; then
        ko status-agrees-with-slurm "$disagreement"
    else
        case "$seen" in
            *pending*running*completed* | *completed*pending*running* | *pending*completed*running* | *completed*running*pending* | *running*completed*pending* | *running*pending*completed*)
                ok status-agrees-with-slurm
                ;;
            *) ko status-agrees-with-slurm \
                "ox status never showed a pending, a running and a completed job together; it showed: $seen" ;;
        esac
    fi
fi

# =================================================================================
# 2. A second ox run while SLURM still has the jobs.
# =================================================================================
say "no second submission: ox run again while a job of the graph is in flight"
in_flight=$(squeue -h -u "$(id -un)" -o '%i' 2> /dev/null | wc -l | tr -d ' ')
before_second=$WORK/ids-second
ids > "$before_second"
(cd "$GRAPH" && "$OX" run sum.txt --executor slurm > run2.log 2>&1)
again=$(added "$before_second" | grep -c . || true)
if [ "$graph_count" -ne 5 ]; then
    ko no-second-submission "the graph was never submitted, so there was nothing SLURM could still have"
elif [ "$in_flight" -eq 0 ]; then
    ko no-second-submission "no job of the graph was still in flight when ox run was called again"
elif [ "$again" -eq 0 ]; then
    ok no-second-submission
else
    ko no-second-submission "accounting gained $again job(s): $(added "$before_second" | tr '\n' ' ')"
fi

# =================================================================================
# 3. After the end: cached, nothing submitted, the run closed with true counts.
# =================================================================================
say "cache and closure: everything cached once SLURM has finished"
until_true 420 queue_empty || echo "   the graph was still in flight after 420 s"
before_third=$WORK/ids-third
ids > "$before_third"
(cd "$GRAPH" && "$OX" run sum.txt --executor slurm > run3.log 2>&1)
third_rc=$?
third=$(added "$before_third" | grep -c . || true)
json=$(status_json "$GRAPH")
cached=$(jqr "$json" '.jobs.cached // 0')
total=$(jqr "$json" '.jobs.total // 0')
if [ "$graph_count" -ne 5 ]; then
    ko cache-after-end "the graph was never submitted"
elif [ "$third" -ne 0 ]; then
    ko cache-after-end "accounting gained $third job(s) on a graph SLURM had finished"
elif [ "$third_rc" -ne 0 ]; then
    ko cache-after-end "ox run exited $third_rc: $(tail -3 "$GRAPH/run3.log" | tr '\n' ' ')"
elif [ "${cached:-0}" -ne "${total:-0}" ] || [ "${total:-0}" -eq 0 ]; then
    ko cache-after-end "ox status reports $cached of $total units cached"
else
    ok cache-after-end
fi

run_json=$(cd "$GRAPH" && "$OX" history --json 2> /dev/null |
    grep -F "\"run_id\":\"${GRAPH_RUN:-none}\"" | head -1)
[ -n "$run_json" ] || run_json=$(cd "$GRAPH" && "$OX" history --json 2> /dev/null | head -1)
closed=$(jqr "$run_json" '.completed_at // empty')
succeeded=$(jqr "$run_json" '.succeeded // -1')
hist_failed=$(jqr "$run_json" '.failed // -1')
hist_total=$(jqr "$run_json" '.total_jobs // -1')
if [ -z "$run_json" ]; then
    ko run-closed-in-history "ox history --json printed nothing"
elif [ -z "$closed" ]; then
    ko run-closed-in-history "the run has no completed_at: $run_json"
elif [ "$succeeded" != 5 ] || [ "$hist_failed" != 0 ] || [ "$hist_total" != 5 ]; then
    ko run-closed-in-history \
        "history says total=$hist_total succeeded=$succeeded failed=$hist_failed, expected 5/5/0"
else
    ok run-closed-in-history
fi

# The node of each unit, against the node accounting reports for its submission.
node_problem=''
checked=0
for pair in $(jqr "$json" '.units[]? | select(.submission_id != null) | "\(.submission_id):\(.node // "")"'); do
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
    ko node-recorded "no unit of the run carries a submission id"
elif [ -n "$node_problem" ]; then
    ko node-recorded "$node_problem"
else
    ok node-recorded
fi

# =================================================================================
# 4. A failing job and its dependents.
# =================================================================================
say "failure: SLURM cancels the dependents, ox shows the output, ox run resubmits both"
FAIL=$WORK/fail
project "$FAIL"
cat >> "$FAIL/Oxymakefile.toml" <<'TOML'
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
before_fail=$WORK/ids-fail
ids > "$before_fail"
(cd "$FAIL" && "$OX" run after.txt --executor slurm > run.log 2>&1)
boom_job=$(job_named "$before_fail" boom || true)
dep_job=$(job_named "$before_fail" after_boom || true)
until_true 180 queue_empty || echo "   the failing graph was still in flight after 180 s"
(cd "$FAIL" && "$OX" status > status.log 2>&1)

if [ -z "$boom_job" ]; then
    ko failed-job-reported "the failing job was never submitted: $(tail -3 "$FAIL/run.log" | tr '\n' ' ')"
elif is_state "$boom_job" FAILED; then
    ok failed-job-reported
else
    ko failed-job-reported "accounting says '$(state_of "$boom_job" || echo unknown)' for job $boom_job"
fi
if [ -z "$dep_job" ]; then
    ko dependent-cancelled-by-slurm "the dependent was never submitted"
elif is_state "$dep_job" CANCELLED; then
    ok dependent-cancelled-by-slurm
else
    ko dependent-cancelled-by-slurm "accounting says '$(state_of "$dep_job" || echo unknown)' for job $dep_job"
fi
if [ -z "$boom_job" ]; then
    ko logs-show-the-output "no failing job to read the log of"
elif (cd "$FAIL" && "$OX" logs --rule boom 2>&1) |
    grep -q 'the job said this before it failed'; then
    ok logs-show-the-output
else
    ko logs-show-the-output "ox logs --rule boom does not show what the failing job printed"
fi
before_retry=$WORK/ids-retry
ids > "$before_retry"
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
before_cancel=$WORK/ids-cancel
ids > "$before_cancel"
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
# 7. The same work through slurmrestd.
# =================================================================================
say "slurmrestd: submission, completion, cache, and a dependent of a failing job"
rest_names="rest-submits rest-job-completes rest-dependent-cancelled rest-cache-on-the-second-run"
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
    before_rest=$WORK/ids-rest
    ids > "$before_rest"
    # The token goes to ox alone: exported, it would send every later sacct and
    # squeue of this script through JWT as well.
    (cd "$REST" && "$OX" run rafter.txt --executor slurm --slurm-api "$REST_URL" > run.log 2>&1)
    rest_rc=$?
    rest_count=$(added "$before_rest" | grep -c . || true)
    if [ "$rest_count" -ge 1 ]; then
        ok rest-submits
    else
        ko rest-submits \
            "nothing reached accounting through $REST_URL (ox run exited $rest_rc): $(tail -3 "$REST/run.log" | tr '\n' ' ')"
    fi
    until_true 300 queue_empty || echo "   the REST graph was still in flight after 300 s"
    rbase_job=$(job_named "$before_rest" rbase || true)
    rafter_job=$(job_named "$before_rest" rafter || true)
    if [ -z "$rbase_job" ]; then
        ko rest-job-completes "no job of the REST graph reached accounting"
    elif is_state "$rbase_job" COMPLETED; then
        ok rest-job-completes
    else
        ko rest-job-completes "accounting says '$(state_of "$rbase_job" || echo unknown)' for job $rbase_job"
    fi
    if [ -z "$rafter_job" ]; then
        ko rest-dependent-cancelled "the dependent of the failing REST job was never submitted"
    elif is_state "$rafter_job" CANCELLED; then
        ok rest-dependent-cancelled
    else
        ko rest-dependent-cancelled \
            "accounting says '$(state_of "$rafter_job" || echo unknown)' for the dependent of the failing REST job; KILL_INVALID_DEPENDENCY should have cancelled it"
    fi
    before_rest2=$WORK/ids-rest2
    ids > "$before_rest2"
    (cd "$REST" && "$OX" run rbase.txt --executor slurm --slurm-api "$REST_URL" > run2.log 2>&1)
    rest_again=$(added "$before_rest2" | grep -c . || true)
    if [ -z "$rbase_job" ]; then
        ko rest-cache-on-the-second-run "nothing had been submitted through slurmrestd"
    elif [ "$rest_again" -eq 0 ]; then
        ok rest-cache-on-the-second-run
    else
        ko rest-cache-on-the-second-run \
            "accounting gained $rest_again job(s) for work slurmrestd had already finished"
    fi
    # Known defect #70: a REST submission carries none of the rule's resources.
    # Printed once against a real server, never asserted on.
    if [ -n "$rbase_job" ]; then
        echo "   #70 — the rule asked for 2 CPUs, 512 MB and 4 minutes; sacct reports:"
        sacct -X -n -P -j "$rbase_job" -o JobIDRaw,AllocCPUS,ReqCPUS,ReqMem,Timelimit | sed 's/^/      /'
    fi
    echo "   what slurmrestd answers for a job ox asks about:"
    (cd "$REST" && "$OX" status --json 2> /dev/null | head -c 400)
    echo
fi

# =================================================================================
# 8. What this SLURM prints where the code assumes a shape.
# =================================================================================
say "observations the code depends on"
finished=${rbase_job:-$boom_job}
if [ -n "${finished:-}" ]; then
    echo "   squeue -h -t all -j $finished -o '%i|%T' for a finished job:"
    squeue -h -t all -j "$finished" -o '%i|%T' 2>&1 | sed 's/^/      /'
fi
if [ -n "${queued_sub:-}" ]; then
    echo "   sacct Start and End with SLURM_TIME_FORMAT=%s for a job cancelled before it started:"
    sacct -X -n -P -j "$queued_sub" -o JobIDRaw,State,Start,End 2>&1 | sed 's/^/      /'
fi
if [ -n "${boom_job:-}" ] && [ -n "${dep_job:-}" ]; then
    echo "   sacct State for the failing job and its cancelled dependent:"
    sacct -X -n -P -j "$boom_job,$dep_job" -o JobIDRaw,State,ExitCode 2>&1 | sed 's/^/      /'
fi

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
    ox_says=$(jqr "$json" '[.units[]? | select(.submission_id == '"$TIMEOUT_JOB"')][0].state // empty')
    [ -n "$ox_says" ] || ox_says=$(jqr "$json" '.units[0].state // empty')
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
say "report"
cat "$REPORT"
failed=$(grep -c '^FAIL ' "$REPORT" || true)
passed=$(grep -c '^PASS ' "$REPORT" || true)
skipped=$(grep -c '^SKIP ' "$REPORT" || true)
printf '\n%s passed, %s failed, %s skipped, work in %s\n' \
    "$passed" "$failed" "$skipped" "$WORK"
[ "$failed" -eq 0 ]
