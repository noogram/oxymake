#!/bin/bash
#SBATCH --job-name=ox_test_rule_j-fixture
#SBATCH --output=/scratch/staging/j-fixture/slurm-%j.log
#SBATCH --partition=gpu
#SBATCH --account=lab-01
#SBATCH --time=00:05:00
#SBATCH --requeue
#SBATCH --open-mode=append
#SBATCH --signal=B:USR1@60

# --- Environment setup ---
set -euo pipefail
export OX_ATTEMPT=$((${SLURM_RESTART_COUNT:-0} + 1))
if [ "$OX_ATTEMPT" -gt 3 ]; then
    echo "ox: attempt $OX_ATTEMPT of 3: this job has used every attempt its rule allows" >&2
    exit 1
fi
ox_attempt='/scratch/staging/j-fixture'/attempt
printf '%s\n' "$OX_ATTEMPT" > "$ox_attempt.part" 2> /dev/null || true
mv -f "$ox_attempt.part" "$ox_attempt" 2> /dev/null || true

# --- Working directory ---
cd "/home/user/my-project"

# --- Create output directories ---
mkdir -p "out"

# --- Record the inputs for ox ---
ox_dir='/scratch/staging/j-fixture'
if stat --version > /dev/null 2>&1; then
    ox_stat() { printf '%s\0' "$@" | LC_ALL=C xargs -0 stat -L --printf '%s %.9Y %n\n'; }
else
    ox_stat() { printf '%s\0' "$@" | LC_ALL=C xargs -0 stat -L -f '%z %Fm %N'; }
fi
rm -f "$ox_dir/ended"
# A requeued job keeps the record of its first start: what it resumes was
# computed from those files.
if [ ! -e "$ox_dir/started" ]; then
    { date +%s; ox_stat 'in.txt'; } > "$ox_dir/started.part" 2> /dev/null || true
    mv -f "$ox_dir/started.part" "$ox_dir/started" 2> /dev/null || true
fi

# --- Execute command ---
# SLURM gives these signals to this shell alone (`--signal=B:USR1@300`). Pass them to the
# programs of the command that catch, block (`srun` does) or ignore them; if there is
# none, they stop the whole command.
ox_told=
ox_signal() {
    local files i kinds parents pids told=() want
    ox_look "$1"
    for i in "${!pids[@]}"; do
        [ "${kinds[i]}" != "$want" ] || told+=("${pids[i]}")
    done
    ox_told="$ox_told ${told[*]}"
    kill -s "$1" "${told[@]}" 2> /dev/null || true
}
# Set `pids` to the processes of the command down to those programs. For each, `files` has
# what it runs, `parents` the index of its parent, and `kinds` what it is: settled (one of
# those programs), program or, for TERM, shell. `want` is the kind to tell.
ox_look() {
    local bit child i masks
    bit=$((1 << ($(kill -l "$1") - 1)))
    pids=("$ox_command") files=() kinds=() parents=(-1) want=program
    for ((i = 0; i < ${#pids[@]}; i++)); do
        masks=($(sed -n 's/^Sig\(Blk\|Ign\|Cgt\):[[:space:]]*/16#/p' "/proc/${pids[i]}/status" 2> /dev/null || true))
        kinds[i]=program
        # The file and not the name of the process: `slurm_script` for this shell.
        files[i]=$(readlink "/proc/${pids[i]}/exe" 2> /dev/null) || true
        files[i]=${files[i]%" (deleted)"}
        [ ${#masks[@]} -eq 3 ] || continue
        # Who catches SIGVTALRM (26) catches everything, without meaning this signal: a
        # script with a trap on EXIT, a program in Go. Look below it.
        ! ((masks[2] & 1 << 25)) || masks[2]=0
        case "${files[i]}" in
            # `uv run` passes this signal to the shell it started, which would die of it:
            # look below too.
            */uv)
                ! ((masks[2] & bit)) || files[i]=relay
                masks[2]=0
                ;;
            # They catch SIGTERM to remove a file they have not finished, and have nothing to
            # save. By name: the signals they catch depend on what their parent ignores.
            */gzip | */xz)
                [ "$1" != TERM ] || masks=(0 0 0)
                ;;
            # A shell comes after what it runs, whatever its traps: look below too.
            *sh | */busybox)
                [ "$1" != TERM ] || kinds[i]=shell masks[2]=0
                ;;
        esac
        if (((masks[0] | masks[1] | masks[2]) & bit)); then
            kinds[i]=settled want=settled
            continue
        fi
        child=
        for child in $(cat "/proc/${pids[i]}/task/"*/children 2> /dev/null || true); do
            pids+=("$child") parents+=("$i")
        done
        [ -n "$child" ] || files[i]=${files[i]/#relay/uv}
    done
}
# Is one of these processes at work? `kill -0` also finds those that have ended and that
# their parent has not waited for.
ox_working() {
    local pid stat
    for pid; do
        kill -0 "$pid" 2> /dev/null || continue
        { read -r stat < "/proc/$pid/stat"; } 2> /dev/null || return 0
        case "${stat##*) }" in Z* | X*) ;; *) return 0 ;; esac
    done
    return 1
}
# At the time limit and on `scancel`, SLURM sends SIGTERM to every process of the job or,
# where it tracks them by cgroup, to this shell and to the tasks of `srun` alone
# (`SignalChildrenProcesses=no`, the default). This process shows which: only the first
# kills it. It ends by itself, 30 seconds after this shell at the latest.
(trap '' HUP USR1 USR2; while kill -0 $$; do sleep 30; done) < /dev/null > /dev/null 2>&1 &
ox_witness=$!
disown "$ox_witness" || true
ox_term=
ox_terms=0
# What a rule that resumes does at its time limit.
ox_limit() { :; }
ox_terminate() {
    local files held= i j kinds over=" " parents pids rest= told=() want working=
    ox_term=$(trap '' TERM; exec date +%s) || ox_term=$(date +%s) || ox_term=0
    for i in 1 2 3 4 5 6 7 8 9 10; do
        kill -0 "$ox_witness" 2> /dev/null || break
        sleep 0.1 || true
    done
    if ! kill -0 "$ox_witness" 2> /dev/null; then
        # Every process has it. A shell may have died of it before the program it ran: wait
        # for all that is left in the process group SLURM gave this script.
        ox_told="$ox_told $(trap '' TERM; pgrep -g "$$" 2> /dev/null | grep -vx "$$" || true)"
        ox_limit
        return 0
    fi
    # Pass it to the same programs. Never to `srun`, which would kill its tasks at once.
    ox_look TERM
    for i in "${!pids[@]}"; do
        [ "${kinds[i]}" = "$want" ] && [ "${files[i]}" != relay ] || continue
        working="$working ${pids[i]}"
        [ "${files[i]##*/}" = srun ] || told+=("${pids[i]}")
        for ((j = parents[i]; j >= 0; j = parents[j])); do over="$over$j "; done
    done
    # The shells above them are held until they have ended: they start nothing else, and no
    # trap on EXIT runs while a program still writes. What stands beside them ends by itself
    # if it reads their output (`| tee log`), and is stopped last if not.
    for i in "${!pids[@]}"; do
        if [ "${kinds[i]}" = "$want" ]; then
            continue
        elif [ "$want" = settled ] && [[ $over != *" $i "* ]]; then
            if [ -p "/proc/${pids[i]}/fd/0" ]; then
                ox_told="$ox_told ${pids[i]}"
            else
                rest="$rest ${pids[i]}"
            fi
        elif [ "${kinds[i]}" = shell ]; then
            held="$held ${pids[i]}"
        fi
    done
    ox_told="$ox_told $held $working"
    [ -z "$held" ] || kill -s STOP $held 2> /dev/null || true
    [ ${#told[@]} -eq 0 ] || kill -s TERM "${told[@]}" 2> /dev/null || true
    ox_limit
    while ox_working $working; do sleep 0.2 || true; done
    # In this order: a shell that wakes up has its SIGTERM before anything else.
    [ -z "$held" ] || kill -s TERM $held 2> /dev/null || true
    [ -z "$held" ] || kill -s CONT $held 2> /dev/null || true
    while ox_working $held; do sleep 0.2 || true; done
    [ -z "$rest" ] || kill -s TERM $rest 2> /dev/null || true
}
ox_notice=
ox_asked=0
ox_requeued=
# One task of an array has SLURM_JOB_ID equal to SLURM_ARRAY_JOB_ID, and
# requeueing that number requeues every task of the array.
ox_job=${SLURM_JOB_ID:-}
[ -z "${SLURM_ARRAY_TASK_ID:-}" ] || ox_job="${SLURM_ARRAY_JOB_ID:-$ox_job}_$SLURM_ARRAY_TASK_ID"
# Is it the time limit that ends this execution? Ask SLURM: it would accept to
# requeue a job that was cancelled.
ox_out_of_time() {
    local end job
    job=$(trap '' TERM; exec scontrol show job "$ox_job" 2> /dev/null) || job=
    case "$job" in
        *Reason=TimeLimit*) ;;
        *JobState=RUNNING*)
            [ -z "$ox_term" ] || return 1
            # A USR1 sent by hand long before the end is not the notice.
            end=${job##*EndTime=}
            end=${end%%[[:space:]]*}
            # GNU date reads the time SLURM prints as it stands, BSD date is told its shape.
            end=$(date -d "$end" +%s 2> /dev/null || date -j -f '%Y-%m-%dT%H:%M:%S' "$end" +%s 2> /dev/null) || return 0
            [ $((end - $(date +%s))) -le 150 ]
            ;;
        *JobState=*) return 1 ;;
        # No answer. A SIGTERM before the job's end time is `scancel`. Five seconds
        # of tolerance for the clocks; with no end time to compare, do not ask.
        *)
            [ -n "$ox_term" ] || return 0
            case "${SLURM_JOB_END_TIME:-}" in
                '' | *[!0-9]*) return 1 ;;
                *) [ "$ox_term" -ge $((SLURM_JOB_END_TIME - 5)) ] ;;
            esac
            ;;
    esac
}
ox_ask_again() {
    ox_out_of_time || return 0
    # One command: a SIGTERM can come between a test and what follows it.
    ! ((ox_asked++)) || return 0
    if [ "$OX_ATTEMPT" -ge 3 ]; then
        echo "ox: time limit reached, 3 attempts of 3 used" >&2
        return 0
    fi
    echo "ox: time limit reached after attempt $OX_ATTEMPT of 3, asking SLURM to run this job again"
    # A SIGTERM that reached `scontrol` would pass for a refusal: an ignored
    # signal stays ignored through `exec`.
    if (trap '' TERM; exec scontrol requeue "$ox_job"); then
        ox_requeued=1
    else
        echo "ox: scontrol requeue $ox_job failed: this job will not be resumed" >&2
    fi
}
# At the limit, ask at once: SLURM has already closed the job as TIMEOUT, whatever
# its program still does, and it kills this script `KillWait` later.
ox_limit() { ox_ask_again; }
(
trap - INT QUIT
trap 'exit 143' TERM
python train.py
) <&0 &
ox_command=$!
for ox_signal in HUP INT QUIT USR1 USR2; do
    trap "ox_signal $ox_signal" "$ox_signal"
done
# One command reads the count and adds to it: a second SIGTERM can interrupt the
# handler of the first, and must find it taken.
trap '((ox_terms++)) || ox_terminate' TERM
trap 'ox_notice=1; ox_signal USR1' USR1
while :; do
    ox_status=0
    wait "$ox_command" || ox_status=$?
    # A trapped signal interrupts wait while the command still runs.
    [ "$ox_status" -gt 128 ] && kill -0 "$ox_command" 2> /dev/null || break
done
# The command may have ended while the relay was still telling the programs of
# a signal: the interrupted `wait` then carries the signal's number and not the
# command's status, which would have a finished command resumed. 127 is the
# answer of a `wait` whose child has already been reaped, so the status the
# loop has is the right one.
if [ "$ox_status" -gt 128 ]; then
    ox_reaped=0
    wait "$ox_command" || ox_reaped=$?
    [ "$ox_reaped" -eq 127 ] || ox_status=$ox_reaped
fi
# A program that was told may outlive the shell that ran it. A SIGTERM kills this
# `sleep` too, and `set -e` would leave with nothing recorded and the program
# still writing.
while ox_working ${ox_told:-}; do sleep 0.5 || true; done

# --- Resume after the time limit ---
if [ -n "$ox_notice" ] && [ -z "$ox_term" ]; then
    ox_unfinished=
    [ "$ox_status" -eq 0 ] || ox_unfinished=1
    for ox_output in 'out/result.txt'; do
        # Reading the directory makes an NFS client look for the file again.
        [ -e "$ox_output" ] || ls "$(dirname -- "$ox_output")" > /dev/null 2>&1 || true
        [ -e "$ox_output" ] || ox_unfinished=1
    done
    if [ -n "$ox_unfinished" ]; then
        ox_ask_again
        if [ -n "$ox_requeued" ]; then
            # SLURM stops this script a moment after the call, with a SIGTERM
            # that may have come already.
            trap 'exit 143' TERM
            [ -z "$ox_term" ] || exit 143
            sleep 300 &
            wait "$!" || true
            echo "ox: SLURM took the requeue but did not stop this script" >&2
            ox_requeued=
        fi
        # A job nothing will resume has ended, and it failed: a record is what
        # keeps `ox status` from waiting for an execution that never comes.
        [ "$ox_status" -ne 0 ] || ox_status=1
    fi
fi
[ -z "$ox_requeued" ] || exit 143

# --- Record the outputs for ox ---
trap '' TERM
# Without a declared output the job has failed, as it has in a local run: SLURM,
# which knows only the exit code, must not start the jobs that need the file.
if [ "$ox_status" -eq 0 ]; then
    for ox_output in 'out/result.txt'; do
        # Reading the directory makes an NFS client look for the file again.
        [ -e "$ox_output" ] || ls "$(dirname -- "$ox_output")" > /dev/null 2>&1 || true
        [ -e "$ox_output" ] || { echo "ox: output not produced: $ox_output" >&2; ox_status=1; }
    done
fi
{ echo "$ox_status $(date +%s)"; ox_stat 'out/result.txt'; } > "$ox_dir/ended.part" 2> /dev/null || true
mv -f "$ox_dir/ended.part" "$ox_dir/ended" 2> /dev/null || true
exit "$ox_status"
