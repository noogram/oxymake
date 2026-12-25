# SLURM gives these signals to this shell alone (`--signal=B:USR1@300`). Pass them to the
# programs of the command that catch, block (`srun` does) or ignore them; if there is
# none, they stop the whole command.
ox_told=
ox_signal() {
    local files pids settled shells
    ox_look "$1"
    [ ${#settled[@]} -eq 0 ] || pids=("${settled[@]}")
    ox_told="$ox_told ${pids[*]}"
    kill -s "$1" "${pids[@]}" 2> /dev/null || true
}
# Set `pids` to the processes of the command down to those programs and `files` to what
# each runs, `settled` to the programs and `shells` to the shells above them.
ox_look() {
    local above=("") bit child i masks
    bit=$((1 << ($(kill -l "$1") - 1)))
    pids=("$ox_command") files=() settled=() shells=
    for ((i = 0; i < ${#pids[@]}; i++)); do
        masks=($(sed -n 's/^Sig\(Blk\|Ign\|Cgt\):[[:space:]]*/16#/p' "/proc/${pids[i]}/status" 2> /dev/null || true))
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
            # A shell runs its trap on TERM only once its program has ended: look below too.
            *sh | */busybox)
                above[i]="${above[i]} ${pids[i]}"
                [ "$1" != TERM ] || masks[2]=0
                ;;
        esac
        if (((masks[0] | masks[1] | masks[2]) & bit)); then
            settled+=("${pids[i]}") shells="$shells ${above[i]}"
            continue
        fi
        for child in $(cat "/proc/${pids[i]}/task/"*/children 2> /dev/null || true); do
            pids+=("$child") above+=("${above[i]}")
        done
    done
}
# At the time limit and on `scancel`, SLURM sends SIGTERM to every process of the job or,
# where it tracks them by cgroup, to this shell and to the tasks of `srun` alone
# (`SignalChildrenProcesses=no`, the default). This process shows which: only the first
# kills it. It ends by itself, 30 seconds after this shell at the latest.
(while kill -0 $$; do sleep 30; done) < /dev/null > /dev/null 2>&1 &
ox_witness=$!
disown "$ox_witness" || true
# In the second case pass it to the same programs, and to the shells above them, so that no
# other command starts. What stands beside them (`| tee log`) ends with them. With no such
# program, every process has it. Never `srun`, which would kill its tasks at once.
ox_term=
ox_terms=0
ox_terminate() {
    local files i pids settled shells told=()
    ox_term=$(trap '' TERM; exec date +%s) || ox_term=$(date +%s) || ox_term=0
    for i in 1 2 3 4 5 6 7 8 9 10; do
        kill -0 "$ox_witness" 2> /dev/null || return 0
        sleep 0.1 || true
    done
    ox_look TERM
    for ((i = 0; i < ${#pids[@]}; i++)); do
        case " $shells ${settled[*]:-${pids[i]}} " in *" ${pids[i]} "*) ;; *) continue ;; esac
        ox_told="$ox_told ${pids[i]}"
        case "${files[i]}" in */srun | relay) ;; *) told+=("${pids[i]}") ;; esac
    done
    [ ${#told[@]} -eq 0 ] || kill -s TERM "${told[@]}" 2> /dev/null || true
}
