# SLURM gives these signals to this shell alone (`--signal=B:USR1@300`). Pass them to the
# programs of the command that catch, block (`srun` does) or ignore them; if there is
# none, they stop the whole command.
ox_told=
ox_signal() {
    local bit i masks pid settled=() pids=("$ox_command")
    bit=$((1 << ($(kill -l "$1") - 1)))
    for ((i = 0; i < ${#pids[@]}; i++)); do
        pid=${pids[i]}
        masks=($(sed -n 's/^Sig\(Blk\|Ign\|Cgt\):[[:space:]]*/16#/p' "/proc/$pid/status" 2> /dev/null || true))
        [ ${#masks[@]} -eq 3 ] || continue
        # Who catches SIGVTALRM (26) catches everything, without meaning this signal: a
        # script with a trap on EXIT, a program in Go. Look below it.
        # `uv` passes this signal to the shell it started, which would die of it: look below too.
        { ((masks[2] & 1 << 25)) || [ "$(cat "/proc/$pid/comm" 2> /dev/null)" = uv ]; } && masks[2]=0
        if (((masks[0] | masks[1] | masks[2]) & bit)); then
            settled+=("$pid")
        else
            pids+=($(cat "/proc/$pid/task/"*/children 2> /dev/null || true))
        fi
    done
    [ ${#settled[@]} -eq 0 ] || pids=("${settled[@]}")
    ox_told="$ox_told ${pids[*]}"
    kill -s "$1" "${pids[@]}" 2> /dev/null || true
}
