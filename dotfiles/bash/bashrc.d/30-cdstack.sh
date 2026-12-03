# ~/.bashrc.d/30-cdstack.sh - Directory stack management
#
# Enables tracking visited directories in a stack:
# - Normal `cd` pushes to the stack.
# - Run `s` to display the numbered history stack.
# - Run `s <num>` to jump directly to any stack item.
# - Run `b` to jump back to the previous directory in the stack.

export CD_STACK_MAX="${CD_STACK_MAX:-15}"

_CD_STACK=("$PWD")
_CD_STACK_PTR=0

cd() {
    builtin cd "$@"
    local ret=$?
    ((ret == 0)) || return "$ret"

    _CD_STACK=("$PWD" "${_CD_STACK[@]}")
    if ((${#_CD_STACK[@]} > CD_STACK_MAX)); then
        unset "_CD_STACK[${#_CD_STACK[@]}-1]"
    fi
    _CD_STACK_PTR=0

    return "$ret"
}

s() {
    if [[ -n $1 ]]; then
        local dir="${_CD_STACK[$1]}"
        builtin cd "$dir"
        local ret=$?
        if ((ret == 0)) && [[ -n $dir ]]; then
            _CD_STACK_PTR=$1
        fi
        return "$ret"
    fi

    local max=${#_CD_STACK[@]}
    local i
    local arrow
    arrow="$(tput setaf 2 2>/dev/null || true)->$(tput sgr0 2>/dev/null || true)"
    for ((i = 0; i < max; i++)); do
        local j=$i
        [[ -n ${CD_STACK_REVERSE:-} ]] && j=$((max - 1 - i))
        if ((j == _CD_STACK_PTR)); then
            echo -n "$arrow"
        else
            echo -n '  '
        fi
        printf '%2d: %s\n' "$j" "${_CD_STACK[$j]/#$HOME/\~}"
    done
}

b() {
    s "$((_CD_STACK_PTR + 1))"
}
