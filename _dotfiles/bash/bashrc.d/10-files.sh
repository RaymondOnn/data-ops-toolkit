# ~/.bashrc.d/10-files.sh - File viewing, search, symlinks, and safe deletion

# Number non-blank lines (great for inspecting configs/scripts)
alias catn='cat -n'
alias catb='cat -b'

# Safe fallback if `bat` or `batcat` is installed
if command -v batcat >/dev/null 2>&1; then
    alias ccat='batcat --paging=never'
elif command -v bat >/dev/null 2>&1; then
    alias ccat='bat --paging=never'
fi

# Log inspection
alias tf='tail -f'
alias tf100='tail -n 100 -f'
alias h20='head -n 20'
alias h50='head -n 50'
alias t20='tail -n 20'
alias t50='tail -n 50'

# Colorized grep defaults + case-insensitive / line-number variants
alias grep='grep --color=auto'
alias grepi='grep -i --color=auto'
alias grepn='grep -n --color=auto'
alias grepin='grep -in --color=auto'
alias errgrep='grep -iE "error|exception|fatal|fail|warn"'

# Recursive search skipping common noise directories
alias rgi='grep -rin --exclude-dir=.git --exclude-dir=.venv --exclude-dir=__pycache__ --exclude-dir=node_modules --exclude-dir=.pytest_cache --exclude-dir=.ruff_cache'

# Find files by name (case-insensitive): ff <pattern> [dir]
ff() {
    local pattern="${1:?Usage: ff <pattern> [dir]}"
    local dir="${2:-.}"
    find "$dir" -iname "*${pattern}*"
}

# Find directories by name: fdir <pattern> [dir]
fdir() {
    local pattern="${1:?Usage: fdir <pattern> [dir]}"
    local dir="${2:-.}"
    find "$dir" -type d -iname "*${pattern}*"
}

# Find recently modified files (within last N days, default 1): frecent [days] [dir]
frecent() {
    local days="${1:-1}"
    local dir="${2:-.}"
    find "$dir" -type f -mtime "-${days}"
}

# Symbolic link shortcuts
alias lns='ln -s'
alias lnsf='ln -sf'

mklink() {
    local target="${1:?Usage: mklink <target> <link_name>}"
    local link_name="${2:?Usage: mklink <target> <link_name>}"
    ln -s "$target" "$link_name"
}

relink() {
    local target="${1:?Usage: relink <target> <link_name>}"
    local link_name="${2:?Usage: relink <target> <link_name>}"
    ln -sfn "$target" "$link_name"
}

# Verbose file operations
alias cpv='cp -v'
alias mvv='mv -v'
alias cpr='cp -rp'

# Safe workspace cleaner: moves items to an isolated temp directory instead of unrecoverable rm
trash() {
    local trash_dir="$HOME/.local/share/Trash/files"
    mkdir -p "$trash_dir"
    for item in "$@"; do
        if [ -e "$item" ]; then
            mv "$item" "$trash_dir/$(basename "$item")_$(date +%s)"
            echo "Moved '$item' to trash."
        else
            echo "Item not found: $item" >&2
        fi
    done
}
