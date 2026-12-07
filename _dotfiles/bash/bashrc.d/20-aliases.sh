# ~/.bashrc.d/20-aliases.sh - System, navigation, resource & tooling aliases

# --- Directory listing (portable for Linux & macOS) ---
if ls --color=auto / >/dev/null 2>&1; then
    alias ls='ls --color=auto'
elif ls -G / >/dev/null 2>&1; then
    alias ls='ls -G'
fi

alias ll='ls -lh'
alias la='ls -lah'
alias l='ls -CF'

# --- Directory navigation ---
alias ..='cd ..'
alias ...='cd ../..'
alias ....='cd ../../..'

# --- Disk & Memory checks ---
alias df='df -h'
alias du='du -h'
alias du1='du -h --max-depth=1 2>/dev/null || du -h -d 1'

if command -v free >/dev/null 2>&1; then
    alias mem='free -h'
elif command -v vm_stat >/dev/null 2>&1; then
    alias mem='vm_stat'
fi

# Process & Network monitoring
if command -v ss >/dev/null 2>&1; then
    alias ports='ss -tulnp'
elif command -v netstat >/dev/null 2>&1; then
    alias ports='netstat -tulnp'
fi

alias psa='ps aux'
alias pcpu='ps aux --sort=-%cpu 2>/dev/null | head -n 15'
alias pmem='ps aux --sort=-%mem 2>/dev/null | head -n 15'

# --- Developer & Package Tooling ---
alias uvr='uv run'
alias uvs='uv sync --all-packages --group dev'
alias j='just'

# Print PATH entries one per line
alias path='printf "%s\n" "${PATH//:/$'\''\n'\''}"'

# Re-run last command with sudo
alias please='sudo $(fc -ln -1)'

# Rsync shortcuts
alias rsynca='rsync -avh --progress'
alias rsyncn='rsync -avhn --progress'

# Sync directory into target: rsync-dir <src_dir> <dest>
rsync-dir() {
    local src="${1:?Usage: rsync-dir <src_dir> <dest>}"
    local dest="${2:?Usage: rsync-dir <src_dir> <dest>}"
    rsync -avh --progress "${src%/}/" "$dest"
}
