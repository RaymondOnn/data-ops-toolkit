# ~/.bashrc.d/40-git.sh - Git aliases and productivity workflows

# Only configure if git is installed
command -v git >/dev/null 2>&1 || return

# --- Status, Log & Diff ---
alias gs='git status -s -b'
alias gl='git log --oneline --graph --decorate -n 20'
alias gla='git log --oneline --graph --decorate --all -n 30'
alias gd='git diff'
alias gds='git diff --staged'
alias gb='git branch -vv'

# --- Staging & Commits ---
alias ga='git add'
alias gau='git add -u'
alias gc='git commit'
alias gca='git commit --amend'
alias gcm='git commit -m'

# --- Branching & Syncing ---
alias gco='git checkout'
alias gsw='git switch'
alias gswc='git switch -c'
alias gf='git fetch --all --prune'

# Quick branch diff stats against base branch (default: main)
gdiff-stat() {
    local base="${1:-main}"
    git diff --stat "$base...HEAD"
}

# Show commits made today by the current author
gtoday() {
    git log --since="midnight" --author="$(git config user.name)" --oneline
}

# --- Git Worktree Shortcuts ---
alias gwt='git worktree'
alias gwtl='git worktree list'
alias gwtp='git worktree prune'

# Add a new worktree and branch: gwta <branch-name> [path]
gwta() {
    local branch="$1"
    if [ -z "$branch" ]; then
        echo "Usage: gwta <branch-name> [path]"
        return 1
    fi
    local dir_name="${2:-../$(echo "$branch" | tr '/' '-')}"
    git worktree add -b "$branch" "$dir_name"
}

# Attach a worktree to an existing branch: gwtc <existing-branch> [path]
gwtc() {
    local branch="$1"
    if [ -z "$branch" ]; then
        echo "Usage: gwtc <existing-branch> [path]"
        return 1
    fi
    local dir_name="${2:-../$(echo "$branch" | tr '/' '-')}"
    git worktree add "$dir_name" "$branch"
}

# Remove a worktree safely: gwtr [path]
gwtr() {
    local target="${1:-.}"
    git worktree remove "$target"
}
