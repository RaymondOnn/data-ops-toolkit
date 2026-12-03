# ~/.bashrc.d/01-env.sh - Environment, history, and core safety guardrails

# Sensible interactive history & directory navigation defaults
shopt -s histappend checkwinsize cdspell
HISTSIZE=50000
HISTFILESIZE=100000
export HISTCONTROL=ignoreboth:erasedups
export HISTTIMEFORMAT="%Y-%m-%d %H:%M:%S  "

# Prevent overwriting existing files with shell redirection (>)
# Use >| if you explicitly intend to overwrite a file
set -o noclobber

# Prevent typing Ctrl+D from instantly logging out of a terminal shell
IGNOREEOF=2

# Prevent recursive operations on root directory '/'
alias chmod='chmod --preserve-root'
alias chown='chown --preserve-root'
alias chgrp='chgrp --preserve-root'

# Visual indication for SSH sessions or elevated privileges
if [ -n "$SSH_CLIENT" ] || [ -n "$SSH_TTY" ]; then
    # Highlight hostname in bold yellow for remote SSH sessions
    export PS1="\[\e[1;33m\][REMOTE: \u@\h \W]\$\[\e[0m\] "
fi
