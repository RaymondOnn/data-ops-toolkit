# ~/.bashrc.d/99-local.sh - Template for server-specific local overrides
#
# Use this file or ~/.bashrc.local for host-specific tokens, private paths,
# or server-specific tool configs that should NOT be synced across servers.

if [ -f "$HOME/.bashrc.local" ]; then
    . "$HOME/.bashrc.local"
fi
