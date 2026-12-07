#!/usr/bin/env bash
# install.sh - Universal installer for dotfiles
# Deploys bash configuration and utility binaries to $HOME to guarantee uniform bash behavior.
set -euo pipefail

DOTFILES_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
BACKUP_DIR="$HOME/.dotfiles_backup_$(date +%Y%m%d_%H%M%S)"
MODE="symlink"
DRY_RUN=false

show_help() {
    cat << EOF
Usage: ./install.sh [OPTIONS]

Options:
    --symlink      Link files to \$HOME (default, ideal when repo stays on machine)
    --copy         Copy files to \$HOME (ideal for remote servers / disposable VMs)
    --dry-run      Preview actions without modifying filesystem
    -h, --help     Show this help message

Target destinations:
    \$HOME/.bashrc
    \$HOME/.bash_profile
    \$HOME/.bashrc.d/*.sh
    \$HOME/.local/bin/*
EOF
}

# Parse command line flags
while [ $# -gt 0 ]; do
    case "$1" in
        --copy)
            MODE="copy"
            shift
            ;;
        --symlink)
            MODE="symlink"
            shift
            ;;
        --dry-run)
            DRY_RUN=true
            shift
            ;;
        -h|--help)
            show_help
            exit 0
            ;;
        *)
            echo "Unknown option: $1" >&2
            show_help >&2
            exit 1
            ;;
    esac
done

echo "==> Deploying dotfiles (mode: $MODE, dry-run: $DRY_RUN)"

backup_if_needed() {
    local dest="$1"
    local src="$2"

    if [ -e "$dest" ] || [ -L "$dest" ]; then
        # If it's a symlink already pointing to our src, no backup needed
        if [ -L "$dest" ] && [ "$(readlink "$dest" 2>/dev/null || true)" = "$src" ]; then
            return 0
        fi

        if [ "$DRY_RUN" = true ]; then
            echo "    [dry-run] Would backup: $dest -> $BACKUP_DIR/$(basename "$dest")"
            return 0
        fi

        mkdir -p "$BACKUP_DIR"
        mv "$dest" "$BACKUP_DIR/$(basename "$dest")"
        echo "    📦 Backed up existing $dest -> $BACKUP_DIR/"
    fi
}

deploy_file() {
    local src="$1"
    local dest="$2"

    if [ ! -f "$src" ]; then
        return 0
    fi

    # If it's already a symlink pointing to src in symlink mode, skip
    if [ "$MODE" = "symlink" ] && [ -L "$dest" ] && [ "$(readlink "$dest" 2>/dev/null || true)" = "$src" ]; then
        echo "    ✓ Already linked: $dest"
        return 0
    fi

    backup_if_needed "$dest" "$src"

    if [ "$DRY_RUN" = true ]; then
        echo "    [dry-run] Would install: $dest ($MODE from $src)"
        return 0
    fi

    mkdir -p "$(dirname "$dest")"

    if [ "$MODE" = "symlink" ]; then
        ln -sfn "$src" "$dest"
        echo "    🔗 Linked: $dest -> $src"
    else
        cp -p "$src" "$dest"
        echo "    📄 Copied: $dest"
    fi
}

# 1. Deploy base shell files
echo "--> Configuring ~/.bashrc and ~/.bash_profile..."
deploy_file "$DOTFILES_DIR/bash/bashrc" "$HOME/.bashrc"
deploy_file "$DOTFILES_DIR/bash/bash_profile" "$HOME/.bash_profile"

# 2. Deploy modular ~/.bashrc.d/ scripts
echo "--> Configuring ~/.bashrc.d/ modules..."
[ "$DRY_RUN" = true ] || mkdir -p "$HOME/.bashrc.d"
for conf in "$DOTFILES_DIR/bash/bashrc.d/"*.sh; do
    [ -e "$conf" ] || continue
    deploy_file "$conf" "$HOME/.bashrc.d/$(basename "$conf")"
done

# 3. Deploy utility scripts to ~/.local/bin/
echo "--> Configuring ~/.local/bin/ utility binaries..."
[ "$DRY_RUN" = true ] || mkdir -p "$HOME/.local/bin"
for script in "$DOTFILES_DIR/bin/"*; do
    [ -e "$script" ] || continue
    dest="$HOME/.local/bin/$(basename "$script")"
    deploy_file "$script" "$dest"
    if [ "$DRY_RUN" = false ] && [ -f "$dest" ]; then
        chmod +x "$dest"
    fi
done

echo ""
echo "✨ Dotfiles deployed successfully!"
echo "   Run 'source ~/.bashrc' or restart your shell to apply changes."
