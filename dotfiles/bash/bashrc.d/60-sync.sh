# ~/.bashrc.d/60-sync.sh - Safe rsync mirroring with dry-run confirmation

command -v rsync >/dev/null 2>&1 || return

# Mirror <src_dir> to <dest_dir> with --delete after a dry-run preview and confirmation.
rsync-mirror() {
    local src="${1:?Usage: rsync-mirror <src_dir> <dest_dir>}"
    local dest="${2:?Usage: rsync-mirror <src_dir> <dest_dir>}"

    if [ ! -d "$src" ]; then
        echo "Source directory does not exist: $src" >&2
        return 1
    fi

    if [ ! -d "$dest" ]; then
        echo "Destination directory does not exist: $dest" >&2
        return 1
    fi

    # Resolve real paths and block root or home-level targets
    local real_src real_dest real_home
    real_src="$(cd "$src" && pwd -P)"
    real_dest="$(cd "$dest" && pwd -P)"
    real_home="$(cd "$HOME" && pwd -P)"

    if [ "$real_dest" = "/" ] || [ "$real_dest" = "$real_home" ]; then
        echo "Refusing to run --delete on unsafe destination: $real_dest" >&2
        return 1
    fi

    if [ "$real_src" = "$real_dest" ]; then
        echo "Source and destination resolve to the same directory: $real_dest" >&2
        return 1
    fi

    local src_norm="${real_src%/}/"
    local dest_norm="${real_dest%/}/"

    echo "Dry run preview (files marked 'deleting' will be removed from destination):"
    rsync -avhn --delete --itemize-changes "$src_norm" "$dest_norm"

    printf "Proceed with actual mirror & --delete to '%s'? [y/N] " "$real_dest"
    read -r reply
    case "$reply" in
        [yY]|[yY][eE][sS])
            rsync -avh --delete "$src_norm" "$dest_norm"
            ;;
        *)
            echo "Cancelled."
            return 1
            ;;
    esac
}
