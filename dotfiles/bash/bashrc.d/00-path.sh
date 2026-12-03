# ~/.bashrc.d/00-path.sh - Pure-Bash path management functions
# Based on Dave Eddy's bash-path (https://github.com/bahamas10/bash-path)
# Modifies colon-separated variables ($PATH, $MANPATH) without external binaries (grep/sed/cut).

#
# path_add <path> [direction] [varname]
# Adds directory to variable (defaults to PATH).
# Direction: 'before' (prepend) or 'after' (append, default).
#
path_add() {
	local var=${3:-PATH}
	local path=
	path=$(path_print_add "$@") || return 1
	read -r "${var?}" <<< "$path"
}

#
# path_remove <path> [varname]
# Removes every instance of directory from variable (defaults to PATH).
#
path_remove() {
	local var=${2:-PATH}
	local path=
	path=$(path_print_remove "$@") || return 1
	read -r "${var?}" <<< "$path"
}

#
# path_clean [varname]
# Cleans colon-separated variable (defaults to PATH):
# 1. Removes empty elements.
# 2. Removes relative directories.
# 3. Removes non-existent / inaccessible directories (verified with cd).
# 4. Deduplicates entries (retains first occurrence).
#
path_clean() {
	local var=${1:-PATH}
	local path=
	path=$(path_print_clean "$@") || return 1
	read -r "${var?}" <<< "$path"
}

#
# path_print_add <path> [direction] [varname]
# Prints new path to stdout without modifying environment in-place.
#
path_print_add() {
	local p=$1
	local dir=${2:-after}
	local var=${3:-PATH}
	local arr

	if [[ -z $p || $p == *:* ]]; then
		echo "path_print_add: invalid argument: '$p'" >&2
		return 1
	fi

	if [[ -z ${!var:-} ]]; then
		arr=()
	else
		IFS=: read -ra arr <<< "${!var}:"
	fi

	case "$dir" in
		after) arr=("${arr[@]}" "$p");;
		*)     arr=("$p" "${arr[@]}");;
	esac

	local IFS=:
	printf '%s\n' "${arr[*]}"
}

#
# path_print_remove <path> [varname]
# Prints path with directory removed to stdout without modifying environment.
#
path_print_remove() {
	local p=$1
	local var=${2:-PATH}
	local arr
	local newarr=()

	if [[ -z $p || $p == *:* ]]; then
		echo "path_print_remove: invalid argument: '$p'" >&2
		return 1
	fi

	if [[ -z ${!var:-} ]]; then
		return 0
	fi

	IFS=: read -ra arr <<< "${!var}:"

	local _p
	for _p in "${arr[@]}"; do
		if [[ $p == "$_p" ]]; then
			continue
		fi
		newarr+=("$_p")
	done

	local IFS=:
	printf '%s\n' "${newarr[*]}"
}

#
# path_print_clean [varname]
# Prints cleaned path to stdout without modifying environment in-place.
# Compatible with Bash 3.2+ (macOS default) and Bash 4/5 (Linux).
#
path_print_clean() {
	local var=${1:-PATH}
	local arr
	local newarr=()
	local seen_str=""
	declare -A seen 2>/dev/null || true

	if [[ -z ${!var:-} ]]; then
		return 0
	fi

	IFS=: read -ra arr <<< "${!var}:"

	local p
	for p in "${arr[@]}"; do
		# Empty element is equivalent to CWD, remove it
		if [[ -z $p ]]; then
			continue
		fi

		# Remove relative paths
		if [[ ${p:0:1} != '/' ]]; then
			continue
		fi

		# Normalize path and ensure we can access it
		p=$(CDPATH= builtin cd -- "$p" &>/dev/null && printf '%s' "$PWD")

		# Path doesn't exist or we can't access it
		if [[ -z $p ]]; then
			continue
		fi

		# Filter out duplicates (Bash 4+ associative array or Bash 3 string search)
		if [[ ${BASH_VERSINFO[0]:-0} -ge 4 ]]; then
			if [[ -n ${seen[$p]:-} ]]; then
				continue
			fi
			seen[$p]=true
		else
			case ":$seen_str:" in
				*":$p:"*) continue ;;
				*) seen_str="${seen_str:+$seen_str:}$p" ;;
			esac
		fi

		newarr+=("$p")
	done

	local IFS=:
	printf '%s\n' "${newarr[*]}"
}

# Backward-compatibility alias for legacy add_to_path
add_to_path() {
	path_add "$1" "${2:-before}" "${3:-PATH}"
}

# Prepend user local binary directories if accessible, then clean PATH
[ -d "$HOME/.local/bin" ] && path_add "$HOME/.local/bin" before
[ -d "$HOME/bin" ] && path_add "$HOME/bin" before
path_clean
