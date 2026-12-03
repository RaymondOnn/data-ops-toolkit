# Dotfiles

A modular, reproducible Bash environment designed for deployment across heterogeneous servers (Linux / macOS).

### Purpose

Deploying the same configuration files to development workstations, bastion hosts, compute nodes, and remote servers guarantees:
- **Consistent shell behavior**: The same navigation (`cdstack`, directory traversal), safety guardrails (`noclobber`, `chmod --preserve-root`, `trash`), and diagnostics (`ports`, `mem`, `psa`, `rgi`) everywhere.
- **Fail-safe non-interactive operations**: Early exit in `.bashrc` prevents breaking non-interactive operations like `scp`, `sftp`, `rsync`, and automated CI/CD runners.
- **Login shell parity**: Remote SSH sessions invoke `~/.bash_profile`, which explicitly cascades into `~/.bashrc`.
- **Zero sudo requirement**: Installs everything into `$HOME/.bashrc.d` and `$HOME/.local/bin` without touching root filesystem paths.

---

## Directory Structure

```
dotfiles/
├── README.md                   # This documentation
├── install.sh                  # Universal installer (symlink or copy, with auto-backup)
├── get_just.sh                 # Bootstrap runner for 'just' CLI
├── bin/                        # Standalone utility executables (linked to ~/.local/bin)
│   ├── git-cleanup             # Interactively prunes merged local git branches
│   └── get-just                # Downloads and installs 'just' into ~/.local/bin
└── bash/
    ├── bashrc                  # Interactive shell entry point -> loads ~/.bashrc.d/*.sh
    ├── bash_profile            # Login shell entry point -> sources ~/.bashrc
    ├── path.bash               # Pure-Bash path manipulation library (bahamas10/bash-path)
    └── bashrc.d/               # Lexically loaded modular configurations
        ├── 00-path.sh          # Pure-Bash path_add, path_remove, path_clean functions
        ├── 01-env.sh           # History settings, shell safety guardrails, SSH PS1
        ├── 10-files.sh         # File viewing, search, symlinks, trash()
        ├── 20-aliases.sh       # Directory navigation, memory/disk/port checks, uv/just shortcuts
        ├── 30-cdstack.sh       # Directory stack management (cd, s, b)
        ├── 40-git.sh           # Git status, log, diff, commit, and worktree utilities
        ├── 50-analysis.sh      # CLI text stream analytics (freq, summarize, gaps, field...)
        ├── 60-sync.sh          # rsync-mirror with dry-run confirmation and safety locks
        └── 99-local.sh         # Hook for machine-specific overrides (~/.bashrc.local)
```

---

## Installation & Deployment

### Quick Deploy (Symlink mode - recommended for persistent workstations/servers)
```bash
cd dotfiles
./install.sh
source ~/.bashrc
```

### Server Deploy (Copy mode - recommended for remote servers / disposable VMs)
If you do not want to keep the git repository clone on the target server, use copy mode:
```bash
cd dotfiles
./install.sh --copy
```

### Dry Run (Preview before changes)
```bash
./install.sh --dry-run
```

> **Safety Notice:** If destination files (e.g. existing `~/.bashrc`) already exist and are not already symlinked to this repository, `install.sh` automatically backs them up to `~/.dotfiles_backup_<timestamp>/`.

---

## Modules Overview

| Module | Key Features & Commands |
| :--- | :--- |
| **`00-path.sh`** | Pure-Bash path utilities (`path_add`, `path_remove`, `path_clean`, `path_print_*` based on Dave Eddy's `bash-path`). Manages `$PATH` without subshells or external binaries (`grep`/`sed`). |
| **`01-env.sh`** | 50k history with timestamps, `set -o noclobber`, root protection (`chmod --preserve-root`), SSH remote prompt highlight. |
| **`10-files.sh`** | `trash <file>` (replaces dangerous `rm`), `rgi` (noise-free recursive grep), `ff <pattern>` (find files), `fdir <pattern>`, `frecent <days>`, `tf100` (tail log), `mklink`/`relink`. |
| **`20-aliases.sh`** | OS-portable `ls`, `ll`, `la`, `..`, `...`, `mem` (Linux/macOS), `ports` (`ss`/`netstat`), `du1`, `uvr` (`uv run`), `uvs` (`uv sync`), `j` (`just`), `path`, `please` (`sudo !!`). |
| **`30-cdstack.sh`** | Directory stack: `cd` tracks visits; `s` shows numbered history; `s <n>` jumps to item; `b` jumps to previous directory. |
| **`40-git.sh`** | Git shortcuts: `gs`, `gl`, `gla`, `gd`, `gds`, `ga`, `gc`, `gsw`, `gf`, `gtoday`. Worktrees: `gwta <branch>`, `gwtc <branch>`, `gwtr <path>`, `gwtp`. |
| **`50-analysis.sh`** | Data stream analytics: `freq` (frequency count), `field <col>` (column extraction), `total`, `avg`, `min`, `max`, `summarize`, `gaps`, `commas`. |
| **`60-sync.sh`** | `rsync-mirror <src> <dest>`: safe directory mirroring with dry-run preview and explicit prompt confirmation before running `--delete`. |
| **`99-local.sh`** | Automatically sources `~/.bashrc.local` if it exists for machine-specific secrets, environment variables, or tokens. |

---

## Machine-Specific Customizations

To configure settings specific to one server (e.g., API keys, private tokens, custom proxy settings), place them in:
```bash
touch ~/.bashrc.local
```
`~/.bashrc` will automatically source `~/.bashrc.local` without modifying tracked repository files.
