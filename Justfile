set shell := ["bash", "-cu"]

# Load environment variables from .env if it exists
import? ".env"

# Resolve the path to the just executable
just := just_executable()
repo_root := justfile_directory()          # ← new: contract for common.just
import "shared.just"             # ← new: brings in sync/verify-docker/clean-workspace

# -----------------------------------------------------------------------------
# App Submodules
# -----------------------------------------------------------------------------
mod ingestion "apps/ingestion/Justfile"
mod transform "apps/transform/Justfile"
mod silt "apps/silt/Justfile"
# mod <new_app> "apps/<new_app>/Justfile"

help:
    @{{just}} --list
    @echo ""
    @echo "📦 App modules:"
    @{{just}} --modules

# -----------------------------------------------------------------------------
# Monorepo Workspace & Cache Management
# -----------------------------------------------------------------------------

# Remove python cache files across the entire monorepo
clean-pyc:
    find . -name "__pycache__" -type d -exec rm -rf {} +
    find . -name "*.pyc" -delete

# Remove test and linter caches
clean-test:
    rm -rf .pytest_cache .mypy_cache .ruff_cache .import_linter_cache .vscode


# Remove all caches and temporary files
clean-all: clean-pyc clean-test clean-workspace
    find . -name ".DS_Store" -delete
    @echo "🧹 All temporary caches and workspace cleared."

# -----------------------------------------------------------------------------
# Validation & Linting
# -----------------------------------------------------------------------------

# Run type checking (using ty/pyright via uv)
typecheck:
    uv run ty

# Run ruff check and format check
lint:
    uv run ruff check .
    uv run ruff format --check .

# Run ruff fix and format
format:
    uv run ruff check --fix .
    uv run ruff format .

# Run tests across the entire monorepo
test *args:
    @echo "🧪 Running full test suite..."
    uv run pytest {{args}}

# -----------------------------------------------------------------------------
# Environment & Dependency Management
# -----------------------------------------------------------------------------



venv-recreate:
    rm -rf .venv
    {{just}} sync

# Update the uv.lock file
lock:
    uv lock

upgrade:
    uv lock --upgrade
    {{just}} sync
