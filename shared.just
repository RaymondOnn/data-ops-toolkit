# Shared repo-level recipes imported by the root Justfile and every app Justfile.
# Every importer MUST define `repo_root` before the import line:
#   Root:          repo_root := justfile_directory()
#   App (one up):  repo_root := justfile_directory() / "../.."
# Recipes here use {{repo_root}} so they work from any cwd.

sync:
    cd {{repo_root}} && uv sync --all-packages --group dev
    @echo "✅ Environment synced."

ensure-docker:
    @if ! docker info > /dev/null 2>&1; then \
        echo "🐳 Docker daemon is not running. Attempting to start..."; \
        if [[ "$OSTYPE" == "darwin"* ]]; then \
            orb start || open --background -a Docker; \
        elif command -v systemctl > /dev/null; then \
            sudo systemctl start docker; \
        else \
            echo "❌ Auto-start not supported for this OS. Start Docker manually."; \
            exit 1; \
        fi; \
        echo -n "⏳ Waiting for Docker..."; \
        for i in {1..30}; do \
            if docker info > /dev/null 2>&1; then \
                echo " Ready! ✅"; \
                exit 0; \
            fi; \
            printf "."; \
            sleep 2; \
        done; \
        echo " Timed out waiting for Docker. ❌"; \
        exit 1; \
    fi

# Remove the local execution workspace (logs, state, and active runs)
clean-workspace:
    cd {{repo_root}} && rm -rf ./.workspace
    @echo "🗑️  Local workspace cleared."
