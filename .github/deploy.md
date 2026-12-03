
# Monorepo Deployment Train Engine: System Documentation

This document outlines the architecture, execution mechanics, automation hooks, and recovery operational workflows for the Label-Driven Idempotent Deployment Pipeline.

## 1. System Architecture Overview

The system manages application deployments inside a Python monorepo using a Global Release Train strategy. Instead of tying deployments directly to code merges, the system separates the integration of code (main branch) from the transmission of code (release/production branch).

### Branch Topology & Gatekeeper

```text
  Developer Feature PRs (Merged via UI)
  ──────────────────────────┐
                            ▼
  [ main ] ─────────────────┼───────┐  (Source Branch)
                            │       │
                            │       ▼  Release Coordinator PR (Staging Gate)
  [ release/production ] ───┘ ──────┘  (Base Target Branch)
```

### Core Architecture Components

• The Release Coordinator PR: An open PR targeting base: release/production from compare: main. It acts as a live, persistent deployment queue and operational dashboard.
• Scope Authorization Labels: GitHub labels formatted as deploy:<app_name> applied directly to the Release Coordinator PR thread.
• The Live Queue Manifesto: An automated markdown status grid injected directly into the PR body that maps unreleased git deltas to active authorization labels.
• Idempotent Sync Mechanism: A file transmission loop powered by rsync over SSH that synchronizes target directories, tags releases, and fast-forwards the tracking base branch without polluting the git log history with code changes.

## 2. Core Workflow Blueprints

Save these three YAML configuration files directly inside your repository under the .github/workflows/ directory.

File 1: `pr_manager.yml` (The Train Initializer)

Handles automated queue setup on every merge to main while offering a manual override button to force-open deployment gates on demand.

```yaml
name: Release PR Manager

on:
  push:
    branches:
      - main
  workflow_dispatch: # Manual override backup button

jobs:
  manage_pr:
    runs-on: ubuntu-latest
    steps:
      - name: Checkout Code
        uses: actions/checkout@v7

      - name: Ensure Release PR Exists
        env:
          GH_TOKEN: ${{ secrets.GITHUB_TOKEN }}
        run: |
          OPEN_PR=$(gh pr list --base release/production --head main --state open --json number --jq '..number')

          if [ -n "$OPEN_PR" ] && [ "$OPEN_PR" != "null" ]; then
            echo "ℹ️ Release Coordinator PR is already active at #$OPEN_PR."
          else
            echo "🚀 No active release window found. Initializing new Release Coordinator PR..."
            gh pr create \
              --base release/production \
              --head main \
              --title "🚂 Production Deployment Train Queue" \
              --body "### 🚂 Live Deployment Train Manifesto\n\n*Dashboard initializing... The background status worker is building the checklist now.*"
          fi
```

File 2: `pr_manifesto.yml` (The Dashboard Matrix)

Monitors changes to the coordinator PR and automatically calculates active deltas, providing instant visual feedback.

```yaml
name: Release PR Live Queue Manifesto

on:
  pull_request:
    types: [opened, synchronize, labeled, unlabeled]
    branches:
      - release/production

jobs:
  update_manifesto:
    if: github.event.pull_request.head.ref == 'main'
    runs-on: ubuntu-latest
    steps:
      - name: Checkout Code
        uses: actions/checkout@v7
        with:
          fetch-depth: 0

      - name: Generate Live Status Dashboard
        id: dashboard
        env:
          GH_TOKEN: ${{ secrets.GITHUB_TOKEN }}
        run: |
          PR_NUMBER="${{ github.event.pull_request.number }}"
          ACTIVE_LABELS=$(gh pr view $PR_NUMBER --json labels --jq '.labels[].name' 2>/dev/null || true)
          CHANGED_FOLDERS=$(git diff --name-only origin/release/production...origin/main | grep '^apps/' | cut -d'/' -f2 | sort -u || true)

          DASHBOARD="### 🚂 Live Deployment Train Manifesto\n"
          DASHBOARD="$DASHBOARD\nThis dashboard tracks changes waiting on \`main\` relative to production. Use \`deploy:<app_name>\` labels to authorize deployment.\n\n"
          DASHBOARD="$DASHBOARD| Application | Unreleased Changes? | Deployment Authorization Status |\n"
          DASHBOARD="$DASHBOARD| :--- | :---: | :--- |\n"

          for app_dir in apps/*/; do
            [ -d "$app_dir" ] || continue
            APP=$(basename "$app_dir")
            HAS_CHANGES="❌ No"

            if echo "$CHANGED_FOLDERS" | grep -q -x "$APP"; then
              COMMIT_COUNT=$(git log --oneline origin/release/production..origin/main -- "apps/$APP" | wc -l)
              HAS_CHANGES="⚠️ **Yes** ($COMMIT_COUNT commits)"
            fi

            STATUS="🛑 *Standing By (Not Labeled)*"
            if echo "$ACTIVE_LABELS" | grep -q -x "deploy:$APP"; then
              if [ "$HAS_CHANGES" = "❌ No" ]; then
                STATUS="🔲 *Labeled (No code changes to copy)*"
              else
                STATUS="🚀 **AUTHORIZED FOR DEPLOYMENT**"
              fi
            fi
            DASHBOARD="$DASHBOARD| \`apps/$APP\` | $HAS_CHANGES | $STATUS |\n"
          done

          echo "BODY<<EOF" >> $GITHUB_ENV
          echo -e "$DASHBOARD" >> $GITHUB_ENV
          echo "EOF" >> $GITHUB_ENV

      - name: Overwrite PR Description Body
        env:
          GH_TOKEN: ${{ secrets.GITHUB_TOKEN }}
        run: |
          gh pr edit ${{ github.event.pull_request.number }} --body "$BODY"
```

File 3: `deploy.yml` (The Core Execution Engine)

Triggered manually by an operator. Executes the rsync sync phase, injects changelogs directly into a new GitHub Release via git-cliff, and fast-forwards production tracking.

```yaml
name: Monorepo Controlled Deployment Train (PR Driven)

on:
  workflow_dispatch:
    inputs:
      environment:
        description: 'Target Server Environment'
        required: true
        default: 'production'
        type: choice
        options:
          - staging
          - production

concurrency:
  group: deploy-${{ github.event.inputs.environment || 'production' }}
  cancel-in-progress: false

jobs:
  deploy:
    runs-on: ubuntu-latest
    environment: ${{ github.event.inputs.environment }}

    steps:
      - name: Checkout Code
        uses: actions/checkout@v7
        with:
          fetch-depth: 0

      - name: Parse Matrix Natively from Release PR
        id: parse_matrix
        env:
          GH_TOKEN: ${{ secrets.GITHUB_TOKEN }}
        run: |
          PR_DATA=$(gh pr list --base release/production --head main --state open --json number,labels,headRefOid --jq '.')

          if [ -z "$PR_DATA" ] || [ "$PR_DATA" = "null" ]; then
            echo "❌ ERROR: No active manual Release PR found from main into release/production!"
            exit 1
          fi

          PR_NUMBER=$(echo "$PR_DATA" | jq -r '.number')
          TARGET_SHA=$(echo "$PR_DATA" | jq -r '.headRefOid')
          LABELS=$(echo "$PR_DATA" | jq -r '.labels[].name' 2>/dev/null || true)

          DEPLOY_LIST=()
          for label in $LABELS; do
            if [[ "$label" =~ ^deploy: ]]; then DEPLOY_LIST+=("${label#deploy:}"); fi
          done

          for app in "${DEPLOY_LIST[@]}"; do
            if [ ! -d "apps/$app" ]; then
              echo "❌ ERROR: Directory 'apps/$app' does not exist! Check labels on PR #$PR_NUMBER."
              exit 1
            fi
          done

          if [ ${#DEPLOY_LIST[@]} -eq 0 ]; then
            echo "❌ ERROR: No active 'deploy:<app_name>' labels found on PR #$PR_NUMBER. Aborting."
            exit 1
          fi

          echo "deploy_apps=${DEPLOY_LIST[*]}" >> $GITHUB_OUTPUT
          echo "pr_number=$PR_NUMBER" >> $GITHUB_OUTPUT
          echo "sha=$TARGET_SHA" >> $GITHUB_OUTPUT

      - name: Configure SSH Keys
        run: |
          mkdir -p ~/.ssh
          echo "${{ secrets.SSH_PRIVATE_KEY }}" > ~/.ssh/id_rsa
          chmod 600 ~/.ssh/id_rsa
          ssh-keyscan -H "${{ secrets.SERVER_HOST }}" >> ~/.ssh/known_hosts

      - name: Set up uv
        uses: astral-sh/setup-uv@v5

      - name: Execute Server Sync (rsync)
        run: |
          for APP in ${{ steps.parse_matrix.outputs.deploy_apps }}; do
            echo "🚀 Transferring data app files for: $APP"
            rsync -az --delete --exclude='__pycache__/' --exclude='.venv/' \
              apps/$APP/ ${{ secrets.SERVER_USER }}@${{ secrets.SERVER_HOST }}:${{ secrets.SERVER_DEST_DIR }}/$APP/
          done

      - name: Calculate Release Train Version
        id: get_version
        run: |
          VERSION="$(date +'%Y.%m.%d').0"
          PATCH=0
          while git rev-parse -q --verify "refs/tags/v$VERSION" >/dev/null; do
            PATCH=$((PATCH + 1))
            VERSION="$(date +'%Y.%m.%d').$PATCH"
          done
          echo "version=$VERSION" >> $GITHUB_OUTPUT

      - name: Generate Changelog & Create GitHub Release
        env:
          GH_TOKEN: ${{ secrets.GITHUB_TOKEN }}
        run: |
          VERSION="v${{ steps.get_version.outputs.version }}"

          CHANGELOG_TEXT=$(uv run --with git-cliff git-cliff \
            --github-repo "${{ github.repository }}" \
            --github-token "${{ secrets.GITHUB_TOKEN }}" \
            --tag "$VERSION")

          git config user.name "github-actions[bot]"
          git config user.email "41898282+github-actions[bot]@://github.com"

          git tag -a "$VERSION" -m "Deployed: ${{ steps.parse_matrix.outputs.deploy_apps }}"
          git push origin "$VERSION"

          echo "$CHANGELOG_TEXT" | gh release create "$VERSION" \
            --target "${{ secrets.parse_matrix.outputs.sha }}" \
            --title "Deployment Release Train $VERSION" \
            --notes-file -

      - name: Post Execution Summary & Fast-Forward Branch
        env:
          GH_TOKEN: ${{ secrets.GITHUB_TOKEN }}
        run: |
          PR_NUM="${{ steps.parse_matrix.outputs.pr_number }}"
          VERSION="v${{ steps.get_version.outputs.version }}"

          SUMMARY_COMMENT="### ✅ Deployment Train Successful\n- **Release Version:** \`$VERSION\`\n- **Target Server Env:** \`${{ github.event.inputs.environment }}\`\n- **Apps Sync'd:** \`${{ steps.parse_matrix.outputs.deploy_apps }}\`\n\nBranch fast-forwarded. Closing tracking window."
          gh pr comment "$PR_NUM" --body "$SUMMARY_COMMENT"

          git config user.name "github-actions[bot]"
          git config user.email "41898282+github-actions[bot]@://github.com"

          git fetch origin release/production
          git checkout release/production
          git merge ${{ steps.parse_matrix.outputs.sha }} --ff-only
          git push origin release/production
```

## 3. Step-by-Step Step Breakdown

When the deployment train button is pushed, the engine processes these isolated stages sequentially:

1. Gatehouse Discovery: The script queries the GitHub API for an open pull request where `base == release/production` and `head == main [INDEX]`. It locks onto the active PR number and the specific target commit SHA [INDEX].
2. Label Extraction & Matrix Isolation: It scans the active labels on that specific PR [INDEX]. Any label string matching deploy:<app_name> has its prefix stripped and is aggregated into a space-separated deployment list.
3. Directory Verification: The file system is parsed locally ([ ! -d "apps/$app" ]). If an operator made a typo adding a label (e.g., deploy:app-onee), the pipeline flags the error, halts execution, and throws a safe exit status before contacting any servers.
4. SSH Safe Injection: The environment secrets SSH_PRIVATE_KEY and SERVER_HOST are extracted from encrypted memory storage. Host scanning (ssh-keyscan) populates the runtime configuration to prevent blind SSH prompt hanging during connections.
5. Target Synchronization (rsync): The engine loops through authorized targets. It runs an atomic rsync operation that transfers files cleanly, drops remote files no longer found locally (--delete), and skips python memory garbage footprints via --exclude.
6. CalVer Calculation Suffix: The script determines the current date and appends a .0 suffix (e.g., 2026.10.26.0). If multiple deployment trains are run on the same calendar date, a check loop detects the existing tag and bumps the patch integer incrementally (.1, .2, etc.).
7. Release Publishing via uv run: The script triggers git-cliff on the fly using uv run [INDEX], binding it to the live GitHub repository token. The generated markdown notes are piped straight into gh release create to populate the native GitHub Releases dashboard without modifying the code layout.
8. Fast-Forward Linear Close: The local branch release/production checks out the snapshot and forces a fast-forward merge up to the exact target SHA. It pushes the branch back to GitHub. Because release/production is now identical to main, GitHub inherently flags the Release PR as fully satisfied and closes it automatically.

## 4. Operational Recovery & Edge-Case Playbooks

### Case A: A bug is detected last-minute before deployment

• The Situation: Developer A has authorized app_one via a label. A bug is found before the operator runs the deploy script.
• The Fix: Simply navigate to the open Release Coordinator PR page on GitHub, click the gear icon next to Labels, and uncheck the deploy:app_one label [INDEX]. The next execution train will skip it entirely [INDEX].

### Case B: Developer B accidentally removes Developer A's label and a deploy occurs

• The Situation: Developer B accidentally removes deploy:app_one right before the train runs. app_two deploys successfully, release/production fast-forwards, and the Release PR closes automatically. app_one's code is merged, but its changes were skipped during the server file transfer loop.
• The Recovery Flow:
 1. Go to Actions -> Release PR Manager -> Click Run workflow to manually force-open a new Release Coordinator PR.
 2. The new PR will show that the code changes are waiting on the branch delta.
 3. Add the deploy:app_one label back onto the new PR thread.
 4. Run the core deployment train again. rsync will push the missing files to the server safely.

### Case C: Total Rollback Required (Emergency State Recovery)

• The Situation: A major breaking structural issue occurs across the monorepo data apps, and you must revert your production environment to a previous working day's version immediately.
• The Recovery Flow:
Because the system relies completely on an idempotent rsync mechanism, you can roll back the server using standard Git CLI commands directly from your local terminal or a secondary helper workflow:

```bash
# 1. Fetch your history and checkout the previous known stable tag locally
git fetch --tags
git checkout tags/v2026.10.25.0

# 2. Re-run your manual rsync sync loop to overwrite the broken host folders
rsync -az --delete --exclude='__pycache__/' --exclude='.venv/' \
  apps/app_one/ user@host:/var/www/apps/app_one/
```

## 5. Prerequisites & Environment Setup

To activate the infrastructure engine, ensure the following settings are configured:

1. Repository Target Branch: Create a branch named exactly release/production and push it to your remote repository.
2. GitHub Repository Actions Secrets: Navigate to Settings -> Secrets and variables -> Actions and populate the following keys:
 • SSH_PRIVATE_KEY: Your deployment private SSH key.
 • SERVER_HOST: The IP address or domain name of your application server host.
 • SERVER_USER: The username used to log in over SSH (e.g., ubuntu, deploy).
 • SERVER_DEST_DIR: The root destination path on the server where the apps directory resides (e.g., /var/www/apps).
3. Repository Labels: In the Issues/PR dashboard, create color-coded labels matching your monorepo directories (e.g., deploy:app_one, deploy:app_two).
