# `README.md`

```markdown
# Deployment Train

Atomic, label-driven deployment for the monorepo.

One Deployment Pull Request coordinates production. Dev and test are direct. Production promotes what dev and test already proved. **Build once. Promote everywhere.**

## Contents

- [Architecture](#architecture)
- [Environments](#environments)
- [Repository layout](#repository-layout)
- [One-time setup](#one-time-setup)
- [How a deploy works](#how-a-deploy-works)
- [Developer guide](#developer-guide)
- [Deployer guide](#deployer-guide)
- [Rollback and undo](#rollback-and-undo)
- [Troubleshooting](#troubleshooting)
- [File reference](#file-reference)

---

## Architecture

``` txt

                 Dispatch: environment, branch, apps, force_build
                                  │
                                  ▼
                          deploy-pipeline.yml
                                  │
     ┌────────────────────────────┼────────────────────────────────┐
     ▼                            ▼                                ▼
  resolve                       build                       (matrix × apps)

- branch → SHA                - per-app artifact_hash         │
- auto → apps                 - build if missing              │
- artifact_hash per app       - upload to S3                  │
- version_tag (PROD only)     - verify + GC                   │
     │                            │                           │
     └────────────┬───────────────┴───────────────────────────┘
                  │
     ┌────────────┼──────────────────────────────────────────┐
     ▼            ▼                                          ▼
  deploy_dev    deploy_test                              deploy_prod
  (cd.yaml)     (cd.yaml)                                (cd.yaml)
     │            │                                          │
     ▼            ▼                                          ▼
  /opt/deploy  /opt/deploy                              /opt/deploy
  dev-server   test-server                              prod-server
                  │
                  ▼
              finalize_prod
              - write deploy/production/<app> tags
              - update release/production bookmark
              - remove consumed labels

```

Five workflows:

| Workflow | Trigger | Purpose |
| --- | --- | --- |
| `deploy-pipeline.yml` | `workflow_dispatch` | Orchestrator. Resolve, build, deploy env-by-env. |
| `cd.yaml` | `workflow_call` | Deploy one environment from pre-built artifacts. |
| `_build-and-publish.yml` | `workflow_call` | Build one PEX, upload to S3, verify, GC. |
| `release-pr-manager.yml` | `push:main`, PR events on `release/production` | Ensure the Deployment PR exists; suggest labels; refresh dashboard. |
| `undo-commit.yml` | `workflow_dispatch` | Revert a merged PR on `main`. |

**Design invariants.** Read these before changing any workflow.

- **Build once per content hash.** The S3 key is `artifact_hash` — a SHA-256 of the app code, `shared/`, `cicd/`, and `uv.lock` at the deployed commit. Same content → same hash → same key → build is reused. This holds across squash-merges.
- **S3 is the source of truth for artifacts.** The deploy host never sees a raw git checkout.
- **The symlink swap uses `rename(2)`.** No window where `live` is missing.
- **Only production writes state.** One moving tag per app: `deploy/production/<app>`. Dev and test are stateless.
- **Labels are a suggestion, not an authorization.** The `Run workflow` click is the authorization.
- **Tags record intent, not health.** `deploy/production/foo = abc123` means "abc123 was rsync'd and swapped." Health is the monitoring system's job.

---

## Environments

| | **DEV** | **TEST** | **PROD** |
| --- | --- | --- | --- |
| Purpose | "does it start?" | "does it work together?" | "ship it" |
| Any branch | ✅ | ✅ | ❌ main only |
| `auto` source | git diff vs main | git diff vs main | PR labels |
| Tags written | — | — | `deploy/production/<app>` |
| Deployment PR | — | — | dashboard + labels |
| Folder name on host | `<artifact_hash>` | `<artifact_hash>` | `<version_tag>` |
| Config overrides | `keep_releases: 3` | `keep_releases: 5` | `keep_releases: 10` |

A dispatch with `environment=production` runs all three stages on the same artifact. A dispatch with `environment=dev` runs only dev. A dispatch with `environment=test` runs dev then test.

---

## Repository layout

``` md

.github/
├── deploy-config.json              # structural constants (branches, dirs, formats)
├── actions/
│   ├── build-pex/                  # composite: build deps.pex + <app>.pex
│   ├── python-env/                 # composite: Python + uv, with skip-sync
│   └── setup-ssh/                  # composite: write key, add host to known_hosts
└── workflows/
    ├── deploy-pipeline.yml         # orchestrator
    ├── cd.yaml                     # per-environment deploy (atomic swap)
    ├──_build-and-publish.yml      # reusable build
    ├── release-pr-manager.yml      # dashboard + label suggestions
    └── undo-commit.yml             # git revert
apps/
  ingestion/{src,pyproject.toml}
  transformation/{src,pyproject.toml}
cicd/
  python.version
  uv.version
shared/
uv.lock

```

An **app** is any directory under `apps/` that contains a `src/` folder and a `pyproject.toml`. There is no registry — the app list is `ls apps/`.

---

## One-time setup

### 1. Provision the artifact bucket

One bucket, one prefix (`artifacts/`). All environments read from it.

- **Name:** `<org>-deployments` — e.g. `acme-deployments`.
- **Region:** any; set it in `deploy-config.json` under `aws.region`.
- **Lifecycle:** a rule to expire objects after 90 days, as a backup for CI GC.
- **Permissions:** `s3:PutObject`, `s3:GetObject`, `s3:DeleteObject`, `s3:ListBucket` on this bucket only.

Provision with Terraform, CDK, or a one-time `aws s3 mb`. **CI must not create the bucket.**

### 2. Prepare the three deploy hosts

For each of `dev-server`, `test-server`, `prod-server`:

```bash
sudo useradd -m -s /bin/bash deploy
sudo mkdir -p /opt/deploy
sudo chown deploy:deploy /opt/deploy
sudo -u deploy mkdir -p /opt/deploy/.ssh
```

The `deploy` user needs `aws` CLI v2, `rsync`, and `python3` on the `PATH`.

### 3. Generate one SSH key per environment

```bash
ssh-keygen -t ed25519 -C "deploy-dev"  -f deploy_key_dev  -N ""
ssh-keygen -t ed25519 -C "deploy-test" -f deploy_key_test -N ""
ssh-keygen -t ed25519 -C "deploy-prod" -f deploy_key_prod -N ""
```

Append each public half to the corresponding host's `/home/deploy/.ssh/authorized_keys`. Store each private half as the `SSH_PRIVATE_KEY` secret in the matching GitHub Environment.

### 4. Create three GitHub Environments

Settings → Environments → **New environment**: `dev`, `test`, `production`.

For each, set these **environment-scoped secrets**:

| Secret | Value |
| --- | --- |
| `SSH_PRIVATE_KEY` | that environment's private key |
| `SSH_HOST` | hostname or IP |
| `SSH_USER` | `deploy` |
| `SSH_PORT` | `22` |

For `production`, add **Deployment branches: `main`** to prevent mis-targeted runs. Approval reviewers are optional.

### 5. Set repository-level secrets and variables

**Secrets** (repository scope):

| Name | Value |
| --- | --- |
| `AWS_ACCESS_KEY_ID` | AWS access key (or use OIDC; see below) |
| `AWS_SECRET_ACCESS_KEY` | AWS secret key |

**Variables** (repository scope):

| Name | Value |
| --- | --- |
| `S3_BUCKET` | e.g. `acme-deployments` |
| `S3_ENDPOINT_URL` | leave empty for AWS; set for LocalStack/MinIO/R2 |

If you use AWS with OIDC, **do not set** `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY`. Add `aws-actions/configure-aws-credentials` as the first step in `_build-and-publish.yml` and `cd.yaml`.

### 6. Fill `deploy-config.json`

`.github/deploy-config.json` holds every structural constant: branch names, directory names, label prefix, S3 prefix, host path, keep counts, AWS region. Environment-specific overrides live under `environments.<env>` — anything not overridden falls back to the top-level default.

### 7. Add prerequisite files

- `cicd/python.version` — e.g. `3.11`
- `cicd/uv.version` — e.g. `0.5.14`

If you run `uv sync` (default in the `python-env` composite), the repo root needs `pyproject.toml` and `uv.lock`.

### 8. Create the `release/production` branch

```bash
git checkout -b release/production main
git push -u origin release/production
```

Branch protection on `release/production`: **do not allow direct pushes.** Only `deploy-pipeline.yml` updates it (force-push to the deployed SHA).

### 9. Create the `deploy:<app>` labels

Settings → Labels → create one per app:

- `deploy:ingestion`
- `deploy:transformation`
- …

The dashboard references these. Without them, apps appear as `🛑 skip`.

### 10. Create the Deployment PR (once)

First run of `release-pr-manager.yml` (on any `push:main`) creates it. Or by hand:

```bash
gh pr create --base release/production --head main \
  --title "🚂 Production Deployment Train Queue"
```

---

## How a deploy works

### Dispatch

The only entry point:

```txt
Actions → Deploy Pipeline → Run workflow
  environment:  dev | test | production
  branch:       any branch (production requires main)
  apps:         auto | all | comma-separated list
  force_build:  false (default) | true
```

### What each activity does

1. **`resolve`** — reads `.github/deploy-config.json`; resolves the input branch to a SHA; resolves `apps` (auto rule per [Environments](#environments)); computes `artifact_hash` per app (see [Artifact reuse](#artifact-reuse)); computes `version_tag` (vYYYY.MM.DD.N). Fetches the Deployment PR labels if `branch=main`.

2. **`build`** — matrix over resolved apps. Each app: check S3 for `artifacts/<app>/<artifact_hash>/`; if present, skip; otherwise build, upload, verify checksum, GC old releases.

3. **`deploy_dev`** — `cd.yaml` with `environment=dev`. Matrix over apps, `max-parallel: 1`. Each app: download from S3, rsync into `/opt/deploy/<app>/versions/<app>_<artifact_hash>/`, atomic `mv -Tf` swap. `--link-dest` against the current live folder so unchanged `deps.pex` is hard-linked, not transferred.

4. **`deploy_test`** — same as dev, `environment=test`. Only runs if the `environment` input is `test` or `production`.

5. **`deploy_prod`** — same as dev, `environment=production`, `version_tag` (vYYYY.MM.DD.N) as the folder name. Only runs if the `environment` input is `production`.

6. **`finalize_prod`** — writes `deploy/production/<app>` tags, force-updates `release/production` to the deployed SHA, removes consumed `deploy:<app>` labels from the Deployment PR.

### Cascade

The `needs:` chain enforces order: `deploy_test` needs `deploy_dev`; `deploy_prod` needs `deploy_test`. If any activity fails, downstream stages do not run. Every activity deploys the same `artifact_hash` — so "test succeeded, then prod ran" means "prod deployed the exact bytes test validated."

### Artifact reuse

The S3 key for an app's artifact is `artifacts/<app>/<artifact_hash>/`, where `artifact_hash` is a content hash:

``` txt
sha256(
  tree(<sha>:apps/<app>) + tree(<sha>:shared) +
  tree(<sha>:cicd)       + tree(<sha>:uv.lock)
)[:12]
```

It is deterministic on **content**, not on the commit SHA. Two commits with identical app code, shared code, toolchain versions, and lockfile produce the same `artifact_hash` — even after a squash-merge.

For a normal promotion (merge first, then deploy each activity from `main`):

``` txt
Dispatch dev  (sha=D) → build hash(D)  → deploy to dev
Dispatch test (sha=D) → artifact exists → reuse → deploy to test
Dispatch prod (sha=D) → artifact exists → reuse → deploy to prod
```

One build. Three deploys. Same bytes.

For a feature preview followed by promotion:

``` txt
Dispatch dev  (branch=feature-x, sha=C) → build hash(content-of-C) → dev
Merge feature-x to main (squash → sha=D, same trees as C)
Dispatch test (branch=main, sha=D)      → artifact exists → reuse → test
Dispatch prod (branch=main, sha=D)      → artifact exists → reuse → prod
```

Still one build. `hash(content-of-C)` equals `hash(content-of-D)` because the trees are identical. CAS lets the feature preview reuse its artifact for the production promotion.

**Force a rebuild** (rare — toolchain change, suspected corruption):

``` txt
Actions → Deploy Pipeline → Run workflow → force_build: true
```

Rebuilds every app in the dispatch, overwriting the existing S3 objects.

### The Deployment PR (production only)

The dashboard shows one row per app: current PROD state (how many commits behind `main`) and whether the app is in this deployment (`🚀 deploy` vs `🛑 skip`). Labels auto-suggest on `push:main`; the deployer adjusts them; `apps=auto` reads them at dispatch time.

**Labels are a suggestion, not an authorization.** The click is the authorization.

---

## Developer guide

You merge to `main`. You do not deploy.

### Day-to-day

1. Branch off `main`. Push. Open a PR. Get it **squash-merged**.
2. That is it. The dashboard updates within a minute of the merge.

### Testing on dev

1. Push your feature branch (`git push origin feature-x`).
2. Actions → **Deploy Pipeline** → Run workflow:

   ``` txt
   environment: dev
   branch:      feature-x
   apps:        auto
   ```

3. Test on the dev server. Push more commits, redeploy. `main` is not touched.

`apps` override examples:

| Intent | `apps` input |
| --- | --- |
| Apps my branch touched | `auto` |
| One specific app | `foo` |
| A coupled pair | `foo,bar` |
| Everything | `all` |

### Testing on test

Same as dev, but `environment: test`. Both dev and test deploy (cascade). Same branch, same SHA, same artifact.

### When something breaks in production

Two operations, both deployed by the deployer:

- **Undo the code** — `Actions → Undo Commit → Run workflow` with the PR number. Reverts on `main`. Does not deploy. The next pipeline run ships the revert.
- **Roll back the server** — restore a previous version folder on the host (`mv -Tf`). Not yet implemented as a workflow; see [Rollback and undo](#rollback-and-undo).

### Conventions

- **One app per PR where possible.** A PR touching `apps/foo` and `apps/bar` adds both labels on merge. Correct if coupled; split otherwise.
- **Do not commit build artifacts.** `deps.pex` and `<app>.pex` are generated in CI.
- **Do not push to `release/production` directly.** Branch protection should block it.

---

## Deployer guide

You press the button. Three checks before each production deploy.

### Three checks before pressing `Run workflow`

1. **Dashboard** — open the Deployment PR. Verify the table matches intent.
2. **Labels** — remove any `deploy:<app>` you do not want to ship. Add any missing ones.
3. **Diff** — Files changed. You are the last gate.

### Running a production deploy

``` txt
Actions → Deploy Pipeline → Run workflow
  environment: production
  branch:      main
  apps:        auto
```

The workflow pauses at the `production` Environment if you configured required reviewers.

### Watch the run

| Job | Look for |
| --- | --- |
| `resolve` | `Apps: ...` line matches your labels |
| `build` | `✅ Artifact exists → skip` or `🛡️ S3 Integrity: PASSED` |
| `deploy_dev` / `deploy_test` / `deploy_prod` | Each cell ends with a symlink swap |
| `finalize_prod` | Tags pushed, labels removed |

### If a activity fails

- `resolve` / `build` — no deployments happened. Fix and re-run.
- `deploy_dev` or `deploy_test` — production was not attempted. Fix and re-run.
- `deploy_prod` — apps deployed before the failure are live. Apps after are not. Fix forward (new commit → new pipeline) or roll back the deployed ones.
- `finalize_prod` — deploy succeeded; bookkeeping failed. Re-run just that job. It is idempotent.

### Do not do

- SSH into the host to "fix" production. Use the workflows.
- Delete version folders by hand. GC keeps N (per `deploy-config.json`).
- Push to `release/production` directly. The pipeline owns it.
- Run `environment=production` with `branch != main`. The workflow blocks it.
- Delete a `deploy/production/<app>` tag. If it is wrong, **move** it (`git tag -f` + `git push -f`).

---

## Rollback and undo

Two distinct operations. Both may be needed.

### Undo a code change (git)

``` txt
Actions → Undo Commit → Run workflow
  pr_number: <the merged PR>
```

Reverts on `main`. **Production is not updated.** Run the pipeline (`environment=production`, `branch=main`, `apps=auto`) to ship the revert.

The workflow is squash-merge aware: it detects a true merge commit (two parents) versus a squash commit (one parent), and uses `-m 1` only for the former.

### Roll back an artifact on the server

Restore the `live` symlink to a previous version folder. Does not touch git.

Not yet wrapped in a workflow. Manual:

```bash
ssh deploy@prod-server
cd /opt/deploy/<app>
ls -1t versions/                  # newest first
ln -sfn versions/<app>_<target> live_tmp
mv -Tf live_tmp live
```

Then update the tag so the dashboard matches reality:

```bash
git tag -f deploy/production/<app> <target_sha>
git push -f origin deploy/production/<app>
```

A `rollback-server.yml` wrapper is planned.

### Never

- `git reset --hard` on `main`
- `git push --force` to `main`
- Delete a `deploy/production/<app>` tag

---

## Troubleshooting

### "No Deployment PR"

Reopen it or create a new one:

```bash
gh pr create --base release/production --head main \
  --title "🚂 Production Deployment Train Queue"
```

The next `push:main` event populates the dashboard.

### "Unknown app: 'foo'"

The `apps` input contains an app not under `apps/`. The error lists valid apps.

### "Production deploys must come from 'main'"

You passed `branch: feature-x` with `environment: production`. Use `branch: main`.

### "S3 integrity mismatch"

Upload completed but checksum differed. Re-run the pipeline — the artifact will be rebuilt because the S3 check now finds an incomplete artifact (`deps.pex` or `<app>.pex` missing).

### "Permission denied (publickey)"

`SSH_PRIVATE_KEY` is missing or wrong for **this** environment. Check the environment-scoped secret for the env you are deploying to.

### `aws: command not found` on host

```bash
sudo -u deploy bash -lc 'which aws'
```

Install AWS CLI v2 for the `deploy` user.

### Deploys are slow for small changes

If `deps.pex` (often 100 MB) is transferred each time, `--link-dest` is not taking effect. Causes:

- First deploy on a fresh host: expected.
- A dependency changed: expected, the new `deps.pex` must be shipped.
- `--link-dest` not passed: check the rsync command line in the log.

### Dashboard stale

The dashboard is rebuilt by `release-pr-manager.yml` on `push:main` or PR events. If stale, open the run log.

### Production-only runs redeploy to dev and test

**Intended.** `environment=production` promotes the same artifact through dev → test → prod. Dev and test servers converge on the same code. If you want to keep iterating on dev after a promotion, run a new `environment=dev` dispatch with your feature branch.

### Build skips when it should rebuild

The skip check looks for `artifacts/<app>/<artifact_hash>/deps.pex` and `<app>.pex`. If both exist, the build is skipped. To force a rebuild:

``` txt
Actions → Deploy Pipeline → Run workflow → force_build: true
```

### `artifact_hash` does not change when I expect it to

`artifact_hash` is computed from the trees of `apps/<app>`, `shared`, `cicd`, and `uv.lock`. A change outside these paths (docs, other apps) does not affect the hash for this app — and that is intentional. If you want a change to trigger a rebuild, it must land in one of those paths, or you must use `force_build: true`.

---

## File reference

| File | Purpose |
| --- | --- |
| `.github/deploy-config.json` | Structural constants (branches, dirs, formats, env overrides). |
| `.github/workflows/deploy-pipeline.yml` | Orchestrator. Resolve → build → deploy × 3 → finalize. |
| `.github/workflows/cd.yaml` | Deploy one environment (atomic swap per app). |
| `.github/workflows/_build-and-publish.yml` | Build one PEX, upload to S3, verify, GC. |
| `.github/workflows/release-pr-manager.yml` | Ensure Deployment PR; suggest labels; refresh dashboard. |
| `.github/workflows/undo-commit.yml` | Revert a merged PR on `main`. |
| `.github/actions/build-pex` | Composite: build `deps.pex` + `<app>.pex`. |
| `.github/actions/python-env` | Composite: Python + uv, with `skip-sync`. |
| `.github/actions/setup-ssh` | Composite: write key, add host to `known_hosts`. |
| `cicd/python.version` | Python version for runners. |
| `cicd/uv.version` | `uv` version for runners. |

---

## What changed vs the previous README

| Section | Change |
| --- | --- |
| Architecture diagram | Build is now a top-level activity; `cd.yaml` is deploy-only; no `_atomic-deploy.yml` |
| Workflow list | Five workflows (was six); `_atomic-deploy.yml` removed |
| Invariants | Added "build once per content hash" |
| Environments table | Added `artifact_hash` vs `version_tag` folder naming per env |
| How a deploy works | Rewrote activity-by-activity descriptions; added `force_build` |
| **Artifact reuse** | New section — CAS concept, normal promotion trace, feature-preview trace, `force_build` |
| Developer guide | Added "squash-merged" emphasis; added `force_build` context |
| Deployer guide | Added `force_build`; `build` job now shows skip or PASSED |
| Rollback and undo | Noted squash-merge detection in `undo-commit.yml` |
| Troubleshooting | Added "build skips when it should rebuild" and "`artifact_hash` does not change when I expect it to" |
| File reference | `_atomic-deploy.yml` removed |
