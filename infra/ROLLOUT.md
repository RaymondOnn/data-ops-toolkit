# Deployment Rollout Plan

A phased plan to build and validate the deployment train locally, end to end, without an AWS account.

---

## Purpose

This document is the single source of truth for **how the deployment train is built, validated, and extended**. It exists because the design is complete but the implementation is not, and building it in the wrong order costs weeks.

Read this document before starting any phase. Update it as each phase completes.

---

## Scope and non-goals

**Scope.** Build a working, demonstrable deployment pipeline that:

- Builds an artifact once, deterministically, from a content-addressable identifier.
- Stores it in an S3-compatible store.
- Deploys it atomically to three environment targets using `rsync --link-dest` and `rename(2)`.
- Simulates the entire GitHub Actions lifecycle locally using `act`.

**Non-goals (explicitly out of scope, documented in "Deferred" section below):**

- Real AWS deployment.
- Real GitHub PR dashboard.
- Terraform-in-CI.
- Approval gates, per-environment OIDC roles, production monitoring.

The reference is about **the deployment mechanism**, not the org's production process. The mechanism is: deterministic artifact → S3-substitute → SSH → atomic swap. That runs locally. Everything else is plumbing.

---

## Constraints

| Constraint | Implication | Substitute |
|---|---|---|
| No AWS account | No real IAM, no real S3 | **MinIO** for S3; **`act-oidc-provider`** for OIDC; static MinIO credentials |
| No real servers | Cannot SSH into EC2 | **Docker containers** running `openssh-server` + `rsync` |
| No real GitHub trigger | `workflow_dispatch` cannot fire from GitHub | **`act`** runs the workflow locally |
| No real PR API | `gh pr` commands fail locally | **Skip** `release-pr-manager.yml` and `undo-commit.yml`; mock or defer |

None of these constraints change the deploy mechanism. They change the **providers** of S3, SSH, OIDC, and workflow dispatch. The workflow code stays the same shape; only the endpoints and credentials change.

---

## Prerequisites

All boxes must be checked before Phase 1 begins.

- [ ] **Docker** installed (`docker --version`) and the daemon is running (`docker ps`)
- [ ] **`act`** installed (`act --version`) — https://github.com/nektos/act
- [ ] **`act-oidc-provider`** image pulled (`docker pull ghcr.io/nektos/act-oidc-provider:latest`)
- [ ] **`mc`** (MinIO client) installed (`mc --version`) — or plan to use `aws s3` with `--endpoint-url`
- [ ] **`rsync`** on host (for debugging from your laptop)
- [ ] **`ssh`** on host
- [ ] **`jq`** on host
- [ ] **`terraform`** installed (`terraform version` ≥ 1.6) — only needed if you do Phase 6
- [ ] **Ports free** on `localhost`: `9000` (MinIO API), `9001` (MinIO console), `8080` (act-oidc-provider), `2222`, `2223`, `2224` (SSH for dev/test/prod)
- [ ] **At least one app** under `apps/<name>/` that builds (`build-pex` composite produces `.pex` files)
- [ ] **Local checkout** of the repo with `.github/workflows/` present

If any box is unchecked, that is Phase 0's first task.

---

## Phase 0 — Inventory (1–2 hours)

**Goal.** Know exactly what exists locally, what's missing, and what's real. No code written.

### Tasks

- [ ] Create `docs/INVENTORY.md`.
- [ ] For each app under `apps/<name>/`: does it build? Does `build-pex` produce `<name>.pex` and `deps.pex`? Does `pyproject.toml` exist? Does `src/` exist?
- [ ] For each existing infra directory (`apps/<name>/infra/`): what's stubbed, what's real, what was last applied?
- [ ] For `.github/workflows/`: which files currently exist? Which of them are designed but not yet implemented? Cross-check against the design.
- [ ] For `.github/actions/`: which composites exist? `build-pex`, `python-env`, `setup-ssh` — do all three work locally?
- [ ] For local Docker: `docker images` — which images are pulled? Which are needed?
- [ ] For local files: is there a `docker-compose*.yml` anywhere? Is there a `Makefile` or `scripts/` directory?
- [ ] Write down: what is on your laptop that would be lost if it died? (Uncommitted work, `.tfstate` files, local `.env` files.)

### Definition of done

You can read `docs/INVENTORY.md` and answer "what do I have?" and "what am I missing?" without opening any other file.

### What NOT to do

- Do not install anything yet. The inventory is about *seeing*, not *fixing*.
- Do not start writing workflows.

---

## Phase 1 — Local bootstrap (3–5 hours)

**Goal.** Stand up the substitute infrastructure: MinIO (S3), `act-oidc-provider` (OIDC), and three SSH-able Docker containers that act as dev/test/prod servers.

### Tasks

**1a. Directory structure**

- [ ] Create `infra/local/`.
- [ ] Add `infra/local/docker-compose.bootstrap.yml` (MinIO + act-oidc-provider).
- [ ] Add `infra/local/docker-compose.servers.yml` (dev-server, test-server, prod-server).
- [ ] Add `infra/local/README.md` documenting the whole local stack.

**1b. MinIO**

- [ ] `docker-compose.bootstrap.yml` starts MinIO on ports 9000/9001.
- [ ] `docker-compose up -d`; visit `http://localhost:9001`, log in with the default credentials from the compose file.
- [ ] Create the bucket `artifacts` via the MinIO console or `mc mb local/artifacts`.
- [ ] Save credentials to `.env.local` (gitignored). Defaults: `minioadmin` / `minioadmin` — fine for local.

**1c. `act-oidc-provider`**

- [ ] Start `act-oidc-provider` in the same compose file on port 8080.
- [ ] Verify: `curl http://localhost:8080/.well-known/openid-configuration` returns a JSON discovery document.
- [ ] Document in `infra/local/README.md`: "This is what `act` will use as `ACTIONS_ID_TOKEN_REQUEST_URL`."

**1d. SSH server containers**

- [ ] `docker-compose.servers.yml` defines three services: `dev-server` (port 2222), `test-server` (port 2223), `prod-server` (port 2224).
- [ ] Each container:
  - Base image `ubuntu:22.04` or `debian:bookworm-slim`.
  - Installs `openssh-server`, `rsync`, `python3`, `mc` (MinIO client), `jq`.
  - Creates a `deploy` user.
  - Mounts an SSH public key (from `infra/local/keys/id_ed25519.pub`) into `deploy`'s `authorized_keys`.
  - Creates `/opt/deploy/` owned by `deploy`.
  - Exposes port 22 (mapped to 2222/2223/2224 on host).
- [ ] Generate a local SSH key pair: `ssh-keygen -t ed25519 -f infra/local/keys/id_ed25519 -N ""`.
- [ ] `docker-compose up -d`; verify with `ssh -p 2222 deploy@localhost 'echo ok'`.

**1e. `act` wiring**

- [ ] Create `.actrc` in repo root with: `--container-architecture linux/amd64` and any other flags needed.
- [ ] Create `.env.local` with MinIO and act-oidc-provider settings:
