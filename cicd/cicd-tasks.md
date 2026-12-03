# Remaining Tasks

Consolidated list of what's left after the working end-to-end deploy under `act` (Phase 2 complete).

## P0 — Blocks the pipeline from running end-to-end

- [ ] **Fix `rollback.yaml` or delete it.** Current file targets an old architecture (`/opt/deploy/current_deps.pex`, `secrets.SSH_HOST`, port 2222, `staging` env, missing `scripts/verify_ssh.sh`). Either:
  - Rewrite to match `_atomic-deploy.yml`: read `ssh_host`/`ssh_port`/`app_server_dest` from `deploy-config.json`, inputs `app_name`/`environment`/`target_version`, do `ln -sfn ... && mv -Tf` on `live`, optionally move `deploy/production/<app>` tag back.
  - Or delete it and document the manual rollback in `README.md` (three `ssh` commands).

- [ ] **Remove `s3_artifacts_prefix` from `cd.yaml`'s `build` job.** The line `s3_artifacts_prefix: ${{ needs.resolve.outputs.s3_prefix }}` passes an input that `_build-and-publish.yml` no longer declares. Fails on real GitHub ("input not defined in referenced workflow"). One-line delete.

- [ ] **Verify `cd.yaml` `resolve.outputs` has no `s3_prefix`.** Already removed in latest version — confirm.

- [ ] **Update `_build-and-publish.yml` header comment.** Doc block still says `s3_artifacts_prefix` is an input. Cosmetic, no runtime effect.

- [ ] **Test `cd.yaml` end-to-end under `act`.** Use `environment=dev`, `branch=main`, `apps=<explicit>` (not `auto`). This is the milestone.

- [ ] **Delete `.github/workflows/_test-deploy.yml`** after `cd.yaml` works end-to-end.

## P1 — Needed for the pipeline to be trustworthy

- [ ] **Write `run-act-pipeline.sh`.** Sibling to `run-act-deploy.sh`. Calls `cd.yaml` with `--var S3_ENDPOINT_URL=...`, `--var S3_BUCKET=...`, `--secret GITHUB_TOKEN=dummy`, and explicit `apps=<name>`. `apps=auto` requires `gh` and cannot run under `act`.

- [ ] **Fix `release-pr-manager.yml` "How to deploy" text.** Says "Deployment Train". Should say "Deploy Pipeline" (matches `cd.yaml`'s `name:`).

- [ ] **Align `finalize_prod`'s label removal with `needs.deploy_prod.outputs`** if `fail-fast: false` is ever added to the deploy matrix. Today `fail-fast: true` makes this safe. Note for later.

- [ ] **Update `README.md`.** Three sections:
  - File names: `cd.yaml`, `_deploy.yml`, `_atomic-deploy.yml`, `release-pr-manager.yml`, `undo-commit.yml`
  - Environment table: `dev | test | production` (currently says `staging`)
  - Artifact-reuse section: verify it matches `cd.yaml`'s CAS computation (SHA256 of concatenated tree hashes, first 12 chars)

- [ ] **Make `release-pr-manager.yml` read `deploy-config.json`.** Currently hardcodes `apps/`, `main`, `release/production`, `deploy:`. Consistency fix, not correctness. Do when you have a reason.

- [ ] **Make `undo-commit.yml` read `deploy-config.json`.** Hardcodes `main` (`ref: main`, `git push origin main`). Same reasoning.

- [ ] **Add `.deploy-freeze/` support to `cd.yaml`'s `resolve`.** Optional:
  ```bash
  if [ -f ".deploy-freeze/${ENV}" ]; then
    echo "❌ ${ENV} deploys are frozen:"; cat ".deploy-freeze/${ENV}"; exit 1
  fi
  ```

## P2 — Terraform infrastructure

- [ ] **Create `infra/bootstrap/`** — applied once from laptop, never by CI.
  - `versions.tf` — Terraform + AWS provider pins
  - `main.tf` — S3 bucket for state, DynamoDB table for lock
  - `oidc.tf` — GitHub OIDC provider + IAM role (trusting `repo:ORG/REPO:environment:*`)
  - `outputs.tf` — role ARN
  - Chicken-and-egg: CI cannot create the credentials CI uses.

- [ ] **Write `.github/workflows/infra-terraform.yml`** — plan on PR, apply on main.
  - `discover` job: find terraform roots under `infra/environments/`, exclude `local/`
  - `plan` job (on PR): `terraform plan`, post as PR comment
  - `apply` job (on main push, or `workflow_dispatch`): `terraform apply -auto-approve`, `environment: production` for approval gate, `max-parallel: 1`
  - Assumes `infra/bootstrap/` has run (state bucket, OIDC provider exist)

- [ ] **Migrate `environments/dev/terraform/` and `environments/prod/terraform/` to real AWS.** Today only `local/` has real Terraform. Copy `local/terraform/` structure, add `backend "s3"`, remove `endpoints { }`, adjust `terraform.tfvars`, apply once locally, then `infra-terraform.yml` takes over.

## P3 — Nice to have

- [ ] **Add self-test to `ensure-bash-commands` composite.** After install, verify each command in `${{ inputs.commands }}` is present. Prevents the "empty input → silent success" bug that caused one earlier failure.

- [ ] **Write `docs/INCIDENTS.md`.** Three procedures:
  - Undo a commit (`undo-commit.yml` with `pr_number`)
  - Rollback a server (`ssh` + `mv -Tf`, three commands)
  - Rollback + redeploy (the combination)
  - Note: no monitoring yet — known gap

- [ ] **Update `docs/ROLLOUT.md`** if tracked. Mark Phase 2 complete (three green runs of `run_tests.sh`). Phase 3 (test/prod deploy) is next.

- [ ] **Document OIDC migration** in `docs/OIDC.md`. Even though not implemented yet, capture:
  - Single role (not per-env), trust `ref:refs/heads/main`
  - Replaces static `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY`
  - `id-token: write` permission required
  - Floci's OIDC support is uncertain — verify before relying on it locally

## Order to execute

1. Remove `s3_artifacts_prefix` from `cd.yaml`'s `build` job (1 min)
2. Write `run-act-pipeline.sh` (10 min)
3. Run `cd.yaml` end-to-end under `act` — **milestone**
4. Delete `_test-deploy.yml` (1 min)
5. Rewrite or delete `rollback.yaml` (30 min)
6. Write `infra-terraform.yml` (30 min)
7. Create `infra/bootstrap/` (1–2 hours)
8. Add self-test to `ensure-bash-commands` (5 min)
9. Update docs (README, INCIDENTS, ROLLOUT) when code is stable

## Known gaps (documented, not planned)

- **No monitoring / alerting.** Production health is currently "run `verify.sh` after deploy." Real deployment needs a real monitoring system. Out of scope for the reference.
- **No staging environment.** Dropped from the design. `test` fills that role.
- **No OIDC end-to-end under `act`.** Static credentials only until Floci's OIDC support is verified or real AWS is used.
- **No multi-app tested.** The pipeline supports N apps, but only one app (`ingestion`) exists. The second-app scenario is untested but low-risk (the module is parameterized, the matrix handles it).
- **No real PEX health check.** The stub PEX returns `--version` trivially. The real ingestion PEX may need a different health-check command (or `--version` may have side effects).
```
