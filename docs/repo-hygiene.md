# Repo hygiene

What has been done in-repo, and the few items that can only be finished from the GitHub UI (they need your account permissions, not the repo's files).

## Done in the repo

* **LICENSE** — MIT (the whole repo is a public-demo-grade portfolio project; nothing here is meant to be proprietary).
* **Milestone tags** — the release history is marked on real commits:

  | Tag | Commit | Milestone |
  | --- | --- | --- |
  | v0.1 | 8bcca77 | Bronze layer (CRM + airports landing → bronze tables) |
  | v0.2 | 192aac4 | Silver layer (cleaning, DQ gates, idempotent merges) |
  | v0.3 | 733b552 | Gold layer + DQ checks and SQL tests |
  | v0.4-cicd | eedad09 | CD pipeline, bundle jobs, config-only staging/prod targets |
  | v0.5 | d8f42fd | Local streaming stack: kind/k8s Kafka, simulator CronJob, Airflow |
  | v0.6 | 4f76ded | Full CI test suite green (conftest + airline_sim committed) |
  | v1.0 | (docs commit) | Deliverables: README, failure drills, runbook, demo script, LICENSE |

* **Commit history** — 47 commits, root `939c561` (repo skeleton). The history keeps its PR merge commits (`Feat/stage c slice (#N)`); rewriting it would invalidate every tag. Going forward, use squash-merge for PRs so `main` gets one tidy commit per slice, and let the tags carry the milestone narrative.

## Needs the GitHub UI (5 minutes, owner only)

1. **Topics**: repo page → gear icon next to About → add topics: `databricks`, `delta-lake`, `unity-catalog`, `lakehouse`, `medallion-architecture`, `spark`, `data-engineering`, `airflow`, `github-actions`.
2. **Pinned repository**: your GitHub profile → Customize your pins → pin `airline-lakehouse` (optionally alongside the airline-sim/kafka repos) so it is the first thing recruiters/viewers see.
3. **Description + website**: same About panel — one-line description ("Medallion lakehouse on Databricks Free Edition: Auto Loader ingestion, DQ-gated Silver, SCD2 Gold star schema, Airflow orchestration, full CI") and link the demo recording once uploaded.
4. **Releases** (optional but nice): Releases → Draft new release → pick tag v1.0 → title "v1.0 — complete deliverables" → paste the README's Measured results table into the notes. Repeat for v0.4-cicd if you want the CI/CD slice called out.

## Verification

After the UI steps: repo page shows the license badge (MIT), topics render under About, tags are listed under Releases/Tags, and the pinned card appears on your profile.

## Paste-ready values

**Topics** (About → gear, paste into Topics): `databricks delta-lake unity-catalog lakehouse medallion-architecture spark data-engineering airflow github-actions`

**Description** (same panel): Medallion lakehouse on Databricks Free Edition: Auto Loader ingestion, DQ-gated Silver with quarantine, SCD2 Gold star schema, Airflow orchestration, full CI.

**v1.0 release notes** (Releases → Draft new release → tag `v1.0` → paste `docs/release-v1.0.md`):

**v0.4-cicd release notes** (optional second release, tag `v0.4-cicd`): CI/CD slice — GitHub Actions CD (deploy + migrate on main push), serverless DAB jobs (silver_batch, migrate), config-only staging/prod targets, rollback tag.
