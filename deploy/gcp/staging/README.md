# NeuroD3 — staging (GCP) Terraform

Application infrastructure for the **staging** cloud environment, inside the
pre-provisioned project **`neuro-d3-staging`** (`us-west1`).

> **Boundary (Model A).** This module owns only resources *inside* the project.
> The project, folder, billing/budgets, API enablement, and the Terraform state
> bucket are owned by the platform repo (`Dura-Labs/duralabs-infra`) — never
> created or modified here. State lives in
> `gs://duralabs-tfstate-projects-neuro-d3-staging` (prefix `staging`).
>
> The **test/dev** environment is the existing OCI PR-preview stack — not this.

## What this provisions

| Resource | Purpose |
|---|---|
| Artifact Registry (`neuro-d3`) | Docker images: `api`, `frontend`, `airflow` |
| Cloud SQL (Postgres 16, `db-f1-micro`, public IP) | Two DBs: `airflow` + `dag_data`, user `airflow` |
| Secret Manager (`d3-staging-*`) | OpenRouter key, Airflow Fernet/JWT/API/admin secrets, DB password |
| Cloud Run — `neuro-d3-api` | FastAPI service (`:8000`), Cloud SQL connector, scale-to-zero |
| Cloud Run — `neuro-d3-frontend` | React app (`:3000`, dev server), scale-to-zero |
| GCE VM — `neuro-d3-airflow` | Airflow docker-compose stack + Caddy (TLS); DB via Cloud SQL Auth Proxy; static IP |
| VPC + subnet + firewall | VM NIC; SSH IAP-only, Airflow via Caddy `:80/:443` public; **no NAT** |
| GCS bucket (`neuro-d3-staging-paper-mapping`) | Paper cache + paper-mapping run artifacts; gcsfuse-mounted on the Airflow VM as `/opt/airflow/output`. No expiry. |
| GCS bucket (`…-airflow-logs`) | Airflow task logs (native GCS remote logging) |
| 3 service accounts + scoped IAM | Least-privilege identities for API / frontend / VM |
| Cloud Monitoring (`monitoring.tf`) | Uptime checks + alert policies, emailed to `neuro-d3-editors@duralabs.ai`; see **Monitoring and alerts** |

**Reachability (staging — no `/pr-<N>` prefixes, one stable env):**
- **Frontend** and **API** — each at its own stable Cloud Run `*.run.app` URL;
  `REACT_APP_API_URL` wires the frontend to the API.
- **Airflow UI** — **public** via Caddy at `https://<static-vm-ip>` (the
  `airflow_url` output), protected by Airflow's own login. Caddy terminates TLS
  and proxies to the api-server on `localhost:8080` (8080 is not exposed). Staging
  uses a **self-signed** cert (`tls internal`) → browser warning; swap to a
  hostname + Let's Encrypt later (just point an A record at the static IP and set
  the domain in the Caddyfile).
- **pgAdmin** — **not deployed.** Use Cloud SQL Studio / the cloud console (or
  `gcloud sql connect`) for ad-hoc queries.
- **Postgres** — not a web endpoint; reached only via the Cloud SQL connector
  (API) and Auth Proxy (VM).

Cloud SQL connectivity: **public IP + connector/Auth Proxy** (no VPC peering).
Cloud Run uses the built-in connector; the VM uses the Cloud SQL Auth Proxy. No
`vpcaccess` / private-service-access is used, so no extra APIs are required.

## Prerequisites

- Terraform `~> 1.15`, `gcloud` CLI.
- ADC login: `gcloud auth application-default login`
  - If gcloud errors with *"python not found"* on this machine:
    `$env:CLOUDSDK_PYTHON = "$env:LOCALAPPDATA\Google\Cloud SDK\google-cloud-sdk\platform\bundledpython\python.exe"`
  - ADC tokens expire (`invalid_rapt`) — re-run the login when that happens.
- `cp terraform.tfvars.example terraform.tfvars` and fill it in. Leave
  `openrouter_api_key` / `airflow_fernet_key` as `REPLACE_ME` for the first apply.

## Apply runbook (staged — Cloud Run needs images to exist first)

```powershell
terraform init

# Phase 0 — create the registry (and you can include the rest of the non-image
# resources) before any image exists.
terraform apply -target=google_artifact_registry_repository.neuro_d3

# Phase 1 — build & push the three images. Build/deploy the API first so its URL
# is known before building the frontend (CRA bakes REACT_APP_API_URL at build).
$REPO = "us-west1-docker.pkg.dev/neuro-d3-staging/neuro-d3"
gcloud auth configure-docker us-west1-docker.pkg.dev
docker build -t "$REPO/api:v1"      ./api      ; docker push "$REPO/api:v1"
docker build -t "$REPO/airflow:v1"  ./airflow  ; docker push "$REPO/airflow:v1"
# frontend: see "Frontend API URL" below, then:
docker build -t "$REPO/frontend:v1" ./frontend ; docker push "$REPO/frontend:v1"

# Phase 2 — full apply with the real image refs in terraform.tfvars.
terraform apply

# Post-apply:
#  - add real OPENROUTER_API_KEY + Fernet key as new secret versions
#  - run Alembic migrations to create the dag_data tables
#  - verify the VM: gcloud compute ssh neuro-d3-airflow --zone us-west1-a --tunnel-through-iap
```

Prefer immutable image **digests** over `:tag` in `terraform.tfvars` so each push
triggers a deterministic redeploy.

## Deploy assets & app-code (status)

**Provided in this module / done:**
- **`docker-compose.gce.yml` + `Caddyfile`** — the Airflow-only stack the VM runs:
  a `cloudsql-proxy` sidecar (ADC-authed; Airflow connects to `cloudsql-proxy:5432`),
  the four Airflow services with **FabAuthManager** + admin from
  `d3-staging-airflow-admin-password`, and **Caddy** terminating TLS (`tls internal`,
  self-signed) on 80/443 → `airflow-api-server:8080`. The VM startup script fetches
  secrets, clones the repo, and runs it.
- **API CORS** (`api/main.py`) — now reads an `ALLOWED_ORIGINS` env (comma-separated)
  on top of the local defaults. Set `var.allowed_origins` to the `frontend_url` after
  the first apply and re-apply (kept a variable, not a resource ref, to avoid a cycle).
- **Frontend** — works as-is via the CRA dev server image (see Reachability): the
  `REACT_APP_API_URL` env is read at container start. No prod Dockerfile rewrite needed.

- **Airflow logging** (`requirements.txt`) — `apache-airflow-providers-google` is
  added so the airflow image ships the GCS log handler; the GCE compose enables
  `AIRFLOW__LOGGING__REMOTE_LOGGING` → `gs://…-airflow-logs/airflow-logs` (ADC auth).
**State persistence (what survives a VM rebuild):**
- Run history / task state → **Cloud SQL** metadata DB ✅
- Task logs → **GCS** (`…-airflow-logs`) ✅
- DAG code → git (re-cloned on boot) ✅
- Paper cache + run artifacts → **GCS** (`…-paper-mapping`) ✅, see below

### Paper cache in GCS (gcsfuse)
The paper-text-fetcher cache and the four `*_paper_mapping` output dirs live
under `/opt/airflow/output` in the containers. On the VM that path is a bind mount
of `/mnt/airflow-output`, which `mount-output-bucket.sh` (run by the startup
script on every boot) mounts from the `…-paper-mapping` bucket with gcsfuse. The
DAGs and the fetcher package keep writing plain files, `papers.fulltext_cache_key`
stays a relative path, and local dev keeps its Docker volume. gcsfuse was chosen
over Airflow's `ObjectStoragePath` because paper-text-fetcher owns its cache
layout and only takes a directory. `airflow-compose.sh` (used by CI deploys and
the startup script) refuses to start the stack when the mount is missing, since
Docker would otherwise create a plain directory and the cache would silently land
on the boot disk, and, while the pre-GCS Docker volume still exists, until the
operator marks the final rsync done (`/etc/neuro-d3/paper-cache-cutover-done`). The bucket has no lifecycle
rule and `force_destroy = false`: refetching papers costs about 7 s each and a
third have no open text, and run artifacts are kept for audit. Cutover steps for
an existing VM are in [DEPLOY.md](DEPLOY.md).

**Still owned by app/ops (not infra):**
- **Schema** — Cloud SQL only creates empty databases. Create the `dag_data` tables
  via Alembic (`init-db.sql` → `0001_initial`) before/at deploy.
- **Static frontend (optional)** — a `npm run build` + nginx image is a later
  cost/perf optimization over the dev server (Oracle also runs the dev server).

### Tool and specification paper cleanup (one-time, Dec 2026)
Paper mapping used to store tool and specification papers as a dataset's primary
paper: MNE-BIDS, EEG-BIDS, the BIDS paper and others listed in
`airflow/dags/utils/tool_papers.py`. Mapping now keeps them in the
`*_tool_paper_*` tables instead. `tool-paper-cleanup.sh` moves the rows stored
before that, then re-maps the datasets left without a primary paper:

```powershell
gcloud compute ssh neuro-d3-airflow --zone us-west1-a --tunnel-through-iap --command "sudo bash /opt/neuro-d3/deploy/gcp/staging/tool-paper-cleanup.sh"
```

How it behaves:
- **Nothing is deleted.** Mappings, citation links and classifications move to the tool tables.
- **Safe to re-run.** It won't start a re-map while one of that DAG's runs is queued or running. Re-run it once that run finishes to pick up anything left.
- **Paused DAGs.** If an archive's mapping DAG is paused, the script warns you, because the re-map stays queued until you unpause it.

### Importing a paper cache from another run (Dec 2026)
Ben's run left a paper-text-fetcher cache (about 84k papers, 73k with full text).
`airflow/dags/utils/import_paper_cache.py` copies the full-text entries we lack
into our cache, and replaces entries where ours is metadata only. Full text we
already have is never overwritten. The cache is data: it lives in the bucket
and, locally, in the git-ignored `airflow/output/`; it is never committed.

1. Upload the cache folder into the bucket, from your machine (skips macOS `._` files):

   ```powershell
   gcloud storage rsync "C:\Users\rosen\Downloads\paper_cache\.paper_cache" gs://neuro-d3-staging-paper-mapping/_imports/ben-paper-cache --recursive --exclude="(^|/)\._"
   ```

2. Start the import on the VM. Run the same command again to see its progress
   ("Iterated through 55% of ...") and, once finished, its result:

   ```powershell
   gcloud compute ssh neuro-d3-airflow --zone us-west1-a --tunnel-through-iap --command "sudo bash /opt/neuro-d3/deploy/gcp/staging/import-paper-cache.sh"
   ```

How it behaves:
- **Runs in the background** on the VM, so a dropped SSH session doesn't stop it. The log is at `/var/lib/neuro-d3/import-paper-cache/ben-paper-cache.log`.
- **DAGs keep running.** The cache only gains files.
- **Safe to re-run.** A second import finds nothing left to do.
- **Afterwards**, `gcloud storage rm -r gs://neuro-d3-staging-paper-mapping/_imports/ben-paper-cache` removes the uploaded copy.

Locally, the same import into `airflow/output/paper_text_fetcher`:

```powershell
docker run --rm -v "$env:USERPROFILE\Downloads\paper_cache\.paper_cache:/import:ro" -v "${PWD}\airflow\output\paper_text_fetcher:/opt/airflow/output/paper_text_fetcher" -v "${PWD}\airflow\dags:/opt/airflow/dags:ro" -w /opt/airflow/dags --entrypoint python d3-airflow-scheduler -m utils.import_paper_cache /import --apply
```

### Importing classifications from another run (Dec 2026)
Ben's run also left LLM classifications of DANDI papers: about 25k for papers
citing a dataset (`.fulltext_classification_cache`) and 441 for papers that
name the dataset directly (`.fulltext_direct_cache`), made with the same model
and prompt version as ours. `airflow/dags/utils/import_classifications.py`
puts each one on the citation links we already have for that dataset and paper
(tool-paper links go to the tool tables). His files don't say which primary
paper a citing paper cites, so a classification with no link yet is left out
until paper mapping finds one; re-run the import after mapping runs. A current
classification of ours is never replaced; imported rows have
`run_id = 'import:ben-classification-cache'`. The caches are never committed.

1. Upload the cache folder into the bucket, from your machine (about 120 MB; skips macOS `._` files):

   ```powershell
   gcloud storage rsync "C:\Users\rosen\Downloads\classification_caches" gs://neuro-d3-staging-paper-mapping/_imports/ben-classification-cache --recursive --exclude="(^|/)\._"
   ```

2. Start the import on the VM. Run the same command again to see its progress and, once finished, its result:

   ```powershell
   gcloud compute ssh neuro-d3-airflow --zone us-west1-a --tunnel-through-iap --command "sudo bash /opt/neuro-d3/deploy/gcp/staging/import-classifications.sh"
   ```

The result line counts files: `imported` (rows written in `rows`), `kept_ours`,
`no_edge` (no citation link yet), `other_prompt_or_model` (left for our DAG to
classify), `direct_not_primary` (a direct-mode judgement of a paper we only have
as citing the dataset; not put on that citing link), and junk or unreadable files. To re-run later:
`sudo rm /var/lib/neuro-d3/import-classifications/ben-classification-cache.log`
on the VM, then the command again.

Locally, against the local database:

```powershell
docker run --rm --network d3_default -v "$env:USERPROFILE\Downloads\classification_caches:/import:ro" -v "${PWD}\airflow\dags:/opt/airflow/dags:ro" -w /opt/airflow/dags --entrypoint python d3-airflow-scheduler -m utils.import_classifications /import --apply
```

### DANDI primary papers: fix, cleanup and targeted mapping (Dec 2026)

`dandi-primary-fix.sh` brings staging in line with the DANDI resolver
(`airflow/dags/utils/paper_resolution.py`): it deletes the rows of papers that
are not a dandiset's own (two background reviews and another dataset's paper on
000336 and 000871, about 917 citation links), then triggers
`dandi_paper_mapping` for only the dandisets missing a paper we now know of:
bioRxiv / `Describes` links the resolver used to drop, and the reviewer-confirmed
papers from find_reuse (`utils/confirmed_primary_papers.py`,
[docs/FIND_REUSE_PRIMARY_PAPERS.md](../../../docs/FIND_REUSE_PRIMARY_PAPERS.md)).

```powershell
gcloud compute ssh neuro-d3-airflow --zone us-west1-a --tunnel-through-iap --command "sudo bash /opt/neuro-d3/deploy/gcp/staging/dandi-primary-fix.sh"
```

Run it once to clean up and start the mapping run, and again when that run has
finished: it then records the totals and prints the command that attaches
Ben's classifications to the new citation links (the classification import
above, re-run).

### Pipeline totals (snapshots)

`pipeline-snapshot.sh` prints the totals per archive (datasets with a primary
paper, primary papers, citation links, classified pairs) and, given a label,
stores them in the `pipeline_snapshots` table so a change can be reported as
before / after. The staging scripts above store their own before and after.

```powershell
gcloud compute ssh neuro-d3-airflow --zone us-west1-a --tunnel-through-iap --command "sudo bash /opt/neuro-d3/deploy/gcp/staging/pipeline-snapshot.sh"
```

Add a label to store (`... pipeline-snapshot.sh after-something`), or `--json`
for every stored snapshot.

## Monitoring and alerts

Defined in `monitoring.tf`. Alerts go by email to `var.alert_emails`
(default: the `neuro-d3-editors@duralabs.ai` Google Group).

| Alert | Checks | Fires when |
|---|---|---|
| **API down** | Uptime check on `https://<api run.app host>/api/health` every 5 min, 10 s timeout, from several regions. The endpoint runs `SELECT 1` and returns 503 if the database is unreachable. | More than one region gets a non-2xx response |
| **Airflow down** | Uptime check on `http://<VM static IP>/api/v2/monitor/health` (via Caddy, port 80) every 5 min, 10 s timeout | More than one region gets a non-2xx response |
| **Cloud SQL connections high** | `cloudsql.googleapis.com/database/postgresql/num_backends`, summed over the `airflow` and `dag_data` databases | Above `alert_db_connections_percent` (80%) of the instance's connection limit: 40 of 50 on `db-g1-small` |
| **Cloud SQL disk almost full** | `cloudsql.googleapis.com/database/disk/utilization` | Above 85% |

**When emails go out:**
- **First email:** a problem has to last `alert_after_seconds` (2 hours) without a break before anyone is emailed, so deploys, restarts and short blips stay quiet.
- **While it lasts:** the email repeats once every 24 hours until the problem clears.
- **Separate emails:** each rule emails on its own. A full connection pool would send both "connections high" and "API down".

**Connection limit:** this follows `db_tier` and uses Cloud SQL's default `max_connections` for the instance memory (`db-f1-micro` 25, `db-g1-small` 50, `db-custom-*` 100 to 1,000). For any other tier, or if the `max_connections` flag is set on the instance, set `db_max_connections`; otherwise `terraform plan` stops with an error.

**The public site (neuro.datareuse.org) is not monitored** on staging. Its check comes with a production deployment.

**Google Group settings** (set by hand in Google Groups, not by Terraform). Alerts come from `alerting-noreply@google.com`, outside the organisation. Don't open the group to "Anyone on the web":
- **Who can post:** group members. Members are the maintainers plus `alerting-noreply@google.com`; Workspace must allow external members.
- **Who can see members:** managers only. **Who can view conversations:** members only.
- **Who can join:** invited users only.

Mail forged as `alerting-noreply@google.com` fails google.com's DMARC policy (`p=reject`), so outsiders can't post by spoofing it.

**The Nov 2026 outage these alerts cover:** Airflow left idle metadata-DB connections open until all 50 Cloud SQL slots were taken and the API could no longer connect. The fix is in `airflow/dags/utils/airflow_db.py`, wired up in `docker-compose.gce.yml`:
- **Named connections:** each Airflow connection is named after its container (`application_name`, e.g. `airflow-scheduler`, `airflow-api-server-async`).
- **Idle timeout:** Postgres closes a connection idle for 4 h (24 h for the api-server's async engine).
- **Who holds connections:** run this in Cloud SQL Studio:
  ```sql
  SELECT application_name, datname, state, count(*) FROM pg_stat_activity GROUP BY 1,2,3 ORDER BY 4 DESC;
  ```
- **Quick relief:** `sudo bash /opt/neuro-d3/deploy/gcp/staging/airflow-compose.sh restart` on the VM.

## Notes

- `db_deletion_protection = false` and the logs bucket's `force_destroy = true` so
  `terraform destroy` works for staging. The paper-mapping bucket is the exception
  (`force_destroy = false`): empty it by hand if you really mean to lose the cache.
- The Airflow VM defaults to `e2-standard-2` (2 vCPU, 8 GB). `e2-medium` (4 GB)
  ran out of memory once whole-paper classification and headless Chromium were
  added: the kernel killed Airflow, logging and DNS, and SSH (so deploys) stopped
  working. `e2-small` (2 GB) OOMs outright.
- CI/CD via GitHub Actions + Workload Identity Federation is defined in `cicd.tf`
  and `.github/workflows/deploy-staging.yml` — see **CI/CD** below.

## CI/CD (GitHub Actions → staging)

On merge to `main`, `.github/workflows/deploy-staging.yml` pushes changed app
components to staging — keyless via Workload Identity Federation (no SA key):

- **api/** → build, push, `gcloud run services update neuro-d3-api`
- **frontend/** → same for `neuro-d3-frontend`
- **airflow** (one `deploy-airflow` job, SSH over IAP) — rebuilds + pushes the `airflow`
  image when `airflow/Dockerfile`/`requirements.txt` change, then git-syncs the VM to
  `origin/main` (DAGs/config/compose/Caddyfile) and recreates the stack in a single
  `airflow-compose.sh up -d` (image roll only happens when the image changed)

Each image is built with `--build-arg GIT_SHA=<commit>` so the running commit is visible
in the frontend footer, `/api/health` (`version`), and the Airflow `GIT_SHA` env var.

Only changed components deploy (via `dorny/paths-filter`); a `.github/**` change or a
manual `workflow_dispatch(deploy_all=true)` deploys everything.

**One-time bootstrap** (run locally, project IAM-admin rights):
```bash
terraform apply                                  # creates cicd.tf (WIF pool/provider, deployer SA, IAM)
gh variable set GCP_WIF_PROVIDER -b "$(terraform output -raw cicd_wif_provider)"
gh variable set GCP_DEPLOY_SA    -b "$(terraform output -raw cicd_deploy_sa)"
```

**Security scoping:**
- WIF provider is pinned to `var.github_repo` (`attribute_condition`), and the
  deploy jobs **fork-block** (skip for PRs from forks) so untrusted PR code never
  runs with the deploy token.
- The deployer SA is least-privilege: AR push, Cloud Run deploy, IAP tunnel, and
  **OS Login sudo scoped to the Airflow VM instance only** (not every project VM),
  plus `serviceAccountUser` on just the api/frontend/airflow runtime SAs.
- Deploy jobs use a GitHub **`staging` Environment** — create it (repo → Settings →
  Environments → `staging`) and configure protection per phase:
  - **Phase 1 (testing):** add **required reviewers** so each PR deploy needs
    approval before it touches staging.
  - **Phase 2 (go-live):** drop reviewers and set a **deployment branch rule =
    `main`** so merges auto-deploy but only from `main`.

**Rollout:** the workflow ships triggering on `pull_request` with
`var.wif_lock_to_main = false` (any ref may deploy) for safe end-to-end testing. At
go-live, switch the workflow trigger to `push: branches: [main]` and set
`wif_lock_to_main = true` (`terraform apply`) so only merges to `main` deploy.
