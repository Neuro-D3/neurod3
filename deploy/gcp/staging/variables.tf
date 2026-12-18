# ─── Project / location (platform-provided facts) ───────────────────────────
variable "project_id" {
  description = "GCP project ID for the staging environment."
  type        = string
  default     = "neuro-d3-staging"
}

variable "project_number" {
  description = "GCP project number (used where a member string needs the number)."
  type        = string
  default     = "601000536186"
}

variable "region" {
  description = "Default region for all regional resources."
  type        = string
  default     = "us-west1"
}

variable "zone" {
  description = "Zone for the Airflow GCE VM."
  type        = string
  default     = "us-west1-a"
}

# ─── Artifact Registry / images ─────────────────────────────────────────────
variable "ar_repo_id" {
  description = "Artifact Registry Docker repository ID."
  type        = string
  default     = "neuro-d3"
}

variable "api_image" {
  description = "Full image ref for the API Cloud Run service (prefer a digest). e.g. us-west1-docker.pkg.dev/neuro-d3-staging/neuro-d3/api:<tag>"
  type        = string
}

variable "frontend_image" {
  description = "Full image ref for the frontend Cloud Run service (prefer a digest)."
  type        = string
}

variable "landing_image" {
  description = "Image for the datareuse.org landing page on first create. Defaults to Google's public sample image because CI builds landing/ only after the service exists; later images come from the Deploy to Staging workflow."
  type        = string
  default     = "us-docker.pkg.dev/cloudrun/container/hello"
}

variable "airflow_image" {
  description = "Full image ref for the Airflow image the VM pulls (prefer a digest)."
  type        = string
}

# ─── Cloud SQL ──────────────────────────────────────────────────────────────
variable "db_tier" {
  description = "Cloud SQL machine tier. db-g1-small (shared core, 1.7 GB) is the staging default: db-f1-micro (0.6 GB) sat at 100% memory even at idle. Production: db-custom-2-7680 or db-custom-1-3840 (docs/PRODUCTION_TODO.md item 10). Changing the tier restarts the instance for a minute or two."
  type        = string
  default     = "db-g1-small"
}

variable "db_deletion_protection" {
  description = "Cloud SQL deletion protection. False for staging so destroy works."
  type        = bool
  default     = false
}

# ─── Airflow VM ─────────────────────────────────────────────────────────────
variable "vm_machine_type" {
  description = "GCE machine type for the Airflow VM. e2-standard-2 (2 vCPU, 8 GB) is the staging default: e2-medium (4 GB) ran out of memory under the Airflow stack plus whole-paper classification and headless Chromium, and e2-small OOMs outright."
  type        = string
  default     = "e2-standard-2"
}

variable "vm_boot_disk_gb" {
  description = "Boot disk size (GB) for the Airflow VM."
  type        = number
  default     = 30
}

# ─── Cloud Run sizing ───────────────────────────────────────────────────────
variable "cloudrun_cpu" {
  description = "vCPU per Cloud Run instance (staging: small)."
  type        = string
  default     = "0.25"
}

variable "cloudrun_memory" {
  description = "Memory per Cloud Run instance."
  type        = string
  default     = "512Mi"
}

variable "api_min_instances" {
  description = "Warm API instances kept running. 1 = no cold start; 0 = scale to zero (cheapest)."
  type        = number
  default     = 1
}

variable "frontend_min_instances" {
  description = "Warm frontend instances kept running. 1 avoids the ~70 s webpack compile on the first request after idle, but the dev-server image runs unthrottled, so the instance bills as always-on; 0 = scale to zero (cheapest)."
  type        = number
  default     = 1
}

variable "cloudrun_max_instances" {
  description = "Max Cloud Run instances (staging: single instance, no real autoscale)."
  type        = number
  default     = 1
}

variable "allow_unauthenticated" {
  description = "Allow public (allUsers) invocation of the Cloud Run services."
  type        = bool
  default     = true
}

variable "allowed_origins" {
  description = "Extra CORS origins for the API (comma-separated), e.g. the frontend's Cloud Run URL. Set this after the first apply (once the frontend URL is known) to avoid a TF dependency cycle, then re-apply."
  type        = string
  default     = ""
}

# ─── Secrets (user-supplied values) ─────────────────────────────────────────
variable "openrouter_api_key" {
  description = "OpenRouter API key. Leave as the placeholder for the first apply, then add the real value as a new secret version."
  type        = string
  default     = "REPLACE_ME"
  sensitive   = true
}

variable "openalex_api_key" {
  description = "OpenAlex API key (free: https://help.openalex.org/api/authentication/). Without it OpenAlex requests share a small per-IP daily budget and stop at midnight UTC once spent. Leave as the placeholder for the first apply, then add the real value as a new secret version; the VM startup script skips the placeholder."
  type        = string
  default     = "REPLACE_ME"
  sensitive   = true
}

variable "airflow_fernet_key" {
  description = "Airflow Fernet key. Must be a real key from cryptography.fernet.Fernet.generate_key(); placeholder is rejected by Airflow at runtime, so set the real value before the VM boots Airflow."
  type        = string
  default     = "REPLACE_ME"
  sensitive   = true
}

# ─── Review-tab sign-in (GitHub OAuth, api/auth.py) ─────────────────────────
variable "github_client_id" {
  description = "Client ID of the GitHub OAuth app for the Paper Mapping review tab. Empty = sign-in off. Setting it requires the four variables below."
  type        = string
  default     = ""
}

variable "github_client_secret" {
  description = "Client secret of that GitHub OAuth app. Set it in terraform.tfvars (not committed); the API reads the secret version Terraform writes from this value."
  type        = string
  default     = "REPLACE_ME"
  sensitive   = true
}

variable "review_allowed_github_users" {
  description = "GitHub logins allowed to review, comma-separated, case-insensitive. Checked on every request, so an apply that removes a login locks it out at once."
  type        = string
  default     = ""
}

variable "api_public_url" {
  description = "Public https:// address of the API, without a trailing slash. The GitHub OAuth app's callback URL must be exactly <api_public_url>/api/auth/github/callback (see the github_oauth_callback_url output)."
  type        = string
  default     = ""
}

variable "frontend_public_url" {
  description = "Public https:// address reviewers are sent back to after sign-in, e.g. https://neuro.datareuse.org. It must also be an origin the API allows (allowed_origins)."
  type        = string
  default     = ""
}

# ─── CI/CD (GitHub Actions → Workload Identity Federation) ───────────────────
variable "github_repo" {
  description = "GitHub repository (owner/name) allowed to impersonate the deployer SA via Workload Identity Federation."
  type        = string
  default     = "Neuro-D3/neurod3"
}

variable "wif_lock_to_main" {
  description = "Rollout toggle. false (Phase 1): any ref in github_repo may deploy — required for PR-trigger testing (PR runs present ref refs/pull/N/merge). true (Phase 2): only refs/heads/main may deploy."
  type        = bool
  default     = false
}

# ─── Alerts (monitoring.tf) ──────────────────────────────────────────────────
variable "alert_emails" {
  description = "Addresses emailed when an alert fires. A Google Group must accept posts from outside the organisation (alerting-noreply@google.com)."
  type        = list(string)
  default     = ["neuro-d3-editors@duralabs.ai"]
}

variable "alert_after_seconds" {
  description = "How long a problem must last before anyone is emailed. While it lasts, the email repeats once a day."
  type        = number
  default     = 7200
}

variable "alert_db_connections_percent" {
  description = "Alert when Cloud SQL connections stay above this percentage of the instance's connection limit (db_max_connections, or the tier's default). The API fails when all are taken."
  type        = number
  default     = 80
}

variable "db_max_connections" {
  description = "Cloud SQL max_connections, for the connections alert. Leave null to use the default for db_tier; set it for a tier not in monitoring.tf's table or if the max_connections flag is set on the instance."
  type        = number
  default     = null
}
