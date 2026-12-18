# FastAPI API on Cloud Run v2. Stateless, reads dag_data over the Cloud SQL
# connector (Unix socket at /cloudsql/<connection_name>). DB password injected
# from Secret Manager; other DB_* values are plain env.
#
# Review-tab sign-in (api/auth.py) is off until var.github_client_id is set;
# see "Review tab sign-in" in DEPLOY.md. AUTH_DEV_LOGIN_USER is for local work
# and is never set here.

resource "google_cloud_run_v2_service" "api" {
  name     = "neuro-d3-api"
  location = var.region
  ingress  = "INGRESS_TRAFFIC_ALL"

  template {
    service_account = google_service_account.api.email

    scaling {
      # 1 keeps an instance warm (no cold start on the first request after idle); 0 scales to zero.
      min_instance_count = var.api_min_instances
      max_instance_count = var.cloudrun_max_instances
    }

    containers {
      image = var.api_image

      ports {
        container_port = 8000
      }

      resources {
        limits = {
          cpu    = "1"
          memory = var.cloudrun_memory
        }
        # Cloud SQL connector volume forces always-allocated CPU mode, which
        # requires >= 1 CPU. cpu_idle = true re-enables throttling at idle.
        cpu_idle = true
      }

      # psycopg treats a host that starts with "/" as a Unix socket directory.
      env {
        name  = "DB_HOST"
        value = "/cloudsql/${google_sql_database_instance.pg.connection_name}"
      }
      env {
        name  = "DB_PORT"
        value = "5432"
      }
      env {
        name  = "DB_NAME"
        value = "dag_data"
      }
      env {
        name  = "DB_USER"
        value = "airflow"
      }
      # Frontend origin(s) for CORS. Empty until you set var.allowed_origins to
      # the frontend's Cloud Run URL (after the first apply).
      env {
        name  = "ALLOWED_ORIGINS"
        value = var.allowed_origins
      }
      env {
        name = "DB_PASSWORD"
        value_source {
          secret_key_ref {
            secret  = google_secret_manager_secret.this["db_master_password"].secret_id
            version = "latest"
          }
        }
      }

      # Review-tab sign-in: the GitHub OAuth app, who may review, and the two
      # public addresses the sign-in round trip uses.
      env {
        name  = "GITHUB_CLIENT_ID"
        value = var.github_client_id
      }
      env {
        name  = "REVIEW_ALLOWED_GITHUB_USERS"
        value = var.review_allowed_github_users
      }
      env {
        name  = "API_PUBLIC_URL"
        value = var.api_public_url
      }
      env {
        name  = "FRONTEND_URL"
        value = var.frontend_public_url
      }
      env {
        name = "GITHUB_CLIENT_SECRET"
        value_source {
          secret_key_ref {
            secret  = google_secret_manager_secret.this["github_client_secret"].secret_id
            version = google_secret_manager_secret_version.github_client_secret.version
          }
        }
      }
      env {
        name = "AUTH_SECRET"
        value_source {
          secret_key_ref {
            secret  = google_secret_manager_secret.this["review_auth_secret"].secret_id
            version = google_secret_manager_secret_version.review_auth_secret.version
          }
        }
      }

      volume_mounts {
        name       = "cloudsql"
        mount_path = "/cloudsql"
      }
    }

    volumes {
      name = "cloudsql"
      cloud_sql_instance {
        instances = [google_sql_database_instance.pg.connection_name]
      }
    }
  }

  # Permissions must exist before the first revision starts.
  depends_on = [
    google_project_iam_member.api_cloudsql_client,
    google_secret_manager_secret_iam_member.api_db_password,
    google_secret_manager_secret_iam_member.api_review_signin,
  ]

  # The Deploy to Staging workflow rolls new images out with `gcloud run services
  # update`; Terraform only sets the first image. Without this, every apply would
  # roll the service back to var.api_image and undo the last deploy.
  lifecycle {
    ignore_changes = [
      template[0].containers[0].image,
      client,
      client_version,
    ]

    # Sign-in is all or nothing: with a client ID set, a missing piece would
    # leave a Sign in button that fails, or one that lets nobody in.
    precondition {
      condition     = var.github_client_id == "" || nonsensitive(var.github_client_secret != "REPLACE_ME" && var.github_client_secret != "")
      error_message = "github_client_id is set, so github_client_secret must hold the GitHub OAuth app's client secret (terraform.tfvars)."
    }
    precondition {
      condition     = var.github_client_id == "" || (startswith(var.api_public_url, "https://") && startswith(var.frontend_public_url, "https://"))
      error_message = "github_client_id is set, so api_public_url and frontend_public_url must both be https:// addresses; without them sign-in would send reviewers to localhost."
    }
    precondition {
      condition     = var.github_client_id == "" || length(trimspace(replace(var.review_allowed_github_users, ",", " "))) > 0
      error_message = "github_client_id is set, so review_allowed_github_users must name at least one GitHub login; an empty list lets nobody review."
    }
  }
}

# Public access for staging.
resource "google_cloud_run_v2_service_iam_member" "api_public" {
  count    = var.allow_unauthenticated ? 1 : 0
  name     = google_cloud_run_v2_service.api.name
  location = var.region
  role     = "roles/run.invoker"
  member   = "allUsers"
}
