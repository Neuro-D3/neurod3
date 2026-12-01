# Alerts for the staging stack, emailed to the maintainers' group (var.alert_emails).
#
# Every rule waits until a problem has lasted var.alert_after_seconds (2 hours)
# before emailing, so restarts, deploys and short blips stay quiet. While a
# problem lasts, the email repeats once a day.
#
# Rules:
#   - API down:     /api/health fails. It returns 503 when the database is
#                   unreachable, which is how the November 2026 outage showed.
#   - Site down:    the public frontend fails.
#   - Airflow down: Airflow's health page on the VM fails.
#   - Connections:  Cloud SQL uses more than var.alert_db_connections_percent
#                   (80%) of its connection limit. The limit follows the tier
#                   (db-g1-small: 50); see local.db_max_connections. Leaked
#                   Airflow connections filled all 50 in Nov 2026 and took the
#                   API down.
#   - DB disk:      Cloud SQL disk more than 85% full.
#
# Google Group (neuro-d3-editors): alerts come from alerting-noreply@google.com,
# which is outside the organisation. Don't open the group to "Anyone on the web";
# add that address as a member instead and keep posting to members only:
#   - Who can post: group members. Members: the maintainers plus
#     alerting-noreply@google.com (Workspace must allow external members).
#   - Who can see members / view conversations: managers / members only, so the
#     member list and alert history aren't public.
#   - Who can join: invited users only.
# Mail forged as alerting-noreply@google.com fails google.com's DMARC policy
# (p=reject) and is dropped, so outsiders can't post by spoofing it.

locals {
  # Cloud SQL's default max_connections follows the instance memory
  # (https://cloud.google.com/sql/docs/postgres/flags, max_connections).
  # Shared-core tiers are listed by name; db-custom-<cpus>-<memory MB> tiers
  # are looked up by memory. Any other tier, or a max_connections flag set on
  # the instance, needs var.db_max_connections.
  db_custom_memory_gb = can(regex("^db-custom-[0-9]+-[0-9]+$", var.db_tier)) ? tonumber(split("-", var.db_tier)[3]) / 1024 : null
  db_default_max_connections = (
    var.db_tier == "db-f1-micro" ? 25 :
    var.db_tier == "db-g1-small" ? 50 :
    local.db_custom_memory_gb == null ? null :
    local.db_custom_memory_gb >= 120 ? 1000 :
    local.db_custom_memory_gb >= 60 ? 800 :
    local.db_custom_memory_gb >= 30 ? 600 :
    local.db_custom_memory_gb >= 15 ? 500 :
    local.db_custom_memory_gb >= 7.5 ? 400 :
    local.db_custom_memory_gb >= 6 ? 200 :
    local.db_custom_memory_gb >= 3.75 ? 100 : null
  )
  db_max_connections   = coalesce(var.db_max_connections, local.db_default_max_connections, -1)
  db_alert_connections = floor(local.db_max_connections * var.alert_db_connections_percent / 100)

  alert_channels = [for c in google_monitoring_notification_channel.email : c.id]

  uptime_checks = {
    api = {
      name = "API"
      host = trimprefix(google_cloud_run_v2_service.api.uri, "https://")
      path = "/api/health"
      ssl  = true
    }
    site = {
      name = "Site"
      host = var.alert_site_host
      path = "/"
      ssl  = true
    }
    airflow = {
      name = "Airflow"
      host = google_compute_address.airflow.address
      path = "/api/v2/monitor/health"
      ssl  = false # Caddy serves the Airflow UI over plain HTTP (Caddyfile)
    }
  }
}

resource "google_monitoring_notification_channel" "email" {
  for_each     = toset(var.alert_emails)
  display_name = "neuro-d3 alerts: ${each.value}"
  type         = "email"
  labels = {
    email_address = each.value
  }
}

resource "google_monitoring_uptime_check_config" "check" {
  for_each     = local.uptime_checks
  display_name = "neuro-d3 ${each.value.name}"
  timeout      = "10s"
  period       = "300s"

  http_check {
    path         = each.value.path
    port         = each.value.ssl ? 443 : 80
    use_ssl      = each.value.ssl
    validate_ssl = each.value.ssl
    accepted_response_status_codes {
      status_class = "STATUS_CLASS_2XX"
    }
  }

  monitored_resource {
    type = "uptime_url"
    labels = {
      project_id = var.project_id
      host       = each.value.host
    }
  }
}

resource "google_monitoring_alert_policy" "down" {
  for_each     = local.uptime_checks
  display_name = "neuro-d3 ${each.value.name} down"
  combiner     = "OR"

  conditions {
    display_name = "${each.value.name} failing its uptime check"
    condition_threshold {
      # Failing from more than one checker region, so one bad region doesn't count.
      filter = join(" AND ", [
        "metric.type=\"monitoring.googleapis.com/uptime_check/check_passed\"",
        "resource.type=\"uptime_url\"",
        "metric.label.check_id=\"${google_monitoring_uptime_check_config.check[each.key].uptime_check_id}\"",
      ])
      comparison      = "COMPARISON_GT"
      threshold_value = 1
      duration        = "${var.alert_after_seconds}s"
      aggregations {
        alignment_period     = "1200s"
        per_series_aligner   = "ALIGN_NEXT_OLDER"
        cross_series_reducer = "REDUCE_COUNT_FALSE"
        group_by_fields      = ["resource.label.host"]
      }
      trigger {
        count = 1
      }
    }
  }

  documentation {
    mime_type = "text/markdown"
    content   = <<-EOT
      ${each.value.name} (${each.value.ssl ? "https" : "http"}://${each.value.host}${each.value.path}) has been failing for over ${var.alert_after_seconds / 3600} hours.

      If the API's /api/health says "Database connection failed", check Cloud SQL connections first (the "connections" alert): leaked Airflow connections can fill all slots. Restarting the Airflow containers frees them:
      `sudo bash /opt/neuro-d3/deploy/gcp/staging/airflow-compose.sh restart`
    EOT
  }

  notification_channels = local.alert_channels
  alert_strategy {
    notification_channel_strategy {
      notification_channel_names = local.alert_channels
      renotify_interval          = "86400s"
    }
  }
}

resource "google_monitoring_alert_policy" "db_connections" {
  display_name = "neuro-d3 Cloud SQL connections high"

  lifecycle {
    precondition {
      condition     = local.db_max_connections > 0
      error_message = "No known connection limit for db_tier \"${var.db_tier}\". Set db_max_connections to the instance's max_connections."
    }
  }
  combiner = "OR"

  conditions {
    display_name = "More than ${var.alert_db_connections_percent}% of ${local.db_max_connections} connections"
    condition_threshold {
      filter = join(" AND ", [
        "metric.type=\"cloudsql.googleapis.com/database/postgresql/num_backends\"",
        "resource.type=\"cloudsql_database\"",
        "resource.label.database_id=\"${var.project_id}:${google_sql_database_instance.pg.name}\"",
      ])
      comparison      = "COMPARISON_GT"
      threshold_value = local.db_alert_connections
      duration        = "${var.alert_after_seconds}s"
      aggregations {
        alignment_period     = "300s"
        per_series_aligner   = "ALIGN_MAX"
        cross_series_reducer = "REDUCE_SUM" # summed over the airflow and dag_data databases
        group_by_fields      = ["resource.label.database_id"]
      }
      trigger {
        count = 1
      }
    }
  }

  documentation {
    mime_type = "text/markdown"
    content   = <<-EOT
      Cloud SQL ${google_sql_database_instance.pg.name} has held more than ${local.db_alert_connections} connections (${var.alert_db_connections_percent}% of its limit of ${local.db_max_connections}) for over ${var.alert_after_seconds / 3600} hours. At the limit the API can't connect and the site goes down.

      Each Airflow connection is named after its container (application_name, see airflow/dags/utils/airflow_db.py); list them in Cloud SQL Studio with
      `SELECT application_name, datname, state, count(*) FROM pg_stat_activity GROUP BY 1,2,3 ORDER BY 4 DESC;`
      Restarting the Airflow containers frees theirs:
      `sudo bash /opt/neuro-d3/deploy/gcp/staging/airflow-compose.sh restart`
    EOT
  }

  notification_channels = local.alert_channels
  alert_strategy {
    notification_channel_strategy {
      notification_channel_names = local.alert_channels
      renotify_interval          = "86400s"
    }
  }
}

resource "google_monitoring_alert_policy" "db_disk" {
  display_name = "neuro-d3 Cloud SQL disk almost full"
  combiner     = "OR"

  conditions {
    display_name = "Disk more than 85% full"
    condition_threshold {
      filter = join(" AND ", [
        "metric.type=\"cloudsql.googleapis.com/database/disk/utilization\"",
        "resource.type=\"cloudsql_database\"",
        "resource.label.database_id=\"${var.project_id}:${google_sql_database_instance.pg.name}\"",
      ])
      comparison      = "COMPARISON_GT"
      threshold_value = 0.85
      duration        = "${var.alert_after_seconds}s"
      aggregations {
        alignment_period   = "300s"
        per_series_aligner = "ALIGN_MAX"
      }
      trigger {
        count = 1
      }
    }
  }

  documentation {
    mime_type = "text/markdown"
    content   = "Cloud SQL ${google_sql_database_instance.pg.name} disk is over 85% full. disk_autoresize is on, so this usually means it is growing fast; check which tables grew."
  }

  notification_channels = local.alert_channels
  alert_strategy {
    notification_channel_strategy {
      notification_channel_names = local.alert_channels
      renotify_interval          = "86400s"
    }
  }
}
