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
#   - Connections:  Cloud SQL connections stay above var.alert_db_connections
#                   (the db-g1-small tier allows 50). Leaked Airflow connections
#                   filled all 50 in Nov 2026 and took the API down.
#   - DB disk:      Cloud SQL disk more than 85% full.
#
# Google Groups: the group must accept mail from outside the organisation
# (alerting-noreply@google.com), or the emails are dropped. Groups settings ->
# "Who can post" -> Anyone on the web.

locals {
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
  combiner     = "OR"

  conditions {
    display_name = "More than ${var.alert_db_connections} connections"
    condition_threshold {
      filter = join(" AND ", [
        "metric.type=\"cloudsql.googleapis.com/database/postgresql/num_backends\"",
        "resource.type=\"cloudsql_database\"",
        "resource.label.database_id=\"${var.project_id}:${google_sql_database_instance.pg.name}\"",
      ])
      comparison      = "COMPARISON_GT"
      threshold_value = var.alert_db_connections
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
      Cloud SQL ${google_sql_database_instance.pg.name} has held more than ${var.alert_db_connections} connections (limit 50) for over ${var.alert_after_seconds / 3600} hours. At 50 the API can't connect and the site goes down.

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
