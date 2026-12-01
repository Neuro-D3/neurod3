"""
Connection settings for Airflow's own metadata database (not dag_data).

Airflow imports these through two config options, set in the staging compose
file (deploy/gcp/staging/docker-compose.gce.yml):

    AIRFLOW__DATABASE__SQL_ALCHEMY_CONNECT_ARGS=utils.airflow_db.CONNECT_ARGS
    AIRFLOW__DATABASE__SQL_ALCHEMY_CONNECT_ARGS_ASYNC=utils.airflow_db.CONNECT_ARGS_ASYNC

They do two things:

1. Name each connection after the container that opened it (AIRFLOW_COMPONENT,
   set per service), so pg_stat_activity shows which one holds a connection.
   Every container reaches Cloud SQL through the same proxy as the same user,
   so without a name they all look alike.

2. Have Postgres close a connection that sits unused for too long
   (idle_session_timeout). Staging ran out of connections in November 2026:
   Airflow left about two more idle connections open each day until all 50
   were taken and the API could not connect. With the timeout they cannot pile
   up. Only connections idle outside a transaction are closed.

   - Sync engine (psycopg2): 4 hours. Airflow tests a pooled connection before
     handing it out (pool_pre_ping), so a closed one is reopened silently.
   - Async engine (asyncpg, used by the api-server): 24 hours. Airflow gives
     this engine no pre-ping, so a request that picks up a closed connection
     fails once (the pool then drops it). A long timeout keeps that rare while
     still capping the pile-up at about a day's worth.
"""

import os

COMPONENT = os.environ.get("AIRFLOW_COMPONENT", "airflow")

SYNC_IDLE_TIMEOUT = "4h"
ASYNC_IDLE_TIMEOUT = "24h"

# psycopg2 / libpq keywords.
CONNECT_ARGS = {
    "application_name": f"airflow-{COMPONENT}",
    "options": f"-c idle_session_timeout={SYNC_IDLE_TIMEOUT}",
}

# asyncpg takes server settings instead of libpq keywords.
CONNECT_ARGS_ASYNC = {
    "server_settings": {
        "application_name": f"airflow-{COMPONENT}-async",
        "idle_session_timeout": ASYNC_IDLE_TIMEOUT,
    },
}
