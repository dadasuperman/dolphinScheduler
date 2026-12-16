# Introduction

This module is the **Nacos** registry plugin for DolphinScheduler (antorchestrator fork).

It maps ZooKeeper-style registry paths onto **Nacos Naming** instances (metadata `registryPath` /
`registryValue`) for ephemeral paths (`deleteOnDisconnect=true`, node heartbeats / HA selectors)
using `naming-service-name`, and onto the meta database table `t_ds_jdbc_registry_data`
(`data_type=PERSISTENT`) for persistent paths (`deleteOnDisconnect=false`, directory placeholders /
failover markers). Identity uses the **real host IP**, a path-derived port / `instanceId`,
Naming **push subscribe** plus a slow safety poll, and a connection monitor with
**SUSPENDED → DISCONNECTED** grace and ephemeral **re-register** after reconnect.

## Architecture boundary (Nacos + DB)

| Concern | Backend |
|---------|---------|
| Ephemeral path/value (`deleteOnDisconnect=true`) | **Nacos Naming** instances in `naming-service-name` |
| Persistent path/value (`deleteOnDisconnect=false`) | **Meta DB** `t_ds_jdbc_registry_data` (`data_type=PERSISTENT`) |
| Distributed locks / election fencing | **JDBC** — `t_ds_jdbc_registry_lock` + `t_ds_jdbc_registry_client_heartbeat` via meta DB |

**Registry HA therefore depends on both Nacos and the meta database.** If the DB is down, Naming
still serves ephemeral discovery data, but persistent paths and locks cannot be read or written.

Persistent paths (directory placeholders, failover-finish markers) stay in
`t_ds_jdbc_registry_data` until explicitly `delete`d. `RegistryClient` cleans failover markers older
than 7 days; if cleanup stalls, the table grows — safety poll logs a warning when snapshot size ≥
`instanceCountWarnThreshold`.

Ports encoded on instances are **logical** (not listening sockets), used to distinguish paths on
the same host.

# How to use

Set in `master` / `worker` / `api` / `alert` / `standalone` `application.yaml`:

```yaml
registry:
  type: nacos
  nacos:
    server-addr: ${NACOS_SERVER_ADDR:192.168.1.17:8848,192.168.1.19:8848,192.168.1.21:8848}
    namespace: ${NACOS_NAMESPACE:antorchestrator}
    group: ${NACOS_REGISTRY_GROUP:DOLPHINSCHEDULER}
    # -v2 avoids colliding with legacy fake-127.0.0.x instances during migration
    naming-service-name: ${NACOS_REGISTRY_SERVICE_NAME:antorchestrator-register-node-v2}
    username: ${NACOS_USERNAME:dev}
    password: "${NACOS_PASSWORD:Energy@123}"
    access-key: ${NACOS_ACCESS_KEY:}
    secret-key: ${NACOS_SECRET_KEY:}
    timeout: 5s
    subscribe-poll-interval: 30s
    connection-check-interval: 2s
    connection-suspend-timeout: 120s
    instance-count-warn-threshold: 500
  lock-backend:
    type: jdbc
    jdbc:
      heartbeat-refresh-interval: 3s
      session-timeout: 60s
```

**Environment variables** (aligned with `tds-connector` `bootstrap.yaml` where applicable):

| Variable | Meaning |
|----------|---------|
| `NACOS_SERVER_ADDR` | Nacos server list; baked default three-node cluster (override for local `127.0.0.1:8848`) |
| `NACOS_NAMESPACE` | Namespace id; blank/`public` → public namespace; default `antorchestrator` |
| `NACOS_REGISTRY_GROUP` | Naming **group** for DS registry instances; default `DOLPHINSCHEDULER` |
| `NACOS_REGISTRY_SERVICE_NAME` | Fixed Naming service name for ephemeral paths; default `…-v2` for Wave 1 identity migration |
| `NACOS_USERNAME` / `NACOS_PASSWORD` | Default `dev` / `Energy@123`; override in production |
| `NACOS_ACCESS_KEY` / `NACOS_SECRET_KEY` | Optional AK/SK |

Disconnect policy (top-level, applies to master and alert):

```yaml
registry:
  connection:
    disconnected-action: ${REGISTRY_CONNECTION_DISCONNECTED_ACTION:STOP}
```

- `STOP` (default): on `DISCONNECTED`, master/alert demote and stop the process; failover-marker self-stop still applies.
- `STANDBY`: on `DISCONNECTED`, master demotes and suspends new command intake (running workflows keep draining), alert only demotes; the process keeps running and resumes on `RECONNECTED`.

Ephemeral eviction is detected from three consecutive fresh Naming misses; between confirms the monitor
re-registers local ephemerals, so a transient Naming-cache miss does not turn into `DISCONNECTED`.

Ensure the DS meta database contains `t_ds_jdbc_registry_data`, `t_ds_jdbc_registry_lock` and
`t_ds_jdbc_registry_client_heartbeat` (see `dolphinscheduler-registry-jdbc/src/main/resources/mysql_registry_init.sql`
and the main DS schema).

Gray rollout: keep ZooKeeper running; switch only `registry.type` per environment and restart nodes.
Use a new `naming-service-name` (`*-v2`) when migrating from the pre–Wave 1 fake-IP encoding.
