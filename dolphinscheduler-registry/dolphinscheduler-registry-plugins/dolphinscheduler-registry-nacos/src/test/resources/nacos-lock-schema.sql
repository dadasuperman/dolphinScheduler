--
-- Schema for nacos-registry JDBC lock + client heartbeat + persistent paths
-- (MySQL-compatible DDL for H2 MODE=MySQL).
-- Ephemeral path/value data is stored in Nacos Naming; persistent paths use t_ds_jdbc_registry_data.
--

DROP TABLE IF EXISTS t_ds_jdbc_registry_data;
CREATE TABLE t_ds_jdbc_registry_data (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    data_key VARCHAR(256) NOT NULL,
    data_value TEXT NOT NULL,
    data_type VARCHAR(64) NOT NULL,
    client_id BIGINT NOT NULL,
    create_time TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    last_update_time TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE UNIQUE INDEX uk_t_ds_jdbc_registry_dataKey ON t_ds_jdbc_registry_data (data_key);

DROP TABLE IF EXISTS t_ds_jdbc_registry_lock;
CREATE TABLE t_ds_jdbc_registry_lock (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    lock_key VARCHAR(256) NOT NULL,
    lock_owner VARCHAR(256) NOT NULL,
    client_id BIGINT NOT NULL,
    create_time TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE UNIQUE INDEX uk_t_ds_jdbc_registry_lockKey ON t_ds_jdbc_registry_lock (lock_key);

DROP TABLE IF EXISTS t_ds_jdbc_registry_client_heartbeat;
CREATE TABLE t_ds_jdbc_registry_client_heartbeat (
    id BIGINT NOT NULL PRIMARY KEY,
    client_name VARCHAR(256) NOT NULL,
    last_heartbeat_time BIGINT NOT NULL,
    connection_config CLOB NOT NULL,
    create_time TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);
