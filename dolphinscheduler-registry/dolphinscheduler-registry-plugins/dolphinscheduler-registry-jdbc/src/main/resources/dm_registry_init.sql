/* Derived from mysql_registry_init.sql; ENGINE stripped; KEY->CREATE INDEX for Dameng.
 * MySQL-compatible mode: unquoted lowercase identifiers for JDBC/MyBatis (same as dolphinscheduler_dm.sql t_ds_jdbc_* section).
 */

/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
*/
BEGIN
  EXECUTE IMMEDIATE 'DROP TABLE t_ds_jdbc_registry_data';
EXCEPTION
  WHEN OTHERS THEN NULL;
END;
CREATE TABLE t_ds_jdbc_registry_data
(
    id BIGINT NOT NULL IDENTITY(1,1),
    data_key         varchar(256) NOT NULL COMMENT 'key, like zookeeper node path',
    data_value CLOB NOT NULL COMMENT 'data, like zookeeper node value',
    data_type        varchar(64)  NOT NULL COMMENT 'EPHEMERAL, PERSISTENT',
    client_id        BIGINT   NOT NULL COMMENT 'client id',
    create_time      timestamp    NOT NULL DEFAULT CURRENT_TIMESTAMP COMMENT 'create time',
    last_update_time timestamp    NOT NULL DEFAULT CURRENT_TIMESTAMP COMMENT 'last update time',
    PRIMARY KEY (id)
);
CREATE UNIQUE INDEX t_ds_jdbc_registry_data_uk_t_ds_jdbc_registry_dataKey ON t_ds_jdbc_registry_data (data_key);
BEGIN
  EXECUTE IMMEDIATE 'DROP TABLE t_ds_jdbc_registry_lock';
EXCEPTION
  WHEN OTHERS THEN NULL;
END;
CREATE TABLE t_ds_jdbc_registry_lock
(
    id BIGINT NOT NULL IDENTITY(1,1),
    lock_key    varchar(256) NOT NULL COMMENT 'lock path',
    lock_owner  varchar(256) NOT NULL COMMENT 'the lock owner, ip_processId',
    client_id   BIGINT   NOT NULL COMMENT 'client id',
    create_time timestamp    NOT NULL DEFAULT CURRENT_TIMESTAMP COMMENT 'create time',
    PRIMARY KEY (id)
);
CREATE UNIQUE INDEX t_ds_jdbc_registry_lock_uk_t_ds_jdbc_registry_lockKey ON t_ds_jdbc_registry_lock (lock_key);
BEGIN
  EXECUTE IMMEDIATE 'DROP TABLE t_ds_jdbc_registry_client_heartbeat';
EXCEPTION
  WHEN OTHERS THEN NULL;
END;
CREATE TABLE t_ds_jdbc_registry_client_heartbeat
(
    id                  BIGINT   NOT NULL COMMENT 'primary key',
    client_name         varchar(256) NOT NULL COMMENT 'client name, ip_processId',
    last_heartbeat_time BIGINT   NOT NULL COMMENT 'last heartbeat timestamp',
    connection_config CLOB NOT NULL COMMENT 'connection config',
    create_time         timestamp    NOT NULL DEFAULT CURRENT_TIMESTAMP COMMENT 'create time',
    PRIMARY KEY (id)
);
BEGIN
  EXECUTE IMMEDIATE 'DROP TABLE t_ds_jdbc_registry_data_change_event';
EXCEPTION
  WHEN OTHERS THEN NULL;
END;
CREATE TABLE t_ds_jdbc_registry_data_change_event
(
    id BIGINT NOT NULL IDENTITY(1,1),
    event_type         varchar(64) NOT NULL COMMENT 'ADD, UPDATE, DELETE',
    jdbc_registry_data CLOB NOT NULL COMMENT 'jdbc registry data',
    create_time        timestamp   NOT NULL DEFAULT CURRENT_TIMESTAMP COMMENT 'create time',
    PRIMARY KEY (id)
);
