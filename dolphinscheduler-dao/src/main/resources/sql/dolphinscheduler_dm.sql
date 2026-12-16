/*
 * Dameng DM init script derived from dolphinscheduler_mysql.sql.
 *
 * MySQL-compatible mode (e.g. COMPATIBLE_MODE=4): t_ds_* tables/columns/index names are UNQUOTED
 * lowercase snake_case so JDBC/MyBatis-Plus SQL (also unquoted) resolves to the same objects.
 * Avoid Oracle-style CREATE TABLE "t_ds_foo" here — unquoted DML would otherwise miss quoted identifiers.
 *
 * QRTZ_* Quartz tables keep quoted uppercase column names for JDBC JobStore / StdJDBCDelegate.
 *
 * ENGINE stripped; KEY -> CREATE [UNIQUE] INDEX; INSERT IGNORE -> INSERT;
 * AUTO_INCREMENT -> IDENTITY(1,1); strip ON UPDATE CURRENT_TIMESTAMP.
 * MySQL widths (int(11), bigint(13)), blob/text -> DM INT/BIGINT/BLOB/CLOB (avoid -22007 invalid datatype).
 * Exception: task_params / plugin_params / plugin_instance_params use VARCHAR(32767) not CLOB —
 * Dameng JDBC+MyBatis ClobTypeHandler can throw DMException Invalid message on DmdbClob.length when Master reads DAG.
 * DROP TABLE IF EXISTS -> PL/SQL EXECUTE IMMEDIATE (avoids -30000 on IF EXISTS in some clients).
 * QRTZ_*: single FK-safe DROP sequence (DM cannot drop parent while children reference it).
 * Seed INSERT into IDENTITY columns: SET IDENTITY_INSERT ON + explicit column list.
 * Run as whole script or use a runner that supports anonymous PL/SQL blocks.
 * Validate on target DM instance.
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

-- ----------------------------
-- Quartz: DROP in FK-safe order (children before parents)
-- ----------------------------
BEGIN
  EXECUTE IMMEDIATE 'DROP TABLE QRTZ_LOCKS';
EXCEPTION
  WHEN OTHERS THEN NULL;
END;
BEGIN
  EXECUTE IMMEDIATE 'DROP TABLE QRTZ_PAUSED_TRIGGER_GRPS';
EXCEPTION
  WHEN OTHERS THEN NULL;
END;
BEGIN
  EXECUTE IMMEDIATE 'DROP TABLE QRTZ_SCHEDULER_STATE';
EXCEPTION
  WHEN OTHERS THEN NULL;
END;
BEGIN
  EXECUTE IMMEDIATE 'DROP TABLE QRTZ_FIRED_TRIGGERS';
EXCEPTION
  WHEN OTHERS THEN NULL;
END;
BEGIN
  EXECUTE IMMEDIATE 'DROP TABLE QRTZ_CALENDARS';
EXCEPTION
  WHEN OTHERS THEN NULL;
END;
BEGIN
  EXECUTE IMMEDIATE 'DROP TABLE QRTZ_BLOB_TRIGGERS';
EXCEPTION
  WHEN OTHERS THEN NULL;
END;
BEGIN
  EXECUTE IMMEDIATE 'DROP TABLE QRTZ_CRON_TRIGGERS';
EXCEPTION
  WHEN OTHERS THEN NULL;
END;
BEGIN
  EXECUTE IMMEDIATE 'DROP TABLE QRTZ_SIMPLE_TRIGGERS';
EXCEPTION
  WHEN OTHERS THEN NULL;
END;
BEGIN
  EXECUTE IMMEDIATE 'DROP TABLE QRTZ_SIMPROP_TRIGGERS';
EXCEPTION
  WHEN OTHERS THEN NULL;
END;
BEGIN
  EXECUTE IMMEDIATE 'DROP TABLE QRTZ_TRIGGERS';
EXCEPTION
  WHEN OTHERS THEN NULL;
END;
BEGIN
  EXECUTE IMMEDIATE 'DROP TABLE QRTZ_JOB_DETAILS';
EXCEPTION
  WHEN OTHERS THEN NULL;
END;

-- Table structure for QRTZ_JOB_DETAILS
-- ----------------------------
CREATE TABLE QRTZ_JOB_DETAILS (
    "SCHED_NAME" varchar(120) NOT NULL,
    "JOB_NAME" varchar(200) NOT NULL,
    "JOB_GROUP" varchar(200) NOT NULL,
    "DESCRIPTION" varchar(250) DEFAULT NULL,
    "JOB_CLASS_NAME" varchar(250) NOT NULL,
    "IS_DURABLE" varchar(1) NOT NULL,
    "IS_NONCONCURRENT" varchar(1) NOT NULL,
    "IS_UPDATE_DATA" varchar(1) NOT NULL,
    "REQUESTS_RECOVERY" varchar(1) NOT NULL,
    "JOB_DATA" BLOB,
    PRIMARY KEY ("SCHED_NAME","JOB_NAME","JOB_GROUP")
);
CREATE INDEX "QRTZ_JOB_DETAILS_IDX_QRTZ_J_REQ_RECOVERY" ON QRTZ_JOB_DETAILS ("SCHED_NAME","REQUESTS_RECOVERY");
CREATE INDEX "QRTZ_JOB_DETAILS_IDX_QRTZ_J_GRP" ON QRTZ_JOB_DETAILS ("SCHED_NAME","JOB_GROUP");

-- ----------------------------
-- Records of QRTZ_JOB_DETAILS
-- ----------------------------

-- ----------------------------
-- Table structure for QRTZ_TRIGGERS
-- ----------------------------
CREATE TABLE QRTZ_TRIGGERS (
     "SCHED_NAME" varchar(120) NOT NULL,
     "TRIGGER_NAME" varchar(200) NOT NULL,
     "TRIGGER_GROUP" varchar(200) NOT NULL,
     "JOB_NAME" varchar(200) NOT NULL,
     "JOB_GROUP" varchar(200) NOT NULL,
     "DESCRIPTION" varchar(250) DEFAULT NULL,
     "NEXT_FIRE_TIME" BIGINT DEFAULT NULL,
     "PREV_FIRE_TIME" BIGINT DEFAULT NULL,
     "PRIORITY" INT DEFAULT NULL,
     "TRIGGER_STATE" varchar(16) NOT NULL,
     "TRIGGER_TYPE" varchar(8) NOT NULL,
     "START_TIME" BIGINT NOT NULL,
     "END_TIME" BIGINT DEFAULT NULL,
     "CALENDAR_NAME" varchar(200) DEFAULT NULL,
     "MISFIRE_INSTR" SMALLINT DEFAULT NULL,
     "JOB_DATA" BLOB,
     PRIMARY KEY ("SCHED_NAME","TRIGGER_NAME","TRIGGER_GROUP"),
     CONSTRAINT "QRTZ_TRIGGERS_ibfk_1" FOREIGN KEY ("SCHED_NAME", "JOB_NAME", "JOB_GROUP") REFERENCES QRTZ_JOB_DETAILS ("SCHED_NAME", "JOB_NAME", "JOB_GROUP")
);
CREATE INDEX "QRTZ_TRIGGERS_IDX_QRTZ_T_J" ON QRTZ_TRIGGERS ("SCHED_NAME","JOB_NAME","JOB_GROUP");
CREATE INDEX "QRTZ_TRIGGERS_IDX_QRTZ_T_JG" ON QRTZ_TRIGGERS ("SCHED_NAME","JOB_GROUP");
CREATE INDEX "QRTZ_TRIGGERS_IDX_QRTZ_T_C" ON QRTZ_TRIGGERS ("SCHED_NAME","CALENDAR_NAME");
CREATE INDEX "QRTZ_TRIGGERS_IDX_QRTZ_T_G" ON QRTZ_TRIGGERS ("SCHED_NAME","TRIGGER_GROUP");
CREATE INDEX "QRTZ_TRIGGERS_IDX_QRTZ_T_STATE" ON QRTZ_TRIGGERS ("SCHED_NAME","TRIGGER_STATE");
CREATE INDEX "QRTZ_TRIGGERS_IDX_QRTZ_T_N_STATE" ON QRTZ_TRIGGERS ("SCHED_NAME","TRIGGER_NAME","TRIGGER_GROUP","TRIGGER_STATE");
CREATE INDEX "QRTZ_TRIGGERS_IDX_QRTZ_T_N_G_STATE" ON QRTZ_TRIGGERS ("SCHED_NAME","TRIGGER_GROUP","TRIGGER_STATE");
CREATE INDEX "QRTZ_TRIGGERS_IDX_QRTZ_T_NEXT_FIRE_TIME" ON QRTZ_TRIGGERS ("SCHED_NAME","NEXT_FIRE_TIME");
CREATE INDEX "QRTZ_TRIGGERS_IDX_QRTZ_T_NFT_ST" ON QRTZ_TRIGGERS ("SCHED_NAME","TRIGGER_STATE","NEXT_FIRE_TIME");
CREATE INDEX "QRTZ_TRIGGERS_IDX_QRTZ_T_NFT_MISFIRE" ON QRTZ_TRIGGERS ("SCHED_NAME","MISFIRE_INSTR","NEXT_FIRE_TIME");
CREATE INDEX "QRTZ_TRIGGERS_IDX_QRTZ_T_NFT_ST_MISFIRE" ON QRTZ_TRIGGERS ("SCHED_NAME","MISFIRE_INSTR","NEXT_FIRE_TIME","TRIGGER_STATE");
CREATE INDEX "QRTZ_TRIGGERS_IDX_QRTZ_T_NFT_ST_MISFIRE_GRP" ON QRTZ_TRIGGERS ("SCHED_NAME","MISFIRE_INSTR","NEXT_FIRE_TIME","TRIGGER_GROUP","TRIGGER_STATE");

-- ----------------------------
-- Records of QRTZ_TRIGGERS
-- ----------------------------

-- ----------------------------
-- Table structure for QRTZ_BLOB_TRIGGERS
-- ----------------------------
CREATE TABLE QRTZ_BLOB_TRIGGERS (
  "SCHED_NAME" varchar(120) NOT NULL,
  "TRIGGER_NAME" varchar(200) NOT NULL,
  "TRIGGER_GROUP" varchar(200) NOT NULL,
  "BLOB_DATA" BLOB,
  PRIMARY KEY ("SCHED_NAME","TRIGGER_NAME","TRIGGER_GROUP"),
  CONSTRAINT "QRTZ_BLOB_TRIGGERS_ibfk_1" FOREIGN KEY ("SCHED_NAME", "TRIGGER_NAME", "TRIGGER_GROUP") REFERENCES QRTZ_TRIGGERS ("SCHED_NAME", "TRIGGER_NAME", "TRIGGER_GROUP")
);
CREATE INDEX "QRTZ_BLOB_TRIGGERS_SCHED_NAME" ON QRTZ_BLOB_TRIGGERS ("SCHED_NAME","TRIGGER_NAME","TRIGGER_GROUP");

-- ----------------------------
-- Records of QRTZ_BLOB_TRIGGERS
-- ----------------------------

-- ----------------------------
-- Table structure for QRTZ_CALENDARS
-- ----------------------------
CREATE TABLE QRTZ_CALENDARS (
  "SCHED_NAME" varchar(120) NOT NULL,
  "CALENDAR_NAME" varchar(200) NOT NULL,
  "CALENDAR" BLOB NOT NULL,
  PRIMARY KEY ("SCHED_NAME","CALENDAR_NAME")
);

-- ----------------------------
-- Records of QRTZ_CALENDARS
-- ----------------------------

-- ----------------------------
-- Table structure for QRTZ_CRON_TRIGGERS
-- ----------------------------
CREATE TABLE QRTZ_CRON_TRIGGERS (
  "SCHED_NAME" varchar(120) NOT NULL,
  "TRIGGER_NAME" varchar(200) NOT NULL,
  "TRIGGER_GROUP" varchar(200) NOT NULL,
  "CRON_EXPRESSION" varchar(120) NOT NULL,
  "TIME_ZONE_ID" varchar(80) DEFAULT NULL,
  PRIMARY KEY ("SCHED_NAME","TRIGGER_NAME","TRIGGER_GROUP"),
  CONSTRAINT "QRTZ_CRON_TRIGGERS_ibfk_1" FOREIGN KEY ("SCHED_NAME", "TRIGGER_NAME", "TRIGGER_GROUP") REFERENCES QRTZ_TRIGGERS ("SCHED_NAME", "TRIGGER_NAME", "TRIGGER_GROUP")
);

-- ----------------------------
-- Records of QRTZ_CRON_TRIGGERS
-- ----------------------------

-- ----------------------------
-- Table structure for QRTZ_FIRED_TRIGGERS
-- ----------------------------
CREATE TABLE QRTZ_FIRED_TRIGGERS (
  "SCHED_NAME" varchar(120) NOT NULL,
  "ENTRY_ID" varchar(200) NOT NULL,
  "TRIGGER_NAME" varchar(200) NOT NULL,
  "TRIGGER_GROUP" varchar(200) NOT NULL,
  "INSTANCE_NAME" varchar(200) NOT NULL,
  "FIRED_TIME" BIGINT NOT NULL,
  "SCHED_TIME" BIGINT NOT NULL,
  "PRIORITY" INT NOT NULL,
  "STATE" varchar(16) NOT NULL,
  "JOB_NAME" varchar(200) DEFAULT NULL,
  "JOB_GROUP" varchar(200) DEFAULT NULL,
  "IS_NONCONCURRENT" varchar(1) DEFAULT NULL,
  "REQUESTS_RECOVERY" varchar(1) DEFAULT NULL,
  PRIMARY KEY ("SCHED_NAME","ENTRY_ID")
);
CREATE INDEX "QRTZ_FIRED_TRIGGERS_IDX_QRTZ_FT_TRIG_INST_NAME" ON QRTZ_FIRED_TRIGGERS ("SCHED_NAME","INSTANCE_NAME");
CREATE INDEX "QRTZ_FIRED_TRIGGERS_IDX_QRTZ_FT_INST_JOB_REQ_RCVRY" ON QRTZ_FIRED_TRIGGERS ("SCHED_NAME","INSTANCE_NAME","REQUESTS_RECOVERY");
CREATE INDEX "QRTZ_FIRED_TRIGGERS_IDX_QRTZ_FT_J_G" ON QRTZ_FIRED_TRIGGERS ("SCHED_NAME","JOB_NAME","JOB_GROUP");
CREATE INDEX "QRTZ_FIRED_TRIGGERS_IDX_QRTZ_FT_JG" ON QRTZ_FIRED_TRIGGERS ("SCHED_NAME","JOB_GROUP");
CREATE INDEX "QRTZ_FIRED_TRIGGERS_IDX_QRTZ_FT_T_G" ON QRTZ_FIRED_TRIGGERS ("SCHED_NAME","TRIGGER_NAME","TRIGGER_GROUP");
CREATE INDEX "QRTZ_FIRED_TRIGGERS_IDX_QRTZ_FT_TG" ON QRTZ_FIRED_TRIGGERS ("SCHED_NAME","TRIGGER_GROUP");

-- ----------------------------
-- Records of QRTZ_FIRED_TRIGGERS
-- ----------------------------

-- ----------------------------
-- Table structure for QRTZ_LOCKS
-- ----------------------------
CREATE TABLE QRTZ_LOCKS (
  "SCHED_NAME" varchar(120) NOT NULL,
  "LOCK_NAME" varchar(40) NOT NULL,
  PRIMARY KEY ("SCHED_NAME","LOCK_NAME")
);

-- ----------------------------
-- Records of QRTZ_LOCKS
-- ----------------------------

-- ----------------------------
-- Table structure for QRTZ_PAUSED_TRIGGER_GRPS
-- ----------------------------
CREATE TABLE QRTZ_PAUSED_TRIGGER_GRPS (
  "SCHED_NAME" varchar(120) NOT NULL,
  "TRIGGER_GROUP" varchar(200) NOT NULL,
  PRIMARY KEY ("SCHED_NAME","TRIGGER_GROUP")
);

-- ----------------------------
-- Records of QRTZ_PAUSED_TRIGGER_GRPS
-- ----------------------------

-- ----------------------------
-- Table structure for QRTZ_SCHEDULER_STATE
-- ----------------------------
CREATE TABLE QRTZ_SCHEDULER_STATE (
  "SCHED_NAME" varchar(120) NOT NULL,
  "INSTANCE_NAME" varchar(200) NOT NULL,
  "LAST_CHECKIN_TIME" BIGINT NOT NULL,
  "CHECKIN_INTERVAL" BIGINT NOT NULL,
  PRIMARY KEY ("SCHED_NAME","INSTANCE_NAME")
);

-- ----------------------------
-- Records of QRTZ_SCHEDULER_STATE
-- ----------------------------

-- ----------------------------
-- Table structure for QRTZ_SIMPLE_TRIGGERS
-- ----------------------------
CREATE TABLE QRTZ_SIMPLE_TRIGGERS (
  "SCHED_NAME" varchar(120) NOT NULL,
  "TRIGGER_NAME" varchar(200) NOT NULL,
  "TRIGGER_GROUP" varchar(200) NOT NULL,
  "REPEAT_COUNT" BIGINT NOT NULL,
  "REPEAT_INTERVAL" BIGINT NOT NULL,
  "TIMES_TRIGGERED" BIGINT NOT NULL,
  PRIMARY KEY ("SCHED_NAME","TRIGGER_NAME","TRIGGER_GROUP"),
  CONSTRAINT "QRTZ_SIMPLE_TRIGGERS_ibfk_1" FOREIGN KEY ("SCHED_NAME", "TRIGGER_NAME", "TRIGGER_GROUP") REFERENCES QRTZ_TRIGGERS ("SCHED_NAME", "TRIGGER_NAME", "TRIGGER_GROUP")
);

-- ----------------------------
-- Records of QRTZ_SIMPLE_TRIGGERS
-- ----------------------------

-- ----------------------------
-- Table structure for QRTZ_SIMPROP_TRIGGERS
-- ----------------------------
CREATE TABLE QRTZ_SIMPROP_TRIGGERS (
  "SCHED_NAME" varchar(120) NOT NULL,
  "TRIGGER_NAME" varchar(200) NOT NULL,
  "TRIGGER_GROUP" varchar(200) NOT NULL,
  "STR_PROP_1" varchar(512) DEFAULT NULL,
  "STR_PROP_2" varchar(512) DEFAULT NULL,
  "STR_PROP_3" varchar(512) DEFAULT NULL,
  "INT_PROP_1" INT DEFAULT NULL,
  "INT_PROP_2" INT DEFAULT NULL,
  "LONG_PROP_1" BIGINT DEFAULT NULL,
  "LONG_PROP_2" BIGINT DEFAULT NULL,
  "DEC_PROP_1" decimal(13,4) DEFAULT NULL,
  "DEC_PROP_2" decimal(13,4) DEFAULT NULL,
  "BOOL_PROP_1" varchar(1) DEFAULT NULL,
  "BOOL_PROP_2" varchar(1) DEFAULT NULL,
  PRIMARY KEY ("SCHED_NAME","TRIGGER_NAME","TRIGGER_GROUP"),
  CONSTRAINT "QRTZ_SIMPROP_TRIGGERS_ibfk_1" FOREIGN KEY ("SCHED_NAME", "TRIGGER_NAME", "TRIGGER_GROUP") REFERENCES QRTZ_TRIGGERS ("SCHED_NAME", "TRIGGER_NAME", "TRIGGER_GROUP")
);

-- ----------------------------
-- Records of QRTZ_SIMPROP_TRIGGERS
-- ----------------------------

-- ----------------------------
-- Table structure for t_ds_access_token
-- ----------------------------
BEGIN
  EXECUTE IMMEDIATE 'DROP TABLE t_ds_access_token';
EXCEPTION
  WHEN OTHERS THEN NULL;
END;
CREATE TABLE t_ds_access_token (
  id INT NOT NULL IDENTITY(1,1),
  user_id INT DEFAULT NULL COMMENT 'user id',
  token varchar(64) DEFAULT NULL COMMENT 'token',
  expire_time datetime DEFAULT NULL COMMENT 'end time of token ',
  create_time datetime DEFAULT NULL COMMENT 'create time',
  update_time datetime DEFAULT NULL COMMENT 'update time',
  PRIMARY KEY (id)
);

-- ----------------------------
-- Records of t_ds_access_token
-- ----------------------------
SET IDENTITY_INSERT t_ds_access_token ON;
INSERT INTO t_ds_access_token ( user_id, token, expire_time, create_time, update_time)
VALUES ( 1, 'cd5827fcf0a00d6cdd65ed1784da8365', '2100-08-15 17:15:23', '2026-04-03 17:15:44', '2026-04-03 17:15:44');
SET IDENTITY_INSERT t_ds_access_token OFF;

-- ----------------------------
-- Table structure for t_ds_alert
-- ----------------------------
BEGIN
  EXECUTE IMMEDIATE 'DROP TABLE t_ds_alert';
EXCEPTION
  WHEN OTHERS THEN NULL;
END;
CREATE TABLE t_ds_alert (
  id INT NOT NULL IDENTITY(1,1),
  title varchar(512) DEFAULT NULL COMMENT 'title',
  sign char(40) NOT NULL DEFAULT '' COMMENT 'sign=sha1(content)',
  content CLOB COMMENT 'Message content (can be email, can be SMS. Mail is stored in JSON map, and SMS is string)',
  alert_status TINYINT DEFAULT '0' COMMENT '0:wait running,1:success,2:failed',
  warning_type TINYINT DEFAULT '2' COMMENT '1 workflow is successfully, 2 workflow/task is failed',
  log CLOB COMMENT 'log',
  alertgroup_id INT DEFAULT NULL COMMENT 'alert group id',
  create_time datetime DEFAULT NULL COMMENT 'create time',
  update_time datetime DEFAULT NULL COMMENT 'update time',
  project_code BIGINT DEFAULT NULL COMMENT 'project_code',
  workflow_definition_code BIGINT DEFAULT NULL COMMENT 'workflow_definition_code',
  workflow_instance_id INT DEFAULT NULL COMMENT 'workflow_instance_id',
  alert_type INT DEFAULT NULL COMMENT 'alert_type',
  PRIMARY KEY (id)
);
CREATE INDEX t_ds_alert_idx_status ON t_ds_alert (alert_status);
CREATE INDEX t_ds_alert_idx_sign ON t_ds_alert (sign);

-- ----------------------------
-- Records of t_ds_alert
-- ----------------------------

-- ----------------------------
-- Table structure for t_ds_alertgroup
-- ----------------------------
BEGIN
  EXECUTE IMMEDIATE 'DROP TABLE t_ds_alertgroup';
EXCEPTION
  WHEN OTHERS THEN NULL;
END;
CREATE TABLE t_ds_alertgroup(
  id INT NOT NULL IDENTITY(1,1),
  alert_instance_ids varchar (255) DEFAULT NULL COMMENT 'alert instance ids',
  create_user_id INT DEFAULT NULL COMMENT 'create user id',
  group_name     varchar(255) DEFAULT NULL COMMENT 'group name',
  description    varchar(255) DEFAULT NULL,
  create_time    datetime     DEFAULT NULL COMMENT 'create time',
  update_time    datetime     DEFAULT NULL COMMENT 'update time',
  PRIMARY KEY (id)
);
CREATE UNIQUE INDEX t_ds_alertgroup_t_ds_alertgroup_name_un ON t_ds_alertgroup (group_name);

-- ----------------------------
-- Records of t_ds_alertgroup
-- ----------------------------

-- ----------------------------
-- Table structure for t_ds_command
-- ----------------------------
BEGIN
  EXECUTE IMMEDIATE 'DROP TABLE t_ds_command';
EXCEPTION
  WHEN OTHERS THEN NULL;
END;
CREATE TABLE t_ds_command (
  id INT NOT NULL IDENTITY(1,1),
  command_type              TINYINT DEFAULT NULL COMMENT 'Command type: 0 start workflow, 1 start execution from current node, 2 resume fault-tolerant workflow, 3 resume pause workflow, 4 start execution from failed node, 5 complement, 6 schedule, 7 rerun, 8 pause, 9 stop, 10 resume waiting thread',
  workflow_definition_code   BIGINT NOT NULL COMMENT 'workflow definition code',
  workflow_definition_version INT DEFAULT '0' COMMENT 'workflow definition version',
  workflow_instance_id       INT DEFAULT '0' COMMENT 'workflow instance id',
  command_param CLOB COMMENT 'json command parameters',
  task_depend_type          TINYINT DEFAULT NULL COMMENT 'Node dependency type: 0 current node, 1 forward, 2 backward',
  failure_strategy          TINYINT DEFAULT '0' COMMENT 'Failed policy: 0 end, 1 continue',
  warning_type              TINYINT DEFAULT '0' COMMENT 'Alarm type: 0 is not sent, 1 workflow is sent successfully, 2 workflow is sent failed, 3 workflow is sent successfully and all failures are sent',
  warning_group_id          INT DEFAULT NULL COMMENT 'warning group',
  schedule_time             datetime DEFAULT NULL COMMENT 'schedule time',
  start_time                datetime DEFAULT NULL COMMENT 'start time',
  executor_id               INT DEFAULT NULL COMMENT 'executor id',
  update_time               datetime DEFAULT NULL COMMENT 'update time',
  workflow_instance_priority INT DEFAULT '2' COMMENT 'workflow instance priority: 0 Highest,1 High,2 Medium,3 Low,4 Lowest',
  worker_group              varchar(255)  COMMENT 'worker group',
  tenant_code               varchar(64) DEFAULT 'default' COMMENT 'tenant code',
  environment_code          BIGINT DEFAULT '-1' COMMENT 'environment code',
  dry_run                   TINYINT DEFAULT '0' COMMENT 'dry run flag：0 normal, 1 dry run',
  PRIMARY KEY (id)
);
CREATE INDEX t_ds_command_priority_id_index ON t_ds_command (workflow_instance_priority,id);

-- ----------------------------
-- Records of t_ds_command
-- ----------------------------

-- ----------------------------
-- Table structure for t_ds_datasource
-- ----------------------------
BEGIN
  EXECUTE IMMEDIATE 'DROP TABLE t_ds_datasource';
EXCEPTION
  WHEN OTHERS THEN NULL;
END;
CREATE TABLE t_ds_datasource (
  id INT NOT NULL IDENTITY(1,1),
  name varchar(64) NOT NULL COMMENT 'data source name',
  note varchar(255) DEFAULT NULL COMMENT 'description',
  type TINYINT NOT NULL COMMENT 'data source type: 0:mysql,1:postgresql,2:hive,3:spark',
  user_id INT NOT NULL COMMENT 'the creator id',
  connection_params CLOB NOT NULL COMMENT 'json connection params',
  create_time datetime NOT NULL COMMENT 'create time',
  update_time datetime DEFAULT NULL COMMENT 'update time',
  PRIMARY KEY (id)
);
CREATE UNIQUE INDEX t_ds_datasource_t_ds_datasource_name_un ON t_ds_datasource (name,type);

-- ----------------------------
-- Records of t_ds_datasource
-- ----------------------------

-- ----------------------------
-- Table structure for t_ds_error_command
-- ----------------------------
BEGIN
  EXECUTE IMMEDIATE 'DROP TABLE t_ds_error_command';
EXCEPTION
  WHEN OTHERS THEN NULL;
END;
CREATE TABLE t_ds_error_command (
  id INT NOT NULL COMMENT 'key',
  command_type TINYINT DEFAULT NULL COMMENT 'command type',
  executor_id INT DEFAULT NULL COMMENT 'executor id',
  workflow_definition_code BIGINT NOT NULL COMMENT 'workflow definition code',
  workflow_definition_version INT DEFAULT '0' COMMENT 'workflow definition version',
  workflow_instance_id INT DEFAULT '0' COMMENT 'workflow instance id: 0',
  command_param CLOB COMMENT 'json command parameters',
  task_depend_type TINYINT DEFAULT NULL COMMENT 'task depend type',
  failure_strategy TINYINT DEFAULT '0' COMMENT 'failure strategy',
  warning_type TINYINT DEFAULT '0' COMMENT 'warning type',
  warning_group_id INT DEFAULT NULL COMMENT 'warning group id',
  schedule_time datetime DEFAULT NULL COMMENT 'scheduler time',
  start_time datetime DEFAULT NULL COMMENT 'start time',
  update_time datetime DEFAULT NULL COMMENT 'update time',
  workflow_instance_priority INT DEFAULT '2' COMMENT 'workflow instance priority, 0 Highest,1 High,2 Medium,3 Low,4 Lowest',
  worker_group varchar(255)  COMMENT 'worker group',
  tenant_code  varchar(64) DEFAULT 'default' COMMENT 'tenant code',
  environment_code BIGINT DEFAULT '-1' COMMENT 'environment code',
  message CLOB COMMENT 'message',
  dry_run TINYINT DEFAULT '0' COMMENT 'dry run flag: 0 normal, 1 dry run',
  PRIMARY KEY (id)
);

-- ----------------------------
-- Records of t_ds_error_command
-- ----------------------------

-- ----------------------------
-- Table structure for t_ds_workflow_definition
-- ----------------------------
BEGIN
  EXECUTE IMMEDIATE 'DROP TABLE t_ds_workflow_definition';
EXCEPTION
  WHEN OTHERS THEN NULL;
END;
CREATE TABLE t_ds_workflow_definition (
  id INT NOT NULL IDENTITY(1,1),
  code BIGINT NOT NULL COMMENT 'encoding',
  name varchar(255) DEFAULT NULL COMMENT 'workflow definition name',
  version INT NOT NULL DEFAULT '1' COMMENT 'workflow definition version',
  description CLOB COMMENT 'description',
  project_code BIGINT NOT NULL COMMENT 'project code',
  release_state TINYINT DEFAULT NULL COMMENT 'workflow definition release state：0:offline,1:online',
  user_id INT DEFAULT NULL COMMENT 'workflow definition creator id',
  global_params CLOB COMMENT 'global parameters',
  flag TINYINT DEFAULT NULL COMMENT '0 not available, 1 available',
  locations CLOB COMMENT 'Node location information',
  warning_group_id INT DEFAULT NULL COMMENT 'alert group id',
  timeout INT DEFAULT '0' COMMENT 'time out, unit: minute',
  execution_type TINYINT DEFAULT '0' COMMENT 'execution_type 0:parallel,1:serial wait,2:serial discard,3:serial priority',
  create_time datetime NOT NULL COMMENT 'create time',
  update_time datetime NOT NULL COMMENT 'update time',
  PRIMARY KEY (id)
);
CREATE UNIQUE INDEX t_ds_workflow_definition_workflow_unique ON t_ds_workflow_definition (name,project_code);
CREATE UNIQUE INDEX t_ds_workflow_definition_uniq_workflow_definition_code ON t_ds_workflow_definition (code);
CREATE INDEX t_ds_workflow_definition_idx_project_code ON t_ds_workflow_definition (project_code);

-- ----------------------------
-- Table structure for t_ds_workflow_definition_log
-- ----------------------------
BEGIN
  EXECUTE IMMEDIATE 'DROP TABLE t_ds_workflow_definition_log';
EXCEPTION
  WHEN OTHERS THEN NULL;
END;
CREATE TABLE t_ds_workflow_definition_log (
  id INT NOT NULL IDENTITY(1,1),
  code BIGINT NOT NULL COMMENT 'encoding',
  name varchar(255) DEFAULT NULL COMMENT 'workflow definition name',
  version INT NOT NULL DEFAULT '1' COMMENT 'workflow definition version',
  description CLOB COMMENT 'description',
  project_code BIGINT NOT NULL COMMENT 'project code',
  release_state TINYINT DEFAULT NULL COMMENT 'workflow definition release state：0:offline,1:online',
  user_id INT DEFAULT NULL COMMENT 'workflow definition creator id',
  global_params CLOB COMMENT 'global parameters',
  flag TINYINT DEFAULT NULL COMMENT '0 not available, 1 available',
  locations CLOB COMMENT 'Node location information',
  warning_group_id INT DEFAULT NULL COMMENT 'alert group id',
  timeout INT DEFAULT '0' COMMENT 'time out,unit: minute',
  execution_type TINYINT DEFAULT '0' COMMENT 'execution_type 0:parallel,1:serial wait,2:serial discard,3:serial priority',
  operator INT DEFAULT NULL COMMENT 'operator user id',
  operate_time datetime DEFAULT NULL COMMENT 'operate time',
  create_time datetime NOT NULL COMMENT 'create time',
  update_time datetime NOT NULL COMMENT 'update time',
  PRIMARY KEY (id)
);
CREATE UNIQUE INDEX t_ds_workflow_definition_log_uniq_idx_code_version ON t_ds_workflow_definition_log (code,version);
CREATE INDEX t_ds_workflow_definition_log_idx_project_code ON t_ds_workflow_definition_log (project_code);

-- ----------------------------
-- Table structure for t_ds_task_definition
-- ----------------------------
BEGIN
  EXECUTE IMMEDIATE 'DROP TABLE t_ds_task_definition';
EXCEPTION
  WHEN OTHERS THEN NULL;
END;
CREATE TABLE t_ds_task_definition (
  id INT NOT NULL IDENTITY(1,1),
  code BIGINT NOT NULL COMMENT 'encoding',
  name varchar(255) DEFAULT NULL COMMENT 'task definition name',
  version INT NOT NULL DEFAULT '1' COMMENT 'task definition version',
  description CLOB COMMENT 'description',
  project_code BIGINT NOT NULL COMMENT 'project code',
  user_id INT DEFAULT NULL COMMENT 'task definition creator id',
  task_type varchar(50) NOT NULL COMMENT 'task type',
  task_execute_type INT DEFAULT '0' COMMENT 'task execute type: 0-batch, 1-stream',
  task_params VARCHAR(32767) COMMENT 'job custom parameters',
  flag TINYINT DEFAULT NULL COMMENT '0 not available, 1 available',
  task_priority TINYINT DEFAULT '2' COMMENT 'job priority',
  worker_group varchar(255) DEFAULT NULL COMMENT 'worker grouping',
  environment_code BIGINT DEFAULT '-1' COMMENT 'environment code',
  fail_retry_times INT DEFAULT NULL COMMENT 'number of failed retries',
  fail_retry_interval INT DEFAULT NULL COMMENT 'failed retry interval',
  timeout_flag TINYINT DEFAULT '0' COMMENT 'timeout flag:0 close, 1 open',
  timeout_notify_strategy TINYINT DEFAULT NULL COMMENT 'timeout notification policy: 0 warning, 1 fail',
  timeout INT DEFAULT '0' COMMENT 'timeout length,unit: minute',
  delay_time INT DEFAULT '0' COMMENT 'delay execution time,unit: minute',
  resource_ids CLOB COMMENT 'resource id, separated by comma',
  task_group_id INT DEFAULT NULL COMMENT 'task group id',
  task_group_priority TINYINT DEFAULT '0' COMMENT 'task group priority',
  cpu_quota INT DEFAULT '-1' NOT NULL COMMENT 'cpuQuota(%): -1:Infinity',
  memory_max INT DEFAULT '-1' NOT NULL COMMENT 'MemoryMax(MB): -1:Infinity',
  create_time datetime NOT NULL COMMENT 'create time',
  update_time datetime NOT NULL COMMENT 'update time',
  PRIMARY KEY (id,code)
);
CREATE INDEX t_ds_task_definition_idx_project_code ON t_ds_task_definition (project_code);

-- ----------------------------
-- Table structure for t_ds_task_definition_log
-- ----------------------------
BEGIN
  EXECUTE IMMEDIATE 'DROP TABLE t_ds_task_definition_log';
EXCEPTION
  WHEN OTHERS THEN NULL;
END;
CREATE TABLE t_ds_task_definition_log (
  id INT NOT NULL IDENTITY(1,1),
  code BIGINT NOT NULL COMMENT 'encoding',
  name varchar(255) DEFAULT NULL COMMENT 'task definition name',
  version INT NOT NULL DEFAULT '1' COMMENT 'task definition version',
  description CLOB COMMENT 'description',
  project_code BIGINT NOT NULL COMMENT 'project code',
  user_id INT DEFAULT NULL COMMENT 'task definition creator id',
  task_type varchar(50) NOT NULL COMMENT 'task type',
  task_execute_type INT DEFAULT '0' COMMENT 'task execute type: 0-batch, 1-stream',
  task_params VARCHAR(32767) COMMENT 'job custom parameters',
  flag TINYINT DEFAULT NULL COMMENT '0 not available, 1 available',
  task_priority TINYINT DEFAULT '2' COMMENT 'job priority',
  worker_group varchar(255) DEFAULT NULL COMMENT 'worker grouping',
  environment_code BIGINT DEFAULT '-1' COMMENT 'environment code',
  fail_retry_times INT DEFAULT NULL COMMENT 'number of failed retries',
  fail_retry_interval INT DEFAULT NULL COMMENT 'failed retry interval',
  timeout_flag TINYINT DEFAULT '0' COMMENT 'timeout flag:0 close, 1 open',
  timeout_notify_strategy TINYINT DEFAULT NULL COMMENT 'timeout notification policy: 0 warning, 1 fail',
  timeout INT DEFAULT '0' COMMENT 'timeout length,unit: minute',
  delay_time INT DEFAULT '0' COMMENT 'delay execution time,unit: minute',
  resource_ids CLOB DEFAULT NULL COMMENT 'resource id, separated by comma',
  operator INT DEFAULT NULL COMMENT 'operator user id',
  task_group_id INT DEFAULT NULL COMMENT 'task group id',
  task_group_priority TINYINT DEFAULT 0 COMMENT 'task group priority',
  operate_time datetime DEFAULT NULL COMMENT 'operate time',
  cpu_quota INT DEFAULT '-1' NOT NULL COMMENT 'cpuQuota(%): -1:Infinity',
  memory_max INT DEFAULT '-1' NOT NULL COMMENT 'MemoryMax(MB): -1:Infinity',
  create_time datetime NOT NULL COMMENT 'create time',
  update_time datetime NOT NULL COMMENT 'update time',
  PRIMARY KEY (id)
);
CREATE INDEX t_ds_task_definition_log_idx_code_version ON t_ds_task_definition_log (code,version);
CREATE INDEX t_ds_task_definition_log_idx_project_code ON t_ds_task_definition_log (project_code);

-- ----------------------------
-- Table structure for t_ds_workflow_task_relation
-- ----------------------------
BEGIN
  EXECUTE IMMEDIATE 'DROP TABLE t_ds_workflow_task_relation';
EXCEPTION
  WHEN OTHERS THEN NULL;
END;
CREATE TABLE t_ds_workflow_task_relation (
  id INT NOT NULL IDENTITY(1,1),
  name varchar(255) DEFAULT NULL COMMENT 'relation name',
  project_code BIGINT NOT NULL COMMENT 'project code',
  workflow_definition_code BIGINT NOT NULL COMMENT 'workflow code',
  workflow_definition_version INT NOT NULL COMMENT 'workflow version',
  pre_task_code BIGINT NOT NULL COMMENT 'pre task code',
  pre_task_version INT NOT NULL COMMENT 'pre task version',
  post_task_code BIGINT NOT NULL COMMENT 'post task code',
  post_task_version INT NOT NULL COMMENT 'post task version',
  condition_type TINYINT DEFAULT NULL COMMENT 'condition type : 0 none, 1 judge 2 delay',
  condition_params CLOB COMMENT 'condition params(json)',
  create_time datetime NOT NULL COMMENT 'create time',
  update_time datetime NOT NULL COMMENT 'update time',
  PRIMARY KEY (id)
);
CREATE INDEX t_ds_workflow_task_relation_idx_code ON t_ds_workflow_task_relation (project_code,workflow_definition_code);
CREATE INDEX t_ds_workflow_task_relation_idx_pre_task_code_version ON t_ds_workflow_task_relation (pre_task_code,pre_task_version);
CREATE INDEX t_ds_workflow_task_relation_idx_post_task_code_version ON t_ds_workflow_task_relation (post_task_code,post_task_version);

-- ----------------------------
-- Table structure for t_ds_workflow_task_relation_log
-- ----------------------------
BEGIN
  EXECUTE IMMEDIATE 'DROP TABLE t_ds_workflow_task_relation_log';
EXCEPTION
  WHEN OTHERS THEN NULL;
END;
CREATE TABLE t_ds_workflow_task_relation_log (
  id INT NOT NULL IDENTITY(1,1),
  name varchar(255) DEFAULT NULL COMMENT 'relation name',
  project_code BIGINT NOT NULL COMMENT 'project code',
  workflow_definition_code BIGINT NOT NULL COMMENT 'workflow code',
  workflow_definition_version INT NOT NULL COMMENT 'workflow version',
  pre_task_code BIGINT NOT NULL COMMENT 'pre task code',
  pre_task_version INT NOT NULL COMMENT 'pre task version',
  post_task_code BIGINT NOT NULL COMMENT 'post task code',
  post_task_version INT NOT NULL COMMENT 'post task version',
  condition_type TINYINT DEFAULT NULL COMMENT 'condition type : 0 none, 1 judge 2 delay',
  condition_params CLOB COMMENT 'condition params(json)',
  operator INT DEFAULT NULL COMMENT 'operator user id',
  operate_time datetime DEFAULT NULL COMMENT 'operate time',
  create_time datetime NOT NULL COMMENT 'create time',
  update_time datetime NOT NULL COMMENT 'update time',
  PRIMARY KEY (id)
);
CREATE INDEX t_ds_workflow_task_relation_log_idx_workflow_code_version ON t_ds_workflow_task_relation_log (workflow_definition_code,workflow_definition_version);

-- ----------------------------
-- Table structure for t_ds_workflow_instance
-- ----------------------------
BEGIN
  EXECUTE IMMEDIATE 'DROP TABLE t_ds_workflow_instance';
EXCEPTION
  WHEN OTHERS THEN NULL;
END;
CREATE TABLE t_ds_workflow_instance (
  id INT NOT NULL IDENTITY(1,1),
  name varchar(255) DEFAULT NULL COMMENT 'workflow instance name',
  workflow_definition_code BIGINT NOT NULL COMMENT 'workflow definition code',
  workflow_definition_version INT NOT NULL DEFAULT '1' COMMENT 'workflow definition version',
  project_code BIGINT DEFAULT NULL COMMENT 'project code',
  state TINYINT DEFAULT NULL COMMENT 'workflow instance Status: 0 commit succeeded, 1 running, 2 prepare to pause, 3 pause, 4 prepare to stop, 5 stop, 6 fail, 7 succeed, 8 need fault tolerance, 9 kill, 10 wait for thread, 11 wait for dependency to complete',
  state_history CLOB DEFAULT NULL COMMENT 'state history desc',
  recovery TINYINT DEFAULT NULL COMMENT 'workflow instance failover flag：0:normal,1:failover instance',
  start_time datetime DEFAULT NULL COMMENT 'workflow instance start time',
  end_time datetime DEFAULT NULL COMMENT 'workflow instance end time',
  run_times INT DEFAULT NULL COMMENT 'workflow instance run times',
  host varchar(135) DEFAULT NULL COMMENT 'workflow instance host',
  command_type TINYINT DEFAULT NULL COMMENT 'command type',
  command_param CLOB COMMENT 'json command parameters',
  task_depend_type TINYINT DEFAULT NULL COMMENT 'task depend type. 0: only current node,1:before the node,2:later nodes',
  max_try_times TINYINT DEFAULT '0' COMMENT 'max try times',
  failure_strategy TINYINT DEFAULT '0' COMMENT 'failure strategy. 0:end the workflow when node failed,1:continue running the other nodes when node failed',
  warning_type TINYINT DEFAULT '0' COMMENT 'warning type. 0:no warning,1:warning if workflow success,2:warning if workflow failed,3:warning if success',
  warning_group_id INT DEFAULT NULL COMMENT 'warning group id',
  schedule_time datetime DEFAULT NULL COMMENT 'schedule time',
  command_start_time datetime DEFAULT NULL COMMENT 'command start time',
  global_params CLOB COMMENT 'global parameters',
  flag TINYINT DEFAULT '1' COMMENT 'flag',
  update_time timestamp NULL DEFAULT CURRENT_TIMESTAMP,
  is_sub_workflow INT DEFAULT '0' COMMENT 'flag, whether the workflow is sub workflow',
  executor_id INT NOT NULL COMMENT 'executor id',
  executor_name varchar(64) DEFAULT NULL COMMENT 'execute user name',
  history_cmd CLOB COMMENT 'history commands of workflow instance operation',
  workflow_instance_priority INT DEFAULT '2' COMMENT 'workflow instance priority. 0 Highest,1 High,2 Medium,3 Low,4 Lowest',
  worker_group varchar(255) DEFAULT NULL COMMENT 'worker group id',
  environment_code BIGINT DEFAULT '-1' COMMENT 'environment code',
  timeout INT DEFAULT '0' COMMENT 'time out',
  tenant_code varchar(64) DEFAULT 'default' COMMENT 'tenant code',
  var_pool CLOB COMMENT 'var_pool',
  dry_run TINYINT DEFAULT '0' COMMENT 'dry run flag：0 normal, 1 dry run',
  next_workflow_instance_id INT DEFAULT '0' COMMENT 'serial queue next workflowInstanceId',
  restart_time datetime DEFAULT NULL COMMENT 'workflow instance restart time',
  PRIMARY KEY (id)
);
CREATE INDEX t_ds_workflow_instance_workflow_instance_index ON t_ds_workflow_instance (workflow_definition_code,id);
CREATE INDEX t_ds_workflow_instance_start_time_index ON t_ds_workflow_instance (start_time,end_time);

-- ----------------------------
-- Table structure for t_ds_project
-- ----------------------------
BEGIN
  EXECUTE IMMEDIATE 'DROP TABLE t_ds_project';
EXCEPTION
  WHEN OTHERS THEN NULL;
END;
CREATE TABLE t_ds_project (
  id INT NOT NULL IDENTITY(1,1),
  name varchar(255) DEFAULT NULL COMMENT 'project name',
  code BIGINT NOT NULL COMMENT 'encoding',
  description varchar(1000) DEFAULT NULL,
  user_id INT DEFAULT NULL COMMENT 'creator id',
  flag TINYINT DEFAULT '1' COMMENT '0 not available, 1 available',
  create_time datetime NOT NULL COMMENT 'create time',
  update_time datetime DEFAULT NULL COMMENT 'update time',
  PRIMARY KEY (id)
);
CREATE INDEX t_ds_project_user_id_index ON t_ds_project (user_id);
CREATE UNIQUE INDEX t_ds_project_unique_name ON t_ds_project (name);
CREATE UNIQUE INDEX t_ds_project_unique_code ON t_ds_project (code);

-- ----------------------------
-- Records of t_ds_project
-- ----------------------------

-- ----------------------------
-- Table structure for t_ds_project_parameter
-- ----------------------------
BEGIN
  EXECUTE IMMEDIATE 'DROP TABLE t_ds_project_parameter';
EXCEPTION
  WHEN OTHERS THEN NULL;
END;
CREATE TABLE t_ds_project_parameter (
  id INT NOT NULL IDENTITY(1,1),
  param_name varchar(255) NOT NULL COMMENT 'project parameter name',
  param_value CLOB NOT NULL COMMENT 'project parameter value',
  param_data_type varchar(50) DEFAULT 'VARCHAR' COMMENT 'project parameter data type',
  code BIGINT NOT NULL COMMENT 'encoding',
  project_code BIGINT NOT NULL COMMENT 'project code',
  user_id INT DEFAULT NULL COMMENT 'creator id',
  operator INT DEFAULT NULL COMMENT 'operator user id',
  create_time datetime NOT NULL COMMENT 'create time',
  update_time datetime DEFAULT NULL COMMENT 'update time',
  PRIMARY KEY (id)
);
CREATE UNIQUE INDEX t_ds_project_parameter_unique_project_parameter_name ON t_ds_project_parameter (project_code,param_name);
CREATE UNIQUE INDEX t_ds_project_parameter_unique_project_parameter_code ON t_ds_project_parameter (code);

-- ----------------------------
-- Records of t_ds_project_parameter
-- ----------------------------

-- ----------------------------
-- Table structure for t_ds_project_preference
-- ----------------------------
BEGIN
  EXECUTE IMMEDIATE 'DROP TABLE t_ds_project_preference';
EXCEPTION
  WHEN OTHERS THEN NULL;
END;
CREATE TABLE t_ds_project_preference (
   id INT NOT NULL IDENTITY(1,1),
   code BIGINT NOT NULL COMMENT 'encoding',
   project_code BIGINT NOT NULL COMMENT 'project code',
   preferences varchar(512) NOT NULL COMMENT 'project preferences',
   user_id INT DEFAULT NULL COMMENT 'creator id',
   state INT DEFAULT '1' comment '1 means enabled, 0 means disabled',
   create_time datetime NOT NULL COMMENT 'create time',
   update_time datetime DEFAULT NULL COMMENT 'update time',
   PRIMARY KEY (id)
);
CREATE UNIQUE INDEX t_ds_project_preference_unique_project_preference_project_code ON t_ds_project_preference (project_code);
CREATE UNIQUE INDEX t_ds_project_preference_unique_project_preference_code ON t_ds_project_preference (code);

-- ----------------------------
-- Records of t_ds_project_preference
-- ----------------------------

-- ----------------------------
-- Table structure for t_ds_queue
-- ----------------------------
BEGIN
  EXECUTE IMMEDIATE 'DROP TABLE t_ds_queue';
EXCEPTION
  WHEN OTHERS THEN NULL;
END;
CREATE TABLE t_ds_queue (
  id INT NOT NULL IDENTITY(1,1),
  queue_name varchar(64) DEFAULT NULL COMMENT 'queue name',
  queue varchar(64) DEFAULT NULL COMMENT 'yarn queue name',
  create_time datetime DEFAULT NULL COMMENT 'create time',
  update_time datetime DEFAULT NULL COMMENT 'update time',
  PRIMARY KEY (id)
);
CREATE UNIQUE INDEX t_ds_queue_unique_queue_name ON t_ds_queue (queue_name);

-- ----------------------------
-- Records of t_ds_queue
-- ----------------------------
SET IDENTITY_INSERT t_ds_queue ON;
INSERT INTO t_ds_queue (id, queue_name, queue, create_time, update_time) VALUES (1, 'default', 'default', NULL, NULL);
SET IDENTITY_INSERT t_ds_queue OFF;

-- ----------------------------
-- Table structure for t_ds_relation_datasource_user
-- ----------------------------
BEGIN
  EXECUTE IMMEDIATE 'DROP TABLE t_ds_relation_datasource_user';
EXCEPTION
  WHEN OTHERS THEN NULL;
END;
CREATE TABLE t_ds_relation_datasource_user (
  id INT NOT NULL IDENTITY(1,1),
  user_id INT NOT NULL COMMENT 'user id',
  datasource_id INT DEFAULT NULL COMMENT 'data source id',
  perm INT DEFAULT '1' COMMENT 'limits of authority',
  create_time datetime DEFAULT NULL COMMENT 'create time',
  update_time datetime DEFAULT NULL COMMENT 'update time',
  PRIMARY KEY (id)
);

-- ----------------------------
-- Records of t_ds_relation_datasource_user
-- ----------------------------

-- ----------------------------
-- Table structure for t_ds_relation_workflow_instance
-- ----------------------------
BEGIN
  EXECUTE IMMEDIATE 'DROP TABLE t_ds_relation_workflow_instance';
EXCEPTION
  WHEN OTHERS THEN NULL;
END;
CREATE TABLE t_ds_relation_workflow_instance (
  id INT NOT NULL IDENTITY(1,1),
  parent_workflow_instance_id INT DEFAULT NULL COMMENT 'parent workflow instance id',
  parent_task_instance_id INT DEFAULT NULL COMMENT 'parent workflow instance id',
  workflow_instance_id INT DEFAULT NULL COMMENT 'child workflow instance id',
  PRIMARY KEY (id)
);
CREATE INDEX t_ds_relation_workflow_instance_idx_parent_workflow_task ON t_ds_relation_workflow_instance (parent_workflow_instance_id,parent_task_instance_id);
CREATE INDEX t_ds_relation_workflow_instance_idx_workflow_instance_id ON t_ds_relation_workflow_instance (workflow_instance_id);

-- ----------------------------
-- Table structure for t_ds_relation_project_user
-- ----------------------------
BEGIN
  EXECUTE IMMEDIATE 'DROP TABLE t_ds_relation_project_user';
EXCEPTION
  WHEN OTHERS THEN NULL;
END;
CREATE TABLE t_ds_relation_project_user (
  id INT NOT NULL IDENTITY(1,1),
  user_id INT NOT NULL COMMENT 'user id',
  project_id INT DEFAULT NULL COMMENT 'project id',
  perm INT DEFAULT '1' COMMENT 'limits of authority',
  create_time datetime DEFAULT NULL COMMENT 'create time',
  update_time datetime DEFAULT NULL COMMENT 'update time',
  PRIMARY KEY (id)
);
CREATE UNIQUE INDEX t_ds_relation_project_user_uniq_uid_pid ON t_ds_relation_project_user (user_id,project_id);

-- ----------------------------
-- Records of t_ds_relation_project_user
-- ----------------------------

-- ----------------------------
-- Table structure for t_ds_relation_resources_user
-- ----------------------------
-- Deprecated
BEGIN
  EXECUTE IMMEDIATE 'DROP TABLE t_ds_relation_resources_user';
EXCEPTION
  WHEN OTHERS THEN NULL;
END;
CREATE TABLE t_ds_relation_resources_user (
  id INT NOT NULL IDENTITY(1,1),
  user_id INT NOT NULL COMMENT 'user id',
  resources_id INT DEFAULT NULL COMMENT 'resource id',
  perm INT DEFAULT '1' COMMENT 'limits of authority',
  create_time datetime DEFAULT NULL COMMENT 'create time',
  update_time datetime DEFAULT NULL COMMENT 'update time',
  PRIMARY KEY (id)
);

-- ----------------------------
-- Records of t_ds_relation_resources_user
-- ----------------------------

-- ----------------------------
-- Table structure for t_ds_relation_udfs_user
-- ----------------------------
BEGIN
  EXECUTE IMMEDIATE 'DROP TABLE t_ds_relation_udfs_user';
EXCEPTION
  WHEN OTHERS THEN NULL;
END;
CREATE TABLE t_ds_relation_udfs_user (
  id INT NOT NULL IDENTITY(1,1),
  user_id INT NOT NULL COMMENT 'userid',
  udf_id INT DEFAULT NULL COMMENT 'udf id',
  perm INT DEFAULT '1' COMMENT 'limits of authority',
  create_time datetime DEFAULT NULL COMMENT 'create time',
  update_time datetime DEFAULT NULL COMMENT 'update time',
  PRIMARY KEY (id)
);

-- ----------------------------
-- Table structure for t_ds_resources
-- ----------------------------
-- Deprecated
BEGIN
  EXECUTE IMMEDIATE 'DROP TABLE t_ds_resources';
EXCEPTION
  WHEN OTHERS THEN NULL;
END;
CREATE TABLE t_ds_resources (
  id INT NOT NULL IDENTITY(1,1),
  alias varchar(64) DEFAULT NULL COMMENT 'alias',
  file_name varchar(64) DEFAULT NULL COMMENT 'file name',
  description varchar(255) DEFAULT NULL,
  user_id INT DEFAULT NULL COMMENT 'user id',
  type TINYINT DEFAULT NULL COMMENT 'resource type,0:FILE，1:UDF',
  size BIGINT DEFAULT NULL COMMENT 'resource size',
  create_time datetime DEFAULT NULL COMMENT 'create time',
  update_time datetime DEFAULT NULL COMMENT 'update time',
  pid INT DEFAULT NULL,
  full_name varchar(128) DEFAULT NULL,
  is_directory TINYINT DEFAULT NULL,
  PRIMARY KEY (id)
);
CREATE UNIQUE INDEX t_ds_resources_t_ds_resources_un ON t_ds_resources (full_name,type);

-- ----------------------------
-- Records of t_ds_resources
-- ----------------------------

-- ----------------------------
-- Table structure for t_ds_schedules
-- ----------------------------
BEGIN
  EXECUTE IMMEDIATE 'DROP TABLE t_ds_schedules';
EXCEPTION
  WHEN OTHERS THEN NULL;
END;
CREATE TABLE t_ds_schedules (
  id INT NOT NULL IDENTITY(1,1),
  workflow_definition_code BIGINT NOT NULL COMMENT 'workflow definition code',
  start_time datetime NOT NULL COMMENT 'start time',
  end_time datetime NOT NULL COMMENT 'end time',
  timezone_id varchar(40) DEFAULT NULL COMMENT 'schedule timezone id',
  crontab varchar(255) NOT NULL COMMENT 'crontab description',
  failure_strategy TINYINT NOT NULL COMMENT 'failure strategy. 0:end,1:continue',
  user_id INT NOT NULL COMMENT 'user id',
  release_state TINYINT NOT NULL COMMENT 'release state. 0:offline,1:online ',
  warning_type TINYINT NOT NULL COMMENT 'Alarm type: 0 is not sent, 1 workflow is sent successfully, 2 workflow is sent failed, 3 workflow is sent successfully and all failures are sent',
  warning_group_id INT DEFAULT NULL COMMENT 'alert group id',
  workflow_instance_priority INT DEFAULT '2' COMMENT 'workflow instance priority：0 Highest,1 High,2 Medium,3 Low,4 Lowest',
  worker_group varchar(255) DEFAULT '' COMMENT 'worker group id',
  tenant_code  varchar(64) DEFAULT 'default' COMMENT 'tenant code',
  environment_code BIGINT DEFAULT '-1' COMMENT 'environment code',
  create_time datetime NOT NULL COMMENT 'create time',
  update_time datetime NOT NULL COMMENT 'update time',
  PRIMARY KEY (id)
);
CREATE UNIQUE INDEX t_ds_schedules_uniq_workflow_definition_code ON t_ds_schedules (workflow_definition_code);

-- ----------------------------
-- Records of t_ds_schedules
-- ----------------------------

-- ----------------------------
-- Table structure for t_ds_session
-- ----------------------------
BEGIN
  EXECUTE IMMEDIATE 'DROP TABLE t_ds_session';
EXCEPTION
  WHEN OTHERS THEN NULL;
END;
CREATE TABLE t_ds_session (
  id varchar(64) NOT NULL COMMENT 'key',
  user_id INT DEFAULT NULL COMMENT 'user id',
  ip varchar(45) DEFAULT NULL COMMENT 'ip',
  last_login_time datetime DEFAULT NULL COMMENT 'last login time',
  PRIMARY KEY (id)
);

-- ----------------------------
-- Records of t_ds_session
-- ----------------------------

-- ----------------------------
-- Table structure for t_ds_task_instance
-- ----------------------------
BEGIN
  EXECUTE IMMEDIATE 'DROP TABLE t_ds_task_instance';
EXCEPTION
  WHEN OTHERS THEN NULL;
END;
CREATE TABLE t_ds_task_instance (
  id INT NOT NULL IDENTITY(1,1),
  name varchar(255) DEFAULT NULL COMMENT 'task name',
  task_type varchar(50) NOT NULL COMMENT 'task type',
  task_execute_type INT DEFAULT '0' COMMENT 'task execute type: 0-batch, 1-stream',
  task_code BIGINT NOT NULL COMMENT 'task definition code',
  task_definition_version INT NOT NULL DEFAULT '1' COMMENT 'task definition version',
  workflow_instance_id INT DEFAULT NULL COMMENT 'workflow instance id',
  workflow_instance_name varchar(255) DEFAULT NULL COMMENT 'workflow instance name',
  project_code BIGINT DEFAULT NULL COMMENT 'project code',
  state TINYINT DEFAULT NULL COMMENT 'Status: 0 commit succeeded, 1 running, 2 prepare to pause, 3 pause, 4 prepare to stop, 5 stop, 6 fail, 7 succeed, 8 need fault tolerance, 9 kill, 10 wait for thread, 11 wait for dependency to complete',
  submit_time datetime DEFAULT NULL COMMENT 'task submit time',
  start_time datetime DEFAULT NULL COMMENT 'task start time',
  end_time datetime DEFAULT NULL COMMENT 'task end time',
  host varchar(135) DEFAULT NULL COMMENT 'host of task running on',
  execute_path varchar(200) DEFAULT NULL COMMENT 'task execute path in the host',
  log_path CLOB DEFAULT NULL COMMENT 'task log path',
  alert_flag TINYINT DEFAULT NULL COMMENT 'whether alert',
  retry_times INT DEFAULT '0' COMMENT 'task retry times',
  pid INT DEFAULT NULL COMMENT 'pid of task',
  app_link CLOB COMMENT 'yarn app id',
  task_params VARCHAR(32767) COMMENT 'job custom parameters',
  flag TINYINT DEFAULT '1' COMMENT '0 not available, 1 available',
  retry_interval INT DEFAULT NULL COMMENT 'retry interval when task failed ',
  max_retry_times INT DEFAULT NULL COMMENT 'max retry times',
  task_instance_priority INT DEFAULT NULL COMMENT 'task instance priority:0 Highest,1 High,2 Medium,3 Low,4 Lowest',
  worker_group varchar(255) DEFAULT NULL COMMENT 'worker group id',
  environment_code BIGINT DEFAULT '-1' COMMENT 'environment code',
  environment_config CLOB COMMENT 'this config contains many environment variables config',
  executor_id INT DEFAULT NULL,
  executor_name varchar(64) DEFAULT NULL,
  first_submit_time datetime DEFAULT NULL COMMENT 'task first submit time',
  delay_time INT DEFAULT '0' COMMENT 'task delay execution time',
  var_pool CLOB COMMENT 'var_pool',
  task_group_id INT DEFAULT NULL COMMENT 'task group id',
  dry_run TINYINT DEFAULT '0' COMMENT 'dry run flag: 0 normal, 1 dry run',
  cpu_quota INT DEFAULT '-1' NOT NULL COMMENT 'cpuQuota(%): -1:Infinity',
  memory_max INT DEFAULT '-1' NOT NULL COMMENT 'MemoryMax(MB): -1:Infinity',
  PRIMARY KEY (id)
);
CREATE INDEX t_ds_task_instance_workflow_instance_id ON t_ds_task_instance (workflow_instance_id);
CREATE INDEX t_ds_task_instance_idx_code_version ON t_ds_task_instance (task_code,task_definition_version);

-- ----------------------------
-- Records of t_ds_task_instance
-- ----------------------------

-- ----------------------------
-- Table structure for t_ds_task_instance_context
-- ----------------------------
BEGIN
  EXECUTE IMMEDIATE 'DROP TABLE t_ds_task_instance_context';
EXCEPTION
  WHEN OTHERS THEN NULL;
END;
-- Column name quoted: unqualified CONTEXT is a reserved word in DM parsers.
CREATE TABLE t_ds_task_instance_context (
    id INT NOT NULL IDENTITY(1,1),
    task_instance_id INT NOT NULL,
    "context" CLOB NOT NULL,
    context_type varchar(200) NOT NULL COMMENT 'context type',
    create_time datetime NOT NULL,
    update_time datetime NOT NULL,
    PRIMARY KEY (id)
);
CREATE UNIQUE INDEX t_ds_task_instance_context_task_instance_id ON t_ds_task_instance_context (task_instance_id,context_type);

-- ----------------------------
-- Table structure for t_ds_tenant
-- ----------------------------
BEGIN
  EXECUTE IMMEDIATE 'DROP TABLE t_ds_tenant';
EXCEPTION
  WHEN OTHERS THEN NULL;
END;
CREATE TABLE t_ds_tenant (
  id INT NOT NULL IDENTITY(1,1),
  tenant_code varchar(64) DEFAULT NULL COMMENT 'tenant code',
  description varchar(255) DEFAULT NULL,
  queue_id INT DEFAULT NULL COMMENT 'queue id',
  create_time datetime DEFAULT NULL COMMENT 'create time',
  update_time datetime DEFAULT NULL COMMENT 'update time',
  PRIMARY KEY (id)
);
CREATE UNIQUE INDEX t_ds_tenant_unique_tenant_code ON t_ds_tenant (tenant_code);

-- ----------------------------
-- Records of t_ds_tenant
-- ----------------------------

SET IDENTITY_INSERT t_ds_tenant ON;
INSERT INTO t_ds_tenant (id, tenant_code, description, queue_id, create_time, update_time) VALUES (-1, 'default', 'default tenant', 1, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP);
SET IDENTITY_INSERT t_ds_tenant OFF;

-- ----------------------------
-- Table structure for t_ds_udfs
-- ----------------------------
BEGIN
  EXECUTE IMMEDIATE 'DROP TABLE t_ds_udfs';
EXCEPTION
  WHEN OTHERS THEN NULL;
END;
CREATE TABLE t_ds_udfs (
  id INT NOT NULL IDENTITY(1,1),
  user_id INT NOT NULL COMMENT 'user id',
  func_name varchar(255) NOT NULL COMMENT 'UDF function name',
  class_name varchar(255) NOT NULL COMMENT 'class of udf',
  type TINYINT NOT NULL COMMENT 'Udf function type',
  arg_types varchar(255) DEFAULT NULL COMMENT 'arguments types',
  database varchar(255) DEFAULT NULL COMMENT 'data base',
  description varchar(255) DEFAULT NULL,
  resource_id INT NOT NULL COMMENT 'resource id',
  resource_name varchar(255) NOT NULL COMMENT 'resource name',
  create_time datetime NOT NULL COMMENT 'create time',
  update_time datetime NOT NULL COMMENT 'update time',
  PRIMARY KEY (id)
);
CREATE UNIQUE INDEX t_ds_udfs_unique_func_name ON t_ds_udfs (func_name);

-- ----------------------------
-- Records of t_ds_udfs
-- ----------------------------

-- ----------------------------
-- Table structure for t_ds_user
-- ----------------------------
BEGIN
  EXECUTE IMMEDIATE 'DROP TABLE t_ds_user';
EXCEPTION
  WHEN OTHERS THEN NULL;
END;
CREATE TABLE t_ds_user (
  id INT NOT NULL IDENTITY(1,1),
  user_name varchar(64) DEFAULT NULL COMMENT 'user name',
  user_password varchar(64) DEFAULT NULL COMMENT 'user password',
  user_type TINYINT DEFAULT NULL COMMENT 'user type, 0:administrator，1:ordinary user',
  email varchar(64) DEFAULT NULL COMMENT 'email',
  phone varchar(11) DEFAULT NULL COMMENT 'phone',
  tenant_id INT DEFAULT -1 COMMENT 'tenant id',
  create_time datetime DEFAULT NULL COMMENT 'create time',
  update_time datetime DEFAULT NULL COMMENT 'update time',
  queue varchar(64) DEFAULT NULL COMMENT 'queue',
  state TINYINT DEFAULT '1' COMMENT 'state 0:disable 1:enable',
  time_zone varchar(32) DEFAULT NULL COMMENT 'time zone',
  PRIMARY KEY (id)
);
CREATE UNIQUE INDEX t_ds_user_user_name_unique ON t_ds_user (user_name);

-- ----------------------------
-- Records of t_ds_user
-- ----------------------------

-- ----------------------------
-- Table structure for t_ds_worker_group
-- ----------------------------
BEGIN
  EXECUTE IMMEDIATE 'DROP TABLE t_ds_worker_group';
EXCEPTION
  WHEN OTHERS THEN NULL;
END;
CREATE TABLE t_ds_worker_group (
  id BIGINT NOT NULL IDENTITY(1,1),
  name varchar(255) NOT NULL COMMENT 'worker group name',
  addr_list CLOB NULL DEFAULT NULL COMMENT 'worker addr list. split by [,]',
  create_time datetime NULL DEFAULT NULL COMMENT 'create time',
  update_time datetime NULL DEFAULT NULL COMMENT 'update time',
  description CLOB NULL DEFAULT NULL COMMENT 'description',
  PRIMARY KEY (id)
);
CREATE UNIQUE INDEX t_ds_worker_group_name_unique ON t_ds_worker_group (name);

-- ----------------------------
-- Records of t_ds_worker_group
-- ----------------------------

-- ----------------------------
-- Table structure for t_ds_version
-- ----------------------------
BEGIN
  EXECUTE IMMEDIATE 'DROP TABLE t_ds_version';
EXCEPTION
  WHEN OTHERS THEN NULL;
END;
CREATE TABLE t_ds_version (
  id INT NOT NULL IDENTITY(1,1),
  version varchar(63) NOT NULL,
  PRIMARY KEY (id)
);
CREATE UNIQUE INDEX t_ds_version_version_UNIQUE ON t_ds_version (version);

-- ----------------------------
-- Records of t_ds_version
-- ----------------------------
SET IDENTITY_INSERT t_ds_version ON;
INSERT INTO t_ds_version (id, version) VALUES (1, '3.3.2');
SET IDENTITY_INSERT t_ds_version OFF;


-- ----------------------------
-- Records of t_ds_alertgroup
-- ----------------------------
INSERT INTO t_ds_alertgroup(alert_instance_ids, create_user_id, group_name, description, create_time, update_time)
VALUES (NULL, 1, 'default admin warning group', 'default admin warning group', current_timestamp, current_timestamp);

-- ----------------------------
-- Records of t_ds_user
-- ----------------------------
SET IDENTITY_INSERT t_ds_user ON;
INSERT INTO t_ds_user (id, user_name, user_password, user_type, email, phone, tenant_id, create_time, update_time, queue, state, time_zone) VALUES (1, 'admin', '21232f297a57a5a743894a0e4a801fc3', 0, 'xxx@qq.com', '', -1, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP, NULL, 1, NULL);
SET IDENTITY_INSERT t_ds_user OFF;

-- ----------------------------
-- Table structure for t_ds_plugin_define
-- ----------------------------
BEGIN
  EXECUTE IMMEDIATE 'DROP TABLE t_ds_plugin_define';
EXCEPTION
  WHEN OTHERS THEN NULL;
END;
CREATE TABLE t_ds_plugin_define (
  id INT NOT NULL IDENTITY(1,1),
  plugin_name varchar(255) NOT NULL COMMENT 'the name of plugin eg: email',
  plugin_type varchar(63) NOT NULL COMMENT 'plugin type . alert=alert plugin, job=job plugin',
  plugin_params VARCHAR(32767) COMMENT 'plugin params',
  create_time timestamp NOT NULL DEFAULT CURRENT_TIMESTAMP,
  update_time timestamp NOT NULL DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY (id)
);
CREATE UNIQUE INDEX t_ds_plugin_define_t_ds_plugin_define_UN ON t_ds_plugin_define (plugin_name,plugin_type);

-- ----------------------------
-- Table structure for t_ds_alert_plugin_instance
-- ----------------------------
BEGIN
  EXECUTE IMMEDIATE 'DROP TABLE t_ds_alert_plugin_instance';
EXCEPTION
  WHEN OTHERS THEN NULL;
END;
CREATE TABLE t_ds_alert_plugin_instance (
  id INT NOT NULL IDENTITY(1,1),
  plugin_define_id int NOT NULL,
  plugin_instance_params VARCHAR(32767) COMMENT 'plugin instance params. Also contain the params value which user input in web ui.',
  create_time timestamp NULL DEFAULT CURRENT_TIMESTAMP,
  update_time timestamp NULL DEFAULT CURRENT_TIMESTAMP,
  instance_name varchar(255) DEFAULT NULL COMMENT 'alert instance name',
  PRIMARY KEY (id)
);


-- ----------------------------
-- Table structure for t_ds_relation_project_worker_group
-- ----------------------------
BEGIN
  EXECUTE IMMEDIATE 'DROP TABLE t_ds_relation_project_worker_group';
EXCEPTION
  WHEN OTHERS THEN NULL;
END;
CREATE TABLE t_ds_relation_project_worker_group (
    id INT NOT NULL IDENTITY(1,1),
    project_code BIGINT NOT NULL COMMENT 'project code',
    worker_group varchar(255) DEFAULT NULL COMMENT 'worker group',
    create_time datetime DEFAULT NULL COMMENT 'create time',
    update_time datetime DEFAULT NULL COMMENT 'update time',
    PRIMARY KEY (id)
);
CREATE UNIQUE INDEX t_ds_relation_project_worker_group_unique_project_worker_group ON t_ds_relation_project_worker_group (project_code,worker_group);


-- ----------------------------
-- Table structure for t_ds_environment
-- ----------------------------
BEGIN
  EXECUTE IMMEDIATE 'DROP TABLE t_ds_environment';
EXCEPTION
  WHEN OTHERS THEN NULL;
END;
CREATE TABLE t_ds_environment (
  id BIGINT NOT NULL IDENTITY(1,1),
  code BIGINT  DEFAULT NULL COMMENT 'encoding',
  name varchar(255) NOT NULL COMMENT 'environment name',
  config CLOB NULL DEFAULT NULL COMMENT 'this config contains many environment variables config',
  description CLOB NULL DEFAULT NULL COMMENT 'the details',
  operator INT DEFAULT NULL COMMENT 'operator user id',
  create_time timestamp NULL DEFAULT CURRENT_TIMESTAMP,
  update_time timestamp NULL DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY (id)
);
CREATE UNIQUE INDEX t_ds_environment_environment_name_unique ON t_ds_environment (name);
CREATE UNIQUE INDEX t_ds_environment_environment_code_unique ON t_ds_environment (code);

-- ----------------------------
-- Table structure for t_ds_environment_worker_group_relation
-- ----------------------------
BEGIN
  EXECUTE IMMEDIATE 'DROP TABLE t_ds_environment_worker_group_relation';
EXCEPTION
  WHEN OTHERS THEN NULL;
END;
CREATE TABLE t_ds_environment_worker_group_relation (
  id BIGINT NOT NULL IDENTITY(1,1),
  environment_code BIGINT NOT NULL COMMENT 'environment code',
  worker_group varchar(255) NOT NULL COMMENT 'worker group id',
  operator INT DEFAULT NULL COMMENT 'operator user id',
  create_time timestamp NULL DEFAULT CURRENT_TIMESTAMP,
  update_time timestamp NULL DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY (id)
);
CREATE UNIQUE INDEX t_ds_environment_worker_group_relation_environment_worker_group_unique ON t_ds_environment_worker_group_relation (environment_code,worker_group);

-- ----------------------------
-- Records of t_ds_environment / t_ds_environment_worker_group_relation (default-env)
-- ----------------------------
INSERT INTO t_ds_environment (code, name, config, description, operator, create_time, update_time)
VALUES (
  168938706061120,
  'default-env',
  'export PYTHON_LAUNCHER=/usr/bin/python3' || CHR(10) || 'export DATAX_LAUNCHER=/opt/soft/datax/bin/datax.py' || CHR(10) || 'export PATH=/root/miniconda3/bin/:$PATH',
  '默认环境',
  1,
  '2026-03-25 11:33:25',
  '2026-03-26 18:14:43'
);
INSERT INTO t_ds_environment_worker_group_relation (environment_code, worker_group, operator, create_time, update_time)
VALUES (168938706061120, 'default', 1, '2026-03-25 11:35:15', '2026-03-25 11:35:15');

-- ----------------------------
-- Table structure for t_ds_task_group_queue
-- ----------------------------
BEGIN
  EXECUTE IMMEDIATE 'DROP TABLE t_ds_task_group_queue';
EXCEPTION
  WHEN OTHERS THEN NULL;
END;
CREATE TABLE t_ds_task_group_queue (
  id INT NOT NULL IDENTITY(1,1),
  task_id INT DEFAULT NULL COMMENT 'taskintanceid',
  task_name varchar(255) DEFAULT NULL COMMENT 'TaskInstance name',
  group_id  INT DEFAULT NULL COMMENT 'taskGroup id',
  workflow_instance_id INT DEFAULT NULL COMMENT 'workflow instance id',
  priority INT DEFAULT '0' COMMENT 'priority',
  status TINYINT DEFAULT '-1' COMMENT '-1: waiting  1: running  2: finished',
  force_start TINYINT DEFAULT '0' COMMENT 'is force start 0 NO ,1 YES',
  in_queue TINYINT DEFAULT '0' COMMENT 'ready to get the queue by other task finish 0 NO ,1 YES',
  create_time timestamp NULL DEFAULT CURRENT_TIMESTAMP,
  update_time timestamp NULL DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY( id )
);
CREATE INDEX t_ds_task_group_queue_idx_t_ds_task_group_queue_in_queue ON t_ds_task_group_queue (in_queue);

-- ----------------------------
-- Table structure for t_ds_task_group
-- ----------------------------
BEGIN
  EXECUTE IMMEDIATE 'DROP TABLE t_ds_task_group';
EXCEPTION
  WHEN OTHERS THEN NULL;
END;
CREATE TABLE t_ds_task_group (
   id INT NOT NULL IDENTITY(1,1),
   name varchar(255) DEFAULT NULL COMMENT 'task_group name',
   description varchar(255) DEFAULT NULL,
   group_size INT NOT NULL COMMENT'group size',
   use_size INT DEFAULT '0' COMMENT 'used size',
   user_id INT DEFAULT NULL COMMENT 'creator id',
   project_code BIGINT DEFAULT 0 COMMENT 'project code',
   status TINYINT DEFAULT '1' COMMENT '0 not available, 1 available',
   create_time timestamp NULL DEFAULT CURRENT_TIMESTAMP,
   update_time timestamp NULL DEFAULT CURRENT_TIMESTAMP,
   PRIMARY KEY(id)
);

-- ----------------------------
-- Table structure for t_ds_audit_log
-- ----------------------------
BEGIN
  EXECUTE IMMEDIATE 'DROP TABLE t_ds_audit_log';
EXCEPTION
  WHEN OTHERS THEN NULL;
END;
CREATE TABLE t_ds_audit_log (
  id BIGINT NOT NULL IDENTITY(1,1),
  user_id INT NOT NULL COMMENT 'user id',
  model_id BIGINT DEFAULT NULL COMMENT 'model id',
  model_name varchar(100) DEFAULT NULL COMMENT 'model name',
  model_type varchar(100) NOT NULL COMMENT 'model type',
  operation_type varchar(100) NOT NULL COMMENT 'operation type',
  description varchar(100) DEFAULT NULL COMMENT 'api description',
  latency INT DEFAULT NULL COMMENT 'api cost milliseconds',
  detail varchar(100) DEFAULT NULL COMMENT 'object change detail',
  create_time datetime DEFAULT CURRENT_TIMESTAMP COMMENT 'operation time',
  PRIMARY KEY (id)
);

-- ----------------------------
-- Table structure for t_ds_k8s
-- ----------------------------
BEGIN
  EXECUTE IMMEDIATE 'DROP TABLE t_ds_k8s';
EXCEPTION
  WHEN OTHERS THEN NULL;
END;
CREATE TABLE t_ds_k8s (
  id INT NOT NULL IDENTITY(1,1),
  k8s_name varchar(255) DEFAULT NULL,
  k8s_config CLOB DEFAULT NULL,
  create_time datetime DEFAULT NULL COMMENT 'create time',
  update_time datetime DEFAULT NULL COMMENT 'update time',
  PRIMARY KEY (id)
);

-- ----------------------------
-- Table structure for t_ds_k8s_namespace
-- ----------------------------
BEGIN
  EXECUTE IMMEDIATE 'DROP TABLE t_ds_k8s_namespace';
EXCEPTION
  WHEN OTHERS THEN NULL;
END;
CREATE TABLE t_ds_k8s_namespace (
  id INT NOT NULL IDENTITY(1,1),
  code BIGINT NOT NULL DEFAULT '0',
  namespace varchar(255) DEFAULT NULL,
  user_id INT DEFAULT NULL,
  cluster_code BIGINT NOT NULL DEFAULT '0',
  create_time datetime DEFAULT NULL COMMENT 'create time',
  update_time datetime DEFAULT NULL COMMENT 'update time',
  PRIMARY KEY (id)
);
CREATE UNIQUE INDEX t_ds_k8s_namespace_k8s_namespace_unique ON t_ds_k8s_namespace (namespace,cluster_code);

-- ----------------------------
-- Table structure for t_ds_relation_namespace_user
-- ----------------------------
BEGIN
  EXECUTE IMMEDIATE 'DROP TABLE t_ds_relation_namespace_user';
EXCEPTION
  WHEN OTHERS THEN NULL;
END;
CREATE TABLE t_ds_relation_namespace_user (
  id INT NOT NULL IDENTITY(1,1),
  user_id INT NOT NULL COMMENT 'user id',
  namespace_id INT DEFAULT NULL COMMENT 'namespace id',
  perm INT DEFAULT '1' COMMENT 'limits of authority',
  create_time datetime DEFAULT NULL COMMENT 'create time',
  update_time datetime DEFAULT NULL COMMENT 'update time',
  PRIMARY KEY (id)
);
CREATE UNIQUE INDEX t_ds_relation_namespace_user_namespace_user_unique ON t_ds_relation_namespace_user (user_id,namespace_id);

-- ----------------------------
-- Table structure for t_ds_alert_send_status
-- ----------------------------
BEGIN
  EXECUTE IMMEDIATE 'DROP TABLE t_ds_alert_send_status';
EXCEPTION
  WHEN OTHERS THEN NULL;
END;
CREATE TABLE t_ds_alert_send_status (
  id INT NOT NULL IDENTITY(1,1),
  alert_id                      INT NOT NULL,
  alert_plugin_instance_id      INT NOT NULL,
  send_status                   TINYINT DEFAULT '0',
  log                           text,
  create_time                   datetime DEFAULT NULL COMMENT 'create time',
  PRIMARY KEY (id)
);
CREATE UNIQUE INDEX t_ds_alert_send_status_alert_send_status_unique ON t_ds_alert_send_status (alert_id,alert_plugin_instance_id);


-- ----------------------------
-- Table structure for t_ds_cluster
-- ----------------------------
BEGIN
  EXECUTE IMMEDIATE 'DROP TABLE t_ds_cluster';
EXCEPTION
  WHEN OTHERS THEN NULL;
END;
CREATE TABLE t_ds_cluster(
   id BIGINT NOT NULL IDENTITY(1,1),
   code        BIGINT DEFAULT NULL COMMENT 'encoding',
   name        varchar(255) NOT NULL COMMENT 'cluster name',
   config CLOB NULL DEFAULT NULL COMMENT 'this config contains many cluster variables config',
   description CLOB NULL DEFAULT NULL COMMENT 'the details',
   operator    INT DEFAULT NULL COMMENT 'operator user id',
   create_time timestamp NULL DEFAULT CURRENT_TIMESTAMP,
   update_time timestamp NULL DEFAULT CURRENT_TIMESTAMP,
   PRIMARY KEY (id)
);
CREATE UNIQUE INDEX t_ds_cluster_cluster_name_unique ON t_ds_cluster (name);
CREATE UNIQUE INDEX t_ds_cluster_cluster_code_unique ON t_ds_cluster (code);

-- ----------------------------
-- Table structure for t_ds_fav_task
-- ----------------------------
BEGIN
  EXECUTE IMMEDIATE 'DROP TABLE t_ds_fav_task';
EXCEPTION
  WHEN OTHERS THEN NULL;
END;
CREATE TABLE t_ds_fav_task
(
    id BIGINT NOT NULL IDENTITY(1,1),
    task_type varchar(64) NOT NULL COMMENT 'favorite task type name',
    user_id   int         NOT NULL COMMENT 'user id',
    PRIMARY KEY (id)
);
BEGIN
  EXECUTE IMMEDIATE 'DROP TABLE t_ds_relation_sub_workflow';
EXCEPTION
  WHEN OTHERS THEN NULL;
END;
CREATE TABLE t_ds_relation_sub_workflow (
    id BIGINT NOT NULL IDENTITY(1,1),
    parent_workflow_instance_id bigint  NOT NULL,
    parent_task_code bigint  NOT NULL,
    sub_workflow_instance_id bigint  NOT NULL,
    PRIMARY KEY (id)
);
CREATE INDEX t_ds_relation_sub_workflow_idx_parent_workflow_instance_id ON t_ds_relation_sub_workflow (parent_workflow_instance_id);
CREATE INDEX t_ds_relation_sub_workflow_idx_parent_task_code ON t_ds_relation_sub_workflow (parent_task_code);
CREATE INDEX t_ds_relation_sub_workflow_idx_sub_workflow_instance_id ON t_ds_relation_sub_workflow (sub_workflow_instance_id);

-- ----------------------------
-- Table structure for t_ds_workflow_task_lineage
-- ----------------------------
BEGIN
  EXECUTE IMMEDIATE 'DROP TABLE t_ds_workflow_task_lineage';
EXCEPTION
  WHEN OTHERS THEN NULL;
END;
CREATE TABLE t_ds_workflow_task_lineage (
    id INT NOT NULL IDENTITY(1,1),
    workflow_definition_code bigint NOT NULL DEFAULT 0,
    workflow_definition_version int NOT NULL DEFAULT 0,
    task_definition_code bigint NOT NULL DEFAULT 0,
    task_definition_version int NOT NULL DEFAULT 0,
    dept_project_code bigint NOT NULL DEFAULT 0 COMMENT 'dependent project code',
    dept_workflow_definition_code bigint NOT NULL DEFAULT 0 COMMENT 'dependent workflow definition code',
    dept_task_definition_code bigint NOT NULL DEFAULT 0 COMMENT 'dependent task definition code',
    create_time datetime NOT NULL DEFAULT CURRENT_TIMESTAMP COMMENT 'create time',
    update_time datetime NOT NULL DEFAULT CURRENT_TIMESTAMP COMMENT 'update time',
    PRIMARY KEY (id)
);
CREATE INDEX t_ds_workflow_task_lineage_idx_workflow_code_version ON t_ds_workflow_task_lineage (workflow_definition_code,workflow_definition_version);
CREATE INDEX t_ds_workflow_task_lineage_idx_task_code_version ON t_ds_workflow_task_lineage (task_definition_code,task_definition_version);
CREATE INDEX t_ds_workflow_task_lineage_idx_dept_code ON t_ds_workflow_task_lineage (dept_project_code,dept_workflow_definition_code,dept_task_definition_code);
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
