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

package org.apache.dolphinscheduler.dao.plugin.dameng.monitor;

import org.apache.dolphinscheduler.dao.plugin.api.monitor.DatabaseMetrics;
import org.apache.dolphinscheduler.dao.plugin.api.monitor.DatabaseMonitor;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.Date;

import javax.sql.DataSource;

import lombok.SneakyThrows;

import com.baomidou.mybatisplus.annotation.DbType;

/**
 * Uses Dameng dynamic views (DM8+). Values may be zero if views are restricted.
 */
public class DamengMonitor implements DatabaseMonitor {

    private final DataSource dataSource;

    public DamengMonitor(DataSource dataSource) {
        this.dataSource = dataSource;
    }

    @Override
    @SneakyThrows
    public DatabaseMetrics getDatabaseMetrics() {
        DatabaseMetrics monitorRecord = new DatabaseMetrics();
        monitorRecord.setDate(new Date());
        monitorRecord.setDbType(DbType.DM);
        monitorRecord.setState(DatabaseMetrics.DatabaseHealthStatus.YES);

        try (
                Connection connection = dataSource.getConnection();
                Statement stmt = connection.createStatement()) {

            try (
                    ResultSet rs = stmt.executeQuery(
                            "SELECT PARA_VALUE FROM V$DM_INI WHERE PARA_NAME = 'MAX_SESSIONS'")) {
                if (rs.next()) {
                    monitorRecord.setMaxConnections(Long.parseLong(rs.getString(1).trim()));
                }
            } catch (Exception ex) {
                monitorRecord.setMaxConnections(0L);
            }

            try (ResultSet rs = stmt.executeQuery("SELECT COUNT(*) AS CNT FROM V$SESSIONS")) {
                if (rs.next()) {
                    monitorRecord.setThreadsConnections(rs.getLong("CNT"));
                }
            } catch (Exception ex) {
                monitorRecord.setThreadsConnections(0L);
            }

            monitorRecord.setThreadsRunningConnections(monitorRecord.getThreadsConnections());
            monitorRecord.setMaxUsedConnections(monitorRecord.getThreadsConnections());
        }
        return monitorRecord;
    }

}
