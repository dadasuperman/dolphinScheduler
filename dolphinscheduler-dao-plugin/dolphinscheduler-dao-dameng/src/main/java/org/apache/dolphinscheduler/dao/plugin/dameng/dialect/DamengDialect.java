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

package org.apache.dolphinscheduler.dao.plugin.dameng.dialect;

import org.apache.dolphinscheduler.dao.plugin.api.dialect.DatabaseDialect;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;

import javax.sql.DataSource;

import lombok.SneakyThrows;

public class DamengDialect implements DatabaseDialect {

    private final DataSource dataSource;

    public DamengDialect(DataSource dataSource) {
        this.dataSource = dataSource;
    }

    @SneakyThrows
    @Override
    public boolean tableExists(String tableName) {
        return existsTable(tableName) || existsTable(tableName.toUpperCase());
    }

    private boolean existsTable(String tableName) throws SQLException {
        try (
                Connection conn = dataSource.getConnection();
                ResultSet rs =
                        conn.getMetaData().getTables(null, schema(conn), tableName, new String[]{"TABLE"})) {
            return rs.next();
        }
    }

    @SneakyThrows
    @Override
    public boolean columnExists(String tableName, String columnName) {
        return existsColumn(tableName, columnName)
                || existsColumn(tableName.toUpperCase(), columnName.toUpperCase());
    }

    private boolean existsColumn(String tableName, String columnName) throws SQLException {
        try (
                Connection conn = dataSource.getConnection();
                ResultSet rs =
                        conn.getMetaData().getColumns(null, schema(conn), tableName, columnName)) {
            return rs.next();
        }
    }

    private String schema(Connection conn) throws SQLException {
        String s = conn.getSchema();
        if (s != null && !s.isEmpty()) {
            return s;
        }
        return conn.getMetaData().getUserName();
    }

}
