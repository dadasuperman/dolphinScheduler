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

package org.apache.dolphinscheduler.dao.mybatis;

import org.apache.ibatis.mapping.DatabaseIdProvider;
import org.apache.ibatis.mapping.VendorDatabaseIdProvider;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.Properties;

import javax.sql.DataSource;

/**
 * Maps Dameng to {@code dm} without relying on an exact {@link java.sql.DatabaseMetaData#getDatabaseProductName()}
 * string (drivers report variants). Non-DM databases delegate to {@link VendorDatabaseIdProvider}.
 */
public class DmAwareVendorDatabaseIdProvider implements DatabaseIdProvider {

    private final VendorDatabaseIdProvider vendor = new VendorDatabaseIdProvider();

    public DmAwareVendorDatabaseIdProvider() {
        Properties properties = new Properties();
        properties.setProperty("MySQL", "mysql");
        properties.setProperty("MariaDB", "mysql");
        properties.setProperty("PostgreSQL", "postgresql");
        // HighGo / HGDB drivers may report vendor-specific product names
        properties.setProperty("HighGo", "postgresql");
        properties.setProperty("Highgo", "postgresql");
        properties.setProperty("HGDB", "postgresql");
        properties.setProperty("DM DBMS", "dm");
        properties.setProperty("DM DBMS SERVER", "dm");
        vendor.setProperties(properties);
    }

    @Override
    public String getDatabaseId(DataSource dataSource) throws SQLException {
        try (Connection connection = dataSource.getConnection()) {
            if (DamengJdbcSupport.isDameng(connection)) {
                return "dm";
            }
        }
        return vendor.getDatabaseId(dataSource);
    }

    @Override
    public void setProperties(Properties properties) {
        vendor.setProperties(properties);
    }
}
