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

import java.sql.Connection;
import java.sql.SQLException;
import java.util.Locale;

/**
 * Shared detection for Dameng JDBC (product name varies; URL is stable).
 */
public final class DamengJdbcSupport {

    private DamengJdbcSupport() {
    }

    public static boolean isDameng(Connection connection) throws SQLException {
        if (connection == null) {
            return false;
        }
        String product = connection.getMetaData().getDatabaseProductName();
        if (product != null && product.toUpperCase(Locale.ROOT).contains("DM")) {
            return true;
        }
        String url = connection.getMetaData().getURL();
        return url != null && url.toLowerCase(Locale.ROOT).startsWith("jdbc:dm:");
    }
}
