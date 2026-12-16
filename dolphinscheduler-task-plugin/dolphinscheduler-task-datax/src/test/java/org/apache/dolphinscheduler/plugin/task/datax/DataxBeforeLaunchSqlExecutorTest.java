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

package org.apache.dolphinscheduler.plugin.task.datax;

import static org.apache.dolphinscheduler.plugin.datasource.api.constants.DataSourceConstants.COM_MYSQL_CJ_JDBC_DRIVER;
import static org.apache.dolphinscheduler.plugin.datasource.api.constants.DataSourceConstants.COM_ORACLE_JDBC_DRIVER;

import java.net.URLClassLoader;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

class DataxBeforeLaunchSqlExecutorTest {

    @Test
    void resolveDriverClassNameByWriterPlugin() {
        Assertions.assertEquals(COM_ORACLE_JDBC_DRIVER,
                DataxBeforeLaunchSqlExecutor.resolveDriverClassName(null, "oraclewriter"));
        Assertions.assertEquals(COM_MYSQL_CJ_JDBC_DRIVER,
                DataxBeforeLaunchSqlExecutor.resolveDriverClassName(null, "mysqlwriter"));
    }

    @Test
    void resolveDriverClassNameByJdbcUrl() {
        String oracleUrl = "jdbc:oracle:thin:@//192.168.1.36:1521/ORCL";
        Assertions.assertEquals(COM_ORACLE_JDBC_DRIVER,
                DataxBeforeLaunchSqlExecutor.resolveDriverClassName(oracleUrl, null));
    }

    @Test
    void loadOracleDriverFromDataxWriterPluginLibs() throws Exception {
        String dataxHome = DataxBeforeLaunchSqlExecutor.resolveDataxHome();
        Assertions.assertTrue(dataxHome.contains("datax"));
        try (
                URLClassLoader loader = DataxBeforeLaunchSqlExecutor.buildDataxWriterClassLoader(
                        "oraclewriter", Thread.currentThread().getContextClassLoader())) {
            Class<?> driverClass = Class.forName(COM_ORACLE_JDBC_DRIVER, true, loader);
            Assertions.assertNotNull(driverClass.getDeclaredConstructor().newInstance());
        }
    }

    @Test
    void oracleDriverExtensionRequiresOpenClassLoader() throws Exception {
        try (
                URLClassLoader loader = DataxBeforeLaunchSqlExecutor.buildDataxWriterClassLoader(
                        "oraclewriter", Thread.currentThread().getContextClassLoader())) {
            Class.forName(COM_ORACLE_JDBC_DRIVER, true, loader);
            Class<?> extension = Class.forName("oracle.jdbc.driver.T4CDriverExtension", true, loader);
            Assertions.assertNotNull(extension);
        }
    }
}
