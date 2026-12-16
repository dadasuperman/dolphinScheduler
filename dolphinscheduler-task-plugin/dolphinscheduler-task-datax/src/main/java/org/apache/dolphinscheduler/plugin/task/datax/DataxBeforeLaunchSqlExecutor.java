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

import static org.apache.dolphinscheduler.plugin.datasource.api.constants.DataSourceConstants.COM_CLICKHOUSE_JDBC_DRIVER;
import static org.apache.dolphinscheduler.plugin.datasource.api.constants.DataSourceConstants.COM_DAMENG_JDBC_DRIVER;
import static org.apache.dolphinscheduler.plugin.datasource.api.constants.DataSourceConstants.COM_DATABEND_JDBC_DRIVER;
import static org.apache.dolphinscheduler.plugin.datasource.api.constants.DataSourceConstants.COM_DB2_JDBC_DRIVER;
import static org.apache.dolphinscheduler.plugin.datasource.api.constants.DataSourceConstants.COM_MYSQL_CJ_JDBC_DRIVER;
import static org.apache.dolphinscheduler.plugin.datasource.api.constants.DataSourceConstants.COM_OCEANBASE_JDBC_DRIVER;
import static org.apache.dolphinscheduler.plugin.datasource.api.constants.DataSourceConstants.COM_ORACLE_JDBC_DRIVER;
import static org.apache.dolphinscheduler.plugin.datasource.api.constants.DataSourceConstants.COM_SQLSERVER_JDBC_DRIVER;
import static org.apache.dolphinscheduler.plugin.datasource.api.constants.DataSourceConstants.JDBC_CLICKHOUSE;
import static org.apache.dolphinscheduler.plugin.datasource.api.constants.DataSourceConstants.JDBC_DAMENG;
import static org.apache.dolphinscheduler.plugin.datasource.api.constants.DataSourceConstants.JDBC_DATABEND;
import static org.apache.dolphinscheduler.plugin.datasource.api.constants.DataSourceConstants.JDBC_DB2;
import static org.apache.dolphinscheduler.plugin.datasource.api.constants.DataSourceConstants.JDBC_MYSQL;
import static org.apache.dolphinscheduler.plugin.datasource.api.constants.DataSourceConstants.JDBC_MYSQL_LOADBALANCE;
import static org.apache.dolphinscheduler.plugin.datasource.api.constants.DataSourceConstants.JDBC_OCEANBASE;
import static org.apache.dolphinscheduler.plugin.datasource.api.constants.DataSourceConstants.JDBC_ORACLE_SERVICE_NAME;
import static org.apache.dolphinscheduler.plugin.datasource.api.constants.DataSourceConstants.JDBC_ORACLE_SID;
import static org.apache.dolphinscheduler.plugin.datasource.api.constants.DataSourceConstants.JDBC_POSTGRESQL;
import static org.apache.dolphinscheduler.plugin.datasource.api.constants.DataSourceConstants.JDBC_SQLSERVER;
import static org.apache.dolphinscheduler.plugin.datasource.api.constants.DataSourceConstants.ORG_POSTGRESQL_DRIVER;

import org.apache.dolphinscheduler.common.utils.JSONUtils;
import org.apache.dolphinscheduler.plugin.task.api.TaskException;
import org.apache.dolphinscheduler.plugin.task.api.model.Property;
import org.apache.dolphinscheduler.plugin.task.api.utils.ParameterUtils;

import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.lang3.StringUtils;

import java.io.File;
import java.io.IOException;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.sql.Connection;
import java.sql.Driver;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Properties;

import lombok.extern.slf4j.Slf4j;

import com.fasterxml.jackson.databind.JsonNode;

/**
 * Executes {@code beforeDataxSql} on writer JDBC from custom DataX JSON before launching datax.py.
 */
@Slf4j
public final class DataxBeforeLaunchSqlExecutor {

    private static final String ENV_DATAX_HOME = "DATAX_HOME";
    private static final String ENV_DATAX_LAUNCHER = "DATAX_LAUNCHER";
    private static final String DEFAULT_DATAX_HOME = "/opt/soft/datax";

    private DataxBeforeLaunchSqlExecutor() {
    }

    public static void executeIfPresent(DataxParameters parameters, Map<String, Property> paramsMap) {
        if (parameters == null || CollectionUtils.isEmpty(parameters.getBeforeDataxSql())) {
            return;
        }
        if (StringUtils.isBlank(parameters.getJson())) {
            throw new TaskException("beforeDataxSql is set but custom DataX json is empty");
        }
        String json = ParameterUtils.convertParameterPlaceholders(
                parameters.getJson(), ParameterUtils.convert(paramsMap));
        WriterJdbc writerJdbc = parseWriterJdbc(json);
        List<String> statements = parameters.getBeforeDataxSql();
        log.info("Executing beforeDataxSql ({} statements) on writer jdbc before DataX launch", statements.size());
        try (ManagedJdbcSession session = openSession(writerJdbc)) {
            Connection connection = session.getConnection();
            for (String sql : statements) {
                if (StringUtils.isBlank(sql)) {
                    continue;
                }
                String rendered = ParameterUtils.convertParameterPlaceholders(sql, ParameterUtils.convert(paramsMap));
                log.info("beforeDataxSql: {}", rendered);
                try (Statement stmt = connection.createStatement()) {
                    stmt.execute(rendered);
                }
            }
        } catch (SQLException e) {
            throw new TaskException("beforeDataxSql execution failed: " + e.getMessage(), e);
        }
    }

    private static ManagedJdbcSession openSession(WriterJdbc writerJdbc) throws SQLException {
        String driverClass = resolveDriverClassName(writerJdbc.jdbcUrl, writerJdbc.writerPluginName);
        ClassLoader appLoader = Thread.currentThread().getContextClassLoader();
        URLClassLoader dataxLoader = null;
        try {
            Driver driver = instantiateDriver(Class.forName(driverClass, true, appLoader));
            return connect(driver, writerJdbc, driverClass, null);
        } catch (ClassNotFoundException appEx) {
            log.info("JDBC driver {} not on worker classpath, loading from DataX writer plugin libs: {}",
                    driverClass, writerJdbc.writerPluginName);
            try {
                dataxLoader = buildDataxWriterClassLoader(writerJdbc.writerPluginName, appLoader);
                Driver driver = instantiateDriver(Class.forName(driverClass, true, dataxLoader));
                return connect(driver, writerJdbc, driverClass, dataxLoader);
            } catch (SQLException e) {
                closeQuietly(dataxLoader);
                throw e;
            } catch (Exception e) {
                closeQuietly(dataxLoader);
                throw new SQLException("Failed to open writer JDBC for beforeDataxSql: " + e.getMessage(), e);
            }
        } catch (SQLException e) {
            throw e;
        } catch (Exception e) {
            throw new SQLException("Failed to open writer JDBC for beforeDataxSql: " + e.getMessage(), e);
        }
    }

    private static ManagedJdbcSession connect(Driver driver, WriterJdbc writerJdbc, String driverClass,
                                              URLClassLoader dataxLoader) throws SQLException {
        Properties props = new Properties();
        props.setProperty("user", writerJdbc.username);
        props.setProperty("password", writerJdbc.password != null ? writerJdbc.password : "");
        Connection connection = driver.connect(writerJdbc.jdbcUrl, props);
        if (connection == null) {
            closeQuietly(dataxLoader);
            throw new SQLException(String.format(
                    "Driver %s cannot connect to url: %s", driverClass, writerJdbc.jdbcUrl));
        }
        return new ManagedJdbcSession(connection, dataxLoader);
    }

    private static void closeQuietly(URLClassLoader classLoader) {
        if (classLoader == null) {
            return;
        }
        try {
            classLoader.close();
        } catch (IOException e) {
            log.warn("Failed to close DataX JDBC classloader", e);
        }
    }

    private static Driver instantiateDriver(Class<?> driverClazz) throws Exception {
        return (Driver) driverClazz.getDeclaredConstructor().newInstance();
    }

    static URLClassLoader buildDataxWriterClassLoader(String writerPluginName,
                                                      ClassLoader parent) throws TaskException {
        if (StringUtils.isBlank(writerPluginName)) {
            throw new TaskException("Writer plugin name missing, cannot load JDBC driver from DataX libs");
        }
        Path libDir = Paths.get(resolveDataxHome(), "plugin", "writer", writerPluginName, "libs");
        File libDirectory = libDir.toFile();
        if (!libDirectory.isDirectory()) {
            throw new TaskException("DataX writer plugin lib directory not found: " + libDir);
        }
        File[] jars = libDirectory.listFiles((dir, name) -> name.endsWith(".jar"));
        if (jars == null || jars.length == 0) {
            throw new TaskException("No JDBC jars under DataX writer plugin lib directory: " + libDir);
        }
        List<URL> urls = new ArrayList<>();
        for (File jar : jars) {
            try {
                urls.add(jar.toURI().toURL());
            } catch (Exception e) {
                throw new TaskException("Invalid DataX plugin jar: " + jar.getAbsolutePath(), e);
            }
        }
        log.info("Loading beforeDataxSql JDBC driver from {} jars under {}", urls.size(), libDir);
        return new URLClassLoader(urls.toArray(new URL[0]), parent);
    }

    static String resolveDataxHome() {
        String dataxHome = System.getenv(ENV_DATAX_HOME);
        if (StringUtils.isNotBlank(dataxHome)) {
            return dataxHome.trim();
        }
        String launcher = System.getenv(ENV_DATAX_LAUNCHER);
        if (StringUtils.isNotBlank(launcher)) {
            Path launcherPath = Paths.get(launcher.trim()).normalize();
            Path parent = launcherPath.getParent();
            if (parent != null && "bin".equalsIgnoreCase(parent.getFileName().toString())) {
                Path home = parent.getParent();
                if (home != null) {
                    return home.toString();
                }
            }
        }
        return DEFAULT_DATAX_HOME;
    }

    static String resolveDriverClassName(String jdbcUrl, String writerPluginName) {
        if (StringUtils.isNotBlank(writerPluginName)) {
            switch (writerPluginName.toLowerCase(Locale.ROOT)) {
                case DataxUtils.DATAX_WRITER_PLUGIN_MYSQL:
                case "doriswriter":
                case "starrockswriter":
                    return COM_MYSQL_CJ_JDBC_DRIVER;
                case DataxUtils.DATAX_WRITER_PLUGIN_ORACLE:
                    return COM_ORACLE_JDBC_DRIVER;
                case DataxUtils.DATAX_WRITER_PLUGIN_POSTGRESQL:
                case "kingbaseeswriter":
                    return ORG_POSTGRESQL_DRIVER;
                case DataxUtils.DATAX_WRITER_PLUGIN_SQLSERVER:
                    return COM_SQLSERVER_JDBC_DRIVER;
                case DataxUtils.DATAX_WRITER_PLUGIN_CLICKHOUSE:
                    return COM_CLICKHOUSE_JDBC_DRIVER;
                case DataxUtils.DATAX_WRITER_PLUGIN_DATABEND:
                    return COM_DATABEND_JDBC_DRIVER;
                case DataxUtils.DATAX_WRITER_PLUGIN_OCEANBASE:
                    return COM_OCEANBASE_JDBC_DRIVER;
                default:
                    break;
            }
        }
        if (StringUtils.isBlank(jdbcUrl)) {
            throw new TaskException("Writer JDBC url missing in DataX json for beforeDataxSql");
        }
        String url = jdbcUrl.toLowerCase(Locale.ROOT);
        if (url.startsWith(JDBC_MYSQL) || url.startsWith(JDBC_MYSQL_LOADBALANCE)) {
            return COM_MYSQL_CJ_JDBC_DRIVER;
        }
        if (url.startsWith(JDBC_POSTGRESQL)) {
            return ORG_POSTGRESQL_DRIVER;
        }
        if (url.startsWith(JDBC_ORACLE_SID) || url.startsWith(JDBC_ORACLE_SERVICE_NAME)) {
            return COM_ORACLE_JDBC_DRIVER;
        }
        if (url.startsWith(JDBC_SQLSERVER)) {
            return COM_SQLSERVER_JDBC_DRIVER;
        }
        if (url.startsWith(JDBC_CLICKHOUSE)) {
            return COM_CLICKHOUSE_JDBC_DRIVER;
        }
        if (url.startsWith(JDBC_DATABEND)) {
            return COM_DATABEND_JDBC_DRIVER;
        }
        if (url.startsWith(JDBC_DAMENG)) {
            return COM_DAMENG_JDBC_DRIVER;
        }
        if (url.startsWith(JDBC_DB2)) {
            return COM_DB2_JDBC_DRIVER;
        }
        if (url.startsWith(JDBC_OCEANBASE)) {
            return COM_OCEANBASE_JDBC_DRIVER;
        }
        throw new TaskException("Cannot resolve JDBC driver for beforeDataxSql, writer="
                + writerPluginName + ", url=" + jdbcUrl);
    }

    private static WriterJdbc parseWriterJdbc(String jobJson) {
        try {
            JsonNode root = JSONUtils.parseObject(jobJson, JsonNode.class);
            JsonNode writer = root.path("job").path("content").path(0).path("writer");
            JsonNode writerParam = writer.path("parameter");
            if (writerParam.isMissingNode()) {
                throw new TaskException("Cannot resolve writer.parameter from DataX json for beforeDataxSql");
            }
            String writerPluginName = writer.path("name").asText(null);
            String username = writerParam.path("username").asText(null);
            String password = writerParam.path("password").asText("");
            JsonNode connection = writerParam.path("connection").path(0);
            String jdbcUrl = resolveJdbcUrl(connection.path("jdbcUrl"));
            if (StringUtils.isAnyBlank(username, jdbcUrl)) {
                throw new TaskException("Writer JDBC username/url missing in DataX json for beforeDataxSql");
            }
            return new WriterJdbc(jdbcUrl, username, password, writerPluginName);
        } catch (TaskException e) {
            throw e;
        } catch (Exception e) {
            throw new TaskException("Failed to parse writer JDBC from DataX json: " + e.getMessage(), e);
        }
    }

    private static String resolveJdbcUrl(JsonNode jdbcUrlNode) {
        if (jdbcUrlNode == null || jdbcUrlNode.isMissingNode() || jdbcUrlNode.isNull()) {
            return null;
        }
        if (jdbcUrlNode.isTextual()) {
            return jdbcUrlNode.asText();
        }
        if (jdbcUrlNode.isArray() && jdbcUrlNode.size() > 0) {
            return jdbcUrlNode.get(0).asText(null);
        }
        return null;
    }

    /**
     * Keeps DataX {@link URLClassLoader} alive until JDBC connection is closed (Oracle connect loads extension classes lazily).
     */
    private static final class ManagedJdbcSession implements AutoCloseable {

        private final Connection connection;
        private final URLClassLoader classLoader;

        private ManagedJdbcSession(Connection connection, URLClassLoader classLoader) {
            this.connection = connection;
            this.classLoader = classLoader;
        }

        private Connection getConnection() {
            return connection;
        }

        @Override
        public void close() throws SQLException {
            try {
                connection.close();
            } finally {
                closeQuietly(classLoader);
            }
        }
    }

    private static final class WriterJdbc {

        private final String jdbcUrl;
        private final String username;
        private final String password;
        private final String writerPluginName;

        private WriterJdbc(String jdbcUrl, String username, String password, String writerPluginName) {
            this.jdbcUrl = jdbcUrl;
            this.username = username;
            this.password = password;
            this.writerPluginName = writerPluginName;
        }
    }
}
