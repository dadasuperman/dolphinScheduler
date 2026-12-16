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

import org.apache.ibatis.executor.statement.StatementHandler;
import org.apache.ibatis.mapping.BoundSql;
import org.apache.ibatis.plugin.Interceptor;
import org.apache.ibatis.plugin.Intercepts;
import org.apache.ibatis.plugin.Invocation;
import org.apache.ibatis.plugin.Plugin;
import org.apache.ibatis.plugin.Signature;

import java.lang.reflect.Field;
import java.sql.Connection;
import java.util.Properties;
import java.util.regex.Pattern;

/**
 * Quotes the {@code context} column for {@code t_ds_task_instance_context} on Dameng; {@code CONTEXT}
 * is reserved; DDL uses {@code "context"}. MyBatis-Plus generated SQL uses the unquoted identifier and fails.
 * <p>
 * Does not match {@code context_type} (word-boundary + negative lookahead). Idempotent for {@code "context"}.
 */
@Intercepts({
        @Signature(type = StatementHandler.class, method = "prepare", args = {Connection.class, Integer.class})
})
public class DamengQuotedContextColumnInterceptor implements Interceptor {

    private static final String TABLE_MARKER = "t_ds_task_instance_context";

    /** Standalone identifier {@code context}, not {@code context_type} / {@code mycontext}; not right after {@code "}. */
    private static final Pattern UNQUOTED_CONTEXT_IDENTIFIER =
            Pattern.compile("(?i)(?<![\\w\"])context(?![\\w])");

    @Override
    public Object intercept(Invocation invocation) throws Throwable {
        Connection connection = (Connection) invocation.getArgs()[0];
        if (!DamengJdbcSupport.isDameng(connection)) {
            return invocation.proceed();
        }
        StatementHandler handler = unwrapStatementHandler(invocation.getTarget());
        BoundSql boundSql = handler.getBoundSql();
        String sql = boundSql.getSql();
        if (!sql.contains(TABLE_MARKER)) {
            return invocation.proceed();
        }
        String rewritten = UNQUOTED_CONTEXT_IDENTIFIER.matcher(sql).replaceAll("\"context\"");
        if (sql.equals(rewritten)) {
            return invocation.proceed();
        }
        replaceSqlField(boundSql, rewritten);
        return invocation.proceed();
    }

    /**
     * Unwraps {@link org.apache.ibatis.plugin.Plugin} layers (older MyBatis has no {@code Plugin#realTarget}).
     */
    private static StatementHandler unwrapStatementHandler(Object target) {
        Object t = target;
        while (t instanceof Plugin) {
            t = getPluginTarget(t);
        }
        if (!(t instanceof StatementHandler)) {
            throw new IllegalStateException("Expected StatementHandler, got: "
                    + (t == null ? "null" : t.getClass().getName()));
        }
        return (StatementHandler) t;
    }

    private static Object getPluginTarget(Object plugin) {
        try {
            Field f = Plugin.class.getDeclaredField("target");
            f.setAccessible(true);
            return f.get(plugin);
        } catch (ReflectiveOperationException e) {
            throw new IllegalStateException(e);
        }
    }

    private static void replaceSqlField(BoundSql boundSql, String newSql) {
        try {
            Field sqlField = BoundSql.class.getDeclaredField("sql");
            sqlField.setAccessible(true);
            sqlField.set(boundSql, newSql);
        } catch (ReflectiveOperationException e) {
            throw new IllegalStateException("Cannot rewrite BoundSql.sql for Dameng context column", e);
        }
    }

    @Override
    public Object plugin(Object target) {
        return Plugin.wrap(target, this);
    }

    @Override
    public void setProperties(Properties properties) {
        // no-op
    }
}
