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

import org.apache.dolphinscheduler.common.enums.AlertPluginInstanceType;
import org.apache.dolphinscheduler.common.enums.AlertStatus;
import org.apache.dolphinscheduler.common.enums.AlertType;
import org.apache.dolphinscheduler.common.enums.ApiTriggerType;
import org.apache.dolphinscheduler.common.enums.AuthorizationType;
import org.apache.dolphinscheduler.common.enums.CommandType;
import org.apache.dolphinscheduler.common.enums.ComplementDependentMode;
import org.apache.dolphinscheduler.common.enums.ConditionType;
import org.apache.dolphinscheduler.common.enums.DbConnectType;
import org.apache.dolphinscheduler.common.enums.ExecutionOrder;
import org.apache.dolphinscheduler.common.enums.FailureStrategy;
import org.apache.dolphinscheduler.common.enums.Flag;
import org.apache.dolphinscheduler.common.enums.ListenerEventType;
import org.apache.dolphinscheduler.common.enums.PluginType;
import org.apache.dolphinscheduler.common.enums.Priority;
import org.apache.dolphinscheduler.common.enums.ReleaseState;
import org.apache.dolphinscheduler.common.enums.RunMode;
import org.apache.dolphinscheduler.common.enums.SqoopJobType;
import org.apache.dolphinscheduler.common.enums.StateEventType;
import org.apache.dolphinscheduler.common.enums.TaskDependType;
import org.apache.dolphinscheduler.common.enums.TaskExecuteType;
import org.apache.dolphinscheduler.common.enums.TaskGroupQueueStatus;
import org.apache.dolphinscheduler.common.enums.TimeoutFlag;
import org.apache.dolphinscheduler.common.enums.UserType;
import org.apache.dolphinscheduler.common.enums.WarningType;
import org.apache.dolphinscheduler.common.enums.WorkerGroupSource;
import org.apache.dolphinscheduler.common.enums.WorkflowExecutionStatus;
import org.apache.dolphinscheduler.common.enums.WorkflowExecutionTypeEnum;
import org.apache.dolphinscheduler.plugin.task.api.enums.TaskExecutionStatus;
import org.apache.dolphinscheduler.plugin.task.api.enums.TaskTimeoutStrategy;
import org.apache.dolphinscheduler.spi.enums.DbType;

import org.apache.ibatis.session.Configuration;
import org.apache.ibatis.type.TypeHandlerRegistry;

/**
 * Registers {@link JdbcSafeMybatisEnumTypeHandler} for every persistence enum that uses
 * {@link com.baomidou.mybatisplus.annotation.EnumValue}.
 * <p>
 * MyBatis-Plus still routes {@code @EnumValue} enums through its built-in enum handler for some code paths;
 * entity fields can be fixed with {@code @TableField(typeHandler = ...)}. Plain MyBatis mappings that use
 * {@code resultType} on POJOs (e.g. {@link org.apache.dolphinscheduler.dao.entity.CommandCount}) do not read
 * entity annotations — they resolve the type handler from {@link TypeHandlerRegistry}. Pre-registering here
 * ensures Dameng (and similar drivers) never use {@link java.sql.ResultSet#getObject(String, Class)} for those
 * enum columns.
 */
public final class JdbcSafeEnumTypeHandlerBootstrap {

    private static final Class<?>[] ENUM_VALUE_ENUMS = new Class<?>[]{
            AlertPluginInstanceType.class,
            AlertStatus.class,
            AlertType.class,
            ApiTriggerType.class,
            AuthorizationType.class,
            CommandType.class,
            ComplementDependentMode.class,
            ConditionType.class,
            DbConnectType.class,
            DbType.class,
            ExecutionOrder.class,
            FailureStrategy.class,
            Flag.class,
            ListenerEventType.class,
            PluginType.class,
            Priority.class,
            ReleaseState.class,
            RunMode.class,
            SqoopJobType.class,
            StateEventType.class,
            TaskDependType.class,
            TaskExecuteType.class,
            TaskExecutionStatus.class,
            TaskGroupQueueStatus.class,
            TaskTimeoutStrategy.class,
            TimeoutFlag.class,
            UserType.class,
            WarningType.class,
            WorkerGroupSource.class,
            WorkflowExecutionStatus.class,
            WorkflowExecutionTypeEnum.class,
    };

    private JdbcSafeEnumTypeHandlerBootstrap() {
    }

    /**
     * Binds {@link JdbcSafeMybatisEnumTypeHandler} instances for known {@code @EnumValue} enums on the given
     * MyBatis {@link Configuration}.
     */
    @SuppressWarnings({"unchecked", "rawtypes"})
    public static void registerExplicitHandlers(Configuration configuration) {
        TypeHandlerRegistry registry = configuration.getTypeHandlerRegistry();
        for (Class<?> javaType : ENUM_VALUE_ENUMS) {
            registry.register(javaType, new JdbcSafeMybatisEnumTypeHandler(javaType));
        }
    }
}
