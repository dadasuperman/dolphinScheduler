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

package org.apache.dolphinscheduler.common.enums;

import lombok.Getter;

import com.baomidou.mybatisplus.annotation.EnumValue;

/**
 * Stored in {@code t_ds_task_instance_context.context_type} as varchar (enum name).
 * Must use {@link EnumValue} string mapping — ordinal/int binding breaks on PostgreSQL/HighGo
 * ({@code character varying = integer}).
 */
@Getter
public enum ContextType {

    DEPENDENT_RESULT_CONTEXT("DEPENDENT_RESULT_CONTEXT");

    @EnumValue
    private final String code;

    ContextType(String code) {
        this.code = code;
    }

    public static ContextType of(String name) {
        for (ContextType contextType : values()) {
            if (contextType.name().equalsIgnoreCase(name) || contextType.code.equalsIgnoreCase(name)) {
                return contextType;
            }
        }
        return null;
    }
}
