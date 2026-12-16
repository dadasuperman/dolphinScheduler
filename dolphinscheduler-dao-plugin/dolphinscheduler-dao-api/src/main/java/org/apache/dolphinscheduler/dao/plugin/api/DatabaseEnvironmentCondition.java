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

package org.apache.dolphinscheduler.dao.plugin.api;

import java.util.Arrays;

import org.springframework.context.annotation.Condition;
import org.springframework.context.annotation.ConditionContext;
import org.springframework.core.type.AnnotatedTypeMetadata;

public class DatabaseEnvironmentCondition implements Condition {

    private final String[] profiles;

    /**
     * Keep single-arg ctor for binary compatibility with subclasses compiled against older API
     * (descriptor {@code (Ljava/lang/String;)V} differs from varargs {@code ([Ljava/lang/String;)V}).
     */
    public DatabaseEnvironmentCondition(String profile) {
        this.profiles = new String[]{profile};
    }

    public DatabaseEnvironmentCondition(String... profiles) {
        this.profiles = profiles;
    }

    @Override
    public boolean matches(ConditionContext context, AnnotatedTypeMetadata metadata) {
        String[] activeProfiles = context.getEnvironment().getActiveProfiles();
        return Arrays.stream(profiles).anyMatch(profile -> Arrays.asList(activeProfiles).contains(profile));
    }
}
