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

package org.apache.dolphinscheduler.server.master.config;

import lombok.Data;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.context.annotation.Configuration;

/**
 * intf-dev workflow run callback properties
 */
@Data
@Configuration
@ConfigurationProperties(prefix = "intfdev.workflow-callback")
public class IntfdevCallbackProperties {

    /**
     * intf-dev callback URL: POST /open/intfdev-orch/workflow-instance-state-change
     */
    private String url;

    /**
     * Whether callback is enabled, default true
     */
    private boolean enabled = true;

    /**
     * Number of retries on callback failure, default 1
     */
    private int retryTimes = 1;

    /**
     * When true, workflow-start callbacks are sent synchronously on the master thread
     * (bounded by HTTP timeouts) to reduce out-of-order delivery vs terminal callbacks.
     */
    private boolean startCallbackSync = true;
}
