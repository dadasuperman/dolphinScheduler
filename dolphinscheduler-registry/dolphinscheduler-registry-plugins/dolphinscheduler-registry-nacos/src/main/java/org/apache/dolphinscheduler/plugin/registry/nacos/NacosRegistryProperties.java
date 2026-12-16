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

package org.apache.dolphinscheduler.plugin.registry.nacos;

import org.apache.commons.lang3.StringUtils;

import java.time.Duration;

import lombok.AccessLevel;
import lombok.Data;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;
import lombok.extern.slf4j.Slf4j;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.Errors;
import org.springframework.validation.Validator;

/**
 * Bound only via {@link NacosRegistryAutoConfiguration} {@code @Bean} registration.
 * Must not be {@code @Configuration}: StandaloneServer scans org.apache.dolphinscheduler
 * and would register a second bean alongside auto-configuration.
 */
@Slf4j
@Data
@NoArgsConstructor
@ConfigurationProperties(prefix = "registry")
public class NacosRegistryProperties implements Validator {

    private String type;

    private NacosProperties nacos = new NacosProperties();

    @Getter(AccessLevel.NONE)
    @Setter(AccessLevel.NONE)
    private LockBackendProperties lockBackend = new LockBackendProperties();

    public LockBackendProperties getLockBackend() {
        return lockBackend != null ? lockBackend : new LockBackendProperties();
    }

    public void setLockBackend(LockBackendProperties lockBackend) {
        this.lockBackend = lockBackend;
    }

    @Data
    public static class NacosProperties {

        private String serverAddr;
        private String namespace = "";
        private String group = "DOLPHINSCHEDULER";
        private String username;
        private String password;
        private String accessKey;
        private String secretKey;
        private Duration timeout = Duration.ofSeconds(5);
        /**
         * Safety-poll interval when Naming push is primary. Keep modest for HA; push covers latency.
         */
        private Duration subscribePollInterval = Duration.ofSeconds(30);
        /**
         * Interval for connection probing (status + periodic list). Default 2s to limit RPC load.
         */
        private Duration connectionCheckInterval = Duration.ofSeconds(2);
        /**
         * How long to stay in {@code SUSPENDED} before emitting {@code DISCONNECTED}.
         * Default 120s so Nacos rolling restart / leader election does not suicide the cluster.
         * Ephemeral eviction still triggers immediate DISCONNECTED via list probe (independent of this).
         * Worker never stops on DISCONNECTED; Master/Alert stop only after this grace (or eviction).
         */
        private Duration connectionSuspendTimeout = Duration.ofSeconds(120);
        /**
         * Warn when Naming snapshot size exceeds this (persistent failover markers can accumulate).
         */
        private int instanceCountWarnThreshold = 500;
        /**
         * Fixed Naming service for registry path instances. Must match deploy {@code NACOS_REGISTRY_SERVICE_NAME}.
         */
        private String namingServiceName = "antorchestrator-register-node-v2";
    }

    @Data
    public static class LockBackendProperties {

        /**
         * jdbc: use DS meta DB lock table (same schema as jdbc-registry plugin).
         */
        private String type = "jdbc";
        private LockJdbcProperties jdbc = new LockJdbcProperties();
    }

    @Data
    public static class LockJdbcProperties {

        private Duration heartbeatRefreshInterval = Duration.ofSeconds(3);
        private Duration sessionTimeout = Duration.ofSeconds(60);
    }

    @Override
    public boolean supports(Class<?> clazz) {
        return NacosRegistryProperties.class.isAssignableFrom(clazz);
    }

    @Override
    public void validate(Object target, Errors errors) {
        NacosRegistryProperties p = (NacosRegistryProperties) target;
        if (p.getNacos() == null) {
            errors.rejectValue("nacos", "nacos", "nacos properties is required");
            return;
        }
        NacosProperties n = p.getNacos();
        if (StringUtils.isEmpty(n.getServerAddr())) {
            errors.rejectValue("nacos.serverAddr", "", "nacos.serverAddr cannot be empty");
        }
        if (n.getSubscribePollInterval() == null || n.getSubscribePollInterval().isNegative()
                || n.getSubscribePollInterval().isZero()) {
            errors.rejectValue("nacos.subscribePollInterval", "", "nacos.subscribePollInterval must be positive");
        }
        if (n.getConnectionCheckInterval() == null || n.getConnectionCheckInterval().isNegative()
                || n.getConnectionCheckInterval().isZero()) {
            errors.rejectValue("nacos.connectionCheckInterval", "", "nacos.connectionCheckInterval must be positive");
        }
        if (n.getConnectionSuspendTimeout() == null || n.getConnectionSuspendTimeout().isNegative()
                || n.getConnectionSuspendTimeout().isZero()) {
            errors.rejectValue("nacos.connectionSuspendTimeout", "",
                    "nacos.connectionSuspendTimeout must be positive");
        }
        printConfig();
    }

    private void printConfig() {
        String config =
                "\n****************************NacosRegistryProperties**************************************" +
                        "\n  serverAddr -> " + nacos.getServerAddr() +
                        "\n  namespace -> " + nacos.getNamespace() +
                        "\n  group -> " + nacos.getGroup() +
                        "\n  namingServiceName -> " + nacos.getNamingServiceName() +
                        "\n  timeout -> " + nacos.getTimeout() +
                        "\n  subscribePollInterval -> " + nacos.getSubscribePollInterval() +
                        "\n  connectionCheckInterval -> " + nacos.getConnectionCheckInterval() +
                        "\n  connectionSuspendTimeout -> " + nacos.getConnectionSuspendTimeout() +
                        "\n  instanceCountWarnThreshold -> " + nacos.getInstanceCountWarnThreshold() +
                        "\n  lockBackend.type -> " + lockBackend.getType() +
                        "\n****************************NacosRegistryProperties**************************************";
        log.info(config);
    }
}
