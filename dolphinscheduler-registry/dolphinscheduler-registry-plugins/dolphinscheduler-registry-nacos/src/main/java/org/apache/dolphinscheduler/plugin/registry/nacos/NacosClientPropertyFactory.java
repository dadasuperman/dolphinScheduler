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
import java.util.Properties;

import lombok.experimental.UtilityClass;

import com.alibaba.nacos.api.PropertyKeyConst;

@UtilityClass
public class NacosClientPropertyFactory {

    /** Nacos 3.x naming RPC timeout property (PropertyKeyConst.NAMING_REQUEST_TIMEOUT). */
    private static final String NAMING_REQUEST_TIMEOUT = "namingRequestTimeout";

    /**
     * Builds nacos-client properties. Blank / {@code public} namespace maps to empty id (public namespace).
     */
    public static Properties buildClientProperties(NacosRegistryProperties registryProperties) {
        Properties properties = new Properties();
        properties.put(PropertyKeyConst.SERVER_ADDR, registryProperties.getNacos().getServerAddr());
        properties.put(PropertyKeyConst.NAMESPACE, normalizeNamespace(registryProperties.getNacos().getNamespace()));
        if (StringUtils.isNotEmpty(registryProperties.getNacos().getUsername())) {
            properties.put(PropertyKeyConst.USERNAME, registryProperties.getNacos().getUsername());
            properties.put(PropertyKeyConst.PASSWORD,
                    registryProperties.getNacos().getPassword() == null ? ""
                            : registryProperties.getNacos().getPassword());
        }
        if (StringUtils.isNotEmpty(registryProperties.getNacos().getAccessKey())) {
            properties.put(PropertyKeyConst.ACCESS_KEY, registryProperties.getNacos().getAccessKey());
            properties.put(PropertyKeyConst.SECRET_KEY,
                    registryProperties.getNacos().getSecretKey() == null ? ""
                            : registryProperties.getNacos().getSecretKey());
        }
        Duration timeout = registryProperties.getNacos().getTimeout();
        if (timeout != null && !timeout.isNegative() && !timeout.isZero()) {
            properties.put(NAMING_REQUEST_TIMEOUT, String.valueOf(timeout.toMillis()));
        }
        return properties;
    }

    static String normalizeNamespace(String namespace) {
        if (StringUtils.isBlank(namespace) || "public".equalsIgnoreCase(namespace.trim())) {
            return "";
        }
        return namespace.trim();
    }
}
