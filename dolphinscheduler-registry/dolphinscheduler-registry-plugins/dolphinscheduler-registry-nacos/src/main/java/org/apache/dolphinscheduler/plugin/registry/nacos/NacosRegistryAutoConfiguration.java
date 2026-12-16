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

import org.apache.dolphinscheduler.plugin.registry.jdbc.server.JdbcRegistryLockManager;
import org.apache.dolphinscheduler.plugin.registry.nacos.jdbc.NacosJdbcLockLeaseKeeper;
import org.apache.dolphinscheduler.plugin.registry.nacos.persistent.PersistentRegistryStore;
import org.apache.dolphinscheduler.registry.api.Registry;

import lombok.extern.slf4j.Slf4j;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.autoconfigure.AutoConfigureAfter;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.autoconfigure.jdbc.DataSourceAutoConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Import;

import com.alibaba.nacos.api.exception.NacosException;
import com.alibaba.nacos.api.naming.NamingFactory;
import com.alibaba.nacos.api.naming.NamingService;

@Slf4j
@Configuration(proxyBeanMethods = false)
@Import(NacosRegistryJdbcLockConfiguration.NacosLockEnableConfiguration.class)
@ConditionalOnProperty(prefix = "registry", name = "type", havingValue = "nacos")
@AutoConfigureAfter(DataSourceAutoConfiguration.class)
public class NacosRegistryAutoConfiguration {

    public NacosRegistryAutoConfiguration() {
        log.info("Load NacosRegistryAutoConfiguration");
    }

    @Bean(name = "nacosRegistryProperties")
    @ConditionalOnMissingBean(NacosRegistryProperties.class)
    public NacosRegistryProperties nacosRegistryProperties() {
        return new NacosRegistryProperties();
    }

    @Bean
    @ConditionalOnMissingBean(NamingService.class)
    public NamingService nacosNamingService(NacosRegistryProperties registryProperties) throws NacosException {
        return NamingFactory.createNamingService(NacosClientPropertyFactory.buildClientProperties(registryProperties));
    }

    @Bean(destroyMethod = "close")
    @ConditionalOnMissingBean(value = Registry.class)
    @ConditionalOnBean(JdbcRegistryLockManager.class)
    public Registry nacosRegistry(
                                  NacosRegistryProperties nacosRegistryProperties,
                                  NamingService nacosNamingService,
                                  JdbcRegistryLockManager nacosJdbcRegistryLockManager,
                                  PersistentRegistryStore nacosPersistentRegistryStore,
                                  @Autowired(required = false) NacosJdbcLockLeaseKeeper nacosJdbcLockLeaseKeeper,
                                  @Autowired(required = false) @Qualifier("nacosRegistryLockClientId") Long nacosRegistryLockClientId) {
        NacosRegistry registry = new NacosRegistry(nacosRegistryProperties, nacosNamingService,
                nacosJdbcRegistryLockManager, nacosLockLeaseKeeperOrNull(nacosJdbcLockLeaseKeeper),
                nacosRegistryLockClientId, nacosPersistentRegistryStore);
        registry.start();
        return registry;
    }

    private static NacosJdbcLockLeaseKeeper nacosLockLeaseKeeperOrNull(NacosJdbcLockLeaseKeeper keeper) {
        return keeper;
    }
}
