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

import org.apache.dolphinscheduler.common.utils.CodeGenerateUtils;
import org.apache.dolphinscheduler.plugin.registry.jdbc.JdbcRegistryProperties;
import org.apache.dolphinscheduler.plugin.registry.jdbc.mapper.JdbcRegistryClientHeartbeatMapper;
import org.apache.dolphinscheduler.plugin.registry.jdbc.mapper.JdbcRegistryDataMapper;
import org.apache.dolphinscheduler.plugin.registry.jdbc.mapper.JdbcRegistryLockMapper;
import org.apache.dolphinscheduler.plugin.registry.jdbc.repository.JdbcRegistryLockRepository;
import org.apache.dolphinscheduler.plugin.registry.jdbc.server.JdbcRegistryLockManager;
import org.apache.dolphinscheduler.plugin.registry.nacos.jdbc.NacosJdbcLockLeaseKeeper;
import org.apache.dolphinscheduler.plugin.registry.nacos.persistent.JdbcPersistentRegistryStore;
import org.apache.dolphinscheduler.plugin.registry.nacos.persistent.PersistentRegistryStore;

import org.apache.ibatis.session.SqlSessionFactory;

import javax.sql.DataSource;

import org.mybatis.spring.SqlSessionTemplate;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.autoconfigure.AutoConfigureAfter;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.autoconfigure.jdbc.DataSourceAutoConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import com.baomidou.mybatisplus.extension.spring.MybatisSqlSessionFactoryBean;

/**
 * JDBC lock backend for Nacos registry (Nacos has no ZK-style lock API).
 * <p>
 * Not a {@code @Configuration} type: loaded only via {@link NacosRegistryAutoConfiguration}
 * {@code @Import} so Standalone broad component-scan does not double-register it.
 */
public final class NacosRegistryJdbcLockConfiguration {

    private NacosRegistryJdbcLockConfiguration() {
    }

    @Configuration(proxyBeanMethods = false)
    @ConditionalOnProperty(prefix = "registry", name = "type", havingValue = "nacos")
    @ConditionalOnBean(DataSource.class)
    @AutoConfigureAfter(DataSourceAutoConfiguration.class)
    public static class NacosLockEnableConfiguration {

        @Configuration(proxyBeanMethods = false)
        @ConditionalOnProperty(prefix = "registry.lock-backend", name = "type", havingValue = "jdbc", matchIfMissing = true)
        public static class JdbcLockBeans {

            @Bean
            public JdbcRegistryProperties nacosJdbcLockRegistryProperties(NacosRegistryProperties nacosRegistryProperties) {
                JdbcRegistryProperties jdbcRegistryProperties = new JdbcRegistryProperties();
                jdbcRegistryProperties.setHeartbeatRefreshInterval(
                        nacosRegistryProperties.getLockBackend().getJdbc().getHeartbeatRefreshInterval());
                jdbcRegistryProperties.setSessionTimeout(
                        nacosRegistryProperties.getLockBackend().getJdbc().getSessionTimeout());
                return jdbcRegistryProperties;
            }

            @Bean(name = "nacosLockSqlSessionFactory")
            public SqlSessionFactory nacosLockSqlSessionFactory(DataSource dataSource) throws Exception {
                MybatisSqlSessionFactoryBean sqlSessionFactoryBean = new MybatisSqlSessionFactoryBean();
                sqlSessionFactoryBean.setDataSource(dataSource);
                return sqlSessionFactoryBean.getObject();
            }

            @Bean(name = "nacosLockSqlSessionTemplate")
            public SqlSessionTemplate nacosLockSqlSessionTemplate(
                                                                  @Qualifier("nacosLockSqlSessionFactory") SqlSessionFactory nacosLockSqlSessionFactory) {
                return new SqlSessionTemplate(nacosLockSqlSessionFactory);
            }

            @Bean
            public JdbcRegistryLockMapper nacosJdbcRegistryLockMapper(
                                                                      @Qualifier("nacosLockSqlSessionTemplate") SqlSessionTemplate nacosLockSqlSessionTemplate) {
                nacosLockSqlSessionTemplate.getConfiguration().addMapper(JdbcRegistryLockMapper.class);
                return nacosLockSqlSessionTemplate.getMapper(JdbcRegistryLockMapper.class);
            }

            @Bean
            public JdbcRegistryClientHeartbeatMapper nacosJdbcRegistryClientHeartbeatMapper(
                                                                                            @Qualifier("nacosLockSqlSessionTemplate") SqlSessionTemplate nacosLockSqlSessionTemplate) {
                nacosLockSqlSessionTemplate.getConfiguration().addMapper(JdbcRegistryClientHeartbeatMapper.class);
                return nacosLockSqlSessionTemplate.getMapper(JdbcRegistryClientHeartbeatMapper.class);
            }

            @Bean
            public JdbcRegistryLockRepository nacosJdbcRegistryLockRepository(JdbcRegistryLockMapper nacosJdbcRegistryLockMapper) {
                return new JdbcRegistryLockRepository(nacosJdbcRegistryLockMapper);
            }

            @Bean
            public JdbcRegistryDataMapper nacosJdbcRegistryDataMapper(
                                                                      @Qualifier("nacosLockSqlSessionTemplate") SqlSessionTemplate nacosLockSqlSessionTemplate) {
                nacosLockSqlSessionTemplate.getConfiguration().addMapper(JdbcRegistryDataMapper.class);
                return nacosLockSqlSessionTemplate.getMapper(JdbcRegistryDataMapper.class);
            }

            @Bean
            public PersistentRegistryStore nacosPersistentRegistryStore(
                                                                        JdbcRegistryDataMapper nacosJdbcRegistryDataMapper,
                                                                        @Qualifier("nacosRegistryLockClientId") Long nacosRegistryLockClientId) {
                return new JdbcPersistentRegistryStore(nacosJdbcRegistryDataMapper, nacosRegistryLockClientId);
            }

            @Bean
            public JdbcRegistryLockManager nacosJdbcRegistryLockManager(
                                                                        JdbcRegistryProperties nacosJdbcLockRegistryProperties,
                                                                        JdbcRegistryLockRepository nacosJdbcRegistryLockRepository) {
                return new JdbcRegistryLockManager(nacosJdbcLockRegistryProperties, nacosJdbcRegistryLockRepository);
            }

            @Bean(name = "nacosRegistryLockClientId")
            public Long nacosRegistryLockClientId() {
                return CodeGenerateUtils.genCode();
            }

            @Bean
            public NacosJdbcLockLeaseKeeper nacosJdbcLockLeaseKeeper(
                                                                     @Qualifier("nacosRegistryLockClientId") Long nacosRegistryLockClientId,
                                                                     JdbcRegistryProperties nacosJdbcLockRegistryProperties,
                                                                     JdbcRegistryClientHeartbeatMapper nacosJdbcRegistryClientHeartbeatMapper,
                                                                     JdbcRegistryLockMapper nacosJdbcRegistryLockMapper) {
                // Lifecycle owned by NacosRegistry.start/close.
                return new NacosJdbcLockLeaseKeeper(nacosRegistryLockClientId, nacosJdbcLockRegistryProperties,
                        nacosJdbcRegistryClientHeartbeatMapper, nacosJdbcRegistryLockMapper);
            }
        }
    }
}
