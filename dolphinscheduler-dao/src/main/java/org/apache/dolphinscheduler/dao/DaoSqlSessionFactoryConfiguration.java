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

package org.apache.dolphinscheduler.dao;

import org.apache.dolphinscheduler.dao.mybatis.DamengQuotedContextColumnInterceptor;
import org.apache.dolphinscheduler.dao.plugin.api.DaoPluginConfiguration;

import org.apache.ibatis.mapping.DatabaseIdProvider;
import org.apache.ibatis.plugin.Interceptor;
import org.apache.ibatis.session.SqlSessionFactory;

import java.util.List;

import javax.sql.DataSource;

import lombok.extern.slf4j.Slf4j;

import org.mybatis.spring.boot.autoconfigure.ConfigurationCustomizer;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Primary;
import org.springframework.util.StringUtils;

import com.baomidou.mybatisplus.autoconfigure.MybatisPlusProperties;
import com.baomidou.mybatisplus.core.MybatisConfiguration;
import com.baomidou.mybatisplus.extension.plugins.MybatisPlusInterceptor;
import com.baomidou.mybatisplus.extension.spring.MybatisSqlSessionFactoryBean;

/**
 * Separate from {@link DaoConfiguration} so {@code proxyBeanMethods=false} avoids CGLIB
 * {@code NoSuchMethodException} on {@link #sqlSessionFactory} when MybatisPlusAutoConfiguration starts.
 */
@Slf4j
@Configuration(proxyBeanMethods = false)
@EnableConfigurationProperties(MybatisPlusProperties.class)
public class DaoSqlSessionFactoryConfiguration {

    @Autowired
    private DaoPluginConfiguration daoPluginConfiguration;

    @Bean(name = "sqlSessionFactory")
    @Primary
    @ConditionalOnMissingBean(name = "sqlSessionFactory")
    public SqlSessionFactory sqlSessionFactory(DataSource dataSource,
                                               MybatisPlusProperties mybatisPlusProperties,
                                               MybatisPlusInterceptor paginationInterceptor,
                                               DatabaseIdProvider databaseIdProvider,
                                               DamengQuotedContextColumnInterceptor damengQuotedContextColumnInterceptor,
                                               List<ConfigurationCustomizer> configurationCustomizers) throws Exception {
        log.info("Initialize sqlSessionFactory for dao mappers (daoDbType={})", daoPluginConfiguration.dbType());
        MybatisSqlSessionFactoryBean factoryBean = new MybatisSqlSessionFactoryBean();
        factoryBean.setDataSource(dataSource);
        org.springframework.core.io.Resource[] mapperLocations = mybatisPlusProperties.resolveMapperLocations();
        if (mapperLocations != null && mapperLocations.length > 0) {
            factoryBean.setMapperLocations(mapperLocations);
        }
        if (StringUtils.hasText(mybatisPlusProperties.getTypeAliasesPackage())) {
            factoryBean.setTypeAliasesPackage(mybatisPlusProperties.getTypeAliasesPackage());
        }
        if (StringUtils.hasText(mybatisPlusProperties.getTypeHandlersPackage())) {
            factoryBean.setTypeHandlersPackage(mybatisPlusProperties.getTypeHandlersPackage());
        }
        factoryBean.setPlugins(new Interceptor[]{
                paginationInterceptor,
                damengQuotedContextColumnInterceptor
        });
        factoryBean.setDatabaseIdProvider(databaseIdProvider);
        MybatisConfiguration configuration = mybatisPlusProperties.getConfiguration() != null
                ? mybatisPlusProperties.getConfiguration()
                : new MybatisConfiguration();
        for (ConfigurationCustomizer customizer : configurationCustomizers) {
            customizer.customize(configuration);
        }
        factoryBean.setConfiguration(configuration);
        if (mybatisPlusProperties.getGlobalConfig() != null) {
            factoryBean.setGlobalConfig(mybatisPlusProperties.getGlobalConfig());
        }
        return factoryBean.getObject();
    }
}
