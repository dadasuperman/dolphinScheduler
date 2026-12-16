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

package org.apache.dolphinscheduler;

import org.apache.dolphinscheduler.common.CommonConfiguration;
import org.apache.dolphinscheduler.dao.DaoConfiguration;
import org.apache.dolphinscheduler.plugin.storage.api.StorageConfiguration;
import org.apache.dolphinscheduler.registry.api.RegistryConfiguration;
import org.apache.dolphinscheduler.service.ServiceConfiguration;

import java.util.Arrays;

import lombok.extern.slf4j.Slf4j;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.event.ApplicationEnvironmentPreparedEvent;
import org.springframework.boot.web.servlet.ServletComponentScan;
import org.springframework.context.ApplicationListener;
import org.springframework.context.annotation.ComponentScan;
import org.springframework.context.annotation.FilterType;
import org.springframework.context.annotation.Import;
import org.springframework.core.env.ConfigurableEnvironment;

@Slf4j
@Import({DaoConfiguration.class,
        CommonConfiguration.class,
        ServiceConfiguration.class,
        StorageConfiguration.class,
        RegistryConfiguration.class})
@ServletComponentScan
@SpringBootApplication
@ComponentScan(basePackages = "org.apache.dolphinscheduler", excludeFilters = @ComponentScan.Filter(type = FilterType.REGEX, pattern = "org\\.apache\\.dolphinscheduler\\.plugin\\..*"))
public class StandaloneServer {

    public static void main(String[] args) throws Exception {
        try {
            SpringApplication application = new SpringApplication(StandaloneServer.class);
            application.addListeners((ApplicationListener<ApplicationEnvironmentPreparedEvent>) event -> {
                ConfigurableEnvironment env = event.getEnvironment();
                log.info("Standalone environment prepared: activeProfiles={}, defaultProfiles={}, "
                        + "spring.profiles.active={}, datasource.driver={}, datasource.url={}",
                        Arrays.toString(env.getActiveProfiles()),
                        Arrays.toString(env.getDefaultProfiles()),
                        env.getProperty("spring.profiles.active"),
                        env.getProperty("spring.datasource.driver-class-name"),
                        env.getProperty("spring.datasource.url"));
            });
            application.run(args);
        } catch (Exception ex) {
            log.error("StandaloneServer start failed", ex);
            System.exit(1);
        }
    }

}
