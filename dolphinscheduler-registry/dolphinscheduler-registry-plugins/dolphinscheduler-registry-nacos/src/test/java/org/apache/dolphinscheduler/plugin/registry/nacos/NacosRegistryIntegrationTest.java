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

import static com.google.common.truth.Truth.assertThat;

import org.apache.dolphinscheduler.plugin.registry.RegistryTestCase;
import org.apache.dolphinscheduler.plugin.registry.jdbc.JdbcRegistryProperties;
import org.apache.dolphinscheduler.plugin.registry.jdbc.mapper.JdbcRegistryClientHeartbeatMapper;
import org.apache.dolphinscheduler.plugin.registry.jdbc.mapper.JdbcRegistryLockMapper;
import org.apache.dolphinscheduler.plugin.registry.jdbc.server.JdbcRegistryLockManager;
import org.apache.dolphinscheduler.plugin.registry.nacos.jdbc.NacosJdbcLockLeaseKeeper;
import org.apache.dolphinscheduler.plugin.registry.nacos.persistent.PersistentRegistryStore;
import org.apache.dolphinscheduler.plugin.registry.nacos.testsupport.NacosRegistryTestApplication;

import lombok.SneakyThrows;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import com.alibaba.nacos.api.naming.NamingFactory;
import com.alibaba.nacos.api.naming.NamingService;
import com.github.dockerjava.api.model.ExposedPort;
import com.github.dockerjava.api.model.HostConfig;
import com.github.dockerjava.api.model.PortBinding;
import com.github.dockerjava.api.model.Ports;

@Testcontainers
@SpringBootTest(classes = NacosRegistryTestApplication.class)
class NacosRegistryIntegrationTest extends RegistryTestCase<NacosRegistry> {

    /** Base64 of >=32 bytes; required by nacos-server image startup even when auth is disabled. */
    private static final String NACOS_AUTH_TOKEN = "VGhpc0lzTXlDdXN0b21TZWNyZXRLZXkwMTIzNDU2Nzg=";
    private static final String NACOS_AUTH_IDENTITY_KEY = "serverIdentity";
    private static final String NACOS_AUTH_IDENTITY_VALUE = "security";

    @Container
    @SuppressWarnings("resource")
    static GenericContainer<?> nacosContainer =
            new GenericContainer<>(DockerImageName.parse("nacos/nacos-server:v3.1.1"))
                    .withEnv("MODE", "standalone")
                    .withEnv("PREFER_HOST_MODE", "hostname")
                    .withEnv("NACOS_AUTH_ENABLE", "false")
                    .withEnv("NACOS_AUTH_TOKEN", NACOS_AUTH_TOKEN)
                    .withEnv("NACOS_AUTH_IDENTITY_KEY", NACOS_AUTH_IDENTITY_KEY)
                    .withEnv("NACOS_AUTH_IDENTITY_VALUE", NACOS_AUTH_IDENTITY_VALUE)
                    .withExposedPorts(8848, 9848)
                    .withCreateContainerCmdModifier(cmd -> {
                        HostConfig hostConfig = cmd.getHostConfig() == null ? new HostConfig() : cmd.getHostConfig();
                        cmd.withHostConfig(hostConfig.withPortBindings(
                                new PortBinding(Ports.Binding.bindPort(8848), ExposedPort.tcp(8848)),
                                new PortBinding(Ports.Binding.bindPort(9848), ExposedPort.tcp(9848))));
                    })
                    .waitingFor(Wait.forListeningPort())
                    .withStartupTimeout(java.time.Duration.ofMinutes(5));

    @Autowired
    private NacosRegistryProperties nacosRegistryProperties;

    @Autowired
    private JdbcRegistryLockManager jdbcRegistryLockManager;

    @Autowired
    private JdbcRegistryProperties nacosJdbcLockRegistryProperties;

    @Autowired
    private JdbcRegistryClientHeartbeatMapper nacosJdbcRegistryClientHeartbeatMapper;

    @Autowired
    private JdbcRegistryLockMapper nacosJdbcRegistryLockMapper;

    @Autowired
    @Qualifier("nacosRegistryLockClientId")
    private Long nacosRegistryLockClientId;

    @Autowired
    private PersistentRegistryStore persistentRegistryStore;

    @DynamicPropertySource
    static void registerNacosAddr(DynamicPropertyRegistry registry) {
        registry.add("registry.nacos.server-addr", () -> "127.0.0.1:8848");
    }

    @SneakyThrows
    @Override
    public NacosRegistry createRegistry() {
        NamingService namingService =
                NamingFactory
                        .createNamingService(NacosClientPropertyFactory.buildClientProperties(nacosRegistryProperties));
        NacosJdbcLockLeaseKeeper leaseKeeper = new NacosJdbcLockLeaseKeeper(nacosRegistryLockClientId,
                nacosJdbcLockRegistryProperties, nacosJdbcRegistryClientHeartbeatMapper, nacosJdbcRegistryLockMapper);
        return new NacosRegistry(nacosRegistryProperties, namingService, jdbcRegistryLockManager,
                leaseKeeper, nacosRegistryLockClientId, persistentRegistryStore);
    }

    @Test
    void persistentAndEphemeralPathsCoexistOnNacos3() {
        registry.start();
        String dir = "/nodes/master";
        String node = dir + "/127.0.0.1:5678";
        registry.put(dir, "", false);
        registry.put(node, "heartbeat", true);

        assertThat(registry.exists(dir)).isTrue();
        assertThat(registry.get(node)).isEqualTo("heartbeat");
        assertThat(registry.getLive(node)).isEqualTo("heartbeat");
        assertThat(registry.existsLive(dir)).isTrue();
        assertThat(registry.children(dir)).contains("127.0.0.1:5678");

        registry.delete(node);
        registry.delete(dir);
    }
}
