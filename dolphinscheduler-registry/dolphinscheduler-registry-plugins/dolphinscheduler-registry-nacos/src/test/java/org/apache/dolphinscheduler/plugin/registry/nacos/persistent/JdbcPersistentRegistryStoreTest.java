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

package org.apache.dolphinscheduler.plugin.registry.nacos.persistent;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.apache.dolphinscheduler.plugin.registry.jdbc.mapper.JdbcRegistryDataMapper;
import org.apache.dolphinscheduler.plugin.registry.jdbc.model.DO.JdbcRegistryData;
import org.apache.dolphinscheduler.plugin.registry.jdbc.model.DTO.DataType;
import org.apache.dolphinscheduler.registry.api.RegistryException;

import org.apache.ibatis.session.SqlSessionFactory;

import java.util.Date;
import java.util.Map;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mybatis.spring.SqlSessionTemplate;
import org.springframework.core.io.ClassPathResource;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.jdbc.datasource.init.ResourceDatabasePopulator;

import com.baomidou.mybatisplus.extension.spring.MybatisSqlSessionFactoryBean;

class JdbcPersistentRegistryStoreTest {

    private JdbcRegistryDataMapper mapper;
    private JdbcPersistentRegistryStore store;

    @BeforeEach
    void setUp() throws Exception {
        DriverManagerDataSource dataSource = new DriverManagerDataSource(
                "jdbc:h2:mem:persistent_registry_" + System.nanoTime() + ";MODE=MySQL;DB_CLOSE_DELAY=-1", "sa", "");
        new ResourceDatabasePopulator(new ClassPathResource("nacos-lock-schema.sql")).execute(dataSource);
        MybatisSqlSessionFactoryBean factoryBean = new MybatisSqlSessionFactoryBean();
        factoryBean.setDataSource(dataSource);
        SqlSessionFactory factory = factoryBean.getObject();
        SqlSessionTemplate template = new SqlSessionTemplate(factory);
        template.getConfiguration().addMapper(JdbcRegistryDataMapper.class);
        mapper = template.getMapper(JdbcRegistryDataMapper.class);
        store = new JdbcPersistentRegistryStore(mapper, 1001L);
    }

    @Test
    void putInsertThenUpdateExistingKey() {
        store.put("/nodes/master", "");
        store.put("/nodes/failover-finish-nodes/old", "1");

        assertTrue(store.exists("/nodes/failover-finish-nodes/old"));
        assertEquals("1", store.get("/nodes/failover-finish-nodes/old"));

        store.put("/nodes/failover-finish-nodes/old", "2");
        assertEquals("2", store.get("/nodes/failover-finish-nodes/old"));

        Map<String, String> all = store.loadAll();
        assertEquals(2, all.size());
        assertEquals("", all.get("/nodes/master"));
        assertEquals("2", all.get("/nodes/failover-finish-nodes/old"));
    }

    @Test
    void nullValueStoredAsEmptyAndIsolatedFromEphemeralRows() {
        store.put("/nodes/master", null);
        assertEquals("", store.get("/nodes/master"));

        JdbcRegistryData ephemeral = JdbcRegistryData.builder()
                .dataKey("/nodes/master/127.0.0.1:5678")
                .dataValue("heartbeat")
                .dataType(DataType.EPHEMERAL.name())
                .clientId(2002L)
                .createTime(new Date())
                .lastUpdateTime(new Date())
                .build();
        mapper.insert(ephemeral);

        assertFalse(store.exists("/nodes/master/127.0.0.1:5678"));
        assertNull(store.get("/nodes/master/127.0.0.1:5678"));
        assertFalse(store.delete("/nodes/master/127.0.0.1:5678"));
        assertEquals(1, store.loadAll().size());
    }

    @Test
    void putRejectsExistingRowWithOtherType() {
        JdbcRegistryData ephemeral = JdbcRegistryData.builder()
                .dataKey("/nodes/master")
                .dataValue("heartbeat")
                .dataType(DataType.EPHEMERAL.name())
                .clientId(2002L)
                .createTime(new Date())
                .lastUpdateTime(new Date())
                .build();
        mapper.insert(ephemeral);

        assertThrows(RegistryException.class, () -> store.put("/nodes/master", "2"));
    }

    @Test
    void deleteRemovesPersistentRow() {
        store.put("/nodes/failover-finish-nodes/old", "1");

        assertTrue(store.delete("/nodes/failover-finish-nodes/old"));
        assertFalse(store.exists("/nodes/failover-finish-nodes/old"));
        assertFalse(store.delete("/nodes/failover-finish-nodes/old"));
        assertTrue(store.loadAll().isEmpty());
    }
}
