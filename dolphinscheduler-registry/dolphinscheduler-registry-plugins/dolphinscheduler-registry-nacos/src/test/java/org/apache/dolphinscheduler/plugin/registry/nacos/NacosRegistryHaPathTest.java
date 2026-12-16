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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.apache.dolphinscheduler.plugin.registry.nacos.model.LocalRegistration;
import org.apache.dolphinscheduler.registry.api.enums.RegistryNodeType;

import java.util.Arrays;
import java.util.Collection;

import org.junit.jupiter.api.Test;

class NacosRegistryHaPathTest {

    @Test
    void haSelectorsAreDetected() {
        assertTrue(NacosRegistry.isHaSelectorPath(RegistryNodeType.MASTER_COORDINATOR.getRegistryPath()));
        assertTrue(NacosRegistry.isHaSelectorPath(RegistryNodeType.ALERT_HA_LEADER.getRegistryPath()));
        assertFalse(NacosRegistry.isHaSelectorPath(RegistryNodeType.MASTER.getRegistryPath()));
        assertFalse(NacosRegistry.isHaSelectorPath(RegistryNodeType.FAILOVER_FINISH_NODES.getRegistryPath()));
    }

    @Test
    void haSelectorsAreExcludedFromSessionBoundRegistrations() {
        LocalRegistration selector = LocalRegistration.builder()
                .path(RegistryNodeType.MASTER_COORDINATOR.getRegistryPath())
                .value("master:5678")
                .deleteOnDisconnect(true)
                .build();
        LocalRegistration master = LocalRegistration.builder()
                .path(RegistryNodeType.MASTER.getRegistryPath())
                .value("master:5678")
                .deleteOnDisconnect(true)
                .build();

        Collection<LocalRegistration> filtered =
                NacosRegistry.excludeHaSelectors(Arrays.asList(selector, null, master));

        assertEquals(1, filtered.size());
        assertTrue(filtered.contains(master));
        assertFalse(filtered.contains(selector));
    }
}
