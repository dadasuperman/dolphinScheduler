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

package org.apache.dolphinscheduler.plugin.registry.nacos.watch;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import org.apache.dolphinscheduler.plugin.registry.nacos.model.RegistryInstanceCodec;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

import org.junit.jupiter.api.Test;

import com.alibaba.nacos.api.naming.NamingService;
import com.alibaba.nacos.api.naming.pojo.Instance;

class ServiceEventHubSplitTest {

    @Test
    void refreshMergesAugmentedPersistentSnapshot() throws Exception {
        NamingService naming = mock(NamingService.class);
        Instance ephemeral = RegistryInstanceCodec.encode("/nodes/master/127.0.0.1:5678", "heartbeat",
                "127.0.0.1", true, 10001);
        when(naming.getAllInstances(eq("ephemeral"), eq("GROUP"), anyBoolean()))
                .thenReturn(Collections.singletonList(ephemeral));
        Map<String, String> persistent = new HashMap<>();
        persistent.put("/nodes/master", "");
        persistent.put("/nodes/failover-finish-nodes/old", "1");
        persistent.put("/nodes/master/127.0.0.1:5678", "db-heartbeat");
        ServiceEventHub hub = new ServiceEventHub(naming, "ephemeral", "GROUP",
                new PathEventRouter(), snapshot -> persistent.forEach(snapshot::putIfAbsent));

        Map<String, String> snapshot = hub.refreshFromServer();

        assertEquals(3, snapshot.size());
        assertEquals("heartbeat", snapshot.get("/nodes/master/127.0.0.1:5678"));
        assertTrue(snapshot.containsKey("/nodes/master"));
        assertEquals("1", snapshot.get("/nodes/failover-finish-nodes/old"));
        hub.close();
    }
}
