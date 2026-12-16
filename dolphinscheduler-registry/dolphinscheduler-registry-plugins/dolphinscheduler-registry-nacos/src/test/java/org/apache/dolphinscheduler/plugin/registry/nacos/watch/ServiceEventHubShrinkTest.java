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
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import org.apache.dolphinscheduler.plugin.registry.nacos.model.RegistryInstanceCodec;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;

import com.alibaba.nacos.api.naming.NamingService;
import com.alibaba.nacos.api.naming.pojo.Instance;

class ServiceEventHubShrinkTest {

    @Test
    void ignoreHalfDrop() {
        Map<String, String> previous = mapOf("a", "1", "b", "2", "c", "3", "d", "4");
        Map<String, String> next = mapOf("a", "1");
        assertTrue(ServiceEventHub.isSuspiciousShrink(previous, next));
    }

    @Test
    void allowSingleNodeLeave() {
        Map<String, String> previous = mapOf("a", "1", "b", "2", "c", "3");
        Map<String, String> next = mapOf("a", "1", "b", "2");
        assertFalse(ServiceEventHub.isSuspiciousShrink(previous, next));
    }

    @Test
    void allowGrowthAndEmptyPrevious() {
        assertFalse(ServiceEventHub.isSuspiciousShrink(mapOf(), mapOf("a", "1")));
        assertFalse(ServiceEventHub.isSuspiciousShrink(mapOf("a", "1"), mapOf("a", "1", "b", "2")));
    }

    @Test
    void toPathMapWarnsAndKeepsLastOnConflict() {
        Instance first = RegistryInstanceCodec.encode("/nodes/x", "old", "10.0.0.1", true, 10001);
        Instance second = RegistryInstanceCodec.encode("/nodes/x", "new", "10.0.0.2", true, 10002);
        Map<String, String> map = ServiceEventHub.toPathMap(Arrays.asList(first, second));
        assertEquals("new", map.get("/nodes/x"));
    }

    @Test
    void consecutiveGuardedSnapshotsEscapeAndAccept() throws Exception {
        NamingService naming = mock(NamingService.class);
        PathEventRouter router = new PathEventRouter();
        ServiceEventHub hub = new ServiceEventHub(naming, "svc", "DEFAULT_GROUP", router);

        List<Instance> full = Arrays.asList(
                RegistryInstanceCodec.encode("/a", "1", "10.0.0.1", true, 10001),
                RegistryInstanceCodec.encode("/b", "2", "10.0.0.1", true, 10002),
                RegistryInstanceCodec.encode("/c", "3", "10.0.0.1", true, 10003),
                RegistryInstanceCodec.encode("/d", "4", "10.0.0.1", true, 10004));
        // Same keys, different heartbeat JSON values each time — escape must ignore values.
        List<Instance> shrunk1 = Collections.singletonList(
                RegistryInstanceCodec.encode("/a", "hb-1", "10.0.0.1", true, 10001));
        List<Instance> shrunk2 = Collections.singletonList(
                RegistryInstanceCodec.encode("/a", "hb-2", "10.0.0.1", true, 10001));
        List<Instance> shrunk3 = Collections.singletonList(
                RegistryInstanceCodec.encode("/a", "hb-3", "10.0.0.1", true, 10001));

        when(naming.getAllInstances(anyString(), anyString(), anyBoolean()))
                .thenReturn(full)
                .thenReturn(shrunk1)
                .thenReturn(shrunk2)
                .thenReturn(shrunk3);

        hub.refreshFromServer();
        assertEquals(4, hub.currentSnapshot().size());

        // 1st–2nd same-key-set guarded views stay rejected (even though values differ)
        hub.refreshFromServer();
        assertEquals(4, hub.currentSnapshot().size());
        hub.refreshFromServer();
        assertEquals(4, hub.currentSnapshot().size());

        // 3rd same keySet → escape
        hub.refreshFromServer();
        assertEquals(1, hub.currentSnapshot().size());
        assertTrue(hub.currentSnapshot().containsKey("/a"));
        assertEquals("hb-3", hub.currentSnapshot().get("/a"));

        hub.close();
    }

    @Test
    void emptySnapshotEscapesAfterConsistentStreak() throws Exception {
        NamingService naming = mock(NamingService.class);
        PathEventRouter router = new PathEventRouter();
        ServiceEventHub hub = new ServiceEventHub(naming, "svc", "DEFAULT_GROUP", router);

        List<Instance> full = Collections.singletonList(
                RegistryInstanceCodec.encode("/a", "1", "10.0.0.1", true, 10001));
        when(naming.getAllInstances(anyString(), anyString(), anyBoolean()))
                .thenReturn(full)
                .thenReturn(Collections.emptyList())
                .thenReturn(Collections.emptyList())
                .thenReturn(Collections.emptyList());

        hub.refreshFromServer();
        assertEquals(1, hub.currentSnapshot().size());

        hub.refreshFromServer();
        assertEquals(1, hub.currentSnapshot().size());
        hub.refreshFromServer();
        assertEquals(1, hub.currentSnapshot().size());
        hub.refreshFromServer();
        assertTrue(hub.currentSnapshot().isEmpty());

        hub.close();
    }

    private static Map<String, String> mapOf(String... kv) {
        Map<String, String> map = new HashMap<>();
        for (int i = 0; i < kv.length; i += 2) {
            map.put(kv[i], kv[i + 1]);
        }
        return map;
    }
}
