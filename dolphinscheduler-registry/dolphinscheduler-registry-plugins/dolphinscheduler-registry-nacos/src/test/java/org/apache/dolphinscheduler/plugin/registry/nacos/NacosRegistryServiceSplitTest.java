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
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import org.apache.dolphinscheduler.plugin.registry.jdbc.server.JdbcRegistryLockManager;
import org.apache.dolphinscheduler.plugin.registry.nacos.model.RegistryInstanceCodec;
import org.apache.dolphinscheduler.plugin.registry.nacos.persistent.PersistentRegistryStore;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import com.alibaba.nacos.api.naming.NamingService;
import com.alibaba.nacos.api.naming.listener.EventListener;
import com.alibaba.nacos.api.naming.pojo.Instance;

class NacosRegistryServiceSplitTest {

    private static final String EPHEMERAL_SERVICE = "ds-reg";
    private static final String GROUP = "DS_GROUP";

    @Test
    void putRoutesPersistentToStoreAndEphemeralToNacos() throws Exception {
        NacosRegistryProperties properties = properties();
        NamingService naming = mock(NamingService.class);
        when(naming.getAllInstances(anyString(), anyString(), anyBoolean()))
                .thenReturn(Collections.emptyList());
        InMemoryPersistentStore store = new InMemoryPersistentStore();
        NacosRegistry registry = new NacosRegistry(properties, naming, mock(JdbcRegistryLockManager.class),
                null, null, store);

        registry.put("/nodes/master", "", false);
        registry.put("/nodes/master/127.0.0.1:5678", "heartbeat", true);

        assertTrue(store.exists("/nodes/master"));
        assertEquals("", store.get("/nodes/master"));
        verify(naming, never()).registerInstance(anyString(), anyString(), any(Instance.class));
        verify(naming).batchRegisterInstance(eq(EPHEMERAL_SERVICE), eq(GROUP),
                org.mockito.ArgumentMatchers.argThat(instances -> instances.size() == 1
                        && instances.get(0).isEphemeral()
                        && "/nodes/master/127.0.0.1:5678".equals(RegistryInstanceCodec.pathOf(instances.get(0)))));
    }

    @Test
    void ephemeralPutsKeepAllLocalPathsInSingleBatch() throws Exception {
        NacosRegistryProperties properties = properties();
        NamingService naming = mock(NamingService.class);
        when(naming.getAllInstances(anyString(), anyString(), anyBoolean()))
                .thenReturn(Collections.emptyList());
        NacosRegistry registry = new NacosRegistry(properties, naming, mock(JdbcRegistryLockManager.class),
                null, null, new InMemoryPersistentStore());

        registry.put("/nodes/master/127.0.0.1:5678", "heartbeat", true);
        registry.put("/nodes/master-coordinator", "127.0.0.1:5678", true);

        verify(naming).batchRegisterInstance(eq(EPHEMERAL_SERVICE), eq(GROUP),
                org.mockito.ArgumentMatchers.argThat(instances -> instances.size() == 2
                        && instances.stream().allMatch(Instance::isEphemeral)
                        && instances.stream()
                                .anyMatch(instance -> "/nodes/master/127.0.0.1:5678"
                                        .equals(RegistryInstanceCodec.pathOf(instance)))
                        && instances.stream().anyMatch(instance -> "/nodes/master-coordinator"
                                .equals(RegistryInstanceCodec.pathOf(instance)))));
        verify(naming, never()).registerInstance(eq(EPHEMERAL_SERVICE), eq(GROUP), any(Instance.class));
    }

    @Test
    void concurrentEphemeralPutsDoNotDropSelectorFromStaleLiveSnapshot() throws Exception {
        NacosRegistryProperties properties = properties();
        NamingService naming = mock(NamingService.class);
        List<Instance> live = new ArrayList<>();
        AtomicInteger listCalls = new AtomicInteger();
        CountDownLatch firstSnapshotCaptured = new CountDownLatch(1);
        CountDownLatch secondSnapshotCaptured = new CountDownLatch(1);
        CountDownLatch releaseFirstSnapshot = new CountDownLatch(1);

        when(naming.getAllInstances(anyString(), anyString(), anyBoolean())).thenAnswer(invocation -> {
            List<Instance> snapshot = new ArrayList<>(live);
            int call = listCalls.incrementAndGet();
            if (call == 1) {
                firstSnapshotCaptured.countDown();
                assertTrue(releaseFirstSnapshot.await(5, TimeUnit.SECONDS));
            } else if (call == 2) {
                secondSnapshotCaptured.countDown();
            }
            return snapshot;
        });
        doAnswer(invocation -> {
            List<Instance> batch = invocation.getArgument(2);
            synchronized (live) {
                live.clear();
                live.addAll(batch);
            }
            return null;
        }).when(naming).batchRegisterInstance(anyString(), anyString(), anyList());

        NacosRegistry registry = new NacosRegistry(properties, naming, mock(JdbcRegistryLockManager.class),
                null, null, new InMemoryPersistentStore());
        ExecutorService executor = Executors.newFixedThreadPool(2);
        try {
            Future<?> heartbeatPut = executor.submit(
                    () -> registry.put("/nodes/alert-server/127.0.0.1:50052", "heartbeat", true));
            assertTrue(firstSnapshotCaptured.await(5, TimeUnit.SECONDS));
            Future<?> selectorPut = executor.submit(
                    () -> registry.put("/nodes/alert-server-ha-leader", "127.0.0.1:50052", true));
            secondSnapshotCaptured.await(200, TimeUnit.MILLISECONDS);
            releaseFirstSnapshot.countDown();
            heartbeatPut.get(5, TimeUnit.SECONDS);
            selectorPut.get(5, TimeUnit.SECONDS);

            Set<String> livePaths = new HashSet<>();
            synchronized (live) {
                for (Instance instance : live) {
                    livePaths.add(RegistryInstanceCodec.pathOf(instance));
                }
            }
            assertTrue(livePaths.contains("/nodes/alert-server/127.0.0.1:50052"));
            assertTrue(livePaths.contains("/nodes/alert-server-ha-leader"));
        } finally {
            releaseFirstSnapshot.countDown();
            executor.shutdownNow();
        }
    }

    @Test
    void invisibleSelectorStaysRegisteredInNextBatch() throws Exception {
        NacosRegistryProperties properties = properties();
        NamingService naming = mock(NamingService.class);
        when(naming.getAllInstances(anyString(), anyString(), anyBoolean()))
                .thenReturn(Collections.emptyList());
        NacosRegistry registry = new NacosRegistry(properties, naming, mock(JdbcRegistryLockManager.class),
                null, null, new InMemoryPersistentStore());

        registry.put("/nodes/alert-server-ha-leader", "127.0.0.1:50052", true);
        registry.put("/nodes/alert-server/127.0.0.1:50052", "heartbeat", true);

        ArgumentCaptor<List<Instance>> batchCaptor = ArgumentCaptor.forClass(List.class);
        verify(naming, times(2)).batchRegisterInstance(eq(EPHEMERAL_SERVICE), eq(GROUP), batchCaptor.capture());
        List<Instance> lastBatch = batchCaptor.getValue();
        assertTrue(lastBatch.stream()
                .anyMatch(instance -> "/nodes/alert-server-ha-leader"
                        .equals(RegistryInstanceCodec.pathOf(instance))));
        assertTrue(lastBatch.stream()
                .anyMatch(instance -> "/nodes/alert-server/127.0.0.1:50052"
                        .equals(RegistryInstanceCodec.pathOf(instance))));
    }

    @Test
    void foreignSelectorHolderCausesLocalSelectorToBeDropped() throws Exception {
        NacosRegistryProperties properties = properties();
        NamingService naming = mock(NamingService.class);
        Instance foreign = RegistryInstanceCodec.encode("/nodes/alert-server-ha-leader", "10.0.0.9:50052",
                "10.0.0.9", true, 30001);
        when(naming.getAllInstances(anyString(), anyString(), anyBoolean()))
                .thenReturn(Collections.singletonList(foreign));
        NacosRegistry registry = new NacosRegistry(properties, naming, mock(JdbcRegistryLockManager.class),
                null, null, new InMemoryPersistentStore());

        registry.put("/nodes/alert-server-ha-leader", "127.0.0.1:50052", true);
        registry.put("/nodes/alert-server/127.0.0.1:50052", "heartbeat", true);

        ArgumentCaptor<List<Instance>> batchCaptor = ArgumentCaptor.forClass(List.class);
        verify(naming, times(2)).batchRegisterInstance(eq(EPHEMERAL_SERVICE), eq(GROUP), batchCaptor.capture());
        List<Instance> lastBatch = batchCaptor.getValue();
        assertFalse(lastBatch.stream()
                .anyMatch(instance -> "/nodes/alert-server-ha-leader"
                        .equals(RegistryInstanceCodec.pathOf(instance))));
    }

    @Test
    void startSubscribesOnlyEphemeralServiceAndMergesPersistentStore() throws Exception {
        NacosRegistryProperties properties = properties();
        NamingService naming = mock(NamingService.class);
        when(naming.getServerStatus()).thenReturn("UP");
        Instance ephemeral = RegistryInstanceCodec.encode("/nodes/master/127.0.0.1:5678", "heartbeat",
                "127.0.0.1", true, 10001);
        when(naming.getAllInstances(eq(EPHEMERAL_SERVICE), eq(GROUP), anyBoolean()))
                .thenReturn(Collections.singletonList(ephemeral));
        InMemoryPersistentStore store = new InMemoryPersistentStore();
        store.put("/nodes/master", "");
        store.put("/nodes/failover-finish-nodes/old", "1");

        NacosRegistry registry = new NacosRegistry(properties, naming, mock(JdbcRegistryLockManager.class),
                null, null, store);
        try {
            registry.start();

            verify(naming).subscribe(eq(EPHEMERAL_SERVICE), eq(GROUP), any(EventListener.class));
            assertEquals("heartbeat", registry.get("/nodes/master/127.0.0.1:5678"));
            assertTrue(registry.exists("/nodes/master"));
            assertEquals("1", registry.get("/nodes/failover-finish-nodes/old"));
        } finally {
            registry.close();
        }
    }

    @Test
    void liveReadsFallbackToPersistentStore() throws Exception {
        NacosRegistryProperties properties = properties();
        NamingService naming = mock(NamingService.class);
        when(naming.getAllInstances(eq(EPHEMERAL_SERVICE), eq(GROUP), anyBoolean()))
                .thenReturn(Collections.emptyList());
        InMemoryPersistentStore store = new InMemoryPersistentStore();
        store.put("/nodes/failover-finish-nodes/old", "1");
        NacosRegistry registry = new NacosRegistry(properties, naming, mock(JdbcRegistryLockManager.class),
                null, null, store);

        assertTrue(registry.existsLive("/nodes/failover-finish-nodes/old"));
        assertEquals("1", registry.getLive("/nodes/failover-finish-nodes/old"));
    }

    @Test
    void deleteRemovesPersistentStoreAndEphemeralInstance() throws Exception {
        NacosRegistryProperties properties = properties();
        NamingService naming = mock(NamingService.class);
        when(naming.getAllInstances(anyString(), anyString(), anyBoolean()))
                .thenReturn(Collections.emptyList());
        InMemoryPersistentStore store = new InMemoryPersistentStore();
        store.put("/nodes/failover-finish-nodes/old", "1");
        NacosRegistry registry = new NacosRegistry(properties, naming, mock(JdbcRegistryLockManager.class),
                null, null, store);

        registry.put("/nodes/master/127.0.0.1:5678", "heartbeat", true);
        registry.delete("/nodes/failover-finish-nodes/old");
        registry.delete("/nodes/master/127.0.0.1:5678");

        assertFalse(store.exists("/nodes/failover-finish-nodes/old"));
        verify(naming).batchDeregisterInstance(eq(EPHEMERAL_SERVICE), eq(GROUP),
                org.mockito.ArgumentMatchers.argThat(instances -> instances.size() == 1
                        && "/nodes/master/127.0.0.1:5678".equals(RegistryInstanceCodec.pathOf(instances.get(0)))));
    }

    private static NacosRegistryProperties properties() {
        NacosRegistryProperties properties = new NacosRegistryProperties();
        properties.getNacos().setNamingServiceName(EPHEMERAL_SERVICE);
        properties.getNacos().setGroup(GROUP);
        return properties;
    }

    private static final class InMemoryPersistentStore implements PersistentRegistryStore {

        private final Map<String, String> data = new HashMap<>();

        @Override
        public void put(String path, String value) {
            data.put(path, value == null ? "" : value);
        }

        @Override
        public String get(String path) {
            return data.get(path);
        }

        @Override
        public boolean exists(String path) {
            return data.containsKey(path);
        }

        @Override
        public Map<String, String> loadAll() {
            return new HashMap<>(data);
        }

        @Override
        public boolean delete(String path) {
            return data.remove(path) != null;
        }
    }
}
