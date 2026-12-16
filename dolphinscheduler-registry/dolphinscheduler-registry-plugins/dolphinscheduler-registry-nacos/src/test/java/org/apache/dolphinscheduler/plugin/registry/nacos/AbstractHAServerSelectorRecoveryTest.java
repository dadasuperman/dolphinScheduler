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

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import org.apache.dolphinscheduler.registry.api.Event;
import org.apache.dolphinscheduler.registry.api.Registry;
import org.apache.dolphinscheduler.registry.api.SubscribeListener;
import org.apache.dolphinscheduler.registry.api.enums.RegistryNodeType;
import org.apache.dolphinscheduler.registry.api.ha.AbstractHAServer;
import org.apache.dolphinscheduler.registry.api.ha.HAServer.ServerStatus;

import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

class AbstractHAServerSelectorRecoveryTest {

    @Test
    void selectorRemoveSelfTriggersAsyncReclaim() throws Exception {
        Registry registry = mock(Registry.class);
        String selectorPath = RegistryNodeType.MASTER_COORDINATOR.getRegistryPath();
        String identity = "master:5678";
        when(registry.acquireLock(selectorPath + "-lock")).thenReturn(true);
        when(registry.existsLive(selectorPath)).thenReturn(false);
        ArgumentCaptor<SubscribeListener> listenerCaptor = ArgumentCaptor.forClass(SubscribeListener.class);

        TestHAServer server = new TestHAServer(registry, selectorPath, identity);
        AtomicInteger activeTransitions = new AtomicInteger();
        server.addServerStatusChangeListener((origin, current) -> {
            if (current == ServerStatus.ACTIVE) {
                activeTransitions.incrementAndGet();
            }
        });
        try {
            server.start();
            verify(registry).subscribe(eq(selectorPath), listenerCaptor.capture());
            assertTrue(server.isActive());
            int before = activeTransitions.get();

            listenerCaptor.getValue().notify(Event.builder()
                    .watchedPath(selectorPath)
                    .eventPath(selectorPath)
                    .eventData(identity)
                    .type(Event.Type.REMOVE)
                    .build());

            long deadline = System.currentTimeMillis() + 3_000L;
            while (activeTransitions.get() <= before && System.currentTimeMillis() < deadline) {
                Thread.sleep(20L);
            }
            assertTrue(activeTransitions.get() > before);
            assertTrue(server.isActive());
        } finally {
            server.close();
        }
    }

    @Test
    void tolerantServerKeepsLeadershipWhenSelectorIsInvisible() throws Exception {
        Registry registry = mock(Registry.class);
        String selectorPath = RegistryNodeType.ALERT_HA_LEADER.getRegistryPath();
        String identity = "alert:50052";
        when(registry.acquireLock(selectorPath + "-lock")).thenReturn(true);
        when(registry.existsLive(selectorPath)).thenReturn(false);

        TolerantHAServer server = new TolerantHAServer(registry, selectorPath, identity);
        try {
            server.start();
            assertTrue(server.isActive());

            server.fence();

            assertTrue(server.isActive());
        } finally {
            server.close();
        }
    }

    @Test
    void tolerantServerDemotesWhenForeignHolderIsVisible() throws Exception {
        Registry registry = mock(Registry.class);
        String selectorPath = RegistryNodeType.ALERT_HA_LEADER.getRegistryPath();
        String identity = "alert:50052";
        when(registry.acquireLock(selectorPath + "-lock")).thenReturn(true);
        when(registry.existsLive(selectorPath)).thenReturn(false, true);
        when(registry.getLive(selectorPath)).thenReturn("alert-other:50052");

        TolerantHAServer server = new TolerantHAServer(registry, selectorPath, identity);
        try {
            server.start();
            assertTrue(server.isActive());

            server.fence();

            assertFalse(server.isActive());
        } finally {
            server.close();
        }
    }

    @Test
    void tolerantServerIgnoresSelfRemoveEvent() throws Exception {
        Registry registry = mock(Registry.class);
        String selectorPath = RegistryNodeType.ALERT_HA_LEADER.getRegistryPath();
        String identity = "alert:50052";
        when(registry.acquireLock(selectorPath + "-lock")).thenReturn(true);
        when(registry.existsLive(selectorPath)).thenReturn(false);
        ArgumentCaptor<SubscribeListener> listenerCaptor = ArgumentCaptor.forClass(SubscribeListener.class);

        TolerantHAServer server = new TolerantHAServer(registry, selectorPath, identity);
        try {
            server.start();
            verify(registry).subscribe(eq(selectorPath), listenerCaptor.capture());

            listenerCaptor.getValue().notify(Event.builder()
                    .watchedPath(selectorPath)
                    .eventPath(selectorPath)
                    .eventData(identity)
                    .type(Event.Type.REMOVE)
                    .build());

            assertTrue(server.isActive());
        } finally {
            server.close();
        }
    }

    @Test
    void strictServerDemotesWhenSelectorIsInvisible() throws Exception {
        Registry registry = mock(Registry.class);
        String selectorPath = RegistryNodeType.MASTER_COORDINATOR.getRegistryPath();
        String identity = "master:5678";
        when(registry.acquireLock(selectorPath + "-lock")).thenReturn(true);
        when(registry.existsLive(selectorPath)).thenReturn(false);

        TestHAServer server = new TestHAServer(registry, selectorPath, identity);
        AtomicInteger standByTransitions = new AtomicInteger();
        server.addServerStatusChangeListener((origin, current) -> {
            if (current == ServerStatus.STAND_BY) {
                standByTransitions.incrementAndGet();
            }
        });
        try {
            server.start();
            assertTrue(server.isActive());

            server.fence();

            assertTrue(standByTransitions.get() > 0);
        } finally {
            server.close();
        }
    }

    private static final class TestHAServer extends AbstractHAServer {

        TestHAServer(Registry registry, String selectorPath, String serverIdentify) {
            super(registry, selectorPath, serverIdentify);
        }

        void fence() {
            fenceActiveLeadership();
        }
    }

    private static final class TolerantHAServer extends AbstractHAServer {

        TolerantHAServer(Registry registry, String selectorPath, String serverIdentify) {
            super(registry, selectorPath, serverIdentify);
        }

        @Override
        protected boolean tolerateInvisibleSelector() {
            return true;
        }

        void fence() {
            fenceActiveLeadership();
        }
    }
}
