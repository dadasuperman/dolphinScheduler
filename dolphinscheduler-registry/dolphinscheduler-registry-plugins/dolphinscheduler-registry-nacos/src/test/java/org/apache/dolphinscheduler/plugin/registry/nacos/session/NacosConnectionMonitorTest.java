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

package org.apache.dolphinscheduler.plugin.registry.nacos.session;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import org.apache.dolphinscheduler.plugin.registry.nacos.model.LocalRegistration;
import org.apache.dolphinscheduler.plugin.registry.nacos.model.RegistryInstanceCodec;
import org.apache.dolphinscheduler.registry.api.ConnectionState;

import java.lang.reflect.Method;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.Test;

import com.alibaba.nacos.api.naming.NamingService;
import com.alibaba.nacos.api.naming.pojo.Instance;

class NacosConnectionMonitorTest {

    @Test
    void briefOutageEmitsSuspendedThenReconnect() throws Exception {
        NamingService naming = mock(NamingService.class);
        // 1 UP (CONNECTED) + 3 DOWN (need SUSPEND_FAIL_CONFIRMATIONS) + 1 UP (RECONNECTED)
        when(naming.getServerStatus()).thenReturn("UP", "DOWN", "DOWN", "DOWN", "UP");

        List<ConnectionState> events = new ArrayList<>();
        AtomicReference<ConnectionState> reconnectedHook = new AtomicReference<>();
        NacosConnectionMonitor monitor = new NacosConnectionMonitor(naming, Duration.ofDays(1),
                Duration.ofSeconds(30), reconnectedHook::set);
        monitor.addConnectionListener(events::add);

        invokeTick(monitor); // CONNECTED
        invokeTick(monitor); // down confirm 1 — stay CONNECTED
        invokeTick(monitor); // down confirm 2 — stay CONNECTED
        invokeTick(monitor); // down confirm 3 — SUSPENDED
        invokeTick(monitor); // RECONNECTED

        assertEquals(ConnectionState.CONNECTED, events.get(0));
        assertEquals(ConnectionState.SUSPENDED, events.get(1));
        assertEquals(ConnectionState.RECONNECTED, events.get(2));
        assertEquals(ConnectionState.RECONNECTED, reconnectedHook.get());
        assertTrue(monitor.isConnected());
        monitor.close();
    }

    @Test
    void singleProbeFailureDoesNotSuspend() throws Exception {
        NamingService naming = mock(NamingService.class);
        when(naming.getServerStatus()).thenReturn("UP", "DOWN", "UP");

        List<ConnectionState> events = new ArrayList<>();
        NacosConnectionMonitor monitor = new NacosConnectionMonitor(naming, Duration.ofDays(1),
                Duration.ofSeconds(30), state -> {
                });
        monitor.addConnectionListener(events::add);

        invokeTick(monitor); // CONNECTED
        invokeTick(monitor); // single down — no SUSPENDED
        invokeTick(monitor); // UP again — still CONNECTED (no RECONNECTED)

        assertEquals(1, events.size());
        assertEquals(ConnectionState.CONNECTED, events.get(0));
        assertTrue(monitor.isConnected());
        monitor.close();
    }

    @Test
    void prolongedSuspendBecomesDisconnected() throws Exception {
        NamingService naming = mock(NamingService.class);
        when(naming.getServerStatus()).thenReturn("UP", "DOWN", "DOWN", "DOWN", "DOWN");

        List<ConnectionState> events = new ArrayList<>();
        NacosConnectionMonitor monitor = new NacosConnectionMonitor(naming, Duration.ofDays(1),
                Duration.ofMillis(1), state -> {
                });
        monitor.addConnectionListener(events::add);

        invokeTick(monitor); // CONNECTED
        invokeTick(monitor); // confirm 1
        invokeTick(monitor); // confirm 2
        invokeTick(monitor); // SUSPENDED
        Thread.sleep(5);
        invokeTick(monitor); // DISCONNECTED

        assertEquals(ConnectionState.CONNECTED, events.get(0));
        assertEquals(ConnectionState.SUSPENDED, events.get(1));
        assertEquals(ConnectionState.DISCONNECTED, events.get(2));
        monitor.close();
    }

    @Test
    void ephemeralLostRequiresThreeFreshConfirms() throws Exception {
        NamingService naming = mock(NamingService.class);
        when(naming.getServerStatus()).thenReturn("UP");
        Instance present = RegistryInstanceCodec.encode("/nodes/master/a", "v", "10.0.0.1", true, 10001);
        // tick1 present; each miss check costs 2 fetches; confirm 1/2 re-register, confirm 3 declares lost.
        when(naming.getAllInstances(anyString(), anyString(), anyBoolean()))
                .thenReturn(Collections.singletonList(present))
                .thenReturn(Collections.emptyList())
                .thenReturn(Collections.emptyList())
                .thenReturn(Collections.emptyList())
                .thenReturn(Collections.emptyList());

        LocalRegistration local = LocalRegistration.builder()
                .path("/nodes/master/a")
                .value("v")
                .deleteOnDisconnect(true)
                .ip("10.0.0.1")
                .port(10001)
                .instanceId("id")
                .build();

        AtomicInteger reRegisterTimes = new AtomicInteger();
        List<ConnectionState> events = new ArrayList<>();
        NacosConnectionMonitor monitor = new NacosConnectionMonitor(
                naming, "svc", "DEFAULT_GROUP", Duration.ofDays(1), Duration.ofSeconds(60),
                state -> {
                },
                () -> Collections.singletonList(local),
                reRegisterTimes::incrementAndGet);
        monitor.addConnectionListener(events::add);

        invokeTick(monitor); // tick=1 CONNECTED (present)
        assertEquals(ConnectionState.CONNECTED, events.get(0));
        assertEquals(1, events.size());

        monitor.invalidateListing();
        invokeTick(monitor); // tick=2, streak=1 → re-register, stay CONNECTED
        assertEquals(1, events.size());
        assertEquals(1, reRegisterTimes.get());

        invokeTick(monitor); // tick=3, streak=2 → re-register, stay CONNECTED
        assertEquals(1, events.size());
        assertEquals(2, reRegisterTimes.get());

        invokeTick(monitor); // tick=4, streak=3 → DISCONNECTED
        assertEquals(2, events.size());
        assertEquals(ConnectionState.DISCONNECTED, events.get(1));
        monitor.close();
    }

    @Test
    void ephemeralRecoveredAfterReRegisterStaysConnected() throws Exception {
        NamingService naming = mock(NamingService.class);
        when(naming.getServerStatus()).thenReturn("UP");
        Instance present = RegistryInstanceCodec.encode("/nodes/master/a", "v", "10.0.0.1", true, 10001);
        // tick1 present; tick2 miss+re-register; tick3 present again.
        when(naming.getAllInstances(anyString(), anyString(), anyBoolean()))
                .thenReturn(Collections.singletonList(present))
                .thenReturn(Collections.emptyList())
                .thenReturn(Collections.emptyList())
                .thenReturn(Collections.singletonList(present));

        LocalRegistration local = LocalRegistration.builder()
                .path("/nodes/master/a")
                .value("v")
                .deleteOnDisconnect(true)
                .ip("10.0.0.1")
                .port(10001)
                .instanceId("id")
                .build();

        AtomicInteger reRegisterTimes = new AtomicInteger();
        List<ConnectionState> events = new ArrayList<>();
        NacosConnectionMonitor monitor = new NacosConnectionMonitor(
                naming, "svc", "DEFAULT_GROUP", Duration.ofDays(1), Duration.ofSeconds(60),
                state -> {
                },
                () -> Collections.singletonList(local),
                reRegisterTimes::incrementAndGet);
        monitor.addConnectionListener(events::add);

        invokeTick(monitor); // CONNECTED
        monitor.invalidateListing();
        invokeTick(monitor); // miss → re-register
        assertEquals(1, reRegisterTimes.get());

        invokeTick(monitor); // re-registered instance visible again
        assertEquals(1, events.size());
        assertEquals(ConnectionState.CONNECTED, events.get(0));
        assertTrue(monitor.isConnected());
        monitor.close();
    }

    @Test
    void invalidateListingAvoidsFalsePositiveAfterPut() throws Exception {
        NamingService naming = mock(NamingService.class);
        when(naming.getServerStatus()).thenReturn("UP");
        Instance neu = RegistryInstanceCodec.encode("/nodes/master/a", "v", "10.0.0.1", true, 10001);
        // First tick: empty list (before register). After invalidate + tick: instance present.
        when(naming.getAllInstances(anyString(), anyString(), anyBoolean()))
                .thenReturn(Collections.emptyList())
                .thenReturn(Collections.singletonList(neu));

        List<LocalRegistration> locals = new ArrayList<>();
        List<ConnectionState> events = new ArrayList<>();
        NacosConnectionMonitor monitor = new NacosConnectionMonitor(
                naming, "svc", "DEFAULT_GROUP", Duration.ofDays(1), Duration.ofSeconds(60),
                state -> {
                },
                () -> locals);
        monitor.addConnectionListener(events::add);

        invokeTick(monitor); // CONNECTED, empty locals → no eviction
        assertEquals(ConnectionState.CONNECTED, events.get(0));

        // Simulate put: local table updated, then invalidate (as NacosRegistry does).
        locals.add(LocalRegistration.builder()
                .path("/nodes/master/a")
                .value("v")
                .deleteOnDisconnect(true)
                .ip("10.0.0.1")
                .port(10001)
                .instanceId("id")
                .build());
        monitor.invalidateListing();
        invokeTick(monitor); // must fresh-list; finds instance → stay CONNECTED

        assertEquals(1, events.size());
        assertEquals(ConnectionState.CONNECTED, events.get(0));
        verify(naming, times(2)).getAllInstances(anyString(), anyString(), anyBoolean());
        monitor.close();
    }

    private static void invokeTick(NacosConnectionMonitor monitor) throws Exception {
        Method tick = NacosConnectionMonitor.class.getDeclaredMethod("tick");
        tick.setAccessible(true);
        tick.invoke(monitor);
    }
}
