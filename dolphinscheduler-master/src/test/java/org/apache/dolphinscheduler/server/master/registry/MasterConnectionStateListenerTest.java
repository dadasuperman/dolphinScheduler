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

package org.apache.dolphinscheduler.server.master.registry;

import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import org.apache.dolphinscheduler.common.IStoppable;
import org.apache.dolphinscheduler.registry.api.ConnectionState;
import org.apache.dolphinscheduler.registry.api.RegistryClient;
import org.apache.dolphinscheduler.registry.api.RegistryConnectionProperties;
import org.apache.dolphinscheduler.server.master.engine.MasterCoordinator;
import org.apache.dolphinscheduler.server.master.engine.command.CommandEngine;

import org.junit.jupiter.api.Test;

class MasterConnectionStateListenerTest {

    @Test
    void stopActionStopsProcessOnDisconnected() {
        RegistryClient registryClient = mock(RegistryClient.class);
        IStoppable stoppable = mock(IStoppable.class);
        when(registryClient.getStoppable()).thenReturn(stoppable);
        MasterCoordinator coordinator = mock(MasterCoordinator.class);
        CommandEngine commandEngine = mock(CommandEngine.class);

        new MasterConnectionStateListener(registryClient, coordinator, commandEngine,
                RegistryConnectionProperties.DisconnectedAction.STOP)
                        .onUpdate(ConnectionState.DISCONNECTED);

        verify(coordinator).demoteToStandBy();
        verify(stoppable).stop(anyString());
        verify(commandEngine, never()).suspendFetching();
    }

    @Test
    void standbyActionSuspendsFetchingWithoutStopping() {
        RegistryClient registryClient = mock(RegistryClient.class);
        MasterCoordinator coordinator = mock(MasterCoordinator.class);
        CommandEngine commandEngine = mock(CommandEngine.class);

        new MasterConnectionStateListener(registryClient, coordinator, commandEngine,
                RegistryConnectionProperties.DisconnectedAction.STANDBY)
                        .onUpdate(ConnectionState.DISCONNECTED);

        verify(coordinator).demoteToStandBy();
        verify(commandEngine).suspendFetching();
        verify(registryClient, never()).getStoppable();
    }

    @Test
    void reconnectedResumesFetchingAndReclaimsLeadership() {
        RegistryClient registryClient = mock(RegistryClient.class);
        MasterCoordinator coordinator = mock(MasterCoordinator.class);
        CommandEngine commandEngine = mock(CommandEngine.class);

        new MasterConnectionStateListener(registryClient, coordinator, commandEngine,
                RegistryConnectionProperties.DisconnectedAction.STANDBY)
                        .onUpdate(ConnectionState.RECONNECTED);

        verify(commandEngine).resumeFetching();
        verify(coordinator).tryReclaimLeadership();
    }
}
