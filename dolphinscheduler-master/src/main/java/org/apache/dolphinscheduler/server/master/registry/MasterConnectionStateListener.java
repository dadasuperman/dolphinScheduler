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

import org.apache.dolphinscheduler.common.lifecycle.ServerLifeCycleManager;
import org.apache.dolphinscheduler.registry.api.ConnectionListener;
import org.apache.dolphinscheduler.registry.api.ConnectionState;
import org.apache.dolphinscheduler.registry.api.RegistryClient;
import org.apache.dolphinscheduler.registry.api.RegistryConnectionProperties;
import org.apache.dolphinscheduler.server.master.engine.MasterCoordinator;
import org.apache.dolphinscheduler.server.master.engine.command.CommandEngine;

import lombok.extern.slf4j.Slf4j;

/**
 * On {@link ConnectionState#SUSPENDED}, demote {@link MasterCoordinator} so a standby can take over
 * before Nacos finishes evicting this node's ephemeral selector (avoids dual-ACTIVE).
 * On {@link ConnectionState#RECONNECTED}, asynchronously reclaim leadership (orphan-selector fix)
 * and resume command fetching.
 * On {@link ConnectionState#DISCONNECTED}, stop the process or, when
 * {@code registry.connection.disconnected-action=STANDBY}, demote and suspend command fetching
 * while running workflows keep draining.
 */
@Slf4j
public class MasterConnectionStateListener implements ConnectionListener {

    private final RegistryClient registryClient;
    private final MasterCoordinator masterCoordinator;
    private final CommandEngine commandEngine;
    private final RegistryConnectionProperties.DisconnectedAction disconnectedAction;

    public MasterConnectionStateListener(final RegistryClient registryClient) {
        this(registryClient, null, null, RegistryConnectionProperties.DisconnectedAction.STOP);
    }

    public MasterConnectionStateListener(final RegistryClient registryClient,
                                         final MasterCoordinator masterCoordinator) {
        this(registryClient, masterCoordinator, null, RegistryConnectionProperties.DisconnectedAction.STOP);
    }

    public MasterConnectionStateListener(final RegistryClient registryClient,
                                         final MasterCoordinator masterCoordinator,
                                         final CommandEngine commandEngine,
                                         final RegistryConnectionProperties.DisconnectedAction disconnectedAction) {
        this.registryClient = registryClient;
        this.masterCoordinator = masterCoordinator;
        this.commandEngine = commandEngine;
        this.disconnectedAction = disconnectedAction == null
                ? RegistryConnectionProperties.DisconnectedAction.STOP
                : disconnectedAction;
    }

    @Override
    public void onUpdate(ConnectionState state) {
        log.info("Master received a {} event from registry, the current server state is {}", state,
                ServerLifeCycleManager.getServerStatus());
        switch (state) {
            case CONNECTED:
                break;
            case SUSPENDED:
                demoteCoordinator();
                break;
            case RECONNECTED:
                log.warn("Master reconnect to registry, scheduling leadership reclaim");
                resumeFetching();
                reclaimCoordinator();
                break;
            case DISCONNECTED:
                demoteCoordinator();
                if (disconnectedAction == RegistryConnectionProperties.DisconnectedAction.STANDBY) {
                    suspendFetching();
                    log.error(
                            "Master disconnected from registry, staying in STANDBY: no new commands, running workflows continue");
                    break;
                }
                registryClient.getStoppable().stop("Master disconnected from registry, will stop myself");
                break;
            default:
                log.warn("Unknown connection state: {}", state);
        }
    }

    private void suspendFetching() {
        if (commandEngine == null) {
            return;
        }
        try {
            commandEngine.suspendFetching();
        } catch (Exception ex) {
            log.warn("Failed to suspend Master command fetching: {}", ex.getMessage());
        }
    }

    private void resumeFetching() {
        if (commandEngine == null) {
            return;
        }
        try {
            commandEngine.resumeFetching();
        } catch (Exception ex) {
            log.warn("Failed to resume Master command fetching: {}", ex.getMessage());
        }
    }

    private void demoteCoordinator() {
        if (masterCoordinator == null) {
            return;
        }
        try {
            masterCoordinator.demoteToStandBy();
        } catch (Exception ex) {
            log.warn("Failed to demote MasterCoordinator: {}", ex.getMessage());
        }
    }

    private void reclaimCoordinator() {
        if (masterCoordinator == null) {
            return;
        }
        try {
            masterCoordinator.tryReclaimLeadership();
        } catch (Exception ex) {
            log.warn("Failed to reclaim MasterCoordinator leadership: {}", ex.getMessage());
        }
    }
}
