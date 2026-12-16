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

package org.apache.dolphinscheduler.alert.registry;

import org.apache.dolphinscheduler.alert.service.AlertHAServer;
import org.apache.dolphinscheduler.common.IStoppable;
import org.apache.dolphinscheduler.common.lifecycle.ServerLifeCycleManager;
import org.apache.dolphinscheduler.registry.api.ConnectionListener;
import org.apache.dolphinscheduler.registry.api.ConnectionState;
import org.apache.dolphinscheduler.registry.api.RegistryClient;
import org.apache.dolphinscheduler.registry.api.RegistryConnectionProperties;

import lombok.extern.slf4j.Slf4j;

/**
 * Demote HA on SUSPENDED; async reclaim on RECONNECTED (orphan-selector fix);
 * stop process on DISCONNECTED, or when {@code registry.connection.disconnected-action=STANDBY}
 * only demote and keep the process running.
 */
@Slf4j
public class AlertConnectionStateListener implements ConnectionListener {

    private final RegistryClient registryClient;
    private final AlertHAServer alertHAServer;
    private final RegistryConnectionProperties.DisconnectedAction disconnectedAction;

    public AlertConnectionStateListener(final RegistryClient registryClient) {
        this(registryClient, null, RegistryConnectionProperties.DisconnectedAction.STOP);
    }

    public AlertConnectionStateListener(final RegistryClient registryClient, final AlertHAServer alertHAServer) {
        this(registryClient, alertHAServer, RegistryConnectionProperties.DisconnectedAction.STOP);
    }

    public AlertConnectionStateListener(final RegistryClient registryClient,
                                        final AlertHAServer alertHAServer,
                                        final RegistryConnectionProperties.DisconnectedAction disconnectedAction) {
        this.registryClient = registryClient;
        this.alertHAServer = alertHAServer;
        this.disconnectedAction = disconnectedAction == null
                ? RegistryConnectionProperties.DisconnectedAction.STOP
                : disconnectedAction;
    }

    @Override
    public void onUpdate(ConnectionState state) {
        log.info("Alert received a {} event from registry, the current server state is {}", state,
                ServerLifeCycleManager.getServerStatus());
        switch (state) {
            case CONNECTED:
                break;
            case RECONNECTED:
                log.warn("Alert reconnect to registry, scheduling leadership reclaim");
                reclaimHa();
                break;
            case SUSPENDED:
                demoteHa();
                break;
            case DISCONNECTED:
                demoteHa();
                if (disconnectedAction == RegistryConnectionProperties.DisconnectedAction.STANDBY) {
                    log.error("Alert disconnected from registry, staying in STANDBY");
                    break;
                }
                IStoppable stoppable = registryClient.getStoppable();
                if (stoppable != null) {
                    stoppable.stop("Alert disconnected from registry, will stop myself");
                } else {
                    log.error("Alert disconnected from registry but stoppable is not set");
                }
                break;
            default:
                log.warn("Unknown connection state: {}", state);
        }
    }

    private void demoteHa() {
        if (alertHAServer == null) {
            return;
        }
        try {
            alertHAServer.demoteToStandBy();
        } catch (Exception ex) {
            log.warn("Failed to demote AlertHAServer: {}", ex.getMessage());
        }
    }

    private void reclaimHa() {
        if (alertHAServer == null) {
            return;
        }
        try {
            alertHAServer.tryReclaimLeadership();
        } catch (Exception ex) {
            log.warn("Failed to reclaim AlertHAServer leadership: {}", ex.getMessage());
        }
    }
}
