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

package org.apache.dolphinscheduler.server.worker.registry;

import org.apache.dolphinscheduler.common.lifecycle.ServerLifeCycleManager;
import org.apache.dolphinscheduler.registry.api.ConnectionListener;
import org.apache.dolphinscheduler.registry.api.ConnectionState;
import org.apache.dolphinscheduler.registry.api.RegistryClient;

import lombok.extern.slf4j.Slf4j;

/**
 * Worker keeps running through registry outages: local task execution and cached cluster view
 * must continue. Do not call {@code stoppable.stop()} on SUSPENDED/DISCONNECTED/RECONNECTED.
 */
@Slf4j
public class WorkerConnectionStateListener implements ConnectionListener {

    @SuppressWarnings("unused") // retained for Spring wiring / future reconnect hooks
    private final RegistryClient registryClient;

    public WorkerConnectionStateListener(final RegistryClient registryClient) {
        this.registryClient = registryClient;
    }

    @Override
    public void onUpdate(ConnectionState state) {
        log.info("Worker received a {} event from registry, the current server state is {}", state,
                ServerLifeCycleManager.getServerStatus());
        switch (state) {
            case CONNECTED:
                break;
            case SUSPENDED:
                log.warn("Worker registry suspended; continuing with local cache (not stopping)");
                break;
            case RECONNECTED:
                log.warn("Worker reconnect to registry");
                break;
            case DISCONNECTED:
                // Keep process alive: Nacos unreachable / rolling restart must not interrupt running tasks.
                log.error("Worker registry disconnected; continuing with local cache (not stopping)");
                break;
            default:
                log.warn("Unknown connection state: {}", state);
        }
    }
}
