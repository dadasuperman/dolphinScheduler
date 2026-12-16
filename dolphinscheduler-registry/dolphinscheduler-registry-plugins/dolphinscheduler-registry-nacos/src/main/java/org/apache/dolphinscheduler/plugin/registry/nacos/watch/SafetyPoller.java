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

import java.time.Duration;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

import lombok.extern.slf4j.Slf4j;

import com.google.common.util.concurrent.ThreadFactoryBuilder;

/**
 * Slow fallback poll against Naming when push events are missed.
 * Also warns when snapshot size grows past a threshold (persistent path accumulation).
 */
@Slf4j
public final class SafetyPoller implements AutoCloseable {

    private final ServiceEventHub serviceEventHub;
    private final Duration interval;
    private final int instanceCountWarnThreshold;
    private final ScheduledExecutorService scheduler;

    public SafetyPoller(ServiceEventHub serviceEventHub, Duration interval) {
        this(serviceEventHub, interval, 500);
    }

    public SafetyPoller(ServiceEventHub serviceEventHub, Duration interval, int instanceCountWarnThreshold) {
        this.serviceEventHub = serviceEventHub;
        this.interval = interval == null ? Duration.ofSeconds(30) : interval;
        this.instanceCountWarnThreshold = instanceCountWarnThreshold <= 0 ? 500 : instanceCountWarnThreshold;
        this.scheduler = Executors.newSingleThreadScheduledExecutor(
                new ThreadFactoryBuilder().setNameFormat("nacos-registry-safety-poll-%d").setDaemon(true).build());
    }

    public void start() {
        long intervalMs = Math.max(200L, interval.toMillis());
        scheduler.scheduleWithFixedDelay(() -> {
            try {
                Map<String, String> snap = serviceEventHub.refreshFromServer();
                int size = snap == null ? 0 : snap.size();
                if (size >= instanceCountWarnThreshold) {
                    log.warn(
                            "Nacos registry snapshot size={} >= warnThreshold={} "
                                    + "(persistent failover markers may be accumulating; check cleanup)",
                            size, instanceCountWarnThreshold);
                }
            } catch (Exception ex) {
                log.warn("Nacos registry safety poll failed: {}", ex.getMessage());
            }
        }, intervalMs, intervalMs, TimeUnit.MILLISECONDS);
    }

    @Override
    public void close() {
        scheduler.shutdownNow();
    }
}
