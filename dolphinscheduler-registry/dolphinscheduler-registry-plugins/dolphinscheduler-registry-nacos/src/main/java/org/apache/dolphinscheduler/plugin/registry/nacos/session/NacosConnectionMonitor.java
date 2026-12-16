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

import org.apache.dolphinscheduler.plugin.registry.nacos.model.LocalRegistration;
import org.apache.dolphinscheduler.plugin.registry.nacos.model.RegistryInstanceCodec;
import org.apache.dolphinscheduler.registry.api.ConnectionListener;
import org.apache.dolphinscheduler.registry.api.ConnectionState;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;
import java.util.function.Supplier;

import lombok.extern.slf4j.Slf4j;

import com.alibaba.nacos.api.naming.NamingService;
import com.alibaba.nacos.api.naming.pojo.Instance;
import com.google.common.util.concurrent.ThreadFactoryBuilder;

/**
 * Polls Nacos liveness and maps transitions to {@link ConnectionState}.
 * <p>
 * Ephemeral-eviction detection never trusts a stale list cache: a suspect miss always
 * forces a fresh {@code getAllInstances}, and eviction requires
 * {@link #EPHEMERAL_MISSING_CONFIRMATIONS} consecutive confirms; each unconfirmed miss
 * re-registers local ephemerals through the supplied callback before giving up.
 * Callers must {@link #invalidateListing()} after local put/delete so the next tick lists again.
 */
@Slf4j
public final class NacosConnectionMonitor implements AutoCloseable {

    private static final String STATUS_UP = "UP";

    /**
     * With default {@code connectionCheckInterval=2s}, 3 ticks ≈ 6s list cadence (was 10×2s=20s).
     */
    static final int LIST_PROBE_EVERY_TICKS = 3;

    /** Consecutive fresh-list misses required before treating local ephemeral as evicted. */
    static final int EPHEMERAL_MISSING_CONFIRMATIONS = 3;

    /**
     * Consecutive down probes before entering {@link ConnectionState#SUSPENDED}.
     * With default {@code connectionCheckInterval=2s}, 3 confirms ≈ 6s — filters single-tick jitter.
     */
    static final int SUSPEND_FAIL_CONFIRMATIONS = 3;

    private static final Duration DEFAULT_SUSPEND_TIMEOUT = Duration.ofSeconds(120);

    private final NamingService namingService;
    private final String serviceName;
    private final String group;
    private final Duration checkInterval;
    private final Duration suspendTimeout;
    private final Consumer<ConnectionState> onReconnected;
    private final Supplier<Collection<LocalRegistration>> localRegistrations;
    private final Runnable onEphemeralMissing;
    private final List<ConnectionListener> connectionListeners = Collections.synchronizedList(new ArrayList<>());
    private final ScheduledExecutorService scheduler;

    private volatile ConnectionState connectionState;
    private volatile long suspendedSinceMs;
    private volatile boolean started;
    private volatile int tickCount;
    private volatile List<Instance> lastListedInstances = Collections.emptyList();
    private final AtomicBoolean listingInvalidated = new AtomicBoolean(false);
    private int ephemeralMissingStreak;
    private int probeDownStreak;

    public NacosConnectionMonitor(NamingService namingService,
                                  Duration checkInterval,
                                  Consumer<ConnectionState> onReconnected) {
        this(namingService, null, null, checkInterval, DEFAULT_SUSPEND_TIMEOUT, onReconnected, null);
    }

    public NacosConnectionMonitor(NamingService namingService,
                                  Duration checkInterval,
                                  Duration suspendTimeout,
                                  Consumer<ConnectionState> onReconnected) {
        this(namingService, null, null, checkInterval, suspendTimeout, onReconnected, null);
    }

    public NacosConnectionMonitor(NamingService namingService,
                                  String serviceName,
                                  String group,
                                  Duration checkInterval,
                                  Duration suspendTimeout,
                                  Consumer<ConnectionState> onReconnected) {
        this(namingService, serviceName, group, checkInterval, suspendTimeout, onReconnected, null);
    }

    public NacosConnectionMonitor(NamingService namingService,
                                  String serviceName,
                                  String group,
                                  Duration checkInterval,
                                  Duration suspendTimeout,
                                  Consumer<ConnectionState> onReconnected,
                                  Supplier<Collection<LocalRegistration>> localRegistrations) {
        this(namingService, serviceName, group, checkInterval, suspendTimeout, onReconnected, localRegistrations,
                null);
    }

    public NacosConnectionMonitor(NamingService namingService,
                                  String serviceName,
                                  String group,
                                  Duration checkInterval,
                                  Duration suspendTimeout,
                                  Consumer<ConnectionState> onReconnected,
                                  Supplier<Collection<LocalRegistration>> localRegistrations,
                                  Runnable onEphemeralMissing) {
        this.namingService = namingService;
        this.serviceName = serviceName;
        this.group = group;
        this.checkInterval = checkInterval == null ? Duration.ofSeconds(2) : checkInterval;
        this.suspendTimeout = suspendTimeout == null || suspendTimeout.isNegative() || suspendTimeout.isZero()
                ? DEFAULT_SUSPEND_TIMEOUT
                : suspendTimeout;
        this.onReconnected = onReconnected;
        this.localRegistrations = localRegistrations;
        this.onEphemeralMissing = onEphemeralMissing;
        this.scheduler = Executors.newSingleThreadScheduledExecutor(
                new ThreadFactoryBuilder().setNameFormat("nacos-registry-conn-%d").setDaemon(true).build());
    }

    /**
     * Drop cached Naming list so the next probe fetches fresh data.
     * Call after local put/delete so newly registered ephemerals are not judged "missing".
     */
    public void invalidateListing() {
        listingInvalidated.set(true);
        ephemeralMissingStreak = 0;
    }

    public void start() {
        if (started) {
            return;
        }
        started = true;
        tick();
        long intervalMs = Math.max(200L, checkInterval.toMillis());
        scheduler.scheduleWithFixedDelay(this::tick, intervalMs, intervalMs, TimeUnit.MILLISECONDS);
    }

    public void addConnectionListener(ConnectionListener listener) {
        connectionListeners.add(listener);
        ConnectionState state = connectionState;
        if (state != null) {
            listener.onUpdate(state == ConnectionState.RECONNECTED ? ConnectionState.CONNECTED : state);
        }
    }

    /**
     * Session still valid while suspended (same as ZK): only DISCONNECTED means lost.
     */
    public boolean isConnected() {
        ConnectionState state = connectionState;
        return state == ConnectionState.CONNECTED
                || state == ConnectionState.RECONNECTED
                || state == ConnectionState.SUSPENDED;
    }

    private void tick() {
        tickCount++;
        ProbeResult probe = probe();
        ConnectionState previous = connectionState;
        if (previous == null) {
            ConnectionState initial = probe.up ? ConnectionState.CONNECTED : ConnectionState.DISCONNECTED;
            connectionState = initial;
            notifyListeners(initial);
            return;
        }

        if (probe.ephemeralLost) {
            probeDownStreak = 0;
            if (previous != ConnectionState.DISCONNECTED) {
                suspendedSinceMs = 0L;
                connectionState = ConnectionState.DISCONNECTED;
                log.error(
                        "Nacos registry disconnected: local ephemeral instance(s) missing from Naming after {} confirms",
                        EPHEMERAL_MISSING_CONFIRMATIONS);
                notifyListeners(ConnectionState.DISCONNECTED);
            }
            return;
        }

        if (probe.up) {
            probeDownStreak = 0;
            if (previous == ConnectionState.CONNECTED || previous == ConnectionState.RECONNECTED) {
                return;
            }
            suspendedSinceMs = 0L;
            connectionState = ConnectionState.RECONNECTED;
            try {
                if (onReconnected != null) {
                    onReconnected.accept(ConnectionState.RECONNECTED);
                }
            } catch (Exception ex) {
                log.warn("Nacos registry re-register after reconnect failed", ex);
            }
            notifyListeners(ConnectionState.RECONNECTED);
            return;
        }

        // Probe down: require consecutive failures before demoting to SUSPENDED (jitter filter).
        probeDownStreak++;
        if (previous == ConnectionState.CONNECTED || previous == ConnectionState.RECONNECTED) {
            if (probeDownStreak < SUSPEND_FAIL_CONFIRMATIONS) {
                log.debug("Nacos probe down confirm {}/{} (not yet SUSPENDED)",
                        probeDownStreak, SUSPEND_FAIL_CONFIRMATIONS);
                return;
            }
            suspendedSinceMs = System.currentTimeMillis();
            connectionState = ConnectionState.SUSPENDED;
            log.warn(
                    "Nacos registry suspended after {} consecutive probe failures, grace={}ms",
                    probeDownStreak, suspendTimeout.toMillis());
            notifyListeners(ConnectionState.SUSPENDED);
            return;
        }
        if (previous == ConnectionState.SUSPENDED) {
            long elapsed = System.currentTimeMillis() - suspendedSinceMs;
            if (elapsed >= suspendTimeout.toMillis()) {
                connectionState = ConnectionState.DISCONNECTED;
                log.error("Nacos registry disconnected after suspended {}ms (timeout={}ms)",
                        elapsed, suspendTimeout.toMillis());
                notifyListeners(ConnectionState.DISCONNECTED);
            }
        }
    }

    private ProbeResult probe() {
        try {
            String status = namingService.getServerStatus();
            if (!STATUS_UP.equalsIgnoreCase(status)) {
                return ProbeResult.down();
            }
            if (serviceName == null || group == null) {
                return ProbeResult.up();
            }

            boolean invalidated = listingInvalidated.getAndSet(false);
            // Do not use lastListedInstances.isEmpty() as a list trigger: an empty server
            // view is a valid cache and would otherwise re-list every tick and double-confirm
            // eviction in ~one interval.
            boolean needList = invalidated
                    || connectionState == ConnectionState.SUSPENDED
                    || connectionState == null
                    || (tickCount % LIST_PROBE_EVERY_TICKS == 0);

            if (!needList) {
                // Skip eviction checks against a stale cache (avoids false positives after put).
                return ProbeResult.up();
            }

            List<Instance> instances = fetchInstances();
            lastListedInstances = instances;

            if (!isLocalEphemeralMissing(instances)) {
                ephemeralMissingStreak = 0;
                return ProbeResult.up();
            }

            // Suspect miss — never trust the first view; force another fresh list.
            List<Instance> fresh = fetchInstances();
            lastListedInstances = fresh;
            if (!isLocalEphemeralMissing(fresh)) {
                ephemeralMissingStreak = 0;
                return ProbeResult.up();
            }

            ephemeralMissingStreak++;
            log.warn(
                    "Local ephemeral still missing after fresh Naming list (confirm {}/{})",
                    ephemeralMissingStreak, EPHEMERAL_MISSING_CONFIRMATIONS);
            if (ephemeralMissingStreak >= EPHEMERAL_MISSING_CONFIRMATIONS) {
                ephemeralMissingStreak = 0;
                return ProbeResult.ephemeralLost();
            }
            // Re-register before declaring the session lost, then re-list on the next tick.
            reRegisterMissingEphemeral();
            listingInvalidated.set(true);
            return ProbeResult.up();
        } catch (Exception ex) {
            log.debug("Nacos registry connection probe failed: {}", ex.getMessage());
            return ProbeResult.down();
        }
    }

    private void reRegisterMissingEphemeral() {
        if (onEphemeralMissing == null) {
            return;
        }
        try {
            onEphemeralMissing.run();
        } catch (Exception ex) {
            log.warn("Nacos ephemeral re-register after Naming miss failed", ex);
        }
    }

    private List<Instance> fetchInstances() throws Exception {
        List<Instance> instances = namingService.getAllInstances(serviceName, group, false);
        return instances == null ? Collections.emptyList() : instances;
    }

    private boolean isLocalEphemeralMissing(List<Instance> serverInstances) {
        if (localRegistrations == null) {
            return false;
        }
        Collection<LocalRegistration> locals = localRegistrations.get();
        if (locals == null || locals.isEmpty()) {
            return false;
        }
        Set<String> endpoints = new HashSet<>();
        if (serverInstances != null) {
            for (Instance instance : serverInstances) {
                if (instance == null) {
                    continue;
                }
                endpoints.add(endpointKey(instance.getIp(), instance.getPort()));
                String path = RegistryInstanceCodec.pathOf(instance);
                if (path != null) {
                    endpoints.add("path:" + path);
                }
            }
        }
        for (LocalRegistration local : locals) {
            if (local == null || !local.isDeleteOnDisconnect()) {
                continue;
            }
            boolean endpointPresent = endpoints.contains(endpointKey(local.getIp(), local.getPort()));
            boolean pathPresent = endpoints.contains("path:" + local.getPath());
            if (!endpointPresent && !pathPresent) {
                log.warn("Local ephemeral not in Naming view: path={} {}:{}", local.getPath(), local.getIp(),
                        local.getPort());
                return true;
            }
        }
        return false;
    }

    private static String endpointKey(String ip, int port) {
        return Objects.toString(ip, "") + ":" + port;
    }

    private void notifyListeners(ConnectionState state) {
        for (ConnectionListener listener : connectionListeners) {
            try {
                listener.onUpdate(state);
            } catch (Exception ex) {
                log.warn("Nacos connection listener failed", ex);
            }
        }
    }

    @Override
    public void close() {
        started = false;
        connectionListeners.clear();
        scheduler.shutdownNow();
    }

    private static final class ProbeResult {

        private final boolean up;
        private final boolean ephemeralLost;

        private ProbeResult(boolean up, boolean ephemeralLost) {
            this.up = up;
            this.ephemeralLost = ephemeralLost;
        }

        static ProbeResult up() {
            return new ProbeResult(true, false);
        }

        static ProbeResult down() {
            return new ProbeResult(false, false);
        }

        static ProbeResult ephemeralLost() {
            return new ProbeResult(false, true);
        }
    }
}
