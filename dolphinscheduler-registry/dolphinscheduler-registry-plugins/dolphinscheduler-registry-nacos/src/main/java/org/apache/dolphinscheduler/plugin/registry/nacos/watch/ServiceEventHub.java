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

import org.apache.dolphinscheduler.plugin.registry.nacos.model.RegistryInstanceCodec;
import org.apache.dolphinscheduler.registry.api.RegistryException;

import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

import lombok.extern.slf4j.Slf4j;

import com.alibaba.nacos.api.exception.NacosException;
import com.alibaba.nacos.api.naming.NamingService;
import com.alibaba.nacos.api.naming.listener.Event;
import com.alibaba.nacos.api.naming.listener.EventListener;
import com.alibaba.nacos.api.naming.listener.NamingEvent;
import com.alibaba.nacos.api.naming.pojo.Instance;

/**
 * Subscribes to one Naming service and fans out instance snapshots to {@link PathEventRouter}.
 * <p>
 * Push callbacks always reconcile via {@link NamingService#getAllInstances} so a partial
 * {@link NamingEvent#getInstances()} payload cannot wipe paths and emit false REMOVE events.
 * Optional {@code snapshotAugmentor} can enrich the Naming view before publish.
 * Non-empty snapshots that shrink by ≥50% (or empty after non-empty) are ignored briefly;
 * the same guarded view accepted {@link #GUARD_ESCAPE_STREAK} times in a row is published
 * so legitimate mass shrink / namespace clear is not stuck forever.
 */
@Slf4j
public final class ServiceEventHub implements AutoCloseable {

    /** Ignore shrink when dropped keys ≥ half of previous non-empty snapshot. */
    private static final double SHRINK_DROP_RATIO = 0.5d;

    /** Consecutive identical guarded snapshots required before forcing accept. */
    static final int GUARD_ESCAPE_STREAK = 3;

    private final NamingService namingService;
    private final String serviceName;
    private final String group;
    private final PathEventRouter pathEventRouter;
    private final Consumer<Map<String, String>> snapshotAugmentor;
    private final AtomicReference<Map<String, String>> latestSnapshot =
            new AtomicReference<>(Collections.emptyMap());

    private final AtomicInteger guardedStreak = new AtomicInteger();
    /** Key-set only: heartbeat JSON values change every few seconds and must not reset the streak. */
    private final AtomicReference<Set<String>> lastGuardedKeySet = new AtomicReference<>();

    private final EventListener namingListener = this::onNamingEvent;
    private volatile boolean subscribed;

    public ServiceEventHub(NamingService namingService,
                           String serviceName,
                           String group,
                           PathEventRouter pathEventRouter) {
        this(namingService, serviceName, group, pathEventRouter, null);
    }

    public ServiceEventHub(NamingService namingService,
                           String serviceName,
                           String group,
                           PathEventRouter pathEventRouter,
                           Consumer<Map<String, String>> snapshotAugmentor) {
        this.namingService = namingService;
        this.serviceName = serviceName;
        this.group = group;
        this.pathEventRouter = pathEventRouter;
        this.snapshotAugmentor = snapshotAugmentor;
    }

    public void start() {
        try {
            namingService.subscribe(serviceName, group, namingListener);
            subscribed = true;
            refreshFromServer();
        } catch (NacosException e) {
            throw new RegistryException("Failed to subscribe nacos naming service: " + serviceName, e);
        }
    }

    public Map<String, String> currentSnapshot() {
        return latestSnapshot.get();
    }

    /**
     * Pull all instances, merge durable keys, and publish; used by safety poller and push reconciliation.
     */
    public Map<String, String> refreshFromServer() {
        try {
            List<Instance> instances = namingService.getAllInstances(serviceName, group, false);
            Map<String, String> snapshot = toPathMap(instances);
            if (snapshotAugmentor != null) {
                snapshotAugmentor.accept(snapshot);
            }
            publish(snapshot);
            return latestSnapshot.get();
        } catch (NacosException e) {
            throw new RegistryException("Failed to list nacos naming instances", e);
        }
    }

    private void onNamingEvent(Event event) {
        if (!(event instanceof NamingEvent)) {
            return;
        }
        try {
            refreshFromServer();
        } catch (Exception ex) {
            log.warn("Nacos naming push reconcile failed, keep previous snapshot: {}", ex.getMessage());
        }
    }

    private void publish(Map<String, String> snapshot) {
        Map<String, String> previous = latestSnapshot.get();
        boolean emptyGuard = snapshot.isEmpty() && !previous.isEmpty();
        boolean shrinkGuard = isSuspiciousShrink(previous, snapshot);
        if (emptyGuard || shrinkGuard) {
            if (shouldEscapeGuard(snapshot)) {
                log.warn(
                        "Accept guarded nacos snapshot after {} consistent views (previous={} next={})",
                        GUARD_ESCAPE_STREAK, previous.size(), snapshot.size());
            } else {
                if (emptyGuard) {
                    log.warn("Ignore empty nacos naming snapshot (previous paths={}), wait for next reconcile",
                            previous.size());
                } else {
                    log.warn(
                            "Ignore suspicious nacos snapshot shrink previous={} next={} dropped>={}%, wait for next reconcile",
                            previous.size(), snapshot.size(), (int) (SHRINK_DROP_RATIO * 100));
                }
                return;
            }
        } else {
            clearGuardState();
        }
        if (Objects.equals(previous, snapshot)) {
            return;
        }
        Map<String, String> immutable = Collections.unmodifiableMap(new HashMap<>(snapshot));
        latestSnapshot.set(immutable);
        clearGuardState();
        pathEventRouter.onSnapshot(immutable);
    }

    private boolean shouldEscapeGuard(Map<String, String> snapshot) {
        Set<String> keys = snapshot == null ? Collections.emptySet() : snapshot.keySet();
        Set<String> last = lastGuardedKeySet.get();
        if (last != null && last.equals(keys)) {
            int streak = guardedStreak.incrementAndGet();
            return streak >= GUARD_ESCAPE_STREAK;
        }
        lastGuardedKeySet.set(Collections.unmodifiableSet(new HashSet<>(keys)));
        guardedStreak.set(1);
        return false;
    }

    private void clearGuardState() {
        guardedStreak.set(0);
        lastGuardedKeySet.set(null);
    }

    static boolean isSuspiciousShrink(Map<String, String> previous, Map<String, String> next) {
        if (previous == null || previous.isEmpty() || next == null) {
            return false;
        }
        if (next.size() >= previous.size()) {
            return false;
        }
        int dropped = 0;
        for (String key : previous.keySet()) {
            if (!next.containsKey(key)) {
                dropped++;
            }
        }
        return dropped >= Math.max(1, (int) Math.ceil(previous.size() * SHRINK_DROP_RATIO));
    }

    public static Map<String, String> toPathMap(List<Instance> instances) {
        Map<String, String> map = new HashMap<>();
        if (instances == null) {
            return map;
        }
        for (Instance instance : instances) {
            String path = RegistryInstanceCodec.pathOf(instance);
            if (path == null) {
                continue;
            }
            String value = RegistryInstanceCodec.valueOf(instance);
            String previous = map.put(path, value);
            if (previous != null && !Objects.equals(previous, value)) {
                // Deterministic last-wins (iteration order of Naming list); surface conflicts for ops.
                log.warn("Duplicate nacos registry path {} values conflict (keeping last): '{}' vs '{}'",
                        path, previous, value);
            }
        }
        return map;
    }

    @Override
    public void close() {
        if (!subscribed) {
            return;
        }
        try {
            namingService.unsubscribe(serviceName, group, namingListener);
        } catch (NacosException e) {
            log.warn("Unsubscribe nacos naming service {}: {}", serviceName, e.getMessage());
        }
        subscribed = false;
    }
}
