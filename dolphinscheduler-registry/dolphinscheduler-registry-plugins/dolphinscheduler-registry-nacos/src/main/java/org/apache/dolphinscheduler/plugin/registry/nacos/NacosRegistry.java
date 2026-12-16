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

import org.apache.dolphinscheduler.common.utils.CodeGenerateUtils;
import org.apache.dolphinscheduler.common.utils.NetUtils;
import org.apache.dolphinscheduler.plugin.registry.jdbc.server.IJdbcRegistryLockManager;
import org.apache.dolphinscheduler.plugin.registry.jdbc.server.JdbcRegistryLockManager;
import org.apache.dolphinscheduler.plugin.registry.nacos.jdbc.NacosJdbcLockLeaseKeeper;
import org.apache.dolphinscheduler.plugin.registry.nacos.model.LocalRegistration;
import org.apache.dolphinscheduler.plugin.registry.nacos.model.LocalRegistrationTable;
import org.apache.dolphinscheduler.plugin.registry.nacos.model.RegistryInstanceCodec;
import org.apache.dolphinscheduler.plugin.registry.nacos.persistent.PersistentRegistryStore;
import org.apache.dolphinscheduler.plugin.registry.nacos.session.NacosConnectionMonitor;
import org.apache.dolphinscheduler.plugin.registry.nacos.watch.PathEventRouter;
import org.apache.dolphinscheduler.plugin.registry.nacos.watch.SafetyPoller;
import org.apache.dolphinscheduler.plugin.registry.nacos.watch.ServiceEventHub;
import org.apache.dolphinscheduler.registry.api.ConnectionListener;
import org.apache.dolphinscheduler.registry.api.Registry;
import org.apache.dolphinscheduler.registry.api.RegistryException;
import org.apache.dolphinscheduler.registry.api.SubscribeListener;
import org.apache.dolphinscheduler.registry.api.enums.RegistryNodeType;

import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

import lombok.NonNull;
import lombok.extern.slf4j.Slf4j;

import com.alibaba.nacos.api.exception.NacosException;
import com.alibaba.nacos.api.naming.NamingService;
import com.alibaba.nacos.api.naming.pojo.Instance;

/**
 * Nacos Naming-backed {@link Registry}.
 * <p>
 * Path/value data lives in Naming ({@code deleteOnDisconnect} → ephemeral flag).
 * Locks use JDBC + lease keepalive. Reads ({@code get}/{@code exists}/{@code children}) share
 * the ServiceEventHub snapshot; writes refresh that snapshot. Persistent puts are put-if-absent
 * across hosts (no stealing another node's placeholder).
 */
@Slf4j
public final class NacosRegistry implements Registry {

    private static final Set<String> HA_SELECTOR_PATHS =
            Collections.unmodifiableSet(new HashSet<>(java.util.Arrays.asList(
                    RegistryNodeType.MASTER_COORDINATOR.getRegistryPath(),
                    RegistryNodeType.ALERT_HA_LEADER.getRegistryPath())));

    private final NacosRegistryProperties registryProperties;
    private final NamingService namingService;
    private final IJdbcRegistryLockManager jdbcRegistryLockManager;
    private final NacosJdbcLockLeaseKeeper lockLeaseKeeper;
    private final Long lockClientId;
    private final PersistentRegistryStore persistentStore;
    private final String hostIp;

    private final LocalRegistrationTable localRegistrationTable = new LocalRegistrationTable();
    private final Object ephemeralLock = new Object();
    private volatile boolean ephemeralBatchRegistered;
    private final PathEventRouter pathEventRouter = new PathEventRouter();
    private final List<ConnectionListener> pendingConnectionListeners =
            Collections.synchronizedList(new ArrayList<>());

    private ServiceEventHub serviceEventHub;
    private SafetyPoller safetyPoller;
    private NacosConnectionMonitor connectionMonitor;

    private volatile boolean started;

    public NacosRegistry(NacosRegistryProperties registryProperties,
                         NamingService namingService,
                         JdbcRegistryLockManager jdbcRegistryLockManager,
                         NacosJdbcLockLeaseKeeper lockLeaseKeeper,
                         Long lockClientId,
                         PersistentRegistryStore persistentStore) {
        this.registryProperties = registryProperties;
        this.namingService = namingService;
        this.jdbcRegistryLockManager = jdbcRegistryLockManager;
        this.lockLeaseKeeper = lockLeaseKeeper;
        this.lockClientId = lockClientId != null ? lockClientId : CodeGenerateUtils.genCode();
        this.persistentStore = Objects.requireNonNull(persistentStore, "persistentStore");
        this.hostIp = NetUtils.getHost();
    }

    public Long getLockClientId() {
        return lockClientId;
    }

    @Override
    public void start() {
        if (started) {
            return;
        }
        if (lockLeaseKeeper != null) {
            lockLeaseKeeper.start();
        }
        NacosRegistryProperties.NacosProperties nacos = registryProperties.getNacos();
        serviceEventHub = new ServiceEventHub(namingService, nacos.getNamingServiceName(),
                nacos.getGroup(), pathEventRouter, this::augmentSnapshot);
        serviceEventHub.start();

        safetyPoller = new SafetyPoller(serviceEventHub, nacos.getSubscribePollInterval(),
                nacos.getInstanceCountWarnThreshold());
        safetyPoller.start();

        connectionMonitor = new NacosConnectionMonitor(namingService, nacos.getNamingServiceName(), nacos.getGroup(),
                nacos.getConnectionCheckInterval(), nacos.getConnectionSuspendTimeout(),
                state -> reRegisterLocalInstances(),
                () -> excludeHaSelectors(localRegistrationTable.snapshot()),
                this::reRegisterLocalInstances);
        for (ConnectionListener pending : pendingConnectionListeners) {
            connectionMonitor.addConnectionListener(pending);
        }
        pendingConnectionListeners.clear();
        connectionMonitor.start();

        started = true;
    }

    @Override
    public boolean isConnected() {
        return started && connectionMonitor != null && connectionMonitor.isConnected();
    }

    @Override
    public void connectUntilTimeout(@NonNull Duration timeout) throws RegistryException {
        long deadline = System.currentTimeMillis() + timeout.toMillis();
        while (System.currentTimeMillis() < deadline) {
            if (isConnected()) {
                return;
            }
            try {
                Thread.sleep(200);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new RegistryException("Interrupted while connecting to nacos registry", e);
            }
        }
        throw new RegistryException(String.format("Cannot connect to nacos registry in %s s", timeout.getSeconds()));
    }

    @Override
    public void subscribe(String path, SubscribeListener listener) {
        pathEventRouter.subscribe(path, listener);
        // Seed baseline without emitting ADD for every existing path (avoids startup storm).
        pathEventRouter.seedSnapshot(currentFullSnapshot());
    }

    @Override
    public void addConnectionStateListener(ConnectionListener listener) {
        if (connectionMonitor != null) {
            connectionMonitor.addConnectionListener(listener);
        } else {
            pendingConnectionListeners.add(listener);
        }
    }

    @Override
    public String get(String key) {
        String path = NacosPathUtils.normalizePath(key);
        Map<String, String> snap = currentFullSnapshot();
        if (snap.containsKey(path)) {
            return snap.get(path);
        }
        // One forced refresh for write/read races right after another node put.
        snap = refreshSnapshot();
        if (snap.containsKey(path)) {
            return snap.get(path);
        }
        throw new RegistryException("nacos key not found: " + key);
    }

    @Override
    public String getLive(String key) {
        String path = NacosPathUtils.normalizePath(key);
        try {
            Map<String, String> live = liveSnapshot(serviceName());
            if (live.containsKey(path)) {
                return live.get(path);
            }
        } catch (NacosException e) {
            throw new RegistryException("Failed to live-get nacos key: " + key, e);
        }
        if (persistentStore.exists(path)) {
            String value = persistentStore.get(path);
            return value == null ? "" : value;
        }
        throw new RegistryException("nacos key not found: " + key);
    }

    @Override
    public void put(String key, String value, boolean deleteOnDisconnect) {
        String path = NacosPathUtils.normalizePath(key);
        if (!deleteOnDisconnect) {
            persistentStore.put(path, value == null ? "" : value);
            if (serviceEventHub != null) {
                refreshSnapshot();
            }
            return;
        }
        try {
            synchronized (ephemeralLock) {
                List<Instance> all = namingService.getAllInstances(serviceName(), group(), false);
                Integer preferred = null;
                LocalRegistration local = localRegistrationTable.get(path);
                if (local != null) {
                    preferred = local.getPort();
                }
                Instance existing = findInstance(path, all);
                if (existing != null) {
                    preferred = existing.getPort();
                }

                int port = RegistryInstanceCodec.allocatePort(path, hostIp, preferred, all);
                Instance neu = RegistryInstanceCodec.encode(path, value, hostIp, true, port);
                reconcileSelectorOwnership(all);
                LocalRegistration previous = localRegistrationTable.get(path);
                if (existing != null && (!RegistryInstanceCodec.sameEndpoint(existing, neu)
                        || existing.isEphemeral() != neu.isEphemeral())) {
                    boolean ownPrevious = previous != null && previous.isDeleteOnDisconnect()
                            && Objects.equals(previous.getIp(), existing.getIp())
                            && previous.getPort() == existing.getPort();
                    if (!ownPrevious) {
                        namingService.deregisterInstance(serviceName(), group(), existing.getIp(),
                                existing.getPort());
                    }
                }
                List<Instance> desired = new ArrayList<>();
                for (LocalRegistration current : localRegistrationTable.snapshot()) {
                    if (current == null || !current.isDeleteOnDisconnect()
                            || path.equals(current.getPath())) {
                        continue;
                    }
                    desired.add(RegistryInstanceCodec.encode(current.getPath(), current.getValue(),
                            current.getIp(), true, current.getPort()));
                }
                desired.add(neu);
                namingService.batchRegisterInstance(serviceName(), group(), desired);
                ephemeralBatchRegistered = true;
                localRegistrationTable.put(LocalRegistration.builder()
                        .path(path)
                        .value(value == null ? "" : value)
                        .deleteOnDisconnect(true)
                        .ip(neu.getIp())
                        .port(neu.getPort())
                        .instanceId(neu.getInstanceId())
                        .build());
            }
            if (connectionMonitor != null) {
                connectionMonitor.invalidateListing();
            }
            refreshSnapshot();
        } catch (NacosException e) {
            throw new RegistryException("Failed to register instance: " + path, e);
        }
    }

    @Override
    public void delete(String key) {
        String path = NacosPathUtils.normalizePath(key);
        int removed = 0;
        synchronized (ephemeralLock) {
            LocalRegistration local = localRegistrationTable.remove(path);
            if (connectionMonitor != null) {
                connectionMonitor.invalidateListing();
            }
            String ephemeralService = serviceName();
            if (local != null && local.isDeleteOnDisconnect()) {
                try {
                    Instance old = RegistryInstanceCodec.encode(local.getPath(), local.getValue(), local.getIp(),
                            true, local.getPort());
                    namingService.batchDeregisterInstance(ephemeralService, group(),
                            Collections.singletonList(old));
                    removed++;
                } catch (NacosException e) {
                    log.warn("Deregister ephemeral nacos instance {} : {}", path, e.getMessage());
                }
            } else if (!ephemeralBatchRegistered) {
                try {
                    // Naming has no znode uniqueness: delete ALL instances for the path to avoid ghosts.
                    List<Instance> all = namingService.getAllInstances(ephemeralService, group(), false);
                    if (all != null) {
                        for (Instance ins : all) {
                            if (ins != null && Objects.equals(path, RegistryInstanceCodec.pathOf(ins))) {
                                namingService.deregisterInstance(ephemeralService, group(), ins.getIp(),
                                        ins.getPort());
                                removed++;
                            }
                        }
                    }
                } catch (NacosException e) {
                    log.warn("Deregister nacos instance {} from {} : {}", path, ephemeralService, e.getMessage());
                }
            }
            if (persistentStore.delete(path)) {
                removed++;
            }
        }
        if (removed > 1) {
            log.warn("Deleted {} duplicate nacos instances for path {}", removed, path);
        }
        try {
            refreshSnapshot();
        } catch (Exception ex) {
            log.warn("Refresh after delete {} failed: {}", path, ex.getMessage());
        }
    }

    @Override
    public Collection<String> children(String key) {
        String prefix = NacosPathUtils.childPrefix(key);
        Map<String, String> snap = snapshotSubtree(NacosPathUtils.normalizePath(key));
        Set<String> names = new HashSet<>();
        String normKey = NacosPathUtils.normalizePath(key);
        for (String fullPath : snap.keySet()) {
            if (fullPath.equals(normKey)) {
                continue;
            }
            names.add(NacosPathUtils.getSubNodeKeyName(prefix, fullPath));
        }
        List<String> sorted = new ArrayList<>(names);
        Collections.sort(sorted);
        return sorted;
    }

    @Override
    public boolean exists(String key) {
        String path = NacosPathUtils.normalizePath(key);
        if (currentFullSnapshot().containsKey(path)) {
            return true;
        }
        return refreshSnapshot().containsKey(path);
    }

    @Override
    public boolean existsLive(String key) {
        String path = NacosPathUtils.normalizePath(key);
        try {
            Map<String, String> live = liveSnapshot(serviceName());
            if (live.containsKey(path)) {
                return true;
            }
        } catch (NacosException e) {
            throw new RegistryException("Failed to live-exists nacos key: " + key, e);
        }
        return persistentStore.exists(path);
    }

    @Override
    public boolean acquireLock(String key) {
        try {
            jdbcRegistryLockManager.acquireJdbcRegistryLock(lockClientId, key);
            return true;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RegistryException(String.format("Acquire lock: %s interrupted", key), e);
        } catch (RegistryException e) {
            throw e;
        } catch (Exception e) {
            throw new RegistryException(String.format("Acquire lock: %s error", key), e);
        }
    }

    @Override
    public boolean acquireLock(String key, long timeout) {
        try {
            return jdbcRegistryLockManager.acquireJdbcRegistryLock(lockClientId, key, timeout);
        } catch (RegistryException e) {
            throw e;
        } catch (Exception e) {
            throw new RegistryException(String.format("Acquire lock: %s error", key), e);
        }
    }

    @Override
    public boolean releaseLock(String key) {
        jdbcRegistryLockManager.releaseJdbcRegistryLock(lockClientId, key);
        return true;
    }

    private void reRegisterLocalInstances() {
        synchronized (ephemeralLock) {
            try {
                List<Instance> live = namingService.getAllInstances(serviceName(), group(), false);
                List<LocalRegistration> droppedSelectors = reconcileSelectorOwnership(live);
                List<Instance> instances = localEphemeralInstances();
                if (instances.isEmpty()) {
                    if (ephemeralBatchRegistered && !droppedSelectors.isEmpty()) {
                        namingService.batchDeregisterInstance(serviceName(), group(),
                                encodeEphemeral(droppedSelectors));
                    }
                    refreshSnapshot();
                    return;
                }
                log.info("Nacos registry re-registering {} local ephemeral path(s)", instances.size());
                namingService.batchRegisterInstance(serviceName(), group(), instances);
                ephemeralBatchRegistered = true;
            } catch (NacosException e) {
                log.warn("Failed to re-register local ephemeral path(s): {}", e.getMessage());
            }
            try {
                refreshSnapshot();
            } catch (Exception ex) {
                log.warn("Refresh nacos snapshot after re-register failed: {}", ex.getMessage());
            }
        }
    }

    private List<Instance> localEphemeralInstances() {
        return encodeEphemeral(localRegistrationTable.snapshot());
    }

    private static List<Instance> encodeEphemeral(Collection<LocalRegistration> locals) {
        List<Instance> instances = new ArrayList<>();
        for (LocalRegistration local : locals) {
            if (local != null && local.isDeleteOnDisconnect()) {
                instances.add(RegistryInstanceCodec.encode(local.getPath(), local.getValue(), local.getIp(), true,
                        local.getPort()));
            }
        }
        return instances;
    }

    private List<LocalRegistration> reconcileSelectorOwnership(List<Instance> liveInstances) {
        List<LocalRegistration> dropped = new ArrayList<>();
        for (LocalRegistration local : localRegistrationTable.snapshot()) {
            if (local == null || !local.isDeleteOnDisconnect() || !isHaSelectorPath(local.getPath())) {
                continue;
            }
            boolean stillOwned = false;
            boolean heldByOther = false;
            if (liveInstances != null) {
                for (Instance live : liveInstances) {
                    if (live == null || !Objects.equals(local.getPath(), RegistryInstanceCodec.pathOf(live))) {
                        continue;
                    }
                    if (Objects.equals(local.getIp(), live.getIp())
                            && Objects.equals(local.getValue(), RegistryInstanceCodec.valueOf(live))) {
                        stillOwned = true;
                        break;
                    }
                    heldByOther = true;
                }
            }
            if (!stillOwned && heldByOther) {
                localRegistrationTable.remove(local.getPath());
                dropped.add(local);
                log.info("Drop conflicting local HA selector {} (local={}@{})", local.getPath(), local.getValue(),
                        local.getIp());
            }
        }
        return dropped;
    }

    static boolean isHaSelectorPath(String path) {
        String normalized = NacosPathUtils.normalizePath(path);
        return HA_SELECTOR_PATHS.contains(normalized);
    }

    static Collection<LocalRegistration> excludeHaSelectors(Collection<LocalRegistration> locals) {
        List<LocalRegistration> sessionBound = new ArrayList<>();
        for (LocalRegistration local : locals) {
            if (local == null) {
                continue;
            }
            if (!isHaSelectorPath(local.getPath())) {
                sessionBound.add(local);
            }
        }
        return sessionBound;
    }

    private Map<String, String> currentFullSnapshot() {
        if (serviceEventHub == null) {
            return Collections.emptyMap();
        }
        Map<String, String> snap = serviceEventHub.currentSnapshot();
        if (snap.isEmpty()) {
            return refreshSnapshot();
        }
        return snap;
    }

    private Map<String, String> refreshSnapshot() {
        if (serviceEventHub == null) {
            return Collections.emptyMap();
        }
        return serviceEventHub.refreshFromServer();
    }

    private void augmentSnapshot(Map<String, String> snapshot) {
        Map<String, String> persisted = persistentStore.loadAll();
        for (Map.Entry<String, String> entry : persisted.entrySet()) {
            String previous = snapshot.putIfAbsent(entry.getKey(), entry.getValue());
            if (previous != null) {
                log.warn(
                        "Duplicate nacos registry path {} across ephemeral and persistent stores (keeping ephemeral): '{}' vs '{}'",
                        entry.getKey(), previous, entry.getValue());
            }
        }
    }

    private Map<String, String> snapshotSubtree(String rootPath) {
        Map<String, String> full = currentFullSnapshot();
        String root = NacosPathUtils.normalizePath(rootPath);
        String childPrefix = NacosPathUtils.childPrefix(root);
        Map<String, String> map = new java.util.HashMap<>();
        for (Map.Entry<String, String> entry : full.entrySet()) {
            String rp = entry.getKey();
            if (rp.equals(root) || rp.startsWith(childPrefix)) {
                map.put(rp, entry.getValue());
            }
        }
        return map;
    }

    private static Instance findInstance(String path, List<Instance> instances) {
        if (instances == null) {
            return null;
        }
        for (Instance instance : instances) {
            if (Objects.equals(path, RegistryInstanceCodec.pathOf(instance))) {
                return instance;
            }
        }
        return null;
    }

    private String serviceName() {
        return registryProperties.getNacos().getNamingServiceName();
    }

    private Map<String, String> liveSnapshot(String service) throws NacosException {
        return ServiceEventHub.toPathMap(namingService.getAllInstances(service, group(), false));
    }

    private String group() {
        return registryProperties.getNacos().getGroup();
    }

    private void deregisterEphemeralLocals() {
        synchronized (ephemeralLock) {
            List<Instance> locals = localEphemeralInstances();
            if (locals.isEmpty()) {
                return;
            }
            if (ephemeralBatchRegistered) {
                try {
                    namingService.batchDeregisterInstance(serviceName(), group(), locals);
                    ephemeralBatchRegistered = false;
                    return;
                } catch (Exception ex) {
                    log.warn("Batch deregister ephemeral on close failed: {}", ex.getMessage());
                }
            }
            for (Instance local : locals) {
                try {
                    namingService.deregisterInstance(serviceName(), group(), local.getIp(), local.getPort());
                } catch (Exception ex) {
                    log.warn("Deregister ephemeral {} on close: {}", RegistryInstanceCodec.pathOf(local),
                            ex.getMessage());
                }
            }
        }
    }

    @Override
    public void close() throws IOException {
        started = false;
        pathEventRouter.clear();
        deregisterEphemeralLocals();
        localRegistrationTable.clear();
        if (safetyPoller != null) {
            safetyPoller.close();
        }
        if (serviceEventHub != null) {
            serviceEventHub.close();
        }
        if (connectionMonitor != null) {
            connectionMonitor.close();
        }
        if (lockLeaseKeeper != null) {
            lockLeaseKeeper.close();
        }
        try {
            namingService.shutDown();
        } catch (NacosException e) {
            log.warn("Shutdown nacos namingService: {}", e.getMessage());
        }
    }
}
