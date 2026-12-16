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

package org.apache.dolphinscheduler.plugin.registry.nacos.jdbc;

import org.apache.dolphinscheduler.common.utils.JSONUtils;
import org.apache.dolphinscheduler.common.utils.NetUtils;
import org.apache.dolphinscheduler.plugin.registry.jdbc.JdbcRegistryProperties;
import org.apache.dolphinscheduler.plugin.registry.jdbc.mapper.JdbcRegistryClientHeartbeatMapper;
import org.apache.dolphinscheduler.plugin.registry.jdbc.mapper.JdbcRegistryLockMapper;
import org.apache.dolphinscheduler.plugin.registry.jdbc.model.DO.JdbcRegistryClientHeartbeat;
import org.apache.dolphinscheduler.plugin.registry.jdbc.model.DO.JdbcRegistryLock;
import org.apache.dolphinscheduler.plugin.registry.jdbc.model.DTO.JdbcRegistryClientHeartbeatDTO;

import java.util.ArrayList;
import java.util.Collections;
import java.util.Date;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import lombok.extern.slf4j.Slf4j;

/**
 * Heartbeats the Nacos-registry lock client id and purges locks owned by dead / unknown clients
 * (same fencing model as {@code JdbcRegistryServer#purgeInvalidJdbcRegistryMetadata}).
 */
@Slf4j
public final class NacosJdbcLockLeaseKeeper implements AutoCloseable {

    private final long clientId;
    private final String clientName;
    private final JdbcRegistryProperties jdbcRegistryProperties;
    private final JdbcRegistryClientHeartbeatMapper heartbeatMapper;
    private final JdbcRegistryLockMapper lockMapper;
    private final ScheduledExecutorService scheduler;

    private volatile boolean started;

    public NacosJdbcLockLeaseKeeper(long clientId,
                                    JdbcRegistryProperties jdbcRegistryProperties,
                                    JdbcRegistryClientHeartbeatMapper heartbeatMapper,
                                    JdbcRegistryLockMapper lockMapper) {
        this.clientId = clientId;
        this.clientName = "nacos-registry-" + NetUtils.getHost() + "-" + clientId;
        this.jdbcRegistryProperties = jdbcRegistryProperties;
        this.heartbeatMapper = heartbeatMapper;
        this.lockMapper = lockMapper;
        this.scheduler = Executors.newSingleThreadScheduledExecutor(newDaemonFactory("nacos-jdbc-lock-lease-"));
    }

    public void start() {
        if (started) {
            return;
        }
        started = true;
        upsertHeartbeat();
        long intervalMs = Math.max(500L, jdbcRegistryProperties.getHeartbeatRefreshInterval().toMillis());
        scheduler.scheduleWithFixedDelay(() -> {
            try {
                upsertHeartbeat();
                purgeInvalidLocks();
            } catch (Exception ex) {
                log.warn("Nacos jdbc lock lease tick failed: {}", ex.getMessage());
            }
        }, intervalMs, intervalMs, TimeUnit.MILLISECONDS);
    }

    private void upsertHeartbeat() {
        long now = System.currentTimeMillis();
        long sessionTimeoutMs = jdbcRegistryProperties.getSessionTimeout().toMillis();
        JdbcRegistryClientHeartbeatDTO.ClientConfig clientConfig = JdbcRegistryClientHeartbeatDTO.ClientConfig.builder()
                .sessionTimeout(sessionTimeoutMs)
                .build();
        String connectionConfig = JSONUtils.toJsonString(clientConfig);

        JdbcRegistryClientHeartbeat existing = findById(clientId);
        if (existing == null) {
            heartbeatMapper.insert(JdbcRegistryClientHeartbeat.builder()
                    .id(clientId)
                    .clientName(clientName)
                    .lastHeartbeatTime(now)
                    .connectionConfig(connectionConfig)
                    .createTime(new Date(now))
                    .build());
            return;
        }
        existing.setClientName(clientName);
        existing.setLastHeartbeatTime(now);
        existing.setConnectionConfig(connectionConfig);
        heartbeatMapper.updateById(existing);
    }

    private JdbcRegistryClientHeartbeat findById(long id) {
        List<JdbcRegistryClientHeartbeat> all = heartbeatMapper.selectAll();
        if (all == null) {
            return null;
        }
        for (JdbcRegistryClientHeartbeat row : all) {
            if (row != null && id == row.getId()) {
                return row;
            }
        }
        return null;
    }

    /**
     * 1) Delete locks + heartbeats for clients whose lease expired.
     * 2) Delete orphan locks whose clientId has no heartbeat row (crash before first beat / partial cleanup).
     */
    private void purgeInvalidLocks() {
        List<JdbcRegistryClientHeartbeat> all = heartbeatMapper.selectAll();
        if (all == null) {
            all = Collections.emptyList();
        }

        List<Long> deadIds = new ArrayList<>();
        Set<Long> aliveIds = new HashSet<>();
        aliveIds.add(clientId);
        for (JdbcRegistryClientHeartbeat row : all) {
            if (row == null || row.getId() == null) {
                continue;
            }
            if (row.getId() == clientId) {
                continue;
            }
            JdbcRegistryClientHeartbeatDTO dto =
                    JdbcRegistryClientHeartbeatDTO.fromJdbcRegistryClientHeartbeat(row);
            if (dto.getClientConfig() != null && dto.isDead()) {
                deadIds.add(row.getId());
            } else {
                aliveIds.add(row.getId());
            }
        }
        if (!deadIds.isEmpty()) {
            log.info("Purging jdbc registry locks for dead clientIds={}", deadIds);
            lockMapper.deleteByClientIds(deadIds);
            heartbeatMapper.deleteBatchIds(deadIds);
        }

        List<JdbcRegistryLock> locks = lockMapper.selectList(null);
        if (locks == null || locks.isEmpty()) {
            return;
        }
        List<Long> orphanLockIds = new ArrayList<>();
        for (JdbcRegistryLock lock : locks) {
            if (lock == null || lock.getId() == null) {
                continue;
            }
            if (!aliveIds.contains(lock.getClientId())) {
                orphanLockIds.add(lock.getId());
            }
        }
        if (orphanLockIds.isEmpty()) {
            return;
        }
        log.info("Purging orphan jdbc registry locks ids={} (no live heartbeat client)", orphanLockIds);
        lockMapper.deleteBatchIds(orphanLockIds);
    }

    @Override
    public void close() {
        started = false;
        scheduler.shutdownNow();
        try {
            lockMapper.deleteByClientIds(Collections.singletonList(clientId));
            heartbeatMapper.deleteBatchIds(Collections.singletonList(clientId));
        } catch (Exception ex) {
            log.warn("Cleanup nacos jdbc lock lease failed: {}", ex.getMessage());
        }
    }

    private static ThreadFactory newDaemonFactory(String prefix) {
        AtomicInteger idx = new AtomicInteger();
        return r -> {
            Thread t = new Thread(r, prefix + idx.incrementAndGet());
            t.setDaemon(true);
            return t;
        };
    }
}
