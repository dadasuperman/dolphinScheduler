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

package org.apache.dolphinscheduler.registry.api.ha;

import static com.google.common.base.Preconditions.checkNotNull;

import org.apache.dolphinscheduler.common.thread.ThreadUtils;
import org.apache.dolphinscheduler.registry.api.Event;
import org.apache.dolphinscheduler.registry.api.Registry;
import org.apache.dolphinscheduler.registry.api.SubscribeListener;

import java.util.List;
import java.util.Objects;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import lombok.extern.slf4j.Slf4j;

import com.google.common.collect.Lists;
import com.google.common.util.concurrent.ThreadFactoryBuilder;

@Slf4j
public abstract class AbstractHAServer implements HAServer {

    private final Registry registry;

    private final String selectorPath;

    private final String serverIdentify;

    private ServerStatus serverStatus;

    private final List<ServerStatusChangeListener> serverStatusChangeListeners;

    private ScheduledExecutorService leadershipFenceScheduler;

    private ExecutorService reclaimExecutor;

    private final AtomicBoolean reclaimInFlight = new AtomicBoolean(false);

    private final AtomicBoolean reclaimRequested = new AtomicBoolean(false);

    private final AtomicBoolean closed = new AtomicBoolean(false);

    private static final long DEFAULT_RETRY_INTERVAL = 5_000;

    private static final int DEFAULT_MAX_RETRY_TIMES = 20;

    /** ACTIVE self-fence interval: must beat Nacos ephemeral eviction (~15–30s). */
    private static final long LEADERSHIP_FENCE_INTERVAL_SECONDS = 15L;

    public AbstractHAServer(final Registry registry, final String selectorPath, final String serverIdentify) {
        this.registry = registry;
        this.selectorPath = checkNotNull(selectorPath);
        this.serverIdentify = checkNotNull(serverIdentify);
        this.serverStatus = ServerStatus.STAND_BY;
        this.serverStatusChangeListeners = Lists.newArrayList(new DefaultServerStatusChangeListener());
    }

    @Override
    public void start() {
        registry.subscribe(selectorPath, new SubscribeListener() {

            @Override
            public void notify(Event event) {
                if (Event.Type.REMOVE.equals(event.getType())) {
                    if (serverIdentify.equals(event.getEventData())) {
                        if (tolerateInvisibleSelector()) {
                            log.warn(
                                    "HA selector {} disappeared from registry view while local {} is ACTIVE, keeping leadership",
                                    selectorPath, serverIdentify);
                        } else {
                            statusChange(ServerStatus.STAND_BY);
                            tryReclaimLeadership();
                        }
                    } else {
                        if (participateElection()) {
                            statusChange(ServerStatus.ACTIVE);
                        }
                    }
                    return;
                }
                // ADD/UPDATE: reclaim ACTIVE if our identity is restored; demote if someone else holds it.
                if (Event.Type.ADD.equals(event.getType()) || Event.Type.UPDATE.equals(event.getType())) {
                    if (serverIdentify.equals(event.getEventData())) {
                        if (!isActive()) {
                            statusChange(ServerStatus.ACTIVE);
                        }
                    } else if (isActive()) {
                        log.warn(
                                "HA selector {} held by {} while local {} is ACTIVE, demoting to STAND_BY",
                                selectorPath, event.getEventData(), serverIdentify);
                        statusChange(ServerStatus.STAND_BY);
                    }
                }
            }

            @Override
            public SubscribeScope getSubscribeScope() {
                return SubscribeScope.PATH_ONLY;
            }
        });

        startLeadershipFence();

        if (participateElection()) {
            statusChange(ServerStatus.ACTIVE);
        } else {
            log.info("Server {} is standby", serverIdentify);
        }
    }

    @Override
    public boolean isActive() {
        return ServerStatus.ACTIVE.equals(getServerStatus());
    }

    @Override
    public boolean participateElection() {
        final String electionLock = selectorPath + "-lock";
        // If meet exception during participate election, will retry.
        // This can avoid the situation that the server is not elected as leader due to network jitter.
        for (int i = 0; i < DEFAULT_MAX_RETRY_TIMES; i++) {
            try {
                try {
                    if (registry.acquireLock(electionLock)) {
                        // Live reads: election must not trust a stale Naming snapshot.
                        if (!registry.existsLive(selectorPath)) {
                            registry.put(selectorPath, serverIdentify, true);
                            return true;
                        }
                        return serverIdentify.equals(registry.getLive(selectorPath));
                    }
                    return false;
                } finally {
                    registry.releaseLock(electionLock);
                }
            } catch (Exception e) {
                log.error("Participate election error, meet an exception, will retry after {}ms",
                        DEFAULT_RETRY_INTERVAL, e);
                ThreadUtils.sleep(DEFAULT_RETRY_INTERVAL);
            }
        }
        throw new IllegalStateException(
                "Participate election failed after retry " + DEFAULT_MAX_RETRY_TIMES + " times");
    }

    @Override
    public void addServerStatusChangeListener(ServerStatusChangeListener listener) {
        serverStatusChangeListeners.add(listener);
    }

    @Override
    public ServerStatus getServerStatus() {
        return serverStatus;
    }

    @Override
    public void demoteToStandBy() {
        if (isActive()) {
            log.warn("HA server {} demoting to STAND_BY on request (selector={})", serverIdentify, selectorPath);
            statusChange(ServerStatus.STAND_BY);
        }
    }

    /**
     * Async reclaim after RECONNECTED: must not block the connection-monitor tick thread.
     * {@link #participateElection()} may retry up to 20×5s.
     */
    @Override
    public void tryReclaimLeadership() {
        if (closed.get() || isActive()) {
            return;
        }
        reclaimRequested.set(true);
        if (!reclaimInFlight.compareAndSet(false, true)) {
            log.info("HA reclaim already in flight for {} (selector={})", serverIdentify, selectorPath);
            return;
        }
        ensureReclaimExecutor();
        try {
            reclaimExecutor.execute(this::drainReclaimRequests);
        } catch (RuntimeException ex) {
            reclaimInFlight.set(false);
            log.warn("HA reclaim submission failed for {}: {}", serverIdentify, ex.getMessage());
        }
    }

    private void drainReclaimRequests() {
        try {
            while (!closed.get() && !isActive() && reclaimRequested.getAndSet(false)) {
                log.info("HA server {} reclaiming leadership (selector={})", serverIdentify, selectorPath);
                if (participateElection()) {
                    statusChange(ServerStatus.ACTIVE);
                    log.info("HA server {} reclaimed ACTIVE (selector={})", serverIdentify, selectorPath);
                } else {
                    log.info("HA server {} remains STAND_BY after reclaim attempt (selector={})",
                            serverIdentify, selectorPath);
                }
            }
        } catch (Exception ex) {
            log.warn("HA reclaim leadership failed for {}: {}", serverIdentify, ex.getMessage());
        } finally {
            reclaimInFlight.set(false);
            if (!closed.get() && !isActive() && reclaimRequested.get()) {
                tryReclaimLeadership();
            }
        }
    }

    /**
     * Stop the leadership fence scheduler. Subclasses overriding {@link #close()} must call
     * {@code super.close()}.
     */
    @Override
    public void close() {
        closed.set(true);
        stopLeadershipFence();
        stopReclaimExecutor();
    }

    private void ensureReclaimExecutor() {
        if (reclaimExecutor != null) {
            return;
        }
        synchronized (this) {
            if (reclaimExecutor != null) {
                return;
            }
            reclaimExecutor = Executors.newSingleThreadExecutor(
                    new ThreadFactoryBuilder()
                            .setNameFormat("ha-reclaim-" + serverIdentify.replace(':', '-') + "-%d")
                            .setDaemon(true)
                            .build());
        }
    }

    private void stopReclaimExecutor() {
        if (reclaimExecutor != null) {
            reclaimExecutor.shutdownNow();
            reclaimExecutor = null;
        }
        reclaimInFlight.set(false);
        reclaimRequested.set(false);
    }

    private void startLeadershipFence() {
        if (leadershipFenceScheduler != null) {
            return;
        }
        leadershipFenceScheduler = Executors.newSingleThreadScheduledExecutor(
                new ThreadFactoryBuilder()
                        .setNameFormat("ha-leadership-fence-" + serverIdentify.replace(':', '-') + "-%d")
                        .setDaemon(true)
                        .build());
        leadershipFenceScheduler.scheduleWithFixedDelay(this::fenceActiveLeadership,
                LEADERSHIP_FENCE_INTERVAL_SECONDS, LEADERSHIP_FENCE_INTERVAL_SECONDS, TimeUnit.SECONDS);
    }

    private void stopLeadershipFence() {
        if (leadershipFenceScheduler != null) {
            leadershipFenceScheduler.shutdownNow();
            leadershipFenceScheduler = null;
        }
    }

    /**
     * Whether an HA selector that is temporarily invisible in the registry may be tolerated.
     * <p>
     * Strict servers (default) demote themselves when the selector cannot be read; tolerant
     * servers keep leadership and only step down when another holder is explicitly observed.
     */
    protected boolean tolerateInvisibleSelector() {
        return false;
    }

    /**
     * ACTIVE self-fence using live registry reads (must not trust snapshot-only views).
     * <p>
     * Only an explicit foreign holder demotes the local server: a missing or unreadable
     * selector may be a transient Nacos view, so leadership is kept in that case.
     */
    protected void fenceActiveLeadership() {
        if (!isActive()) {
            return;
        }
        try {
            if (!registry.existsLive(selectorPath)) {
                if (tolerateInvisibleSelector()) {
                    log.warn("HA fence: selector {} not visible while {} ACTIVE, keeping leadership",
                            selectorPath, serverIdentify);
                } else {
                    log.warn("HA fence: selector {} missing while {} ACTIVE, demoting", selectorPath, serverIdentify);
                    statusChange(ServerStatus.STAND_BY);
                    tryReclaimLeadership();
                }
                return;
            }
            String holder = registry.getLive(selectorPath);
            if (!Objects.equals(serverIdentify, holder)) {
                log.warn("HA fence: selector {} held by {} while local {} ACTIVE, demoting",
                        selectorPath, holder, serverIdentify);
                statusChange(ServerStatus.STAND_BY);
            }
        } catch (Exception ex) {
            log.debug("HA leadership fence check failed for {}: {}", selectorPath, ex.getMessage());
        }
    }

    private void statusChange(ServerStatus targetStatus) {
        final ServerStatus originStatus = serverStatus;
        if (originStatus == targetStatus) {
            return;
        }
        serverStatus = targetStatus;
        synchronized (this) {
            try {
                serverStatusChangeListeners.forEach(listener -> listener.change(originStatus, serverStatus));
            } catch (Exception ex) {
                log.error("Trigger ServerStatusChangeListener from {} -> {} error", originStatus, targetStatus, ex);
            }
        }
    }
}
