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

import org.apache.dolphinscheduler.plugin.registry.nacos.NacosPathUtils;
import org.apache.dolphinscheduler.registry.api.Event;
import org.apache.dolphinscheduler.registry.api.RegistryException;
import org.apache.dolphinscheduler.registry.api.SubscribeListener;

import java.util.HashSet;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

import lombok.extern.slf4j.Slf4j;

/**
 * Diffs Naming instance snapshots into path-scoped {@link Event}s for {@link SubscribeListener}s.
 */
@Slf4j
public final class PathEventRouter {

    private final Map<String, Subscription> subscriptions = new ConcurrentHashMap<>();

    public void subscribe(String path, SubscribeListener listener) {
        String watchedPath = NacosPathUtils.normalizePath(path);
        String key = watchedPath + "@" + System.identityHashCode(listener);
        subscriptions.put(key, new Subscription(watchedPath, listener));
    }

    public void clear() {
        subscriptions.clear();
    }

    /**
     * Initialize subscription baselines from the current view without emitting events.
     * Prevents a burst of synthetic ADD callbacks when a new node first subscribes.
     */
    public void seedSnapshot(Map<String, String> fullSnapshot) {
        if (fullSnapshot == null) {
            return;
        }
        for (Subscription subscription : subscriptions.values()) {
            if (!subscription.snapshot.isEmpty()) {
                continue;
            }
            subscription.snapshot.putAll(filterSubtree(subscription.watchedPath, fullSnapshot));
        }
    }

    /**
     * Apply a full service path→value snapshot; emit ADD/UPDATE/REMOVE for each subscription.
     */
    public void onSnapshot(Map<String, String> fullSnapshot) {
        for (Subscription subscription : subscriptions.values()) {
            try {
                diffAndDispatch(subscription, fullSnapshot);
            } catch (Exception ex) {
                log.warn("Nacos path event dispatch failed for {}", subscription.watchedPath, ex);
            }
        }
    }

    private void diffAndDispatch(Subscription subscription, Map<String, String> fullSnapshot) {
        Map<String, String> current = filterSubtree(subscription.watchedPath, fullSnapshot);
        Map<String, String> previous = subscription.snapshot;

        Set<String> allKeys = new HashSet<>();
        allKeys.addAll(current.keySet());
        allKeys.addAll(previous.keySet());

        for (String fullPath : allKeys) {
            String oldVal = previous.get(fullPath);
            String newVal = current.get(fullPath);
            if (Objects.equals(oldVal, newVal)) {
                continue;
            }
            Event.Type type;
            if (oldVal == null) {
                type = Event.Type.ADD;
            } else if (newVal == null) {
                type = Event.Type.REMOVE;
            } else {
                type = Event.Type.UPDATE;
            }
            Event event = Event.builder()
                    .type(type)
                    .watchedPath(subscription.watchedPath)
                    .eventPath(fullPath)
                    .eventData(newVal != null ? newVal : oldVal)
                    .build();
            dispatch(subscription.listener, event);
        }
        previous.clear();
        previous.putAll(current);
    }

    private static Map<String, String> filterSubtree(String rootPath, Map<String, String> fullSnapshot) {
        String root = NacosPathUtils.normalizePath(rootPath);
        String childPrefix = NacosPathUtils.childPrefix(root);
        Map<String, String> map = new ConcurrentHashMap<>();
        for (Map.Entry<String, String> entry : fullSnapshot.entrySet()) {
            String rp = entry.getKey();
            if (rp.equals(root) || rp.startsWith(childPrefix)) {
                map.put(rp, entry.getValue());
            }
        }
        return map;
    }

    private static void dispatch(SubscribeListener listener, Event event) {
        switch (listener.getSubscribeScope()) {
            case PATH_ONLY:
                if (event.getEventPath().equals(event.getWatchedPath())) {
                    listener.notify(event);
                }
                break;
            case CHILDREN_ONLY:
                if (!event.getEventPath().equals(event.getWatchedPath())) {
                    listener.notify(event);
                }
                break;
            case ALL:
                listener.notify(event);
                break;
            default:
                throw new RegistryException("Unknown event scope: " + listener.getSubscribeScope());
        }
    }

    private static final class Subscription {

        private final String watchedPath;
        private final SubscribeListener listener;
        private final Map<String, String> snapshot = new ConcurrentHashMap<>();

        private Subscription(String watchedPath, SubscribeListener listener) {
            this.watchedPath = watchedPath;
            this.listener = listener;
        }
    }
}
