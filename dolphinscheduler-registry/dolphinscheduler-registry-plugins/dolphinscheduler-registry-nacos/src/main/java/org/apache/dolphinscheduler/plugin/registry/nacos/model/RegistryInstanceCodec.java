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

package org.apache.dolphinscheduler.plugin.registry.nacos.model;

import org.apache.dolphinscheduler.plugin.registry.nacos.NacosPathUtils;

import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;

import lombok.experimental.UtilityClass;

import com.alibaba.nacos.api.naming.pojo.Instance;

/**
 * Encodes DolphinScheduler registry path/value into a Nacos Naming {@link Instance}.
 * <p>
 * Identity model: real host IP + path-derived (collision-avoided) port + path-derived {@code instanceId}.
 * Path/value live in metadata so the ZK-style tree can be reconstructed from one Naming service.
 */
@UtilityClass
public class RegistryInstanceCodec {

    public static final String META_PATH = "registryPath";
    public static final String META_VALUE = "registryValue";
    public static final String META_DELETE_ON_DISCONNECT = "deleteOnDisconnect";

    public static final int PORT_RANGE_START = 10000;
    public static final int PORT_RANGE_SIZE = 50000;

    public static Instance encode(String path, String value, String hostIp, boolean deleteOnDisconnect) {
        return encode(path, value, hostIp, deleteOnDisconnect, stablePort(path));
    }

    public static Instance encode(String path, String value, String hostIp, boolean deleteOnDisconnect, int port) {
        String normalized = NacosPathUtils.normalizePath(path);
        Instance instance = new Instance();
        instance.setIp(hostIp);
        instance.setPort(port);
        instance.setInstanceId(toInstanceId(normalized));
        // Naming ephemeral ↔ DS deleteOnDisconnect: false → persistent instance (survives client disconnect).
        instance.setEphemeral(deleteOnDisconnect);
        Map<String, String> meta = new HashMap<>(4);
        meta.put(META_PATH, normalized);
        meta.put(META_VALUE, value == null ? "" : value);
        meta.put(META_DELETE_ON_DISCONNECT, Boolean.toString(deleteOnDisconnect));
        instance.setMetadata(meta);
        return instance;
    }

    public static String pathOf(Instance instance) {
        if (instance == null || instance.getMetadata() == null) {
            return null;
        }
        return instance.getMetadata().get(META_PATH);
    }

    public static String valueOf(Instance instance) {
        if (instance == null || instance.getMetadata() == null) {
            return "";
        }
        return instance.getMetadata().getOrDefault(META_VALUE, "");
    }

    /**
     * Preferred port in [{@link #PORT_RANGE_START}, {@link #PORT_RANGE_START}+{@link #PORT_RANGE_SIZE}).
     */
    public static int stablePort(String path) {
        String normalized = NacosPathUtils.normalizePath(path);
        return Math.floorMod(normalized.hashCode(), PORT_RANGE_SIZE) + PORT_RANGE_START;
    }

    /**
     * Pick a port for {@code path} on {@code hostIp} that does not collide with another path's endpoint.
     * Reuses {@code preferredPort} when free; otherwise probes linearly within the port range.
     */
    public static int allocatePort(String path, String hostIp, Integer preferredPort,
                                   Collection<Instance> existingInstances) {
        String normalized = NacosPathUtils.normalizePath(path);
        int start = preferredPort != null ? preferredPort : stablePort(normalized);
        Set<Integer> occupiedByOthers = new HashSet<>();
        if (existingInstances != null) {
            for (Instance instance : existingInstances) {
                if (instance == null || !hostIp.equals(instance.getIp())) {
                    continue;
                }
                String otherPath = pathOf(instance);
                if (normalized.equals(otherPath)) {
                    // Same path already bound — reuse that port.
                    return instance.getPort();
                }
                occupiedByOthers.add(instance.getPort());
            }
        }
        for (int i = 0; i < PORT_RANGE_SIZE; i++) {
            int candidate = PORT_RANGE_START + Math.floorMod(start - PORT_RANGE_START + i, PORT_RANGE_SIZE);
            if (!occupiedByOthers.contains(candidate)) {
                return candidate;
            }
        }
        return start;
    }

    /**
     * Human-readable instanceId derived from path; truncated with a hash prefix when too long.
     * Colons are rewritten so Nacos instanceId stays conservative.
     */
    public static String toInstanceId(String path) {
        String normalized = NacosPathUtils.normalizePath(path);
        String encoded = normalized.replace('/', '~').replace(':', '_');
        if (encoded.length() <= 100) {
            return "ds-" + encoded;
        }
        int hash = normalized.hashCode();
        String hex = Integer.toHexString(hash);
        return "ds-" + hex + "-" + encoded.substring(0, Math.min(90, encoded.length()));
    }

    public static boolean sameEndpoint(Instance a, Instance b) {
        if (a == null || b == null) {
            return false;
        }
        return a.getIp().equals(b.getIp()) && a.getPort() == b.getPort();
    }
}
