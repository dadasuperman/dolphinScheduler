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

import lombok.experimental.UtilityClass;

/**
 * Maps DolphinScheduler ZooKeeper-style paths to Nacos Config dataIds (groups stay separate).
 */
@UtilityClass
public class NacosPathUtils {

    public static final String FOLDER_SEPARATOR = "/";

    public static String normalizePath(String path) {
        if (path == null || path.isEmpty()) {
            return FOLDER_SEPARATOR;
        }
        return path.startsWith(FOLDER_SEPARATOR) ? path : FOLDER_SEPARATOR + path;
    }

    public static String childPrefix(String key) {
        String p = normalizePath(key);
        return p.endsWith(FOLDER_SEPARATOR) ? p : p + FOLDER_SEPARATOR;
    }

    /**
     * "/nodes/worker/host" -> "nodes.worker.host"
     */
    public static String pathToDataId(String path) {
        String n = normalizePath(path);
        if (n.startsWith(FOLDER_SEPARATOR)) {
            n = n.substring(1);
        }
        return n.replace(FOLDER_SEPARATOR.charAt(0), '.');
    }

    /**
     * "nodes.worker.host" -> "/nodes/worker/host"
     */
    public static String dataIdToPath(String dataId) {
        return FOLDER_SEPARATOR + dataId.replace('.', FOLDER_SEPARATOR.charAt(0));
    }

    /**
     * Same logic as EtcdRegistry#getSubNodeKeyName: first segment under prefix.
     */
    public static String getSubNodeKeyName(final String prefix, final String fullPath) {
        String pathWithoutPrefix = fullPath.substring(prefix.length());
        return pathWithoutPrefix.contains(FOLDER_SEPARATOR)
                ? pathWithoutPrefix.substring(0, pathWithoutPrefix.indexOf(FOLDER_SEPARATOR))
                : pathWithoutPrefix;
    }
}
