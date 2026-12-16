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

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

/**
 * Tracks locally owned Naming registrations for reconnect re-register.
 */
public final class LocalRegistrationTable {

    private final ConcurrentMap<String, LocalRegistration> byPath = new ConcurrentHashMap<>();

    public void put(LocalRegistration registration) {
        byPath.put(registration.getPath(), registration);
    }

    public LocalRegistration remove(String path) {
        return byPath.remove(path);
    }

    public LocalRegistration get(String path) {
        return byPath.get(path);
    }

    public Collection<LocalRegistration> snapshot() {
        List<LocalRegistration> copy = new ArrayList<>(byPath.values());
        return copy;
    }

    public void clear() {
        byPath.clear();
    }

    public int size() {
        return byPath.size();
    }
}
