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

package org.apache.dolphinscheduler.plugin.registry.nacos.persistent;

import org.apache.dolphinscheduler.plugin.registry.jdbc.mapper.JdbcRegistryDataMapper;
import org.apache.dolphinscheduler.plugin.registry.jdbc.model.DO.JdbcRegistryData;
import org.apache.dolphinscheduler.plugin.registry.jdbc.model.DTO.DataType;
import org.apache.dolphinscheduler.registry.api.RegistryException;

import java.util.Date;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.springframework.dao.DataIntegrityViolationException;

public class JdbcPersistentRegistryStore implements PersistentRegistryStore {

    private final JdbcRegistryDataMapper mapper;
    private final long clientId;

    public JdbcPersistentRegistryStore(JdbcRegistryDataMapper mapper, long clientId) {
        this.mapper = mapper;
        this.clientId = clientId;
    }

    @Override
    public void put(String path, String value) {
        String storedValue = value == null ? "" : value;
        try {
            JdbcRegistryData existing = mapper.selectByKey(path);
            if (existing != null) {
                if (!DataType.PERSISTENT.name().equals(existing.getDataType())) {
                    throw new RegistryException(
                            "Persistent registry path " + path + " already stored with type " + existing.getDataType());
                }
                existing.setDataValue(storedValue);
                existing.setLastUpdateTime(new Date());
                mapper.updateById(existing);
                return;
            }
            Date now = new Date();
            JdbcRegistryData row = JdbcRegistryData.builder()
                    .dataKey(path)
                    .dataValue(storedValue)
                    .dataType(DataType.PERSISTENT.name())
                    .clientId(clientId)
                    .createTime(now)
                    .lastUpdateTime(now)
                    .build();
            try {
                mapper.insert(row);
            } catch (DataIntegrityViolationException duplicateInsert) {
                JdbcRegistryData concurrent = mapper.selectByKey(path);
                if (concurrent == null) {
                    throw duplicateInsert;
                }
                if (!DataType.PERSISTENT.name().equals(concurrent.getDataType())) {
                    throw new RegistryException("Persistent registry path " + path + " already stored with type "
                            + concurrent.getDataType());
                }
                concurrent.setDataValue(storedValue);
                concurrent.setLastUpdateTime(new Date());
                mapper.updateById(concurrent);
            }
        } catch (RegistryException e) {
            throw e;
        } catch (Exception e) {
            throw new RegistryException("Failed to persist registry path: " + path, e);
        }
    }

    @Override
    public String get(String path) {
        try {
            JdbcRegistryData row = mapper.selectByKey(path);
            if (row == null || !DataType.PERSISTENT.name().equals(row.getDataType())) {
                return null;
            }
            return row.getDataValue();
        } catch (Exception e) {
            throw new RegistryException("Failed to read persistent registry path: " + path, e);
        }
    }

    @Override
    public boolean exists(String path) {
        try {
            JdbcRegistryData row = mapper.selectByKey(path);
            return row != null && DataType.PERSISTENT.name().equals(row.getDataType());
        } catch (Exception e) {
            throw new RegistryException("Failed to check persistent registry path: " + path, e);
        }
    }

    @Override
    public Map<String, String> loadAll() {
        try {
            List<JdbcRegistryData> rows = mapper.selectAll();
            Map<String, String> result = new HashMap<>();
            if (rows == null) {
                return result;
            }
            for (JdbcRegistryData row : rows) {
                if (row != null && DataType.PERSISTENT.name().equals(row.getDataType())
                        && row.getDataKey() != null) {
                    result.put(row.getDataKey(), row.getDataValue() == null ? "" : row.getDataValue());
                }
            }
            return result;
        } catch (Exception e) {
            throw new RegistryException("Failed to load persistent registry paths", e);
        }
    }

    @Override
    public boolean delete(String path) {
        try {
            JdbcRegistryData existing = mapper.selectByKey(path);
            if (existing == null || !DataType.PERSISTENT.name().equals(existing.getDataType())) {
                return false;
            }
            mapper.deleteByKey(path);
            return true;
        } catch (Exception e) {
            throw new RegistryException("Failed to delete persistent registry path: " + path, e);
        }
    }
}
