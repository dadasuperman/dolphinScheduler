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

package org.apache.dolphinscheduler.dao.mybatis;

import org.apache.ibatis.type.BaseTypeHandler;
import org.apache.ibatis.type.EnumOrdinalTypeHandler;
import org.apache.ibatis.type.JdbcType;

import java.lang.reflect.Field;
import java.math.BigDecimal;
import java.sql.CallableStatement;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.Arrays;
import java.util.Objects;
import java.util.Optional;

import com.baomidou.mybatisplus.annotation.EnumValue;
import com.baomidou.mybatisplus.annotation.IEnum;
import com.baomidou.mybatisplus.core.toolkit.ReflectionKit;
import com.baomidou.mybatisplus.core.toolkit.StringUtils;

/**
 * Replacement for {@link com.baomidou.mybatisplus.core.handlers.MybatisEnumTypeHandler}
 * that reads DB values with JDBC primitive getters instead of {@link ResultSet#getObject(String, Class)}
 * (Dameng and some drivers reject {@code getObject} for numeric enum columns).
 * <p>
 * Enums without {@link EnumValue} / {@link IEnum} delegate to {@link EnumOrdinalTypeHandler}
 * (ordinal mapping, uses {@code getInt}), so plain enums like {@code CycleEnum} still work when this
 * class is set as {@code default-enum-type-handler}.
 * <p>
 * This class lives in {@code org.apache.dolphinscheduler.dao.mybatis}, <strong>not</strong> under
 * {@code type-handlers-package} ({@code org.apache.dolphinscheduler.dao.typehandler}), because MyBatis
 * scans that package and registers every {@link org.apache.ibatis.type.TypeHandler} without
 * {@link org.apache.ibatis.type.MappedTypes} via a no-arg constructor; this handler only supports
 * {@code (Class<E>)} construction.
 * <p>
 * Register globally (MyBatis {@code Configuration}; required for MP 3.5.2 where
 * {@code global-config.db-config.default-enum-type-handler} is not bound):
 * <pre>
 * mybatis-plus.configuration.default-enum-type-handler:
 *   org.apache.dolphinscheduler.dao.mybatis.JdbcSafeMybatisEnumTypeHandler
 * </pre>
 * <p>
 * <b>MyBatis-Plus and {@code @EnumValue}:</b> MP may still route some mappings through its built-in enum handler.
 * Mitigations used together: {@link JdbcSafeEnumTypeHandlerBootstrap} registers this handler per enum in
 * {@link org.apache.ibatis.type.TypeHandlerRegistry}; entity fields can use
 * {@code @TableField(typeHandler = JdbcSafeMybatisEnumTypeHandler.class)}; XML {@code resultMap}s cover POJOs such as
 * {@link org.apache.dolphinscheduler.dao.entity.CommandCount} that do not use entity scanning.
 * <p>
 * <b>Universal {@code updateById} / dynamic UPDATE fix:</b> MP 3.5.x sometimes builds parameter mappings for
 * {@code @EnumValue} columns with {@code javaType} set to the <em>storage</em> type (e.g. {@link Integer}) instead of the
 * enum class, which would construct {@link EnumOrdinalTypeHandler} with a non-enum class and fail. When the ctor receives
 * a non-enum {@code Class}, this handler defers and binds using the runtime enum (reflection on {@code @EnumValue}) or a
 * numeric {@link Number}. SELECT paths keep using registry instances keyed by the real enum class.
 */
@SuppressWarnings({"unchecked", "rawtypes"})
public class JdbcSafeMybatisEnumTypeHandler<E extends Enum<E>> extends BaseTypeHandler<E> {

    /** Used when the enum has neither {@link IEnum} nor {@link EnumValue} (e.g. plain ordinal enums). */
    private final BaseTypeHandler<E> ordinalDelegate;

    private final Class<E> enumClassType;
    private final Class<?> propertyType;
    private final Field enumValueField;

    public JdbcSafeMybatisEnumTypeHandler(Class<E> enumClassType) {
        if (enumClassType == null) {
            throw new IllegalArgumentException("Type argument cannot be null");
        }
        this.enumClassType = enumClassType;

        if (IEnum.class.isAssignableFrom(enumClassType)) {
            this.ordinalDelegate = null;
            this.enumValueField = null;
            E[] constants = enumClassType.getEnumConstants();
            if (constants == null || constants.length == 0) {
                throw new IllegalArgumentException("Empty enum: " + enumClassType.getName());
            }
            Object sample = ((IEnum<?>) constants[0]).getValue();
            this.propertyType =
                    sample != null ? ReflectionKit.resolvePrimitiveIfNecessary(sample.getClass()) : Integer.class;
            return;
        }

        Optional<Field> field = Arrays.stream(enumClassType.getDeclaredFields())
                .filter(f -> f.isAnnotationPresent(EnumValue.class))
                .findFirst();

        if (!field.isPresent()) {
            if (enumClassType.isEnum()) {
                this.ordinalDelegate = new EnumOrdinalTypeHandler<>(enumClassType);
                this.enumValueField = null;
                this.propertyType = null;
                return;
            }
            // MyBatis-Plus updateById often resolves @EnumValue DB columns as Integer (storage type) when building
            // parameter mappings; EnumOrdinalTypeHandler(Integer.class) then fails. Writes use runtime enum / Number.
            this.ordinalDelegate = null;
            this.enumValueField = null;
            this.propertyType = ReflectionKit.resolvePrimitiveIfNecessary(enumClassType);
            return;
        }

        this.ordinalDelegate = null;
        Field ev = field.get();
        ev.setAccessible(true);
        this.enumValueField = ev;
        this.propertyType = ReflectionKit.resolvePrimitiveIfNecessary(ev.getType());
    }

    @Override
    public void setNonNullParameter(PreparedStatement ps, int i, E parameter, JdbcType jdbcType) throws SQLException {
        if (ordinalDelegate != null) {
            ordinalDelegate.setNonNullParameter(ps, i, parameter, jdbcType);
            return;
        }
        if (enumValueField == null && !enumClassType.isEnum()) {
            writeDeferredParameter(ps, i, parameter, jdbcType);
            return;
        }
        // Registry / MyBatis-Plus may reuse the wrong handler instance for an enum parameter; never read
        // cached @EnumValue Field across unrelated enum classes (IllegalArgumentException on Field#get).
        if (parameter instanceof Enum && enumClassType.isEnum()) {
            if (((Enum<?>) parameter).getDeclaringClass() != enumClassType) {
                writeDeferredParameter(ps, i, parameter, jdbcType);
                return;
            }
        }
        Object value = getEnumProperty(parameter);
        if (jdbcType == null) {
            ps.setObject(i, value);
        } else {
            ps.setObject(i, value, jdbcType.TYPE_CODE);
        }
    }

    /**
     * Binds UPDATE parameters when MyBatis constructed this handler with a non-enum {@code javaType}
     * (e.g. {@link Integer}) for an enum-backed column.
     */
    private void writeDeferredParameter(PreparedStatement ps, int i, E parameter,
                                        JdbcType jdbcType) throws SQLException {
        Object raw = parameter;
        if (raw instanceof Number) {
            setPreparedValue(ps, i, raw, jdbcType);
            return;
        }
        if (raw instanceof Enum) {
            Enum<?> en = (Enum<?>) raw;
            Optional<Field> ev = Arrays.stream(en.getDeclaringClass().getDeclaredFields())
                    .filter(f -> f.isAnnotationPresent(EnumValue.class))
                    .findFirst();
            Object jdbcVal;
            if (ev.isPresent()) {
                Field f = ev.get();
                f.setAccessible(true);
                try {
                    jdbcVal = f.get(en);
                } catch (IllegalAccessException e) {
                    throw new IllegalStateException(e);
                }
            } else if (raw instanceof IEnum) {
                jdbcVal = ((IEnum<?>) raw).getValue();
            } else {
                jdbcVal = en.ordinal();
            }
            setPreparedValue(ps, i, jdbcVal, jdbcType);
            return;
        }
        throw new IllegalStateException(
                "JdbcSafeMybatisEnumTypeHandler deferred bind expected enum or number, got "
                        + raw.getClass().getName());
    }

    private void setPreparedValue(PreparedStatement ps, int i, Object value, JdbcType jdbcType) throws SQLException {
        if (jdbcType == null) {
            ps.setObject(i, value);
        } else {
            ps.setObject(i, value, jdbcType.TYPE_CODE);
        }
    }

    @Override
    public E getNullableResult(ResultSet rs, String columnName) throws SQLException {
        if (ordinalDelegate != null) {
            return ordinalDelegate.getNullableResult(rs, columnName);
        }
        Object jdbcValue = readJdbcValue(rs, columnName);
        if (jdbcValue == null) {
            return null;
        }
        return valueOf(jdbcValue);
    }

    @Override
    public E getNullableResult(ResultSet rs, int columnIndex) throws SQLException {
        if (ordinalDelegate != null) {
            return ordinalDelegate.getNullableResult(rs, columnIndex);
        }
        Object jdbcValue = readJdbcValue(rs, columnIndex);
        if (jdbcValue == null) {
            return null;
        }
        return valueOf(jdbcValue);
    }

    @Override
    public E getNullableResult(CallableStatement cs, int columnIndex) throws SQLException {
        if (ordinalDelegate != null) {
            return ordinalDelegate.getNullableResult(cs, columnIndex);
        }
        Object jdbcValue = readJdbcValue(cs, columnIndex);
        if (jdbcValue == null) {
            return null;
        }
        return valueOf(jdbcValue);
    }

    private Object readJdbcValue(ResultSet rs, String columnName) throws SQLException {
        Class<?> pt = propertyType;
        if (pt == int.class || pt == Integer.class) {
            int v = rs.getInt(columnName);
            return rs.wasNull() ? null : v;
        }
        if (pt == long.class || pt == Long.class) {
            long v = rs.getLong(columnName);
            return rs.wasNull() ? null : v;
        }
        if (pt == short.class || pt == Short.class) {
            short v = rs.getShort(columnName);
            return rs.wasNull() ? null : v;
        }
        if (pt == byte.class || pt == Byte.class) {
            byte v = rs.getByte(columnName);
            return rs.wasNull() ? null : v;
        }
        if (pt == boolean.class || pt == Boolean.class) {
            boolean v = rs.getBoolean(columnName);
            return rs.wasNull() ? null : v;
        }
        if (pt == String.class) {
            return rs.getString(columnName);
        }
        if (pt == BigDecimal.class) {
            BigDecimal v = rs.getBigDecimal(columnName);
            return rs.wasNull() ? null : v;
        }
        Object value = rs.getObject(columnName, pt);
        if (value == null && rs.wasNull()) {
            return null;
        }
        return value;
    }

    private Object readJdbcValue(ResultSet rs, int columnIndex) throws SQLException {
        Class<?> pt = propertyType;
        if (pt == int.class || pt == Integer.class) {
            int v = rs.getInt(columnIndex);
            return rs.wasNull() ? null : v;
        }
        if (pt == long.class || pt == Long.class) {
            long v = rs.getLong(columnIndex);
            return rs.wasNull() ? null : v;
        }
        if (pt == short.class || pt == Short.class) {
            short v = rs.getShort(columnIndex);
            return rs.wasNull() ? null : v;
        }
        if (pt == byte.class || pt == Byte.class) {
            byte v = rs.getByte(columnIndex);
            return rs.wasNull() ? null : v;
        }
        if (pt == boolean.class || pt == Boolean.class) {
            boolean v = rs.getBoolean(columnIndex);
            return rs.wasNull() ? null : v;
        }
        if (pt == String.class) {
            return rs.getString(columnIndex);
        }
        if (pt == BigDecimal.class) {
            BigDecimal v = rs.getBigDecimal(columnIndex);
            return rs.wasNull() ? null : v;
        }
        Object value = rs.getObject(columnIndex, pt);
        if (value == null && rs.wasNull()) {
            return null;
        }
        return value;
    }

    private Object readJdbcValue(CallableStatement cs, int columnIndex) throws SQLException {
        Class<?> pt = propertyType;
        if (pt == int.class || pt == Integer.class) {
            int v = cs.getInt(columnIndex);
            return cs.wasNull() ? null : v;
        }
        if (pt == long.class || pt == Long.class) {
            long v = cs.getLong(columnIndex);
            return cs.wasNull() ? null : v;
        }
        if (pt == short.class || pt == Short.class) {
            short v = cs.getShort(columnIndex);
            return cs.wasNull() ? null : v;
        }
        if (pt == byte.class || pt == Byte.class) {
            byte v = cs.getByte(columnIndex);
            return cs.wasNull() ? null : v;
        }
        if (pt == boolean.class || pt == Boolean.class) {
            boolean v = cs.getBoolean(columnIndex);
            return cs.wasNull() ? null : v;
        }
        if (pt == String.class) {
            return cs.getString(columnIndex);
        }
        if (pt == BigDecimal.class) {
            BigDecimal v = cs.getBigDecimal(columnIndex);
            return cs.wasNull() ? null : v;
        }
        Object value = cs.getObject(columnIndex, pt);
        if (value == null && cs.wasNull()) {
            return null;
        }
        return value;
    }

    private Object getEnumProperty(E parameter) {
        if (enumValueField == null) {
            return ((IEnum<?>) parameter).getValue();
        }
        try {
            return enumValueField.get(parameter);
        } catch (IllegalAccessException e) {
            throw new IllegalStateException(e);
        }
    }

    private E valueOf(Object value) {
        if (!enumClassType.isEnum()) {
            return null;
        }
        E[] constants = enumClassType.getEnumConstants();
        if (constants == null) {
            return null;
        }
        if (value instanceof String) {
            String text = ((String) value).trim();
            if (text.isEmpty()) {
                return null;
            }
            if (text.matches("-?\\d+")) {
                E byCode = matchByEnumValue(Integer.parseInt(text), constants);
                if (byCode != null) {
                    return byCode;
                }
            }
            try {
                return Enum.valueOf(enumClassType, text);
            } catch (IllegalArgumentException ignored) {
                for (E constant : constants) {
                    if (constant.name().equalsIgnoreCase(text)) {
                        return constant;
                    }
                }
            }
            return null;
        }
        E matched = Arrays.stream(constants)
                .filter(e -> equalsValue(value, getEnumProperty(e)))
                .findAny()
                .orElse(null);
        if (matched != null) {
            return matched;
        }
        if (value instanceof Number) {
            return matchByEnumValue(((Number) value).intValue(), constants);
        }
        return null;
    }

    private E matchByEnumValue(int code, E[] constants) {
        for (E constant : constants) {
            if (equalsValue(code, getEnumProperty(constant))) {
                return constant;
            }
        }
        return null;
    }

    private boolean equalsValue(Object sourceValue, Object targetValue) {
        String sValue = StringUtils.toStringTrim(sourceValue);
        String tValue = StringUtils.toStringTrim(targetValue);
        if (sourceValue instanceof Number && targetValue instanceof Number
                && new BigDecimal(sValue).compareTo(new BigDecimal(tValue)) == 0) {
            return true;
        }
        return Objects.equals(sValue, tValue);
    }
}
