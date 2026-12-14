/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.jdbc;

import java.sql.Array;
import java.sql.Blob;
import java.sql.Clob;
import java.sql.NClob;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Types;
import java.util.Collection;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.debezium.sink.valuebinding.ValueBindDescriptor;

public class PreparedStatementQueryBinder implements QueryBinder {

    private static final Logger LOGGER = LoggerFactory.getLogger(PreparedStatementQueryBinder.class);

    private final PreparedStatement binder;

    public PreparedStatementQueryBinder(PreparedStatement binder) {
        this.binder = binder;
    }

    @Override
    public void bind(ValueBindDescriptor valueBindDescriptor) {
        try {
            if (valueBindDescriptor.getTargetSqlType() != null) {
                switch (valueBindDescriptor.getTargetSqlType()) {
                    case Types.ARRAY -> {
                        LOGGER.trace("Binding parameter #{} as ARRAY", valueBindDescriptor.getIndex());
                        final Object value = valueBindDescriptor.getValue();
                        final Object[] elements;
                        if (value instanceof Collection<?> collection) {
                            elements = collection.toArray();
                        }
                        else if (value instanceof Object[] typedArray) {
                            // A typed array (e.g. byte[][] for bytea[]) is passed as-is: converting it through a
                            // generic collection would lose the component type the driver selects its encoder by.
                            elements = typedArray;
                        }
                        else {
                            // This binder is shared across dialects and the enclosing catch only handles
                            // SQLException, so reject any other representation (e.g. a primitive array) here.
                            throw new IllegalArgumentException("Unsupported ARRAY value type: "
                                    + (value == null ? "null" : value.getClass().getName()));
                        }
                        Array array = binder.getConnection().createArrayOf(valueBindDescriptor.getElementTypeName(), elements);
                        binder.setArray(valueBindDescriptor.getIndex(), array);
                    }
                    case Types.CLOB -> {
                        LOGGER.trace("Binding parameter #{} as CLOB", valueBindDescriptor.getIndex());
                        final Clob clob = binder.getConnection().createClob();
                        clob.setString(1, (String) valueBindDescriptor.getValue());
                        binder.setClob(valueBindDescriptor.getIndex(), clob);
                    }
                    case Types.NCLOB -> {
                        LOGGER.trace("Binding parameter #{} as NCLOB", valueBindDescriptor.getIndex());
                        final NClob nclob = binder.getConnection().createNClob();
                        nclob.setString(1, (String) valueBindDescriptor.getValue());
                        binder.setNClob(valueBindDescriptor.getIndex(), nclob);
                    }
                    case Types.BLOB -> {
                        LOGGER.trace("Binding parameter #{} as BLOB", valueBindDescriptor.getIndex());
                        final Blob blob = binder.getConnection().createBlob();
                        blob.setBytes(1, (byte[]) valueBindDescriptor.getValue());
                        binder.setBlob(valueBindDescriptor.getIndex(), blob);
                    }
                    default -> {
                        LOGGER.trace("Binding parameter #{} as Jdbc Type {}", valueBindDescriptor.getIndex(), valueBindDescriptor.getTargetSqlType());
                        binder.setObject(valueBindDescriptor.getIndex(), valueBindDescriptor.getValue(), valueBindDescriptor.getTargetSqlType());
                    }
                }
            }
            else {
                LOGGER.trace("Binding parameter #{} as Jdbc Object", valueBindDescriptor.getIndex());
                binder.setObject(valueBindDescriptor.getIndex(), valueBindDescriptor.getValue());
            }
        }
        catch (SQLException e) {
            throw new RuntimeException(e);
        }
    }
}
