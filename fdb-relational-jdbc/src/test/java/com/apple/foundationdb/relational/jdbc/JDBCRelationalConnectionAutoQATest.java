/*
 * JDBCRelationalConnectionAutoQATest.java
 *
 * This source file is part of the FoundationDB open source project
 *
 * Copyright 2015-2026 Apple Inc. and the FoundationDB project authors
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package com.apple.foundationdb.relational.jdbc;

import com.apple.foundationdb.relational.api.Options;
import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.net.URI;
import java.sql.Array;
import java.sql.SQLException;
import java.sql.Types;

@SuppressWarnings("checkstyle:AbbreviationAsWordInName")
class JDBCRelationalConnectionAutoQATest {

    private JDBCRelationalConnection connection;

    @BeforeEach
    void setUp() {
        connection = new JDBCRelationalConnection(URI.create("relational://localhost/__SYS"),
                Options.NONE);
    }

    @AfterEach
    void tearDown() throws SQLException {
        // The connection starts an in-process server, so make sure that it gets shut down
        connection.close();
    }

    @Test
    void createStatementOnClosedConnectionThrows() throws SQLException {
        // BUG AQA-88: JDBCRelationalConnection.createStatement() does not check whether the connection is closed. Spec:
        // java.sql.Connection#createStatement javadoc ("@throws SQLException if ... this method is called on a closed
        // connection").
        // Connection.createStatement must throw SQLException when called on a closed connection
        connection.close();
        Assertions.assertThat(connection.isClosed()).isTrue();
        Assertions.assertThatThrownBy(() -> connection.createStatement())
                .isInstanceOf(SQLException.class);
    }

    @Test
    void unwrapUnsupportedInterfaceThrowsSqlException() throws SQLException {
        // BUG AQA-89: JDBCRelationalConnection.unwrap is iface.cast(this), so it throws ClassCastException. Spec:
        // java.sql.Wrapper#unwrap javadoc ("If the receiver is not a wrapper and does not implement the interface, then
        // an SQLException is thrown").
        // Wrapper.unwrap must throw SQLException (not ClassCastException) for an interface that is not implemented
        Assertions.assertThat(connection.isWrapperFor(Runnable.class)).isFalse();
        Assertions.assertThatThrownBy(() -> connection.unwrap(Runnable.class))
                .isInstanceOf(SQLException.class);
    }

    @Test
    void createArrayOfUnknownTypeNameThrowsSqlException() {
        // BUG AQA-90: JDBCRelationalConnection.createArrayOf lets the IllegalStateException of
        // SqlTypeNamesSupport.getSqlTypeCode escape for an unknown type name. Spec: java.sql.Connection#createArrayOf
        // javadoc ("@throws SQLException if ... the JDBC type is not appropriate for the typeName").
        // Connection.createArrayOf must report an unknown type name with SQLException
        Assertions.assertThatThrownBy(() -> connection.createArrayOf("NO_SUCH_TYPE", new Object[] {1}))
                .isInstanceOf(SQLException.class);
    }

    @Test
    void createArrayOfRoundTrip() throws SQLException {
        // createArrayOf keeps the base type and the elements
        Array array = connection.createArrayOf("BIGINT", new Object[] {1L, 2L, 3L});
        Assertions.assertThat(array.getBaseType()).isEqualTo(Types.BIGINT);
        Assertions.assertThat(array.getBaseTypeName()).isEqualTo("BIGINT");
        Assertions.assertThat((Object[]) array.getArray()).containsExactly(1L, 2L, 3L);
    }
}
