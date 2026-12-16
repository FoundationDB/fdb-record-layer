/*
 * JDBCParameterizedQueryComparisonAutoQATest.java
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

import com.apple.foundationdb.relational.api.RelationalConnection;
import com.apple.foundationdb.relational.api.RelationalPreparedStatement;
import com.apple.foundationdb.relational.api.RelationalStatement;
import com.apple.foundationdb.relational.recordlayer.RelationalKeyspaceProvider;
import com.apple.foundationdb.relational.server.InProcessRelationalServer;
import com.apple.foundationdb.test.FDBTestEnvironment;
import com.apple.test.ParameterizedTestUtils;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Additional checks that named parameters behave the same over the JDBC (gRPC) driver and the embedded driver.
 */
@SuppressWarnings("checkstyle:AbbreviationAsWordInName")
public class JDBCParameterizedQueryComparisonAutoQATest {

    @Nonnull
    private static final String SYS_DB_PATH = "/" + RelationalKeyspaceProvider.SYS;
    @Nonnull
    private static final String SCHEMA_NAME = "test_schema";

    @Nullable
    private static InProcessRelationalServer server;
    @Nullable
    private static String serverName;

    @Nullable
    private String dbPath;
    @Nullable
    private String templateName;

    @BeforeAll
    public static void beforeAll() throws Exception {
        server = new InProcessRelationalServer(FDBTestEnvironment.randomClusterFile()).start();
        serverName = server.getServerName();
        JDBCRelationalDriverTest.getDriver();
    }

    @AfterAll
    public static void afterAll() throws Exception {
        if (server != null) {
            server.close();
        }
    }

    @BeforeEach
    public void setUp() throws SQLException {
        String uuid = UUID.randomUUID().toString().replace("-", "").substring(0, 12);
        dbPath = "/FRL/parameters_aqa_" + uuid;
        templateName = "template_aqa_" + uuid;
        try (RelationalConnection conn = getJdbcCatalogConnection();
                RelationalStatement stmt = conn.createStatement()) {
            stmt.executeUpdate("DROP DATABASE IF EXISTS \"" + dbPath + "\"");
            stmt.executeUpdate("CREATE DATABASE \"" + dbPath + "\"");
            stmt.executeUpdate("CREATE SCHEMA TEMPLATE \"" + templateName + "\" "
                    + "CREATE TABLE test_table (pk bigint, val string, num bigint, PRIMARY KEY(pk))");
            stmt.executeUpdate("CREATE SCHEMA \"" + dbPath + "/" + SCHEMA_NAME
                    + "\" WITH TEMPLATE \"" + templateName + "\"");
        }
    }

    @AfterEach
    public void tearDown() {
        try (RelationalConnection conn = getJdbcCatalogConnection();
                RelationalStatement stmt = conn.createStatement()) {
            stmt.executeUpdate("DROP DATABASE \"" + dbPath + "\"");
            stmt.executeUpdate("DROP SCHEMA TEMPLATE IF EXISTS \"" + templateName + "\"");
        } catch (Exception e) {
            // best-effort cleanup
        }
    }

    @Nonnull
    static Stream<Arguments> drivers() {
        return ParameterizedTestUtils.booleans("jdbc", "embedded").map(Arguments::of);
    }

    @ParameterizedTest
    @MethodSource("drivers")
    void setStringNamedNullValueInsertsSqlNull(boolean useJdbc) throws Exception {
        // BUG AQA-50: over the JDBC driver ParameterHelper.ofString passes null to the protobuf
        // Column.Builder.setString, so setString(name, null) throws NullPointerException instead of binding SQL NULL
        // (positional setString and setBytes likely too). Spec: JDBC 4.3 section 13.2.2.4 (a Java null passed to a
        // setter sets JDBC NULL); JDBCParameterizedQueryComparisonTest javadoc (both drivers behave the same).
        // JDBC spec 13.2.2.4: a Java null passed to an object setter (setString) sets the parameter to SQL NULL.
        try (Connection conn = getConnection(useJdbc);
                RelationalPreparedStatement statement = conn.unwrap(RelationalConnection.class).prepareStatement(
                        "INSERT INTO test_table (pk, val, num) VALUES (?pk, ?val, ?num)")) {
            statement.setLong("pk", 1L);
            statement.setString("val", null);
            statement.setLong("num", 5L);
            assertThat(statement.executeUpdate()).isEqualTo(1);
        }
        assertThat(readRows(useJdbc)).containsExactly("1|null|5");
    }

    @ParameterizedTest
    @MethodSource("drivers")
    void setObjectNamedNullValueInsertsSqlNull(boolean useJdbc) throws Exception {
        // setObject(name, null) goes through ParameterHelper.ofObject's NULL branch on the JDBC side.
        try (Connection conn = getConnection(useJdbc);
                RelationalPreparedStatement statement = conn.unwrap(RelationalConnection.class).prepareStatement(
                        "INSERT INTO test_table (pk, val, num) VALUES (?pk, ?val, ?num)")) {
            statement.setLong("pk", 1L);
            statement.setString("val", "a");
            statement.setObject("num", null);
            assertThat(statement.executeUpdate()).isEqualTo(1);
        }
        assertThat(readRows(useJdbc)).containsExactly("1|a|null");
    }

    @ParameterizedTest
    @MethodSource("drivers")
    void mixedNamedAndUnnamedParametersBindToTheRightMarkers(boolean useJdbc) throws Exception {
        // Unnamed (?) and named (?name) markers in the same statement: unnamed ones are sent as a list, named as a map.
        try (Connection conn = getConnection(useJdbc);
                RelationalPreparedStatement statement = conn.unwrap(RelationalConnection.class).prepareStatement(
                        "INSERT INTO test_table (pk, val, num) VALUES (?, ?val, ?)")) {
            statement.setLong(1, 1L);
            statement.setString("val", "x");
            statement.setLong(2, 7L);
            assertThat(statement.executeUpdate()).isEqualTo(1);
        }
        try (Connection conn = getConnection(useJdbc);
                RelationalPreparedStatement statement = conn.unwrap(RelationalConnection.class).prepareStatement(
                        "SELECT pk FROM test_table WHERE num = ? AND val = ?val")) {
            statement.setString("val", "x");
            statement.setLong(1, 7L);
            try (ResultSet resultSet = statement.executeQuery()) {
                assertThat(resultSet.next()).isTrue();
                assertThat(resultSet.getLong(1)).isEqualTo(1L);
                assertThat(resultSet.next()).isFalse();
            }
        }
        assertThat(readRows(useJdbc)).containsExactly("1|x|7");
    }

    @ParameterizedTest
    @MethodSource("drivers")
    void reusedStatementWithRepeatedNamedParameterUsesLatestBinding(boolean useJdbc) throws Exception {
        // The same name used twice in one statement, and the statement re-executed after rebinding that name.
        try (Connection conn = getConnection(useJdbc);
                RelationalPreparedStatement statement = conn.unwrap(RelationalConnection.class).prepareStatement(
                        "INSERT INTO test_table (pk, val, num) VALUES (?k, 'v', ?k)")) {
            statement.setLong("k", 1L);
            assertThat(statement.executeUpdate()).isEqualTo(1);
            statement.setLong("k", 2L);
            assertThat(statement.executeUpdate()).isEqualTo(1);
        }
        assertThat(readRows(useJdbc)).containsExactly("1|v|1", "2|v|2");
    }

    @ParameterizedTest
    @MethodSource("drivers")
    void namedParametersInExplicitTransactionAreBound(boolean useJdbc) throws Exception {
        // With auto-commit off, the JDBC driver sends statements over the transactional stream
        // (TransactionRequestHandler), which must also forward named parameters.
        try (Connection conn = getConnection(useJdbc)) {
            conn.setAutoCommit(false);
            try (RelationalPreparedStatement statement = conn.unwrap(RelationalConnection.class).prepareStatement(
                    "INSERT INTO test_table (pk, val, num) VALUES (?pk, ?val, ?num)")) {
                statement.setLong("pk", 3L);
                statement.setString("val", "t");
                statement.setLong("num", 9L);
                assertThat(statement.executeUpdate()).isEqualTo(1);
            }
            try (RelationalPreparedStatement statement = conn.unwrap(RelationalConnection.class).prepareStatement(
                    "SELECT val FROM test_table WHERE pk = ?pk")) {
                statement.setLong("pk", 3L);
                try (ResultSet resultSet = statement.executeQuery()) {
                    assertThat(resultSet.next()).isTrue();
                    assertThat(resultSet.getString(1)).isEqualTo("t");
                }
            }
            conn.commit();
        }
        assertThat(readRows(useJdbc)).containsExactly("3|t|9");
    }

    @Nonnull
    private List<String> readRows(boolean useJdbc) throws SQLException {
        final List<String> rows = new ArrayList<>();
        try (Connection conn = getConnection(useJdbc);
                RelationalStatement statement = conn.unwrap(RelationalConnection.class).createStatement();
                ResultSet resultSet = statement.executeQuery("SELECT pk, val, num FROM test_table")) {
            while (resultSet.next()) {
                rows.add(resultSet.getObject(1) + "|" + resultSet.getObject(2) + "|" + resultSet.getObject(3));
            }
        }
        return rows;
    }

    @Nonnull
    private static RelationalConnection getJdbcCatalogConnection() throws SQLException {
        String uri = "jdbc:relational://" + SYS_DB_PATH + "?schema=" + RelationalKeyspaceProvider.CATALOG
                + "&server=" + serverName;
        return DriverManager.getConnection(uri).unwrap(RelationalConnection.class);
    }

    @Nonnull
    private Connection getConnection(boolean useJdbc) throws SQLException {
        if (useJdbc) {
            String uri = "jdbc:relational://" + dbPath + "?schema=" + SCHEMA_NAME + "&server=" + serverName;
            return DriverManager.getConnection(uri);
        } else {
            return DriverManager.getConnection("jdbc:embed:" + dbPath + "?schema=" + SCHEMA_NAME);
        }
    }
}
