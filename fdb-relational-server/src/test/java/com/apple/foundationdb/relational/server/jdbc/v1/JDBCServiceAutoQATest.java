/*
 * JDBCServiceAutoQATest.java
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

package com.apple.foundationdb.relational.server.jdbc.v1;

import com.apple.foundationdb.relational.api.Options;
import com.apple.foundationdb.relational.jdbc.grpc.v1.KeySet;
import com.apple.foundationdb.relational.jdbc.grpc.v1.ScanRequest;
import com.apple.foundationdb.relational.jdbc.grpc.v1.ScanResponse;
import com.apple.foundationdb.relational.jdbc.grpc.v1.StatementRequest;
import com.apple.foundationdb.relational.jdbc.grpc.v1.TransactionalRequest;
import com.apple.foundationdb.relational.recordlayer.RelationalKeyspaceProvider;
import com.apple.foundationdb.relational.server.FRL;
import com.apple.foundationdb.test.FDBTestEnvironment;
import com.apple.test.Tags;
import io.grpc.stub.StreamObserver;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;

@Tag(Tags.RequiresFDB)
@SuppressWarnings("AbbreviationAsWordInName") // the AutoQATest suffix is the companion naming convention
public class JDBCServiceAutoQATest {
    private static final String SYS_DB = "/" + RelationalKeyspaceProvider.SYS;
    private static final String TEST_DB = "/FRL/jdbc_service_auto_qa_db";
    private static final String TEMPLATE = "jdbc_service_auto_qa_template";
    private static final String SCHEMA = "TEST_SCHEMA";
    private static final int ROW_COUNT = 30;

    private static FRL frl;
    private static JDBCService service;

    @BeforeAll
    public static void beforeAll() throws Exception {
        frl = new FRL(Options.NONE, FDBTestEnvironment.randomClusterFile(), false);
        service = new JDBCService(frl);
        sys("DROP DATABASE IF EXISTS \"" + TEST_DB + "\"");
        sys("DROP SCHEMA TEMPLATE IF EXISTS " + TEMPLATE);
        sys("CREATE SCHEMA TEMPLATE " + TEMPLATE +
                " CREATE TABLE t1 (id bigint, name string, PRIMARY KEY(id))");
        sys("CREATE DATABASE \"" + TEST_DB + "\"");
        sys("CREATE SCHEMA \"" + TEST_DB + "/" + SCHEMA + "\" WITH TEMPLATE " + TEMPLATE);
        for (int i = 0; i < ROW_COUNT; i++) {
            frl.execute(TEST_DB, SCHEMA, "INSERT INTO t1 VALUES (" + i + ", 'name" + i + "')", null, Options.NONE);
        }
    }

    @AfterAll
    public static void afterAll() throws Exception {
        if (frl != null) {
            try {
                sys("DROP DATABASE IF EXISTS \"" + TEST_DB + "\"");
                sys("DROP SCHEMA TEMPLATE IF EXISTS " + TEMPLATE);
            } finally {
                frl.close();
            }
        }
    }

    private static void sys(String sql) throws Exception {
        frl.update(SYS_DB, RelationalKeyspaceProvider.CATALOG, sql, Options.NONE);
    }

    private static final class Collector<T> implements StreamObserver<T> {
        private final List<T> values = new ArrayList<>();
        private final List<Throwable> errors = new ArrayList<>();
        private int completed;

        @Override
        public void onNext(T value) {
            values.add(value);
        }

        @Override
        public void onError(Throwable t) {
            errors.add(t);
        }

        @Override
        public void onCompleted() {
            completed++;
        }
    }

    @Test
    public void scanCompletesWithoutTrailingError() {
        // BUG AQA-94: FRL.scan returns the result set after closing its connection, so closing it in JDBCService.scan
        // fails and onError is called after onCompleted. Spec: io.grpc.stub.StreamObserver#onCompleted javadoc ("May
        // only be called once and if called it must be the last method called").
        // a successful scan sends its rows and completes, and never calls onError after onCompleted
        final Collector<ScanResponse> observer = new Collector<>();
        service.scan(ScanRequest.newBuilder().setDatabase(TEST_DB).setSchema(SCHEMA).setTableName("T1")
                .setKeySet(KeySet.getDefaultInstance()).build(), observer);
        assertEquals(1, observer.values.size());
        assertEquals(ROW_COUNT, observer.values.get(0).getResultSet().getRowCount());
        assertEquals(1, observer.completed);
        assertEquals(List.of(), observer.errors);
    }

    private static TransactionalRequest executeRequest(String sql) {
        return TransactionalRequest.newBuilder().setExecuteRequest(StatementRequest.newBuilder()
                .setDatabase(TEST_DB).setSchema(SCHEMA).setSql(sql).build()).build();
    }
}
