/*
 * DelegatingVisitorAutoQATest.java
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

package com.apple.foundationdb.relational.recordlayer.query;

import com.apple.foundationdb.record.PlanHashable;
import com.apple.foundationdb.relational.api.ddl.NoOpQueryFactory;
import com.apple.foundationdb.relational.api.metadata.DataType;
import com.apple.foundationdb.relational.generated.RelationalLexer;
import com.apple.foundationdb.relational.generated.RelationalParser;
import com.apple.foundationdb.relational.recordlayer.ddl.NoOpMetadataOperationsFactory;
import com.apple.foundationdb.relational.recordlayer.metadata.RecordLayerColumn;
import com.apple.foundationdb.relational.recordlayer.metadata.RecordLayerSchemaTemplate;
import com.apple.foundationdb.relational.recordlayer.metadata.RecordLayerTable;
import com.apple.foundationdb.relational.recordlayer.query.visitors.BaseVisitor;
import com.apple.foundationdb.relational.recordlayer.query.visitors.TypedVisitor;
import org.antlr.v4.runtime.CommonTokenStream;
import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.Test;

import javax.annotation.Nonnull;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.net.URI;
import java.util.ArrayList;
import java.util.List;

@SuppressWarnings("checkstyle:AbbreviationAsWordInName")
public class DelegatingVisitorAutoQATest {

    @Nonnull
    private static RecordLayerSchemaTemplate generateMetadata() {
        return RecordLayerSchemaTemplate
                .newBuilder()
                .addTable(
                        RecordLayerTable
                                .newBuilder(false)
                                .addColumn(
                                        RecordLayerColumn
                                                .newBuilder()
                                                .setName("R")
                                                .setDataType(DataType.Primitives.INTEGER.type())
                                                .build())
                                .setName("table1")
                                .build())
                .build();
    }

    @Nonnull
    private static BaseVisitor createBaseVisitor(@Nonnull String query) {
        return new BaseVisitor(
                new MutablePlanGenerationContext(PreparedParams.empty(), PlanHashable.PlanHashMode.VC0, query, query, 42,
                        QueryEvaluationConstants.empty()),
                generateMetadata(), NoOpQueryFactory.INSTANCE, NoOpMetadataOperationsFactory.INSTANCE,
                URI.create("/FDB/FRL1"), false);
    }

    @Nonnull
    private static List<Method> typedVisitorMethods() {
        final List<Method> methods = new ArrayList<>();
        for (Method method : TypedVisitor.class.getMethods()) {
            if (Modifier.isAbstract(method.getModifiers()) && method.getParameterCount() == 1) {
                methods.add(method);
            }
        }
        return methods;
    }

    @Test
    void baseVisitorVisitFunctionSpecificationDoesNotOverflow() {
        // BUG AQA-96: BaseVisitor.visitFunctionSpecification delegates to DdlVisitor, which does not override it, so
        // DelegatingVisitor sends it back to BaseVisitor until StackOverflowError. Spec: TypedVisitor javadoc ("provide
        // an implementation of it in the corresponding specialized visitor").
        // BaseVisitor.visitFunctionSpecification routes to DdlVisitor, which must implement it
        final var query = "FUNCTION f(IN a BIGINT) RETURNS BIGINT LANGUAGE SQL";
        final var visitor = createBaseVisitor(query);
        final var parser = new RelationalParser(new CommonTokenStream(new RelationalLexer(new CaseInsensitiveCharStream(query))));
        final var context = parser.functionSpecification();
        Assertions.assertThat(parser.getNumberOfSyntaxErrors()).isZero();
        Assertions.assertThatCode(() -> {
            try {
                visitor.visitFunctionSpecification(context);
            } catch (RuntimeException ignored) {
                // a regular error is acceptable; only infinite recursion is not
            }
        }).doesNotThrowAnyException();
    }
}
