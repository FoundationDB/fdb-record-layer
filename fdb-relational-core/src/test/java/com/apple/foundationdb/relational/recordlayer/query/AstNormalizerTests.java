/*
 * AstNormalizerTests.java
 *
 * This source file is part of the FoundationDB open source project
 *
 * Copyright 2015-2023 Apple Inc. and the FoundationDB project authors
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

import com.apple.foundationdb.record.Bindings;
import com.apple.foundationdb.record.PlanHashable;
import com.apple.foundationdb.record.RecordMetaDataProto;
import com.apple.foundationdb.record.query.plan.cascades.CallSiteArguments;
import com.apple.foundationdb.record.query.plan.cascades.Quantifier;
import com.apple.foundationdb.record.query.plan.cascades.RawSqlFunction;
import com.apple.foundationdb.record.query.plan.cascades.expressions.RelationalExpression;
import com.apple.foundationdb.relational.api.EmbeddedRelationalArray;
import com.apple.foundationdb.relational.api.EmbeddedRelationalStruct;
import com.apple.foundationdb.relational.api.Options;
import com.apple.foundationdb.relational.api.RelationalStruct;
import com.apple.foundationdb.relational.generated.RelationalParser;
import com.apple.foundationdb.relational.api.exceptions.UncheckedRelationalException;
import com.apple.foundationdb.relational.api.exceptions.RelationalException;
import com.apple.foundationdb.relational.api.metadata.DataType;
import com.apple.foundationdb.relational.api.metadata.SchemaTemplate;
import com.apple.foundationdb.relational.recordlayer.metadata.RecordLayerColumn;
import com.apple.foundationdb.relational.recordlayer.metadata.RecordLayerInvokedRoutine;
import com.apple.foundationdb.relational.recordlayer.metadata.RecordLayerSchemaTemplate;
import com.apple.foundationdb.relational.recordlayer.metadata.RecordLayerTable;
import com.apple.foundationdb.relational.recordlayer.query.cache.QueryCacheKey;
import com.apple.foundationdb.relational.recordlayer.query.functions.CompiledSqlFunction;
import com.apple.foundationdb.relational.recordlayer.util.Hex;
import com.apple.foundationdb.relational.util.Assert;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.protobuf.ByteString;
import com.google.protobuf.DynamicMessage;
import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import java.sql.SQLException;
import java.time.Duration;
import java.util.Base64;
import java.util.EnumSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static com.apple.foundationdb.relational.recordlayer.query.OrderedLiteral.constantId;

/**
 * This tests different aspects of quick AST hashing of {@link AstNormalizer}. Namely:
 * <ul>
 *     <li>canonical equivalence of queries with minor lexical differences.</li>
 *     <li>literal stripping</li>
 *     <li>integration of prepared parameters and stripped literals</li>
 *     <li>processing of execution parameters (limit and continuation)</li>
 *     <li>identifying query caching flags correctly</li>
 *     <li>documentation of expected failures, e.g. hashing syntactically incorrect query</li>
 *     <li>documentation of expected behaviors, e.g. not doing constant folding</li>
 *     <li>documentation of handling IN predicate with all-const in-list and  some-const in-list</li>
 *     <li>documentation of how compilable, temporary SQL functions are accumulated to become part of the cache key auxiliary
 *     metadata of the normalized result of any subsequent SQL statement</li>
 *     <li>documentation of handling compilable, temporary SQL functions, and how literal stripping is scoped to the
 *     name of the function</li>
 *     <li>documentation of comment handling, though a broader suite of tests appears in {@link QueryParserTests}</li>
 * </ul>
 */
public class AstNormalizerTests {

    @Nonnull
    private static final RecordLayerSchemaTemplate fakeSchemaTemplate = RecordLayerSchemaTemplate
            .newBuilder()
            .setName("testTemplate")
            .addTable(RecordLayerTable
                    .newBuilder(false)
                    .setName("testTable")
                    .addColumn(RecordLayerColumn
                            .newBuilder()
                            .setName("testColumn")
                            .setDataType(DataType.Primitives.BOOLEAN.type())
                            .build())
                    .build())
            .build();

    @Nonnull
    private static final PlannerConfiguration plannerConfiguration = PlannerConfiguration.ofAllAvailableIndexes();

    @Nonnull
    private static final QueryEvaluationConstants evaluationConstants = QueryEvaluationConstants.empty();

    private static void validate(@Nonnull final String query,
                                 @Nonnull final String expectedCanonicalRepresentation) throws RelationalException {
        validate(List.of(query), PreparedParams.empty(), expectedCanonicalRepresentation);
    }

    private static void validate(@Nonnull final String query,
                                 @Nonnull final PreparedParams preparedStatementParameters,
                                 @Nonnull final String expectedCanonicalRepresentation) throws RelationalException {
        validate(List.of(query), preparedStatementParameters, expectedCanonicalRepresentation);
    }

    private static void validate(@Nonnull final List<String> queries,
                                 @Nonnull final String expectedCanonicalRepresentation) throws RelationalException {
        validate(queries, PreparedParams.empty(), expectedCanonicalRepresentation, queries.stream().map(q -> Map.<String, Object>of()).collect(Collectors.toList()));
    }

    private static void validate(@Nonnull final List<String> queries,
                                 @Nonnull final PreparedParams preparedStatementParameters,
                                 @Nonnull final String expectedCanonicalRepresentation) throws RelationalException {
        validate(queries, preparedStatementParameters, expectedCanonicalRepresentation, queries.stream().map(q -> Map.<String, Object>of()).collect(Collectors.toList()));
    }

    private static void validate(@Nonnull final String query,
                                 @Nonnull final String expectedCanonicalRepresentation,
                                 @Nonnull final Map<String, Object> expectedParameters) throws RelationalException {
        validate(List.of(query), PreparedParams.empty(), expectedCanonicalRepresentation, List.of(expectedParameters));
    }

    private static void validate(@Nonnull final String query,
                                 @Nonnull final PreparedParams preparedStatementParameters,
                                 @Nonnull final String expectedCanonicalRepresentation,
                                 @Nonnull final Map<String, Object> expectedParameters) throws RelationalException {
        validate(List.of(query), preparedStatementParameters, expectedCanonicalRepresentation, List.of(expectedParameters));
    }

    private static void validate(@Nonnull final List<String> queries,
                                 @Nonnull final String expectedCanonicalRepresentation,
                                 @Nonnull final List<Map<String, Object>> expectedParameters) throws RelationalException {
        validate(queries, PreparedParams.empty(), expectedCanonicalRepresentation, expectedParameters, null);
    }

    private static void validate(@Nonnull final List<String> queries,
                                 @Nonnull final PreparedParams preparedStatementParameters,
                                 @Nonnull final String expectedCanonicalRepresentation,
                                 @Nonnull final List<Map<String, Object>> expectedParameters) throws RelationalException {
        validate(queries, preparedStatementParameters, expectedCanonicalRepresentation, expectedParameters, null);
    }

    private static void validate(@Nonnull final String query,
                                 @Nonnull final String expectedCanonicalRepresentation,
                                 @Nonnull final Map<String, Object> expectedParameters,
                                 @Nullable final String expectedContinuation) throws RelationalException {
        validate(List.of(query), PreparedParams.empty(), expectedCanonicalRepresentation, List.of(expectedParameters), expectedContinuation, -1);
    }

    private static void validate(@Nonnull final String query,
                                 @Nonnull final PreparedParams preparedStatementParameters,
                                 @Nonnull final String expectedCanonicalRepresentation,
                                 @Nonnull final Map<String, Object> expectedParameters,
                                 @Nullable final String expectedContinuation) throws RelationalException {
        validate(List.of(query), preparedStatementParameters, expectedCanonicalRepresentation, List.of(expectedParameters), expectedContinuation, -1);
    }

    private static void validate(@Nonnull final List<String> queries,
                                 @Nonnull final String expectedCanonicalRepresentation,
                                 @Nonnull final List<Map<String, Object>> expectedParameters,
                                 @Nullable final String expectedContinuation) throws RelationalException {
        validate(queries, PreparedParams.empty(), expectedCanonicalRepresentation, expectedParameters, expectedContinuation, -1);
    }

    private static void validate(@Nonnull final List<String> queries,
                                 @Nonnull final PreparedParams preparedStatementParameters,
                                 @Nonnull final String expectedCanonicalRepresentation,
                                 @Nonnull final List<Map<String, Object>> expectedParameters,
                                 @Nullable final String expectedContinuation) throws RelationalException {
        validate(queries, preparedStatementParameters, expectedCanonicalRepresentation, expectedParameters, expectedContinuation, -1);
    }

    private static void validate(@Nonnull final String query,
                                 @Nonnull final String expectedCanonicalRepresentation,
                                 @Nonnull final Map<String, Object> expectedParameters,
                                 int limit) throws RelationalException {
        validate(List.of(query), PreparedParams.empty(), expectedCanonicalRepresentation, List.of(expectedParameters), null, limit);
    }

    private static void validate(@Nonnull final String query,
                                 @Nonnull final PreparedParams preparedStatementParameters,
                                 @Nonnull final String expectedCanonicalRepresentation,
                                 @Nonnull final Map<String, Object> expectedParameters,
                                 int limit) throws RelationalException {
        validate(List.of(query), preparedStatementParameters, expectedCanonicalRepresentation, List.of(expectedParameters), null, limit);
    }

    private static void validate(@Nonnull final List<String> queries,
                                 @Nonnull final String expectedCanonicalRepresentation,
                                 @Nonnull final List<Map<String, Object>> expectedParameters,
                                 int limit) throws RelationalException {
        validate(queries, PreparedParams.empty(), expectedCanonicalRepresentation, expectedParameters, null, limit);
    }

    private static void validate(@Nonnull final List<String> queries,
                                 @Nonnull final PreparedParams preparedStatementParameters,
                                 @Nonnull final String expectedCanonicalRepresentation,
                                 @Nonnull final List<Map<String, Object>> expectedParameters,
                                 int limit) throws RelationalException {
        validate(queries, preparedStatementParameters, expectedCanonicalRepresentation, expectedParameters, null, limit);
    }

    private static void validate(@Nonnull final List<String> queries,
                                 @Nonnull final PreparedParams preparedParameters,
                                 @Nonnull final String expectedCanonicalRepresentation,
                                 @Nonnull final List<Map<String, Object>> expectedParametersList,
                                 @Nullable final String expectedContinuation,
                                 int limit) throws RelationalException {
        validate(queries, preparedParameters, expectedCanonicalRepresentation, expectedParametersList, expectedContinuation, limit, null);
    }

    private static void validate(@Nonnull final List<String> queries,
                                 @Nonnull final PreparedParams preparedParameters,
                                 @Nonnull final String expectedCanonicalRepresentation,
                                 @Nonnull final List<Map<String, Object>> expectedParametersList,
                                 @Nullable final String expectedContinuation,
                                 int limit,
                                 @Nullable EnumSet<AstNormalizer.NormalizationResult.QueryCachingFlags> queryCachingFlags) throws RelationalException {
        validate(queries, preparedParameters, expectedCanonicalRepresentation, expectedParametersList, expectedContinuation, limit, queryCachingFlags, null);
    }

    private static void validate(@Nonnull final List<String> queries,
                                 @Nonnull final PreparedParams preparedParameters,
                                 @Nonnull final String expectedCanonicalRepresentation,
                                 @Nonnull final List<Map<String, Object>> expectedParametersList,
                                 @Nullable final String expectedContinuation,
                                 int limit,
                                 @Nullable EnumSet<AstNormalizer.NormalizationResult.QueryCachingFlags> queryCachingFlags,
                                 @Nullable Map<Options.Name, Object> queryOptions) throws RelationalException {
        final var schemaTemplates = ImmutableList.<SchemaTemplate>builder();
        // test all queries against the same schema template.
        queries.forEach(ignored -> schemaTemplates.add(fakeSchemaTemplate));
        validate(queries, preparedParameters, expectedCanonicalRepresentation, expectedParametersList, expectedContinuation,
                limit, queryCachingFlags, queryOptions, schemaTemplates.build(), "");
    }

    private static void validate(@Nonnull final List<String> queries,
                                 @Nonnull final PreparedParams preparedParameters,
                                 @Nonnull final String expectedCanonicalRepresentation,
                                 @Nonnull final List<Map<String, Object>> expectedParametersList,
                                 @Nullable final String expectedContinuation,
                                 int limit,
                                 @Nullable EnumSet<AstNormalizer.NormalizationResult.QueryCachingFlags> queryCachingFlags,
                                 @Nullable Map<Options.Name, Object> queryOptions,
                                 @Nonnull final List<SchemaTemplate> schemaTemplates,
                                 @Nonnull final String auxiliaryMetadata) throws RelationalException {
        Assert.thatUnchecked(!queries.isEmpty());
        Assert.thatUnchecked(queries.size() == expectedParametersList.size());
        Integer queryHash = null;
        QueryCacheKey queryCacheKey = null;
        for (int i = 0; i < queries.size(); i++) {
            final var query = queries.get(i);
            final var expectedParameters = expectedParametersList.get(i);
            final var hashResults = AstNormalizer.normalizeAst(schemaTemplates.get(i), QueryParser.parse(query),
                    PreparedParams.copyOf(preparedParameters), plannerConfiguration, false,
                    PlanHashable.PlanHashMode.VC0, query, evaluationConstants);
            Assertions.assertThat(hashResults.getQueryCacheKey().getCanonicalQueryString()).isEqualTo(expectedCanonicalRepresentation);
            Assertions.assertThat(hashResults.getQueryCacheKey().getAuxiliaryMetadata()).isEqualTo(auxiliaryMetadata);
            final var execParams = hashResults.getQueryExecutionContext();
            final var evaluationContext = execParams.getEvaluationContext();
            final var constantBindingName = Bindings.Internal.CONSTANT.bindingName(Quantifier.constant().getId());
            if (evaluationContext.getBindings().containsBinding(constantBindingName)) {
                final var binding = evaluationContext.getBinding(constantBindingName);
                compareBindings(binding, expectedParameters);
            } else {
                if (!expectedParameters.isEmpty()) {
                    Assertions.fail(String.format(Locale.ROOT, "expected '%s' parameters, actual parameters is however empty", expectedParameters));
                }
            }
            if (expectedContinuation != null) {
                Assertions.assertThat(Base64.getEncoder().encodeToString(execParams.getContinuation())).isEqualTo(expectedContinuation);
            }
            if (limit != -1) {
                final var actualLimit = execParams.getExecutionPropertiesBuilder().getReturnedRowLimit();
                Assertions.assertThat(actualLimit).isEqualTo(limit);
            }
            // verify that all queries share exactly the same hash code.
            if (queryHash == null) {
                queryHash = hashResults.getQueryCacheKey().hashCode();
            } else {
                Assertions.assertThat(queryHash).isEqualTo(hashResults.getQueryCacheKey().hashCode());
            }
            // verify that all queries are Object.equals == true
            if (queryCacheKey == null) {
                queryCacheKey = hashResults.getQueryCacheKey();
            } else {
                Assertions.assertThat(queryCacheKey).isEqualTo(hashResults.getQueryCacheKey());
            }
            // verify query caching flags, if explicitly expected in the test.
            if (queryCachingFlags != null) {
                Assertions.assertThat(hashResults.getQueryCachingFlags()).isEqualTo(queryCachingFlags);
            }
            if (queryOptions != null) {
                for (final var expectedOption : queryOptions.entrySet()) {
                    final Object actualOption = hashResults.getQueryOptions().getOption(expectedOption.getKey());
                    Assertions.assertThat(actualOption).isNotNull();
                    Assertions.assertThat(actualOption).isEqualTo(expectedOption.getValue());
                }
            }
        }
    }

    private static void shouldFail(@Nonnull final String query, @Nonnull final String errorMessage) {
        try {
            AstNormalizer.normalizeAst(fakeSchemaTemplate, QueryParser.parse(query),
                    PreparedParams.empty(), plannerConfiguration, false,
                    PlanHashable.PlanHashMode.VC0, query, evaluationConstants);
            Assertions.fail(String.format(Locale.ROOT, "expected %s to fail with %s, but it succeeded!", query, errorMessage));
        } catch (RelationalException | UncheckedRelationalException e) {
            Assertions.assertThat(e.getMessage()).contains(errorMessage);
        }
    }

    private static void validateNotSameHash(@Nonnull final String query1,
                                            @Nonnull final String query2) throws RelationalException {
        validateNotSameHash(query1, query2, PreparedParams.empty());
    }

    private static void validateNotSameHash(@Nonnull final String query1,
                                            @Nonnull final String query2,
                                            @Nonnull PreparedParams preparedParams) throws RelationalException {
        validateNotSameHash(query1, preparedParams, query2, preparedParams);
    }

    private static void validateNotSameHash(@Nonnull final String query1,
                                            @Nonnull PreparedParams preparedParams1,
                                            @Nonnull final String query2,
                                            @Nonnull PreparedParams preparedParams2) throws RelationalException {

        final var result1 = AstNormalizer.normalizeAst(fakeSchemaTemplate, QueryParser.parse(query1),
                PreparedParams.copyOf(preparedParams1), plannerConfiguration, false,
                PlanHashable.PlanHashMode.VC0, query1, evaluationConstants);
        final var result2 = AstNormalizer.normalizeAst(fakeSchemaTemplate, QueryParser.parse(query2),
                PreparedParams.copyOf(preparedParams2), plannerConfiguration, false,
                PlanHashable.PlanHashMode.VC0, query2, evaluationConstants);
        Assertions.assertThat(result1.getQueryCacheKey().hashCode()).isNotEqualTo(result2.getQueryCacheKey().hashCode());
    }

    private static void validateNotEqual(@Nonnull final String query1,
                                         @Nonnull final String query2) throws RelationalException {
        validateNotEqual(query1, query2, PreparedParams.empty());
    }

    private static void validateNotEqual(@Nonnull final String query1,
                                         @Nonnull final String query2,
                                         @Nonnull PreparedParams preparedParams) throws RelationalException {
        final var result1 = AstNormalizer.normalizeAst(fakeSchemaTemplate, QueryParser.parse(query1),
                PreparedParams.copyOf(preparedParams), plannerConfiguration, false,
                PlanHashable.PlanHashMode.VC0, query1, evaluationConstants);
        final var result2 = AstNormalizer.normalizeAst(fakeSchemaTemplate, QueryParser.parse(query2),
                PreparedParams.copyOf(preparedParams), plannerConfiguration, false,
                PlanHashable.PlanHashMode.VC0, query2, evaluationConstants);
        Assertions.assertThat(result1.getQueryCacheKey()).isNotEqualTo(result2.getQueryCacheKey());
    }

    private static void validateNotEqual(@Nonnull final String query1,
                                         @Nonnull final RecordLayerSchemaTemplate schemaTemplate1,
                                         @Nonnull final String query2,
                                         @Nonnull final RecordLayerSchemaTemplate schemaTemplate2,
                                         @Nonnull PreparedParams preparedParams) throws RelationalException {
        final var result1 = AstNormalizer.normalizeAst(schemaTemplate1, QueryParser.parse(query1),
                PreparedParams.copyOf(preparedParams), plannerConfiguration, false,
                PlanHashable.PlanHashMode.VC0, query1, evaluationConstants);
        final var result2 = AstNormalizer.normalizeAst(schemaTemplate2, QueryParser.parse(query2),
                PreparedParams.copyOf(preparedParams), plannerConfiguration, false,
                PlanHashable.PlanHashMode.VC0, query2, evaluationConstants);
        Assertions.assertThat(result1.getQueryCacheKey()).isNotEqualTo(result2.getQueryCacheKey());
    }

    private static void compareDynamicMessage(@Nonnull DynamicMessage message,
                                              @Nonnull RelationalStruct struct,
                                              @Nonnull Supplier<String> description) {

        final var descriptor = message.getDescriptorForType();
        final var expectedMessageBuilder = DynamicMessage.newBuilder(descriptor);
        try {
            for (final var field : ((DataType.StructType)struct.getRelationalMetaData()).getFields()) {
                final var fieldDescriptor = descriptor.findFieldByName(field.getName());
                Assertions.assertThat(fieldDescriptor).as(description).isNotNull();
                expectedMessageBuilder.setField(fieldDescriptor, struct.getObject(field.getName()));
            }
        } catch (SQLException e) {
            Assertions.fail(e);
        }
        Assertions.assertThat(message).as(description).isEqualTo(expectedMessageBuilder.build());
    }

    @SuppressWarnings("unchecked")
    private static void compareBindings(@Nonnull final Object actual, @Nonnull final Object expected) {
        Assertions.assertThat(actual instanceof Map).isTrue();
        Assertions.assertThat(expected instanceof Map).isTrue();
        final var actualMap = (Map<String, Object>) actual;
        final var expectedMap = (Map<String, Object>) expected;
        Assertions.assertThat(actualMap.size()).isEqualTo(expectedMap.size());
        for (final var actualEntry : actualMap.entrySet()) {
            final var actualObject = actualEntry.getValue();
            final var expectedObject = expectedMap.get(actualEntry.getKey());
            final Supplier<String> descriptionSupplier = () -> String.format("checking constants %s", actualMap.keySet());
            Assertions.assertThat(expectedObject).as(descriptionSupplier).isNotNull();

            if (expectedObject instanceof RelationalStruct expectedStruct) {
                Assertions.assertThat(actualObject).isInstanceOf(DynamicMessage.class);
                compareDynamicMessage((DynamicMessage)actualObject, expectedStruct, descriptionSupplier);
            } else {
                Assertions.assertThat(actualObject).as(descriptionSupplier).isEqualTo(expectedObject);
            }
        }
    }

    @Nonnull
    private static java.sql.Array toArrayParameter(List<Object> elements) throws SQLException {
        return EmbeddedRelationalArray.newBuilder().addAll(elements.toArray()).build();
    }

    @Nonnull
    private static RecordLayerSchemaTemplate schemaTemplateWithFunction(@Nonnull final RecordLayerSchemaTemplate schemaTemplate,
                                                                        @Nonnull final String name,
                                                                        @Nonnull final String functionDdl,
                                                                        boolean isTemporary) throws RelationalException {
        final String canonicalFunctionDdl;
        if (isTemporary) {
            final var normalizer = AstNormalizer.normalizeAst(schemaTemplate, QueryParser.parse(functionDdl), PreparedParams.empty(),
                    plannerConfiguration, false,
                    PlanHashable.PlanHashMode.VC0, functionDdl, evaluationConstants);
            canonicalFunctionDdl = normalizer.getQueryCacheKey().getCanonicalQueryString();
        } else {
            canonicalFunctionDdl = functionDdl;
        }

        return Assert.castUnchecked(schemaTemplate, RecordLayerSchemaTemplate.class).toBuilder()
                .addInvokedRoutine(RecordLayerInvokedRoutine.newBuilder()
                        .setName(name)
                        .setTemporary(isTemporary)
                        .setDescription(functionDdl)
                        .setNormalizedDescription(canonicalFunctionDdl)
                        // invoking the compiled routine should only happen during plan generation.
                        .withUserDefinedFunctionProvider(ignored -> new CompiledSqlFunction("", List.of(), List.of(),
                                List.of(), Optional.empty(), null, Literals.empty()) {
                            @Nonnull
                            @Override
                            public RecordMetaDataProto.PUserDefinedFunction toProto() {
                                throw new UnsupportedOperationException("unexpected call");
                            }

                            @Nonnull
                            @Override
                            protected RelationalExpression encapsulateInternal(@Nonnull final CallSiteArguments arguments) {
                                throw new UnsupportedOperationException("unexpected call");
                            }
                        })
                        .withSerializableFunction(new RawSqlFunction(name, functionDdl))
                        .build())
                .build();
    }

    @Test
    void queryHashWorks() throws Exception {
        validate(List.of(
                        "select * from t1 where col1 = col2",
                        "select * from      t1 where col1     = col2",
                        "select * from \n\n\n\t t1 where \n  col1 = col2"),
                "SELECT * FROM \"T1\" WHERE \"COL1\" = \"COL2\" ");
    }

    @Test
    void queryHashNormalizesKeywordCase() throws Exception {
        // SQL keywords are case-insensitive, so they are upper-cased in the canonical form. Unquoted identifiers
        // fold to upper case; quoted identifiers keep their exact case.
        validate("seleCt * fROm t1 whEre col1 = \"cOl2\"",
                "SELECT * FROM \"T1\" WHERE \"COL1\" = \"cOl2\" ");
    }

    @Test
    void keywordCaseSharesCacheKey() throws Exception {
        // Queries that differ only in keyword case resolve to the same plan-cache entry (validate asserts all
        // queries in the list share an equal cache key and hashCode).
        validate(List.of("select * from t1", "sELEct * frOm t1"), "SELECT * FROM \"T1\" ");
    }

    @Test
    void caseSensitiveUnquotedIdentifiersPreserveCase() throws Exception {
        // With CASE_SENSITIVE_IDENTIFIERS enabled, unquoted identifiers are NOT folded to upper case: their
        // original casing is preserved verbatim in the canonical form (only wrapped in quotes). Keywords, which
        // are always case-insensitive, are still upper-cased.
        final var query = "select Col1, cOL2 from MyTable";
        final var result = AstNormalizer.normalizeAst(fakeSchemaTemplate, QueryParser.parse(query),
                PreparedParams.empty(), plannerConfiguration, true,
                PlanHashable.PlanHashMode.VC0, query, evaluationConstants);
        Assertions.assertThat(result.getQueryCacheKey().getCanonicalQueryString())
                .isEqualTo("SELECT \"Col1\" , \"cOL2\" FROM \"MyTable\" ");
    }

    @Test
    void caseSensitiveQuotedIdentifiersPreserveCase() throws Exception {
        // With CASE_SENSITIVE_IDENTIFIERS enabled, quoted identifiers keep their exact case, exactly as they do
        // when the option is off (quoting already forces case-sensitivity).
        final var query = "select \"Col1\", \"cOL2\" from \"MyTable\"";
        final var result = AstNormalizer.normalizeAst(fakeSchemaTemplate, QueryParser.parse(query),
                PreparedParams.empty(), plannerConfiguration, true,
                PlanHashable.PlanHashMode.VC0, query, evaluationConstants);
        Assertions.assertThat(result.getQueryCacheKey().getCanonicalQueryString())
                .isEqualTo("SELECT \"Col1\" , \"cOL2\" FROM \"MyTable\" ");
    }

    @Test
    void caseSensitiveKeywordCaseIsNormalizedButIdentifierCaseIsNot() throws Exception {
        // Keyword case-insensitivity and identifier case-sensitivity are independent concerns: mixed-case keywords
        // still normalize to upper case, while the quoted and unquoted identifiers keep their original casing.
        final var query = "sELeCt Col1 fROm MyTable whERe Col1 = \"cOl2\"";
        final var result = AstNormalizer.normalizeAst(fakeSchemaTemplate, QueryParser.parse(query),
                PreparedParams.empty(), plannerConfiguration, true,
                PlanHashable.PlanHashMode.VC0, query, evaluationConstants);
        Assertions.assertThat(result.getQueryCacheKey().getCanonicalQueryString())
                .isEqualTo("SELECT \"Col1\" FROM \"MyTable\" WHERE \"Col1\" = \"cOl2\" ");
    }

    @Test
    void caseSensitiveIdentifiersDifferingOnlyInCaseAreDistinct() throws Exception {
        // Because casing is preserved, two queries whose identifiers differ only in case do NOT collapse to the
        // same plan-cache entry when CASE_SENSITIVE_IDENTIFIERS is enabled.
        final var lowerQuery = "select col1 from mytable";
        final var upperQuery = "select COL1 from MYTABLE";
        final var lower = AstNormalizer.normalizeAst(fakeSchemaTemplate, QueryParser.parse(lowerQuery),
                PreparedParams.empty(), plannerConfiguration, true,
                PlanHashable.PlanHashMode.VC0, lowerQuery, evaluationConstants);
        final var upper = AstNormalizer.normalizeAst(fakeSchemaTemplate, QueryParser.parse(upperQuery),
                PreparedParams.empty(), plannerConfiguration, true,
                PlanHashable.PlanHashMode.VC0, upperQuery, evaluationConstants);
        Assertions.assertThat(lower.getQueryCacheKey()).isNotEqualTo(upper.getQueryCacheKey());
        Assertions.assertThat(lower.getQueryCacheKey().hashCode()).isNotEqualTo(upper.getQueryCacheKey().hashCode());
    }

    @Test
    void quotedKeywordCanBeUsedAsIdentifierAndKeepsItsCase() throws Exception {
        // A SQL keyword may be used as an identifier if it is quoted: the leading double-quote makes the lexer
        // match the DOUBLE_QUOTE_ID rule rather than the bare keyword rule, so it is treated as an identifier.
        // Its case is preserved verbatim because CaseInsensitiveCharStream only upper-cases what the lexer matches
        // against (LA), never the token's actual text (getText). Note the keyword is upper-cased but the
        // identifier "select" keeps its exact case.
        final var query = "select \"col\" from \"select\"";
        final var result = AstNormalizer.normalizeAst(fakeSchemaTemplate, QueryParser.parse(query),
                PreparedParams.empty(), plannerConfiguration, true, PlanHashable.PlanHashMode.VC0, query, evaluationConstants);
        Assertions.assertThat(result.getQueryCacheKey().getCanonicalQueryString())
                .isEqualTo("SELECT \"col\" FROM \"select\" ");
        // Quoted identifiers are always case-sensitive, so this holds with the option off too.
        validate(query, "SELECT \"col\" FROM \"select\" ");
    }

    @Test
    void quotedKeywordIdentifiersDifferingOnlyInCaseAreDistinct() throws Exception {
        // Two quoted keyword-named tables that differ only in case are distinct identifiers, hence distinct
        // plan-cache entries (quoting forces case-sensitivity regardless of the CASE_SENSITIVE_IDENTIFIERS option).
        validateNotEqual("select \"col\" from \"select\"", "select \"col\" from \"SELECT\"");
    }

    @Test
    void selectStarFromQuotedKeywordTablePreservesTableCase() throws Exception {
        // The real keyword `select` is upper-cased, but the quoted keyword-named table `"sElECT"` keeps its exact
        // mixed case: the canonicalizer keys off the token type (DOUBLE_QUOTE_ID, an identifier), not the raw
        // characters, so it never confuses the quoted span for the SELECT keyword.
        final var query = "select * from \"sElECT\"";
        final var result = AstNormalizer.normalizeAst(fakeSchemaTemplate, QueryParser.parse(query),
                PreparedParams.empty(), plannerConfiguration, true,
                PlanHashable.PlanHashMode.VC0, query, evaluationConstants);
        Assertions.assertThat(result.getQueryCacheKey().getCanonicalQueryString())
                .isEqualTo("SELECT * FROM \"sElECT\" ");
        // Quoted identifiers are always case-sensitive, so the same holds with the option off.
        validate(query, "SELECT * FROM \"sElECT\" ");
    }

    @Test
    void unquotedKeywordCannotBeUsedAsIdentifier() {
        // Without quoting, a keyword in an identifier position is still lexed as that keyword, so it cannot name a
        // table -- this is a syntax error, not a silently-accepted identifier.
        shouldFail("select col from select", "syntax error");
    }

    @Test
    void commentsAreExcludedFromCanonicalQueryString() throws Exception {
        // Comments are skipped by the lexer and never reach the parse tree, so block, line, multi-line, and
        // leading/trailing comments are all absent from the canonical query string. Every variant below therefore
        // normalizes to exactly the same comment-free canonical string and, consequently, shares the same cache
        // key and hash (asserted by the multi-query validate helper).
        validate(List.of(
                        "select * from t1 where col1 = col2",
                        "select /* pick everything */ * from t1 where col1 = col2",
                        "select * from t1 where col1 = col2 -- trailing comment\n",
                        "select * from t1 where col1 = col2 --no space after the dashes\n",
                        "-- a leading comment\nselect * from t1 where col1 = col2",
                        "select *\n/* this comment\n   spans multiple\n   lines */\nfrom t1 where col1 = col2",
                        "select * from t1 /* comment text that looks like SQL: drop table t1 */ where col1 = col2"),
                "SELECT * FROM \"T1\" WHERE \"COL1\" = \"COL2\" ");
    }

    @Test
    void commentedQuerySharesCanonicalStringAndCacheKeyWithBareQuery() throws RelationalException {
        // Even when a stripped literal is present, a query peppered with comments must normalize to exactly the
        // same canonical string and cache key as the bare query. The cache key derives from the canonical string
        // (not from token positions), so comments cannot influence caching.
        final var bareQuery = "select * from t1 where col1 = 42";
        final var commentedQuery = "select /* cols */ * from t1 /* SELECT ... DROP */ where col1 = 42 -- trailing\n";

        final var bareResult = AstNormalizer.normalizeAst(fakeSchemaTemplate, QueryParser.parse(bareQuery),
                PreparedParams.empty(), plannerConfiguration, false, PlanHashable.PlanHashMode.VC0, bareQuery, evaluationConstants);
        final var commentedResult = AstNormalizer.normalizeAst(fakeSchemaTemplate, QueryParser.parse(commentedQuery),
                PreparedParams.empty(), plannerConfiguration, false, PlanHashable.PlanHashMode.VC0, commentedQuery, evaluationConstants);

        Assertions.assertThat(commentedResult.getQueryCacheKey().getCanonicalQueryString())
                .as("canonical query string must be comment-free")
                .isEqualTo("SELECT * FROM \"T1\" WHERE \"COL1\" = ? ")
                .isEqualTo(bareResult.getQueryCacheKey().getCanonicalQueryString());
        Assertions.assertThat(commentedResult.getQueryCacheKey())
                .as("commented and bare queries must share the same cache key")
                .isEqualTo(bareResult.getQueryCacheKey());
        Assertions.assertThat(commentedResult.getQueryCacheKey().hashCode())
                .as("commented and bare queries must share the same cache key hash")
                .hasSameHashCodeAs(bareResult.getQueryCacheKey());
    }

    @Test
    void commentsDoNotShiftConstantIds() throws Exception {
        //
        // Constant ids are derived from the token index of the literal (see OrderedLiteral.constantId), so anything
        // the lexer emits ahead of a literal shifts the id of that literal and of every literal after it. Comments
        // must therefore be skipped outright rather than routed to a hidden channel: a hidden-channel token is still
        // emitted and still advances the token index, which would leave a commented query with the same cache key as
        // the bare query but with its constants bound under different ids. A plan cached for one would then look up
        // constants the other never bound, so the ids are pinned here alongside the key.
        //
        // Comments are placed before, between, and after the literals to make sure no position shifts anything.
        //
        validate(List.of(
                        "select * from t1 where col1 = 42 and col2 = 43",
                        "select /* leading */ * from t1 where col1 = 42 /* between */ and col2 = 43",
                        "-- leading line comment\nselect * from t1 where col1 = 42 and col2 = 43 -- trailing\n",
                        "select *\n/* multi\n   line */\nfrom t1 where col1 = 42 and col2 = 43"),
                "SELECT * FROM \"T1\" WHERE \"COL1\" = ? AND \"COL2\" = ? ",
                List.of(Map.of(constantId(7), 42, constantId(11), 43),
                        Map.of(constantId(7), 42, constantId(11), 43),
                        Map.of(constantId(7), 42, constantId(11), 43),
                        Map.of(constantId(7), 42, constantId(11), 43)));
    }

    @Test
    void lineCommentMarkersInsideStringLiteralAreNotStripped() throws Exception {
        //
        // A '--' or '#' inside a string literal is literal content, not a comment: the whole string, comment
        // markers and all, must survive verbatim as the stripped constant rather than being truncated.
        //
        validate("select '-- not a comment' from t1 where col1 = 'trailing # not a comment'",
                "SELECT ? FROM \"T1\" WHERE \"COL1\" = ? ",
                Map.of(constantId(1), "-- not a comment",
                        constantId(7), "trailing # not a comment"));
    }

    @Test
    void blockCommentMarkersInsideStringLiteralAreNotStripped() throws Exception {
        //
        // Likewise, a '/* ... */' sequence inside a string literal is data, not a comment; the embedded closing
        // '*/' must not terminate anything and the literal must be preserved in full.
        //
        validate("select 'a /* still */ here' from t1",
                "SELECT ? FROM \"T1\" ",
                Map.of(constantId(1), "a /* still */ here"));
    }

    @Test
    void queryHashingWithParametersWorks() throws RelationalException {
        validate(List.of(
                        "select * from t1 where col1 = 30 and col3 = 90",
                        "select * from      t1 where col1     = 60 and col3 = -4556"),
                "SELECT * FROM \"T1\" WHERE \"COL1\" = ? AND \"COL3\" = ? ",
                List.of(Map.of(constantId(7), 30, constantId(11), 90),
                        Map.of(constantId(7), 60, constantId(11), -4556)));
    }

    @Test
    void queryHashingWithParametersWorksDifferentTypes() throws RelationalException {
        validate(List.of(
                        "select a, 40 from t1 where col1 = 30 and col3 = 90",
                        "select a, 'hello' from      t1 where col1     = 60 and col3 = -4556"),
                "SELECT \"A\" , ? FROM \"T1\" WHERE \"COL1\" = ? AND \"COL3\" = ? ",
                List.of(Map.of(constantId(3), 40, constantId(9), 30, constantId(13), 90),
                        Map.of(constantId(3), "hello", constantId(9), 60, constantId(13), -4556)));
    }

    @Test
    void hashingDoesNotPerformConstantFolding() throws RelationalException {
        validate(List.of(
                        "select 3 + 40 from t1",
                        "select 'hello' + 'world' from      t1"),
                "SELECT ? + ? FROM \"T1\" ",
                List.of(Map.of(constantId(1), 3, constantId(3), 40),
                        Map.of(constantId(1), "hello", constantId(3), "world")));
    }

    @Test
    void stripBooleanLiteral() throws RelationalException {
        validate("select false, true from t1 where false",
                "SELECT ? , ? FROM \"T1\" WHERE ? ",
                Map.of(constantId(1), false,
                        constantId(3), true,
                        constantId(7), false));
    }

    @Test
    void stripStringLiteral() throws RelationalException {
        validate("select 'hello', 'wOrLd' from t1 where col1 in ('foo', 'bar')",
                "SELECT ? , ? FROM \"T1\" WHERE \"COL1\" IN ( [ ] ) ",
                Map.of(constantId(1), "hello",
                        constantId(3), "wOrLd",
                        constantId(9), List.of("foo", "bar")));
    }

    /**
     * The stripped literal is the constant the plan cache is keyed on and later bound with, so it has
     * to decode the way {@code ExpressionVisitor.visitStringLiteral} does. A literal that caches
     * differently from the way it evaluates is a cache that answers with the wrong constant.
     */
    @Test
    void stripStringLiteralWithEscapedQuote() throws RelationalException {
        validate("select 'it''s', '''' from t1",
                "SELECT ? , ? FROM \"T1\" ",
                Map.of(constantId(1), "it's",
                        constantId(3), "'"));
    }

    /**
     * Adjacent literals are separate tokens and concatenate. {@code getText()} renders this run
     * identically to {@code 'a''b'}, which is why the stripping works from the tokens.
     */
    @Test
    void stripAdjacentStringLiterals() throws RelationalException {
        validate("select 'a' 'b' from t1",
                "SELECT ? FROM \"T1\" ",
                Map.of(constantId(1), "ab"));
    }

    @Test
    void stripDecimalLiteral() throws RelationalException {
        validate("select 1, 2.3, 4.5f, -8, -9.1, -2.3f from t1",
                "SELECT ? , ? , ? , ? , ? , ? FROM \"T1\" ",
                Map.of(constantId(1), 1,
                        constantId(3), 2.3,
                        constantId(5), 4.5f,
                        constantId(7), -8,
                        constantId(10), -9.1,
                        constantId(13), -2.3f));
    }

    @Test
    void stripHexadecimalLiteral() throws RelationalException {
        validate("select X'0A0B' from t1",
                "SELECT ? FROM \"T1\" ",
                Map.of(constantId(1), ByteString.copyFrom(Hex.decodeHex("0a0b"))));
    }

    @Test
    void stripBase64Literal() throws RelationalException {
        validate("select B64'yv4=' from t1",
                "SELECT ? FROM \"T1\" ",
                Map.of(constantId(1), ByteString.copyFrom(Hex.decodeHex("cafe"))));
    }

    @Test
    void parseInPredicateAllConstants() throws Exception {
        // although these queries have different number of arguments in their in-predicate
        // they are treated as equivalent because Cascades will plan them the same way
        // since the LHS of the in-predicate is composed of simple constants.
        // moreover, the binding will contain _one_ element which is an array of _all_ constants.
        validate(List.of("select * from t1 where col1 in (10, 100, 1000)",
                        "select * from t1 where col1 in (20,   200)",
                        "select * from t1 where col1 in (30,   300.0,    3000.1)"),
                "SELECT * FROM \"T1\" WHERE \"COL1\" IN ( [ ] ) ",
                List.of(Map.of(constantId(7), List.of(10, 100, 1000)),
                        Map.of(constantId(7), List.of(20, 200)),
                        Map.of(constantId(7), List.of(30, 300.0, 3000.1))));
    }

    @Test
    void parseInPredicateSomeConstants() throws Exception {
        // if the in predicate LHS is not composed of simple constants, then we generate a strip
        // the literals and add them _individually_ to the literals array.
        validate("select * from t1 where col1 in (10, col2, 1000)",
                "SELECT * FROM \"T1\" WHERE \"COL1\" IN ( ? , \"COL2\" , ? ) ",
                Map.of(constantId(8), 10,
                        constantId(12), 1000));
    }

    @Test
    void parseInPredicateCheckQueriesNotSimilar() throws Exception {
        validateNotSameHash("select * from t1 where col1 in (10, col2, 1000)",
                "select * from t1 where col1 in (10, 100, 1000)");
        validateNotEqual("select * from t1 where col1 in (10, col2, 1000)",
                "select * from t1 where col1 in (10, 100, 1000)");
    }

    @Test
    void parseInPredicateWithConstantExpressionsNoConstantFolding() throws Exception {
        // no constant folding, hashes are different
        validateNotSameHash("select * from t1 where col1 in ( 1 + 1 )",
                "select * from t1 where col1 in ( 2 )");
        validateNotEqual("select * from t1 where col1 in ( 1 + 1 )",
                "select * from t1 where col1 in ( 2 )");
    }

    /**
     * An IN list is represented as an array, and an array cannot hold a NULL element. The rejection lives here, in
     * normalization, rather than with the other semantic checks, because normalization runs for every query while
     * planning is skipped on a plan cache hit. A list holding a NULL shares its canonical query string with the same
     * list without it, so it could otherwise reuse that plan and never be checked.
     */
    @ParameterizedTest
    @ValueSource(strings = {
            "select * from t1 where col1 in (10, null, 1000)",
            "select * from t1 where col1 in (10 + 0, null)",
            "select * from t1 where col1 in (null)",
            "select * from t1 where col1 not in (10, null)",
            "select * from t1 where col1 in (10, col2, null)"
    })
    void parseInPredicateRejectsNull(@Nonnull final String query) {
        Assertions.assertThatThrownBy(() -> validate(query, "unreachable", Map.of()))
                .isInstanceOf(UncheckedRelationalException.class)
                .hasMessageContaining("NULL values are not allowed in the IN list");
    }

    /**
     * Only a bare NULL is rejected. An expression that merely contains a NULL below it has a resolved type, so it is a
     * usable array element and has to keep working.
     */
    @Test
    void parseInPredicateAcceptsTypedNull() throws Exception {
        validate("select * from t1 where col1 in (10, cast(null as bigint))",
                "SELECT * FROM \"T1\" WHERE \"COL1\" IN ( ? , CAST ( NULL AS BIGINT ) ) ",
                Map.of(constantId(8), 10));
    }

    @Test
    void parseInPredicateWithConstantExpressions() throws Exception {
        validate("select * from t1 where col1 in ( 3 + 4 , 5 - 6 )",
                "SELECT * FROM \"T1\" WHERE \"COL1\" IN ( ? + ? , ? - ? ) ",
                Map.of(constantId(8), 3,
                        constantId(10), 4,
                        constantId(12), 5,
                        constantId(14), 6));
    }

    @Test
    void nullIsExcludedFromNormalisation() throws Exception {
        validate("select * from t1 where col1 is null",
                "SELECT * FROM \"T1\" WHERE \"COL1\" IS NULL ");
    }

    @Test
    void isNotNullIsExcludedFromNormalisation() throws Exception {
        validate("select * from t1 where col1 is not null",
                "SELECT * FROM \"T1\" WHERE \"COL1\" IS NOT NULL ");
    }

    @Test
    void parseDdlStatementSetsCorrectCachingFlags() throws Exception {
        // note that the materialised view definition does not set IS_DQL_STATEMENT flag.
        validate(List.of("create schema template aggregate_index_tests_template" +
                        "\n create table t1(id bigint, col1 bigint, col2 bigint, primary key(id))" +
                        "\n create index mv1 as select sum(col2) from t1 where col1 > 42 group by col1"),
                PreparedParams.empty(),
                "CREATE SCHEMA TEMPLATE \"AGGREGATE_INDEX_TESTS_TEMPLATE\"" +
                        " CREATE TABLE \"T1\" ( \"ID\" BIGINT , \"COL1\" BIGINT , \"COL2\" BIGINT , PRIMARY KEY ( \"ID\" ) )" +
                        " CREATE INDEX \"MV1\" AS SELECT SUM ( \"COL2\" ) FROM \"T1\" WHERE \"COL1\" > ? GROUP BY \"COL1\" ",
                List.of(Map.of(constantId(37), 42)),
                null,
                -1,
                EnumSet.of(AstNormalizer.NormalizationResult.QueryCachingFlags.IS_DDL_STATEMENT));
    }

    @Test
    void parseDqlStatementSetsCorrectCachingFlags() throws Exception {
        // note that the materialised view definition does not set IS_DQL_STATEMENT flag.
        validate(List.of("select * from t1 where col1 > 42", "  select * from t1   where   col1 > 42"),
                PreparedParams.empty(),
                "SELECT * FROM \"T1\" WHERE \"COL1\" > ? ",
                List.of(Map.of(constantId(7), 42), Map.of(constantId(7), 42)),
                null,
                -1,
                EnumSet.of(AstNormalizer.NormalizationResult.QueryCachingFlags.IS_DQL_STATEMENT));
    }

    @Test
    void parseDqlStatementWithNoCacheSetsCorrectCachingFlags() throws Exception {
        // (yhatem) note that the materialised view definition does not set IS_DQL_STATEMENT flag.
        validate(List.of("select * from t1 where col1 > 42 options (nocache)", "  select * from t1   where   col1 > 42 options (  nocache    )"),
                PreparedParams.empty(),
                "SELECT * FROM \"T1\" WHERE \"COL1\" > ? ", // note: the canonical representation is irrelevant as the query will be recompiled anyway.
                List.of(Map.of(constantId(7), 42), Map.of(constantId(7), 42)),
                null,
                -1,
                EnumSet.of(AstNormalizer.NormalizationResult.QueryCachingFlags.IS_DQL_STATEMENT,
                        AstNormalizer.NormalizationResult.QueryCachingFlags.WITH_NO_CACHE_OPTION));
    }

    @Test
    void parseAdministrationStatementCorrectCachingFlags() throws Exception {
        // (yhatem) 'show databases' is _not_ using a string literal in the path prefix, that's why we don't pick it up, we should fix that.
        validate(List.of("show databases with prefix /a/b/c", "  show databases   with prefix \n\n\n /a/b/c\t"),
                PreparedParams.empty(),
                "SHOW DATABASES WITH PREFIX \"/A/B/C\" ", // note: this is irrelevant as the query will be recompiled anyway.
                List.of(Map.of(), Map.of()),
                null,
                -1,
                EnumSet.of(AstNormalizer.NormalizationResult.QueryCachingFlags.IS_ADMIN_STATEMENT));
    }

    @Test
    void parseUtilityStatementCorrectCachingFlags() throws Exception {
        validate(List.of("explain select * from t1 where col1 > 42", "  explain select  \t * from    t1 \n\n where col1 > 42   \n\n"),
                PreparedParams.empty(),
                "SELECT * FROM \"T1\" WHERE \"COL1\" > ? ", // note: this is irrelevant as the query will be recompiled anyway.
                List.of(Map.of(constantId(7), 42), Map.of(constantId(7), 42)),
                null,
                -1,
                EnumSet.of(AstNormalizer.NormalizationResult.QueryCachingFlags.IS_DQL_STATEMENT));
    }

    @Test
    void parseDqlStatementWithoutLogQuerySetLogQueryFalseFlag() throws Exception {
        // (yhatem) note that the materialised view definition does not set IS_DQL_STATEMENT flag.
        validate(List.of("select * from t1 where col1 > 42", "  select * from t1   where   col1 > 42"),
                PreparedParams.empty(),
                "SELECT * FROM \"T1\" WHERE \"COL1\" > ? ", // note: this is irrelevant as the query will be recompiled anyway.
                List.of(Map.of(constantId(7), 42), Map.of(constantId(7), 42)),
                null,
                -1,
                EnumSet.of(AstNormalizer.NormalizationResult.QueryCachingFlags.IS_DQL_STATEMENT),
                Map.of(Options.Name.LOG_QUERY, false));
    }

    @Test
    void parseDqlStatementWithLogQuerySetLogQueryFlag() throws Exception {
        // (yhatem) note that the materialised view definition does not set IS_DQL_STATEMENT flag.
        validate(List.of("select * from t1 where col1 > 42 options (log query)", "  select * from t1   where   col1 > 42 options (  log    query)"),
                PreparedParams.empty(),
                "SELECT * FROM \"T1\" WHERE \"COL1\" > ? ", // note: this is irrelevant as the query will be recompiled anyway.
                List.of(Map.of(constantId(7), 42), Map.of(constantId(7), 42)),
                null,
                -1,
                EnumSet.of(AstNormalizer.NormalizationResult.QueryCachingFlags.IS_DQL_STATEMENT),
                Map.of(Options.Name.LOG_QUERY, true));
    }

    @Test
    void parseUpdateStatementWithoutDryRunSetsDryRunOptionsToFalse() throws Exception {
        validate(List.of("update A set A2 = 52 where A1 > 2"),
                PreparedParams.empty(),
                "UPDATE \"A\" SET \"A2\" = ? WHERE \"A1\" > ? ",
                List.of(Map.of(constantId(5), 52, constantId(9), 2)),
                null,
                -1,
                EnumSet.of(AstNormalizer.NormalizationResult.QueryCachingFlags.IS_UPDATE_STATEMENT),
                Map.of(Options.Name.DRY_RUN, false));
    }

    @Test
    void parseUpdateStatementWithDryRunOptionSetsDryRunToTrue() throws Exception {
        validate(List.of("update A set A2 = 52 where A1 > 2 OPTIONS(DRY RUN)"),
                PreparedParams.empty(),
                "UPDATE \"A\" SET \"A2\" = ? WHERE \"A1\" > ? ",
                List.of(Map.of(constantId(5), 52, constantId(9), 2)),
                null,
                -1,
                EnumSet.of(AstNormalizer.NormalizationResult.QueryCachingFlags.IS_UPDATE_STATEMENT),
                Map.of(Options.Name.DRY_RUN, true));
    }

    @Test
    void parseUpdateStatementWithMultipleQueryOptions() throws Exception {
        validate(List.of("update A set A2 = 52 where A1 > 2 OPTIONS(DRY RUN, nocache, log query)"),
                PreparedParams.empty(),
                "UPDATE \"A\" SET \"A2\" = ? WHERE \"A1\" > ? ",
                List.of(Map.of(constantId(5), 52, constantId(9), 2)),
                null,
                -1,
                EnumSet.of(AstNormalizer.NormalizationResult.QueryCachingFlags.IS_UPDATE_STATEMENT, AstNormalizer.NormalizationResult.QueryCachingFlags.WITH_NO_CACHE_OPTION),
                Map.of(Options.Name.DRY_RUN, true, Options.Name.LOG_QUERY, true));
    }

    @Test
    void parseDqlStatementWithoutPlanRightDeepSetsItToFalse() throws Exception {
        validate(List.of("select * from t1 where col1 > 42"),
                PreparedParams.empty(),
                "SELECT * FROM \"T1\" WHERE \"COL1\" > ? ",
                List.of(Map.of(constantId(7), 42)),
                null,
                -1,
                EnumSet.of(AstNormalizer.NormalizationResult.QueryCachingFlags.IS_DQL_STATEMENT),
                Map.of(Options.Name.PLAN_RIGHT_DEEP, false));
    }

    @Test
    void parseDqlStatementWithPlanRightDeepSetsItToTrue() throws Exception {
        validate(List.of("select * from t1 where col1 > 42 options (plan right deep)",
                         "  select * from t1   where   col1 > 42 options (  plan   right  deep     )"),
                PreparedParams.empty(),
                "SELECT * FROM \"T1\" WHERE \"COL1\" > ? ",
                List.of(Map.of(constantId(7), 42), Map.of(constantId(7), 42)),
                null,
                -1,
                EnumSet.of(AstNormalizer.NormalizationResult.QueryCachingFlags.IS_DQL_STATEMENT),
                Map.of(Options.Name.PLAN_RIGHT_DEEP, true));
    }

    @Test
    void parseDqlStatementWithoutPlanCacheWriteOnlySetsItToFalse() throws Exception {
        validate(List.of("select * from t1 where col1 > 42"),
                PreparedParams.empty(),
                "SELECT * FROM \"T1\" WHERE \"COL1\" > ? ",
                List.of(Map.of(constantId(7), 42)),
                null,
                -1,
                EnumSet.of(AstNormalizer.NormalizationResult.QueryCachingFlags.IS_DQL_STATEMENT),
                Map.of(Options.Name.PLAN_CACHE_WRITE_ONLY, false));
    }

    @Test
    void parseDqlStatementWithPlanCacheWriteOnlySetsItToTrue() throws Exception {
        validate(List.of("select * from t1 where col1 > 42 options (plan cache write only)",
                         "  select * from t1   where   col1 > 42 options (  plan   cache  write   only    )"),
                PreparedParams.empty(),
                "SELECT * FROM \"T1\" WHERE \"COL1\" > ? ",
                List.of(Map.of(constantId(7), 42), Map.of(constantId(7), 42)),
                null,
                -1,
                EnumSet.of(AstNormalizer.NormalizationResult.QueryCachingFlags.IS_DQL_STATEMENT),
                Map.of(Options.Name.PLAN_CACHE_WRITE_ONLY, true));
    }

    @Test
    void parseDqlStatementWithBothPlanOptionsSetsBoth() throws Exception {
        validate(List.of("select * from t1 where col1 > 42 options (plan right deep, plan cache write only)"),
                PreparedParams.empty(),
                "SELECT * FROM \"T1\" WHERE \"COL1\" > ? ",
                List.of(Map.of(constantId(7), 42)),
                null,
                -1,
                EnumSet.of(AstNormalizer.NormalizationResult.QueryCachingFlags.IS_DQL_STATEMENT),
                Map.of(Options.Name.PLAN_RIGHT_DEEP, true, Options.Name.PLAN_CACHE_WRITE_ONLY, true));
    }

    @Test
    void parseUpdateStatementWithoutPlanRightDeepSetsItToFalse() throws Exception {
        validate(List.of("update A set A2 = 52 where A1 > 2"),
                PreparedParams.empty(),
                "UPDATE \"A\" SET \"A2\" = ? WHERE \"A1\" > ? ",
                List.of(Map.of(constantId(5), 52, constantId(9), 2)),
                null,
                -1,
                EnumSet.of(AstNormalizer.NormalizationResult.QueryCachingFlags.IS_UPDATE_STATEMENT),
                Map.of(Options.Name.PLAN_RIGHT_DEEP, false));
    }

    @Test
    void parseUpdateStatementWithPlanRightDeepSetsItToTrue() throws Exception {
        validate(List.of("update A set A2 = 52 where A1 > 2 OPTIONS(PLAN RIGHT DEEP)"),
                PreparedParams.empty(),
                "UPDATE \"A\" SET \"A2\" = ? WHERE \"A1\" > ? ",
                List.of(Map.of(constantId(5), 52, constantId(9), 2)),
                null,
                -1,
                EnumSet.of(AstNormalizer.NormalizationResult.QueryCachingFlags.IS_UPDATE_STATEMENT),
                Map.of(Options.Name.PLAN_RIGHT_DEEP, true));
    }

    @Test
    void parseDqlStatementWithoutSnapshotIsolationSetsItToFalse() throws Exception {
        validate(List.of("select * from t1 where col1 > 42"),
                PreparedParams.empty(),
                "SELECT * FROM \"T1\" WHERE \"COL1\" > ? ",
                List.of(Map.of(constantId(7), 42)),
                null,
                -1,
                EnumSet.of(AstNormalizer.NormalizationResult.QueryCachingFlags.IS_DQL_STATEMENT),
                Map.of(Options.Name.ISOLATION_LEVEL_SNAPSHOT, false));
    }

    @Test
    void parseDqlStatementWithSnapshotIsolationSetsItToTrue() throws Exception {
        validate(List.of("select * from t1 where col1 > 42 options (isolation level snapshot)",
                         "  select * from t1   where   col1 > 42 options (  isolation   level  snapshot     )"),
                PreparedParams.empty(),
                "SELECT * FROM \"T1\" WHERE \"COL1\" > ? ",
                List.of(Map.of(constantId(7), 42), Map.of(constantId(7), 42)),
                null,
                -1,
                EnumSet.of(AstNormalizer.NormalizationResult.QueryCachingFlags.IS_DQL_STATEMENT),
                Map.of(Options.Name.ISOLATION_LEVEL_SNAPSHOT, true));
    }

    @Test
    void parseUpdateStatementSetsQueryFlagCorrectly() throws Exception {
        validate(List.of("update A set A2 = 52 where A1 > 2"),
                PreparedParams.empty(),
                "UPDATE \"A\" SET \"A2\" = ? WHERE \"A1\" > ? ",
                List.of(Map.of(constantId(5), 52, constantId(9), 2)),
                null,
                -1,
                EnumSet.of(AstNormalizer.NormalizationResult.QueryCachingFlags.IS_UPDATE_STATEMENT));
    }

    @Test
    void parseInsertStatementSetsQueryFlagCorrectly() throws Exception {
        validate(List.of("insert into A values (42, 'foo')"),
                PreparedParams.empty(),
                "INSERT INTO \"A\" VALUES ( ? , ? ) ",
                List.of(Map.of(constantId(5), 42, constantId(7), "foo")),
                null,
                -1,
                EnumSet.of(AstNormalizer.NormalizationResult.QueryCachingFlags.IS_INSERT_STATEMENT));
    }

    @Test
    void parseDeleteStatementSetsQueryFlagCorrectly() throws Exception {
        validate(List.of("delete from A where x = 42"),
                PreparedParams.empty(),
                "DELETE FROM \"A\" WHERE \"X\" = ? ",
                List.of(Map.of(constantId(6), 42)),
                null,
                -1,
                EnumSet.of(AstNormalizer.NormalizationResult.QueryCachingFlags.IS_DELETE_STATEMENT));
    }

    @Test
    void queryHashWorksWithPreparedParameters() throws Exception {
        validate(List.of(
                        "select * from t1 where col1 = ? or col2 = ?NamedParam",
                        "select * from      t1 where col1 = ? or col2 = ?NamedParam",
                        "select * from \n\n\n\t t1 where \n  col1 = ? or col2 = ?NamedParam"),
                PreparedParams.of(Map.of(1, 42), Map.of("NamedParam", "foo")),
                "SELECT * FROM \"T1\" WHERE \"COL1\" = ? OR \"COL2\" = ? ",
                List.of(Map.of(constantId(7), 42, constantId(11), "foo"),
                        Map.of(constantId(7), 42, constantId(11), "foo"),
                        Map.of(constantId(7), 42, constantId(11), "foo")));
    }

    @Test
    void queryHashingWithParametersWorksWithPreparedParameters() throws RelationalException {
        validate(List.of(
                        "select * from t1 where col1 = 30 and col3 = 90 and col4 = ?",
                        "select * from      t1 where col1     = 60 and col3 = -4556 and    col4 = ?"),
                PreparedParams.ofUnnamed(Map.of(1, 42)),
                "SELECT * FROM \"T1\" WHERE \"COL1\" = ? AND \"COL3\" = ? AND \"COL4\" = ? ",
                List.of(Map.of(constantId(7), 30, constantId(11), 90, constantId(15), 42),
                        Map.of(constantId(7), 60, constantId(11), -4556, constantId(16), 42)));
    }

    @Test
    void queryHashingWithParametersWorksDifferentTypesWithPreparedParameters() throws RelationalException {
        validate(List.of(
                        "select a, 40, ? from t1 where col1 = 30 and col3 = 90",
                        "select a, 'hello', ? from      t1 where col1     = 60 and col3 = -4556"),
                PreparedParams.ofUnnamed(Map.of(1, 42)),
                "SELECT \"A\" , ? , ? FROM \"T1\" WHERE \"COL1\" = ? AND \"COL3\" = ? ",
                List.of(Map.of(constantId(3), 40, constantId(5), 42, constantId(11), 30, constantId(15), 90),
                        Map.of(constantId(3), "hello", constantId(5), 42, constantId(11), 60, constantId(15), -4556)));
    }

    @Test
    void hashingDoesNotPerformConstantFoldingWithPreparedParameters() throws RelationalException {
        validate(List.of(
                        "select 3 + 40 + ?NamedParam1 + ?NamedParam2 from t1",
                        "select 'hello' + 'world' + ?NamedParam1 +    ?NamedParam2 from      t1"),
                PreparedParams.ofNamed(Map.of("NamedParam1", 42, "NamedParam2", 100)),
                "SELECT ? + ? + ? + ? FROM \"T1\" ",
                List.of(Map.of(constantId(1), 3, constantId(3), 40, constantId(5), 42, constantId(7), 100),
                        Map.of(constantId(1), "hello", constantId(3), "world", constantId(5), 42, constantId(7), 100)));
    }

    @Test
    void stripBooleanLiteralWithPreparedParameters() throws RelationalException {
        validate("select false, true, ?, ?Param from t1 where false",
                PreparedParams.of(Map.of(1, false), Map.of("Param", true)),
                "SELECT ? , ? , ? , ? FROM \"T1\" WHERE ? ",
                Map.of(constantId(1), false,
                        constantId(3), true,
                        constantId(5), false,
                        constantId(7), true,
                        constantId(11), false));
    }

    @Test
    void stripStringLiteralWithPreparedParameters() throws RelationalException {
        validate("select 'hello', ?, 'wOrLd', ?Param from t1 where col1 in ('foo', 'bar')",
                PreparedParams.of(Map.of(1, "preparedValue1"), Map.of("Param", "preparedValue2")),
                "SELECT ? , ? , ? , ? FROM \"T1\" WHERE \"COL1\" IN ( [ ] ) ",
                Map.of(constantId(1), "hello",
                        constantId(3), "preparedValue1",
                        constantId(5), "wOrLd",
                        constantId(7), "preparedValue2",
                        constantId(13), List.of("foo", "bar")));
    }

    @Test
    void stripArrayLiteralWithPreparedParameters() throws RelationalException, SQLException {
        java.sql.Array param = toArrayParameter(List.of("preparedValue1", "preparedValue2"));
        java.sql.Array namedParam = toArrayParameter(List.of("preparedValue3", "preparedValue4"));
        validate("select 'hello', 'wOrLd' from t1 where col1 in ? and col2 in ?param",
                PreparedParams.of(
                        Map.of(1, param),
                        Map.of("param", namedParam)),
                "SELECT ? , ? FROM \"T1\" WHERE \"COL1\" IN ? AND \"COL2\" IN ? ",
                Map.of(constantId(1), "hello",
                        constantId(3), "wOrLd",
                        constantId(9), List.of("preparedValue1", "preparedValue2"),
                        constantId(13), List.of("preparedValue3", "preparedValue4")));
    }

    @Test
    void stripDecimalLiteralWithPreparedParameters() throws RelationalException {
        validate("select 1, 2.3, 4.5f, -8, -9.1, -2.3f, ?, ?, ?param1, ?param2 from t1",
                PreparedParams.of(Map.of(1, 1000, 2, -1000), Map.of("param1", 5000, "param2", -5000)),
                "SELECT ? , ? , ? , ? , ? , ? , ? , ? , ? , ? FROM \"T1\" ",
                Map.of(constantId(1), 1,
                        constantId(3), 2.3,
                        constantId(5), 4.5f,
                        constantId(7), -8,
                        constantId(10), -9.1,
                        constantId(13), -2.3f,
                        constantId(16), 1000,
                        constantId(18), -1000,
                        constantId(20), 5000,
                        constantId(22), -5000));
    }

    @Test
    void stripStructLiteralWithPreparedParameters() throws RelationalException, SQLException {
        final var unnamedParamStruct = EmbeddedRelationalStruct.newBuilder()
                .addInt("F1", 10)
                .build();
        final var param1Struct = EmbeddedRelationalStruct.newBuilder()
                .addInt("F2", 10)
                .addString("F3", "string")
                .build();
        validate("select ?.F1, (?param1.F2, ?param1.F3) from t1",
                PreparedParams.of(
                        Map.of(1, unnamedParamStruct), Map.of("param1", param1Struct)),
                "SELECT ? . \"F1\" , ( ?param1 . \"F2\" , ?param1 . \"F3\" ) FROM \"T1\" ",
                Map.of(constantId(1), unnamedParamStruct,
                        constantId(6), param1Struct,
                        constantId(10), param1Struct));
    }


    @Test
    void stripHexadecimalLiteralWithPreparedParameters() throws RelationalException {
        validate("select X'0A0B', ?, ?param from t1",
                PreparedParams.of(Map.of(1, Hex.decodeHex("0a0c")), Map.of("param", Hex.decodeHex("0B0C"))),
                "SELECT ? , ? , ? FROM \"T1\" ",
                Map.of(constantId(1), ByteString.copyFrom(Hex.decodeHex("0A0B")),
                        constantId(3), ByteString.copyFrom(Hex.decodeHex("0A0C")),
                        constantId(5), ByteString.copyFrom(Hex.decodeHex("0B0C"))));
    }

    @Test
    void stripBase64LiteralWithPreparedParameters() throws RelationalException {
        validate("select B64'yv4=', ?, ?param from t1",
                PreparedParams.of(Map.of(1, Hex.decodeHex("0a0c")), Map.of("param", Hex.decodeHex("0B0C"))),
                "SELECT ? , ? , ? FROM \"T1\" ",
                Map.of(constantId(1), ByteString.copyFrom(Hex.decodeHex("cafe")),
                        constantId(3), ByteString.copyFrom(Hex.decodeHex("0A0C")),
                        constantId(5), ByteString.copyFrom(Hex.decodeHex("0B0C"))));
    }

    @Test
    void parseInPredicateAllConstantsWithPreparedParameters() throws Exception {
        // although these queries have different number of arguments in their in-predicate
        // they are treated as equivalent because Cascades will plan them the same way
        // since the LHS of the in-predicate is composed of simple constants.
        // moreover, the binding will contain _one_ element which is an array of _all_ constants.
        validate(List.of("select ?, ?NamedParam from t1 where col1 in (10, 100, 1000)",
                        "select ?, ?NamedParam from t1 where col1 in (20,   200)",
                        "select ?, ?NamedParam from t1 where col1 in (30,   300.0,    3000.1)"),
                PreparedParams.of(Map.of(1, "param1"), Map.of("NamedParam", "param2")),
                "SELECT ? , ? FROM \"T1\" WHERE \"COL1\" IN ( [ ] ) ",
                List.of(Map.of(constantId(1), "param1",
                                constantId(3), "param2",
                                constantId(9), List.of(10, 100, 1000)),
                        Map.of(constantId(1), "param1",
                                constantId(3), "param2",
                                constantId(9), List.of(20, 200)),
                        Map.of(constantId(1), "param1",
                                constantId(3), "param2",
                                constantId(9), List.of(30, 300.0, 3000.1))));
    }

    @Test
    void parseInPredicateSomeConstantsWithPreparedParameters() throws Exception {
        // if the in predicate LHS is not composed of simple constants, then we generate a strip
        // the literals and add them _individually_ to the literals array.
        validate(List.of("select ?, ?NamedParam1 from t1 where col1 in (10,      ?, ?NamedParam2, ?, 1000)",
                        "select ?, ?NamedParam1 from t1 where col1 in (200,   ?,    ?NamedParam2, ?, 20000)"),
                PreparedParams.of(Map.of(1, "unnamed1", 2, "unnamed2", 3, "unnamed3"),
                        Map.of("NamedParam1", "named1", "NamedParam2", "named2")),
                "SELECT ? , ? FROM \"T1\" WHERE \"COL1\" IN ( ? , ? , ? , ? , ? ) ",
                List.of(Map.of(constantId(1), "unnamed1",
                                constantId(3), "named1",
                                constantId(10), 10,
                                constantId(12), "unnamed2",
                                constantId(14), "named2",
                                constantId(16), "unnamed3",
                                constantId(18), 1000),
                        Map.of(constantId(1), "unnamed1",
                                constantId(3), "named1",
                                constantId(10), 200,
                                constantId(12), "unnamed2",
                                constantId(14), "named2",
                                constantId(16), "unnamed3",
                                constantId(18), 20000)));
    }

    @Test
    void parseInPredicateCheckQueriesNotSimilarWithPreparedParameters() throws Exception {
        validateNotSameHash("select * from t1 where col1 in (10, col2, 1000, ?)",
                "select * from t1 where col1 in (10, 100, 1000, ?)", PreparedParams.ofUnnamed(Map.of(1, 42)));
        validateNotEqual("select * from t1 where col1 in (10, col2, 1000)",
                "select * from t1 where col1 in (10, 100, 1000)", PreparedParams.ofUnnamed(Map.of(1, 42)));
    }

    @Test
    void parseDqlStatementWithJavaCallDoesNotCacheFunctionCall() throws Exception {
        validate(List.of("select java_call('a.b.c.Foo', col1, ?, ?namedParam1) From t1"),
                PreparedParams.of(Map.of(1, 42), Map.of("namedParam1", 43)),
                "SELECT JAVA_CALL ( 'a.b.c.Foo' , \"COL1\" , ? , ? ) FROM \"T1\" ",
                List.of(Map.of(constantId(7), 42, constantId(9), 43)),
                null,
                -1,
                EnumSet.of(AstNormalizer.NormalizationResult.QueryCachingFlags.IS_DQL_STATEMENT));
    }

    @Test
    void parseBitAtomExpressionsWithLiterals() throws Exception {
        validate(List.of("select a & 4 from t"), "SELECT \"A\" & ? FROM \"T\" ",
                List.of(Map.of(constantId(3), 4)));
        validate(List.of("select a & 2 from t"), "SELECT \"A\" & ? FROM \"T\" ",
                List.of(Map.of(constantId(3), 2)));
    }

    @Test
    void parseBitAtomExpressionsWithParameters() throws Exception {
        validate("select a & ?m from t",
                PreparedParams.ofNamed(Map.of("m", 4L)),
                "SELECT \"A\" & ? FROM \"T\" ", Map.of(constantId(3), 4L));
        validate("select a & ?m from t",
                PreparedParams.ofNamed(Map.of("m", 2L)),
                "SELECT \"A\" & ? FROM \"T\" ", Map.of(constantId(3), 2L));
    }

    @Test
    void parseDqlStatementWithJavaCallDifferentFunctions() throws Exception {
        validateNotSameHash("select java_call('a.b.c.Foo', col1) From t1",
                "select java_call('a.b.c.Bar', col1) From t1");
        validateNotEqual("select java_call('a.b.c.Foo', col1) From t1",
                "select java_call('a.b.c.Bar', col1) From t1");
    }

    @Test
    void parseDqlStatementWithJavaCallDifferentParameterlessFunctions() throws Exception {
        validateNotSameHash("select java_call('a.b.c.Foo') From t1",
                "select java_call('a.b.c.Bar') From t1");
        validateNotEqual("select java_call('a.b.c.Foo') From t1",
                "select java_call('a.b.c.Bar') From t1");
    }

    @Test
    void parseDdlStatementSetsCorrectCachingFlagsWithPreparedParameters() throws Exception {
        // note that the materialised view definition does not set IS_DQL_STATEMENT flag.
        validate(List.of("create schema template aggregate_index_tests_template" +
                        "\n create table t1(id bigint, col1 bigint, col2 bigint, primary key(id))" +
                        "\n create index mv1 as select sum(col2) from t1 where col1 > ?namedParam1 and col2 > ? group by col1"),
                PreparedParams.of(Map.of(1, 42), Map.of("namedParam1", 43)),
                "CREATE SCHEMA TEMPLATE \"AGGREGATE_INDEX_TESTS_TEMPLATE\"" +
                        " CREATE TABLE \"T1\" ( \"ID\" BIGINT , \"COL1\" BIGINT , \"COL2\" BIGINT , PRIMARY KEY ( \"ID\" ) )" +
                        " CREATE INDEX \"MV1\" AS SELECT SUM ( \"COL2\" ) FROM \"T1\" WHERE \"COL1\" > ? AND \"COL2\" > ? GROUP BY \"COL1\" ",
                List.of(Map.of(constantId(37), 43, constantId(41), 42)),
                null,
                -1,
                EnumSet.of(AstNormalizer.NormalizationResult.QueryCachingFlags.IS_DDL_STATEMENT));
    }

    @Test
    void parseDqlStatementSetsCorrectCachingFlagsWithPreparedParameters() throws Exception {
        // note that the materialised view definition does not set IS_DQL_STATEMENT flag.
        validate(List.of("select * from t1 where col1 > ?namedParam1 and col2 > ?", "  select * from t1   where   col1 > ?namedParam1 and col2 > ?"),
                PreparedParams.of(Map.of(1, 42), Map.of("namedParam1", 43)),
                "SELECT * FROM \"T1\" WHERE \"COL1\" > ? AND \"COL2\" > ? ",
                List.of(Map.of(constantId(7), 43, constantId(11), 42),
                        Map.of(constantId(7), 43, constantId(11), 42)),
                null,
                -1,
                EnumSet.of(AstNormalizer.NormalizationResult.QueryCachingFlags.IS_DQL_STATEMENT));
    }

    @Test
    void parseDqlStatementWithNoCacheSetsCorrectCachingFlagsWithPreparedParameters() throws Exception {
        // (yhatem) note that the materialised view definition does not set IS_DQL_STATEMENT flag.
        validate(List.of("select * from t1 where col1 > ?namedParam1 and col2 > ? options (nocache)", "  select * from t1   where   col1 > ?namedParam1 and col2 > ? options (  nocache    )"),
                PreparedParams.of(Map.of(1, 42), Map.of("namedParam1", 43)),
                "SELECT * FROM \"T1\" WHERE \"COL1\" > ? AND \"COL2\" > ? ", // note: this is irrelevant as the query will be recompiled anyway.
                List.of(Map.of(constantId(7), 43, constantId(11), 42),
                        Map.of(constantId(7), 43, constantId(11), 42)),
                null,
                -1,
                EnumSet.of(AstNormalizer.NormalizationResult.QueryCachingFlags.IS_DQL_STATEMENT,
                        AstNormalizer.NormalizationResult.QueryCachingFlags.WITH_NO_CACHE_OPTION));
    }

    @Test
    void parseDqlStatementWithoutLogQuerySetsOptionsLogQueryFalseWithPreparedParameters() throws Exception {
        validate(List.of("select * from t1 where col1 > ?namedParam1 and col2 > ?", "  select * from t1   where   col1 > ?namedParam1 and col2 > ?"),
                PreparedParams.of(Map.of(1, 42), Map.of("namedParam1", 43)),
                "SELECT * FROM \"T1\" WHERE \"COL1\" > ? AND \"COL2\" > ? ", // note: this is irrelevant as the query will be recompiled anyway.
                List.of(Map.of(constantId(7), 43, constantId(11), 42),
                        Map.of(constantId(7), 43, constantId(11), 42)),
                null,
                -1,
                EnumSet.of(AstNormalizer.NormalizationResult.QueryCachingFlags.IS_DQL_STATEMENT),
                Map.of(Options.Name.LOG_QUERY, false));
    }

    @Test
    void parseDqlStatementWithLogQuerySetsOptionsLogQueryTrueWithPreparedParameters() throws Exception {
        validate(List.of("select * from t1 where col1 > ?namedParam1 and col2 > ? options (log query)", "  select * from t1   where   col1 > ?namedParam1 and col2 > ? options (  log       query)"),
                PreparedParams.of(Map.of(1, 42), Map.of("namedParam1", 43)),
                "SELECT * FROM \"T1\" WHERE \"COL1\" > ? AND \"COL2\" > ? ", // note: this is irrelevant as the query will be recompiled anyway.
                List.of(Map.of(constantId(7), 43, constantId(11), 42),
                        Map.of(constantId(7), 43, constantId(11), 42)),
                null,
                -1,
                EnumSet.of(AstNormalizer.NormalizationResult.QueryCachingFlags.IS_DQL_STATEMENT),
                Map.of(Options.Name.LOG_QUERY, true));
    }

    // (yhatem) we do not have administration statements that can be prepared with parameters.
    // I think we can write a test using `show databases` once we fix its path prefix to become a normal string literal.

    @Test
    void parseUtilityStatementCorrectCachingFlagsWithPreparedParameters() throws Exception {
        validate(List.of("explain select * from t1 where col1 > ?namedParam1 and col2   > ?", "  explain select  \t * from    t1 \n\n where col1 > ?namedParam1 and   col2 > ?   \n\n"),
                PreparedParams.of(Map.of(1, 42), Map.of("namedParam1", 43)),
                "SELECT * FROM \"T1\" WHERE \"COL1\" > ? AND \"COL2\" > ? ", // note: this is irrelevant as the query will be recompiled anyway.
                List.of(Map.of(constantId(7), 43, constantId(11), 42),
                        Map.of(constantId(7), 43, constantId(11), 42)),
                null,
                -1,
                EnumSet.of(AstNormalizer.NormalizationResult.QueryCachingFlags.IS_DQL_STATEMENT));
    }

    @Test
    void hashSyntacticallyIncorrectQueryFails() {
        shouldFail("selec * from t1", "syntax error");
    }

    @Test
    void normalizeQueryWithSchemaContainingTemporaryFunction() throws Exception {
        final var tempFunctionDefinition = "create temporary function sq1(in x bigint) on commit drop function as select * from t1 where a < 40 + x ";
        final var schemaTemplate1 = schemaTemplateWithFunction(fakeSchemaTemplate, "foo", tempFunctionDefinition, true);
        validate(List.of("select * from t1 where col1 > 42"),
                PreparedParams.empty(),
                "SELECT * FROM \"T1\" WHERE \"COL1\" > ? ",
                List.of(Map.of(
                        constantId(7), 42,
                        constantId(21, Optional.of("SQ1")), 40)),
                null,
                -1,
                EnumSet.of(AstNormalizer.NormalizationResult.QueryCachingFlags.IS_DQL_STATEMENT),
                Map.of(Options.Name.LOG_QUERY, false),
                List.of(schemaTemplate1), normalizeQuery(tempFunctionDefinition));
    }

    @Test
    void normalizeQueryWithSchemaContainingTemporaryScalarFunction() throws Exception {
        final var tempFunctionDefinition = "create temporary function self(in x bigint) on commit drop function as x";
        final var schemaTemplate1 = schemaTemplateWithFunction(fakeSchemaTemplate, "foo", tempFunctionDefinition, true);
        validate(List.of("select * from t1 where col1 > 42"),
                PreparedParams.empty(),
                "SELECT * FROM \"T1\" WHERE \"COL1\" > ? ",
                List.of(Map.of(constantId(7), 42)),
                null,
                -1,
                EnumSet.of(AstNormalizer.NormalizationResult.QueryCachingFlags.IS_DQL_STATEMENT),
                Map.of(Options.Name.LOG_QUERY, false),
                List.of(schemaTemplate1), normalizeQuery(tempFunctionDefinition));
    }

    @Test
    void normalizeQueryWithSchemaContainingNonTemporaryFunction() throws Exception {
        final var tempFunctionDefinition = "create function sq1(in x bigint) on commit drop function as select * from t1 where a < 40 + x ";
        final var schemaTemplate1 = schemaTemplateWithFunction(fakeSchemaTemplate, "foo", tempFunctionDefinition, false);
        validate(List.of("select * from t1 where col1 > 42"),
                PreparedParams.empty(),
                "SELECT * FROM \"T1\" WHERE \"COL1\" > ? ",
                List.of(Map.of(constantId(7), 42)),
                null,
                -1,
                EnumSet.of(AstNormalizer.NormalizationResult.QueryCachingFlags.IS_DQL_STATEMENT),
                Map.of(Options.Name.LOG_QUERY, false),
                List.of(schemaTemplate1), "");
    }

    @Test
    void normalizeQueryWithSchemaContainingMultipleTemporaryFunctions() throws Exception {
        final var tmpFunction1 = "create temporary function tmpFunction1(in x bigint) on commit drop function as select * from t1 where a < 40 + x ";
        final var tmpFunction2 = "create temporary function tmpFunction2(in x bigint) on commit drop function as select * from t1 where a < 40 + x ";
        final var tmpFunction3 = "create temporary function tmpFunction3(in x bigint) on commit drop function as select * from t1 where a < 40 + x ";
        final var tmpFunction4 = "create temporary function tmpFunction4(in x bigint) on commit drop function as select * from t1 where a < 40 + x ";
        final var tmpFunction5 = "create temporary function tmpFunction5(in x bigint) on commit drop function as x ";
        var schemaTemplate = schemaTemplateWithFunction(fakeSchemaTemplate, "tmpFunction1", tmpFunction1, true);
        schemaTemplate = schemaTemplateWithFunction(schemaTemplate, "tmpFunction2", tmpFunction2, true);
        schemaTemplate = schemaTemplateWithFunction(schemaTemplate, "tmpFunction3", tmpFunction3, true);
        schemaTemplate = schemaTemplateWithFunction(schemaTemplate, "tmpFunction4", tmpFunction4, true);
        schemaTemplate = schemaTemplateWithFunction(schemaTemplate, "tmpFunction5", tmpFunction5, true);

        validate(List.of("select * from t1 where col1 > 42"),
                PreparedParams.empty(),
                "SELECT * FROM \"T1\" WHERE \"COL1\" > ? ",
                List.of(Map.of(
                        constantId(7), 42,
                        constantId(21, Optional.of("TMPFUNCTION1")), 40,
                        constantId(21, Optional.of("TMPFUNCTION2")), 40,
                        constantId(21, Optional.of("TMPFUNCTION3")), 40,
                        constantId(21, Optional.of("TMPFUNCTION4")), 40)),
                null,
                -1,
                EnumSet.of(AstNormalizer.NormalizationResult.QueryCachingFlags.IS_DQL_STATEMENT),
                Map.of(Options.Name.LOG_QUERY, false),
                List.of(schemaTemplate), normalizeQuery(tmpFunction1) + "||" + normalizeQuery(tmpFunction2) + "||" +
                        normalizeQuery(tmpFunction3) + "||" + normalizeQuery(tmpFunction4) + "||" + normalizeQuery(tmpFunction5));
    }

    @Test
    void normalizeQueryWithSchemaContainingMixedTemporaryAndNonTemporaryFunction() throws Exception {
        final var tmpFunction1 = "create temporary function tmpFunction1(in x bigint) on commit drop function as select * from t1 where a < 40 + x ";
        final var tmpFunction2 = "create temporary function tmpFunction2(in x bigint) on commit drop function as select * from t1 where a < 40 + x ";
        final var function1 = "create function function1(in x bigint) on commit drop function as select * from t1 where a < 40 + x ";
        final var tmpFunction3 = "create temporary function tmpFunction3(in x bigint) on commit drop function as select * from t1 where a < 40 + x ";
        final var tmpFunction4 = "create temporary function tmpFunction4(in x bigint) on commit drop function as select * from t1 where a < 40 + x ";
        final var function2 = "create function function2(in x bigint) on commit drop function as select * from t1 where a < 40 + x ";
        final var tmpFunction5 = "create temporary function tmpFunction5(in x bigint) on commit drop function as x ";
        final var function3 = "create function function3(in x bigint) returns bigint as x ";
        var schemaTemplate = schemaTemplateWithFunction(fakeSchemaTemplate, "TMPFUNCTION1", tmpFunction1, true);
        schemaTemplate = schemaTemplateWithFunction(schemaTemplate, "TMPFUNCTION2", tmpFunction2, true);
        schemaTemplate = schemaTemplateWithFunction(schemaTemplate, "FUNCTION1", function1, false);
        schemaTemplate = schemaTemplateWithFunction(schemaTemplate, "TMPFUNCTION3", tmpFunction3, true);
        schemaTemplate = schemaTemplateWithFunction(schemaTemplate, "TMPFUNCTION4", tmpFunction4, true);
        schemaTemplate = schemaTemplateWithFunction(schemaTemplate, "FUNCTION2", function2, false);
        schemaTemplate = schemaTemplateWithFunction(schemaTemplate, "TMPFUNCTION5", tmpFunction5, true);
        schemaTemplate = schemaTemplateWithFunction(schemaTemplate, "FUNCTION3", function3, false);

        validate(List.of("select * from t1 where col1 > 42"),
                PreparedParams.empty(),
                "SELECT * FROM \"T1\" WHERE \"COL1\" > ? ",
                List.of(Map.of(
                        constantId(7), 42,
                        constantId(21, Optional.of("TMPFUNCTION1")), 40,
                        constantId(21, Optional.of("TMPFUNCTION2")), 40,
                        constantId(21, Optional.of("TMPFUNCTION3")), 40,
                        constantId(21, Optional.of("TMPFUNCTION4")), 40)),
                null,
                -1,
                EnumSet.of(AstNormalizer.NormalizationResult.QueryCachingFlags.IS_DQL_STATEMENT),
                Map.of(Options.Name.LOG_QUERY, false),
                List.of(schemaTemplate), normalizeQuery(tmpFunction1) + "||" + normalizeQuery(tmpFunction2)
                        + "||" + normalizeQuery(tmpFunction3) + "||" + normalizeQuery(tmpFunction4) + "||" + normalizeQuery(tmpFunction5));
    }

    @Test
    void normalizeQueryWithSchemaContainingTemporaryFunctionsOrderIsLexicographical() throws Exception {
        final var tmpFunction1 = "create temporary function tmpFunction1(in x bigint) on commit drop function as select * from t1 where a < 40 + x ";
        final var tmpFunction2 = "create temporary function tmpFunction2(in x bigint) on commit drop function as select * from t1 where a < 40 + x ";
        final var function1 = "create function function1(in x bigint) on commit drop function as select * from t1 where a < 40 + x ";
        final var tmpFunction3 = "create temporary function tmpFunction3(in x bigint) on commit drop function as select * from t1 where a < 40 + x ";
        var schemaTemplate1 = schemaTemplateWithFunction(fakeSchemaTemplate, "TMPFUNCTION1", tmpFunction1, true);
        schemaTemplate1 = schemaTemplateWithFunction(schemaTemplate1, "TMPFUNCTION2", tmpFunction2, true);
        schemaTemplate1 = schemaTemplateWithFunction(schemaTemplate1, "FUNCTION1", function1, false);
        schemaTemplate1 = schemaTemplateWithFunction(schemaTemplate1, "TMPFUNCTION3", tmpFunction3, true);


        var schemaTemplate2 = schemaTemplateWithFunction(fakeSchemaTemplate, "TMPFUNCTION3", tmpFunction1, true);
        schemaTemplate2 = schemaTemplateWithFunction(schemaTemplate2, "FUNCTION1", function1, false);
        schemaTemplate2 = schemaTemplateWithFunction(schemaTemplate2, "TMPFUNCTION1", tmpFunction2, true);
        schemaTemplate2 = schemaTemplateWithFunction(schemaTemplate2, "TMPFUNCTION2", tmpFunction3, true);

        final Map<String, Object> bindings = Map.of(
                constantId(7), 42,
                constantId(21, Optional.of("TMPFUNCTION1")), 40,
                constantId(21, Optional.of("TMPFUNCTION2")), 40,
                constantId(21, Optional.of("TMPFUNCTION3")), 40);
        validate(List.of("select * from t1 where col1 > 42", "select * from t1 where col1 > 42"),
                PreparedParams.empty(),
                "SELECT * FROM \"T1\" WHERE \"COL1\" > ? ",
                List.of(bindings, bindings),
                null,
                -1,
                EnumSet.of(AstNormalizer.NormalizationResult.QueryCachingFlags.IS_DQL_STATEMENT),
                Map.of(Options.Name.LOG_QUERY, false),
                List.of(schemaTemplate1, schemaTemplate2), normalizeQuery(tmpFunction1) + "||" +
                        normalizeQuery(tmpFunction2) + "||" + normalizeQuery(tmpFunction3));
    }


    @Test
    void normalizeQueryWithSchemaContainingNestedTemporaryFunctionsNoDeclarationOrder() throws Exception {
        // A depends on Z, however, A still appears before Z in the schema template's tx-bound metadata (lexicographical order)
        final var tmpFunctionZ = "create temporary function tmpFunctionZ(in x bigint) on commit drop function as select * from t1 where a < 40 + x ";
        final var tmpFunctionA = "create temporary function tmpFunctionA(in x bigint) on commit drop function as select * from tmpFunctionZ where a < 40 + x ";
        var schemaTemplate = schemaTemplateWithFunction(fakeSchemaTemplate, "tmpFunction1", tmpFunctionZ, true);
        schemaTemplate = schemaTemplateWithFunction(schemaTemplate, "tmpFunction2", tmpFunctionA, true);

        validate(List.of("select * from t1 where col1 > 42"),
                PreparedParams.empty(),
                "SELECT * FROM \"T1\" WHERE \"COL1\" > ? ",
                List.of(Map.of(constantId(7), 42, constantId(21, Optional.of("TMPFUNCTIONZ")), 40, constantId(21, Optional.of("TMPFUNCTIONA")), 40)),
                null,
                -1,
                EnumSet.of(AstNormalizer.NormalizationResult.QueryCachingFlags.IS_DQL_STATEMENT),
                Map.of(Options.Name.LOG_QUERY, false),
                List.of(schemaTemplate), normalizeQuery(tmpFunctionA) + "||" + normalizeQuery(tmpFunctionZ));
    }

    @Test
    void normalizeSameQueryWithMetadataObjectsContainingDifferentTemporaryFunctions() throws Exception {
        final var tmpFunction1 = "create temporary function tmpFunction1(in x bigint) on commit drop function as select * from t1 where a < 40 + x ";
        var schemaTemplate1 = schemaTemplateWithFunction(fakeSchemaTemplate, "tmpFunction1", tmpFunction1, true);

        final var tmpFunction2 = "create temporary function tmpFunction2(in x bigint) on commit drop function as select * from t1 where a < 40 + x ";
        var schemaTemplate2 = schemaTemplateWithFunction(fakeSchemaTemplate, "tmpFunction2", tmpFunction2, true);

        // normalizing the _same_ query under schema templates with different transaction-bound functions results in two different
        // cache key structures
        final var query = "select * from t1 where col1 > 42";
        validateNotEqual(query, schemaTemplate1, query, schemaTemplate2, PreparedParams.empty());
    }

    @Test
    void temporaryFunctionKeywordCaseIsCanonicalizedInCacheKey() throws Exception {
        //
        // A temporary function contributes its normalized DDL to the plan-cache key (as auxiliary metadata) of any
        // subsequent query. Because SQL keywords are canonicalized to upper case, two temporary functions that are
        // identical except for the casing of their keywords contribute an identical cache-key fragment. We normalize
        // the same query against a schema template whose temporary function is declared with lower-case keywords and
        // one whose function uses mixed-case keywords; both resolve to the same auxiliary metadata (with keywords
        // upper-cased) and hence the same cache key -- validate asserts all queries in the list share an equal cache
        // key and hashCode.
        //
        final var lowerCaseKeywords =
                "create temporary function tmpFunction1(in x bigint) on commit drop function as select * from t1 where a < 40 + x ";
        final var mixedCaseKeywords =
                "CrEaTe TeMpOrArY FuNcTiOn tmpFunction1(In x bigint) On CoMmIt DrOp FuNcTiOn As SeLeCt * FrOm t1 WhErE a < 40 + x ";
        final var schemaTemplateLowerCase = schemaTemplateWithFunction(fakeSchemaTemplate, "tmpFunction1", lowerCaseKeywords, true);
        final var schemaTemplateMixedCase = schemaTemplateWithFunction(fakeSchemaTemplate, "tmpFunction1", mixedCaseKeywords, true);

        final Map<String, Object> bindings = Map.of(
                constantId(7), 42,
                constantId(21, Optional.of("TMPFUNCTION1")), 40);
        validate(List.of("select * from t1 where col1 > 42", "select * from t1 where col1 > 42"),
                PreparedParams.empty(),
                "SELECT * FROM \"T1\" WHERE \"COL1\" > ? ",
                List.of(bindings, bindings),
                null,
                -1,
                EnumSet.of(AstNormalizer.NormalizationResult.QueryCachingFlags.IS_DQL_STATEMENT),
                Map.of(Options.Name.LOG_QUERY, false),
                List.of(schemaTemplateLowerCase, schemaTemplateMixedCase),
                // keywords are upper-cased in the cache-key fragment regardless of how they were written above.
                "CREATE TEMPORARY FUNCTION \"TMPFUNCTION1\" ( IN \"X\" BIGINT ) ON COMMIT DROP FUNCTION AS SELECT * FROM \"T1\" WHERE \"A\" < ? + \"X\" ");
    }

    @Test
    void normalizeNamedParametersDropsNamesFromCanonicalForm() throws Exception {
        final Map<String, Object> bindings = Map.of(constantId(7), 10L, constantId(11), 20L);
        validate(List.of("select * from t1 where col1 = ?A and col2 = ?B",
                        "select * from t1 where col1 = ?X and col2 = ?Y",
                        "select * from t1 where col1 = ? and col2 = ?"),
                PreparedParams.of(Map.of(1, 10L, 2, 20L), Map.of("A", 10L, "B", 20L, "X", 10L, "Y", 20L)),
                "SELECT * FROM \"T1\" WHERE \"COL1\" = ? AND \"COL2\" = ? ",
                List.of(bindings, bindings, bindings));
    }

    @Test
    void normalizeNamedParametersKeepsNamesInParameterHash() throws Exception {
        final var preparedParams = PreparedParams.ofNamed(Map.of("A", 10L, "X", 10L));
        Assertions.assertThat(parameterHash("select * from t1 where col1 = ?A", preparedParams))
                .isNotEqualTo(parameterHash("select * from t1 where col1 = ?X", preparedParams));
    }

    @Test
    void temporaryFunctionsOrderedByNormalizedDescription() throws Exception {
        // Raw text sorts "CREATE ... fb" before "create ... fa"; the normalized text sorts FA first in both templates.
        final var fa = "create temporary function fa(in x bigint) on commit drop function as select * from t1 where a < 40 + x ";
        final var fbUpperCase = "CREATE TEMPORARY FUNCTION fb(in x bigint) ON COMMIT DROP FUNCTION AS select * from t1 where a < 50 + x ";
        final var fbLowerCase = "create temporary function fb(in x bigint) on commit drop function as select * from t1 where a < 50 + x ";
        final var mixedCase = schemaTemplateWithFunction(
                schemaTemplateWithFunction(fakeSchemaTemplate, "fa", fa, true), "fb", fbUpperCase, true);
        final var lowerCase = schemaTemplateWithFunction(
                schemaTemplateWithFunction(fakeSchemaTemplate, "fa", fa, true), "fb", fbLowerCase, true);

        final Map<String, Object> bindings = Map.of(
                constantId(7), 42,
                constantId(21, Optional.of("FA")), 40,
                constantId(21, Optional.of("FB")), 50);
        validate(List.of("select * from t1 where col1 > 42", "select * from t1 where col1 > 42"),
                PreparedParams.empty(),
                "SELECT * FROM \"T1\" WHERE \"COL1\" > ? ",
                List.of(bindings, bindings),
                null,
                -1,
                EnumSet.of(AstNormalizer.NormalizationResult.QueryCachingFlags.IS_DQL_STATEMENT),
                Map.of(Options.Name.LOG_QUERY, false),
                List.of(mixedCase, lowerCase),
                "CREATE TEMPORARY FUNCTION \"FA\" ( IN \"X\" BIGINT ) ON COMMIT DROP FUNCTION AS SELECT * FROM \"T1\" WHERE \"A\" < ? + \"X\" ||" +
                        "CREATE TEMPORARY FUNCTION \"FB\" ( IN \"X\" BIGINT ) ON COMMIT DROP FUNCTION AS SELECT * FROM \"T1\" WHERE \"A\" < ? + \"X\" ");
    }

    private static int parameterHash(@Nonnull final String query, @Nonnull final PreparedParams preparedParams) throws RelationalException {
        return AstNormalizer.normalizeAst(fakeSchemaTemplate, QueryParser.parse(query), PreparedParams.copyOf(preparedParams),
                        plannerConfiguration, false, PlanHashable.PlanHashMode.VC0, query, evaluationConstants)
                .getQueryExecutionContext().getParameterHash();
    }

    @Test
    void normalizeTemporarySqlFunctionStripsLiterals() throws Exception {
        validate(List.of("create temporary function tmpFunction1(in x bigint) on commit drop function as select * from t1 where a < 40 + x "),
                PreparedParams.empty(),
                "CREATE TEMPORARY FUNCTION \"TMPFUNCTION1\" ( IN \"X\" BIGINT ) ON COMMIT DROP FUNCTION AS SELECT * FROM \"T1\" WHERE \"A\" < ? + \"X\" ",
                List.of(Map.of(constantId(21, Optional.of("TMPFUNCTION1")), 40)),
                null,
                -1,
                EnumSet.of(AstNormalizer.NormalizationResult.QueryCachingFlags.IS_DDL_STATEMENT),
                Map.of(Options.Name.LOG_QUERY, false));
    }

    @Test
    void normalizeTemporarySqlFunctionPreservesQuotedFunctionAndParameterNames() throws Exception {
        //
        // Counterpart to normalizeTemporarySqlFunctionStripsLiterals: when the function name and its parameter
        // names are quoted, their exact case is preserved in the canonical form (quoting forces case-sensitivity),
        // while keywords are still upper-cased and unquoted identifiers still fold to upper case.
        //
        validate("create temporary function \"tmpFunction1\"(in \"x\" bigint) on commit drop function as select * from t1 where a < \"x\"",
                "CREATE TEMPORARY FUNCTION \"tmpFunction1\" ( IN \"x\" BIGINT ) ON COMMIT DROP FUNCTION AS SELECT * FROM \"T1\" WHERE \"A\" < \"x\" ");
    }

    @Test
    void normalizeTemporarySqlFunctionStripsLiteralsAndPreparedParameters() throws Exception {
        validate(List.of("create temporary function tmpFunction1(in x bigint) " +
                        "on commit drop function as select * from t1 where a < 40 + x and b > ?param1 and c < ?param2"),
                PreparedParams.ofNamed(ImmutableMap.of("param1", "bla", "param2", 500)),
                "CREATE TEMPORARY FUNCTION \"TMPFUNCTION1\" ( IN \"X\" BIGINT ) " +
                        "ON COMMIT DROP FUNCTION AS SELECT * FROM \"T1\" WHERE \"A\" < ? + \"X\" AND \"B\" > ? AND \"C\" < ? ",
                List.of(Map.of(constantId(21, Optional.of("TMPFUNCTION1")), 40,
                        constantId(27, Optional.of("TMPFUNCTION1")), "bla",
                        constantId(31, Optional.of("TMPFUNCTION1")), 500)),
                null,
                -1,
                EnumSet.of(AstNormalizer.NormalizationResult.QueryCachingFlags.IS_DDL_STATEMENT),
                Map.of(Options.Name.LOG_QUERY, false));
    }

    @Test
    void normalizeTemporarySqlFunctionStripsDefaultParameterLiterals() throws Exception {
        validate(List.of("create temporary function tmpFunction1(in x bigint default 1000, in y string default 'bla') " +
                        "on commit drop function as select * from t1 where a < 40 + x and b > ?param1 and c < ?param2"),
                PreparedParams.ofNamed(ImmutableMap.of("param1", "bla", "param2", 500)),
                "CREATE TEMPORARY FUNCTION \"TMPFUNCTION1\" ( IN \"X\" BIGINT DEFAULT ? , IN \"Y\" STRING DEFAULT ? ) " +
                        "ON COMMIT DROP FUNCTION AS SELECT * FROM \"T1\" WHERE \"A\" < ? + \"X\" AND \"B\" > ? AND \"C\" < ? ",
                List.of(Map.of(constantId(9, Optional.of("TMPFUNCTION1")), 1000,
                        constantId(15, Optional.of("TMPFUNCTION1")), "bla",
                        constantId(29, Optional.of("TMPFUNCTION1")), 40,
                        constantId(35, Optional.of("TMPFUNCTION1")), "bla",
                        constantId(39, Optional.of("TMPFUNCTION1")), 500)),
                null,
                -1,
                EnumSet.of(AstNormalizer.NormalizationResult.QueryCachingFlags.IS_DDL_STATEMENT),
                Map.of(Options.Name.LOG_QUERY, false));
    }

    @Test
    void visitInPredicateWithColumnReference() throws Exception {
        // Test IN predicate with column reference instead of all constants
        validate("select * from t1 where col1 in (fullColumnName)",
                "SELECT * FROM \"T1\" WHERE \"COL1\" IN ( \"FULLCOLUMNNAME\" ) ");
    }

    @Test
    void visitInPredicateWithPreparedParameter() throws Exception {
        // Test IN predicate with prepared parameter
        java.sql.Array arrayParam = toArrayParameter(List.of("value1", "value2", "value3"));
        validate("select * from t1 where col1 in ?",
                PreparedParams.ofUnnamed(Map.of(1, arrayParam)),
                "SELECT * FROM \"T1\" WHERE \"COL1\" IN ? ",
                Map.of(constantId(7), List.of("value1", "value2", "value3")));
    }

    @Test
    void visitInPredicateWithMixedTypes() throws Exception {
        // Test IN predicate with mixed constants and expressions
        validate("select * from t1 where col1 in (10, col2 + 5, 'literal')",
                "SELECT * FROM \"T1\" WHERE \"COL1\" IN ( ? , \"COL2\" + ? , ? ) ",
                Map.of(constantId(8), 10,
                        constantId(12), 5,
                        constantId(14), "literal"));
    }

    @Test
    void visitInPredicateWithFullColumnNameInList() throws Exception {
        // Test IN predicate with fullColumnName in the IN list - targets lines 453-454 in AstNormalizer
        // This tests the case: 'apple' IN T.fruits where T.fruits is a column reference
        validate("select * from T where 'apple' in T.fruits",
                "SELECT * FROM \"T\" WHERE ? IN \"T\" . \"FRUITS\" ",
                Map.of(constantId(5), "apple"));
    }

    @Test
    void visitInPredicateWithBooleanConstants() throws Exception {
        // Test IN predicate with boolean constants
        validate("select * from t1 where col1 in (true, false)",
                "SELECT * FROM \"T1\" WHERE \"COL1\" IN ( [ ] ) ",
                Map.of(constantId(7), List.of(true, false)));
    }

    @Test
    void visitNotInPredicateWithConstants() throws Exception {
        // Test NOT IN predicate with constants - verifies that NOT token is handled correctly
        // This tests the visitInPredicate method's handling of NOT token in AstNormalizer
        validate("select * from t1 where col1 not in (10, 20, 30)",
                "SELECT * FROM \"T1\" WHERE \"COL1\" NOT IN ( [ ] ) ",
                Map.of(constantId(8), List.of(10, 20, 30)));
    }

    @Test
    void visitNotInPredicateWithColumnReference() throws Exception {
        // Test NOT IN predicate with column reference - this tests lines 453-454 in AstNormalizer
        // where ctx.inList().fullColumnName() != null for a NOT IN predicate
        validate("select * from T where 'apple' not in T.fruits",
                "SELECT * FROM \"T\" WHERE ? NOT IN \"T\" . \"FRUITS\" ",
                Map.of(constantId(5), "apple"));
    }

    @Test
    void parseCopyExport() throws Exception {
        validate(List.of("copy /test/foo/bar preserve incarnation",
                        "  copy   /test/foo/bar   preserve   incarnation  "),
                PreparedParams.empty(),
                // the canonical representation isn't super important because we're not caching, but it is part of the
                // standard validate helper method
                "COPY \"/TEST/FOO/BAR\" PRESERVE INCARNATION ",
                List.of(Map.of(), Map.of()),
                null,
                -1,
                EnumSet.of(AstNormalizer.NormalizationResult.QueryCachingFlags.IS_ADMIN_STATEMENT,
                        AstNormalizer.NormalizationResult.QueryCachingFlags.WITH_NO_CACHE_OPTION));
    }

    @Test
    void parseCopyImport() throws Exception {
        validate(List.of("copy /test/foo/bar from ?",
                        "  copy /test/foo/bar   from   ?"),
                PreparedParams.of(Map.of(1, new byte[0]), Map.of()),
                // the canonical representation isn't super important because we're not caching, but it is part of the
                // standard validate helper method
                "COPY \"/TEST/FOO/BAR\" FROM ? ",
                List.of(Map.of(constantId(3), ByteString.empty()),
                        Map.of(constantId(3), ByteString.empty())),
                null,
                -1,
                EnumSet.of(AstNormalizer.NormalizationResult.QueryCachingFlags.IS_ADMIN_STATEMENT,
                        AstNormalizer.NormalizationResult.QueryCachingFlags.WITH_NO_CACHE_OPTION));
    }

    @Test
    void likePatternConstantIsStripped() throws RelationalException {
        // Verify that the LIKE pattern constant is stripped and replaced with a placeholder,
        // so queries with different LIKE patterns share the same canonical representation.
        validate(List.of(
                        "select * from t1 where col1 like 'hello%'",
                        "select * from t1 where col1 like 'world%'"),
                "SELECT * FROM \"T1\" WHERE \"COL1\" LIKE ? ",
                List.of(Map.of(constantId(7), "hello%"),
                        Map.of(constantId(7), "world%")));
    }

    @Test
    void windowFunctionOptionsAreNotStripped() throws Exception {
        // Test that EF_SEARCH option in window function is preserved during normalization
        validate("select * from t1 qualify row_number() over (partition by zone order by distance OPTIONS EF_SEARCH = 100) < 10",
                "SELECT * FROM \"T1\" QUALIFY ROW_NUMBER ( ) OVER ( PARTITION BY \"ZONE\" ORDER BY \"DISTANCE\" OPTIONS EF_SEARCH = 100 ) < ? ",
                Map.of(constantId(22), 10));
    }

    @Nonnull
    private String normalizeQuery(@Nonnull final String functionDdl) throws RelationalException {
        final var normalizer = AstNormalizer.normalizeAst(fakeSchemaTemplate,
                QueryParser.parse(functionDdl), PreparedParams.empty(),
                plannerConfiguration, false, PlanHashable.PlanHashMode.VC0, functionDdl, evaluationConstants);
        return normalizer.getQueryCacheKey().getCanonicalQueryString();
    }

    @Test
    void indexHintIsPartOfTheCanonicalQueryString() throws RelationalException {
        validate("select * from t1 use index (i1)",
                "SELECT * FROM \"T1\" USE INDEX ( \"I1\" ) ");
    }

    @Test
    void explainAndNonExplainProduceSameCanonicalQueryString() throws RelationalException {
        final var selQ = "select * from t1 where c1 > 42";
        final var expQ = "explain select * from t1 where c1 > 42";

        final var selPT = QueryParser.parse(selQ);
        final var expPT = QueryParser.parse(expQ);

        final var selRes = AstNormalizer.normalizeAst(fakeSchemaTemplate, selPT,
                PreparedParams.empty(), plannerConfiguration, false,
                PlanHashable.PlanHashMode.VC0, selQ, evaluationConstants);
        final var expRes = AstNormalizer.normalizeAst(fakeSchemaTemplate, expPT,
                PreparedParams.empty(), plannerConfiguration, false,
                PlanHashable.PlanHashMode.VC0, expQ, evaluationConstants);

        // compare NormalizationResult
        Assertions.assertThat(expRes.getQueryCacheKey().getCanonicalQueryString())
                .as("NormalizationResult canonical query string differs between explain and non-explain")
                .isEqualTo(selRes.getQueryCacheKey().getCanonicalQueryString());
        Assertions.assertThat(expRes.getQueryCacheKey().hashCode())
                .as("NormalizationResult query cache key hash differs between explain and non-explain")
                .isEqualTo(selRes.getQueryCacheKey().hashCode());
        Assertions.assertThat(expRes.getQueryCachingFlags())
                .as("NormalizationResult query caching flags differ between explain and non-explain")
                .isEqualTo(selRes.getQueryCachingFlags());
    }

    @Test
    void visitFullDescribeStatementThrows() throws ReflectiveOperationException {
        final var constructor = AstNormalizer.class.getDeclaredConstructor(
                PreparedParams.class, boolean.class, PlanHashable.PlanHashMode.class, boolean.class, QueryEvaluationConstants.class);
        constructor.setAccessible(true);
        final AstNormalizer normalizer = constructor.newInstance(PreparedParams.empty(), false, PlanHashable.PlanHashMode.VC0, false, QueryEvaluationConstants.empty());

        Assertions.assertThatThrownBy(() -> normalizer.visitFullDescribeStatement(new RelationalParser.FullDescribeStatementContext(null, -1)))
                .isInstanceOf(UncheckedRelationalException.class)
                .hasMessageContaining("Explain/Describe statement should not appear at the parser level");
    }

    @Test
    void queryCacheKeyToString() {
        final var key = QueryCacheKey.of("select ? from testTable", plannerConfiguration, "someAuxiliaryMetadata", 3);
        final var expected = "(3 || someAuxiliaryMetadata)||select ? from testTable||" + key.hashCode();
        Assertions.assertThat(key).hasToString(expected);
    }

    @Nonnull
    private static Stream<Arguments> intervalLiteralsSource() {
        return Stream.of(
                Arguments.of("interval '2' day",
                        Duration.ofDays(2)),
                Arguments.of("interval '1 18:00:00' day to second",
                        Duration.ofHours(24 + 18)),
                Arguments.of("interval '05:01' minute to second",
                        Duration.ofSeconds(5 * 60 + 1)),
                Arguments.of("interval '7' minute",
                        Duration.ofMinutes(7)),
                Arguments.of("interval '28:59:50.512' hour to second",
                        Duration.ofHours(28)
                                .plus(Duration.ofMinutes(59))
                                .plus(Duration.ofSeconds(50))
                                .plus(Duration.ofMillis(512))));
    }

    @ParameterizedTest
    @MethodSource("intervalLiteralsSource")
    void visitQueryWithDayTimeIntervalLiterals(@Nonnull String intervalLiteralString, @Nonnull Duration expectedDuration) throws Exception {
        // Verify that different day-time INTERVAL literals with different qualifiers all share
        // the same canonical representation.
        validate("select * from T where timestamp > current_timestamp() - " + intervalLiteralString,
                "SELECT * FROM \"T\" WHERE \"TIMESTAMP\" > CURRENT_TIMESTAMP ( ) - INTERVAL ? DAY TO SECOND ",
                Map.of(constantId(12), expectedDuration.toMillis()));
    }
}
