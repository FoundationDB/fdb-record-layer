/*
 * YamlIntegrationTests.java
 *
 * This source file is part of the FoundationDB open source project
 *
 * Copyright 2021-2026 Apple Inc. and the FoundationDB project authors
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

import com.apple.foundationdb.relational.yamltests.MaintainYamlTestConfig;
import com.apple.foundationdb.relational.yamltests.YamlTest;
import com.apple.foundationdb.relational.yamltests.YamlTestConfigFilters;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.TestTemplate;

/**
 * Class covering the standard integration tests specified by yamsql files.
 *
 * <p>Note: Use {@link MaintainYamlTestConfig} using {@link YamlTestConfigFilters#CORRECT_EXPECTATIONS} or similar
 * to correct explain strings and/or planner metrics. That annotation works both on class and on method level.
 * Note: Use {@link com.apple.foundationdb.relational.yamltests.DebugPlanner} on a specific test in this class to bring
 * up the {@link com.apple.foundationdb.record.query.plan.cascades.debug.PlannerRepl} debugger implementation.
 */
@YamlTest
public class YamlIntegrationTests {

    @TestTemplate
    public void showcasingTests(YamlTest.Runner runner) throws Exception {
        runner.runYamsql("showcasing-tests.yamsql");
    }

    @TestTemplate
    public void aggregateEmptyTable(YamlTest.Runner runner) throws Exception {
        runner.runYamsql("aggregate-empty-table.yamsql");
    }

    @TestTemplate
    public void aggregateIndexTests(YamlTest.Runner runner) throws Exception {
        runner.runYamsql("aggregate-index-tests.yamsql");
    }

    @TestTemplate
    public void aggregateIndexTestsCount(YamlTest.Runner runner) throws Exception {
        runner.runYamsql("aggregate-index-tests-count.yamsql");
    }

    @TestTemplate
    public void aggregateIndexTestsCountEmpty(YamlTest.Runner runner) throws Exception {
        runner.runYamsql("aggregate-index-tests-count-empty.yamsql");
    }

    @TestTemplate
    public void aliasTest(YamlTest.Runner runner) throws Exception {
        runner.runYamsql("alias-tests.yamsql");
    }

    @TestTemplate
    void arrayAggTests(YamlTest.Runner runner) throws Exception {
        runner.runYamsql("array-agg-tests.yamsql");
    }

    @TestTemplate
    void arrayConcatAggTests(YamlTest.Runner runner) throws Exception {
        runner.runYamsql("array-concat-agg-tests.yamsql");
    }

    @TestTemplate
    void arrayJoinAt(YamlTest.Runner runner) throws Exception {
        runner.runYamsql("array-join-at.yamsql");
    }

    @TestTemplate
    void arraySortTests(YamlTest.Runner runner) throws Exception {
        runner.runYamsql("array-sort-tests.yamsql");
    }

    @TestTemplate
    void arrays(YamlTest.Runner runner) throws Exception {
        runner.runYamsql("arrays.yamsql");
    }

    @TestTemplate
    void arraysCardinality(YamlTest.Runner runner) throws Exception {
        runner.runYamsql("arrays-cardinality.yamsql");
    }

    @TestTemplate
    void arraysOperators(YamlTest.Runner runner) throws Exception {
        runner.runYamsql("arrays-operators.yamsql");
    }

    @TestTemplate
    void arraysUnnesting(YamlTest.Runner runner) throws Exception {
        runner.runYamsql("arrays-unnesting.yamsql");
    }

    @TestTemplate
    void arraysUnnestingDocumentationQueries(YamlTest.Runner runner) throws Exception {
        runner.runYamsql("arrays-unnesting-documentation-queries.yamsql");
    }

    @TestTemplate
    public void betweenTest(YamlTest.Runner runner) throws Exception {
        runner.runYamsql("between.yamsql");
    }

    @TestTemplate
    public void bitmap(YamlTest.Runner runner) throws Exception {
        runner.runYamsql("bitmap-aggregate-index.yamsql");
    }

    @TestTemplate
    void bitwiseAggregateTests(YamlTest.Runner runner) throws Exception {
        runner.runYamsql("bitwise-aggregate-tests.yamsql");
    }

    @TestTemplate
    void booleanTypes(YamlTest.Runner runner) throws Exception {
        runner.runYamsql("boolean.yamsql");
    }

    @TestTemplate
    void boolLiteralPredicate(YamlTest.Runner runner) throws Exception {
        runner.runYamsql("boolean-ddl.yamsql");
    }

    @TestTemplate
    void bytes(YamlTest.Runner runner) throws Exception {
        runner.runYamsql("bytes.yamsql");
    }

    @TestTemplate
    void cachedPlanCosting(YamlTest.Runner runner) throws Exception {
        runner.runYamsql("cached-plan-costing.yamsql");
    }

    @TestTemplate
    void mergeComparisonKeys(YamlTest.Runner runner) throws Exception {
        runner.runYamsql("merge-comparison-keys.yamsql");
    }

    @TestTemplate
    void stringOrder(YamlTest.Runner runner) throws Exception {
        runner.runYamsql("string-order.yamsql");
    }

    @TestTemplate
    public void caseSensitivityTest(YamlTest.Runner runner) throws Exception {
        runner.runYamsql("case-sensitivity.yamsql");
    }

    @TestTemplate
    public void caseWhen(YamlTest.Runner runner) throws Exception {
        runner.runYamsql("case-when.yamsql");
    }

    @TestTemplate
    public void castTests(YamlTest.Runner runner) throws Exception {
        runner.runYamsql("cast-tests.yamsql");
    }

    @TestTemplate
    void catalog(YamlTest.Runner runner) throws Exception {
        runner.runYamsql("catalog.yamsql");
    }

    @TestTemplate
    public void compositeAggregates(YamlTest.Runner runner) throws Exception {
        runner.runYamsql("composite-aggregates.yamsql");
    }

    @TestTemplate
    void createDrop(YamlTest.Runner runner) throws Exception {
        runner.runYamsql("create-drop.yamsql");
    }

    @TestTemplate
    @Disabled("TODO (Cannot insert into table after dropping and recreating schema template when using EmbeddedJDBCDriver)")
    public void createDropCreateTemplate(YamlTest.Runner runner) throws Exception {
        runner.runYamsql("create-drop-create-template.yamsql");
    }

    @TestTemplate
    public void crossJoinTests(YamlTest.Runner runner) throws Exception {
        runner.runYamsql("cross-join-tests.yamsql");
    }


    @TestTemplate
    public void cte(YamlTest.Runner runner) throws Exception {
        runner.runYamsql("cte.yamsql");
    }

    @TestTemplate
    @Disabled // TODO ([Wave 1] Relational returns deprecated fields for SELECT *)
    public void deprecatedFieldsTestsWithProto(YamlTest.Runner runner) throws Exception {
        runner.runYamsql("deprecated-fields-tests-proto.yamsql");
    }

    @TestTemplate
    public void disabledIndexWithProto(YamlTest.Runner runner) throws Exception {
        runner.runYamsql("disabled-index-tests-proto.yamsql");
    }

    @TestTemplate
    void distinctFrom(YamlTest.Runner runner) throws Exception {
        runner.runYamsql("distinct-from.yamsql");
    }

    @TestTemplate
    public void enumDistinctFromFunction(YamlTest.Runner runner) throws Exception {
        runner.runYamsql("enum-distinct-from-function.yamsql");
    }

    @TestTemplate
    public void enumTest(YamlTest.Runner runner) throws Exception {
        runner.runYamsql("enum.yamsql");
    }

    @TestTemplate
    public void existsInSelect(YamlTest.Runner runner) throws Exception {
        runner.runYamsql("exists-in-select.yamsql");
    }

    @TestTemplate
    public void fieldIndexTestsProto(YamlTest.Runner runner) throws Exception {
        runner.runYamsql("field-index-tests-proto.yamsql");
    }

    @TestTemplate
    public void fieldOptionsExtensionTest(YamlTest.Runner runner) throws Exception {
        runner.runYamsql("field-options-extension.yamsql");
    }

    @TestTemplate
    void functions(YamlTest.Runner runner) throws Exception {
        runner.runYamsql("functions.yamsql");
    }

    @TestTemplate
    public void geospatialSearchTest(YamlTest.Runner runner) throws Exception {
        runner.runYamsql("geospatial-search.yamsql");
    }

    @TestTemplate
    public void groupByTests(YamlTest.Runner runner) throws Exception {
        runner.runYamsql("groupby-tests.yamsql");
    }

    @TestTemplate
    public void guardiannSemanticSearchTest(YamlTest.Runner runner) throws Exception {
        runner.runYamsql("guardiann-semantic-search.yamsql");
    }

    @TestTemplate
    public void inPredicate(YamlTest.Runner runner) throws Exception {
        runner.runYamsql("in-predicate.yamsql");
    }

    @TestTemplate
    public void indexedFunctions(YamlTest.Runner runner) throws Exception {
        runner.runYamsql("indexed-functions.yamsql");
    }

    @TestTemplate
    public void insertEnum(YamlTest.Runner runner) throws Exception {
        runner.runYamsql("insert-enum.yamsql");
    }

    @TestTemplate
    public void insertsUpdatesDeletes(YamlTest.Runner runner) throws Exception {
        runner.runYamsql("inserts-updates-deletes.yamsql");
    }

    @TestTemplate
    public void joinTests(YamlTest.Runner runner) throws Exception {
        runner.runYamsql("join-tests.yamsql");
    }

    @TestTemplate
    public void joinTestsOuter(YamlTest.Runner runner) throws Exception {
        runner.runYamsql("join-tests-outer.yamsql");
    }

    @TestTemplate
    public void joinTestsOuterAutoQa(YamlTest.Runner runner) throws Exception {
        runner.runYamsql("join-tests-outer-auto-qa.yamsql");
    }

    @TestTemplate
    public void joinRowVersionTests(YamlTest.Runner runner) throws Exception {
        runner.runYamsql("join-tests-row-version.yamsql");
    }

    @TestTemplate
    public void joinWithOrderByTests(YamlTest.Runner runner) throws Exception {
        runner.runYamsql("join-with-order-by-tests.yamsql");
    }

    @TestTemplate
    void like(YamlTest.Runner runner) throws Exception {
        runner.runYamsql("like.yamsql");
    }

    @TestTemplate
    public void literalExtractionTests(YamlTest.Runner runner) throws Exception {
        runner.runYamsql("null-extraction-tests.yamsql");
    }

    @TestTemplate
    public void literalTests(YamlTest.Runner runner) throws Exception {
        runner.runYamsql("literal-tests.yamsql");
    }

    @TestTemplate
    public void maxRows(YamlTest.Runner runner) throws Exception {
        runner.runYamsql("maxRows.yamsql");
    }

    @TestTemplate
    public void multiClusterIsolation(YamlTest.Runner runner) throws Exception {
        runner.runYamsql("multi-cluster-isolation.yamsql");
    }

    @TestTemplate
    public void copyBasic(YamlTest.Runner runner) throws Exception {
        runner.runYamsql("copy-basic.yamsql");
    }

    @TestTemplate
    public void indexDdl(YamlTest.Runner runner) throws Exception {
        runner.runYamsql("index-ddl.yamsql");
    }

    @TestTemplate
    public void indexDdlValuesOnly(YamlTest.Runner runner) throws Exception {
        runner.runYamsql("index-ddl-values-only.yamsql");
    }

    @TestTemplate
    public void indexDdlAggregatesOnly(YamlTest.Runner runner) throws Exception {
        runner.runYamsql("index-ddl-aggregates-only.yamsql");
    }

    @TestTemplate
    public void keywordCaseInsensitivity(YamlTest.Runner runner) throws Exception {
        runner.runYamsql("keyword-case-insensitivity.yamsql");
    }

    @TestTemplate
    public void nested(YamlTest.Runner runner) throws Exception {
        runner.runYamsql("nested-tests.yamsql");
    }

    @TestTemplate
    public void nestedWithNulls(YamlTest.Runner runner) throws Exception {
        runner.runYamsql("nested-with-nulls.yamsql");
    }

    @TestTemplate
    public void nestedWithNullsProto(YamlTest.Runner runner) throws Exception {
        runner.runYamsql("nested-with-nulls-proto.yamsql");
    }

    @TestTemplate
    public void nullOperator(YamlTest.Runner runner) throws Exception {
        runner.runYamsql("null-operator-tests.yamsql");
    }

    @TestTemplate
    public void orderBy(YamlTest.Runner runner) throws Exception {
        runner.runYamsql("orderby.yamsql");
    }

    @TestTemplate
    public void prepared(YamlTest.Runner runner) throws Exception {
        runner.runYamsql("prepared.yamsql");
    }

    @TestTemplate
    public void primaryKey(YamlTest.Runner runner) throws Exception {
        runner.runYamsql("primary-key-tests.yamsql");
    }

    @TestTemplate
    public void pseudoFieldClash(YamlTest.Runner runner) throws Exception {
        runner.runYamsql("pseudo-field-clash.yamsql");
    }

    @TestTemplate
    public void recursiveCte(YamlTest.Runner runner) throws Exception {
        runner.runYamsql("recursive-cte.yamsql");
    }

    @TestTemplate
    public void rightDeepPlanTests(YamlTest.Runner runner) throws Exception {
        runner.runYamsql("right-deep-plan-tests.yamsql");
    }

    @TestTemplate
    public void scenarioTests(YamlTest.Runner runner) throws Exception {
        runner.runYamsql("scenario-tests.yamsql");
    }

    @TestTemplate
    public void scopedKeysetPagination(YamlTest.Runner runner) throws Exception {
        runner.runYamsql("scoped-keyset-pagination.yamsql");
    }

    @TestTemplate
    public void selectAStar(YamlTest.Runner runner) throws Exception {
        runner.runYamsql("select-a-star.yamsql");
    }

    @TestTemplate
    public void serializationOptions(YamlTest.Runner runner) throws Exception {
        runner.runYamsql("serialization-options.yamsql");
    }

    @TestTemplate
    public void semanticSearchTest(YamlTest.Runner runner) throws Exception {
        runner.runYamsql("semantic-search.yamsql");
    }

    @TestTemplate
    public void semanticSearchTestAdvancedMetrics(YamlTest.Runner runner) throws Exception {
        runner.runYamsql("semantic-search-advanced-metrics.yamsql");
    }

    @TestTemplate
    public void setupWithConnectionOptionsTest(YamlTest.Runner runner) throws Exception {
        runner.runYamsql("setup-with-connection-options.yamsql");
    }

    @TestTemplate
    public void skippedFieldNumberProto(YamlTest.Runner runner) throws Exception {
        runner.runYamsql("skipped-field-number-proto.yamsql");
    }

    @TestTemplate
    public void isolationLevelSnapshot(YamlTest.Runner runner) throws Exception {
        runner.runYamsql("isolation-level-snapshot.yamsql");
    }

    @TestTemplate
    public void slidingWindowSemanticSearchTest(YamlTest.Runner runner) throws Exception {
        runner.runYamsql("sliding-window-semantic-search.yamsql");
    }

    @TestTemplate
    public void sparseIndex(YamlTest.Runner runner) throws Exception {
        runner.runYamsql("sparse-index-tests.yamsql");
    }

    @TestTemplate
    public void sqlComments(YamlTest.Runner runner) throws Exception {
        runner.runYamsql("sql-comments.yamsql");
    }

    @TestTemplate
    public void sqlFunctionsTest(YamlTest.Runner runner) throws Exception {
        runner.runYamsql("sql-functions.yamsql");
    }

    @TestTemplate
    public void sqlFunctionsAutoQaTest(YamlTest.Runner runner) throws Exception {
        runner.runYamsql("sql-functions-auto-qa.yamsql");
    }

    @TestTemplate
    public void sqlFunctionsWithStructParametersTest(YamlTest.Runner runner) throws Exception {
        runner.runYamsql("sql-functions-with-struct-parameters.yamsql");
    }

    @TestTemplate
    public void sqlFunctionsWithStructParametersAutoQATest(YamlTest.Runner runner) throws Exception {
        runner.runYamsql("sql-functions-with-struct-parameters-auto-qa.yamsql");
    }

    @TestTemplate
    public void datetimeValueFunctions(YamlTest.Runner runner) throws Exception {
        runner.runYamsql("datetime-value-functions.yamsql");
    }

    @TestTemplate
    public void standardTests(YamlTest.Runner runner) throws Exception {
        runner.runYamsql("standard-tests.yamsql");
    }

    @TestTemplate
    public void schemaTemplateStoredQueries(YamlTest.Runner runner) throws Exception {
        runner.runYamsql("schema-template-stored-queries.yamsql");
    }

    @TestTemplate
    public void standardTestsWithMetaData(YamlTest.Runner runner) throws Exception {
        runner.runYamsql("standard-tests-metadata.yamsql");
    }

    @TestTemplate
    public void standardTestsWithProto(YamlTest.Runner runner) throws Exception {
        runner.runYamsql("standard-tests-proto.yamsql");
    }

    @TestTemplate
    public void starExpressionColumnNames(YamlTest.Runner runner) throws Exception {
        runner.runYamsql("star-expression-metadata.yamsql");
    }

    @TestTemplate
    public void structTypeNullabilityVariants(YamlTest.Runner runner) throws Exception {
        runner.runYamsql("struct-type-nullability-variants.yamsql");
    }

    @TestTemplate
    public void subqueryTests(YamlTest.Runner runner) throws Exception {
        runner.runYamsql("subquery-tests.yamsql");
    }

    @TestTemplate
    public void tableFunctionsTest(YamlTest.Runner runner) throws Exception {
        runner.runYamsql("table-functions.yamsql");
    }

    @TestTemplate
    public void transactionalCallsTest(YamlTest.Runner runner) throws Exception {
        runner.runYamsql("transactions-tests.yamsql");
    }

    @TestTemplate
    public void union(YamlTest.Runner runner) throws Exception {
        runner.runYamsql("union.yamsql");
    }

    @TestTemplate
    public void unionEmptyTables(YamlTest.Runner runner) throws Exception {
        runner.runYamsql("union-empty-tables.yamsql");
    }

    @TestTemplate
    public void unnestedRecordTypeIndexes(YamlTest.Runner runner) throws Exception {
        runner.runYamsql("unnested-record-type-indexes.yamsql");
    }

    @TestTemplate
    public void updateDeleteReturning(YamlTest.Runner runner) throws Exception {
        runner.runYamsql("update-delete-returning.yamsql");
    }

    @TestTemplate
    public void userDefinedMacroFunctionTests(YamlTest.Runner runner) throws Exception {
        runner.runYamsql("user-defined-macro-function-tests.yamsql");
    }

    @TestTemplate
    public void userDefinedMacroFunctionTestsAutoQa(YamlTest.Runner runner) throws Exception {
        runner.runYamsql("user-defined-macro-function-tests-auto-qa.yamsql");
    }

    @TestTemplate
    public void userDefinedFunctionsAndTypesInMetadata(YamlTest.Runner runner) throws Exception {
        runner.runYamsql("user-defined-functions-and-types-in-metadata-tests.yamsql");
    }

    @TestTemplate
    public void uuidPreparedTest(YamlTest.Runner runner) throws Exception {
        runner.runYamsql("uuid-prepared.yamsql");
    }

    @TestTemplate
    public void uuidNonPreparedTest(YamlTest.Runner runner) throws Exception {
        runner.runYamsql("uuid-non-prepared.yamsql");
    }

    /**
     * Tests that validate the way that identifiers get translated back and forth from Protobuf.
     *
     * @param runner test runner to use
     * @throws Exception any exceptions during the test
     * @see MetaDataExportUtilityTests#createValidIdentifiersMetaData() for how the custom meta-data is generated
     */
    @TestTemplate
    public void validIdentifierTests(YamlTest.Runner runner) throws Exception {
        runner.runYamsql("valid-identifiers.yamsql");
    }

    @TestTemplate
    public void vectorEnginePreferenceTests(YamlTest.Runner runner) throws Exception {
        runner.runYamsql("vector-engine-preference.yamsql");
    }

    @TestTemplate
    public void vectorMixedVersionMetadataTests(YamlTest.Runner runner) throws Exception {
        runner.runYamsql("vector-mixed-version-metadata.yamsql");
    }

    @TestTemplate
    public void vectorTests(YamlTest.Runner runner) throws Exception {
        runner.runYamsql("vector.yamsql");
    }

    @TestTemplate
    public void versionsTests(YamlTest.Runner runner) throws Exception {
        runner.runYamsql("versions-tests.yamsql");
    }

    @TestTemplate
    public void versionsWithSingleTypeTests(YamlTest.Runner runner) throws Exception {
        runner.runYamsql("versions-with-single-type-tests.yamsql");
    }

    @TestTemplate
    public void viewsTest(YamlTest.Runner runner) throws Exception {
        runner.runYamsql("views.yamsql");
    }

    @TestTemplate
    public void viewOrderPushdown(YamlTest.Runner runner) throws Exception {
        runner.runYamsql("view-order-pushdown.yamsql");
    }

    @TestTemplate
    public void whereBooleanOperand(YamlTest.Runner runner) throws Exception {
        runner.runYamsql("where-boolean-operand.yamsql");
    }

    @TestTemplate
    public void simpleQueryWithDifferentDebuggersTest(YamlTest.Runner runner) throws Exception {
        runner.runYamsql("simple-query-with-different-debuggers.yamsql");
    }

    @TestTemplate
    public void largeRecord(YamlTest.Runner runner) throws Exception {
        runner.runYamsql("large-record.yamsql");
    }

    @TestTemplate
    public void largeRecordFails(YamlTest.Runner runner) throws Exception {
        runner.runYamsql("large-record-fails.yamsql");
    }

    @TestTemplate
    public void recordTypeKeyTest(YamlTest.Runner runner) throws Exception {
        runner.runYamsql("record-type-key-tests.yamsql");
    }

    @TestTemplate
    public void filterIndexTest(YamlTest.Runner runner) throws Exception {
        runner.runYamsql("filter-index.yamsql");
    }

    @TestTemplate
    public void selectWithoutFrom(YamlTest.Runner runner) throws Exception {
        runner.runYamsql("select-without-from.yamsql");
    }
}
