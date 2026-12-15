/*
 * JoinedSyntheticTableIndexTest.java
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

package com.apple.foundationdb.relational.api.ddl;

import com.apple.foundationdb.record.metadata.IndexComparison;
import com.apple.foundationdb.record.metadata.IndexPredicate;
import com.apple.foundationdb.record.metadata.IndexTypes;
import com.apple.foundationdb.record.metadata.Key;
import com.apple.foundationdb.record.metadata.expressions.KeyExpression;
import com.apple.foundationdb.relational.api.Options;
import com.apple.foundationdb.relational.api.exceptions.ErrorCode;
import com.apple.foundationdb.relational.api.metadata.SchemaTemplate;
import com.apple.foundationdb.relational.recordlayer.EmbeddedRelationalExtension;
import com.apple.foundationdb.relational.recordlayer.RelationalConnectionRule;
import com.apple.foundationdb.relational.recordlayer.Utils;
import com.apple.foundationdb.relational.recordlayer.ddl.AbstractMetadataOperationsFactory;
import com.apple.foundationdb.relational.recordlayer.metadata.RecordLayerIndex;
import com.apple.foundationdb.relational.recordlayer.metadata.RecordLayerJoinedSyntheticTable;
import com.apple.foundationdb.relational.recordlayer.metadata.RecordLayerSchemaTemplate;
import com.apple.foundationdb.relational.util.Assert;
import com.apple.foundationdb.relational.utils.SimpleDatabaseRule;
import com.apple.foundationdb.relational.utils.TestSchemas;
import com.google.common.collect.Iterables;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import javax.annotation.Nonnull;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Consumer;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static org.assertj.core.api.AssertionsForClassTypes.assertThat;

/**
 * Tests the metadata produced by {@code CREATE INDEX} over a join of two or more tables.
 *
 * <p>An index whose columns come from several tables is defined on a joined synthetic record type, with one
 * inner-joined constituent per table and key expressions rooted at a constituent alias. The equalities relating
 * the tables become the synthetic table's join conditions rather than an index predicate.
 *
 * <p>Each scenario is spelled several ways — a comma join with the equality in {@code WHERE}, an explicit
 * {@code INNER JOIN ... ON}, or {@code INNER JOIN ... USING} — and all must produce identical metadata. They converge
 * because an {@code ON} condition, and the equalities a {@code USING} clause stands for, are conjoined into the
 * {@code WHERE} predicate while the query graph is built.
 *
 * <p>Constituents are named {@code joined_0}, {@code joined_1}, ... rather than after the plan's correlations, which
 * are generated per run and so cannot be persisted. The ordinals follow the order the definition names its tables in,
 * which is the same every time it is compiled, so the assertions below name each constituent's alias outright.
 */
public class JoinedSyntheticTableIndexTest {

    private static final String COMMA_JOIN = "comma join + WHERE";
    private static final String INNER_JOIN = "explicit INNER JOIN ... ON";
    private static final String USING_JOIN = "explicit INNER JOIN ... USING";
    private static final String REVERSED_COMMA_JOIN = "comma join + WHERE, tables named in reverse";
    private static final String VIEW_COMMA_JOIN = "view + comma join";
    private static final String VIEW_INNER_JOIN = "view + INNER JOIN ... ON";
    private static final String VIEW_USING_JOIN = "view + INNER JOIN ... USING";

    private static final String TWO_TABLE_SCHEMA = "CREATE SCHEMA TEMPLATE test_template " +
            "CREATE TABLE T1(k bigint, x bigint, primary key(k)) " +
            "CREATE TABLE T2(k bigint, y bigint, primary key(k)) ";

    private static final String THREE_TABLE_SCHEMA = TWO_TABLE_SCHEMA +
            "CREATE TABLE T3(k bigint, z bigint, primary key(k)) ";

    private static final String ARRAY_SCHEMA = "CREATE SCHEMA TEMPLATE test_template " +
            "CREATE TYPE AS STRUCT A(p bigint, q bigint) " +
            "CREATE TABLE T1(k bigint, x bigint, a A array, primary key(k)) " +
            "CREATE TABLE T2(k bigint, y bigint, primary key(k)) ";

    @RegisterExtension
    @Order(0)
    public final EmbeddedRelationalExtension relationalExtension = new EmbeddedRelationalExtension();

    @RegisterExtension
    @Order(2)
    public final SimpleDatabaseRule database = new SimpleDatabaseRule(JoinedSyntheticTableIndexTest.class,
            TestSchemas.books(), Options.builder().withOption(Options.Name.CASE_SENSITIVE_IDENTIFIERS, true).build(), null);

    @RegisterExtension
    @Order(3)
    public final RelationalConnectionRule connection = new RelationalConnectionRule(database::getConnectionUri)
            .withSchema("TEST_SCHEMA")
            .withOptions(Options.builder().withOption(Options.Name.CASE_SENSITIVE_IDENTIFIERS, true).build());

    public JoinedSyntheticTableIndexTest() throws SQLException {
    }

    @BeforeAll
    public static void setup() {
        Utils.enableCascadesDebugger();
    }

    void shouldWorkWithInjectedFactory(@Nonnull final String query,
                                       @Nonnull final MetadataOperationsFactory metadataOperationsFactory) throws Exception {
        DdlTestUtil.shouldWorkWithInjectedFactory(connection, database.getSchemaTemplateName(),
                "/JoinedSyntheticTableIndexTest", query, metadataOperationsFactory);
    }

    @Nonnull
    private static RecordLayerJoinedSyntheticTable soleJoinedTable(@Nonnull final SchemaTemplate template,
                                                                   @Nonnull final String indexName) {
        // No index is left on either stored table: the index belongs to the synthetic table.
        final var tables = Assertions.assertDoesNotThrow(template::getTables);
        tables.forEach(table -> assertThat(table.getIndexes().size()).isEqualTo(0));

        final var recordLayerTemplate = Assert.castUnchecked(template, RecordLayerSchemaTemplate.class);
        final var joinedTables = recordLayerTemplate.getJoinedSyntheticTables();
        assertThat(joinedTables.size()).isEqualTo(1);
        final var joinedTable = joinedTables.stream().findFirst().orElseThrow();
        assertThat(joinedTable.getName()).isEqualTo("__joined_" + indexName);

        // What the DDL produced has to serialize into valid RecordMetaData. RecordMetaDataBuilder.build()
        // validates, and JoinedRecordTypeBuilder rejects a join naming a constituent it does not know, so this
        // is what shows the synthetic table and its index are legally constructed — not merely well-formed in
        // the relational model.
        final var recordMetaData = Assertions.assertDoesNotThrow(recordLayerTemplate::toRecordMetadata);
        Assertions.assertTrue(recordMetaData.getSyntheticRecordTypes().containsKey(joinedTable.getName()),
                () -> "joined synthetic table missing from serialized metadata, got "
                        + recordMetaData.getSyntheticRecordTypes().keySet());
        return joinedTable;
    }

    /** The alias of the constituent the definition names {@code ordinal}-th, counting from zero. */
    @Nonnull
    private static String joined(final int ordinal) {
        return "joined_" + ordinal;
    }

    /**
     * Asserts the constituents, in order: the {@code n}-th is registered under {@code joined_n} and joins the
     * {@code n}-th of {@code tableNames}.
     */
    private static void assertConstituents(@Nonnull final RecordLayerJoinedSyntheticTable joinedTable,
                                           @Nonnull final String... tableNames) {
        final var expected = IntStream.range(0, tableNames.length)
                .mapToObj(ordinal -> List.of(joined(ordinal), tableNames[ordinal]))
                .collect(Collectors.toList());
        assertThat(joinedTable.getConstituents().stream()
                .map(constituent -> List.of(constituent.alias(), constituent.tableName()))
                .collect(Collectors.toList())).isEqualTo(expected);
    }

    /** A join condition relating {@code leftColumn} of one constituent to {@code rightColumn} of another. */
    @Nonnull
    private static RecordLayerJoinedSyntheticTable.JoinCondition joinCondition(@Nonnull final String leftAlias,
                                                                             @Nonnull final String leftColumn,
                                                                             @Nonnull final String rightAlias,
                                                                             @Nonnull final String rightColumn) {
        return new RecordLayerJoinedSyntheticTable.JoinCondition(leftAlias, Key.Expressions.field(leftColumn),
                rightAlias, Key.Expressions.field(rightColumn));
    }

    /** The key expression a constituent's column contributes: {@code field(alias).nest(column)}, no fan-out. */
    @Nonnull
    private static KeyExpression aliasColumn(@Nonnull final String alias, @Nonnull final String column) {
        return Key.Expressions.field(alias, KeyExpression.FanType.None).nest(column);
    }

    /** A filter as stored with an index: a column of the constituent registered under {@code alias}, compared. */
    @Nonnull
    private static IndexPredicate filter(@Nonnull final String alias, @Nonnull final String column,
                                         @Nonnull final IndexComparison.SimpleComparison.ComparisonType comparisonType,
                                         @Nonnull final Object operand) {
        return new IndexPredicate.ValuePredicate(List.of(alias, column),
                new IndexComparison.SimpleComparison(comparisonType, operand));
    }

    /** Asserts the index stores exactly {@code expected} as its predicate. */
    private static void assertPredicate(@Nonnull final RecordLayerIndex index, @Nonnull final IndexPredicate expected) {
        assertThat(index.getPredicate()).isEqualTo(expected.toProto());
    }

    @Nonnull
    private AbstractMetadataOperationsFactory assertingFactory(@Nonnull final Consumer<SchemaTemplate> assertions) {
        return new AbstractMetadataOperationsFactory() {
            @Nonnull
            @Override
            public ConstantAction getSaveSchemaTemplateConstantAction(@Nonnull SchemaTemplate template,
                                                                      @Nonnull Options templateProperties) {
                assertions.accept(template);
                return txn -> {
                };
            }
        };
    }

    private static void assertTwoTableJoin(@Nonnull final SchemaTemplate template,
                                           @Nonnull final String indexName,
                                           @Nonnull final List<String> tablesInOrder,
                                           @Nonnull final String leftTable) {
        final var joinedTable = soleJoinedTable(template, indexName);

        // One constituent per joined table, numbered in the order the definition names them.
        assertConstituents(joinedTable, tablesInOrder.toArray(new String[0]));
        final var t1 = joined(tablesInOrder.indexOf("T1"));
        final var t2 = joined(tablesInOrder.indexOf("T2"));

        // The WHERE/ON equality became the join condition, its sides as the equality is written.
        assertThat(joinedTable.getJoinConditions()).isEqualTo(List.of(leftTable.equals("T1")
                                                                      ? joinCondition(t1, "k", t2, "k")
                                                                      : joinCondition(t2, "k", t1, "k")));

        assertThat(joinedTable.getIndexes().size()).isEqualTo(1);
        final var index = joinedTable.getIndexes().stream().findFirst().orElseThrow();
        assertThat(index.getIndexType()).isEqualTo(IndexTypes.VALUE);
        assertThat(index.getName()).isEqualTo(indexName);
        assertThat(index.getTableName()).isEqualTo(joinedTable.getName());
        // No index predicate: the equality is the join, not a filter.
        assertThat(index.getPredicate()).isNull();
        assertThat(index.getKeyExpression()).isEqualTo(Key.Expressions.concat(
                aliasColumn(t1, "x"),
                aliasColumn(t2, "y")));

        // Writes to either joined table maintain the index, so it is attributed to both.
        final var tableIndexMapping = Assertions.assertDoesNotThrow(template::getTableIndexMapping);
        Assertions.assertTrue(tableIndexMapping.get("T1").contains(indexName),
                () -> "expected index on T1, got " + tableIndexMapping);
        Assertions.assertTrue(tableIndexMapping.get("T2").contains(indexName),
                () -> "expected index on T2, got " + tableIndexMapping);
    }

    @Nonnull
    private static Stream<Arguments> twoTableSpellings() {
        return Stream.of(
                Arguments.of(COMMA_JOIN, "mv1", List.of("T1", "T2"), "T1",
                        "CREATE INDEX mv1 AS SELECT a.x, b.y FROM T1 AS a, T2 AS b WHERE a.k = b.k "
                                + "order by a.x, b.y "),
                Arguments.of(INNER_JOIN, "mv1", List.of("T1", "T2"), "T1",
                        "CREATE INDEX mv1 AS SELECT a.x, b.y FROM T1 AS a INNER JOIN T2 AS b ON a.k = b.k "
                                + "order by a.x, b.y "),
                // Naming the tables the other way round numbers them the other way round.
                Arguments.of(REVERSED_COMMA_JOIN, "mv1", List.of("T2", "T1"), "T2",
                        "CREATE INDEX mv1 AS SELECT a.x, b.y FROM T2 AS b, T1 AS a WHERE b.k = a.k "
                                + "order by a.x, b.y "),
                Arguments.of(USING_JOIN, "mv1", List.of("T1", "T2"), "T1",
                        "CREATE INDEX mv1 AS SELECT a.x, b.y FROM T1 AS a INNER JOIN T2 AS b USING (k) "
                                + "order by a.x, b.y "),
                Arguments.of(VIEW_COMMA_JOIN, "i1", List.of("T1", "T2"), "T1",
                        "CREATE VIEW mv1 AS SELECT a.x, b.y FROM T1 AS a, T2 AS b WHERE a.k = b.k "
                                + "CREATE INDEX i1 on mv1(x, y)"),
                Arguments.of(VIEW_INNER_JOIN, "i1", List.of("T1", "T2"), "T1",
                        "CREATE VIEW mv1 AS SELECT a.x, b.y FROM T1 AS a INNER JOIN T2 AS b ON a.k = b.k "
                                + "CREATE INDEX i1 on mv1(x, y)"),
                Arguments.of(VIEW_USING_JOIN, "i1", List.of("T1", "T2"), "T1",
                        "CREATE VIEW mv1 AS SELECT a.x, b.y FROM T1 AS a INNER JOIN T2 AS b USING (k) "
                                + "CREATE INDEX i1 on mv1(x, y)"));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("twoTableSpellings")
    void createIndexOnTwoTableJoin(@Nonnull final String spelling, @Nonnull final String indexName,
                                   @Nonnull final List<String> tablesInOrder, @Nonnull final String leftTable,
                                   @Nonnull final String indexDdl) throws Exception {
        shouldWorkWithInjectedFactory(TWO_TABLE_SCHEMA + indexDdl,
                assertingFactory(template -> assertTwoTableJoin(template, indexName, tablesInOrder, leftTable)));
    }

    /**
     * Two columns of the same table separated by a column of another. A constituent is a single-valued field of the
     * joined record, navigated with no fan-out, so it may be referenced at any number of key positions.
     */
    @ParameterizedTest(name = "{0}")
    @MethodSource("nonAdjacentSpellings")
    void createIndexWithNonAdjacentColumnsOfOneTable(@Nonnull final String spelling,
                                                     @Nonnull final String indexDdl) throws Exception {
        shouldWorkWithInjectedFactory(TWO_TABLE_SCHEMA + indexDdl, assertingFactory(template -> {
            final var joinedTable = soleJoinedTable(template, "mv1");
            assertConstituents(joinedTable, "T1", "T2");
            final var index = joinedTable.getIndexes().stream().findFirst().orElseThrow();
            assertThat(index.getKeyExpression()).isEqualTo(Key.Expressions.concat(
                    aliasColumn(joined(0), "x"),
                    aliasColumn(joined(1), "y"),
                    aliasColumn(joined(0), "k")));
        }));
    }

    @Nonnull
    private static Stream<Arguments> nonAdjacentSpellings() {
        return Stream.of(
                Arguments.of(COMMA_JOIN,
                        "CREATE INDEX mv1 AS SELECT a.x, b.y, a.k FROM T1 AS a, T2 AS b WHERE a.k = b.k "
                                + "order by a.x, b.y, a.k "),
                Arguments.of(INNER_JOIN,
                        "CREATE INDEX mv1 AS SELECT a.x, b.y, a.k FROM T1 AS a INNER JOIN T2 AS b ON a.k = b.k "
                                + "order by a.x, b.y, a.k "));
    }

    @Test
    void createIndexOnThreeTableJoin() throws Exception {
        final String indexDdl = "CREATE INDEX mv1 AS SELECT a.x, b.y, c.z FROM T1 AS a, T2 AS b, T3 AS c "
                + "WHERE a.k = b.k AND b.k = c.k order by a.x, b.y, c.z ";
        shouldWorkWithInjectedFactory(THREE_TABLE_SCHEMA + indexDdl, assertingFactory(template -> {
            final var joinedTable = soleJoinedTable(template, "mv1");
            assertConstituents(joinedTable, "T1", "T2", "T3");
            // Two equalities, each relating a different pair of constituents.
            assertThat(joinedTable.getJoinConditions()).isEqualTo(List.of(
                    joinCondition(joined(0), "k", joined(1), "k"),
                    joinCondition(joined(1), "k", joined(2), "k")));
            final var index = joinedTable.getIndexes().stream().findFirst().orElseThrow();
            assertThat(index.getKeyExpression()).isEqualTo(Key.Expressions.concat(
                    aliasColumn(joined(0), "x"),
                    aliasColumn(joined(1), "y"),
                    aliasColumn(joined(2), "z")));
        }));
    }

    /** A self-join registers the same table twice, under two different constituent aliases. */
    @Test
    void createIndexOnSelfJoin() throws Exception {
        final String indexDdl = "CREATE INDEX mv1 AS SELECT a.x, c.x FROM T1 AS a, T1 AS c WHERE a.k = c.x "
                + "order by a.x, c.x ";
        shouldWorkWithInjectedFactory(TWO_TABLE_SCHEMA + indexDdl, assertingFactory(template -> {
            final var joinedTable = soleJoinedTable(template, "mv1");
            // Same table, distinct aliases — otherwise the two sides could not be told apart: `a` is named first, so
            // it is `joined_0`, and `c` is `joined_1`.
            assertConstituents(joinedTable, "T1", "T1");
            // The side compared on `k` is `a`, the side compared on `x` is `c`.
            assertThat(joinedTable.getJoinConditions()).isEqualTo(List.of(joinCondition(joined(0), "k", joined(1), "x")));

            // So the key is `a.x, c.x`, even though neither constituent can be told apart by its table name.
            final var index = joinedTable.getIndexes().stream().findFirst().orElseThrow();
            assertThat(index.getKeyExpression()).isEqualTo(Key.Expressions.concat(
                    aliasColumn(joined(0), "x"),
                    aliasColumn(joined(1), "x")));
        }));
    }

    /**
     * A self-join alongside a third table: the same table under two constituents, and a third related to one of them.
     * Each condition relates the constituents its predicate names, whichever of the two copies of the table that is.
     */
    @Test
    void createIndexOnSelfJoinWithAThirdTable() throws Exception {
        final String indexDdl = "CREATE INDEX mv1 AS SELECT a.x, c.x, b.y FROM T1 AS a, T1 AS c, T2 AS b "
                + "WHERE a.k = c.x AND c.k = b.k order by a.x, c.x, b.y ";
        shouldWorkWithInjectedFactory(TWO_TABLE_SCHEMA + indexDdl, assertingFactory(template -> {
            final var joinedTable = soleJoinedTable(template, "mv1");
            // `a`, `c` and `b` are `joined_0`, `joined_1` and `joined_2`, in the order the definition names them.
            assertConstituents(joinedTable, "T1", "T1", "T2");
            // `a.k = c.x` relates the two copies of T1, and `c.k = b.k` relates `c`, not `a`, to T2.
            assertThat(joinedTable.getJoinConditions()).isEqualTo(List.of(
                    joinCondition(joined(0), "k", joined(1), "x"),
                    joinCondition(joined(1), "k", joined(2), "k")));
            final var index = joinedTable.getIndexes().stream().findFirst().orElseThrow();
            assertThat(index.getKeyExpression()).isEqualTo(Key.Expressions.concat(
                    aliasColumn(joined(0), "x"), aliasColumn(joined(1), "x"), aliasColumn(joined(2), "y")));
        }));
    }

    /**
     * The same definition, compiled again, numbers its constituents the same way. The plan's correlations differ every
     * time the definition is compiled, so an order taken from them would not be stable; the order the definition names
     * its tables in is.
     */
    @Test
    void sameDefinitionNumbersItsConstituentsTheSameWay() throws Exception {
        final String indexDdl = "CREATE INDEX mv1 AS SELECT a.x, c.x, b.y FROM T1 AS a, T1 AS c, T2 AS b "
                + "WHERE a.k = c.x AND c.k = b.k order by a.x, c.x, b.y ";
        final var compiled = new ArrayList<RecordLayerJoinedSyntheticTable>();
        for (int i = 0; i < 10; i++) {
            shouldWorkWithInjectedFactory(TWO_TABLE_SCHEMA + indexDdl,
                    assertingFactory(template -> compiled.add(soleJoinedTable(template, "mv1"))));
        }
        assertThat(compiled.size()).isEqualTo(10);
        for (final var joinedTable : compiled) {
            assertConstituents(joinedTable, "T1", "T1", "T2");
            assertThat(joinedTable).isEqualTo(compiled.get(0));
        }
    }

    /** A filter on one copy of a self-joined table is rooted at that copy's constituent, not the other's. */
    @Test
    void createIndexOnSelfJoinWithAFilter() throws Exception {
        final String indexDdl = "CREATE INDEX mv1 AS SELECT a.x, c.x FROM T1 AS a, T1 AS c "
                + "WHERE a.k = c.x AND c.x > 5 order by a.x, c.x ";
        shouldWorkWithInjectedFactory(TWO_TABLE_SCHEMA + indexDdl, assertingFactory(template -> {
            final var joinedTable = soleJoinedTable(template, "mv1");
            assertConstituents(joinedTable, "T1", "T1");
            assertThat(joinedTable.getJoinConditions()).isEqualTo(List.of(joinCondition(joined(0), "k", joined(1), "x")));
            // the filter reads `c`, which is `joined_1`
            final var index = joinedTable.getIndexes().stream().findFirst().orElseThrow();
            assertPredicate(index, filter(joined(1), "x", IndexComparison.SimpleComparison.ComparisonType.GREATER_THAN, 5L));
        }));
    }

    /**
     * A key column not covered by the {@code ORDER BY} becomes the index's value rather than part of its key,
     * exactly as on a stored table — the split point is applied to the constituent-rooted key expression.
     */
    @Test
    void createIndexOnJoinWithSplitPoint() throws Exception {
        final String indexDdl = "CREATE INDEX mv1 AS SELECT a.x, b.y FROM T1 AS a, T2 AS b WHERE a.k = b.k "
                + "order by a.x ";
        shouldWorkWithInjectedFactory(TWO_TABLE_SCHEMA + indexDdl, assertingFactory(template -> {
            final var joinedTable = soleJoinedTable(template, "mv1");
            final var index = joinedTable.getIndexes().stream().findFirst().orElseThrow();
            assertThat(index.getIndexType()).isEqualTo(IndexTypes.VALUE);
            assertThat(index.getKeyExpression()).isEqualTo(Key.Expressions.keyWithValue(
                    Key.Expressions.concat(
                            aliasColumn(joined(0), "x"),
                            aliasColumn(joined(1), "y")),
                    1));
        }));
    }

    /**
     * A version column cannot be part of an index over a join. The row version belongs to a stored record, and a joined
     * record has none of its own, so taking one constituent's would make the index depend on which side the version was
     * read through — the same reason an unnested synthetic table rejects one.
     */
    @Test
    void versionColumnOnJoinIsRejected() throws Exception {
        shouldFailWith(TWO_TABLE_SCHEMA
                        + "CREATE INDEX mv1 AS SELECT a.x, b.\"__ROW_VERSION\" FROM T1 AS a, T2 AS b "
                        + "WHERE a.k = b.k order by a.x, b.\"__ROW_VERSION\" WITH OPTIONS(store_row_versions=true)",
                "a version column cannot be part of an index over a joined synthetic table");
    }

    /**
     * An unnested and a joined synthetic table in one schema template stay independent: each gets its own
     * synthetic table of its own kind, carrying its own index, and the template still serializes into valid
     * {@link com.apple.foundationdb.record.RecordMetaData}. Recognising one kind must not change how the other
     * is built.
     */
    @Test
    void unnestedAndJoinedSyntheticTablesCoexist() throws Exception {
        final String indexDdl =
                // Columns of two tables, so this needs a joined synthetic table.
                "CREATE INDEX ju AS SELECT a.x, b.y, a.k FROM T1 AS a, T2 AS b WHERE a.k = b.k "
                        + "order by a.x, b.y, a.k "
                // Columns of one unnesting at non-adjacent key positions, so this needs an unnested one.
                + "CREATE INDEX un AS SELECT M.p, a.x, M.q FROM T1 AS a, a.a AS M order by M.p, a.x, M.q ";
        shouldWorkWithInjectedFactory(ARRAY_SCHEMA + indexDdl, assertingFactory(template -> {
            final var recordLayerTemplate = Assert.castUnchecked(template, RecordLayerSchemaTemplate.class);

            final var joinedTables = recordLayerTemplate.getJoinedSyntheticTables();
            assertThat(joinedTables.size()).isEqualTo(1);
            final var joinedTable = joinedTables.stream().findFirst().orElseThrow();
            assertThat(joinedTable.getName()).isEqualTo("__joined_ju");
            assertThat(joinedTable.getConstituents().size()).isEqualTo(2);
            assertThat(joinedTable.getJoinConditions().size()).isEqualTo(1);

            final var unnestedTables = recordLayerTemplate.getUnnestedSyntheticTables();
            assertThat(unnestedTables.size()).isEqualTo(1);
            final var unnestedTable = unnestedTables.stream().findFirst().orElseThrow();
            assertThat(unnestedTable.getName()).isEqualTo("__unnested_T1_un");
            assertThat(unnestedTable.getParentTableStorageName()).isEqualTo("T1");
            assertThat(unnestedTable.getConstituents().size()).isEqualTo(1);

            // Both kinds together still produce metadata the record layer accepts.
            final var recordMetaData = Assertions.assertDoesNotThrow(recordLayerTemplate::toRecordMetadata);
            Assertions.assertEquals(Set.of("__joined_ju", "__unnested_T1_un"),
                    recordMetaData.getSyntheticRecordTypes().keySet());

            // The joined index is attributed to both its tables, the unnested one only to its parent.
            final var tableIndexMapping = Assertions.assertDoesNotThrow(template::getTableIndexMapping);
            Assertions.assertTrue(tableIndexMapping.get("T1").containsAll(Set.of("ju", "un")),
                    () -> "expected both indexes on T1, got " + tableIndexMapping);
            Assertions.assertEquals(Set.of("ju"), Set.copyOf(tableIndexMapping.get("T2")),
                    () -> "expected only the joined index on T2, got " + tableIndexMapping);
        }));
    }

    /**
     * Asserts the definition is rejected. The transaction is managed here rather than going through
     * {@link DdlTestUtil#shouldWorkWithInjectedFactory}, which only rolls back once planning has succeeded —
     * leaving an open transaction behind on the failure path and breaking whatever test runs next.
     */
    private void shouldFailWith(@Nonnull final String query,
                                @Nonnull final String expectedMessageFragment) throws Exception {
        DdlTestUtil.shouldFailWith(connection, database.getSchemaTemplateName(), "/JoinedSyntheticTableIndexTest",
                query, ErrorCode.UNSUPPORTED_OPERATION, expectedMessageFragment);
    }

    @Test
    void outerJoinIsRejected() throws Exception {
        shouldFailWith(TWO_TABLE_SCHEMA
                        + "CREATE INDEX mv1 AS SELECT a.x, b.y FROM T1 AS a LEFT OUTER JOIN T2 AS b ON a.k = b.k "
                        + "order by a.x, b.y ",
                "an outer join is not supported");
    }

    @Test
    void rightOuterJoinIsRejected() throws Exception {
        shouldFailWith(TWO_TABLE_SCHEMA
                        + "CREATE INDEX mv1 AS SELECT a.x, b.y FROM T1 AS a RIGHT OUTER JOIN T2 AS b ON a.k = b.k "
                        + "order by a.x, b.y ",
                "an outer join is not supported");
    }

    /**
     * The synthetic table's name is composed from the index name, which is a user identifier and so need not be a legal
     * protobuf message name. The relational model keeps the name as written, while the descriptor can only hold the
     * escaped form — so the record type has to be registered under the storage name, not the user-facing one.
     */
    @Test
    void createIndexWithNonProtoCompliantNameOverJoinedSyntheticTable() throws Exception {
        final String indexDdl = "CREATE INDEX \"mv.1\" AS SELECT a.x, b.y FROM T1 AS a, T2 AS b WHERE a.k = b.k "
                + "order by a.x, b.y ";
        shouldWorkWithInjectedFactory(TWO_TABLE_SCHEMA + indexDdl, assertingFactory(template -> {
            final var recordLayerTemplate = Assert.castUnchecked(template, RecordLayerSchemaTemplate.class);
            final var joinedTable = recordLayerTemplate.getJoinedSyntheticTables().stream().findFirst().orElseThrow();
            // The relational model keeps the name as the definition wrote it.
            Assertions.assertEquals("__joined_mv.1", joinedTable.getName());
            // The descriptor, and so the metadata, is keyed by the escaped form.
            final var recordMetaData = Assertions.assertDoesNotThrow(recordLayerTemplate::toRecordMetadata);
            Assertions.assertTrue(recordMetaData.getSyntheticRecordTypes().containsKey("__joined_mv__21"),
                    () -> "expected the escaped name, got " + recordMetaData.getSyntheticRecordTypes().keySet());
        }));
    }

    /**
     * A filter on top of the join is stored with the index and evaluated against the joined record, so only the joined
     * records the definition asks for are indexed. The equality relating the tables still becomes a join condition; the
     * rest stays a predicate.
     */
    @Test
    void createIndexOnJoinWithResidualPredicate() throws Exception {
        final String indexDdl = "CREATE INDEX mv1 AS SELECT a.x, b.y FROM T1 AS a, T2 AS b "
                + "WHERE a.k = b.k AND a.x > 5 order by a.x, b.y ";
        shouldWorkWithInjectedFactory(TWO_TABLE_SCHEMA + indexDdl, assertingFactory(template -> {
            final var joinedTable = soleJoinedTable(template, "mv1");
            // The join condition is still separated out from the filter.
            assertThat(joinedTable.getJoinConditions().size()).isEqualTo(1);
            final var index = joinedTable.getIndexes().stream().findFirst().orElseThrow();
            // The filter is stored with the index, rooted at the constituent it reads from.
            Assertions.assertNotNull(index.getPredicate(),
                    () -> "expected the residual filter to be stored as the index predicate");
            assertPredicate(index, filter(joined(0), "x", IndexComparison.SimpleComparison.ComparisonType.GREATER_THAN, 5L));
            assertThat(index.getKeyExpression()).isEqualTo(Key.Expressions.concat(
                    aliasColumn(joined(0), "x"),
                    aliasColumn(joined(1), "y")));
        }));
    }

    /**
     * A filter on each table: both are stored, conjoined, each rooted at the constituent of its own table, while the
     * equality relating the tables is still the one join condition.
     */
    @Test
    void createIndexOnJoinWithAFilterOnEachTable() throws Exception {
        final String indexDdl = "CREATE INDEX mv1 AS SELECT a.x, b.y FROM T1 AS a, T2 AS b "
                + "WHERE a.k = b.k AND a.x > 5 AND b.y < 3 order by a.x, b.y ";
        shouldWorkWithInjectedFactory(TWO_TABLE_SCHEMA + indexDdl, assertingFactory(template -> {
            final var joinedTable = soleJoinedTable(template, "mv1");
            assertThat(joinedTable.getJoinConditions().size()).isEqualTo(1);
            final var index = joinedTable.getIndexes().stream().findFirst().orElseThrow();
            assertPredicate(index, new IndexPredicate.AndPredicate(List.of(
                    filter(joined(0), "x", IndexComparison.SimpleComparison.ComparisonType.GREATER_THAN, 5L),
                    filter(joined(1), "y", IndexComparison.SimpleComparison.ComparisonType.LESS_THAN, 3L))));
        }));
    }

    /**
     * A disjunction spanning both tables is still a filter: each of its leaves reads one table, so it can be rooted at
     * the constituents and stored, unlike a comparison between two tables.
     */
    @Test
    void createIndexOnJoinWithADisjunctiveFilter() throws Exception {
        final String indexDdl = "CREATE INDEX mv1 AS SELECT a.x, b.y FROM T1 AS a, T2 AS b "
                + "WHERE a.k = b.k AND (a.x > 5 OR b.y < 3) order by a.x, b.y ";
        shouldWorkWithInjectedFactory(TWO_TABLE_SCHEMA + indexDdl, assertingFactory(template -> {
            final var joinedTable = soleJoinedTable(template, "mv1");
            assertThat(joinedTable.getJoinConditions().size()).isEqualTo(1);
            final var index = joinedTable.getIndexes().stream().findFirst().orElseThrow();
            assertPredicate(index, new IndexPredicate.OrPredicate(List.of(
                    filter(joined(0), "x", IndexComparison.SimpleComparison.ComparisonType.GREATER_THAN, 5L),
                    filter(joined(1), "y", IndexComparison.SimpleComparison.ComparisonType.LESS_THAN, 3L))));
        }));
    }

    /** Two equalities relating the same pair of tables are two join conditions, and leave no predicate. */
    @Test
    void createIndexOnJoinWithTwoConditionsOnOnePair() throws Exception {
        final String indexDdl = "CREATE INDEX mv1 AS SELECT a.x, b.y FROM T1 AS a, T2 AS b "
                + "WHERE a.k = b.k AND a.x = b.y order by a.x, b.y ";
        shouldWorkWithInjectedFactory(TWO_TABLE_SCHEMA + indexDdl, assertingFactory(template -> {
            final var joinedTable = soleJoinedTable(template, "mv1");
            final var joinConditions = joinedTable.getJoinConditions();
            assertThat(joinConditions).isEqualTo(List.of(
                    joinCondition(joined(0), "k", joined(1), "k"),
                    joinCondition(joined(0), "x", joined(1), "y")));
            assertThat(joinedTable.getIndexes().stream().findFirst().orElseThrow().getPredicate()).isNull();
        }));
    }

    /**
     * An equality with a constant relates no two tables, so it is a filter on the table it reads rather than a join
     * condition.
     */
    @Test
    void createIndexOnJoinWithAnEqualityToAConstant() throws Exception {
        final String indexDdl = "CREATE INDEX mv1 AS SELECT a.x, b.y FROM T1 AS a, T2 AS b "
                + "WHERE a.k = b.k AND b.y = 3 order by a.x, b.y ";
        shouldWorkWithInjectedFactory(TWO_TABLE_SCHEMA + indexDdl, assertingFactory(template -> {
            final var joinedTable = soleJoinedTable(template, "mv1");
            assertThat(joinedTable.getJoinConditions().size()).isEqualTo(1);
            final var index = joinedTable.getIndexes().stream().findFirst().orElseThrow();
            assertPredicate(index, filter(joined(1), "y", IndexComparison.SimpleComparison.ComparisonType.EQUALS, 3L));
        }));
    }

    /**
     * Two indexes over the same join share the synthetic table the first one adds, named after it and carrying both.
     */
    @Test
    void severalJoinedIndexesOverTheSameJoinShareASyntheticTable() throws Exception {
        final String indexDdl = "CREATE INDEX i1 AS SELECT a.x, b.y FROM T1 AS a, T2 AS b WHERE a.k = b.k "
                + "order by a.x, b.y "
                + "CREATE INDEX i2 AS SELECT b.y, a.x FROM T1 AS a, T2 AS b WHERE a.k = b.k "
                + "order by b.y, a.x ";
        shouldWorkWithInjectedFactory(TWO_TABLE_SCHEMA + indexDdl, assertingFactory(template -> {
            final var joinedTable = soleJoinedTable(template, "i1");
            assertConstituents(joinedTable, "T1", "T2");
            assertThat(joinedTable.getIndexes().stream().map(RecordLayerIndex::getName).collect(Collectors.toList()))
                    .isEqualTo(List.of("i1", "i2"));
            assertThat(keysByIndex(joinedTable).get("i2"))
                    .isEqualTo(Key.Expressions.concat(aliasColumn(joined(1), "y"), aliasColumn(joined(0), "x")));

            final var recordLayerTemplate = Assert.castUnchecked(template, RecordLayerSchemaTemplate.class);
            final var recordMetaData = Assertions.assertDoesNotThrow(recordLayerTemplate::toRecordMetadata);
            assertThat(recordMetaData.getSyntheticRecordTypes().keySet()).isEqualTo(Set.of("__joined_i1"));
            final var tableIndexMapping = Assertions.assertDoesNotThrow(template::getTableIndexMapping);
            assertThat(Set.copyOf(tableIndexMapping.get("T1"))).isEqualTo(Set.of("i1", "i2"));
            assertThat(Set.copyOf(tableIndexMapping.get("T2"))).isEqualTo(Set.of("i1", "i2"));
        }));
    }

    /**
     * A join naming its tables in another order, under other correlation names, with its equality written the other way
     * round, still joins the same records, so it shares the synthetic table. Its key reads each table through the
     * constituent the existing synthetic table gave it.
     */
    @Test
    void joinNamingItsTablesInAnotherOrderSharesASyntheticTable() throws Exception {
        final String indexDdl = "CREATE INDEX i1 AS SELECT a.x, b.y FROM T1 AS a, T2 AS b WHERE a.k = b.k "
                + "order by a.x, b.y "
                + "CREATE INDEX i2 AS SELECT q.y, p.x FROM T2 AS q, T1 AS p WHERE q.k = p.k "
                + "order by q.y, p.x ";
        shouldWorkWithInjectedFactory(TWO_TABLE_SCHEMA + indexDdl, assertingFactory(template -> {
            final var joinedTable = soleJoinedTable(template, "i1");
            assertConstituents(joinedTable, "T1", "T2");
            assertThat(joinedTable.getJoinConditions()).isEqualTo(List.of(joinCondition(joined(0), "k", joined(1), "k")));
            final var keysByIndex = keysByIndex(joinedTable);
            assertThat(keysByIndex.keySet()).isEqualTo(Set.of("i1", "i2"));
            assertThat(keysByIndex.get("i2"))
                    .isEqualTo(Key.Expressions.concat(aliasColumn(joined(1), "y"), aliasColumn(joined(0), "x")));
        }));
    }

    /** Joins relating the same tables through different columns join different records, so they do not share. */
    @Test
    void joinsOnDifferentColumnsKeepSeparateSyntheticTables() throws Exception {
        final String indexDdl = "CREATE INDEX i1 AS SELECT a.x, b.y FROM T1 AS a, T2 AS b WHERE a.k = b.k "
                + "order by a.x, b.y "
                + "CREATE INDEX i2 AS SELECT a.x, b.y FROM T1 AS a, T2 AS b WHERE a.x = b.k "
                + "order by a.x, b.y ";
        shouldWorkWithInjectedFactory(TWO_TABLE_SCHEMA + indexDdl, assertingFactory(template -> {
            final var recordLayerTemplate = Assert.castUnchecked(template, RecordLayerSchemaTemplate.class);
            final var joinedTables = recordLayerTemplate.getJoinedSyntheticTables();
            assertThat(joinedTables.stream().map(RecordLayerJoinedSyntheticTable::getName).collect(Collectors.toSet()))
                    .isEqualTo(Set.of("__joined_i1", "__joined_i2"));
            for (final var joinedTable : joinedTables) {
                final var index = Iterables.getOnlyElement(joinedTable.getIndexes());
                assertThat("__joined_" + index.getName()).isEqualTo(joinedTable.getName());
            }
            final var recordMetaData = Assertions.assertDoesNotThrow(recordLayerTemplate::toRecordMetadata);
            assertThat(recordMetaData.getSyntheticRecordTypes().keySet())
                    .isEqualTo(Set.of("__joined_i1", "__joined_i2"));
        }));
    }

    /**
     * A self-join shares the synthetic table of an equivalent one. Both copies of the table could correspond to either
     * constituent of the existing table, but only one correspondence relates them the way its join condition does. The
     * second index names the copy compared on {@code x} first, yet that copy corresponds to {@code joined_1}.
     */
    @Test
    void selfJoinSharesASyntheticTableThroughTheCorrespondingCopies() throws Exception {
        final String indexDdl = "CREATE INDEX mv1 AS SELECT a.x, c.x FROM T1 AS a, T1 AS c WHERE a.k = c.x "
                + "order by a.x, c.x "
                + "CREATE INDEX mv2 AS SELECT q.x, p.x FROM T1 AS q, T1 AS p WHERE q.x = p.k "
                + "order by q.x, p.x ";
        shouldWorkWithInjectedFactory(TWO_TABLE_SCHEMA + indexDdl, assertingFactory(template -> {
            final var joinedTable = soleJoinedTable(template, "mv1");
            assertConstituents(joinedTable, "T1", "T1");
            assertThat(joinedTable.getJoinConditions()).isEqualTo(List.of(joinCondition(joined(0), "k", joined(1), "x")));
            final var keysByIndex = keysByIndex(joinedTable);
            assertThat(keysByIndex.keySet()).isEqualTo(Set.of("mv1", "mv2"));
            assertThat(keysByIndex.get("mv2"))
                    .isEqualTo(Key.Expressions.concat(aliasColumn(joined(1), "x"), aliasColumn(joined(0), "x")));
        }));
    }

    /**
     * A self-join alongside a third table shares the synthetic table of an equivalent one naming its tables in another
     * order. Each copy of the self-joined table corresponds to the constituent related to the others the same way.
     */
    @Test
    void selfJoinWithAThirdTableSharesASyntheticTable() throws Exception {
        final String indexDdl = "CREATE INDEX mv1 AS SELECT a.x, c.x, b.y FROM T1 AS a, T1 AS c, T2 AS b "
                + "WHERE a.k = c.x AND c.k = b.k order by a.x, c.x, b.y "
                + "CREATE INDEX mv2 AS SELECT s.y, u.x, t.x FROM T2 AS s, T1 AS u, T1 AS t "
                + "WHERE u.k = s.k AND t.k = u.x order by s.y, u.x, t.x ";
        shouldWorkWithInjectedFactory(TWO_TABLE_SCHEMA + indexDdl, assertingFactory(template -> {
            final var joinedTable = soleJoinedTable(template, "mv1");
            assertConstituents(joinedTable, "T1", "T1", "T2");
            final var keysByIndex = keysByIndex(joinedTable);
            assertThat(keysByIndex.keySet()).isEqualTo(Set.of("mv1", "mv2"));
            // `t` is compared on `k` against the other copy's `x`, like `a`; `u` is related to T2, like `c`.
            assertThat(keysByIndex.get("mv2")).isEqualTo(Key.Expressions.concat(
                    aliasColumn(joined(2), "y"), aliasColumn(joined(1), "x"), aliasColumn(joined(0), "x")));
        }));
    }

    /**
     * A three-table join naming its tables in another order, under other correlation names, with its equalities written
     * the other way round, shares the synthetic table.
     */
    @Test
    void threeTableJoinNamingItsTablesInAnotherOrderSharesASyntheticTable() throws Exception {
        final String indexDdl = "CREATE INDEX mv1 AS SELECT a.x, b.y, c.z FROM T1 AS a, T2 AS b, T3 AS c "
                + "WHERE a.k = b.k AND b.k = c.k order by a.x, b.y, c.z "
                + "CREATE INDEX mv2 AS SELECT r.z, p.x, q.y FROM T3 AS r, T1 AS p, T2 AS q "
                + "WHERE r.k = q.k AND q.k = p.k order by r.z, p.x, q.y ";
        shouldWorkWithInjectedFactory(THREE_TABLE_SCHEMA + indexDdl, assertingFactory(template -> {
            final var joinedTable = soleJoinedTable(template, "mv1");
            assertConstituents(joinedTable, "T1", "T2", "T3");
            assertThat(joinedTable.getJoinConditions()).isEqualTo(List.of(
                    joinCondition(joined(0), "k", joined(1), "k"),
                    joinCondition(joined(1), "k", joined(2), "k")));
            final var keysByIndex = keysByIndex(joinedTable);
            assertThat(keysByIndex.keySet()).isEqualTo(Set.of("mv1", "mv2"));
            assertThat(keysByIndex.get("mv2")).isEqualTo(Key.Expressions.concat(
                    aliasColumn(joined(2), "z"), aliasColumn(joined(0), "x"), aliasColumn(joined(1), "y")));
        }));
    }

    /**
     * Three-table joins relating the third table to a different one of the others join different records, so they do
     * not share.
     */
    @Test
    void threeTableJoinsRelatingDifferentTablesKeepSeparateSyntheticTables() throws Exception {
        final String indexDdl = "CREATE INDEX mv1 AS SELECT a.x, b.y, c.z FROM T1 AS a, T2 AS b, T3 AS c "
                + "WHERE a.k = b.k AND b.k = c.k order by a.x, b.y, c.z "
                + "CREATE INDEX mv2 AS SELECT a.x, b.y, c.z FROM T1 AS a, T2 AS b, T3 AS c "
                + "WHERE a.k = b.k AND a.x = c.k order by a.x, b.y, c.z ";
        shouldWorkWithInjectedFactory(THREE_TABLE_SCHEMA + indexDdl, assertingFactory(template -> {
            final var recordLayerTemplate = Assert.castUnchecked(template, RecordLayerSchemaTemplate.class);
            final var joinedTables = recordLayerTemplate.getJoinedSyntheticTables();
            assertThat(joinedTables.stream().map(RecordLayerJoinedSyntheticTable::getName).collect(Collectors.toSet()))
                    .isEqualTo(Set.of("__joined_mv1", "__joined_mv2"));
            joinedTables.forEach(joinedTable -> assertThat(joinedTable.getIndexes().size()).isEqualTo(1));
            final var recordMetaData = Assertions.assertDoesNotThrow(recordLayerTemplate::toRecordMetadata);
            assertThat(recordMetaData.getSyntheticRecordTypes().keySet())
                    .isEqualTo(Set.of("__joined_mv1", "__joined_mv2"));
        }));
    }

    /**
     * Joins of as many copies of the same table, by as many equalities between the same columns, can still relate the
     * copies differently: a chain, where each copy is related to the next, and a star, where one copy is related to every
     * other. They join different records, so they do not share.
     */
    @Test
    void selfJoinsOfTheSameTablesAndColumnsRelatedDifferentlyKeepSeparateSyntheticTables() throws Exception {
        final String schema = "CREATE SCHEMA TEMPLATE test_template "
                + "CREATE TABLE T(k bigint, x bigint, y bigint, z bigint, primary key(k)) ";
        final String indexDdl = "CREATE INDEX mv1 AS SELECT a.k, b.k, c.k, d.k FROM T AS a, T AS b, T AS c, T AS d "
                + "WHERE a.x = b.k AND b.y = c.k AND c.z = d.k order by a.k, b.k, c.k, d.k "
                + "CREATE INDEX mv2 AS SELECT a.k, b.k, c.k, d.k FROM T AS a, T AS b, T AS c, T AS d "
                + "WHERE a.x = b.k AND a.y = c.k AND a.z = d.k order by a.k, b.k, c.k, d.k ";
        shouldWorkWithInjectedFactory(schema + indexDdl, assertingFactory(template -> {
            final var recordLayerTemplate = Assert.castUnchecked(template, RecordLayerSchemaTemplate.class);
            final var joinedTables = recordLayerTemplate.getJoinedSyntheticTables();
            assertThat(joinedTables.stream().map(RecordLayerJoinedSyntheticTable::getName).collect(Collectors.toSet()))
                    .isEqualTo(Set.of("__joined_mv1", "__joined_mv2"));
            joinedTables.forEach(joinedTable -> {
                assertConstituents(joinedTable, "T", "T", "T", "T");
                assertThat(joinedTable.getIndexes().size()).isEqualTo(1);
            });
            final var recordMetaData = Assertions.assertDoesNotThrow(recordLayerTemplate::toRecordMetadata);
            assertThat(recordMetaData.getSyntheticRecordTypes().keySet())
                    .isEqualTo(Set.of("__joined_mv1", "__joined_mv2"));
        }));
    }

    /** The key expression of each index on {@code joinedTable}, by index name. */
    @Nonnull
    private static Map<String, KeyExpression> keysByIndex(@Nonnull final RecordLayerJoinedSyntheticTable joinedTable) {
        return joinedTable.getIndexes().stream()
                .collect(Collectors.toMap(RecordLayerIndex::getName, RecordLayerIndex::getKeyExpression));
    }

    @Test
    void crossTableFilterIsRejected() throws Exception {
        shouldFailWith(TWO_TABLE_SCHEMA
                        + "CREATE INDEX mv1 AS SELECT a.x, b.y FROM T1 AS a, T2 AS b "
                        + "WHERE a.k = b.k AND a.x > b.y order by a.x, b.y ",
                "Unsupported predicate");
    }

    @Test
    void nonEqualityJoinConditionIsRejected() throws Exception {
        // Only an equality can relate two constituents, so an inequality leaves the definition with no join condition
        // at all — which is what it is told, rather than being told the inequality is the problem.
        shouldFailWith(TWO_TABLE_SCHEMA
                        + "CREATE INDEX mv1 AS SELECT a.x, b.y FROM T1 AS a, T2 AS b WHERE a.k > b.k "
                        + "order by a.x, b.y ",
                "requires a join condition relating them");
    }

    @Test
    void crossJoinWithoutAConditionIsRejected() throws Exception {
        shouldFailWith(TWO_TABLE_SCHEMA
                        + "CREATE INDEX mv1 AS SELECT a.x, b.y FROM T1 AS a, T2 AS b order by a.x, b.y ",
                "requires a join condition relating them");
    }

    /**
     * A condition relating some of the tables is not enough: the one it leaves out would be joined to every pair of the
     * others, the cross product the rule against a missing condition exists to prevent.
     */
    @Test
    void tableUnrelatedToTheOthersIsRejected() throws Exception {
        shouldFailWith(THREE_TABLE_SCHEMA
                        + "CREATE INDEX mv1 AS SELECT a.x, b.y, c.z FROM T1 AS a, T2 AS b, T3 AS c "
                        + "WHERE a.k = b.k order by a.x, b.y, c.z ",
                "every table to the others");
    }

    @Test
    void joinOfSubqueriesIsRejected() throws Exception {
        shouldFailWith(TWO_TABLE_SCHEMA
                        + "CREATE INDEX mv1 AS SELECT X.x, Y.y FROM (SELECT x FROM T1) X, (SELECT y FROM T2) Y "
                        + "order by X.x, Y.y ",
                "must be selected from directly rather than through a subquery");
    }

    @Test
    void aggregateOverJoinIsRejected() throws Exception {
        shouldFailWith(TWO_TABLE_SCHEMA
                        + "CREATE INDEX mv1 AS SELECT a.x, count(b.y) FROM T1 AS a, T2 AS b WHERE a.k = b.k "
                        + "GROUP BY a.x ",
                "an aggregate cannot be defined on a joined synthetic table");
    }

    @Test
    void aggregateWithoutGroupByOverJoinIsRejected() throws Exception {
        shouldFailWith(TWO_TABLE_SCHEMA
                        + "CREATE INDEX mv1 AS SELECT count(b.y) FROM T1 AS a, T2 AS b WHERE a.k = b.k ",
                "an aggregate cannot be defined on a joined synthetic table");
    }

    /** A group by without an aggregate is rejected too, since a joined synthetic table only supports value indexes. */
    @Test
    void groupByOverJoinIsRejected() throws Exception {
        shouldFailWith(TWO_TABLE_SCHEMA
                        + "CREATE INDEX mv1 AS SELECT a.x, b.y FROM T1 AS a, T2 AS b WHERE a.k = b.k "
                        + "GROUP BY a.x, b.y ",
                "a group by cannot be defined on a joined synthetic table");
    }

    /**
     * Computed and constant columns are not yet supported over a joined table.
     */
    @Test
    void computedColumnOverJoinIsRejected() throws Exception {
        shouldFailWith(TWO_TABLE_SCHEMA
                        + "CREATE INDEX mv1 AS SELECT a.x, b.y, a.x + 1 AS z FROM T1 AS a, T2 AS b WHERE a.k = b.k "
                        + "ORDER BY a.x, b.y ",
                "supports only plain column references");
        shouldFailWith(TWO_TABLE_SCHEMA
                        + "CREATE INDEX mv1 AS SELECT a.x, b.y, 3 AS c FROM T1 AS a, T2 AS b WHERE a.k = b.k "
                        + "ORDER BY a.x, b.y ",
                "supports only plain column references");
    }

    /** Unnesting and joining do not yet compose; a definition needing both is rejected rather than losing one. */
    @Test
    void unnestingCombinedWithJoinIsRejected() throws Exception {
        shouldFailWith(ARRAY_SCHEMA
                        + "CREATE INDEX mv1 AS SELECT a.x, b.y, M.p FROM T1 AS a, T2 AS b, a.a AS M "
                        + "WHERE a.k = b.k order by a.x, b.y, M.p ",
                "an unnesting cannot be combined with a join");
    }
}
