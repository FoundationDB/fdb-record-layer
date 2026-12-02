/*
 * QueryVisitor.java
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

package com.apple.foundationdb.relational.recordlayer.query.visitors;

import com.apple.foundationdb.annotation.API;
import com.apple.foundationdb.record.query.plan.cascades.CallSiteArguments;
import com.apple.foundationdb.record.query.plan.cascades.Column;
import com.apple.foundationdb.record.query.plan.cascades.CorrelationIdentifier;
import com.apple.foundationdb.record.query.plan.cascades.GraphExpansion;
import com.apple.foundationdb.record.query.plan.cascades.Quantifier;
import com.apple.foundationdb.record.query.plan.cascades.Reference;
import com.apple.foundationdb.record.query.plan.cascades.expressions.DeleteExpression;
import com.apple.foundationdb.record.query.plan.cascades.expressions.RecursiveUnionExpression;
import com.apple.foundationdb.record.query.plan.cascades.expressions.RelationalExpression;
import com.apple.foundationdb.record.query.plan.cascades.expressions.SelectExpression;
import com.apple.foundationdb.record.query.plan.cascades.expressions.TableFunctionExpression;
import com.apple.foundationdb.record.query.plan.cascades.expressions.UpdateExpression;
import com.apple.foundationdb.record.query.plan.cascades.predicates.CompatibleTypeEvolutionPredicate;
import com.apple.foundationdb.record.query.plan.cascades.predicates.QueryPredicate;
import com.apple.foundationdb.record.query.plan.cascades.typing.Type;
import com.apple.foundationdb.record.query.plan.cascades.values.ExplodeValue;
import com.apple.foundationdb.record.query.plan.cascades.values.FieldValue;
import com.apple.foundationdb.record.query.plan.cascades.values.LiteralValue;
import com.apple.foundationdb.record.query.plan.cascades.values.RangeValue;
import com.apple.foundationdb.record.query.plan.cascades.values.StreamingValue;
import com.apple.foundationdb.record.query.plan.cascades.values.Value;
import com.apple.foundationdb.record.query.plan.cascades.values.translation.TranslationMap;
import com.apple.foundationdb.record.util.pair.NonnullPair;
import com.apple.foundationdb.relational.api.exceptions.ErrorCode;
import com.apple.foundationdb.relational.api.exceptions.RelationalException;
import com.apple.foundationdb.relational.generated.RelationalLexer;
import com.apple.foundationdb.relational.generated.RelationalParser;
import com.apple.foundationdb.relational.recordlayer.metadata.RecordLayerTable;
import com.apple.foundationdb.relational.recordlayer.query.EphemeralExpression;
import com.apple.foundationdb.relational.recordlayer.query.Expression;
import com.apple.foundationdb.relational.recordlayer.query.Expressions;
import com.apple.foundationdb.relational.recordlayer.query.Identifier;
import com.apple.foundationdb.relational.recordlayer.query.LogicalOperator;
import com.apple.foundationdb.relational.recordlayer.query.LogicalOperators;
import com.apple.foundationdb.relational.recordlayer.query.LogicalPlanFragment;
import com.apple.foundationdb.relational.recordlayer.query.OrderByExpression;
import com.apple.foundationdb.relational.recordlayer.query.ParseHelpers;
import com.apple.foundationdb.relational.recordlayer.query.QueryPlan;
import com.apple.foundationdb.relational.recordlayer.query.SemanticAnalyzer;
import com.apple.foundationdb.relational.recordlayer.query.StringTrieNode;
import com.apple.foundationdb.relational.recordlayer.util.MemoizedFunction;
import com.apple.foundationdb.relational.recordlayer.util.TypeUtils;
import com.apple.foundationdb.relational.util.Assert;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Iterables;
import com.google.common.collect.Streams;
import org.antlr.v4.runtime.ParserRuleContext;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import java.util.Collection;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.function.Supplier;
import java.util.stream.Collectors;

import static com.apple.foundationdb.relational.generated.RelationalParser.ALL;

/**
 * The main ANTLR visitor that translates a parsed SQL statement into a logical query plan. It walks the parse tree
 * produced by {@link RelationalParser} and builds a graph of {@link LogicalOperator} objects, which are later lowered
 * into Cascades relational expressions (such as {@code SelectExpression}).
 *
 * <p>Translation state is accumulated in a {@link LogicalPlanFragment}, a mutable container for the operators and
 * pending join predicates of the current SQL scope. Fragments are managed as a stack on the {@link BaseVisitor}: Each
 * {@code SELECT} block (including subqueries) pushes a new fragment, and pops it when done. See
 * {@link BaseVisitor#pushPlanFragment()} for details.
 */
@API(API.Status.EXPERIMENTAL)
public final class QueryVisitor extends DelegatingVisitor<BaseVisitor> {

    private QueryVisitor(@Nonnull BaseVisitor baseVisitor) {
        super(baseVisitor);
    }

    @Nonnull
    public static QueryVisitor of(@Nonnull BaseVisitor baseVisitor) {
        return new QueryVisitor(baseVisitor);
    }

    @Nonnull
    @Override
    public QueryPlan.LogicalQueryPlan visitSelectStatement(@Nonnull RelationalParser.SelectStatementContext ctx) {
        final var logicalOperator = parseChild(ctx);
        // Capture semantic type structure as StructType with field names
        final var semanticStructType = logicalOperator.getOutput().getStructType();
        return QueryPlan.LogicalQueryPlan.of(logicalOperator.getQuantifier().getRangesOver().get(),
                getDelegate().getPlanGenerationContext(), getDelegate().getPlanGenerationContext().getQuery(), semanticStructType);
    }

    @Nonnull
    @Override
    public QueryPlan.LogicalQueryPlan visitDmlStatement(@Nonnull RelationalParser.DmlStatementContext ctx) {
        final var logicalOperator = parseChild(ctx);
        // Capture semantic type structure as StructType with field names
        final var semanticStructType = logicalOperator.getOutput().getStructType();
        return QueryPlan.LogicalQueryPlan.of(logicalOperator.getQuantifier().getRangesOver().get(),
                getDelegate().getPlanGenerationContext(), getDelegate().getPlanGenerationContext().getQuery(), semanticStructType);
    }

    @Nonnull
    @Override
    public LogicalOperator visitQuery(@Nonnull RelationalParser.QueryContext ctx) {
        if (ctx.ctes() != null) {
            getDelegate().pushPlanFragment();
            visitCtes(ctx.ctes());
            final var result = Assert.castUnchecked(ctx.queryExpressionBody().accept(this), LogicalOperator.class);
            getDelegate().popPlanFragment();
            return getDelegate().isTopLevel() ? LogicalOperator.generateSort(result, ImmutableList.of(), ImmutableSet.of(), Optional.empty()) : result;
        }
        return Assert.castUnchecked(ctx.queryExpressionBody().accept(this), LogicalOperator.class);
    }

    @Nullable
    @Override
    public Void visitCtes(@Nonnull RelationalParser.CtesContext ctx) {
        final var currentPlanFragment = getDelegate().getCurrentPlanFragment();
        if (ctx.RECURSIVE() != null) {
            final RecursiveUnionExpression.TraversalStrategy traversalStrategy;
            if (ctx.traversalOrderClause() != null) {
                final var order = ctx.traversalOrderClause();
                if (order.LEVEL_ORDER() != null) {
                    traversalStrategy = RecursiveUnionExpression.TraversalStrategy.LEVEL;
                } else if (order.PRE_ORDER() != null) {
                    traversalStrategy = RecursiveUnionExpression.TraversalStrategy.PREORDER;
                } else if (order.POST_ORDER() != null) {
                    traversalStrategy = RecursiveUnionExpression.TraversalStrategy.POSTORDER;
                } else {
                    traversalStrategy = RecursiveUnionExpression.TraversalStrategy.ANY;
                    Assert.failUnchecked(ErrorCode.INTERNAL_ERROR, "Unsupported traversal " + order.getText());
                }
            } else {
                traversalStrategy = RecursiveUnionExpression.TraversalStrategy.ANY;
            }

            for (final var namedQuery : ctx.namedQuery()) {
                currentPlanFragment.addOperator(handleRecursiveNamedQuery(namedQuery, traversalStrategy));
            }
            return null;
        }
        Assert.thatUnchecked(ctx.traversalOrderClause() == null, ErrorCode.SYNTAX_ERROR, "traversal order clause can only be defined with recursive CTE");
        for (final var namedQuery : ctx.namedQuery()) {
            currentPlanFragment.addOperator(visitNamedQuery(namedQuery));
        }
        return null;
    }

    @SuppressWarnings("UnstableApiUsage")
    @Nonnull
    @Override
    public LogicalOperator visitNamedQuery(@Nonnull RelationalParser.NamedQueryContext ctx) {
        final var queryName = visitFullId(ctx.name);
        var logicalOperator = visitQuery(ctx.query());
        if (ctx.columnAliases != null) {
            final var columnAliases = visitFullIdList(ctx.columnAliases);
            SemanticAnalyzer.validateCteColumnAliases(logicalOperator, columnAliases);
            final var expressions = logicalOperator.getOutput().expanded();
            final var expressionsWithNewNames = Expressions.of(Streams.zip(expressions.stream(), columnAliases.stream(),
                    Expression::withName).collect(ImmutableList.toImmutableList()));
            logicalOperator = logicalOperator.withOutput(expressionsWithNewNames);
        }
        return logicalOperator.withName(queryName);
    }

    @SuppressWarnings("UnstableApiUsage")
    @Nonnull
    public LogicalOperator handleRecursiveNamedQuery(@Nonnull final RelationalParser.NamedQueryContext recursiveQueryContext,
                                                     @Nonnull final RecursiveUnionExpression.TraversalStrategy traversalStrategy) {
        final var queryName = visitFullId(recursiveQueryContext.name);
        final Optional<Type> recursiveQueryType;
        final var memoized = MemoizedFunction.<ParserRuleContext, Optional<LogicalOperator>>memoize(
                parserRuleContext -> {
                    final var result = parserRuleContext.accept(this);
                    if (result == null) {
                        return Optional.empty();
                    }
                    return Optional.of(Assert.castUnchecked(result, LogicalOperator.class));
                });
        getDelegate().pushPlanFragment();
        recursiveQueryType = getDelegate().getSemanticAnalyzer().getRecursiveCteType(recursiveQueryContext.query(),
                queryName, getDelegate()::visitFullId, memoized, this);
        getDelegate().popPlanFragment();
        Assert.thatUnchecked(recursiveQueryType.isPresent(), ErrorCode.INVALID_RECURSION, "recursive CTE does not contain non-recursive term");
        final var type = recursiveQueryType.get();
        final var currentPlanFragment = getDelegate().pushPlanFragment();
        final var scanId = Identifier.of(queryName + "forScan");
        currentPlanFragment.addOperator(LogicalOperator.newTemporaryTableScan(queryName, scanId, type));
        final var partitions = getDelegate().getSemanticAnalyzer().partitionRecursiveQuery(recursiveQueryContext.query(),
                queryName, getDelegate()::visitFullId, memoized, this);
        final var nonRecursiveBranches = partitions.getLeft();
        final var recursiveBranches = partitions.getRight();
        getDelegate().popPlanFragment();
        if (recursiveBranches.isEmpty()) {
            return visitNamedQuery(recursiveQueryContext);
        }
        final var outerCorrelations = getDelegate().getCurrentPlanFragmentMaybe().map(LogicalPlanFragment::getOuterCorrelations).orElse(ImmutableSet.of());
        final var initialLeg = LogicalOperator.generateUnionAll(LogicalOperators.of(nonRecursiveBranches), outerCorrelations);
        final var recursiveLeg = LogicalOperator.generateUnionAll(LogicalOperators.of(recursiveBranches), outerCorrelations);
        final Identifier insertTempTableId = Identifier.of(queryName.getName() + "forInsert");
        final var initialLegInsert = LogicalOperator.newTemporaryTableInsert(initialLeg, insertTempTableId, type);
        final var recursiveLegInsert = LogicalOperator.newTemporaryTableInsert(recursiveLeg, insertTempTableId, type);
        final var recursiveUnion = new RecursiveUnionExpression(initialLegInsert.getQuantifier(), recursiveLegInsert.getQuantifier(),
                CorrelationIdentifier.of(scanId.getName()), CorrelationIdentifier.of(insertTempTableId.getName()), traversalStrategy);
        final var quantifier = Quantifier.forEach(Reference.initialOf(recursiveUnion));
        var logicalOperator = LogicalOperator.newNamedOperator(queryName, Expressions.fromQuantifier(quantifier), quantifier);
        if (recursiveQueryContext.columnAliases != null) {
            final var columnAliases = visitFullIdList(recursiveQueryContext.columnAliases);
            SemanticAnalyzer.validateCteColumnAliases(logicalOperator, columnAliases);
            final var expressions = logicalOperator.getOutput().expanded();
            final var expressionsWithNewNames = Expressions.of(Streams.zip(expressions.stream(), columnAliases.stream(),
                    Expression::withName).collect(ImmutableList.toImmutableList()));
            logicalOperator = logicalOperator.withOutput(expressionsWithNewNames);
        }
        return logicalOperator;
    }

    /**
     * Combines a seed expression with a list of additional expressions using {@code AND}. Returns the seed unchanged
     * if {@code expressions} is empty, or an empty optional if both the seed and the list are empty.
     */
    @Nonnull
    private Optional<Expression> conjoinExpressions(@Nullable Expression seed,
                                                    @Nonnull final List<Expression> expressions) {
        for (final Expression expression : expressions) {
            if (seed != null) {
                seed = getDelegate().resolveFunction("and", seed, expression);
            } else {
                seed = expression;
            }
        }
        return Optional.ofNullable(seed);
    }

    @Nonnull
    @Override
    public LogicalOperator visitSimpleTable(@Nonnull RelationalParser.SimpleTableContext simpleTableContext) {
        getDelegate().pushPlanFragment();
        if (simpleTableContext.fromClause() != null) {
            simpleTableContext.fromClause().accept(this);
        } else {
            // No FROM clause: synthesize a single-row source so constant expressions
            // can be projected over exactly one output row (standard SQL semantics).
            final var rangeOfOne = (StreamingValue)new RangeValue.RangeFn()
                    .encapsulate(CallSiteArguments.ofPositional(LiteralValue.ofScalar(1L)));
            final var syntheticQuantifier = Quantifier.forEach(Reference.initialOf(new TableFunctionExpression(rangeOfOne)));
            getDelegate().getCurrentPlanFragment().setOperator(LogicalOperator.newUnnamedOperator(Expressions.empty(), syntheticQuantifier));
        }

        var where = Optional.ofNullable(simpleTableContext.fromClause() == null || simpleTableContext.fromClause().whereExpr() == null ?
                null :
                visitWhereExpr(simpleTableContext.fromClause().whereExpr()));

        // Absorb pending INNER JOIN … ON predicates into the WHERE clause. The quantifiers and predicates of INNER
        // JOINs are collected in the fragment by `visitInnerJoin()`. Since inner joins are associative, they are
        // deliberately not folded immediately there so we can merge them into a single `SelectExpression` here.
        where = conjoinExpressions(where.orElse(null), getDelegate().getCurrentPlanFragment().getInnerJoinExpressions());

        Expressions selectExpressions;
        List<OrderByExpression> orderBys = List.of();
        final var groupByClause = simpleTableContext.groupByClause();
        final var havingClause = simpleTableContext.havingClause();
        // Treat the query as grouped if it has a GROUP BY clause, a HAVING clause, or an aggregate function in the
        // select list. As per standard SQL, if there is no GROUP BY clause, `GROUP BY ()` is implied.
        if (groupByClause != null || havingClause != null || hasAggregations(simpleTableContext.selectElements())) {
            // Combine the FROM and WHERE clauses into a single operator that produces the rows to be grouped.
            final var outerCorrelations = getDelegate().getCurrentPlanFragment().getOuterCorrelations();
            var selectWhere = LogicalOperator.generateSelectWhere(getDelegate().getLogicalOperators(), outerCorrelations, where, getDelegate().isForDdl());
            getDelegate().getCurrentPlanFragment().setOperator(selectWhere);

            // Visit the grouping expressions. Without a GROUP BY, all rows form a single group. Subqueries in the
            // GROUP BY clause are rejected. (A subquery registers an operator in the plan fragment, which the grouping
            // would not range over.)
            final Expressions groupByExpressions;
            if (groupByClause == null) {
                groupByExpressions = Expressions.empty();
            } else {
                groupByExpressions = rejectSubqueries(
                        () -> visitGroupByClause(groupByClause),
                        "subqueries in the GROUP BY clause are not supported");
            }

            // Expose named grouping expressions (`GROUP BY x + 1 AS a`) so the select list and HAVING can use them.
            final List<Expression> aliasedGroupByColumns = groupByExpressions.stream().filter(expression ->
                    expression instanceof EphemeralExpression).collect(ImmutableList.toImmutableList());
            if (!aliasedGroupByColumns.isEmpty()) {
                final var selectWhereWithExtraColumns = selectWhere.withAdditionalOutput(Expressions.of(aliasedGroupByColumns));
                getDelegate().getCurrentPlanFragment().setOperator(selectWhereWithExtraColumns);
            }

            // Visit the select list and the HAVING clause, still in terms of the rows to be grouped. Any operators this
            // registers in the plan fragment correspond to subqueries.
            final int numOperators = getDelegate().getLogicalOperators().size();
            selectExpressions = visitSelectElements(simpleTableContext.selectElements());
            where = Optional.ofNullable(havingClause == null ? null : visitHavingClause(havingClause));

            // Set the subqueries of the select list and the HAVING clause aside, so that only the grouped rows feed
            // into the GROUP BY. The subqueries are evaluated on top of it, where they are constant for every group.
            // Subqueries that are correlated to the grouped rows are rejected, as they cannot be evaluated on top of
            // the grouping.
            final LogicalOperators subqueryOperators = getDelegate().getLogicalOperators().subList(numOperators);
            final Set<CorrelationIdentifier> subqueryAliases = subqueryOperators.getCorrelations();
            final CorrelationIdentifier groupedRowsAlias = selectWhere.getQuantifier().getAlias();
            for (final LogicalOperator subqueryOperator : subqueryOperators) {
                Assert.thatUnchecked(
                        !subqueryOperator.getQuantifier().isCorrelatedTo(groupedRowsAlias),
                        ErrorCode.GROUPING_ERROR,
                        "subqueries correlated to the grouped rows are not supported");
            }

            // Leave only the rows to be grouped in the plan fragment (dropping the subqueries set aside above, as well
            // as any extra columns exposed for named grouping expressions).
            getDelegate().getCurrentPlanFragment().setOperator(selectWhere);

            // The outer correlations and the subqueries are constant with respect to the grouping.
            final Set<CorrelationIdentifier> constantCorrelations = ImmutableSet.<CorrelationIdentifier>builder()
                    .addAll(outerCorrelations)
                    .addAll(subqueryAliases)
                    .build();

            // Build the grouping, rejecting any reference to a column that is neither grouped nor aggregated.
            final var literals = getDelegate().getPlanGenerationContext().getLiterals();
            final var groupBy = LogicalOperator.generateGroupBy(getDelegate().getLogicalOperators(), groupByExpressions,
                    selectExpressions, where, constantCorrelations, literals);

            // Without a GROUP BY, make COUNT return 0 rather than NULL over an empty input, as the SQL standard
            // requires.
            if (groupByExpressions.isEmpty() && !getDelegate().isForDdl()) {
                selectExpressions = LogicalOperator.adjustCountOnEmpty(selectExpressions);
                where = where.map(e -> LogicalOperator.adjustCountOnEmpty(Expressions.ofSingle(e)).getSingleItem());
            }

            // Rewrite the select list and the HAVING predicate in terms of the output of the grouping.
            selectExpressions = selectExpressions.dereferenced(literals).expanded().pullUp(Expression.ofUnnamed(groupBy.getQuantifier().getRangesOver().get().getResultValue()).dereferenced(literals).getSingleItem().getUnderlying(), groupBy.getQuantifier().getAlias(), constantCorrelations).clearQualifier();
            where = where.map(predicate -> predicate.pullUp(groupBy.getQuantifier().getRangesOver().get().getResultValue(), groupBy.getQuantifier().getAlias(), constantCorrelations));

            // Resolve the ORDER BY clause against the select list, and rewrite it in terms of the output of the
            // grouping.
            final var orderByClause = simpleTableContext.orderByClause();
            if (orderByClause != null) {
                final var resolvedOrderBys =
                        visitOrderByClauseForSelect(orderByClause, selectExpressions, subqueryAliases);
                orderBys = OrderByExpression.pullUp(resolvedOrderBys.stream(),
                        groupBy.getQuantifier().getRangesOver().get().getResultValue(), groupBy.getQuantifier().getAlias(), constantCorrelations, Optional.empty())
                        .collect(ImmutableList.toImmutableList());
            }

            // Replace the rows to be grouped by the grouping, and put the subqueries set aside above on top of it.
            getDelegate().getCurrentPlanFragment().setOperator(groupBy);
            subqueryOperators.forEach(getDelegate().getCurrentPlanFragment()::addOperator);
        } else {
            // Visit the select list. Any operators this registers in the plan fragment correspond to subqueries.
            final int numOperators = getDelegate().getLogicalOperators().size();
            selectExpressions = visitSelectElements(simpleTableContext.selectElements());
            final Set<CorrelationIdentifier> subqueryAliases =
                    getDelegate().getLogicalOperators().subList(numOperators).getCorrelations();

            final var orderByClause = simpleTableContext.orderByClause();
            if (orderByClause != null) {
                orderBys = visitOrderByClauseForSelect(orderByClause, selectExpressions, subqueryAliases);
            }
        }

        // for now, conjunct qualify predicates (if any) with where in a single condition.
        if (simpleTableContext.qualifyClause() != null) {
            final var qualifyExpr = visitQualifyClause(simpleTableContext.qualifyClause());
            where = where.map(exp -> getDelegate().resolveFunction("and", exp, qualifyExpr)).or(() -> Optional.of(qualifyExpr));
        }

        final var outerCorrelations = getDelegate().getCurrentPlanFragment().getOuterCorrelations();
        final var result = LogicalOperator.generateSelect(selectExpressions, getDelegate().getLogicalOperators(), where, orderBys,
                Optional.empty(), outerCorrelations, getDelegate().isTopLevel(), getDelegate().isForDdl());

        getDelegate().popPlanFragment();

        Assert.isNullUnchecked(simpleTableContext.limitClause(), ErrorCode.UNSUPPORTED_QUERY, "limit not yet supported in SQL");

        return result;
    }

    @Nonnull
    @Override
    public LogicalOperator visitParenthesisQuery(@Nonnull RelationalParser.ParenthesisQueryContext ctx) {
        return visitQuery(ctx.query());
    }

    @Nonnull
    @Override
    public LogicalOperator visitQueryTermDefault(@Nonnull RelationalParser.QueryTermDefaultContext queryTermDefaultContext) {
        return parseChild(queryTermDefaultContext);
    }

    @Nonnull
    @Override
    public LogicalOperator visitSetQuery(@Nonnull RelationalParser.SetQueryContext setQueryContext) {
        Assert.thatUnchecked(setQueryContext.quantifier != null && setQueryContext.quantifier.getType() == ALL,
                ErrorCode.UNSUPPORTED_QUERY, "only UNION ALL is supported");
        final var unionLegs = ImmutableList.of(Assert.castUnchecked(visit(setQueryContext.left), LogicalOperator.class),
                Assert.castUnchecked(visit(setQueryContext.right), LogicalOperator.class));
        return LogicalOperator.generateUnionAll(LogicalOperators.of(unionLegs), getDelegate().getCurrentPlanFragmentMaybe()
                .map(LogicalPlanFragment::getOuterCorrelations).orElse(ImmutableSet.of()));
    }

    @Nullable
    @Override
    public Void visitFromClause(@Nonnull RelationalParser.FromClauseContext fromClauseContext) {
        fromClauseContext.tableSources().accept(this);
        return null;
    }

    @Nullable
    @Override
    public Void visitTableSources(@Nonnull RelationalParser.TableSourcesContext ctx) {
        for (final var tableSource : ctx.tableSource()) {
            tableSource.accept(this);
        }
        return null;
    }

    @Nullable
    @Override
    public Void visitTableSourceBase(@Nonnull RelationalParser.TableSourceBaseContext ctx) {
        getDelegate().getCurrentPlanFragment().addOperator(Assert.castUnchecked(ctx.tableSourceItem().accept(this), LogicalOperator.class));
        for (final var joinPart : ctx.joinPart()) {
            joinPart.accept(this);
        }
        return null;
    }

    /**
     * Resolves the {@code USING (<uidList>)} clause of a {@code JOIN} into equality predicates. For each named column,
     * the method resolves it on both the left and right sides, marks the right-side copy as hidden (so that it does not
     * appear twice in {@code SELECT *} expansions), and builds a {@code =} predicate. Multiple {@code =} predicates are
     * combined with {@code AND} into a single equality expression.
     *
     * @param leftOperators the left-side operators to resolve column names against
     * @param rightTableSource the right-side table source
     * @param uidList the parsed {@code <uidList>} list of identifiers (must be non-empty per the grammar)
     * @return a pair of the (possibly updated) right table source and the combined equality expression
     */
    @Nonnull
    private NonnullPair<LogicalOperator, Expression> resolveJoinUsingClause(
            @Nonnull final LogicalOperators leftOperators,
            @Nonnull LogicalOperator rightTableSource,
            @Nonnull final RelationalParser.UidListContext uidList) {
        Assert.thatUnchecked(!uidList.isEmpty());
        final BaseVisitor delegate = getDelegate();
        final SemanticAnalyzer analyzer = delegate.getSemanticAnalyzer();
        final ImmutableList.Builder<Expression> equalities = ImmutableList.builder();
        for (final RelationalParser.UidContext uidContext : uidList.uid()) {
            final Identifier uid = visitUid(uidContext);
            final Expression leftExpression = analyzer.resolveIdentifier(uid, leftOperators);
            final Expression rightExpressionOld = analyzer.resolveIdentifier(uid,
                    LogicalOperators.ofSingle(rightTableSource));
            final Expression rightExpressionNew = rightExpressionOld.asHidden();
            rightTableSource = rightTableSource.withOutput(
                    Expressions.of(rightTableSource.getOutput()
                            .stream()
                            .map(e -> e == rightExpressionOld ? rightExpressionNew : e)
                            .collect(Collectors.toUnmodifiableList())));
            equalities.add(delegate.resolveFunction("=", leftExpression, rightExpressionNew));
        }
        final Expression expression = conjoinExpressions(null, equalities.build()).orElseThrow();
        return NonnullPair.of(rightTableSource, expression);
    }

    /**
     * Visits an {@code INNER JOIN} clause and adds the right-side table source and the join predicate to the current
     * plan fragment.
     *
     * <p>This method handles both {@code ON} and {@code USING} syntax. For {@code USING} syntax, the right-side copy of
     * each shared column is marked as hidden so that it does not appear twice in {@code SELECT *} expansions.
     *
     * <p>Since inner joins are associative and commutative, this method does <em>not</em> immediately fold the left and
     * right sides into a single relational expression. Instead, it accumulates the right-side operator and the join
     * predicate in the current plan fragment. All accumulated operators and predicates are later merged into a single
     * flat {@link SelectExpression} with a suitable {@code WHERE} clause by {@link #visitSimpleTable}.
     *
     * @see #visitOuterJoin
     * @see #visitSimpleTable
     * @see #visitCrossJoin
     */
    @Nullable
    @Override
    public Void visitInnerJoin(@Nonnull RelationalParser.InnerJoinContext ctx) {
        LogicalOperator rightTableSource = Assert.castUnchecked(ctx.tableSourceItem().accept(this),
                LogicalOperator.class);
        final LogicalPlanFragment fragment = getDelegate().getCurrentPlanFragment();
        final RelationalParser.UidListContext uidListCtx = ctx.uidList();
        if (uidListCtx != null) {
            // `USING ( <uidList> )` syntax
            final NonnullPair<LogicalOperator, Expression> resolved =
                    resolveJoinUsingClause(fragment.getLogicalOperators(), rightTableSource, uidListCtx);
            fragment.addOperator(resolved.getLeft());
            fragment.addInnerJoinExpression(resolved.getRight());
        } else {
            //  `ON <expression>` syntax.
            // Add the right operator first, so that the ON expression can resolve columns from both the left (already
            // in the fragment) and right tables.
            fragment.addOperator(rightTableSource);
            final RelationalParser.ExpressionContext expressionCtx = ctx.expression();
            final Expression expression = Assert.castUnchecked(expressionCtx.accept(this), Expression.class);
            fragment.addInnerJoinExpression(expression);
        }
        return null;
    }

    /**
     * Visits a {@code CROSS JOIN} clause and adds the right-side table source to the current plan fragment.
     *
     * <p>A {@code CROSS JOIN} has no {@code ON} or {@code USING} clause, this method does not add a join predicate.
     * It is equivalent to listing the tables with commas in the {@code FROM} clause (e.g. {@code FROM T1, T2}), and
     * produces the Cartesian product of both sides unless a {@code WHERE} clause filters it.
     *
     * <p>Since cross joins are associative and commutative, this method does <em>not</em> immediately fold the left and
     * right sides into a single relational expression. Instead, it accumulates the right-side operator in the current
     * plan fragment. All accumulated operators are later merged into a single flat {@link SelectExpression} by
     * {@link #visitSimpleTable}.
     *
     * @see #visitInnerJoin
     * @see #visitSimpleTable
     */
    @Nullable
    @Override
    public Void visitCrossJoin(@Nonnull RelationalParser.CrossJoinContext ctx) {
        LogicalOperator rightTableSource = Assert.castUnchecked(ctx.tableSourceItem().accept(this),
                LogicalOperator.class);
        final LogicalPlanFragment fragment = getDelegate().getCurrentPlanFragment();
        fragment.addOperator(rightTableSource);
        return null;
    }

    /**
     * Types of outer join appearing in SQL text.
     */
    private enum JoinType {
        /** Left outer join. */
        LEFT,
        /** Right outer join. */
        RIGHT,
        /** Full outer join. */
        FULL
    }

    /**
     * Extracts the {@link JoinType} from an {@code OuterJoinContext}.
     */
    @Nonnull
    private static JoinType getJoinType(@Nonnull final RelationalParser.OuterJoinContext ctx) {
        if (ctx.LEFT() != null) {
            return JoinType.LEFT;
        } else if (ctx.RIGHT() != null) {
            return JoinType.RIGHT;
        } else {
            return JoinType.FULL;
        }
    }

    /**
     * Visits an {@code OUTER JOIN} clause.
     *
     * <p>{@code LEFT} and {@code RIGHT} outer joins are supported; {@code FULL} is rejected here.
     *
     * <p>This method handles both {@code ON} and {@code USING} syntax. In either case:
     * <ol>
     * <li>The right table source is visited and temporarily added to the plan fragment so that column references in the
     *     {@code ON}/{@code USING} clause can be resolved against it.
     * <li>The join condition is resolved into an {@link Expression}.
     * <li>{@link #wrapOperandsForOuterJoin} replaces the null-supplying operator in the fragment with an operator that
     *     applies the join condition and flows a record of {@code NULL}s if there is no match. The other operators of
     *     the fragment remain as they are.
     * </ol>
     *
     * @see #visitInnerJoin
     */
    @Nullable
    @Override
    public Void visitOuterJoin(@Nonnull RelationalParser.OuterJoinContext ctx) {
        final JoinType joinType = getJoinType(ctx);
        Assert.thatUnchecked(joinType != JoinType.FULL, ErrorCode.UNSUPPORTED_QUERY,
                "FULL OUTER JOIN is not currently supported");

        // The null-supplying side of an outer join has to be a single operator. For a LEFT join, that is the table
        // on the right, so the operators of the preceding joins are left as is (as they are for an inner join). For a
        // RIGHT join, it is the side on the left, so if the plan fragment holds multiple operators from preceding
        // joins at this point, collapse them into a single operator. This must happen before resolving ON/USING
        // columns, so that the output expressions of the collapsed operator are visible for column resolution. For
        // example, for a query like `SELECT … FROM (T1 JOIN T2 ON expr1) RIGHT JOIN T3 ON expr2`, the previous visitors
        // will have produced two operators for T1 and T2, and stored the ON predicate as the inner join expression; see
        // `visitInnerJoin()`; so `collapseLeftSideOperators()` collapses these two into a `SelectExpression`.
        final LogicalPlanFragment fragment = getDelegate().getCurrentPlanFragment();
        if (joinType == JoinType.RIGHT && fragment.getLogicalOperators().size() > 1) {
            collapseLeftSideOperators(fragment);
        }

        LogicalOperator rightTableSource = Assert.castUnchecked(ctx.tableSourceItem().accept(this),
                LogicalOperator.class);

        // The operators on the left, before the right table source is added. For a RIGHT join, this is a single
        // operator (see above), which is the one for the null-supplying side.
        final LogicalOperators leftOperators = fragment.getLogicalOperators();

        // Resolve the ON expression.
        final Expression onExpression;
        final RelationalParser.UidListContext uidListCtx = ctx.uidList();
        if (uidListCtx != null) {
            // `USING ( <uidList> )` syntax
            final NonnullPair<LogicalOperator, Expression> resolved =
                    resolveJoinUsingClause(leftOperators, rightTableSource, uidListCtx);
            rightTableSource = resolved.getLeft();
            onExpression = resolved.getRight();
            fragment.addOperator(rightTableSource);
        } else {
            //  `ON <expression>` syntax
            // Add the right operator first, so that the ON expression can resolve columns from both the left (already
            // in the fragment) and right tables.
            fragment.addOperator(rightTableSource);
            onExpression = Assert.castUnchecked(ctx.expression().accept(this), Expression.class);
        }

        final LogicalOperator nullSupplyingOperator =
                joinType == JoinType.LEFT ? rightTableSource : Iterables.getOnlyElement(leftOperators);
        wrapOperandsForOuterJoin(nullSupplyingOperator, onExpression);
        return null;
    }

    /**
     * Collapses all operators in the fragment into a single operator backed by a {@code SelectExpression}. This is used
     * before an outer join when the fragment contains multiple operators from preceding inner joins (e.g.,
     * {@code (T1 INNER JOIN T2 ON …) LEFT JOIN T3 ON …}). The collapsed operator flows one record for each of the
     * original operators; its outputs are the outputs of the original operators, read from those records. This
     * preserves qualified names for subsequent column resolution and keeps the record of each original operator
     * (and with it the name of its record type) available as a value. Any pending inner join predicates are absorbed
     * into the new {@code SelectExpression}.
     */
    private void collapseLeftSideOperators(@Nonnull final LogicalPlanFragment fragment) {
        final LogicalOperators ops = fragment.getLogicalOperators();
        final List<Quantifier> quns = ops.getQuantifiers();

        // Flow the record of each operator as a whole, in one column per operator.
        final GraphExpansion.Builder selectBuilder = GraphExpansion.builder();
        selectBuilder.addAllQuantifiers(quns);
        for (final LogicalOperator op : ops) {
            selectBuilder.addResultColumn(Column.unnamedOf(op.getQuantifier().getFlowedObjectValue()));
        }

        // Absorb pending INNER JOIN … ON predicates into the WHERE clause. (See also `visitSimpleTable()`.)
        final Optional<Expression> where = conjoinExpressions(null, fragment.getInnerJoinExpressions());
        if (where.isPresent()) {
            final var aliases = quns.stream()
                    .map(Quantifier::getAlias).collect(ImmutableSet.toImmutableSet());
            selectBuilder.addPredicate(Expression.Utils.toUnderlyingPredicate(
                    where.get(), aliases, getDelegate().isForDdl()));
        }

        final SelectExpression selectExpression = selectBuilder.build().buildSelect();
        final Quantifier.ForEach collapsedQun = Quantifier.forEach(Reference.initialOf(selectExpression));

        // The outputs of each operator now read from the respective column of the collapsed record that holds the
        // record of that operator. Note that this relies on the outputs of an operator being the fields of its record
        // in order, which is the case when the relevant operator is replaced with its null-on-empty counterpart.
        final ImmutableList.Builder<Expression> rewired = ImmutableList.builder();
        int ordinal = 0;
        for (final LogicalOperator op : ops) {
            final Value opRecord = FieldValue.ofOrdinalNumber(collapsedQun.getFlowedObjectValue(), ordinal);
            op.getOutput().rewireQov(opRecord).forEach(rewired::add);
            ordinal++;
        }
        final LogicalOperator collapsed = LogicalOperator.newOperatorWithPreservedExpressionNames(
                Expressions.of(rewired.build()), collapsedQun);

        fragment.clearInnerJoinExpressions();
        fragment.setOperator(collapsed);
    }

    /**
     * Replaces the null-supplying operator of an outer join in the current plan fragment with an operator that prepares
     * the padding of the records of that side with {@code NULL}s. It applies the {@code ON} predicate, and ranges over
     * the result under a null-on-empty quantifier. The operators of the fragment remain separate (as they do for an
     * inner join) and each operator keeps its own name, its record type and its qualified outputs.
     *
     * <p>Once the fragment is turned into a {@code SelectExpression} (see {@code visitSimpleTable()}), the join has the
     * following structure. It consists of plain select boxes, so that the planner does not have to deal explicitly with
     * outer joins. Other operators of the fragment are further quantifiers of the outer select.
     * <pre>{@code
     *   Outer SelectExpression                         ← combines the operators, carries the WHERE predicates
     *   ├── ForEach quantifier → «preserved side»      ← normal quantifier
     *   └── ForEach(nullOnEmpty) quantifier →          ← flows a NULL record if the inner select is empty
     *       Inner SelectExpression                     ← carries the ON predicate, correlated to the preserved side
     *       └── ForEach quantifier → «null-supplying side»
     * }</pre>
     *
     * <p>The {@code nullOnEmpty} flag on the quantifier over the inner select provides the outer-join semantics: When
     * the inner select produces no records (no match for the current record of the preserved side), the quantifier
     * flows a single record with all columns set to {@code NULL} (the nullable variant of the original record type).
     * Predicates of the {@code WHERE} clause stay in the outer select, and thus are applied after the padding.
     *
     * <p>The order of the quantifiers in the outer select does not matter, since correlations resolve by alias, the
     * implementation rules explore both join orderings, and the null-on-empty quantifier together with the correlation
     * of the {@code ON} predicate to the preserved side force the correct nested loop join orientation regardless.
     *
     * <p>If the null-supplying side is already a single {@link SelectExpression} (e.g., a derived table), the
     * {@code ON} predicate is folded directly into it (sharing its quantifiers and result value) instead of introducing
     * another select box.
     *
     * @param nullSupplyingOperator the null-supplying operator, which is in the fragment
     * @param onExpression the resolved ON-clause expression
     */
    private void wrapOperandsForOuterJoin(@Nonnull final LogicalOperator nullSupplyingOperator,
                                          @Nonnull final Expression onExpression) {
        final LogicalPlanFragment fragment = getDelegate().getCurrentPlanFragment();
        final LogicalOperators operators = fragment.getLogicalOperators();

        // Convert the ON expression to a `QueryPredicate`, resolving column references against all aliases currently
        // visible in the fragment.
        final ImmutableSet<CorrelationIdentifier> aliases = operators.getQuantifiers().stream()
                .map(Quantifier::getAlias)
                .collect(ImmutableSet.toImmutableSet());
        final QueryPredicate onPredicate = Expression.Utils.toUnderlyingPredicate(onExpression, aliases,
                getDelegate().isForDdl());

        // Apply the ON predicate to the null-supplying side. If the null-supplying side is already a single
        // `SelectExpression` (e.g., a derived table), fold the predicate into it, sharing its quantifiers and its
        // result value. Otherwise, wrap the side in a select box that carries just the predicate.
        final var nullSupplyingQun = (Quantifier.ForEach)nullSupplyingOperator.getQuantifier();
        final Collection<RelationalExpression> members = nullSupplyingQun.getRangesOver().getAllMemberExpressions();
        final SelectExpression innerSelect;
        if (members.size() == 1 && members.iterator().next() instanceof SelectExpression existingSelect) {
            // Replace any reference to the null-supplying quantifier in the predicate with the value that this
            // quantifier flows, which is the result value of the existing select. The predicate then resolves against
            // the quantifiers of the existing select.
            final TranslationMap aliasRewire = TranslationMap.regularBuilder()
                    .when(nullSupplyingQun.getAlias())
                    .then((sourceAlias, leafValue) -> existingSelect.getResultValue())
                    .build();
            innerSelect = new SelectExpression(existingSelect.getResultValue(),
                    ImmutableList.copyOf(existingSelect.getQuantifiers()),
                    ImmutableList.<QueryPredicate>builder()
                            .addAll(existingSelect.getPredicates())
                            .add(onPredicate.translateCorrelations(aliasRewire, true))
                            .build());
        } else {
            innerSelect = new SelectExpression(nullSupplyingQun.getFlowedObjectValue(),
                    ImmutableList.of(nullSupplyingQun), ImmutableList.of(onPredicate));
        }

        // Range over the inner select under a null-on-empty quantifier, which does the padding for the records of the
        // preserved side that find no match.
        final Quantifier.ForEach noeQun = Quantifier.forEachWithNullOnEmpty(Reference.initialOf(innerSelect));
        // The outputs of the operator now read from the null-on-empty quantifier instead. This replaces the alias of the
        // quantifier in the outputs, rather than assuming that the outputs are the fields of its record in order.
        final TranslationMap toNullOnEmpty = TranslationMap.regularBuilder()
                .when(nullSupplyingQun.getAlias())
                .then((sourceAlias, leafValue) -> noeQun.getFlowedObjectValue())
                .build();
        final Expressions noeOutput = Expressions.of(nullSupplyingOperator.getOutput().stream()
                .map(expression -> expression.withUnderlying(
                        expression.getUnderlying().translateCorrelations(toNullOnEmpty)))
                .collect(ImmutableList.toImmutableList()));
        final LogicalOperator noeOperator = LogicalOperator.newOperatorWithPreservedExpressionNames(
                nullSupplyingOperator.getName(), noeOutput, noeQun);

        fragment.setOperators(substituteOperator(operators, nullSupplyingOperator, noeOperator));
    }

    /**
     * Returns the given operators with {@code target} replaced by {@code substitute}. The operators are compared by
     * identity.
     */
    @Nonnull
    private static LogicalOperators substituteOperator(@Nonnull final LogicalOperators operators,
                                                       @Nonnull final LogicalOperator target,
                                                       @Nonnull final LogicalOperator substitute) {
        final ImmutableList.Builder<LogicalOperator> newOperators = ImmutableList.builder();
        for (final LogicalOperator operator : operators) {
            newOperators.add(operator == target ? substitute : operator);
        }
        return LogicalOperators.of(newOperators.build());
    }

    @Nonnull
    @Override
    public LogicalOperator visitAtomTableItem(@Nonnull RelationalParser.AtomTableItemContext atomTableItemContext) {
        final var tableIdentifier = Assert.castUnchecked(atomTableItemContext.tableName().accept(this), Identifier.class);
        final var tableAlias = Optional.of(atomTableItemContext.alias == null ? visitTableName(atomTableItemContext.tableName())
                                                                              : visitUid(atomTableItemContext.alias));
        final var atAlias = atomTableItemContext.atAlias == null
                ? Optional.<Identifier>empty()
                : Optional.of(visitUid(atomTableItemContext.atAlias));
        final var requestedIndexes = atomTableItemContext.indexHint()
                .stream().flatMap(indexHint -> visitIndexHint(indexHint).stream()).collect(ImmutableSet.toImmutableSet());
        return LogicalOperator.generateAccess(tableIdentifier, tableAlias, atAlias, requestedIndexes, getDelegate().getSemanticAnalyzer(),
                getDelegate().getCurrentPlanFragment(), getDelegate().getLogicalOperatorCatalog());
    }

    @Nonnull
    @Override
    public LogicalOperator visitSubqueryTableItem(@Nonnull RelationalParser.SubqueryTableItemContext subqueryTableItemContext) {
        final var alias = Assert.castUnchecked(subqueryTableItemContext.alias.accept(this), Identifier.class);
        final var selectOperator = visitQuery(subqueryTableItemContext.query());
        return selectOperator.withName(alias);
    }

    @Nonnull
    @Override
    public LogicalOperator visitInlineTableItem(@Nonnull RelationalParser.InlineTableItemContext inlineTableItemContext) {
        NonnullPair<String, CompatibleTypeEvolutionPredicate.FieldAccessTrieNode> typeMaybe = null;
        if (inlineTableItemContext.inlineTableDefinition() != null) {
            typeMaybe = visitInlineTableDefinition(inlineTableItemContext.inlineTableDefinition());
            Assert.thatUnchecked(!inlineTableItemContext.recordConstructorForInlineTable().isEmpty());
            // Probe all rows to determine their maximum type, which becomes the target type of the inline table. The
            // rows are visited for real below.
            Type type = null;
            for (final var inlineTableContext : inlineTableItemContext.recordConstructorForInlineTable()) {
                final Expression rowExpression = probe(() -> visitRecordConstructorForInlineTable(inlineTableContext));
                final Type resultType = rowExpression.getUnderlying().getResultType();
                type = type == null ? resultType : Type.maximumType(type, resultType);
            }
            final var actualInlineTableType = type;
            final var inlineTypedWithNames = TypeUtils.setFieldNames(actualInlineTableType, typeMaybe.getRight());
            Assert.thatUnchecked(inlineTypedWithNames.isRecord());
            final var stateBuilder = LogicalPlanFragment.State.newBuilder().withTargetType(inlineTypedWithNames);
            getDelegate().getCurrentPlanFragment().setState(stateBuilder.build());
        }
        final ImmutableList.Builder<Expression> rowExpressionBuilder = ImmutableList.builder();
        for (final var inlineTableContext : inlineTableItemContext.recordConstructorForInlineTable()) {
            final var rowExpression = visitRecordConstructorForInlineTable(inlineTableContext);

            rowExpressionBuilder.add(rowExpression);
        }
        final var arguments = Expressions.of(rowExpressionBuilder.build()).asList().toArray(new Expression[0]);
        final var arrayOfTuples = getDelegate().resolveFunction("__internal_array", false, arguments);
        final var resultingQuantifier =
                Quantifier.forEach(Reference.initialOf(new TableFunctionExpression(new ExplodeValue(arrayOfTuples.getUnderlying()))));
        var output = LogicalOperator.convertToExpressions(ExplodeValue.elementValue(resultingQuantifier.getFlowedObjectValue()));
        return typeMaybe == null
                ? LogicalOperator.newUnnamedOperator(output, resultingQuantifier)
                : LogicalOperator.newNamedOperator(Identifier.of(typeMaybe.getLeft()), output, resultingQuantifier);
    }

    @Override
    public LogicalOperator visitTableValuedFunction(@Nonnull RelationalParser.TableValuedFunctionContext tableValuedFunctionContext) {
        final var logicalOperator = visitTableFunction(tableValuedFunctionContext.tableFunction());
        final var aliasMaybe = Optional.ofNullable(tableValuedFunctionContext.uid() == null ? null :
                                                   visitUid(tableValuedFunctionContext.uid()));
        return aliasMaybe.map(logicalOperator::withName).orElse(logicalOperator);
    }

    @Nonnull
    @Override
    public Set<String> visitIndexHint(@Nonnull RelationalParser.IndexHintContext indexHintContext) {
        // currently only support USE INDEX '(' uidList ')' syntax
        Assert.isNullUnchecked(indexHintContext.IGNORE(), "index hint 'ignore' semantics not supported");
        Assert.isNullUnchecked(indexHintContext.FORCE(), "index hint 'force' semantics not supported");
        Assert.isNullUnchecked(indexHintContext.KEY(), "index hint 'key' not supported");
        Assert.isNullUnchecked(indexHintContext.FOR(), "index hint 'for' not supported");

        return indexHintContext.uidList().uid().stream().map(this::visitUid).map(Identifier::getName).collect(ImmutableSet.toImmutableSet());
    }

    @Nonnull
    @Override
    public LogicalOperator visitInsertStatement(@Nonnull RelationalParser.InsertStatementContext ctx) {
        final var table = visitTableName(ctx.tableName());
        final var tableType = getDelegate().getSemanticAnalyzer().getTable(table);
        final var targetType = Assert.castUnchecked(tableType, RecordLayerTable.class).getType();
        getDelegate().pushPlanFragment();
        // TODO (Refactor insert parse rules)
        // (yhatem) leave it like this until the old plan generator is removed.
        final var lookahead = ctx.insertStatementValue().start.getType();
        final var isInsertFromSelect = lookahead == RelationalLexer.SELECT;
        Assert.thatUnchecked(!isInsertFromSelect || ctx.columns == null, ErrorCode.UNSUPPORTED_QUERY,
                "setting column ordering for insert with select is not supported");

        final LogicalOperator insertSource;
        if (isInsertFromSelect) {
            insertSource = Assert.castUnchecked(ctx.insertStatementValue().accept(this), LogicalOperator.class);
        } else {
            final var stateBuilder = LogicalPlanFragment.State.newBuilder().withTargetType(targetType);
            if (ctx.columns != null) {
                stateBuilder.withTargetTypeReorderings(toString(visitUidListWithNestingsInParens(ctx.columns)));
            }
            getDelegate().getCurrentPlanFragment().setState(stateBuilder.build());
            insertSource = Assert.castUnchecked(ctx.insertStatementValue().accept(this), LogicalOperator.class);
        }
        final var resultingInsert = LogicalOperator.generateInsert(insertSource, tableType);
        getDelegate().popPlanFragment();
        return resultingInsert;
    }

    @Nonnull
    private static StringTrieNode toString(@Nonnull CompatibleTypeEvolutionPredicate.FieldAccessTrieNode fieldAccessTrieNode) {
        if (fieldAccessTrieNode.getChildrenMap() == null) {
            return StringTrieNode.leafNode();
        }
        final var map = fieldAccessTrieNode.getChildrenMap().entrySet().stream().collect(ImmutableMap.toImmutableMap(pair -> pair.getKey().getName(), pair -> toString(pair.getValue())));
        return new StringTrieNode(map);
    }

    @Nonnull
    @Override
    public LogicalOperator visitInsertStatementValueSelect(@Nonnull RelationalParser.InsertStatementValueSelectContext ctx) {
        return Assert.castUnchecked(ctx.queryExpressionBody().accept(this), LogicalOperator.class);
    }

    @Nonnull
    @Override
    public LogicalOperator visitInsertStatementValueValues(@Nonnull RelationalParser.InsertStatementValueValuesContext ctx) {
        // Reject subqueries in INSERT … VALUES. A subquery registers an operator in the plan fragment, which the
        // explode below would not range over.
        final List<Expression> insertTuples = rejectSubqueries(
                () -> {
                    final ImmutableList.Builder<Expression> builder = ImmutableList.builder();
                    for (final var tupleContext : ctx.recordConstructorForInsert()) {
                        builder.add(visitRecordConstructorForInsert(tupleContext));
                    }
                    return builder.build();
                },
                "subqueries in INSERT ... VALUES are not supported");
        final var arguments = Expressions.of(insertTuples).asList().toArray(new Expression[0]);
        final var arrayOfTuples = getDelegate().resolveFunction("__internal_array", false, arguments);
        final var explodeQuantifier =
                Quantifier.forEach(Reference.initialOf(new TableFunctionExpression(new ExplodeValue(arrayOfTuples.getUnderlying()))));
        // the insert consumes the tuples themselves, not the (element, ordinal) structs the explode produces
        final var tuplesExpression = new SelectExpression(ExplodeValue.elementValue(explodeQuantifier.getFlowedObjectValue()),
                ImmutableList.of(explodeQuantifier), ImmutableList.of());
        final var resultingQuantifier = Quantifier.forEach(Reference.initialOf(tuplesExpression));
        return LogicalOperator.newUnnamedOperator(Expressions.ofSingle(arrayOfTuples), resultingQuantifier);
    }

    @Nonnull
    @Override
    public LogicalOperator visitUpdateStatement(@Nonnull RelationalParser.UpdateStatementContext ctx) {
        final Identifier tableId = visitFullId(ctx.tableName().fullId());
        final SemanticAnalyzer semanticAnalyzer = getDelegate().getSemanticAnalyzer();
        final RecordLayerTable table = Assert.castUnchecked(semanticAnalyzer.getTable(tableId), RecordLayerTable.class);
        final Type.Record tableType = table.getType();
        final LogicalOperator tableAccess = getDelegate().getLogicalOperatorCatalog().lookupTableAccess(tableId, semanticAnalyzer);

        getDelegate().pushPlanFragment().setOperator(tableAccess);
        // Note: doing an expansion here means that we don't have access to the pseudo-columns during the update
        // (and wouldn't have access to the invisible columns, see: https://github.com/FoundationDB/fdb-record-layer/pull/3787)
        // That also means that the target type of the update expression needs to match
        final var output = Expressions.ofSingle(semanticAnalyzer.expandStar(null, getDelegate().getLogicalOperators()));

        Optional<Expression> whereMaybe = ctx.whereExpr() == null ? Optional.empty() : Optional.of(visitWhereExpr(ctx.whereExpr()));
        final var updateSource = LogicalOperator.generateSimpleSelect(output, getDelegate().getLogicalOperators(), whereMaybe, Optional.of(tableId), ImmutableSet.of(), false);

        getDelegate().getCurrentPlanFragment().setOperator(updateSource);
        // Reject subqueries in UPDATE … SET. A subquery registers an operator in the plan fragment, which the update
        // expression would not range over.
        final ImmutableMap<FieldValue.FieldPath, Value> transformMap = rejectSubqueries(
                () -> {
                    final ImmutableMap.Builder<FieldValue.FieldPath, Value> builder = ImmutableMap.builder();
                    for (final RelationalParser.UpdatedElementContext updatedElementCtx : ctx.updatedElement()) {
                        final List<Expression> targetAndUpdateExpressions = visitUpdatedElement(updatedElementCtx).asList();
                        final FieldValue.FieldPath target = Assert.castUnchecked(targetAndUpdateExpressions.get(0).getUnderlying(), FieldValue.class).getFieldPath();
                        final Value update = targetAndUpdateExpressions.get(1).getUnderlying();
                        builder.put(target, update);
                    }
                    return builder.build();
                },
                "subqueries in UPDATE ... SET are not supported");

        final var updateExpression = new UpdateExpression(Assert.castUnchecked(updateSource.getQuantifier(), Quantifier.ForEach.class),
                Assert.notNullUnchecked(tableType.getStorageName(), "Update target type must have storage type name available"),
                Type.Record.fromFields(tableType.getFields()), // Remove the type name from the update target type to avoid clashes with the table type in the update source
                transformMap);
        final var updateQuantifier = Quantifier.forEach(Reference.initialOf(updateExpression));
        final var resultingUpdate = LogicalOperator.newUnnamedOperator(Expressions.fromQuantifier(updateQuantifier), updateQuantifier);

        getDelegate().getCurrentPlanFragment().setOperator(resultingUpdate);

        //        if (ctx.CONTINUATION() != null) {
        //            getDelegate().getPlanGenerationContext().setContinuation((byte[]) visit(ctx.continuationAtom()));
        //        }

        if (ctx.RETURNING() != null) {
            final var selectExpressions = visitSelectElements(ctx.selectElements());
            final var result = LogicalOperator.generateSelect(selectExpressions, getDelegate().getLogicalOperators(),
                    Optional.empty(), List.of(), Optional.empty(),
                    getDelegate().getCurrentPlanFragment().getOuterCorrelations(), getDelegate().isTopLevel(), false);
            getDelegate().getCurrentPlanFragment().setOperator(result);
            return result;
        }
        final var result = LogicalOperator.generateSort(resultingUpdate, List.of(), Set.of(), Optional.empty());
        getDelegate().popPlanFragment();
        return result;
    }

    @Nonnull
    @Override
    public LogicalOperator visitDeleteStatement(@Nonnull RelationalParser.DeleteStatementContext ctx) {
        Assert.thatUnchecked(ctx.limitClause() == null, "limit is not supported");
        final Identifier tableId = visitFullId(ctx.tableName().fullId());
        final SemanticAnalyzer semanticAnalyzer = getDelegate().getSemanticAnalyzer();
        final RecordLayerTable table = Assert.castUnchecked(semanticAnalyzer.getTable(tableId), RecordLayerTable.class);
        final LogicalOperator tableAccess = getDelegate().getLogicalOperatorCatalog().lookupTableAccess(tableId, semanticAnalyzer);

        getDelegate().pushPlanFragment().setOperator(tableAccess);
        final var output = Expressions.ofSingle(semanticAnalyzer.expandStar(null, getDelegate().getLogicalOperators()));

        Optional<Expression> whereMaybe = ctx.whereExpr() == null ? Optional.empty() : Optional.of(visitWhereExpr(ctx.whereExpr()));
        final var deleteSource = LogicalOperator.generateSimpleSelect(output, getDelegate().getLogicalOperators(), whereMaybe, Optional.of(tableId), ImmutableSet.of(), false);

        final var deleteExpression = new DeleteExpression(Assert.castUnchecked(deleteSource.getQuantifier(), Quantifier.ForEach.class), table.getType().getStorageName());
        final var deleteQuantifier = Quantifier.forEach(Reference.initialOf(deleteExpression));
        final var resultingDelete = LogicalOperator.newUnnamedOperator(Expressions.fromQuantifier(deleteQuantifier), deleteQuantifier);

        getDelegate().getCurrentPlanFragment().setOperator(resultingDelete);

        if (ctx.RETURNING() != null) {
            final var selectExpressions = visitSelectElements(ctx.selectElements());
            final var result = LogicalOperator.generateSelect(selectExpressions, getDelegate().getLogicalOperators(),
                    Optional.empty(), List.of(), Optional.empty(),
                    getDelegate().getCurrentPlanFragment().getOuterCorrelations(), getDelegate().isTopLevel(), false);
            getDelegate().getCurrentPlanFragment().setOperator(result);
            return result;
        }

        final var result = LogicalOperator.generateSort(resultingDelete, List.of(), Set.of(), Optional.empty());
        getDelegate().popPlanFragment();
        return result;
    }

    @Nonnull
    @Override
    public Object visitExecuteContinuationStatement(@Nonnull RelationalParser.ExecuteContinuationStatementContext ctx) {
        // TODO (Rethink how execute continuation works)
        throw Assert.failUnchecked("execute package should not be handled here");
    }

    @Nonnull
    @Override
    public QueryPlan.LogicalQueryPlan visitFullDescribeStatement(@Nonnull RelationalParser.FullDescribeStatementContext ctx) {
        throw new RelationalException("Explain/Describe statement should not appear at the parser level", ErrorCode.INTERNAL_ERROR).toUncheckedWrappedException();
    }

    @Nonnull
    @Override
    public QueryPlan.LogicalQueryPlan visitDescribeStatements(@Nonnull RelationalParser.DescribeStatementsContext ctx) {
        final var logicalOperator =  parseChild(ctx);
        final var semanticStructType = logicalOperator.getOutput().getStructType();
        return QueryPlan.LogicalQueryPlan.of(logicalOperator.getQuantifier().getRangesOver().get(),
                getDelegate().getPlanGenerationContext(), getDelegate().getPlanGenerationContext().getQuery(), semanticStructType);
    }

    @Nonnull
    @Override
    public Object visitDescribeConnection(@Nonnull RelationalParser.DescribeConnectionContext ctx) {
        throw Assert.failUnchecked(ErrorCode.UNSUPPORTED_QUERY, "query is not supported");
    }

    @Nonnull
    private LogicalOperator parseChild(ParserRuleContext context) {
        return Assert.castUnchecked(visitChildren(context), LogicalOperator.class);
    }

    /**
     * Visits the {@code ORDER BY} clause of a {@code SELECT}. Actively rejects any subqueries in the clause. This
     * includes subqueries that the clause refers to indirectly, through an alias of a select list expression that
     * contains a subquery. Such expressions are recognized by being correlated to one of the given subquery aliases.
     *
     * @param orderByClauseContext the {@code ORDER BY} clause
     * @param visibleSelectAliases the select list
     * @param selectSubqueryAliases the aliases of the subqueries in the select list (for a grouped query, also in the
     *        {@code HAVING} clause)
     * @return the {@code ORDER BY} expressions
     */
    @Nonnull
    private List<OrderByExpression> visitOrderByClauseForSelect(
            @Nonnull RelationalParser.OrderByClauseContext orderByClauseContext,
            @Nonnull Expressions visibleSelectAliases,
            @Nonnull Set<CorrelationIdentifier> selectSubqueryAliases) {
        // Visit the ORDER BY items, resolving aliases against the select list. Reject subqueries in the ORDER BY
        // clause, as the planner cannot implement sorting by a subquery.
        return rejectSubqueries(
                () -> visitOrderByClauseForSelectInternal(orderByClauseContext, visibleSelectAliases,
                        selectSubqueryAliases),
                "subqueries in the ORDER BY clause are not supported");
    }

    @Nonnull
    private List<OrderByExpression> visitOrderByClauseForSelectInternal(
            @Nonnull RelationalParser.OrderByClauseContext orderByClauseContext,
            @Nonnull Expressions visibleSelectAliases,
            @Nonnull Set<CorrelationIdentifier> selectSubqueryAliases) {
        final BaseVisitor delegate = getDelegate();
        final var validSelectAliases = Expressions.of(visibleSelectAliases.stream()
                .filter(expr -> expr.getName().isPresent() && !expr.getName().get().isQualified())
                .collect(ImmutableList.toImmutableList()));
        if (validSelectAliases.isEmpty()) {
            return visitOrderByClause(orderByClauseContext);
        }
        if (!delegate.isTopLevel()) {
            Assert.failUnchecked(ErrorCode.UNSUPPORTED_OPERATION, "ORDER BY is not supported in a subquery");
        }

        final ImmutableList.Builder<OrderByExpression> orderBysBuilder = ImmutableList.builder();
        final var semanticAnalyzer = delegate.getSemanticAnalyzer();
        for (final var orderByExpression : orderByClauseContext.orderByExpression()) {
            final var isAliasMaybe = isAliasMaybe(orderByExpression);
            final var matchingExpressionMaybe = isAliasMaybe.flatMap(alias -> semanticAnalyzer.lookupAlias(visitFullId(alias), validSelectAliases));
            if (matchingExpressionMaybe.isPresent()) {
                final Expression matchingExpression = matchingExpressionMaybe.get();
                // Reject an alias that refers to a subquery in the select list, as the planner cannot implement sorting
                // by a subquery.
                Assert.thatUnchecked(
                        !matchingExpression.getUnderlying().isCorrelatedToAny(selectSubqueryAliases),
                        ErrorCode.UNSUPPORTED_QUERY,
                        "subqueries in the ORDER BY clause are not supported");

                final boolean descending = ParseHelpers.isDescending(orderByExpression.orderClause());
                final boolean nullsLast = ParseHelpers.isNullsLast(orderByExpression.orderClause(), descending);
                orderBysBuilder.add(OrderByExpression.of(matchingExpression, descending, nullsLast));
            } else {
                orderBysBuilder.add(visitOrderByExpression(orderByExpression));
            }
        }
        final List<OrderByExpression> orderBys = orderBysBuilder.build();
        semanticAnalyzer.validateOrderByColumns(orderBys);
        return orderBys;
    }

    /**
     * Determines whether the given select list contains an aggregate function, which makes the query a grouped query
     * even without a {@code GROUP BY} clause.
     */
    private boolean hasAggregations(@Nonnull RelationalParser.SelectElementsContext selectElementsContext) {
        // This is a probe, as the select list is visited for real only once it is known whether the query is grouped.
        return probe(() -> {
            return Streams.stream(visitSelectElements(selectElementsContext))
                    .anyMatch(expr -> !Iterables.isEmpty(Expression.Utils.filterUnderlyingAggregates(expr)));
        });
    }

    /**
     * Runs the given visitation as a probe, that is, with literal processing disabled, and restores the operators of
     * the current plan fragment afterward. This is used for visitations that only inspect their result and that are
     * repeated for real later. Otherwise, the literals they encounter would be registered twice, and so would the
     * operators they register in the current plan fragment for subqueries.
     *
     * @param visitation the visitation to run
     * @param <T> the type of the result of the visitation
     * @return the result of the visitation
     */
    private <T> T probe(@Nonnull final Supplier<T> visitation) {
        final LogicalPlanFragment fragment = getDelegate().getCurrentPlanFragment();
        final LogicalOperators operators = fragment.getLogicalOperators();
        try {
            return getDelegate().getPlanGenerationContext().withDisabledLiteralProcessing(visitation);
        } finally {
            fragment.setOperators(operators);
        }
    }

    /**
     * Runs the given visitation, rejecting any subqueries in it with {@link ErrorCode#UNSUPPORTED_QUERY}. Visiting a
     * subquery appends its operator to the current plan fragment, so the visitation contains a subquery if and only if
     * the current plan fragment has more operators afterward. This relies on expression visitations only ever appending
     * operators to the current plan fragment, never replacing them.
     *
     * @param visitation the visitation to run
     * @param message the error message
     * @param <T> the type of the result of the visitation
     * @return the result of the visitation
     */
    private <T> T rejectSubqueries(@Nonnull final Supplier<T> visitation, @Nonnull final String message) {
        final LogicalPlanFragment fragment = getDelegate().getCurrentPlanFragment();
        final int numOperators = fragment.getLogicalOperators().size();
        final T result = visitation.get();
        Assert.thatUnchecked(fragment.getLogicalOperators().subList(numOperators).isEmpty(),
                ErrorCode.UNSUPPORTED_QUERY, message);
        return result;
    }

    @Nonnull
    private static Optional<RelationalParser.FullIdContext> isAliasMaybe(@Nonnull RelationalParser.OrderByExpressionContext orderByExpressionContext) {
        if (!(orderByExpressionContext.expression() instanceof RelationalParser.PredicatedExpressionContext)) {
            return Optional.empty();
        }
        final var predicatedExpression = (RelationalParser.PredicatedExpressionContext) orderByExpressionContext.expression();
        if (predicatedExpression.predicate() != null) {
            return Optional.empty();
        }
        final var atomExpression = predicatedExpression.expressionAtom();
        if (!(atomExpression instanceof RelationalParser.FullColumnNameExpressionAtomContext)) {
            return Optional.empty();
        }
        final var fullColumnNameContext = (RelationalParser.FullColumnNameExpressionAtomContext) atomExpression;
        return Optional.of(fullColumnNameContext.fullColumnName().fullId());
    }
}
