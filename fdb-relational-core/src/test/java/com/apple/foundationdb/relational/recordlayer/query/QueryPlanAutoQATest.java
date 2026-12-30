/*
 * QueryPlanAutoQATest.java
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

import com.apple.foundationdb.record.ExecuteProperties;
import com.apple.foundationdb.record.IsolationLevel;
import com.apple.foundationdb.record.PlanHashable.PlanHashMode;
import com.apple.foundationdb.record.provider.foundationdb.FDBRecordStoreBase;
import com.apple.foundationdb.record.query.plan.QueryPlanConstraint;
import com.apple.foundationdb.record.query.plan.cascades.predicates.ConstantPredicate;
import com.apple.foundationdb.record.query.plan.cascades.typing.Type;
import com.apple.foundationdb.record.query.plan.cascades.typing.TypeRepository;
import com.apple.foundationdb.record.query.plan.plans.RecordQueryPlan;
import com.apple.foundationdb.relational.api.Options;
import com.apple.foundationdb.relational.api.RelationalConnection;
import com.apple.foundationdb.relational.api.Transaction;
import com.apple.foundationdb.relational.api.exceptions.ErrorCode;
import com.apple.foundationdb.relational.api.exceptions.RelationalException;
import com.apple.foundationdb.relational.api.metadata.DataType;
import com.apple.foundationdb.relational.api.metrics.MetricCollector;
import com.apple.foundationdb.relational.api.metrics.RelationalMetric;
import com.apple.foundationdb.relational.recordlayer.ContinuationImpl;
import com.apple.foundationdb.relational.util.Supplier;
import com.google.common.collect.ImmutableList;
import com.google.protobuf.Message;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import javax.annotation.Nonnull;
import java.sql.SQLException;
import java.util.EnumMap;
import java.util.Map;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * Additional unit tests for {@link QueryPlan} classes.
 */
@SuppressWarnings("checkstyle:AbbreviationAsWordInName")
class QueryPlanAutoQATest {

    private static final class CountingMetricCollector implements MetricCollector {
        @Nonnull
        private final Map<RelationalMetric.RelationalCount, Integer> counts = new EnumMap<>(RelationalMetric.RelationalCount.class);

        @Override
        public void increment(@Nonnull final RelationalMetric.RelationalCount count, final int val) {
            counts.merge(count, val, Integer::sum);
        }

        @Override
        public <T> T clock(@Nonnull final RelationalMetric.RelationalEvent event, final Supplier<T> supplier) throws RelationalException {
            return supplier.get();
        }

        int count(@Nonnull final RelationalMetric.RelationalCount count) {
            return counts.getOrDefault(count, 0);
        }
    }

    @Nonnull
    private static RecordQueryPlan mockRecordQueryPlan() {
        final Type.Record record = Type.Record.fromFields(ImmutableList.of(
                Type.Record.Field.of(Type.primitiveType(Type.TypeCode.STRING), Optional.of("test_field"))));
        final RecordQueryPlan plan = Mockito.mock(RecordQueryPlan.class);
        Mockito.when(plan.getResultType()).thenReturn(new Type.Relation(record));
        return plan;
    }

    @Nonnull
    private static DataType.StructType structType() {
        return DataType.StructType.from("QUERY_RESULT",
                ImmutableList.of(DataType.StructType.Field.from("test_field", DataType.Primitives.STRING.type(), 0)),
                true);
    }

    @Nonnull
    private static MutablePlanGenerationContext context(@Nonnull PlanHashMode planHashMode, @Nonnull String query) {
        return new MutablePlanGenerationContext(PreparedParams.empty(), planHashMode, query, query, 0,
                QueryEvaluationConstants.empty());
    }

    @Test
    void continuedPlanRejectsContinuationWhoseConstraintFails() {
        // BUG AQA-87: ContinuedPhysicalQueryPlan.validatePlanAgainstEnvironment catches the PlanValidationException of
        // a failed continuation constraint, counts CONTINUATION_REJECTED and resumes anyway. Spec:
        // PlanValidator.validateContinuationConstraint ("Plan provided by continuation cannot be continued due to an
        // incompatible environment"); validateHashes rethrows after counting a rejection.
        // a continued plan whose continuation constraint evaluates to false must be rejected, not resumed
        final QueryPlan.ContinuedPhysicalQueryPlan continuedPlan = new QueryPlan.ContinuedPhysicalQueryPlan(
                mockRecordQueryPlan(),
                TypeRepository.newBuilder().build(),
                QueryPlanConstraint.ofPredicate(ConstantPredicate.FALSE),
                context(PlanHashMode.VC0, "SELECT 1"),
                "EXECUTE CONTINUATION test",
                PlanHashMode.VC0,
                PlanHashMode.VC0,
                structType());
        final ContinuationImpl continuation = (ContinuationImpl) ContinuationImpl.newBuilder()
                .withExecutionState(new byte[] {1, 2, 3})
                .withPlanHash(42)
                .withBindingHash(0)
                .build();
        final CountingMetricCollector metricCollector = new CountingMetricCollector();
        @SuppressWarnings("unchecked")
        final FDBRecordStoreBase<Message> store = Mockito.mock(FDBRecordStoreBase.class);
        final Plan.ExecutionContext executionContext = Plan.ExecutionContext.of(Mockito.mock(Transaction.class),
                Options.none(), Mockito.mock(RelationalConnection.class), metricCollector);

        final RelationalException exception = assertThrows(RelationalException.class,
                () -> continuedPlan.validatePlanAgainstEnvironment(continuation,
                        store, executionContext, OptionsUtils.getValidPlanHashModes()));
        assertEquals(ErrorCode.INVALID_CONTINUATION, exception.getErrorCode());
        assertEquals(1, metricCollector.count(RelationalMetric.RelationalCount.CONTINUATION_REJECTED));
        assertEquals(0, metricCollector.count(RelationalMetric.RelationalCount.CONTINUATION_ACCEPTED));
    }

    @Test
    void physicalPlanWithExecutionContextAdoptsNewContextAndPlanHashMode() {
        // withExecutionContext on a regular physical plan must take the new context and its plan hash mode
        final MutablePlanGenerationContext originalContext = context(PlanHashMode.VC0, "SELECT 1");
        final QueryPlan.PhysicalQueryPlan plan = new QueryPlan.PhysicalQueryPlan(mockRecordQueryPlan(), null,
                TypeRepository.newBuilder().build(), QueryPlanConstraint.noConstraint(),
                QueryPlanConstraint.noConstraint(), originalContext, "SELECT 1", PlanHashMode.VC0, structType());

        final MutablePlanGenerationContext newContext = context(PlanHashMode.VC1, "SELECT 2");
        final QueryPlan.PhysicalQueryPlan result = plan.withExecutionContext(newContext);
        assertNotSame(plan, result);
        assertEquals(newContext, result.getQueryExecutionContext());
        assertEquals(PlanHashMode.VC1, result.getCurrentPlanHashMode());
        assertEquals(plan.getRecordQueryPlan(), result.getRecordQueryPlan());
        assertEquals(plan, plan.withExecutionContext(originalContext));
    }

    @Test
    void applyOptionsCarriesMaxRowsDryRunAndSnapshotIsolation() throws SQLException {
        // applyOptions must translate MAX_ROWS, DRY_RUN and ISOLATION_LEVEL_SNAPSHOT into the execute properties
        final Options options = Options.builder()
                .withOption(Options.Name.MAX_ROWS, 7)
                .withOption(Options.Name.DRY_RUN, true)
                .withOption(Options.Name.ISOLATION_LEVEL_SNAPSHOT, true)
                .build();
        final ExecuteProperties properties = QueryPlan.applyOptions(options, ExecuteProperties.newBuilder().setSkip(3).build());
        assertEquals(7, properties.getReturnedRowLimit());
        assertEquals(true, properties.isDryRun());
        assertEquals(IsolationLevel.SNAPSHOT, properties.getIsolationLevel());
        assertEquals(3, properties.getSkip());
    }
}
