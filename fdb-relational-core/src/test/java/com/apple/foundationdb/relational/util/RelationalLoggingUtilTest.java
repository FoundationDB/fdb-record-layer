/*
 * RelationalLoggingUtilTest.java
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

package com.apple.foundationdb.relational.util;

import com.apple.foundationdb.record.logging.KeyValueLogMessage;
import com.apple.foundationdb.relational.api.Options;
import com.apple.foundationdb.relational.api.exceptions.ErrorCode;
import com.apple.foundationdb.relational.api.exceptions.RelationalException;
import com.apple.foundationdb.relational.recordlayer.query.Plan;
import com.apple.foundationdb.relational.recordlayer.query.QueryPlan;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.Logger;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.sql.SQLException;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Tests for {@link RelationalLoggingUtil}.
 */
class RelationalLoggingUtilTest {
    /**
     * Tests that a message that is not logged is left untouched and does not render the plan.
     */
    @Test
    void testPlanDetails1() {
        final Plan<?> plan = Mockito.mock(Plan.class);
        final Logger logger = Mockito.mock(Logger.class);
        final KeyValueLogMessage message = KeyValueLogMessage.build("test");

        RelationalLoggingUtil.publishPlanGenerationLogs(logger, message, plan, null, 1L, Options.NONE);

        Mockito.verifyNoInteractions(plan);
        assertThat(message.getKeyValueMap()).isEmpty();
        Mockito.verify(logger, Mockito.never()).log(Mockito.any(Level.class), Mockito.any(KeyValueLogMessage.class));
    }

    /**
     * Tests that a message that is logged because of the {@code LOG QUERY} option carries the rendered plan.
     */
    @Test
    void testPlanDetails2() throws SQLException {
        final Plan<?> plan = Mockito.mock(Plan.class);
        Mockito.when(plan.explain()).thenReturn("the plan");
        final Logger logger = mockLogger(Level.INFO);
        final KeyValueLogMessage message = KeyValueLogMessage.build("test");
        final Options options = Options.builder().withOption(Options.Name.LOG_QUERY, true).build();

        RelationalLoggingUtil.publishPlanGenerationLogs(logger, message, plan, null, 1L, options);

        assertThat(message.getKeyValueMap())
                .containsEntry("totalPlanTimeMicros", "1")
                .containsEntry("plan", "the plan")
                .doesNotContainKey("planHash");
        Mockito.verify(logger).log(Level.INFO, message);
    }

    /**
     * Tests that a message that is logged because of an error carries the rendered plan and an inconclusive plan
     * cache event.
     */
    @Test
    void testPlanDetails3() {
        final Plan<?> plan = Mockito.mock(Plan.class);
        Mockito.when(plan.explain()).thenReturn("the plan");
        final Logger logger = Mockito.mock(Logger.class);
        final KeyValueLogMessage message = KeyValueLogMessage.build("test");
        final RelationalException exception = new RelationalException("failure", ErrorCode.INTERNAL_ERROR);

        RelationalLoggingUtil.publishPlanGenerationLogs(logger, message, plan, exception, 1L, Options.NONE);

        assertThat(message.getKeyValueMap())
                .containsEntry("totalPlanTimeMicros", "1")
                .containsEntry("plan", "the plan")
                .containsEntry("planCache", "INCONCLUSIVE");
        Mockito.verify(logger).error(message, exception);
    }

    /**
     * Tests that a message that is logged because the plan generation was slow carries the rendered plan.
     */
    @Test
    void testPlanDetails4() throws SQLException {
        final Plan<?> plan = Mockito.mock(Plan.class);
        Mockito.when(plan.explain()).thenReturn("the plan");
        final Logger logger = mockLogger(Level.INFO);
        final KeyValueLogMessage message = KeyValueLogMessage.build("test");
        final Options options = Options.builder().withOption(Options.Name.LOG_SLOW_QUERY_THRESHOLD_MICROS, 0L).build();

        RelationalLoggingUtil.publishPlanGenerationLogs(logger, message, plan, null, 1L, options);

        assertThat(message.getKeyValueMap())
                .containsEntry("totalPlanTimeMicros", "1")
                .containsEntry("plan", "the plan");
        Mockito.verify(logger).log(Level.INFO, message);
    }

    /**
     * Tests that a message that is logged because the debug level is enabled carries the rendered plan.
     */
    @Test
    void testPlanDetails5() {
        final Plan<?> plan = Mockito.mock(Plan.class);
        Mockito.when(plan.explain()).thenReturn("the plan");
        final Logger logger = mockLogger(Level.DEBUG);
        final KeyValueLogMessage message = KeyValueLogMessage.build("test");

        RelationalLoggingUtil.publishPlanGenerationLogs(logger, message, plan, null, 1L, Options.NONE);

        assertThat(message.getKeyValueMap())
                .containsEntry("totalPlanTimeMicros", "1")
                .containsEntry("plan", "the plan");
        Mockito.verify(logger).log(Level.DEBUG, message);
    }

    /**
     * Tests that a logged message without a plan carries no plan details.
     */
    @Test
    void testPlanDetails6() throws SQLException {
        final Logger logger = mockLogger(Level.INFO);
        final KeyValueLogMessage message = KeyValueLogMessage.build("test");
        final Options options = Options.builder().withOption(Options.Name.LOG_QUERY, true).build();

        RelationalLoggingUtil.publishPlanGenerationLogs(logger, message, null, null, 1L, options);

        assertThat(message.getKeyValueMap()).doesNotContainKeys("plan", "planHash");
        Mockito.verify(logger).log(Level.INFO, message);
    }

    /**
     * Tests that a logged message for a physical plan carries the plan hash in addition to the rendered plan.
     */
    @Test
    void testPlanDetails7() throws SQLException {
        final QueryPlan.PhysicalQueryPlan plan = Mockito.mock(QueryPlan.PhysicalQueryPlan.class);
        Mockito.when(plan.explain()).thenReturn("the plan");
        Mockito.when(plan.planHash(Mockito.any())).thenReturn(42);
        final Logger logger = mockLogger(Level.INFO);
        final KeyValueLogMessage message = KeyValueLogMessage.build("test");
        final Options options = Options.builder().withOption(Options.Name.LOG_QUERY, true).build();

        RelationalLoggingUtil.publishPlanGenerationLogs(logger, message, plan, null, 1L, options);

        assertThat(message.getKeyValueMap())
                .containsEntry("plan", "the plan")
                .containsEntry("planHash", "42");
        Mockito.verify(logger).log(Level.INFO, message);
    }

    /**
     * Tests that a message for which the level to log at is disabled is left untouched and does not render the plan.
     */
    @Test
    void testPlanDetails8() throws SQLException {
        final Plan<?> plan = Mockito.mock(Plan.class);
        final Logger logger = Mockito.mock(Logger.class);
        final KeyValueLogMessage message = KeyValueLogMessage.build("test");
        final Options options = Options.builder().withOption(Options.Name.LOG_QUERY, true).build();

        RelationalLoggingUtil.publishPlanGenerationLogs(logger, message, plan, null, 1L, options);

        Mockito.verifyNoInteractions(plan);
        assertThat(message.getKeyValueMap()).isEmpty();
        Mockito.verify(logger, Mockito.never()).log(Mockito.any(Level.class), Mockito.any(KeyValueLogMessage.class));
    }

    private static Logger mockLogger(Level enabledLevel) {
        final Logger logger = Mockito.mock(Logger.class);
        Mockito.when(logger.isEnabled(enabledLevel)).thenReturn(true);
        return logger;
    }
}
