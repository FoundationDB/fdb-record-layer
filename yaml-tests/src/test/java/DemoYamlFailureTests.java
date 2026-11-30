/*
 * DemoYamlFailureTests.java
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

import com.apple.foundationdb.relational.yamltests.YamlTest;
import org.junit.jupiter.api.TestTemplate;

/**
 * DO NOT MERGE. Every test in this class fails on purpose.
 *
 * <p>This exists to see, in a real CI run, what each of the ways a yaml test can fail looks like in the job summary.
 * Like {@link YamlIntegrationTests}, each test runs under every yaml test configuration, so each failure appears
 * once per configuration, which is also how a real one looks. Where a fixture that is meant to fail already exists
 * (the ones that other tests assert on with {@code assertThrows}), it is reused rather than copied.
 */
@YamlTest
public class DemoYamlFailureTests {

    @TestTemplate
    void explainThatDoesNotMatchThePlanFails(YamlTest.Runner runner) throws Exception {
        runner.runYamsql("check-explain/shouldFail/wrong-plan.yamsql");
    }

    @TestTemplate
    void explainContainsFragmentThatIsNotInThePlanFails(YamlTest.Runner runner) throws Exception {
        runner.runYamsql("check-explain/shouldFail/wrong-contains.yamsql");
    }

    @TestTemplate
    void plannerMetricsThatHaveChangedFail(YamlTest.Runner runner) throws Exception {
        runner.runYamsql("include-block/shouldFail/simple-include-with-wrong-metric.yamsql");
    }

    @TestTemplate
    void includeOfAFileThatDoesNotExistFails(YamlTest.Runner runner) throws Exception {
        runner.runYamsql("include-block/shouldFail/include-non-existent.yamsql");
    }

    @TestTemplate
    void resultThatDoesNotMatchFails(YamlTest.Runner runner) throws Exception {
        runner.runYamsql("demo-failures/result-mismatch.yamsql");
    }

    @TestTemplate
    void unorderedResultThatDoesNotMatchFails(YamlTest.Runner runner) throws Exception {
        runner.runYamsql("demo-failures/unordered-result-mismatch.yamsql");
    }

    @TestTemplate
    void expectedErrorThatDoesNotHappenFails(YamlTest.Runner runner) throws Exception {
        runner.runYamsql("demo-failures/error-code-mismatch.yamsql");
    }

    @TestTemplate
    void updateCountThatDoesNotMatchFails(YamlTest.Runner runner) throws Exception {
        runner.runYamsql("demo-failures/count-mismatch.yamsql");
    }

    @TestTemplate
    void wrongExplainInAnIncludedFileFails(YamlTest.Runner runner) throws Exception {
        runner.runYamsql("demo-failures/include-parent.yamsql");
    }
}
