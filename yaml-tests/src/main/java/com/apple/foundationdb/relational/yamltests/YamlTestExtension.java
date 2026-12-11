/*
 * YamlTestExtension.java
 *
 * This source file is part of the FoundationDB open source project
 *
 * Copyright 2015-2025 Apple Inc. and the FoundationDB project authors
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

package com.apple.foundationdb.relational.yamltests;

import com.apple.foundationdb.relational.yamltests.configs.AddExplains;
import com.apple.foundationdb.relational.yamltests.configs.AddResultMetadata;
import com.apple.foundationdb.annotation.API;
import com.apple.foundationdb.record.PlanHashable;
import com.apple.foundationdb.record.logging.KeyValueLogMessage;
import com.apple.foundationdb.relational.yamltests.configs.CorrectExplains;
import com.apple.foundationdb.relational.yamltests.configs.CorrectExpectations;
import com.apple.foundationdb.relational.yamltests.configs.CorrectExplainsAndMetrics;
import com.apple.foundationdb.relational.yamltests.configs.CorrectMetrics;
import com.apple.foundationdb.relational.yamltests.configs.CorrectResultMetadata;
import com.apple.foundationdb.relational.yamltests.configs.EmbeddedConfig;
import com.apple.foundationdb.relational.yamltests.configs.ExternalMultiServerConfig;
import com.apple.foundationdb.relational.yamltests.configs.ForceContinuations;
import com.apple.foundationdb.relational.yamltests.configs.JDBCInProcessConfig;
import com.apple.foundationdb.relational.yamltests.configs.JDBCMultiServerConfig;
import com.apple.foundationdb.relational.yamltests.configs.ShowPlanOnDiff;
import com.apple.foundationdb.relational.yamltests.configs.WithPlanHashMode;
import com.apple.foundationdb.relational.yamltests.configs.YamlTestConfig;
import com.apple.foundationdb.relational.yamltests.connectionfactory.Clusters;
import com.apple.foundationdb.relational.yamltests.server.ExternalServer;
import com.apple.foundationdb.test.FDBTestEnvironment;
import com.google.common.collect.Iterables;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.extension.AfterAllCallback;
import org.junit.jupiter.api.extension.BeforeAllCallback;
import org.junit.jupiter.api.extension.Extension;
import org.junit.jupiter.api.extension.ExtensionContext;
import org.junit.jupiter.api.extension.ParameterContext;
import org.junit.jupiter.api.extension.ParameterResolutionException;
import org.junit.jupiter.api.extension.ParameterResolver;
import org.junit.jupiter.api.extension.TestTemplateInvocationContext;
import org.junit.jupiter.api.extension.TestTemplateInvocationContextProvider;
import org.opentest4j.TestAbortedException;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import java.io.File;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * Extension that backs {@link YamlTest}.
 */
public class YamlTestExtension implements TestTemplateInvocationContextProvider, BeforeAllCallback, AfterAllCallback {
    private static final Logger logger = LogManager.getLogger(YamlTestExtension.class);
    private List<YamlTestConfig> testConfigs;
    private List<YamlTestConfig> maintainConfigs;
    /** External servers grouped by jar version. Each {@link Clusters} has one server per cluster file (same order as {@link #clusterFiles}). */
    @Nullable
    private List<Clusters<ExternalServer>> externalServerGroups;
    @Nonnull
    private final List<String> clusterFiles;
    private final boolean includeMethodInDescriptions;

    @SuppressWarnings("unused") // Used implicitly with @ExtendWith(YamlTestExtension.class)
    public YamlTestExtension() {
        this(FDBTestEnvironment.allClusterFilesInRandomOrder(), false);
    }

    /**
     * Create a new extension with some configuration.
     *
     * @param clusterFile a custom cluster file to use as the primary.
     * @param includeMethodInDescriptions Set this to {@code true} if publishing test results to something that cannot
     * handle complex test hierarchies. In the record layer we maintain the full hierarchy in the output, so this is not
     * necessary, but if integrating some other tools this might be necessary.
     */
    @API(API.Status.DEPRECATED)
    public YamlTestExtension(@Nonnull final String clusterFile, final boolean includeMethodInDescriptions) {
        this(List.of(clusterFile), includeMethodInDescriptions);
    }

    /**
     * Create a new extension with an explicit list of cluster files.
     *
     * @param clusterFiles the cluster files to use, where index 0 is the primary cluster
     * @param includeMethodInDescriptions Set this to {@code true} if publishing test results to something that cannot
     * handle complex test hierarchies.
     */
    public YamlTestExtension(@Nonnull final List<String> clusterFiles, final boolean includeMethodInDescriptions) {
        this.clusterFiles = clusterFiles;
        this.includeMethodInDescriptions = includeMethodInDescriptions;
    }

    @Override
    public void beforeAll(final ExtensionContext context) throws Exception {
        maintainConfigs = List.of(
                new CorrectExplains(new EmbeddedConfig(clusterFiles)),
                new CorrectMetrics(new EmbeddedConfig(clusterFiles)),
                new CorrectExplainsAndMetrics(new EmbeddedConfig(clusterFiles)),
                new CorrectExpectations(new EmbeddedConfig(clusterFiles)),
                new CorrectResultMetadata(new EmbeddedConfig(clusterFiles)),
                new AddResultMetadata(new EmbeddedConfig(clusterFiles)),
                new AddExplains(new EmbeddedConfig(clusterFiles)),
                new ShowPlanOnDiff(new EmbeddedConfig(clusterFiles))
        );
        final String planHashModeProperty = System.getProperty(WithPlanHashMode.PLAN_HASH_MODE_PROPERTY);
        if (planHashModeProperty != null) {
            testConfigs = planHashModeConfigs(WithPlanHashMode.resolve(planHashModeProperty));
        } else if (Boolean.parseBoolean(System.getProperty("tests.runQuick", "false"))) {
            testConfigs = List.of(new EmbeddedConfig(clusterFiles));
        } else if (Boolean.parseBoolean(System.getProperty("tests.runRPC", "false"))) {
            testConfigs = List.of(new JDBCInProcessConfig(clusterFiles));
        } else {
            final File externalServerDirectory = ExternalServer.getExternalServerDirectory();
            if (externalServerDirectory == null) {
                throw new IllegalStateException(
                        "System property " + ExternalServer.EXTERNAL_SERVER_PROPERTY_NAME + " is not set.");
            }
            ExternalServer.killStaleServersOnce(externalServerDirectory);
            List<File> jars = ExternalServer.listAvailableServers(externalServerDirectory);
            // Fail the test if there are no available servers. This would force the execution in "runQuick" mode in case
            // we don't have access to the artifacts.
            // Potentially, we can relax this a little if all tests are disabled for multi-server execution, but this is
            // not a likely scenario.
            Assertions.assertFalse(jars.isEmpty(), "There are no external servers available to run");
            externalServerGroups = new ArrayList<>();
            List<ExternalServer> allExternalServers = new ArrayList<>();
            for (File jar : jars) {
                Clusters<ExternalServer> group = Clusters.fromClusterFiles(clusterFiles, cf -> {
                    try {
                        return new ExternalServer(jar, cf);
                    } catch (Exception e) {
                        throw new RuntimeException(e);
                    }
                });
                externalServerGroups.add(group);
                for (ExternalServer server : group) {
                    allExternalServers.add(server);
                }
            }
            ExternalServer.startMultiple(allExternalServers);
            final boolean mixedModeOnly = Boolean.parseBoolean(System.getProperty("tests.mixedModeOnly", "false"));
            final boolean singleExternalVersionOnly = Boolean.parseBoolean(System.getProperty("tests.singleVersion", "false"));
            Stream<YamlTestConfig> localTestingConfigs = localConfigs(mixedModeOnly, singleExternalVersionOnly);
            Stream<YamlTestConfig> externalServerConfigs = externalServerConfigs(singleExternalVersionOnly);

            testConfigs = Stream.concat(
                    // The configs for local testing (single server)
                    localTestingConfigs,
                    // The configs for multi-server testing
                    externalServerConfigs).collect(Collectors.toList());
        }
        for (final YamlTestConfig testConfig : Iterables.concat(testConfigs, maintainConfigs)) {
            testConfig.beforeAll();
        }
    }

    /**
     * The configs that run the current version against itself, producing continuations in {@code planHashMode}.
     * Continuations are forced as well, since they are what the plan hash mode affects. No external servers are
     * used: an older server may not accept continuations in a newer mode.
     */
    @Nonnull
    private List<YamlTestConfig> planHashModeConfigs(@Nonnull final PlanHashable.PlanHashMode planHashMode) throws SQLException {
        if (planHashMode == PlanHashable.CURRENT_FOR_CONTINUATION && logger.isWarnEnabled()) {
            logger.warn(KeyValueLogMessage.of("plan hash mode is the current mode, so the run adds no coverage",
                    "planHashMode", planHashMode));
        }
        final List<Supplier<YamlTestConfig>> localConfigs = List.of(
                () -> new EmbeddedConfig(clusterFiles),
                () -> new JDBCInProcessConfig(clusterFiles));
        final List<YamlTestConfig> configs = new ArrayList<>();
        for (final Supplier<YamlTestConfig> localConfig : localConfigs) {
            // Each wrapper needs its own underlying config: beforeAll() starts the servers of the config it wraps.
            configs.add(new WithPlanHashMode(localConfig.get(), planHashMode));
            configs.add(new WithPlanHashMode(new ForceContinuations(localConfig.get()), planHashMode));
        }
        return configs;
    }

    private Stream<YamlTestConfig> localConfigs(final boolean mixedModeOnly, final boolean singleExternalVersionOnly) {
        if (mixedModeOnly || singleExternalVersionOnly) {
            return Stream.of();
        } else {
            return Stream.of(new EmbeddedConfig(clusterFiles), new JDBCInProcessConfig(clusterFiles));
        }
    }

    private Stream<YamlTestConfig> externalServerConfigs(final boolean singleExternalVersionOnly) {
        if (singleExternalVersionOnly) {
            return externalServerGroups.stream()
                    // Create an ExternalServer config with two connections to the same servers for each version
                    // (with and without forced continuations)
                    .flatMap(group ->
                            Stream.of(new ExternalMultiServerConfig(0, group, group),
                                    new ForceContinuations(new ExternalMultiServerConfig(0, group, group))));
        } else {
            return externalServerGroups.stream().flatMap(group ->
                    // (4 configs for each server version available)
                    Stream.of(new JDBCMultiServerConfig(0, group),
                            new ForceContinuations(new JDBCMultiServerConfig(0, group)),
                            new JDBCMultiServerConfig(1, group),
                            new ForceContinuations(new JDBCMultiServerConfig(1, group))));
        }
    }

    @Override
    @SuppressWarnings("PMD.UnnecessaryLocalBeforeReturn") // It complains about the local variable `e` being returned
    public void afterAll(final ExtensionContext context) throws Exception {
        final Optional<Exception> exception =
                Stream.concat(
                        // if beforeAll fails in certain places, or isn't run, testConfigs and/or maintainConfigs could
                        // be null
                        Objects.requireNonNullElse(testConfigs, List.<YamlTestConfig>of()).stream(),
                        Objects.requireNonNullElse(maintainConfigs, List.<YamlTestConfig>of()).stream())
                        .map(config -> {
                            try {
                                config.afterAll();
                                return null;
                            } catch (Exception e) {
                                return e;
                            }
                        }).filter(Objects::nonNull).findFirst();
        if (externalServerGroups != null) {
            for (Clusters<ExternalServer> group : externalServerGroups) {
                for (ExternalServer server : group) {
                    stopServerSafely(server);
                }
            }
            externalServerGroups = null;
        }
        if (exception.isPresent()) {
            throw exception.get();
        }
    }

    private static void stopServerSafely(final ExternalServer server) {
        try {
            server.stop();
        } catch (Exception ex) {
            if (logger.isWarnEnabled()) {
                logger.warn("Failed to stop server " + server.getVersion() + " on " + server.getPort());
            }
        }
    }

    @Override
    public boolean supportsTestTemplate(final ExtensionContext context) {
        return true; // TODO check type
    }

    @Override
    public Stream<TestTemplateInvocationContext> provideTestTemplateInvocationContexts(final ExtensionContext context) {
        final var testClass = context.getRequiredTestClass();
        final var testMethod = context.getRequiredTestMethod();
        if (testClass.getAnnotation(MaintainYamlTestConfig.class) != null) {
            if (YamlExecutionContext.isInCI()) {
                throw new UnsupportedOperationException("somebody checked in a test with a MaintainYamlTestConfig annotation");
            }
            final var annotation = testClass.getAnnotation(MaintainYamlTestConfig.class);
            return provideInvocationContextsForMaintenance(annotation, testMethod.getName());
        }
        if (testMethod.getAnnotation(ExcludeYamlTestConfig.class) != null) {
            // excluded tests are still included as configs so that they show up in the test run as skipped, rather than
            // just not being there. This may waste some resources if all the tests being run exclude a config that has
            // expensive @BeforeAll.
            final var annotation = testMethod.getAnnotation(ExcludeYamlTestConfig.class);
            return testConfigs
                    .stream()
                    .map(config -> new Context(config, annotation.reason(), annotation.value(),
                            includeMethodInDescriptions, testMethod.getName()));
        } else if (testMethod.getAnnotation(MaintainYamlTestConfig.class) != null) {
            if (YamlExecutionContext.isInCI()) {
                throw new UnsupportedOperationException("somebody checked in a test with a MaintainYamlTestConfig annotation");
            }
            final var annotation =
                    testMethod.getAnnotation(MaintainYamlTestConfig.class);
            return provideInvocationContextsForMaintenance(annotation, testMethod.getName());
        }
        return testConfigs
                .stream()
                .map(config -> new Context(config, "", null, includeMethodInDescriptions, testMethod.getName()));
    }

    private Stream<TestTemplateInvocationContext> provideInvocationContextsForMaintenance(
            @Nonnull final MaintainYamlTestConfig annotation, @Nonnull final String methodName) {
        return maintainConfigs
                .stream()
                .map(config -> new Context(config, "maintenance not needed",
                        Objects.requireNonNull(annotation.value()), includeMethodInDescriptions, methodName));
    }

    /**
     * Context for an individual test run (a specific pair of a {@link org.junit.jupiter.api.TestTemplate}
     * method and a {@link YamlTestConfig}).
     */
    private static class Context implements TestTemplateInvocationContext {
        @Nonnull
        private final YamlTestConfig config;
        @Nonnull
        private final String excludedReason;
        @Nullable
        private final YamlTestConfigFilters configFilters;
        private final boolean includeMethodInDescriptions;
        @Nonnull
        private final String methodName;

        public Context(@Nonnull final YamlTestConfig config, @Nonnull final String excludedReason,
                       @Nullable final YamlTestConfigFilters configFilters,
                       final boolean includeMethodInDescriptions, @Nonnull final String methodName) {
            this.config = config;
            this.excludedReason = excludedReason;
            this.configFilters = configFilters;
            this.includeMethodInDescriptions = includeMethodInDescriptions;
            this.methodName = methodName;
        }

        @Override
        public String getDisplayName(int invocationIndex) {
            if (includeMethodInDescriptions) {
                return methodName + "(" + config + ")";
            } else {
                return config.toString();
            }
        }

        @Override
        public List<Extension> getAdditionalExtensions() {
            return List.of(new ClassParameterResolver(config, configFilters, excludedReason));
        }
    }

    /**
     * Parameter resolver for the class when injecting the {@link YamlTest.Runner}.
     */
    private static final class ClassParameterResolver implements ParameterResolver {

        @Nonnull
        private final YamlTestConfig config;
        @Nullable
        private final YamlTestConfigFilters filters;
        @Nullable
        private final String excludedReason;

        public ClassParameterResolver(@Nonnull final YamlTestConfig config,
                                      @Nullable final YamlTestConfigFilters filters,
                                      @Nullable final String excludedReason) {
            this.config = config;
            this.filters = filters;
            this.excludedReason = excludedReason;
        }

        @Override
        public boolean supportsParameter(ParameterContext parameterContext, ExtensionContext extensionContext) throws ParameterResolutionException {
            return parameterContext.getParameter().getType().equals(YamlTest.Runner.class);
        }

        @Override
        public Object resolveParameter(ParameterContext parameterContext, ExtensionContext extensionContext) throws ParameterResolutionException {
            return new YamlTest.Runner() {
                @Override
                public void runYamsql(final String fileName) throws Exception {
                    if (filters != null) {
                        Assumptions.assumeTrue(filters.filter(config), excludedReason);
                    }
                    var yamlRunner = new YamlRunner(fileName, config.createConnectionFactory(),
                            config.getRunnerOptions());
                    try {
                        yamlRunner.run();
                    } catch (TestAbortedException tAE) {
                        throw tAE;
                    } catch (Exception e) {
                        logger.error("‼️ running test file '{}' was not successful", fileName, e);
                        throw e;
                    }
                }
            };
        }
    }
}
