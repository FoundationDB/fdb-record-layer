/*
 * QueryInterpreter.java
 *
 * This source file is part of the FoundationDB open source project
 *
 * Copyright 2021-2024 Apple Inc. and the FoundationDB project authors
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

package com.apple.foundationdb.relational.yamltests.command;

import com.apple.foundationdb.relational.util.Assert;
import com.apple.foundationdb.relational.yamltests.YamlReference;
import com.apple.foundationdb.relational.yamltests.YamlExecutionContext;
import com.apple.foundationdb.relational.yamltests.command.parameterinjection.InListParameter;
import com.apple.foundationdb.relational.yamltests.command.parameterinjection.ListParameter;
import com.apple.foundationdb.relational.yamltests.command.parameterinjection.Parameter;
import com.apple.foundationdb.relational.yamltests.command.parameterinjection.PrimitiveParameter;
import com.apple.foundationdb.relational.yamltests.command.parameterinjection.TupleParameter;
import com.apple.foundationdb.relational.yamltests.command.parameterinjection.UnboundParameter;
import com.apple.foundationdb.relational.yamltests.tags.BytesTag;
import com.apple.foundationdb.relational.yamltests.tags.FloatTag;
import com.apple.foundationdb.relational.yamltests.tags.LongTag;
import org.yaml.snakeyaml.LoaderOptions;
import org.yaml.snakeyaml.Yaml;
import org.yaml.snakeyaml.constructor.AbstractConstruct;
import org.yaml.snakeyaml.constructor.SafeConstructor;
import org.yaml.snakeyaml.nodes.MappingNode;
import org.yaml.snakeyaml.nodes.Node;
import org.yaml.snakeyaml.nodes.ScalarNode;
import org.yaml.snakeyaml.nodes.SequenceNode;
import org.yaml.snakeyaml.nodes.Tag;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Random;
import java.util.UUID;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

import static com.apple.foundationdb.relational.yamltests.Matchers.constructRandomString;
import static com.apple.foundationdb.relational.yamltests.Matchers.constructVectorFromString;

/**
 * {@link QueryInterpreter} interprets the query that is provided in the YAML testing framework using the
 * {@link QueryCommand} command. The query in the framework is expected to be a valid query string based on the
 * Relational parser except that it can have parameter injection snippets.
 *
 * <p>A parameter injection snippet is a statement surrounded by `!!` and `!!` that can substitute anywhere in the query
 * where a prepared statement parameter can be put. For example, lets take a simple query:
 * <pre>{@code
 *      SELECT * FROM foo WHERE foo.a > 10
 * }</pre>
 * Here, 10 can be substituted for a parameter and hence qualify to be substituted by our parameter injection snippet,
 * as:
 * <pre>{@code
 *      SELECT * FROM foo WHERE foo.a > !! 10 !!
 * }</pre>
 * QueryInterpreter interprets {@code /{10}/} as a singleton {@link PrimitiveParameter}. A mapping of {@link Parameter}s
 * in the given query helps to adapt the query to be executed as a simple statement or as a prepared statement, as required.
 *
 * <p>A {@link Parameter} can itself be a literal like {@code STRING}, {@code INTEGER} or {@code BOOLEAN} value, or it
 * can be an {@link UnboundParameter} that is not literal and needs to be "bound" using a {@link Random} generator to
 * take a literal value. An example of query with {@link UnboundParameter} is:
 * <pre>{@code
 *      SELECT * FROM foo WHERE foo.a > !! !r [2, 9] !!
 * }</pre>
 * Here, the parameter can randomly take different values between 2 and 9 in each binding.
 *
 * <p>By default, a snippet is an unnamed parameter ({@code ?}) when the query is executed as a prepared statement. A
 * snippet that starts with {@code ?name} is a named parameter ({@code ?name}) instead. Exactly one snippet of a named
 * parameter gives its value, and the other snippets of the same parameter only give its name, for example:
 * <pre>{@code
 *      SELECT * FROM foo WHERE foo.a > !! ?x !r [2, 9] !! AND foo.b < !! ?x !! + 5
 * }</pre>
 * A named parameter is bound once per execution, so all its snippets take the same value, also when executed as a
 * simple statement.
 */
public final class QueryInterpreter {
    @Nonnull
    private final String query;
    @Nonnull
    private final YamlReference reference;
    @Nonnull
    private final YamlExecutionContext executionContext;
    /**
     * {@link List} of the parameter injections of the query, in the order in which they appear.
     */
    @Nonnull
    private final List<Injection> injections;
    /**
     * The interpreted values of the named parameters of the query, by name.
     */
    @Nonnull
    private final Map<String, Parameter> namedParameters;

    /**
     * Matches the content of a snippet that starts with the name of a named parameter, capturing the name and the
     * rest of the snippet, if any.
     */
    private static final Pattern NAMED_INJECTION = Pattern.compile("\\s*\\?([A-Za-z][A-Za-z0-9_]*)(?:\\s+(.*))?", Pattern.DOTALL);

    private static final Yaml INTERPRETER = new Yaml(new QueryParameterYamlConstructor(new LoaderOptions()));

    /**
     * A parameter injection snippet of the query.
     *
     * @param snippet the text of the snippet, including the surrounding {@code !!}
     * @param name the name of the parameter if it is a named parameter, else {@code null}
     * @param parameter the interpreted parameter, which can be a hierarchy of other parameters and some of which might
     * be {@link UnboundParameter}s that should fixate on a value before they can be injected to the query string to
     * form an executable query; {@code null} if the snippet only gives the name of a named parameter
     */
    private record Injection(@Nonnull String snippet, @Nullable String name, @Nullable Parameter parameter) {
        /**
         * {@return {@code true} if the snippet is a named parameter, else {@code false}}
         */
        boolean isNamed() {
            return name != null;
        }
    }

    private static final class QueryParameterYamlConstructor extends SafeConstructor {
        private static final Tag RANDOM_TAG = new Tag("!r");
        private static final Tag ARRAY_GENERATOR_TAG = new Tag("!a");
        private static final Tag IN_LIST_TAG = new Tag("!in");
        private static final Tag NULL_TAG = new Tag("!n");
        private static final Tag UUID_TAG = new Tag("!uuid");
        private static final Tag VECTOR16_TAG = new Tag("!v16");
        private static final Tag VECTOR32_TAG = new Tag("!v32");
        private static final Tag VECTOR64_TAG = new Tag("!v64");
        private static final Tag RANDOM_STRING_TAG = new Tag("!randomStr");

        private QueryParameterYamlConstructor(LoaderOptions loaderOptions) {
            super(loaderOptions);

            this.yamlConstructors.put(RANDOM_TAG, new ConstructRandom());
            this.yamlConstructors.put(ARRAY_GENERATOR_TAG, new ConstructArrayGenerator());
            this.yamlConstructors.put(IN_LIST_TAG, new ConstructInList());
            this.yamlConstructors.put(NULL_TAG, new ConstructNull());
            this.yamlConstructors.put(UUID_TAG, new ConstructUuid());
            this.yamlConstructors.put(VECTOR16_TAG, new ConstructVector16());
            this.yamlConstructors.put(VECTOR32_TAG, new ConstructVector32());
            this.yamlConstructors.put(VECTOR64_TAG, new ConstructVector64());
            this.yamlConstructors.put(RANDOM_STRING_TAG, new ConstructRandomString());

            final var longTag = new LongTag();
            this.yamlConstructors.put(longTag.getTag(), longTag.getConstruct());

            final var bytesTag = new BytesTag();
            this.yamlConstructors.put(bytesTag.getTag(), bytesTag.getConstruct());

            final var floatTag = new FloatTag();
            this.yamlConstructors.put(floatTag.getTag(), floatTag.getConstruct());
        }

        @Override
        public Parameter constructObject(Node node) {
            if (node.getTag().equals(RANDOM_TAG) || node.getTag().equals(ARRAY_GENERATOR_TAG) || node.getTag().equals(IN_LIST_TAG)
                    || node.getTag().equals(NULL_TAG) || node.getTag().equals(UUID_TAG) || node.getTag().equals(VECTOR16_TAG)
                    || node.getTag().equals(VECTOR32_TAG) || node.getTag().equals(VECTOR64_TAG) || node.getTag().equals(RANDOM_STRING_TAG)) {
                return (Parameter) super.constructObject(node);
            } else if (node instanceof SequenceNode) {
                // simple list
                return new ListParameter(((SequenceNode) node).getValue().stream().map(this::constructObject).collect(Collectors.toList()));
            } else if (node instanceof MappingNode) {
                // simple tuple
                return new TupleParameter(((MappingNode) node).getValue().stream().map(t -> constructObject(t.getKeyNode())).collect(Collectors.toList()));
            } else {
                // literal of one of primitive type
                return new PrimitiveParameter(super.constructObject(node));
            }
        }

        /**
         * Constructor for Random unbound parameters.
         */
        private final class ConstructRandom extends AbstractConstruct {

            @Override
            public Object construct(Node node) {
                if (node instanceof SequenceNode) {
                    var values = ((SequenceNode) node).getValue();
                    if (values.size() == 1) {
                        return new UnboundParameter.RandomRangeParameter(constructObject(values.get(0)));
                    } else if (values.size() == 2) {
                        return new UnboundParameter.RandomRangeParameter(constructObject(values.get(0)), constructObject(values.get(1)));
                    }
                    Assert.failUnchecked("!r expects a list of 1 or 2 elements.");
                } else if (node instanceof MappingNode) {
                    var values = ((MappingNode) node).getValue();
                    return new UnboundParameter.RandomSetParameter(values.stream().map(v -> constructObject(v.getKeyNode())).collect(Collectors.toList()));
                }
                return null;
            }
        }

        private static final class ConstructRandomString extends AbstractConstruct {

            @Override
            public Object construct(Node node) {
                return new PrimitiveParameter(constructRandomString(Assert.castUnchecked(node, ScalarNode.class)));
            }
        }

        /**
         * Constructor for Array Generator unbound parameters.
         */
        private final class ConstructArrayGenerator extends AbstractConstruct {

            @Override
            public Object construct(Node node) {
                if (node instanceof SequenceNode) {
                    var values = ((SequenceNode) node).getValue();
                    if (values.size() == 1) {
                        return new UnboundParameter.ListRangeParameter(constructObject(values.get(0)));
                    } else if (values.size() == 2) {
                        return new UnboundParameter.ListRangeParameter(constructObject(values.get(0)), constructObject(values.get(1)));
                    }
                    Assert.failUnchecked("!a expects a list of 1 or 2 elements.");
                } else if (node instanceof MappingNode) {
                    var values = ((MappingNode) node).getValue();
                    Assert.thatUnchecked(values.size() == 2, "!a expects a set to have 2 elements.");
                    return new UnboundParameter.ElementMultiplicityListParameter(constructObject(values.get(0).getKeyNode()), constructObject(values.get(1).getKeyNode()));
                }
                return null;
            }
        }

        /**
         * Constructor for {@link InListParameter}.
         */
        private final class ConstructInList extends AbstractConstruct {

            @Override
            public Object construct(Node node) {
                Assert.thatUnchecked(node instanceof MappingNode, "!in expects a set.");
                Assert.thatUnchecked(((MappingNode) node).getValue().size() == 1, "!in expects a set of 1 element.");
                return new InListParameter(constructObject(((MappingNode) node).getValue().get(0).getKeyNode()));
            }
        }

        /**
         * Constructor for NULL literal value.
         */
        private static final class ConstructNull extends AbstractConstruct {

            @Override
            public Object construct(Node node) {
                return new PrimitiveParameter(null);
            }
        }

        /**
         * Constructor for UUID literal value.
         */
        private static final class ConstructUuid extends AbstractConstruct {

            @Override
            public Object construct(Node node) {
                Assert.thatUnchecked(node instanceof ScalarNode, "!uuid expects a string value.");
                return new PrimitiveParameter(UUID.fromString(((ScalarNode) node).getValue()));
            }
        }

        /**
         * Constructor for Vector16 (HalfVector) literal value.
         */
        private static final class ConstructVector16 extends AbstractConstruct {

            @Override
            public Object construct(Node node) {
                return new PrimitiveParameter(constructVectorFromString(16, Assert.castUnchecked(node, SequenceNode.class)));
            }
        }

        /**
         * Constructor for Vector32 (FloatVector) literal value.
         */
        private static final class ConstructVector32 extends AbstractConstruct {

            @Override
            public Object construct(Node node) {
                return new PrimitiveParameter(constructVectorFromString(32, Assert.castUnchecked(node, SequenceNode.class)));
            }
        }

        /**
         * Constructor for Vector64 (DoubleVector) literal value.
         */
        private static final class ConstructVector64 extends AbstractConstruct {

            @Override
            public Object construct(Node node) {
                return new PrimitiveParameter(constructVectorFromString(64, Assert.castUnchecked(node, SequenceNode.class)));
            }
        }
    }

    private QueryInterpreter(@Nonnull final YamlReference reference, @Nonnull String query, @Nonnull final YamlExecutionContext executionContext) {
        this.query = query;
        this.reference = reference;
        this.injections = getInjections(query);
        this.namedParameters = getNamedParameters(query, injections);
        this.executionContext = executionContext;
    }

    /**
     * The original query string with embedded parameter injections.
     */
    @Nonnull
    String getQuery() {
        return query;
    }

    @Nonnull
    private static List<Injection> getInjections(@Nonnull String query) {

        final var lst = new ArrayList<Injection>();
        int cursor = 0;
        while (true) {
            int start = query.indexOf("!!", cursor);
            if (start == -1) {
                break;
            }
            int end = query.indexOf("!!", start + 2);
            Assert.thatUnchecked(end != -1, "Illegal format: Parameter injection not formed correctly in query " + query);
            cursor = end + 2;
            final var snippet = query.substring(start, end + 2);
            final var content = query.substring(start + 2, end);
            final var namedMatcher = NAMED_INJECTION.matcher(content);
            if (namedMatcher.matches()) {
                final var value = namedMatcher.group(2);
                lst.add(new Injection(snippet, namedMatcher.group(1), value == null || value.isBlank() ? null : INTERPRETER.load(value)));
            } else {
                lst.add(new Injection(snippet, null, INTERPRETER.load(content)));
            }
        }
        return lst;
    }

    @Nonnull
    private static Map<String, Parameter> getNamedParameters(@Nonnull String query, @Nonnull List<Injection> injections) {
        final var namedParameters = new LinkedHashMap<String, Parameter>();
        for (final var injection : injections) {
            if (injection.isNamed() && injection.parameter() != null) {
                Assert.thatUnchecked(namedParameters.put(injection.name(), injection.parameter()) == null,
                        "Illegal format: Named parameter ?" + injection.name() + " is given a value more than once in query " + query);
            }
        }
        for (final var injection : injections) {
            if (injection.isNamed()) {
                Assert.thatUnchecked(namedParameters.containsKey(injection.name()),
                        "Illegal format: Named parameter ?" + injection.name() + " is not given a value in query " + query);
            }
        }
        return namedParameters;
    }

    public static QueryInterpreter withQueryString(@Nonnull final YamlReference reference, @Nonnull String query, @Nonnull final YamlExecutionContext executionContext) {
        return new QueryInterpreter(reference, query, executionContext);
    }

    /**
     * Binds the parameter injections, injects the bound parameters to the query and returns a
     * {@link QueryExecutor} instance that can execute the adapted query as a simple statement or prepared statement,
     * as indicated in the argument. Note that {@code runAsPreparedStatement} does not guarantee expected execution.
     * If the {@code random} in {@code NULL}, we expect that there are no injections and hence executes as a simple
     * statement.
     *
     * @param random a {@link Random} instance to "bind" the parameter injections.
     * @param runAsPreparedStatement if the executor should execute the query using {@link com.apple.foundationdb.relational.api.RelationalPreparedStatement} API.
     * @return the executor that can execute the query.
     */
    @Nonnull
    public QueryExecutor getExecutor(@Nullable Random random, boolean runAsPreparedStatement) {
        try {
            final boolean forceContinuations = executionContext.getOption(YamlExecutionContext.OPTION_FORCE_CONTINUATIONS, false);
            if (random == null) {
                // we do not allow prepared statements if the Random generator is not there
                Assert.thatUnchecked(injections.isEmpty(), "Parameter injection is not allowed in query without a Random(generator)");
                return new QueryExecutor(query, reference, null, Map.of(), forceContinuations);
            } else {
                final var boundNamedParameters = new LinkedHashMap<String, Parameter>();
                namedParameters.forEach((name, parameter) -> boundNamedParameters.put(name, parameter.bind(random)));
                final var boundInjections = injections.stream()
                        .map(i -> new Injection(i.snippet(), i.name(),
                                i.isNamed() ? boundNamedParameters.get(i.name()) : Assert.notNullUnchecked(i.parameter()).bind(random)))
                        .collect(Collectors.toList());
                if (runAsPreparedStatement) {
                    final var unnamedParameters = boundInjections.stream()
                            .filter(i -> !i.isNamed())
                            .map(Injection::parameter)
                            .collect(Collectors.toList());
                    return new QueryExecutor(adaptToPreparedStatement(query, boundInjections), reference, unnamedParameters, boundNamedParameters, forceContinuations);
                } else {
                    return new QueryExecutor(adaptToSimpleStatement(query, boundInjections), reference, null, Map.of(), forceContinuations);
                }
            }
        } catch (Exception e) {
            throw YamlExecutionContext.wrapContext(e, () -> String.format(Locale.ROOT, "‼️ Error initializing query executor for query %s at %s", query, reference), "query", reference);
        }
    }

    @Nonnull
    private static String adaptToPreparedStatement(@Nonnull String query, @Nonnull List<Injection> injections) {
        String adaptedString = query;
        for (var injection : injections) {
            adaptedString = adaptedString.replace(injection.snippet(), injection.isNamed() ? "?" + injection.name() : "?");
        }
        return adaptedString;
    }

    @Nonnull
    private static String adaptToSimpleStatement(@Nonnull String query, @Nonnull List<Injection> injections) {
        String adaptedString = query;
        for (var injection : injections) {
            adaptedString = adaptedString.replace(injection.snippet(), Assert.notNullUnchecked(injection.parameter()).getSqlText());
        }
        return adaptedString;
    }
}
