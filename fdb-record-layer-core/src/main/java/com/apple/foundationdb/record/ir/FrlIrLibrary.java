/*
 * FrlIrLibrary.java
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

package com.apple.foundationdb.record.ir;

import com.apple.foundationdb.annotation.API;
import com.apple.foundationdb.record.ir.fragments.IExpressionFragment;
import com.apple.foundationdb.record.ir.fragments.IFunctionFragment;
import com.apple.foundationdb.record.ir.fragments.IFunctionTemplateFragment;
import com.apple.foundationdb.record.ir.fragments.IOverloadedFunctionFragment;
import com.apple.foundationdb.record.ir.fragments.IProgramFragment;
import com.apple.foundationdb.record.ir.fragments.IStatementFragment;
import com.apple.foundationdb.record.ir.fragments.IStreamType;
import com.apple.foundationdb.record.ir.generated.FrlIrLexer;
import com.apple.foundationdb.record.ir.generated.FrlIrParser;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import org.antlr.v4.runtime.BaseErrorListener;
import org.antlr.v4.runtime.CharStream;
import org.antlr.v4.runtime.CharStreams;
import org.antlr.v4.runtime.CommonTokenStream;
import org.antlr.v4.runtime.RecognitionException;
import org.antlr.v4.runtime.Recognizer;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Stream;

/**
 * A library of FRL-IR files: the files of a source tree, which are checked together, such as the runtime library in
 * the package {@code com.apple.foundationdb.record.runtime.frlir}. As in Java, the directories of the tree are the
 * packages. Each file of the tree whose name ends with {@value #FILE_EXTENSION} starts with a package statement, and
 * its package is its directory, relative to the root of the tree: {@code com/apple/Logic.frlir} starts with
 * {@code package com.apple}.
 *
 * <p>The rules for the files:</p>
 * <ul>
 *     <li>A file of a library contains only declarations: its package statement, imports, modules, and declarations
 *     and definitions of types and functions.</li>
 *     <li>Only the modules of a file are visible in other files, and only through an import, also in the same
 *     package. The other declarations at the top level of a file are visible only in the file.</li>
 *     <li>A module belongs to one file. No other file can declare it, and no other file can add a member to it.</li>
 *     <li>A module and a package cannot have the same fully qualified name, and the name of a package cannot start
 *     with the name of a module. So the parts of a qualified name have one meaning: an import such as
 *     {@code import com.apple.Logic.lt} names the member {@code lt} of the module {@code com.apple.Logic}, and no
 *     module {@code lt} of a package {@code com.apple.Logic} can exist.</li>
 *     <li>A file is checked after the files whose modules it imports, so that each import names a module that is
 *     complete. The paths of the files decide the order of the other files. The imports cannot form a cycle.</li>
 * </ul>
 *
 * <p>A script, see {@link #checkScripts}, is a file of another tree that uses the library, as a script of Swift
 * does: its top level can have every statement, and the value of its last statement, a stream, is the result of the
 * script. A script imports what it needs from the library, and no file can import a module of a script.</p>
 */
@API(API.Status.EXPERIMENTAL)
public final class FrlIrLibrary {
    /**
     * The end of the name of an FRL-IR file.
     */
    @Nonnull
    public static final String FILE_EXTENSION = ".frlir";

    /**
     * The message of the exception if a file does not start with the package statement of its directory.
     */
    @Nonnull
    private static final String PACKAGE_DIRECTORY = "a file starts with a package statement, and the package is the "
            + "directory of the file, relative to the root of the tree: com/apple/Logic.frlir starts with "
            + "package com.apple";

    /**
     * The message of the exception if a file of a library contains a statement that is not a declaration.
     */
    @Nonnull
    private static final String DECLARATIONS_ONLY = "a file of a library contains only declarations: a package "
            + "statement, imports, modules, and declarations and definitions of types and functions";

    /**
     * The message of the exception if two files declare a module of the same fully qualified name.
     */
    @Nonnull
    private static final String MODULE_IN_TWO_FILES = "a module belongs to one file, so two files cannot declare "
            + "modules of the same fully qualified name";

    /**
     * The message of the exception if a file of a library declares an overloaded function, a variant, or a template
     * outside a module. A reference names such a function by an identity of the module, the name, the key, and the
     * type arguments, see {@link com.apple.foundationdb.record.ir.fragments.IFunctionIdentityFragment}. All files and
     * scripts of a library share one collection of definitions, see {@link FunctionDefinitions}. Outside a module,
     * the identity has no module, so two files, or a file and a script, could declare functions with the same
     * identity.
     */
    @Nonnull
    private static final String FUNCTION_OUTSIDE_MODULE = "a file of a library can declare an overloaded function, a "
            + "variant, or a template only in a module, so that the module and the name identify the function in "
            + "the library";

    /**
     * The message of the exception if the fully qualified name of a module is the name of a package, or the first
     * parts of it.
     */
    @Nonnull
    private static final String MODULE_IS_PACKAGE = "a module and a package cannot have the same fully qualified "
            + "name, and the name of a package cannot start with the name of a module";

    /**
     * The message of the exception if the imports of the files of a library form a cycle.
     */
    @Nonnull
    private static final String IMPORT_CYCLE = "the imports of the files of a library cannot form a cycle, because a "
            + "file is checked after the files whose modules it imports";

    /**
     * The message of the exception if the last statement of a script is not an expression of a stream type.
     */
    @Nonnull
    private static final String SCRIPT_RESULT =
            "the last statement of a script is an expression of a stream type, the result of the script";

    /**
     * The programs of the files, by the paths of the files relative to the root of the tree, in the order of the
     * check.
     */
    @Nonnull
    private final ImmutableMap<Path, IProgramFragment> programs;

    /**
     * The modules of the files, by their fully qualified names, which the imports of scripts can name.
     */
    @Nonnull
    private final ImmutableMap<List<String>, Scope.ModuleBinding> modules;

    /**
     * The files of the modules, by the fully qualified names of the modules.
     */
    @Nonnull
    private final ImmutableMap<List<String>, Path> moduleFiles;

    /**
     * The packages of the files, which no module of a script can have the name of.
     */
    @Nonnull
    private final ImmutableSet<List<String>> packages;

    /**
     * The options of the compiler, with which the library checked its files, and with which it checks the scripts.
     */
    @Nonnull
    private final FrlIrOptions options;

    /**
     * The definitions of the functions of the files that references name by their identities, see
     * {@link FunctionDefinitions}. Each script gets a child of it, so that the table of definitions of a script can
     * have the definitions of the library.
     */
    @Nonnull
    private final FunctionDefinitions definitions;

    private FrlIrLibrary(@Nonnull final ImmutableMap<Path, IProgramFragment> programs,
                         @Nonnull final ImmutableMap<List<String>, Scope.ModuleBinding> modules,
                         @Nonnull final ImmutableMap<List<String>, Path> moduleFiles,
                         @Nonnull final ImmutableSet<List<String>> packages, @Nonnull final FrlIrOptions options,
                         @Nonnull final FunctionDefinitions definitions) {
        this.programs = programs;
        this.modules = modules;
        this.moduleFiles = moduleFiles;
        this.packages = packages;
        this.options = options;
        this.definitions = definitions;
    }

    /**
     * Reads and checks the files of a library with the default options, see {@link FrlIrOptions#DEFAULT}: every file
     * under the root whose name ends with {@value #FILE_EXTENSION}.
     *
     * @param root the root of the tree, the directory of the files of the empty package
     * @return the library
     * @throws IOException if a file cannot be read
     * @throws FrlIrLibraryException if a file is not valid, or if two files do not fit together
     */
    @Nonnull
    public static FrlIrLibrary load(@Nonnull final Path root) throws IOException {
        return load(root, FrlIrOptions.DEFAULT);
    }

    /**
     * Reads and checks the files of a library, as {@link #load(Path)} does, with the given options. The library keeps
     * the options, and it checks its scripts with them too, see {@link #checkScripts}.
     *
     * @param root the root of the tree, the directory of the files of the empty package
     * @param options the options of the compiler
     * @return the library
     * @throws IOException if a file cannot be read
     * @throws FrlIrLibraryException if a file is not valid, or if two files do not fit together
     */
    @Nonnull
    public static FrlIrLibrary load(@Nonnull final Path root, @Nonnull final FrlIrOptions options) throws IOException {
        final ImmutableList<SourceFile> files = readTree(root);
        files.forEach(SourceFile::checkDeclarationsOnly);
        final Map<List<String>, SourceFile> owners = new LinkedHashMap<>();
        for (final SourceFile file : files) {
            for (final List<String> module : file.modules()) {
                final SourceFile owner = owners.putIfAbsent(module, file);
                if (owner != null) {
                    throw new FrlIrLibraryException(file.path(), owner.path(), MODULE_IN_TWO_FILES, null);
                }
            }
        }
        for (final SourceFile file : files) {
            checkNoModuleIsPackage(owners, file);
        }
        final Map<List<String>, Scope.ModuleBinding> modules = new LinkedHashMap<>();
        final ImmutableMap.Builder<Path, IProgramFragment> programs = ImmutableMap.builder();
        final FunctionDefinitions definitions = new FunctionDefinitions();
        for (final SourceFile file : checkOrder(files, owners)) {
            final FrlIrFragmentVisitor visitor = new FrlIrFragmentVisitor(modules, options, definitions);
            final IProgramFragment program = file.check(visitor);
            // a block cannot declare these functions, so each one outside a module is a statement of the top level
            if (program.statements().stream().anyMatch(FrlIrLibrary::isOverloadingOrTemplateOutsideModule)) {
                throw new FrlIrLibraryException(file.path(), null, FUNCTION_OUTSIDE_MODULE, null);
            }
            programs.put(file.path(), program);
            modules.putAll(visitor.declaredModules());
        }
        return new FrlIrLibrary(programs.build(), ImmutableMap.copyOf(modules),
                owners.entrySet()
                        .stream()
                        .collect(ImmutableMap.toImmutableMap(Map.Entry::getKey, owner -> owner.getValue().path())),
                files.stream().map(SourceFile::packageName).collect(ImmutableSet.toImmutableSet()), options,
                definitions);
    }

    /**
     * Returns the options of the compiler with which the library checked its files, and with which it checks the
     * scripts.
     *
     * @return the options
     */
    @Nonnull
    public FrlIrOptions options() {
        return options;
    }

    /**
     * Returns the programs of the files of the library.
     *
     * @return the programs, by the paths of their files relative to the root of the tree, in the order in which the
     *         library checked them
     */
    @Nonnull
    public ImmutableMap<Path, IProgramFragment> programs() {
        return programs;
    }

    /**
     * Reads and checks the scripts of a tree: every file under the root whose name ends with
     * {@value #FILE_EXTENSION}. As in the library, the package of a script is its directory. A script can import
     * the modules of the library and declare modules of its own, which no other file can import. A module of a
     * script cannot have the fully qualified name of a module or a package of the library, and the package of a
     * script cannot start with the name of a module of the library. The scripts are checked with the options of the
     * library, see {@link #options()}.
     *
     * @param root the root of the tree of the scripts
     * @return the programs of the scripts, by the paths of their files relative to the root, in the order of the paths
     * @throws IOException if a script cannot be read
     * @throws FrlIrLibraryException if a script is not valid
     */
    @Nonnull
    public ImmutableMap<Path, IProgramFragment> checkScripts(@Nonnull final Path root) throws IOException {
        final ImmutableMap.Builder<Path, IProgramFragment> scripts = ImmutableMap.builder();
        for (final SourceFile script : readTree(root)) {
            for (final List<String> module : script.modules()) {
                final Path owner = moduleFiles.get(module);
                if (owner != null) {
                    throw new FrlIrLibraryException(script.path(), owner, MODULE_IN_TWO_FILES, null);
                }
                if (packages.stream().anyMatch(packageName -> startsWith(packageName, module))) {
                    throw new FrlIrLibraryException(script.path(), null, MODULE_IS_PACKAGE, null);
                }
            }
            for (final Map.Entry<List<String>, Path> module : moduleFiles.entrySet()) {
                if (startsWith(script.packageName(), module.getKey())) {
                    throw new FrlIrLibraryException(script.path(), module.getValue(), MODULE_IS_PACKAGE, null);
                }
            }
            final IProgramFragment program =
                    script.check(new FrlIrFragmentVisitor(modules, options, definitions.child()));
            checkResult(script, program);
            scripts.put(script.path(), program);
        }
        return scripts.build();
    }

    /**
     * Returns whether a statement at the top level of a file of the library declares an overloaded function, a
     * variant, or a template outside a module, see {@link #FUNCTION_OUTSIDE_MODULE}. A declaration with a qualified
     * name declares a member of a module, so it has a module.
     */
    private static boolean isOverloadingOrTemplateOutsideModule(@Nonnull final IStatementFragment statement) {
        if (statement instanceof IOverloadedFunctionFragment overloadedFunction) {
            return overloadedFunction.module().isEmpty();
        }
        return statement instanceof IFunctionFragment function
                && (function.variant().isPresent() || function instanceof IFunctionTemplateFragment)
                && function.module().isEmpty();
    }

    /**
     * Checks that the last statement of a script is an expression of a stream type.
     */
    private static void checkResult(@Nonnull final SourceFile script, @Nonnull final IProgramFragment program) {
        final List<IStatementFragment> statements = program.statements();
        if (statements.isEmpty() || !(statements.get(statements.size() - 1) instanceof IExpressionFragment result)
                || !(result.type() instanceof IStreamType)) {
            throw new FrlIrLibraryException(script.path(), null, SCRIPT_RESULT, null);
        }
    }

    /**
     * Checks that no module has the name of the package of a file, or the first parts of that name.
     */
    private static void checkNoModuleIsPackage(@Nonnull final Map<List<String>, SourceFile> owners,
                                               @Nonnull final SourceFile file) {
        for (final Map.Entry<List<String>, SourceFile> module : owners.entrySet()) {
            if (startsWith(file.packageName(), module.getKey())) {
                throw new FrlIrLibraryException(module.getValue().path(), file.path(), MODULE_IS_PACKAGE, null);
            }
        }
    }

    /**
     * Returns whether a name starts with the given parts, or is equal to them.
     */
    private static boolean startsWith(@Nonnull final List<String> name, @Nonnull final List<String> parts) {
        return name.size() >= parts.size() && name.subList(0, parts.size()).equals(parts);
    }

    /**
     * Returns the files in the order of the check: each file after the files whose modules it imports. The order of
     * the paths decides where the imports do not, and the order of the imports of a file decides the order of the
     * files that it imports.
     */
    @Nonnull
    private static ImmutableList<SourceFile> checkOrder(@Nonnull final List<SourceFile> files,
                                                       @Nonnull final Map<List<String>, SourceFile> owners) {
        // false while the files that a file imports are ordered, and true once the file is in the order
        final Map<Path, Boolean> ordered = new HashMap<>();
        final ImmutableList.Builder<SourceFile> order = ImmutableList.builder();
        for (final SourceFile file : files) {
            if (!ordered.containsKey(file.path())) {
                order(file, owners, ordered, order);
            }
        }
        return order.build();
    }

    private static void order(@Nonnull final SourceFile file, @Nonnull final Map<List<String>, SourceFile> owners,
                              @Nonnull final Map<Path, Boolean> ordered,
                              @Nonnull final ImmutableList.Builder<SourceFile> order) {
        ordered.put(file.path(), false);
        for (final SourceFile imported : file.importedFiles(owners)) {
            final Boolean done = ordered.get(imported.path());
            if (done == null) {
                order(imported, owners, ordered, order);
            } else if (!done) {
                throw new FrlIrLibraryException(file.path(), imported.path(), IMPORT_CYCLE, null);
            }
        }
        ordered.put(file.path(), true);
        order.add(file);
    }

    /**
     * Reads the files of a tree, in the order of their paths.
     */
    @Nonnull
    private static ImmutableList<SourceFile> readTree(@Nonnull final Path root) throws IOException {
        final ImmutableList<Path> paths;
        try (Stream<Path> walk = Files.walk(root)) {
            paths = walk.filter(Files::isRegularFile)
                    .filter(FrlIrLibrary::isFrlIrFile)
                    .map(root::relativize)
                    .sorted()
                    .collect(ImmutableList.toImmutableList());
        }
        final ImmutableList.Builder<SourceFile> files = ImmutableList.builder();
        for (final Path path : paths) {
            files.add(SourceFile.read(path, CharStreams.fromPath(root.resolve(path))));
        }
        return files.build();
    }

    /**
     * Returns whether the name of a file ends with {@value #FILE_EXTENSION}.
     */
    private static boolean isFrlIrFile(@Nonnull final Path file) {
        final Path name = file.getFileName();
        return name != null && name.toString().endsWith(FILE_EXTENSION);
    }

    /**
     * Parses a program. ANTLR's default listener prints errors and recovers, so the parser reports the first error as
     * an exception instead, with its line and its position in the line.
     */
    @Nonnull
    private static FrlIrParser.ProgramContext parse(@Nonnull final CharStream text) {
        final FrlIrLexer lexer = new FrlIrLexer(text);
        lexer.removeErrorListeners();
        lexer.addErrorListener(ThrowingErrorListener.INSTANCE);
        final FrlIrParser parser = new FrlIrParser(new CommonTokenStream(lexer));
        parser.removeErrorListeners();
        parser.addErrorListener(ThrowingErrorListener.INSTANCE);
        return parser.program();
    }

    /**
     * A parsed file and what the library needs to know about it before it checks the program: the package, the
     * modules that the file declares, and the names of its imports.
     *
     * @param path the path of the file, relative to the root of its tree
     * @param program the parse tree of the program
     * @param packageName the name of the package of the file
     * @param modules the fully qualified names of the modules that the file declares, also by a declaration with a
     *        qualified name
     * @param imports the imports of the file, in order
     */
    private record SourceFile(@Nonnull Path path, @Nonnull FrlIrParser.ProgramContext program,
                              @Nonnull ImmutableList<String> packageName,
                              @Nonnull ImmutableSet<List<String>> modules,
                              @Nonnull ImmutableList<ImportName> imports) {
        /**
         * Parses a file and reads its package, its modules, and its imports. The package must be the directory of
         * the file.
         */
        @Nonnull
        static SourceFile read(@Nonnull final Path path, @Nonnull final CharStream text) {
            final FrlIrParser.ProgramContext program;
            try {
                program = parse(text);
            } catch (IllegalArgumentException e) {
                throw new FrlIrLibraryException(path, null, e.getMessage(), e);
            }
            final List<FrlIrParser.StatementContext> statements = program.statements().statement();
            if (statements.isEmpty()
                    || !(statements.get(0) instanceof FrlIrParser.PackageStatementContext packageStatement)) {
                throw new FrlIrLibraryException(path, null, PACKAGE_DIRECTORY, null);
            }
            final ImmutableList<String> packageName =
                    FrlIrFragmentVisitor.qualifiedName(packageStatement.packageDeclaration().qualifiedName());
            final ImmutableList.Builder<String> directory = ImmutableList.builder();
            final Path parent = path.getParent();
            if (parent != null) {
                parent.forEach(part -> directory.add(part.toString()));
            }
            if (!packageName.equals(directory.build())) {
                throw new FrlIrLibraryException(path, null, PACKAGE_DIRECTORY, null);
            }
            final Set<List<String>> modules = new LinkedHashSet<>();
            final ImmutableList.Builder<ImportName> imports = ImmutableList.builder();
            for (final FrlIrParser.StatementContext statement : statements) {
                final String module = moduleName(statement);
                if (module != null) {
                    modules.add(ImmutableList.<String>builder().addAll(packageName).add(module).build());
                }
                if (statement instanceof FrlIrParser.ImportStatementContext importStatement) {
                    final FrlIrParser.ImportDeclarationContext declaration = importStatement.importDeclaration();
                    imports.add(new ImportName(FrlIrFragmentVisitor.qualifiedName(declaration.qualifiedName()),
                            declaration.STAR() != null));
                }
            }
            return new SourceFile(path, program, packageName, ImmutableSet.copyOf(modules), imports.build());
        }

        /**
         * Checks that the file contains only declarations, as a file of a library does.
         */
        void checkDeclarationsOnly() {
            for (final FrlIrParser.StatementContext statement : program.statements().statement()) {
                if (!(statement instanceof FrlIrParser.PackageStatementContext
                        || statement instanceof FrlIrParser.ModuleStatementContext
                        || statement instanceof FrlIrParser.ImportStatementContext
                        || FrlIrFragmentVisitor.isModuleMember(statement))) {
                    throw new FrlIrLibraryException(path, null, DECLARATIONS_ONLY, null);
                }
            }
        }

        /**
         * Returns the other files whose modules the imports of this file name, in the order of the imports. An import
         * that names no module of a file adds none; the check of the program then rejects it.
         */
        @Nonnull
        List<SourceFile> importedFiles(@Nonnull final Map<List<String>, SourceFile> owners) {
            final Set<SourceFile> files = new LinkedHashSet<>();
            for (final ImportName imported : imports) {
                final SourceFile owner = imported.owner(owners);
                if (owner != null && !owner.path().equals(path)) {
                    files.add(owner);
                }
            }
            return ImmutableList.copyOf(files);
        }

        /**
         * Builds the program of the file with the visitor, which knows the modules of the files before this one.
         */
        @Nonnull
        IProgramFragment check(@Nonnull final FrlIrFragmentVisitor visitor) {
            try {
                return visitor.visitProgram(program);
            } catch (IllegalArgumentException e) {
                throw new FrlIrLibraryException(path, null, e.getMessage(), e);
            }
        }

        /**
         * Returns the name of the module that a statement of a program declares: the module of a module statement,
         * and the module of a declaration with a qualified name, which declares its module if no statement before it
         * does.
         */
        @Nullable
        private static String moduleName(@Nonnull final FrlIrParser.StatementContext statement) {
            if (statement instanceof FrlIrParser.ModuleStatementContext module) {
                return FrlIrFragmentVisitor.name(module.moduleDeclaration().identifier());
            }
            final FrlIrParser.DeclarationNameContext declarationName = declarationName(statement);
            if (declarationName == null) {
                return null;
            }
            // a name of more than two parts is an error, which the check of the program reports
            final ImmutableList<String> name = FrlIrFragmentVisitor.qualifiedName(declarationName.qualifiedName());
            return name.size() == 2 ? name.get(0) : null;
        }

        /**
         * Returns the name of a declaration or a definition of a type or a function, or {@code null} if the statement
         * is none.
         */
        @Nullable
        private static FrlIrParser.DeclarationNameContext declarationName(
                @Nonnull final FrlIrParser.StatementContext statement) {
            if (statement instanceof FrlIrParser.FunctionDefinitionStatementContext definition) {
                return definition.functionDefinition().functionSignature().declarationName();
            }
            if (statement instanceof FrlIrParser.FunctionDeclarationStatementContext declaration) {
                return declaration.functionDeclaration().functionSignature().declarationName();
            }
            if (statement instanceof FrlIrParser.OverloadedFunctionStatementContext overloaded) {
                return overloaded.overloadedFunctionDeclaration().functionSignature().declarationName();
            }
            if (statement instanceof FrlIrParser.VariantDefinitionStatementContext definition) {
                return definition.variantDefinition().variantSignature().declarationName();
            }
            if (statement instanceof FrlIrParser.VariantDeclarationStatementContext declaration) {
                return declaration.variantDeclaration().variantSignature().declarationName();
            }
            if (statement instanceof FrlIrParser.TypeDeclarationStatementContext declaration) {
                return declaration.typeDeclaration().declarationName();
            }
            if (statement instanceof FrlIrParser.TypeAliasStatementContext alias) {
                return alias.typeAlias().declarationName();
            }
            return null;
        }
    }

    /**
     * The name of an import, before the library knows what it names.
     *
     * @param name the parts of the name, in order, without the {@code *}
     * @param importsAllMembers whether the import ends with {@code *}
     */
    private record ImportName(@Nonnull List<String> name, boolean importsAllMembers) {
        /**
         * Returns the file of the module that the import names, as the check of the program finds the module: the
         * module of the whole name, or else, unless the import ends with {@code *}, the module of the name without its
         * last part, of which the import names a member.
         *
         * @return the file, or {@code null} if no file declares the module
         */
        @Nullable
        SourceFile owner(@Nonnull final Map<List<String>, SourceFile> owners) {
            final SourceFile owner = owners.get(name);
            if (owner != null || importsAllMembers || name.size() < 2) {
                return owner;
            }
            return owners.get(name.subList(0, name.size() - 1));
        }
    }

    /**
     * Turns the first lexer or parser error into an exception.
     */
    private static final class ThrowingErrorListener extends BaseErrorListener {
        private static final ThrowingErrorListener INSTANCE = new ThrowingErrorListener();

        @Override
        public void syntaxError(final Recognizer<?, ?> recognizer, final Object offendingSymbol, final int line,
                                final int charPositionInLine, final String msg, final RecognitionException e) {
            throw new IllegalArgumentException("line " + line + ":" + charPositionInLine + " " + msg, e);
        }
    }
}
