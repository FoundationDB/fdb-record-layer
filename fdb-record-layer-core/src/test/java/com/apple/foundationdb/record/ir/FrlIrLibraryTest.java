/*
 * FrlIrLibraryTest.java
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

import com.apple.foundationdb.record.ir.fragments.IFunctionCallFragment;
import com.apple.foundationdb.record.ir.fragments.IFunctionDefinitionFragment;
import com.apple.foundationdb.record.ir.fragments.IFunctionFragment;
import com.apple.foundationdb.record.ir.fragments.IFunctionReferenceFragment;
import com.apple.foundationdb.record.ir.fragments.IImportFragment;
import com.apple.foundationdb.record.ir.fragments.IModuleBlockFragment;
import com.apple.foundationdb.record.ir.fragments.IPrimitiveType;
import com.apple.foundationdb.record.ir.fragments.IProgramFragment;
import com.apple.foundationdb.record.ir.fragments.IStatementFragment;
import com.google.common.collect.ImmutableMap;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests for {@link FrlIrLibrary}, which checks the FRL-IR files of a source tree together: the order of the check,
 * what an import makes available from another file, and the rules for how the files fit together. The tests write
 * the files into a temporary directory.
 */
class FrlIrLibraryTest {
    /**
     * A file with a module whose function has a symbolic operator, and a function at the top level, outside of the
     * module.
     */
    private static final String LOGIC = """
            package com.apple
            module Logic {
                @infix("<") extern func lt(_ a: int, _ b: int) -> boolean
                extern func isTrue(_ a: boolean) -> boolean
            }
            extern func helper() -> int
            """;

    private static final String PACKAGE_DIRECTORY = "a file starts with a package statement, and the package is the "
            + "directory of the file, relative to the root of the tree: com/apple/Logic.frlir starts with "
            + "package com.apple";
    private static final String DECLARATIONS_ONLY = "a file of a library contains only declarations: a package "
            + "statement, imports, modules, and declarations and definitions of types and functions";
    private static final String MODULE_IN_TWO_FILES = "a module belongs to one file, so two files cannot declare "
            + "modules of the same fully qualified name";
    private static final String FUNCTION_OUTSIDE_MODULE = "a file of a library can declare an overloaded function, a "
            + "variant, or a template only in a module, so that the module and the name identify the function in "
            + "the library";
    private static final String MODULE_IS_PACKAGE = "a module and a package cannot have the same fully qualified "
            + "name, and the name of a package cannot start with the name of a module";
    private static final String IMPORT_CYCLE = "the imports of the files of a library cannot form a cycle, because a "
            + "file is checked after the files whose modules it imports";
    private static final String SCRIPT_RESULT =
            "the last statement of a script is an expression of a stream type, the result of the script";
    private static final String IMPORT_NAME = "an import names a module by its fully qualified name, the name of "
            + "the package and then the name of the module, and then a member of it or *; the module is a module "
            + "that the program declares before the import, or a module of another file of the library";
    private static final String QUALIFIED_DECLARATION = "a declaration has a simple name; a member of a module is "
            + "declared in the block of the module";

    @TempDir
    Path root;

    @Test
    void loadChecksFileAfterFilesWhoseModulesItImports() throws IOException {
        final FrlIrLibrary library = load(ImmutableMap.of(
                "com/apple/A.frlir", "package com.apple\nimport com.apple.M\nmodule A {\n"
                        + "    func f() -> int { return M.g() }\n}",
                "com/apple/M.frlir", "package com.apple\nimport com.apple.Z.*\nmodule M {\n"
                        + "    func g() -> int { return h() }\n}",
                "com/apple/Z.frlir", "package com.apple\nmodule Z {\n    extern func h() -> int\n}"));
        // A imports M, and M imports Z, so the order of the paths is the reverse of the order of the check
        assertThat(library.programs().keySet())
                .containsExactly(Path.of("com/apple/Z.frlir"), Path.of("com/apple/M.frlir"),
                        Path.of("com/apple/A.frlir"));
    }

    @Test
    void loadImportRefersToModuleOfOtherFile() throws IOException {
        final FrlIrLibrary library = load(ImmutableMap.of(
                "com/apple/Logic.frlir", LOGIC,
                "com/other/Uses.frlir", "package com.other\nimport com.apple.Logic.*\n"
                        + "func f() -> boolean { return 1 < 2 }"));
        final List<IStatementFragment> logic = library.programs().get(Path.of("com/apple/Logic.frlir")).statements();
        final IFunctionFragment lt = (IFunctionFragment)((IModuleBlockFragment)logic.get(1)).members().get(0);
        final List<IStatementFragment> uses = library.programs().get(Path.of("com/other/Uses.frlir")).statements();
        // the import and the call refer to the module and the function of the other file
        assertThat(((IImportFragment)uses.get(1)).module()).isEqualTo(((IModuleBlockFragment)logic.get(1)).module());
        final IFunctionCallFragment call =
                (IFunctionCallFragment)FrlIrParsing.returnedValue((IFunctionDefinitionFragment)uses.get(2));
        assertThat(((IFunctionReferenceFragment)call.callee()).function().orElseThrow()).isEqualTo(lt);
    }

    /**
     * Checks what each form of an import makes available from a module of another file: the members by their simple
     * names and their symbolic operators, the module by its own name, or the module by another name. Each import also
     * makes the module available by its fully qualified name, and without an import, nothing of the module is.
     */
    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {
            "import com.apple.Logic         | Logic.lt(1, 2)           | true",
            "import com.apple.Logic         | com.apple.Logic.lt(1, 2) | true",
            "import com.apple.Logic         | lt(1, 2)                 | false",
            "import com.apple.Logic         | 1 < 2                    | false",
            "import com.apple.Logic as L    | L.lt(1, 2)               | true",
            "import com.apple.Logic as L    | com.apple.Logic.lt(1, 2) | true",
            "import com.apple.Logic as L    | Logic.lt(1, 2)           | false",
            "import com.apple.Logic as L    | lt(1, 2)                 | false",
            "import com.apple.Logic.*       | lt(1, 2)                 | true",
            "import com.apple.Logic.*       | 1 < 2                    | true",
            "import com.apple.Logic.*       | com.apple.Logic.lt(1, 2) | true",
            "import com.apple.Logic.*       | Logic.lt(1, 2)           | false",
            "import com.apple.Logic.lt      | lt(1, 2)                 | true",
            "import com.apple.Logic.lt      | 1 < 2                    | true",
            "import com.apple.Logic.lt      | com.apple.Logic.lt(1, 2) | true",
            "import com.apple.Logic.lt      | Logic.lt(1, 2)           | false",
            "import com.apple.Logic.lt      | isTrue(1 < 2)            | false",
            "import com.apple.Logic.lt as l | l(1, 2)                  | true",
            "import com.apple.Logic.lt as l | 1 < 2                    | true",
            "import com.apple.Logic.lt as l | lt(1, 2)                 | false",
    })
    void loadImportMakesAvailableWhatItsFormNames(@Nonnull final String importStatement, @Nonnull final String use,
                                                  final boolean isValid) throws IOException {
        final ImmutableMap<String, String> files = ImmutableMap.of(
                "com/apple/Logic.frlir", LOGIC,
                "com/other/Uses.frlir", "package com.other\n" + importStatement + "\n"
                        + "func f() -> boolean { return " + use + " }");
        if (isValid) {
            assertThat(load(files).programs()).hasSize(2);
        } else {
            assertThatThrownBy(() -> load(files))
                    .isInstanceOfSatisfying(FrlIrLibraryException.class,
                            e -> assertThat(e.getFile()).isEqualTo(Path.of("com/other/Uses.frlir").toString()));
        }
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {
            "Logic.lt(1, 2)",
            "com.apple.Logic.lt(1, 2)",
            "lt(1, 2)",
            "1 < 2",
    })
    void loadNothingOfModuleOfOtherFileIsAvailableWithoutImport(@Nonnull final String use) {
        assertThatThrownBy(() -> load(ImmutableMap.of(
                "com/apple/Logic.frlir", LOGIC,
                "com/apple/Uses.frlir", "package com.apple\nfunc f() -> boolean { return " + use + " }")))
                .isInstanceOf(FrlIrLibraryException.class);
    }

    @Test
    void loadTopLevelDeclarationStaysInItsFile() {
        // the function helper is outside of the module Logic, so no import names it, and no other file sees it
        assertThatThrownBy(() -> load(ImmutableMap.of(
                "com/apple/Logic.frlir", LOGIC,
                "com/apple/Uses.frlir", "package com.apple\nimport com.apple.helper")))
                .hasMessage(message("com/apple/Uses.frlir", null, IMPORT_NAME));
        assertThatThrownBy(() -> load(ImmutableMap.of(
                "com/apple/Logic.frlir", LOGIC,
                "com/apple/Uses.frlir", "package com.apple\n"
                        + "import com.apple.Logic.*\nfunc f() -> int { return helper() }")))
                .isInstanceOf(FrlIrLibraryException.class);
    }

    @Test
    void loadDeclarationWithQualifiedNameFails() {
        // a declaration has a simple name, so no file can add a member to a module of another file, also not after an
        // import of the module or in the same package
        assertThatThrownBy(() -> load(ImmutableMap.of(
                "com/apple/Logic.frlir", LOGIC,
                "com/other/Uses.frlir", "package com.other\nimport com.apple.Logic\nextern func Logic.more() -> int")))
                .hasMessage(message("com/other/Uses.frlir", null, QUALIFIED_DECLARATION));
        assertThatThrownBy(() -> load(ImmutableMap.of(
                "com/apple/Logic.frlir", LOGIC,
                "com/apple/Uses.frlir", "package com.apple\nextern func Logic.more() -> int")))
                .hasMessage(message("com/apple/Uses.frlir", null, QUALIFIED_DECLARATION));
    }

    @Test
    void loadModuleOfTwoFilesFails() {
        assertThatThrownBy(() -> load(ImmutableMap.of(
                "com/apple/Logic.frlir", LOGIC,
                "com/apple/More.frlir", "package com.apple\nmodule Logic")))
                .hasMessage(message("com/apple/More.frlir", "com/apple/Logic.frlir", MODULE_IN_TWO_FILES));
    }

    @Test
    void loadOverloadedFunctionOrTemplateOutsideModuleFails() throws IOException {
        // outside a module, the identity of a variant or of a template instance has no module, so two files, or a file
        // and a script, could declare functions with the same identity
        assertThatThrownBy(() -> load(ImmutableMap.of("com/apple/Logic.frlir", LOGIC
                + "overloaded func q<A>(_ x: A) {\n    extern variant <int> -> int\n}")))
                .hasMessage(message("com/apple/Logic.frlir", null, FUNCTION_OUTSIDE_MODULE));
        final String eq = """
                package com.apple
                module Logic {
                    overloaded func eq<A, B>(_ a: A, _ b: B) {
                        extern variant <int, int> -> boolean
                    }
                }
                """;
        assertThatThrownBy(() -> load(ImmutableMap.of("com/apple/Logic.frlir",
                eq + "func same<T>(_ a: T, _ b: T) -> boolean { return Logic.eq(a, b) }")))
                .hasMessage(message("com/apple/Logic.frlir", null, FUNCTION_OUTSIDE_MODULE));
        // in a module, both are allowed, and so is a generic function outside a module that is not a template
        final FrlIrLibrary library = load(ImmutableMap.of("com/apple/Logic.frlir", """
                package com.apple
                module Logic {
                    overloaded func eq<A, B>(_ a: A, _ b: B) {
                        extern variant <int, int> -> boolean
                    }
                    func same<T>(_ a: T, _ b: T) -> boolean { return eq(a, b) }
                }
                func id<T>(_ x: T) -> T { return x }
                """));
        assertThat(library.programs()).hasSize(1);
    }

    @Test
    void loadModuleWithNameOfPackageFails() {
        // the module util of the package com.apple has the name of the package com.apple.util, and of the first parts
        // of the name of the package com.apple.util.more
        assertThatThrownBy(() -> load(ImmutableMap.of(
                "com/apple/Util.frlir", "package com.apple\nmodule util",
                "com/apple/util/X.frlir", "package com.apple.util\nmodule X")))
                .hasMessage(message("com/apple/Util.frlir", "com/apple/util/X.frlir", MODULE_IS_PACKAGE));
        assertThatThrownBy(() -> load(ImmutableMap.of(
                "com/apple/Util.frlir", "package com.apple\nmodule util",
                "com/apple/util/more/X.frlir", "package com.apple.util.more\nmodule X")))
                .hasMessage(message("com/apple/Util.frlir", "com/apple/util/more/X.frlir", MODULE_IS_PACKAGE));
    }

    @Test
    void loadImportCycleFails() {
        assertThatThrownBy(() -> load(ImmutableMap.of(
                "com/apple/A.frlir", "package com.apple\nimport com.apple.B\nmodule A",
                "com/apple/B.frlir", "package com.apple\nimport com.apple.C.*\nmodule B",
                "com/apple/C.frlir", "package com.apple\nimport com.apple.A\nmodule C")))
                .hasMessage(message("com/apple/C.frlir", "com/apple/A.frlir", IMPORT_CYCLE));
    }

    @Test
    void loadImportOfModuleOfOwnFileIsNoDependency() throws IOException {
        assertThat(load(ImmutableMap.of(
                "com/apple/A.frlir", "package com.apple\nmodule A\nimport com.apple.A")).programs())
                .containsOnlyKeys(Path.of("com/apple/A.frlir"));
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {
            // a file starts with a package statement
            "com/apple/X.frlir | module X",
            "com/apple/X.frlir | module X\\npackage com.apple",
            // the package is the directory of the file
            "com/apple/X.frlir | package com.other\\nmodule X",
            "com/apple/X.frlir | package com\\nmodule X",
            "com/apple/X.frlir | package com.apple.x\\nmodule X",
            "X.frlir           | package com\\nmodule X",
    })
    void loadFileWithoutPackageOfItsDirectoryFails(@Nonnull final String file, @Nonnull final String text) {
        assertThatThrownBy(() -> load(ImmutableMap.of(file, text.replace("\\n", "\n"))))
                .hasMessage(message(file, null, PACKAGE_DIRECTORY));
    }

    @Test
    void loadPackageWithNameInBackticksMatchesDirectory() throws IOException {
        assertThat(load(ImmutableMap.of(
                "com/scan-module/X.frlir", "package com.`scan-module`\nmodule X")).programs()).hasSize(1);
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {
            "let x = 1",
            "func f() -> void { }\\nf()",
            "stream {\\n    yield 1\\n}",
    })
    void loadFileWithStatementThatIsNoDeclarationFails(@Nonnull final String statement) {
        assertThatThrownBy(() -> load(ImmutableMap.of(
                "com/apple/X.frlir", "package com.apple\n" + statement.replace("\\n", "\n"))))
                .hasMessage(message("com/apple/X.frlir", null, DECLARATIONS_ONLY));
    }

    @Test
    void loadInvalidFileNamesFileAndReason() {
        // a syntax error has its line and its position in the line
        assertThatThrownBy(() -> load(ImmutableMap.of("com/apple/X.frlir", "package com.apple\nmodule {")))
                .isInstanceOfSatisfying(FrlIrLibraryException.class, e -> {
                    assertThat(e.getFile()).isEqualTo(Path.of("com/apple/X.frlir").toString());
                    assertThat(e.getOtherFile()).isNull();
                    assertThat(e.getReason()).startsWith("line 2:7 ");
                });
        // an error of the program has the reason of the check
        assertThatThrownBy(() -> load(ImmutableMap.of(
                "com/apple/X.frlir", "package com.apple\nimport com.apple.Nothing")))
                .isInstanceOfSatisfying(FrlIrLibraryException.class, e -> {
                    assertThat(e.getReason()).isEqualTo(IMPORT_NAME);
                    assertThat(e.getCause()).isInstanceOf(IllegalArgumentException.class).hasMessage(IMPORT_NAME);
                });
    }

    @Test
    void loadIgnoresFilesWithOtherExtensions() throws IOException {
        assertThat(load(ImmutableMap.of(
                "com/apple/Logic.frlir", LOGIC,
                "com/apple/README.md", "not FRL-IR")).programs())
                .containsOnlyKeys(Path.of("com/apple/Logic.frlir"));
    }

    @Test
    void checkScriptsChecksScriptsAgainstLibrary() throws IOException {
        final FrlIrLibrary library = load(ImmutableMap.of("com/apple/Logic.frlir", LOGIC));
        final Path scripts = write("scripts", ImmutableMap.of(
                "com/apple/run/First.frlir", """
                        package com.apple.run
                        import com.apple.Logic.*
                        let small = 1 < 2
                        stream {
                            if small {
                                yield 1
                            }
                        }""",
                "com/apple/run/Second.frlir", """
                        package com.apple.run
                        module Own {
                            extern func one() -> int
                        }
                        stream {
                            yield Own.one()
                        }"""));
        final Map<Path, IProgramFragment> checked = library.checkScripts(scripts);
        assertThat(checked)
                .containsOnlyKeys(Path.of("com/apple/run/First.frlir"), Path.of("com/apple/run/Second.frlir"));
    }

    @Test
    void checkScriptsCallsMemberOfLibraryWithInferredResultType() throws IOException {
        // the members of a module of the library do not state their result types: twice needs the result type of inc,
        // which comes after it, and a script calls twice as any other member
        final FrlIrLibrary library = load(ImmutableMap.of("com/apple/Util.frlir", """
                package com.apple
                module Util {
                    func twice(_ x: int) { return inc(inc(x)) }
                    func inc(_ x: int) { return x }
                }"""));
        final Path scripts = write("scripts", ImmutableMap.of("com/apple/run/Uses.frlir", """
                package com.apple.run
                import com.apple.Util.*
                stream {
                    yield twice(1)
                }"""));
        assertThat(library.checkScripts(scripts)).containsOnlyKeys(Path.of("com/apple/run/Uses.frlir"));
        final List<IStatementFragment> util = ((IModuleBlockFragment)library.programs()
                .get(Path.of("com/apple/Util.frlir")).statements().get(1)).members();
        assertThat(util).extracting(member -> ((IFunctionDefinitionFragment)member).resultType())
                .containsExactly(new IPrimitiveType(IPrimitiveType.Kind.INT, false),
                        new IPrimitiveType(IPrimitiveType.Kind.INT, false));
    }

    @Test
    void checkScriptsTableOfScriptHasDefinitionsOfLibrary() throws IOException {
        final FrlIrLibrary library = load(ImmutableMap.of("com/apple/Util.frlir", """
                package com.apple
                module Util {
                    func inc(_ x: int) -> int { return x }
                    func twice(_ x: int) -> int { return inc(inc(x)) }
                }"""));
        final Path scripts = write("scripts", ImmutableMap.of("com/apple/run/Uses.frlir", """
                package com.apple.run
                import com.apple.Util.*
                stream {
                    yield twice(1)
                }"""));
        final IProgramFragment script = library.checkScripts(scripts).get(Path.of("com/apple/run/Uses.frlir"));
        final List<IStatementFragment> util = ((IModuleBlockFragment)library.programs()
                .get(Path.of("com/apple/Util.frlir")).statements().get(1)).members();
        // the script refers to twice, and twice to inc: the table has both definitions of the library, as they are
        assertThat(script.definitions().values()).satisfiesExactlyInAnyOrder(
                definition -> assertThat(definition).isSameAs(util.get(0)),
                definition -> assertThat(definition).isSameAs(util.get(1)));
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {
            "let x = 1",
            "1 < 2",
            "extern func f() -> stream<int>",
    })
    void checkScriptsWithoutStreamAsLastStatementFails(@Nonnull final String last) throws IOException {
        final FrlIrLibrary library = load(ImmutableMap.of("com/apple/Logic.frlir", LOGIC));
        final Path scripts = write("scripts", ImmutableMap.of(
                "com/apple/run/X.frlir", "package com.apple.run\nimport com.apple.Logic.*\n" + last));
        assertThatThrownBy(() -> library.checkScripts(scripts))
                .hasMessage(message("com/apple/run/X.frlir", null, SCRIPT_RESULT));
    }

    @Test
    void checkScriptsModuleThatFitsNotWithLibraryFails() throws IOException {
        final FrlIrLibrary library = load(ImmutableMap.of("com/apple/Logic.frlir", LOGIC));
        // a module of the library
        final Path sameModule = write("same", ImmutableMap.of(
                "com/apple/X.frlir", "package com.apple\nmodule Logic\nstream {\n    yield 1\n}"));
        assertThatThrownBy(() -> library.checkScripts(sameModule))
                .hasMessage(message("com/apple/X.frlir", "com/apple/Logic.frlir", MODULE_IN_TWO_FILES));
        // a module with the name of a package of the library
        final Path packageModule = write("package", ImmutableMap.of(
                "com/X.frlir", "package com\nmodule apple\nstream {\n    yield 1\n}"));
        assertThatThrownBy(() -> library.checkScripts(packageModule))
                .hasMessage(message("com/X.frlir", null, MODULE_IS_PACKAGE));
        // a package with the name of a module of the library
        final Path modulePackage = write("module", ImmutableMap.of(
                "com/apple/Logic/X.frlir", "package com.apple.Logic\nstream {\n    yield 1\n}"));
        assertThatThrownBy(() -> library.checkScripts(modulePackage))
                .hasMessage(message("com/apple/Logic/X.frlir", "com/apple/Logic.frlir", MODULE_IS_PACKAGE));
    }

    @Test
    void checkScriptsCannotImportModuleOfOtherScript() throws IOException {
        final FrlIrLibrary library = load(ImmutableMap.of("com/apple/Logic.frlir", LOGIC));
        final Path scripts = write("scripts", ImmutableMap.of(
                "com/apple/run/A.frlir", "package com.apple.run\nmodule Own\nstream {\n    yield 1\n}",
                "com/apple/run/B.frlir", "package com.apple.run\nimport com.apple.run.Own\nstream {\n    yield 1\n}"));
        assertThatThrownBy(() -> library.checkScripts(scripts))
                .hasMessage(message("com/apple/run/B.frlir", null, IMPORT_NAME));
    }

    /**
     * Writes the files of a library into the temporary directory and loads the library.
     */
    @Nonnull
    private FrlIrLibrary load(@Nonnull final Map<String, String> files) throws IOException {
        return FrlIrLibrary.load(write("library", files));
    }

    /**
     * Writes files into a new tree in the temporary directory. Each tree has a directory of its own, also in the same
     * test.
     *
     * @param tree the start of the name of the directory of the tree
     * @param files the texts of the files, by their paths relative to the root of the tree
     * @return the root of the tree
     */
    @Nonnull
    private Path write(@Nonnull final String tree, @Nonnull final Map<String, String> files) throws IOException {
        final Path treeRoot = Files.createTempDirectory(root, tree);
        for (final Map.Entry<String, String> file : files.entrySet()) {
            final Path path = treeRoot.resolve(file.getKey());
            Files.createDirectories(path.getParent());
            Files.writeString(path, file.getValue());
        }
        return treeRoot;
    }

    /**
     * Returns the message of a {@link FrlIrLibraryException}: the file, the other file after {@code ->}, and the
     * reason.
     */
    @Nonnull
    private static String message(@Nonnull final String file, @Nullable final String otherFile,
                                  @Nonnull final String reason) {
        return Path.of(file) + (otherFile == null ? "" : " -> " + Path.of(otherFile)) + ": " + reason;
    }
}
