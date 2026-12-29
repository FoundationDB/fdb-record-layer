/*
 * FrlIrParser.g4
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

parser grammar FrlIrParser;

options { tokenVocab=FrlIrLexer; }

//
// Line breaks
//
// The lexer turns every line break into an NL token. Between two statements a line break separates them, as a semicolon
// does (see `statements`). Within a statement a line break is whitespace wherever the statement cannot end yet, and the
// rules below allow NL* at exactly those places: a statement split across lines stays one statement. Where a statement
// could end, a line break ends it; rules for statements that can end in more than one place must therefore not allow NL*
// there. The one place within a construct where a line break is never allowed is before the `?` of a nullable type,
// which stays on the line of its type, as in Swift. Four places allow a line break although a statement could end
// before it, because what follows cannot start a statement, so the parser still tells the statements apart:
// - the parameters of a closure without parentheses, `{ x, y in }`, may break before a `,`, `->`, or `in`;
// - a dot call or a field access may start a line, so that a chain can put one call or access on each line (see
//   `postfix`);
// - the `->` of the result type of a function declaration may start a line, as in Swift (see `functionDeclaration`);
// - the `else` of an if may stand on the line after the `}` (see `conditional`).
// The opposite holds for the `(` of a call and for a trailing closure: both stay on the line of what they call, since
// after `let x = f` a line break ends the statement. On the next line, a parenthesized expression, a record
// constructor, an array constructor, or a closure is a statement of its own.
//
// A line break can follow a binary operator. A binary operator can also start a line, as in Swift: if a space or a tab
// follows it, the line continues the expression of the line before, as in `x` followed by a line `    - y`. The lexer
// folds the line break into such an operator, see `CONTINUED_PLUS` in FrlIrLexer. An operator that is attached to what
// follows it starts a statement of its own, as the negation `-y` does.
//

//
// Programs
//

// The entry point: a program is a sequence of statements, like the content of a block without the braces. Its first
// statement can name the package that the program belongs to (see `packageDeclaration`).
program
    : statements EOF
    ;

//
// Types
//
// FRL-IR is strictly and statically typed. There is no type promotion, and the type system has no placeholder types
// such as unknown, null, or none. Nullability gives the only subtypes: a value of a type that is not nullable is also
// a value of the nullable version of the type. So `int` is a subtype of `int?`. The rule applies at every depth: in the
// element type of an array or a stream, in the types of the fields of a record, and in the result type of a function
// type. For the parameters of a function type, the rule is reversed: `(int?) -> int` is a subtype of `(int) -> int?`.
// A meta type has no subtypes. The checker accepts a value of a subtype where a program expects a type, and nothing
// converts the value, because a value of a nullable type is a value of the type or null. `#nullable(x)` states the
// nullable type of a value where no context gives it, see `nullableConstructor`.
//

//
// A regular union type, `int | string`, has the types between the bars as its members, see `unionType`. A member is not
// nullable: the union states its nullability itself, `(int | string)?`, so `int? | string` is an error. In a function
// type, a bar binds tighter than the arrow: `(int) -> int | string` returns an `int | string`, and a member that is a
// function type needs parentheses, `((int) -> int) | string`. The token types `tag<…>` and `tags<…>` come before the
// value types, so that `tag<U, T>` is the token type and not a named type with two type arguments.
type
    : tagType
    | tagsType
    | valueType (BAR NL* valueType)*
    | streamType
    | metaType
    ;

// As in Swift, a type is written by its name alone if its values are never null, and with a trailing `?` if they can be:
// `record<int, string?>?` is a nullable record which, when it is not null, holds an int and a nullable string.
valueType
    : baseType QUESTION?
    ;

baseType
    : primitiveType
    | unionType
    | recordType
    | arrayType
    | vectorType
    | enumType
    | functionType
    | voidType
    | parenthesizedType
    | namedType
    ;

primitiveType
    : BOOLEAN    # booleanType
    | INT        # intType
    | BIGINT     # bigintType
    | HALF       # halfType
    | FLOAT      # floatType
    | DOUBLE     # doubleType
    | STRING     # stringType
    | BYTES      # bytesType
    | UUID       # uuidType
    | VERSION    # versionType
    ;

// Records are generic over any number of field types. A field may be named, and a named field may state its number in
// the stored record: `record<id(1): bigint, name: string?, int>`.
recordType
    : RECORD NL* recordTypeArguments
    ;

// The fields of a record type, between angle brackets. They are also the type arguments of `#record`, see
// `recordConstructor`.
recordTypeArguments
    : LT NL* (recordField (NL* COMMA NL* recordField)* NL*)? GT
    ;

recordField
    : (identifier (NL* LPAREN NL* INTEGER_LITERAL NL* RPAREN)? NL* COLON NL*)? type
    // the fields of a parameter pack, see `typeParameter`
    | REPEAT NL* EACH NL* pack=identifier
    ;

// A union type: a value of it is a value of one of its member types, with the tag of that member. A tagged union has an
// enum type as its discriminator, and each member has a value of that enum as its tag, written as an enum literal:
// `union<storeType> { .Restaurant: restaurantType, .Review: reviewType }`, where `storeType` is an enum such as
// `enum<Restaurant, Review>`. The tags are distinct, also in their numbers. Two tags can have the same member type. A
// regular union, `int | string`, has its member types as its tags, see `type`. The members are a set, so their order
// does not matter, and a union of one member stays a union. A member type is not nullable, void, a stream type, a meta
// type, or a token type, and a union that is a member of another union stays a member. A union is a subtype of another
// one as a record is: a tagged union with the same discriminator and the same tags, whose member types are subtypes of
// the member types of the same tags, and a regular union with the same member types. Union types are not Cascades
// types. After the result type of a function, the braces of a union come before the braces of the body:
// `func f() -> union<D> { .A: int } { … }`.
unionType
    : UNION NL* LT NL* type NL* GT NL* LBRACE NL* unionMember (NL* COMMA NL* unionMember)* NL* RBRACE
    ;

unionMember
    : DOT NL* nameAfterDot NL* COLON NL* type
    ;

// `tag<U, T>` is the type of a token for one member of the union `U`, whose member type is `T`, and `tags<U, S>` the type
// of a token for several members, whose sub-union is `S`. A function that takes a token learns the union and the member
// type from it: `typeFilter<U, T>(_ records: stream<U>, _ member: tag<U, T>) -> stream<T>`. A token type is never
// nullable.
tagType
    : TAG NL* LT NL* type NL* COMMA NL* type NL* GT
    ;

tagsType
    : TAGS NL* LT NL* type NL* COMMA NL* type NL* GT
    ;

// `[int]` is shorthand for `array<int>`, as in Swift.
arrayType
    : ARRAY NL* LT NL* type NL* GT            # genericArrayType
    | LBRACKET NL* type NL* RBRACKET          # shorthandArrayType
    ;

// The element type, then the number of dimensions: `vector<float, 3>`, `vector<double, 512>`, `vector<half, 10>`. The
// element type determines the precision of the vector.
vectorType
    : VECTOR NL* LT NL* vectorElementType NL* COMMA NL* INTEGER_LITERAL NL* GT
    ;

vectorElementType
    : HALF      # halfVectorElementType
    | FLOAT     # floatVectorElementType
    | DOUBLE    # doubleVectorElementType
    ;

// `enum<RED = 0, GREEN = 1>`: each value has a name and a number. A value can leave out its number, as in C and Java:
// it then has the number of the value before it plus 1, and the first value has 0. So `enum<RED, GREEN, BLUE>` is
// `enum<RED = 0, GREEN = 1, BLUE = 2>`, and `enum<A = -1, B, C>` is `enum<A = -1, B = 0, C = 1>`. The names of the
// values are distinct. Two values can have the same number, as aliases in protobuf with allow_alias, but only if their
// numbers are written: such values are one value, since comparisons and the stored form use the number. The numbers
// are part of how enum values are stored, also in continuations, which store the number of a value. So a new value
// goes at the end of an enum whose numbers are left out, or its values state their numbers: a value in the middle
// would change the numbers of the values after it.
enumType
    : ENUM NL* LT NL* enumValue (NL* COMMA NL* enumValue)* NL* GT
    ;

enumValue
    : identifier (NL* EQUAL NL* integer)?
    ;

// `function<int, string, bigint>` lists the parameter types followed by the result type; `(int, string) -> bigint`
// denotes the same type. As in Swift, `->` groups to the right, and a `?` after the result type belongs to the result:
// `(int) -> bigint?` returns a nullable bigint, while `((int) -> bigint)?` is a nullable function.
functionType
    : FUNCTION NL* LT NL* typeList NL* GT                        # genericFunctionType
    | LPAREN NL* (typeList NL*)? RPAREN NL* ARROW NL* type       # arrowFunctionType
    ;

typeList
    : type (NL* COMMA NL* type)*
    ;

// Parentheses only group: `(int)` is the same type as `int`.
parenthesizedType
    : LPAREN NL* type NL* RPAREN
    ;

// `void` is the result type of a function or a closure that produces no value, so it is a type only in that place:
// there is no parameter, field, element, or variable of type `void`, and no `void?`. `()` is another spelling of
// `void`, as in Swift.
voidType
    : VOID
    | LPAREN NL* RPAREN
    ;

// A type that has a name: a type parameter of an enclosing generic function, `T` in `func id<T>(x: T) -> T`, an extern
// type, `range` after `extern type range`, or a type alias, `row` after `typealias row = record<id: bigint>`, which
// stands for its type. FRL-IR declares the alias `stopReason` itself (see `yieldBreak`). A type that is a member of a
// module also has a qualified name: `scan.range` for the member `range` of the module `scan`, and
// `com.apple.scan.range` with the name of the package, see `moduleDeclaration`. Outside the module, only a
// qualified name names the member. The first part of a qualified name is a module or the first part of the name of
// the package, never a type: a type has no members, so a type of the same name does not hide the module. What a name
// stands for is decided after parsing: a name that is none of these in scope is not a type.
//
// A generic type alias takes one type argument for each of its type parameters, right after its name: `pair<int>`
// after `typealias pair<T> = record<first: T, second: T>`, and `Try.of<R>` for a member of a module. The name then
// stands for the type of the alias with the type arguments in place of the type parameters, see `typeAlias`. The
// other named types take no type arguments.
namedType
    : qualifiedName typeArguments?
    ;

// A stream of values, `stream<record<id: bigint>>`, is a relation. A relation is never null, so a stream type takes no
// trailing `?`.
streamType
    : STREAM NL* LT NL* type NL* GT
    ;

// `meta<T>` is the type of a type token, an opaque value that stands for the type `T`; `#meta<T>()` makes one (see
// `metaConstructor`). A token fixes the type parameter of the function it is passed to: for
// `scan<T>(_ name: string, shape: meta<T>) -> stream<T>`, the call `scan("restaurants", shape: #meta<restaurantType>())`
// returns a `stream<restaurantType>`. A token is never null, so a meta type takes no trailing `?`.
metaType
    : META NL* LT NL* type NL* GT
    ;

integer
    : MINUS? INTEGER_LITERAL
    ;

//
// Definitions
//
// Function definitions and closures are written as in Swift, and both implement their body as a block. A function
// definition states its result type after `->`, as a closure and a function type do. A function without a value states
// `-> void`. At the top level of a program, a function can leave out its result type, and the checker infers it, see
// `functionDefinition`. A function gives its value only with `return` (see `returnValue`), also if its body is a single
// expression. A closure keeps the rule of Swift: a body that is a single expression returns the value of that
// expression, and a trailing `;` does not change that.
//

// `func map<T, U>(xs: [T], f: (T) -> U) -> [U] { }`. A function at the top level of a program can leave out `-> type`.
// The checker then infers the result type from the values of the returns. The values with a type of their own decide:
// names, calls, field accesses, operations, and nullable conversions. The result type is their common type, which is
// nullable where one of them is nullable. A `null` makes the result type nullable. The other values, such as literals
// and constructors, take the result type as their context. If no value has a type of its own, the types of the other
// values without a context give the result type, as in a `let`. So `func one() { return 1 }` gives an `int`. With
// `x: bigint`, the returns `return x` and `return 0` give a `bigint`. An `int` and a `bigint` have no common type. A
// function without `-> type` must give a value with `return`, and a function without a value states `-> void`. A
// template at the top level of a program can leave out `-> type` too. The checker then infers the result type of each
// template instance, at the call that needs it. Such a call has an inference of its own: its arguments alone give the
// type arguments, and the context of the call cannot change them. So for a template `func first<T>(_ x: T) { … }`, the
// call `first(1)` gives `T = int`, also where the context needs a `bigint`, and `first<bigint>(1)` gives `T = bigint`.
// A variable of the statement around such a call needs a known type. A reference to such a template must be a call, and
// a template instance that needs its own result type is an error. A member of a module and a variant can leave out
// `-> type` as well. The checker checks the body of such a function in step 2 of its block, or before, at the first
// reference that needs the result type, see `moduleDeclaration`. Functions that need each other's result types are an
// error, as `isEven` and `isOdd` that call each other, unless one of them states its result type. Only a function in a
// block, also in a body, and an extern function always state their result type, also `-> void`. Unless the result type
// is `void`, the body returns a value of that type with `return` on every path. So `func one() -> int { return 1 }`
// checks, and `func one() -> int { 1 }` does not. A body of a `void` function needs no return at its end, and it
// discards the value of an expression statement. A function definition ends only with its block, so it may be split
// across lines anywhere before that. The function is in scope from the next statement on, so its body cannot call it,
// except in the block of a module, where each member can refer to each other member, see `moduleDeclaration`, and in
// the block of an overloaded function, where each variant can refer to each other variant. Such a recursion checks, but
// lowering cannot lower it before FRL-IR has real calls: lowering inlines each call of a function that FRL-IR defines,
// and it fails for a recursion and for calls nested deeper than the inlining depth of the options of the compiler,
// `maxInliningDepth`, 64 by default. A generic function whose body has a call that depends on its type parameters, as
// `eq(a, b)` with `a: T`, is a template: the checker checks the body again for each list of type arguments that a call
// binds, a template instance. A template instance whose check needs another one, which needs another one, and so on,
// fails after `maxInstantiationDepth` levels, 64 by default, as `func grow<T>(_ x: T) -> int { return grow([x]) }`
// would without end. Only the top level of a program and a module can declare a template, so a function in a block can
// be generic only if it is not a template. As in Swift, one scope can declare several functions of a name if the labels
// of their parameters differ, `f(x:)` and `f(y:)`, see `functionLabels`; a variable and a function cannot have the same
// name in one scope.
functionDefinition
    : (annotation NL*)* functionSignature (NL* ARROW NL* type)? NL* block
    ;

// `extern func lookup(key: bigint) -> string?` declares a function that the runtime provides, like an external function
// in MLIR: it has a signature and no body. It states its result type, also `-> void`, because the checker cannot infer
// it without a body. A declaration can end after its `)`, but the `->` of its result type may still start the next
// line, as in Swift, because no statement starts with `->`.
functionDeclaration
    : (annotation NL*)* EXTERN NL* functionSignature (NL* ARROW NL* type)?
    ;

// What a function definition and a function declaration have in common: the name, the type parameters, and the
// parameters. The result type is not part of it, so that the error for a definition such as
// `func f(): int { return 1 }` still lists `->` among the expected tokens.
functionSignature
    : FUNC NL* declarationName NL* (typeParameters NL*)? LPAREN NL*
        (parameter (NL* COMMA NL* parameter)* NL*)? RPAREN
    ;

// `overloaded func add<A, B>(a: A, b: B) { variant <int, int> -> int { … } }` declares an overloaded function with
// its variants: a name with variants, each of which is a function of its own for its type arguments, see `variant`.
// The declaration states the type parameters and the parameters of all variants, with their labels. It has no result
// type, because each variant has its own. Its block holds all variants of the function, at least one. The block is
// complete at its closing brace: each variant can refer to each other variant of the block, and each call after the
// block can choose each of them. A variant of a member of a module is a member of the same module. Only the top level
// of a program and a module can declare an overloaded function, so the block of a statement declares none. The `@infix`
// or `@prefix` annotation of a symbolic operator belongs to the declaration, not to a variant.
//
// A call of the function, `add(a: x, b: y)`, calls a variant that its arguments and its context fit: the type of each
// argument must be a subtype of the type of its parameter in the variant, and the result type of the variant must be a
// subtype of the type that the context requires, unless a variant of the function does not state its result type, see
// `variant`. A literal fits every variant whose parameter type it can have. If more than one variant fits at the end of
// the statement, the inference compares the solutions of the whole statement, as Swift does. It takes the solutions
// with the fewest literals whose kind is not their default kind, such as int for an integer literal and double for a
// floating-point literal. So with the variants `add<int, int>` and `add<bigint, bigint>`, `1 + 2` calls the first one,
// and in `explode([1, 4, 2]).filter { x in x < 3 }` the elements are ints. A literal of its default kind can be
// nullable: with the variant `add<bigint, int?>`, `1` in `b + 1` is an `int?`. Of these solutions, the inference takes
// the ones with the fewest nullability differences in the statement, see Expressions. So with `x: int` and `y: int?`,
// `x < x` calls `lt<int, int>`, and `x < y` calls `lt<int?, int?>`. If variants tie, the inference takes the one that
// is nullable only where each other one is nullable too: with `c: boolean`, `let b: boolean? = !c` calls
// `not<boolean>`, although `not<boolean?>` gives one nullability difference too. If no variant of the tie is of this
// kind, the call fails. That is the case for the variants `m<int?, int>` and `m<int, int?>` in `m(x, x)`, and for
// variants of different shapes. Type arguments then select a variant explicitly: `m<int?, int>(x, x)`. A reference to
// the function without a call, as in `fold(xs, add)`, selects a variant in the same way, from the type that its context
// requires. The search over the solutions of a statement stops after `maxVariantSearchNodes` steps of the options of
// the compiler, 1,024 by default; type arguments then select the variants.
overloadedFunctionDeclaration
    : (annotation NL*)* OVERLOADED NL* functionSignature NL* LBRACE separators? variant (separators variant)*
        separators? RBRACE
    ;

// `variant <bigint, bigint> -> bigint { … }` in the block of `add` defines a variant of `add`, and
// `extern variant <int, int> -> int` declares a variant that the runtime provides. The type arguments are the key of
// the variant: one type for each type parameter of the overloaded function. The key is concrete, without type
// parameters, unless the variant has type parameters of its own, see below. No two variants of a function have the
// same key. The parameters of the variant are those of the overloaded function with the key in place of the type
// parameters, with the same names and labels: in the block of `overloaded func add<A, B>(a: A, b: B)`, the variant
// `<int, bigint>` has the parameters `a: int, b: bigint`. So a parameter that has no type parameter in its type is the
// same in every variant. A variant adds its result type, also `-> void`, and its implementation, which gives its value
// with `return`, as the body of a function does. A variant with a body can leave out its result type. A call of the
// overloaded function then has an inference of its own, so the key and the arguments alone choose its variant, without
// a context. If the call needs the result type of the chosen variant before step 2 of the block reaches it, the checker
// checks that body first. A pattern variant that is a template gets a result type for each template instance, as a
// template does. Because the key identifies a variant, a type parameter that no parameter uses lets the result type
// tell variants apart: in the block of `overloaded func convert<A, R>(x: A)`, the variants `<int, double>` and
// `<int, float>` take the same argument, and the context selects one of them. A type parameter that occurs as `A?` in
// the parameters of the overloaded function cannot have a nullable type in the key, see `typeArguments`: in the block
// of `overloaded func pick<A>(_ v: A?)`, the key `<int?>` would make `v` nullable twice.
//
// A variant can have type parameters of its own, after the keyword: `variant<T> <[T], [T]> -> ordering { … }`. Its
// key is then a pattern, which contains these type parameters and no others, and each of them must occur in it. A call
// fits the key if the type parameters can stand for types that make the key the type arguments of the call; a type
// parameter can stand for a nullable type too, as in a generic function. So the key `<[T], [T]>` fits a call with two
// arrays of the same element type, and a call with two `[string?]` arrays binds `T` to `string?`. The variant is a
// generic function: a call of it has the types that its type parameters stand for as its type arguments. A body with a
// call that depends on the type parameters makes the variant a template, as it makes a generic function one: the
// checker checks the body again for each list of types that a call binds. No list of type arguments can fit the keys
// of two variants of one function: `<[T]>` cannot be next to `<[int]>`, but it can be next to `<[T]?>` and to `<int>`.
variant
    : (annotation NL*)* VARIANT NL* (typeParameters NL*)? typeArguments (NL* ARROW NL* type)? NL* block
        # variantDefinition
    | (annotation NL*)* EXTERN NL* VARIANT NL* (typeParameters NL*)? typeArguments (NL* ARROW NL* type)?
        # variantDeclaration
    ;

// `extern type range` declares a type that the runtime provides, for the values that extern functions take and return.
// An extern type is a plain name without type parameters, and it can be used wherever a type can, also as `range?`.
typeDeclaration
    : (annotation NL*)* EXTERN NL* TYPE NL* declarationName
    ;

// `typealias row = record<id: bigint, name: string?>` names a type, as in Swift. The alias is not a type of its own: it
// stands for its type wherever a type can be, so a value of type `row` is a value of the record type, and `row?` is the
// record type made nullable. As with `(int?)?`, a type cannot be made nullable twice, so `row?` is an error if the type
// is nullable already, and so it is if the type is a stream type. An alias is in scope from the next statement on, so
// its type cannot refer to it. Extern types and type aliases share their names in a scope.
//
// As in Swift, an alias can have type parameters: `typealias pair<T> = record<first: T, second: T>`. They are types in
// the type of the alias, and each must occur there. A use of the alias gives a type argument for each type parameter,
// `pair<int>`, see `namedType`, and it stands for the type with the type arguments in place of the type parameters, so
// `pair<int>` is `record<first: int, second: int>`. A use without the type arguments is an error, because FRL-IR does
// not infer the type arguments of a type. A type argument cannot be nullable where its type parameter occurs as `T?`,
// as for a generic function, see `typeArguments`: after `typealias maybe<T> = record<value: T?>`, `maybe<int?>` is an
// error. The type parameters of an alias in a generic function must not have the names of the type parameters of the
// function.
typeAlias
    : TYPEALIAS NL* declarationName NL* (typeParameters NL*)? EQUAL NL* type
    ;

// `package com.apple.abc` names the package that a program belongs to. It can only be the first statement of a program,
// so a program belongs to one package at most, together with everything that the program declares. Annotations on the
// package say where the package lives outside FRL-IR, e.g. `@java("com.apple.foundationdb.record.ir") package abc`,
// so that an extern type or function needs an annotation of its own only where it lives elsewhere.
packageDeclaration
    : (annotation NL*)* PACKAGE NL* qualifiedName
    ;

// A name of one or more parts with a dot between two parts, `com.apple.abc`. A part is a name, so it may be any text
// between backticks, as in ``com.`scan-module` ``. A part after a dot can also be a keyword, see `nameAfterDot`, so
// `com.apple.foundationdb.record` is a qualified name. A line break cannot be part of a qualified name.
qualifiedName
    : identifier (DOT nameAfterDot)*
    ;

// `module scan { extern type range; extern func scan(…) -> stream<int> }` declares the module `scan`: a name for a
// group of declarations and definitions of types and functions, its members, as a class is in Java. The name of a
// member has the name of the module as a part. In `package com.apple`, the member `range` of `scan` is
// `com.apple.scan.range`, and in the program that declares or imports `scan` also `scan.range`. A module is the one
// declaration that other files of a library can import, see `importDeclaration`. In the block, a member has its simple
// name: it is in scope by that name in each member of the block, also in a member before it. The checker first declares
// the members: the extern types and the type aliases, and then the signatures of the functions and the variants, with
// their symbolic operators. Then it checks the bodies in the order of the text. A function that does not state its
// result type gets its check earlier, at the first reference that needs its result type, and step 2 then keeps that
// definition. A type alias reads its type when a use first needs it, and a type alias that needs itself, also through
// other aliases, is an error. Outside of the block, a member has its qualified name, in a type (see `namedType`) and in
// an expression (see `postfix`). The block can also refer to the declarations of the program before it. A block
// contains only declarations and definitions of types and functions: no let, no expression, and no other statement.
//
// A module is a statement of a program, so it cannot be in a module, a function, or a block. A program declares a
// module once, and in a library, only one file declares it. At the top level of a file, a module and a type, a
// function, or a variable cannot have the same name, so that a name there has one meaning. In a function, and in a
// module, a declaration can have the name of a module. Without a block, `module scan` declares a module without
// members, also with annotations: `@java(class: "com.apple.foundationdb.record.ir.Scans") module scan`. A declaration
// has a simple name, see `declarationName`, so the block holds all members of the module, and no statement after the
// block adds one. The `{` stays on the line of the name, because `module scan` alone is a complete statement.
moduleDeclaration
    : (annotation NL*)* MODULE NL* identifier (LBRACE statements RBRACE)?
    ;

// The name of a declaration or a definition of a type or a function: a simple name, also at the top level of a
// program. A member of a module is declared in the block of the module, `module scan { extern func foo() }`, and not
// by a qualified name, `extern func scan.foo()`. So the block holds all members of the module, and each member and
// each template instance of a template of the module can refer to the same members: a member that a later statement
// added could hide a declaration of the program for a template instance, but not for the members that the checker
// checks at the block. The package of a member is the package of the program. The rule accepts a qualified name, so
// that the error can say why the name is wrong.
declarationName
    : qualifiedName
    ;

// `import com.apple.scan.range` makes the members of the module `scan` that have the name `range` available by their
// simple name: the type `range` and the function `range`, where the module has them, and the symbolic operators of the
// function. `import com.apple.scan.*` does so for every member of the module. `import com.apple.scan` names the
// module itself: a module of another file is then available by its name, `scan.range`, and for a module that the
// program declares, the import changes nothing. As in Kotlin, the keyword `as` gives what an import names another name:
// `import com.apple.scan.range as interval`, or `import com.apple.scan as s`, after which `s.range` names a member of
// `scan`. The symbolic operators keep their symbols, and an import of every member cannot rename. Each import also
// makes the module available by its fully qualified name, `com.apple.scan.range`, which a program can use only for a
// module that it declares or imports.
//
// The name of an import is fully qualified: the name of the package of the module, if it has one, then the name of the
// module, and then the name of a member or `*`. The module is a module that the program declares before the import, or,
// in a library, a module of another file. Nothing of another file is available without an import, also in the same
// package, and the declarations of a file outside of its modules are available only in the file. A library checks a
// file after the files whose modules it imports, so the imports of the files cannot form a cycle. A library does not
// let a module and a package have the same name, so the modules decide what the name of an import names: the module of
// the whole name, or else a member of the module of the name without its last part. An import is a statement of a
// program, so it cannot be in a module, a function, or a block. It is in effect from the next statement on, so the
// blocks of modules after it can refer to what it imports. An imported name is a name of the top level: it cannot be
// the name of a declaration of the top level, of another import, or of a module. Functions are the exception, as in a
// scope: an import of a name imports all functions of the name, and the checker adds them to the functions of that name
// at the top level, as long as no two of them have the same labels, see `functionLabels`. Only a fully qualified name
// names a module by its own name, so `com.apple.s.range` does not name the member. `as` gives another name to resolve a
// clash, but two imports of the same symbolic operator always clash. The name of an import cannot contain a line break,
// and `as` stays on the line of the name.
importDeclaration
    : IMPORT NL* qualifiedName (DOT STAR)? (AS NL* alias=identifier)?
    ;

// `@java(class: "com.apple.foundationdb.record.TupleRange")` says how a declaration lives outside FRL-IR. FRL-IR keeps
// an annotation as written, a name and string arguments that may be labeled: what an annotation means is up to the
// target that binds the declaration, so a new target needs no new syntax. The only annotations that FRL-IR reads itself
// are `@infix("+")` and `@prefix("-")`, which make a function the function of a symbolic operator, see `expression`:
// `@infix` names a binary operator, and `@prefix` a prefix operator. They can be on a function that is not a variant,
// also on an overloaded or a generic one, and the function must have one parameter for each operand: two for
// `@infix`, and one for `@prefix`. An annotation can stand on a line of its own before what it annotates, and the `(`
// stays on the line of the name, as for a call.
annotation
    : AT identifier (LPAREN NL* (annotationArgument (NL* COMMA NL* annotationArgument)* NL*)? RPAREN)?
    ;

annotationArgument
    : (identifier NL* COLON NL*)? STRING_LITERAL
    ;

// The type parameters of a generic function or a generic type alias, `<T, U>`. Within the function, and within the
// functions nested in it, a type parameter is a type: `T`, `[T]`, `T?`. The type parameters of an alias are types in
// the type of the alias only.
typeParameters
    : LT NL* typeParameter (NL* COMMA NL* typeParameter)* NL* GT
    ;

// A type parameter, or a parameter pack, `each F`, as in Swift. A pack stands for the fields of a record that is not
// nullable: a list of fields, each with its name, its field number, and its type, any of which the record can lack. It
// is a type only where it is expanded, as in `record<repeat each F>`, and the fields of the pack are the fields there.
// A generic function, a variant, and an extern function can have packs, a type alias cannot. Each pack must occur in a
// parameter, or in the key of a variant, in a record of which its expansion is the only field, `record<repeat each F>`
// or `record<repeat each F>?`, so that a call binds it to the fields of the record of its argument. Other records can
// expand it together with other fields and packs, as the result type in
// `func concat<each A, each B>(_ a: record<repeat each A>, _ b: record<repeat each B>) -> record<repeat each A,
// repeat each B>`. The fields of such a record must have distinct names and field numbers for each list of fields that
// the packs stand for. A function or a variant with a pack and a body is a template, whose body the checker checks
// again for each list of types that a call binds, see `packLoop` and `recordConstructorField`.
typeParameter
    : (pack=EACH NL*)? identifier
    ;

// The type arguments of a generic or an overloaded function, one type for each type parameter: in a variant,
// `variant <int, int> -> int { … }`, at a reference or a call, `id<bigint>(42)`, and at an operator,
// `a +<int, int> b`.
// A type argument cannot be nullable where its type parameter occurs as `T?` in the types of the function: for
// `func foo<T>(x: T?, y: T)`, `foo<int?>` is an error, since the type of `x` would be nullable twice, as `(int?)?`
// would be. This is the rule of a type alias, see `typeAlias`. It holds for the type arguments that a reference or a
// call writes, for those that the inference finds, as in `foo(null, y)` with `y: int?`, and for the key of a variant,
// see `variant`. A type parameter that occurs without the `?`, as in `id<T>(x: T)` or `[T]?`, can take a
// nullable type argument: `id<int?>`.
//
// A call that writes its type arguments fixes its function, and so the types of its parameters, before its arguments
// are inferred. Then the type of each argument must be a subtype of the type of its parameter, as in every call: with
// `x: int` and `y: int?`, `x <<int?, int?> y` passes `x` as it is. Without type arguments, a call of an overloaded
// function chooses its variant by the fewest nullability differences, see `overloadedFunctionDeclaration`: `x < y`
// calls `lt<int?, int?>`.
typeArguments
    : LT NL* type (NL* COMMA NL* type)* NL* GT
    ;

// A parameter of a function definition or a function declaration. As in Swift, a parameter has an argument label and a
// name: in `to x: int`, the label is `to`, and the name is `x`. A call writes the label before its argument,
// `f(to: 1)`, and the body uses the name. With one identifier, as in `x: int`, the label is the name. The label `_`
// means that the parameter has no label: after `_ x: int`, a call writes its argument alone, `f(1)`. A label in
// backticks is an ordinary label, also `_` in backticks.
parameter
    : (label=identifier NL*)? name=identifier NL* COLON NL* type
    ;

// `{ (x: int, y: int) -> bigint in x }`. A closure is an expression whose type is a function type, `(int, int) -> bigint`
// for this one. As in Swift, a closure may leave out the types of its parameters and its result type, `{ x, y in x }`,
// and without parameters its signature and `in` altogether, `{ 42 }`; the types it leaves out are inferred from where
// the closure is used, as in `apply({ x in x }, 1)`. A result type that neither the closure nor its context states
// comes from the body: the type of the single expression of the body, or the type of the value of each return, must be
// a subtype of it, see Expressions. It is `void` if the body returns no value. A closure has no type parameters of its
// own. The name `_` is an ordinary name.
closure
    : LBRACE (NL* closureSignature NL* IN)? statements RBRACE
    ;

closureSignature
    : closureParameterClause (NL* ARROW NL* type)?
    ;

closureParameterClause
    : LPAREN NL* (closureParameter (NL* COMMA NL* closureParameter)* NL*)? RPAREN    # parenthesizedClosureParameters
    | identifier (NL* COMMA NL* identifier)*                                        # bareClosureParameters
    ;

closureParameter
    : identifier (NL* COLON NL* type)?
    ;

//
// Statements
//

block
    : LBRACE statements RBRACE
    ;

// Statements are separated by a line break or a semicolon, so a semicolon is needed only between statements on the same
// line. A statement needs no semicolon after it, and blank lines and repeated semicolons are allowed.
statements
    : separators? (statement (separators statement)* separators?)?
    ;

separators
    : (SEMI | NL)+
    ;

// An expression is a statement too: `f(1)` on its own calls `f`, and as the only statement of a body it is the value of
// the body. No statement can follow a statement that does not complete normally: a return, a yield break, a continue, a
// break,
// an if with an else whose blocks both do not complete normally, or a consume whose end case does not. Such a statement
// would never run.
statement
    : functionDefinition               # functionDefinitionStatement
    | functionDeclaration              # functionDeclarationStatement
    | overloadedFunctionDeclaration    # overloadedFunctionStatement
    | typeDeclaration                  # typeDeclarationStatement
    | typeAlias                        # typeAliasStatement
    | packageDeclaration               # packageStatement
    | moduleDeclaration              # moduleStatement
    | importDeclaration                # importStatement
    | letDeclaration                   # letStatement
    | varDeclaration                   # varStatement
    | assignment                       # assignmentStatement
    | yieldValue                       # yieldStatement
    | yieldBreak                       # yieldBreakStatement
    | returnValue                      # returnStatement
    | continueValue                    # continueStatement
    | BREAK                            # breakStatement
    | conditional                      # ifStatement
    | packLoop                         # packLoopStatement
    | forLoop                          # forStatement
    | whileLoop                        # whileStatement
    | enumSwitch                       # switchStatement
    | consumeLoop                      # consumeStatement
    | expression                       # expressionStatement
    ;

// `let x = f(1)` names the value of an expression; the type of the variable is the type of the expression. A type after
// the name, `let x: int? = f(1)`, is the type of the variable, and the value must be of that type or of a subtype of
// it: with `f(_ v: int) -> int`, the variable is an `int?`. A stated type is also how a literal or a generic function
// gets a type other than the one it would get on its own, as in `let x: bigint = 42`. The variable is in scope from the
// next statement on.
letDeclaration
    : LET NL* identifier (NL* COLON NL* type)? NL* EQUAL NL* expression
    ;

// `var x = f(1)` declares a variable with an initial value, as `let` does, but the variable can get a new value with an
// assignment. The type of the variable is the type that the text states, as in `var x: int? = null`, or else the type
// of the expression. A var has two rules:
// - A closure, a stream block, or a function cannot use a var of the body around it, as a lambda in Java cannot use a
//   variable that changes. A closure copies the values that it uses when the program creates it, so a copy of a var
//   would not change with the var.
// - The type of a var is not a function type or a stream type, and it holds none. A continuation of a stream block
//   holds the value of each var, so a resume does not compute it again.
varDeclaration
    : VAR NL* identifier (NL* COLON NL* type)? NL* EQUAL NL* expression
    ;

// `x = f(1)` gives the var `x` a new value. The value is of the type of the variable or of a subtype of it, which is its
// context. The variable is a var of the same body. An assignment is a statement, not an expression, so it has no value.
assignment
    : identifier EQUAL NL* expression
    ;

// `yield x` adds `x` to the stream of the stream block it is in, as `yield return` does in C#: the block stops there
// until the next element of the stream is asked for. A yield belongs to the innermost stream block around it, and it
// must be a statement of that block itself, or of the blocks of its if, for, and consume statements, not of a function
// or a closure in the block, which can be called when the block is not running; that is the rule of C#, where a lambda
// cannot yield either.
yieldValue
    : YIELD NL* expression
    ;

// `yield break` ends the stream of the stream block it is in, as in C#: it leaves the body of the stream block, as
// `break` leaves a loop in Java, and the stream has no more elements, as when the body runs to its end. The end of a
// stream is thus a matter of control flow rather than a reason. `yield break r` stops the stream instead, for the
// reason `r`, which the `.stopped` case of a consume binds: the consumer of the stream gets the stop and can resume the
// stream from its continuation. The reason is of type `stopReason`, an alias that FRL-IR declares for the enum of the
// reasons why a cursor of the record layer stops before its end, its `NoNextReason`s other than `SOURCE_EXHAUSTED`:
// `enum<RETURN_LIMIT_REACHED = 1, TIME_LIMIT_REACHED = 2, SCAN_LIMIT_REACHED = 3, BYTE_LIMIT_REACHED = 4>`. A yield
// break can be where a yield can be. It can end its statement, so the reason stays on its line.
yieldBreak
    : YIELD NL* BREAK expression?
    ;

// `return x` leaves the function or the closure that it is in, with the value `x`, and `return` leaves one whose result
// type is `void`. The value has the result type, which is its context, as for the single expression of the body of a
// closure. A return in a closure leaves the closure, not the function around it, as in Swift. A return is in a function
// or a closure: not at the top level of a program, and not in a stream block, which `yield break` ends, as in C#. A
// function or a closure in a stream block can return. A return can end its statement, so its value stays on its line.
returnValue
    : RETURN expression?
    ;

// `continue x` ends the value case of a consume that has a state, and `x` is the state for the next element, see
// `consumeLoop`. The value has the type of the state, which is its context. A continue with a value belongs to the
// innermost consume around it, and it can be in the blocks of an if or a switch in its value case, but not in a for loop
// or a while loop, which have no state, and not in a function, a closure, or a stream block, which can run when the loop
// is not running. The end case and the stopped case have no continue, since the loop ends there. A continue ends its
// statement, so its value stays on its line.
//
// `continue` without a value, and `break`, belong to the innermost loop around them, as in Swift: a while loop, a for
// loop, or the value case of a consume. They can be in the blocks of an if or a switch in the loop, but not in a
// function, a closure, or a stream block in it. `continue` ends the current run of the body: a while loop then
// evaluates its condition again, a for loop takes the next element, and a consume pulls the next element of its
// stream. The value case of a consume with a state needs the next state, so a continue there has a value. `break`
// leaves the loop; a consume then closes its stream and does not run its end case. The end case and the stopped case
// of a consume have neither.
continueValue
    : CONTINUE expression?
    ;

// `if c { } else { }` runs its first block if the boolean `c` is true, and the block after `else`, if there is one,
// otherwise; `else if` adds another if. An if is a statement, not an expression, so it has no value. `else` cannot
// start a statement, so it may stand on the line after the `}`. The statements of the blocks are typed as the
// statements around the if are: in a function body or a program one by one, and in a closure or a stream block
// together with the statement that the closure or the stream block is in.
//
// `if let x = e { } else { }` is an optional binding, as in Swift: the value of `e` has a nullable type, and if it is
// not null, the first block runs with `x` as that value, of the type without the nullability. Else the block after
// `else` runs, which does not see `x`. So `if let g = group { g.key }` can access a field of a nullable record, which a
// field access cannot do directly. The type of `e` is its own: a name, a call, a field access, an operation, or a
// `#nullable`. A literal or a constructor takes its type from its context, so `if let x = 5` is an error.
conditional
    : IF NL* (LET NL* binding=identifier NL* EQUAL NL*)? conditionExpression NL* thenBlock=block
        (NL* ELSE NL* (elseBlock=block | elseIf=conditional))?
    ;

// `for x in xs { }` runs its block for each element `x` of the array `xs`, in order. A stream is consumed with consume
// instead, which deals with the ways in which a stream can end. The statements of the block are typed as those of the
// blocks of an if.
forLoop
    : FOR NL* identifier NL* IN NL* conditionExpression NL* block
    ;

// `while c { }` runs its block as long as the boolean `c` is true. The loop evaluates `c` before each run of the block,
// so a var that the block assigns can end the loop. The statements of the block are typed as those of the blocks of an
// if.
whileLoop
    : WHILE NL* conditionExpression NL* block
    ;

// `for x in repeat each a { }` runs its block once for each field of the record `a`, in order, with `x` as the value of
// the field, as a loop over a pack in Swift. `for (x, y) in repeat (each a, each b) { }` runs it once for each pair of
// fields at the same position of `a` and `b`, which must have the same number of fields. A cross product needs nested
// loops. The type of `x` can differ from field to field, so the checker checks the block once for each field: the loop
// is unrolled into one block statement for each field, which runs once, in order, in a scope of its own. In a
// template, the records have the fields of packs, which a template instance knows. Outside of a template, each record
// must have a known record type. The block cannot contain a break or a continue of the loop, but it can return.
packLoop
    : FOR NL* (variables+=identifier | LPAREN NL* variables+=identifier (NL* COMMA NL* variables+=identifier)+ NL* RPAREN)
        NL* IN NL* REPEAT NL*
        (EACH NL* values+=identifier | LPAREN NL* EACH NL* values+=identifier (NL* COMMA NL* EACH NL* values+=identifier)+
            NL* RPAREN)
        NL* block
    ;

// `consume s { case .value(x): … case .end: … case .stopped(r): … }` pulls the elements of the stream `s` in a loop,
// one case for each answer of `s`:
// - `.value(x)` runs for every element `x`, and then the loop pulls the next element;
// - `.end` runs once `s` has no more elements, and then the loop is left;
// - `.stopped(r)` runs if `s` stops before its end, for the reason `r`.
// A consume must have a `.value` and a `.stopped` case. Without an `.end` case, the loop is left at the end of `s`. The
// statements of the `.stopped` case end with a `yield break` on every path, because the reason has to be communicated
// outward: `yield break r` stops the stream block around the consume, and `yield break` ends its stream. A stop is not
// the end: `s` can be resumed from its continuation, which is part of the continuation of the stream block. A resume
// continues after the `yield break`, and the loop then pulls the next answer of `s`, as after `.value`. A consume can
// therefore be only where a yield can be. A case does not fall through to the next one, and the statements of a
// `.value` or an `.end` case may be empty.
//
// `consume s with total: bigint = 0 { … }` gives the loop a state: a variable that is visible in every case, which
// has the given value before the first element. A type after the name must be the type of the value, as for `let`, and
// it is how `null` gets a type: `with group: record<key: int, count: bigint>? = null`. On every path, the value case
// ends with `continue x`, which makes `x` the state for the next element, or with a yield break. In the end case and
// the stopped case, the state has its last value. A var before the consume can also keep a value from one element to
// the next. A continuation of the stream block includes the state, as the continuation of an AggregateCursor includes
// the partial aggregate of its group.
//
// A continuation of a position in `.value(x)` holds `x`. A resume finishes the case with that `x`, and then the loop
// pulls the element after it. `guarded consume s { … }` first reads the element at the old position of `s` again and
// compares it with `x`. If the element changed, or if it is gone, the rest of the case runs without results: its
// yields give nothing, and its consumes see the end of their streams at once. The rest of the case still runs, so that
// the state for the next element follows from `x`. The outer consume of a flat map is guarded, so that the inner
// results of an outer element that changed are dropped, as FlatMapPipelinedCursor does with a check function.
consumeLoop
    : (GUARDED NL*)? CONSUME NL* conditionExpression (NL* consumeState)? NL* LBRACE NL* consumeCase+ RBRACE
    ;

consumeState
    : WITH NL* identifier (NL* COLON NL* type)? NL* EQUAL NL* conditionExpression
    ;

consumeCase
    : CASE NL* DOT kind=nameAfterDot (LPAREN NL* binding=identifier NL* RPAREN)? NL* COLON statements
    ;

// `switch c { case .RED, .GREEN: … case .BLUE: … default: … }` runs the statements of the case that names the value
// of `c`, which is an enum value that is not nullable, or those after `default` if no case names it. The cases name
// every value of the enum, or a `default` comes last; a `default` after cases that name every value would never run,
// so it is an error. A case names each value at most once, and no value is named in two cases. As in a consume, a case
// does not fall through to the next one, and its statements may be empty. Like an if, a switch is a statement and has
// no value, and the statements of its cases are typed as the statements around the switch. The expression in front of
// the cases takes no trailing closure (see `conditionExpression`).
enumSwitch
    : SWITCH NL* conditionExpression NL* LBRACE NL* switchCase+ defaultCase? RBRACE
    ;

switchCase
    : CASE NL* DOT nameAfterDot (NL* COMMA NL* DOT nameAfterDot)* NL* COLON statements
    ;

defaultCase
    : DEFAULT NL* COLON statements
    ;

//
// Expressions
//
// Every expression has a type. As in Swift, a literal takes the type that its context requires: in `let x: bigint = 42`
// and in `f(42)` for `func f(x: bigint)`, `42` is a bigint. A literal without such a context has a default type: an
// integer literal is an int, a floating-point literal a double. The type arguments of a generic function are inferred
// in the same way. A literal, `null`, an enum value, a constructor, a closure, and a stream block get the type of
// their context. Every other expression has a type of its own, which must be a subtype of the type of its context, see
// Types: an argument of type int is a valid argument for a parameter of type int?. There is no promotion: an argument
// of type int is not a valid argument for a parameter of type bigint.
//
// The inference can have a choice whether a part of a type is nullable. Then it chooses as Swift does. A nullability
// difference is a part of a type that is not nullable in the type of a value and nullable in the expected type. The
// inference chooses the types with the fewest nullability differences. On a tie, it chooses the types with the fewest
// nullable parts. Examples with `k: int`, `j: int?`, and `func f(_ a: int?) -> string`:
// - `[k, k]` is an `[int]`, without a nullability difference. `[k, j]` is an `[int?]`, with one nullability
//   difference, for `k`.
// - The parameter `x` of `{ x in f(x) }` is an `int?`, without a nullability difference. An `int` would give one.
// - In `apply({ v in f(v) }, k)` with `apply<T, U>(_ fn: (T) -> U, _ v: T) -> U`, `T` is an `int`. An `int` gives one
//   nullability difference, for `v`, and an `int?` gives one, for `k`. On this tie, the inference chooses the type that
//   is not nullable.
// The same rule chooses the variants of overloaded functions, see `overloadedFunctionDeclaration`.
//
// A symbolic operator is a shorter way to write a call: `a + b` calls the function that an `@infix("+")` annotation
// in scope gives to `+`, with the arguments `a` and `b` in this order and without labels. The operators bind as in
// Swift, from the strongest to the weakest:
// 1. the prefix operators `-` and `!`;
// 2. `*`, `/`, and `%`;
// 3. `+` and `-`;
// 4. the comparisons `<`, `<=`, `>`, `>=`, `==`, and `!=`.
// The operators of a level apply from left to right, so `a - b - c` is `(a - b) - c`. The comparisons do not chain:
// `a < b < c` is an error. A postfix binds more strongly than an operator, so `-x.f()` is `-(x.f())`. An operator can
// take type arguments, `a +<int, bigint> b`, which select a variant if its function is overloaded, see
// `overloadedFunctionDeclaration`.
//

// The alternatives are in the order of their precedence, from the strongest to the weakest. ANTLR reads a rule that
// refers to itself on the left in this way, and it applies the binary operators from left to right. So the parse tree
// has a node only for each operator that the text has: `42` is one `postfixExpression`, and `40 + 2` is one
// `additiveExpression` with two of them as its operands. ANTLR has no option for operators that do not chain, so it
// reads `a < b < c` as `(a < b) < c`, and the visitor rejects a comparison whose operand is a comparison. The sign of
// a literal belongs to the literal, so `-1` is the literal, not the prefix operator applied to `1`: when two
// alternatives match, the first one wins.
expression
    : primaryExpression postfix*                          # postfixExpression
    | prefixOperator expression                           # prefixExpression
    | expression multiplicativeOperator NL* expression    # multiplicativeExpression
    | expression additiveOperator NL* expression          # additiveExpression
    | expression AS NL* type                              # asExpression
    | expression BY NL* narrowingTarget                   # byExpression
    | expression comparisonOperator NL* expression        # comparisonExpression
    ;

// The target of a narrowing with `by`: a tag of a tagged union, `.Restaurant`, or an expression whose value is a token,
// `members`. A tag comes first, so `.Restaurant` is a tag and not an enum literal.
narrowingTarget
    : DOT nameAfterDot                                    # tagNarrowingTarget
    | primaryExpression postfix*                          # tokenNarrowingTarget
    ;

comparisonOperator
    : symbol=(LT | LE | GT | GE | EQUAL_EQUAL | BANG_EQUAL) typeArguments?
    ;

additiveOperator
    : symbol=(PLUS | MINUS) typeArguments?
    ;

multiplicativeOperator
    : symbol=(STAR | SLASH | PERCENT) typeArguments?
    ;

prefixOperator
    : symbol=(MINUS | BANG) typeArguments?
    ;

// A name is a variable, a parameter, or a function. The name of a generic or an overloaded function can take type
// arguments, `id<bigint>`. As in C# and Swift, `<` after a name starts type arguments if the text that follows can be
// type arguments, so `f(a < b, c > (d))` passes one argument, `a<b, c>(d)`, not two comparisons. A name followed by a
// field access or a dot call can also start a qualified name of a function of a module, `scan.f(1)`, see
// `postfix`. A module alone is not a value.
//
// Parentheses group an expression, `(a + b) * c`, and nothing else: `(e)` has the type of `e`, and the context of
// `(e)` is the context of `e`. So the postfixes and the operators around it apply to the value of `e`, as in
// `(x.f)(1)`, which calls a field of a function type. Parentheses are transparent for labels too: `(f)(x: 1)` needs the
// label of `f`, as in Swift. A name in parentheses is a value, though, so it names one function: `(f)` needs a name of
// one function, see `functionLabels`. A line break may follow the `(` and precede the `)`. Within the parentheses, the
// line breaks follow the rules of other expressions, so `(a` followed by a line `    - b)` is a subtraction, and a
// condition in parentheses can take a trailing closure, `if (xs.contains { x in x == 1 }) { }`. Parentheses around
// more than one expression, or around one expression with a label, construct a record, see `recordConstructor`. `()`
// is not an expression. Brackets construct an array, see `arrayConstructor`. `each x` is the current field of the
// record `x` in an expansion of a record constructor, see `recordConstructorField`, and an error elsewhere.
primaryExpression
    : literal                                # literalExpression
    | identifier typeArguments?              # nameExpression
    | closure                                # closureExpression
    | streamBlock                            # streamExpression
    | LPAREN NL* expression NL* RPAREN       # parenthesizedExpression
    | recordConstructor                      # recordExpression
    | arrayConstructor                       # arrayExpression
    | metaConstructor                        # metaExpression
    | nullableConstructor                    # nullableExpression
    | tagConstructor                         # tagExpression
    | tagsConstructor                        # tagsExpression
    | unionConstructor                       # unionExpression
    | EACH NL* identifier                    # packElementExpression
    ;

// `stream { yield 1; yield 2 }` is a stream block, an expression of type `stream<T>` whose elements are the values that
// its yields add, in order. Its block runs as the stream is consumed, from one yield to the next, while the code around
// the stream block runs when it is reached: in `func f() -> stream<int> { let x = g(); return stream { yield x } }`,
// `g()` is called when `f` is. The element type `T` is the one that the context requires, such as the result type of
// `f`. Otherwise, the type of each yielded value must be a subtype of the element type, see Expressions: with `x: int`
// and `y: int?`, `stream { yield x; yield y }` is a `stream<int?>`. The block can use the names of the enclosing
// scopes, as a closure can, and it has no value: a single expression in it is a statement. `stream` is not an
// expression without its block, so the `{` may follow on the next line.
streamBlock
    : STREAM NL* block
    ;

// `(id: 1, name: "a")` constructs a record of the type `record<id: int, name: string>`. The fields have the values in
// the parentheses, in order, and the label before a value is the name of its field. A field can have no name, as in
// `(1, "a")` and `(id: 1, "a")`, and the names of a record are distinct. The label `_` needs backticks, because Swift
// reads `(_: 1, 2)` as a tuple without labels. In this short form, a record of one field needs a label, `(id: 1)`,
// because `(1)` is a parenthesized expression, and `(1,)` is not an expression. `()` is not a record either: as a
// type, `()` is `void`, which has no values. The short form states no field numbers.
//
// The long form, `#record(id: 1, name: "a")`, constructs the same record. The `#` marks a construct that FRL-IR
// provides, as in Swift: `#record` is not a function. The long form also writes the records that the short form cannot
// write: `#record(1)` has one field without a name, and `#record()` has no fields, so its type is `record<>`. It can
// take type arguments, which are the fields, written as in a record type. They can state field numbers:
// `#record<id(1): bigint, string>(id: 5, "a")` is a `record<id(1): bigint, string>`. With type arguments, the labels
// follow the rule of a call: a value has the name of its field as its label, and no label if its field has none. As in
// a call, no line break comes before the `<` or the `(`.
//
// The context of a record constructor comes first, as for a closure. It gives the values their types: in
// `let k: record<bigint, string?> = (10, null)`, `10` is a bigint and `null` is a nullable string. It can also make the
// record nullable, as it can make a literal nullable: the record in `let r: record<int, int>? = (1, 2)` is nullable,
// and without such a context a record is not. This holds for all forms, also with type arguments, because they state
// the fields but not the nullability. The field names must be those of the type that the context requires, so
// `(1, "a")` is not a `record<id: int, name: string>`. A value with a type of its own can be of a subtype of the type
// of its field: with `x: int`, the record in `let r: record<a: int?> = (a: x)` is a `record<a: int?>`. The line breaks
// are those of the arguments of a call.
recordConstructor
    : LPAREN NL* recordConstructorField (NL* COMMA NL* recordConstructorField)+ NL* RPAREN
    | LPAREN NL* label=identifier NL* COLON NL* expression NL* RPAREN
    | HASH_RECORD recordTypeArguments? LPAREN NL*
        (recordConstructorField (NL* COMMA NL* recordConstructorField)* NL*)? RPAREN
    ;

// A field of a record constructor is a value, with a label or without one, or an expansion, which adds fields:
// - `repeat each a` adds the fields of the record `a`, with their names and their field numbers, in order. In a
//   template, `#record(repeat each a, repeat each b)` concatenates the records of two packs.
// - `repeat each e`, where the expression `e` contains `each x`, has one copy of `e` for each field of the record `x`,
//   in order. In each copy, `each x` is the current field of `x`, see `primaryExpression`. A copy whose value is a
//   record that is not nullable adds the fields of that record, with their names and their field numbers. A copy with
//   another value adds one field, with the name of the current field of `x`. With `x = (a: 1, b: (c: 2, d: 3))` and a
//   `flatten` that gives an int as it is and a record as one flat record, `#record(repeat each flatten(each x))` is
//   `(a: 1, c: 2, d: 3)`.
// - `repeat each e`, where `e` does not contain `each`, adds the fields of the record that `e` computes, once, as in
//   `#record(repeat each pairOf(), c: 3)`. The value of `e` must be a record that is not nullable, whose fields are
//   known.
// - `repeat e` has the copies of `repeat each e`, but each copy adds its value as one field, with the name of the
//   current field of `x`, also if the value is a record. So `#record(repeat flatten(each x))` keeps the shape of `x`:
//   it is `(a: 1, b: (c: 2, d: 3))`. `e` must contain `each`.
//
// After `repeat each` comes the value whose fields the constructor adds. So a pattern of `repeat` that starts with the
// current field needs parentheses: `repeat (each x).name` gives the field `name` of each field of `x`, but
// `repeat each x.name` adds the fields of the record `x.name`. An expansion can name several records with `each`, as a
// pack loop can: `#record(repeat pair(each a, each b))` has one copy for each position, with the fields of `a` and `b`
// at that position. The records must have the same number of fields. A copy that adds one field gets the name of the
// field of the record that the expansion names first. In a template, the records can have the fields of packs, which
// a template instance knows. Outside of a template, each record must have a known record type that is not nullable.
//
// A record constructor with an expansion of an expression has a type of its own, which no context gives: the record of
// all its fields. Its other values are inferred without a context too. The names of all fields of a record must be
// distinct, and so must their field numbers. A record constructor with type arguments cannot have an expansion. Each
// value is computed once, also a record whose fields the constructor adds: in `#record(repeat each flatten(each x))`,
// each copy calls `flatten` once.
recordConstructorField
    : REPEAT NL* EACH NL* packValue=identifier
    | REPEAT NL* EACH NL* spliced=expression
    | REPEAT NL* mapped=expression
    | (label=identifier NL* COLON NL*)? expression
    ;

// `[1, 2, 3]` constructs an array, as in Swift: an array of the values of its elements, in order. Each element is of
// the element type of the array or of a subtype of it, so `[1, 2]` is an `[int]`, `[x, y]` with `x: int` and `y: int?`
// is an `[int?]`, and `[1, "a"]` is an error, because there is no promotion. As for a record constructor, the context
// comes first: it gives the elements their type, so in
// `let xs: [bigint] = [1, 2]` the elements are bigints, and a closure among the elements has the element type as its
// context. The context can also make the array nullable, as in `let xs: [int]? = [1, 2]`, and without such a context
// an array is not nullable. `[]` is the empty array, which needs a context for its element type:
// `let xs: [int] = []`. The line breaks are those of the arguments of a call, and the elements take no labels. A
// `[` cannot continue the line before, since an array has no postfix that starts with `[`: on the next line, an array
// constructor is a statement of its own.
arrayConstructor
    : LBRACKET NL* (expression (NL* COMMA NL* expression)* NL*)? RBRACKET
    ;

// `#meta<restaurantType>()` makes the type token of `restaurantType`, a value of type `meta<restaurantType>`. It is
// the only way to make a token, and a program can do nothing with a token but pass it on: the runtime gives its type to
// the external function that receives it. Like `#record`, `#meta` is a construct that FRL-IR provides, not a function.
// It takes one type argument, and without it the type comes from the context, as for a generic function:
// `let m: meta<int> = #meta()`. The type argument can be a type parameter of an enclosing function, since the runtime
// specializes a function before it runs it. As in a call, no line break comes before the `<` or the `(`.
metaConstructor
    : HASH_META typeArguments? LPAREN NL* RPAREN
    ;

// `#tag<storeRecord>(.Restaurant)` makes the token of the member with the tag `.Restaurant` of the tagged union
// `storeRecord`, a value of type `tag<storeRecord, restaurantType>`, and `#tag<int | string, int>()` the token of the
// member type `int` of the regular union `int | string`, whose tags are its member types. A tag is always an enum
// literal, so the checker knows the member type. Without type arguments, `#tag(.Restaurant)` takes its union from its
// context, as an enum literal takes its enum: in `typeFilter(all, #tag(.Restaurant))`, the stream `all` gives the
// union. The union must be known by the end of the statement. `#tags<storeRecord>(.Restaurant, .Review)` makes a token
// of several members, of type `tags<storeRecord, S>`, where `S` is the sub-union of these members, and
// `#tags<int | string | bigint, int | string>()` the token of the members of a sub-union of a regular union.
// `#tags(.Restaurant, .Review)` takes its union from its context. A token has no subtypes. A function that takes a
// token learns the union and the member type from its type, and the tag from its value at run time.
tagConstructor
    : HASH_TAG typeArguments? LPAREN NL* (DOT nameAfterDot NL*)? RPAREN
    ;

tagsConstructor
    : HASH_TAGS typeArguments? LPAREN NL* (DOT nameAfterDot (NL* COMMA NL* DOT nameAfterDot)* NL*)? RPAREN
    ;

// `#union<storeRecord>(.Restaurant, r)` makes a union value of the member value `r` with the tag `.Restaurant`, and
// `#union<int | string, int>(5)` one of the member type `int` of a regular union. The value is of the member type of
// the tag or of a subtype of it, and the union value is not nullable. To get the member value back, a narrowing tests
// the tag: `u by .Restaurant` for a tagged union, `u as int` for a regular union, and `u by m` for a token `m` of either
// kind. A narrowing has the member type made nullable, and its value is null if `u` has another tag or is null, so
// `if let r = u by .Restaurant { … }` runs its block with the member value. A token of several members narrows to the
// sub-union. In an expression, a narrowing binds less tightly than `+` and more tightly than `==`, as a cast in Swift.
unionConstructor
    : HASH_UNION typeArguments LPAREN NL* (DOT nameAfterDot NL* COMMA NL*)? expression NL* RPAREN
    ;

// `#nullable(x)` is the value of `x`, and its type is the type of `x` made nullable: with `x: int`, it is an `int?`.
// Where a context requires a nullable type, the checker accepts the value of `x` without a nullable conversion, as in
// `let y: int? = x`, see Types. So `#nullable` states a nullable type where no context gives one, as in
// `let y = #nullable(x)`. The context gives the value its type without the nullability, so in
// `let y: int? = #nullable(5)`, the literal is an int. The type of the value must not be nullable, and it must be a
// type that can be nullable, which void, a stream type, and a meta type are not. Like `#record` and `#meta`,
// `#nullable` is a construct that FRL-IR provides, not a function. As in a call, no line break comes before the `(`.
nullableConstructor
    : HASH_NULLABLE LPAREN NL* expression NL* RPAREN
    ;

// The postfixes of an expression apply from left to right, each to the expression before it.
// - A call, `f(1)`. Anything of a function type can be called, `f(1)(2)` and `{ (x: int) in x }(1)` included. A call
//   of a name of functions chooses one of them by its labels and the number of its arguments, see `callArguments`.
// - A dot call: `x.f(1)` calls the function `f` with `x` as its first argument, which has no label. So a dot call can
//   only call a function whose first parameter has no label, as `func f(_ x: int, _ y: int)`. The name after the `.`
//   is looked up among the functions only, so that a variable cannot hide a function there. So `x.f(1)` is a dot call
//   also if the record `x` has a field `f`.
// - A field access by name, `x.name`, or by ordinal, `x.0`. The ordinal is the position of the field in the record
//   type, named or not. So `x.0` is the field at position 0, and `x._0` is the field with the name `_0`. The type of
//   `x` must be a record type that is not nullable, and it must be known at the access. The lexer reads `0.1` in
//   `x.0.1` as one floating-point literal, so an access by ordinal also takes such a literal: `x.0.1` is the field at
//   position 1 of the field at position 0.
// A dot call and a field access may start a line, which continues the expression of the line before. The `(` of a
// call and a trailing closure stay on the line of what they call. The sign of a literal belongs to the literal, so
// `-1.f()` is `f(-1)`, unlike in Swift. A dot call can take type arguments, `x.f<int>(1)`.
//
// After the name of a module, the postfixes spell out a qualified name instead: `scan.f(1)` calls the function `f` of
// the module `scan` with the argument `1`, so it is not a dot call, and `scan.f` refers to that function. After the
// first part of the fully qualified name of a module that the program declares or imports, the postfixes spell out the
// rest of that name first: `com.apple.scan.f(1)`. The first name decides, as in Java: a variable hides a module, a
// module hides a package, and a function hides neither. The postfixes after the function apply as usual, so in
// `scan.first().f()`, `.f()` is a dot call. A dot call names its function by a simple name only, so in `y.scan.f()`
// with a variable `y`, `.scan` is a field access. A field access takes no type arguments, so a reference to a function
// of a module takes its types from the context, `let g: (int) -> int = scan.id`, while a call can take type arguments,
// `scan.id<int>(1)`. As in Swift, the name after the `.` can be a keyword, see `nameAfterDot`: `x.default` accesses the
// field `default`.
//
// A nullable field access, `x?.name` or `x?.0`, reads a field of a nullable record, as in Kotlin: it gives null if `x`
// is null, and otherwise the field. So its type is the type of the field made nullable, once: a field that is nullable
// already keeps its type. `x` must be of a nullable record type, which must be known at the access, and a record that
// is not nullable takes `.` instead. The value of `x?.0` is nullable, so each step of a chain needs its own `?.`, as in
// `row?.0?.0`. The lexer reads `0.1` in `x?.0.1` as one literal, which is an error here, since the second access needs
// its own `?.` too. `?.` gives no dot call.
//
// A subscript, `xs[i]`, reads the element at the position `i` of the array `xs`, starting at 0, as in Swift: `xs` must
// be an array that is not nullable, `i` an `int`, and the type of the subscript is the element type of the array. So
// `entries[0]` of an array `[T?]` is a `T?`. An index outside the array is an error when the program runs, as in Swift
// and Java. The `[` stays on the line of the array, since a line that starts with `[` starts an array constructor.
postfix
    : callArguments                                         # callPostfix
    | LBRACKET NL* expression NL* RBRACKET                  # subscriptPostfix
    | NL* DOT nameAfterDot typeArguments? callArguments     # dotCallPostfix
    | NL* DOT nameAfterDot                                  # fieldPostfix
    | NL* DOT INTEGER_LITERAL                               # ordinalPostfix
    | NL* DOT FLOATING_LITERAL                              # ordinalPairPostfix
    | NL* QUESTION_DOT nameAfterDot                         # nullableFieldPostfix
    | NL* QUESTION_DOT INTEGER_LITERAL                      # nullableOrdinalPostfix
    | NL* QUESTION_DOT FLOATING_LITERAL                     # nullableOrdinalPairPostfix
    ;

// The arguments of a call. As in Swift, a closure after the parentheses is a trailing closure, the last argument. A
// trailing closure has no label: `fold(initial: 0) { a, x in a }` is `fold(initial: 0, combine: { a, x in a })` for
// `fold(initial: int, combine: (int, int) -> int)`. Without other arguments, the parentheses can go, `run { 42 }`, also
// in a dot call, `xs.map { x in x }`. A call has one trailing closure at most. The expression in front of the block of
// an if, a for, or a consume, or in front of the cases of a switch, takes no trailing closure, see
// `conditionExpression`.
callArguments
    : arguments closure?
    | closure
    | functionLabels
    ;

// `f(x:y:)` names one function of the name `f` as a value: the one whose parameters have the labels `x` and `y`, as
// Swift writes it. `_` stands for a parameter without a label, `f(_:)`, and `` `_` `` for the label `_`. As in Swift,
// a scope can declare several functions of one name if their labels differ, and the full name of a function is its
// name with these labels: `range(low:high:)`, `lt(_:_:)`, or `next()` for a function without parameters. The messages
// of the checker name a function by its full name.
//
// A call chooses among the functions of its name before the types of its arguments are known: by its labels and the
// number of its arguments. A trailing closure fits the last parameter, whatever its label, if the type of that
// parameter is a function type or a type parameter. A dot call fits a function whose first parameter has no label,
// see `postfix`. A call that fits no function or more than one is an error. The nearest scope that declares functions
// of the name gives all of them, so an inner function hides the functions of its name in the scopes around it, as an
// inner variable does. A name without labels names a function as a value only if the name has one function, so
// `fold(xs, add)` needs `add(a:b:)` if there are several `add`. A function without parameters next to other functions
// of its name has no such name, because `next()` is a call; a closure can call it, `{ next() }`. The labels follow the
// type arguments, `id<int>(_:)`, and the name of a function of a module, `scan.next(after:)`. Only these names take
// labels without arguments: a dot call and a call of a value have arguments.
functionLabels
    : LPAREN (identifier COLON)+ RPAREN
    ;

// The arguments between the parentheses of a call. As in Swift, an argument has the label of its parameter, `f(x: 1)`,
// or no label if the parameter has none, `f(1)`. The arguments are in the order of the parameters. Only a function that
// the call names has labels. So a call of a function value, such as a closure or a parameter of a function type, has
// no labels.
arguments
    : LPAREN NL* (argument (NL* COMMA NL* argument)* NL*)? RPAREN
    ;

argument
    : (label=identifier NL* COLON NL*)? expression
    ;

// The expression in front of the block of an if, a for, or a consume, or in front of the cases of a switch: an
// expression whose calls take no trailing closure, as in Swift, because a `{` after it starts the block or the cases. A
// closure argument goes into the parentheses there, `if xs.contains({ x in x == 1 }) { }`. Field accesses and
// operators are the same as in other expressions, `for t in r.reviews { }` and `if !t.isEmpty() { }`, so the
// alternatives repeat those of `expression`.
conditionExpression
    : primaryExpression conditionPostfix*                                  # conditionPostfixExpression
    | prefixOperator conditionExpression                                   # conditionPrefixExpression
    | conditionExpression multiplicativeOperator NL* conditionExpression   # conditionMultiplicativeExpression
    | conditionExpression additiveOperator NL* conditionExpression         # conditionAdditiveExpression
    | conditionExpression AS NL* type                                      # conditionAsExpression
    | conditionExpression BY NL* conditionNarrowingTarget                  # conditionByExpression
    | conditionExpression comparisonOperator NL* conditionExpression       # conditionComparisonExpression
    ;

conditionNarrowingTarget
    : DOT nameAfterDot                                                     # conditionTagNarrowingTarget
    | primaryExpression conditionPostfix*                                  # conditionTokenNarrowingTarget
    ;

conditionPostfix
    : arguments                                         # conditionCallPostfix
    | LBRACKET NL* expression NL* RBRACKET              # conditionSubscriptPostfix
    | NL* DOT nameAfterDot typeArguments? arguments     # conditionDotCallPostfix
    | NL* DOT nameAfterDot                              # conditionFieldPostfix
    | NL* DOT INTEGER_LITERAL                           # conditionOrdinalPostfix
    | NL* DOT FLOATING_LITERAL                          # conditionOrdinalPairPostfix
    | NL* QUESTION_DOT nameAfterDot                     # conditionNullableFieldPostfix
    | NL* QUESTION_DOT INTEGER_LITERAL                  # conditionNullableOrdinalPostfix
    | NL* QUESTION_DOT FLOATING_LITERAL                 # conditionNullableOrdinalPairPostfix
    ;

// An integer literal can be of any numeric type, a floating-point literal of any floating-point type, and `null` of any
// nullable type. A literal can also be of the nullable version of such a type: in `let x: int? = 42`, the literal is a
// nullable int.
//
// `.RED` is a value of an enum type, written as in Swift. Enum types have no names, and two of them can have a value of
// the same name, so the enum type comes from the context, as in `let r: stopReason = .TIME_LIMIT_REACHED` or
// `yield break .SCAN_LIMIT_REACHED`. The context must be known where the value is written, as the type of a record
// must be known where a field of it is accessed: `pair(a: c, b: .RED)` works, while in `pair(a: .RED, b: c)` the type
// is not known yet at `.RED`. A nullable context makes the value nullable, as it makes `42` nullable. A line that
// starts with a `.` continues the expression of the line before (see `postfix`), so an enum value does not start a
// statement.
literal
    : MINUS? INTEGER_LITERAL     # integerLiteral
    | MINUS? FLOATING_LITERAL    # floatingLiteral
    | STRING_LITERAL             # stringLiteral
    | TRUE                       # trueLiteral
    | FALSE                      # falseLiteral
    | NULL                       # nullLiteral
    | DOT nameAfterDot           # enumLiteral
    ;

//
// Names
//

// A name is an identifier or, as in Swift, any text between backticks: `version` or `first name`. The backticks are not
// part of the name, so `ID` and ID are the same name. After a dot, a keyword is a name too, see `nameAfterDot`.
identifier
    : IDENTIFIER
    | ESCAPED_IDENTIFIER
    // contextual keywords, which are names wherever they do not expand a pack, as in Swift, or write a union type
    | EACH
    | REPEAT
    | UNION
    | TAG
    | TAGS
    | BY
    ;

// The name after a dot: a name, or a keyword without backticks, as in Swift. The dot says that a name follows, so a
// keyword there has no other meaning. This holds for the parts of a qualified name after the first,
// `com.apple.foundationdb.record`, for a field access and a dot call, `x.default` and `x.in(y)`, for an enum value,
// `.default`, and for the cases of a switch and a consume. Elsewhere, a keyword is not a name: the first part of a
// qualified name, a declaration, a variable, a parameter, and a label need backticks for a keyword, as in
// `` `record` ``.
nameAfterDot
    : identifier
    | keyword
    ;

// The keywords of the lexer, which are names after a dot, see `nameAfterDot`.
keyword
    : BOOLEAN | INT | BIGINT | HALF | FLOAT | DOUBLE | STRING | BYTES | UUID | VERSION | VOID
    | RECORD | ARRAY | STREAM | META | VECTOR | ENUM | FUNCTION
    | FUNC | EXTERN | TYPE | TYPEALIAS | PACKAGE | IN | LET | VAR | YIELD | BREAK | RETURN | IF | ELSE | FOR | WHILE
    | SWITCH
    | DEFAULT | CONSUME | GUARDED | WITH | CONTINUE | CASE | OVERLOADED | VARIANT | MODULE | IMPORT | AS
    | TRUE | FALSE | NULL
    ;
