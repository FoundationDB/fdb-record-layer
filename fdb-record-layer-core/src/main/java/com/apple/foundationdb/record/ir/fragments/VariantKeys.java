/*
 * VariantKeys.java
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

package com.apple.foundationdb.record.ir.fragments;

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * The overlap test of two variant keys, see {@link IOverloadedFunctionFragment.Variant#overlaps}. Two keys overlap if
 * one list of type arguments fits both. The test unifies the two keys: the type parameters of the two variants are the
 * variables of the unification, and each other part must be the same in both keys.
 *
 * <p>The two variants can use the same names for their type parameters, but these are different type parameters. So
 * the test first gives the type parameters of the second variant new names. A variable can stand for each type, also
 * for a nullable one. An occurrence {@code T?} stands for the type of {@code T} made nullable, where {@code T} is not
 * nullable. The test checks that no variable stands for a type that contains the variable, so {@code <T, [T]>} and
 * {@code <[U], U>} do not overlap.</p>
 *
 * <p>A record that consists of the fields of a pack, {@code record<repeat each F>}, is a variable too, which stands for
 * a record that is not nullable. Such a variable binds only a record that is not nullable, or an occurrence of another
 * variable without the {@code ?}, so a key {@code <record<repeat each F>>} can be next to {@code <int>} and to
 * {@code <T?>}, but not next to {@code <record<a: int>>}.</p>
 */
final class VariantKeys {
    /**
     * The prefix of the new names of the type parameters of the second variant. No type parameter of a program has a
     * name with this prefix, since it is not an identifier.
     */
    private static final String RENAMED = "#second:";

    private VariantKeys() {
    }

    /**
     * Returns whether one list of type arguments fits two keys.
     *
     * @param typeParameters the type parameters of the first variant
     * @param key the key of the first variant
     * @param otherTypeParameters the type parameters of the second variant
     * @param otherKey the key of the second variant, of the same length
     * @return whether the keys overlap
     */
    static boolean overlap(@Nonnull final List<IGenericType> typeParameters, @Nonnull final List<IType> key,
                           @Nonnull final List<IGenericType> otherTypeParameters,
                           @Nonnull final List<IType> otherKey) {
        final ImmutableMap.Builder<String, IType> renaming = ImmutableMap.builder();
        for (final IGenericType typeParameter : otherTypeParameters) {
            renaming.put(typeParameter.name(), new IGenericType(RENAMED + typeParameter.name(), false,
                    typeParameter.isPack()));
        }
        final Map<String, IType> renamed = renaming.build();
        final ImmutableSet<String> variables = ImmutableSet.<String>builder()
                .addAll(typeParameters.stream().map(IGenericType::name).iterator())
                .addAll(otherTypeParameters.stream().map(typeParameter -> RENAMED + typeParameter.name()).iterator())
                .build();
        final ImmutableSet<String> packs = ImmutableSet.<String>builder()
                .addAll(typeParameters.stream().filter(IGenericType::isPack).map(IGenericType::name).iterator())
                .addAll(otherTypeParameters.stream()
                        .filter(IGenericType::isPack)
                        .map(typeParameter -> RENAMED + typeParameter.name())
                        .iterator())
                .build();
        final Unification unification = new Unification(variables, packs);
        for (int i = 0; i < key.size(); i++) {
            if (!unification.unify(key.get(i), IGenericType.substitute(renamed, otherKey.get(i)))) {
                return false;
            }
        }
        return true;
    }

    /**
     * One unification of two keys: the variables and their bindings so far.
     */
    private static final class Unification {
        @Nonnull
        private final Set<String> variables;
        /**
         * The variables that are packs, which stand for records.
         */
        @Nonnull
        private final Set<String> packs;
        @Nonnull
        private final Map<String, IType> bindings = new HashMap<>();

        private Unification(@Nonnull final Set<String> variables, @Nonnull final Set<String> packs) {
            this.variables = variables;
            this.packs = packs;
        }

        /**
         * Unifies two types, and binds variables so that they denote the same type.
         *
         * @return whether the two types can denote the same type
         */
        private boolean unify(@Nonnull final IType first, @Nonnull final IType second) {
            final IType a = walk(packVariable(first));
            final IType b = walk(packVariable(second));
            final IGenericType variableA = variable(a);
            if (variableA != null) {
                return bind(variableA, b);
            }
            final IGenericType variableB = variable(b);
            if (variableB != null) {
                return bind(variableB, a);
            }
            if (a.isNullable() != b.isNullable()) {
                return false;
            }
            if (a instanceof IArrayType arrayA) {
                return b instanceof IArrayType arrayB && unify(arrayA.elementType(), arrayB.elementType());
            }
            if (a instanceof IRecordType recordA) {
                return b instanceof IRecordType recordB && unifyFields(recordA.fields(), recordB.fields());
            }
            if (a instanceof IFunctionType functionA) {
                return b instanceof IFunctionType functionB
                        && unifyAll(functionA.parameterTypes(), functionB.parameterTypes())
                        && unify(functionA.resultType(), functionB.resultType());
            }
            if (a instanceof IStreamType streamA) {
                return b instanceof IStreamType streamB && unify(streamA.elementType(), streamB.elementType());
            }
            if (a instanceof IMetaType metaA) {
                return b instanceof IMetaType metaB && unify(metaA.type(), metaB.type());
            }
            if (a instanceof ITagType || a instanceof ITagsType) {
                // the parts of two token types of the same kind unify one by one
                return a.getClass().equals(b.getClass()) && unifyAll(IGenericType.parts(a), IGenericType.parts(b));
            }
            // a primitive, a vector, an enum, or an extern type, a union, or a type parameter that is not a variable;
            // a union with type parameters is not supported yet, so two unions are the same type or not
            return a.equals(b);
        }

        private boolean unifyAll(@Nonnull final List<IType> firsts, @Nonnull final List<IType> seconds) {
            if (firsts.size() != seconds.size()) {
                return false;
            }
            for (int i = 0; i < firsts.size(); i++) {
                if (!unify(firsts.get(i), seconds.get(i))) {
                    return false;
                }
            }
            return true;
        }

        private boolean unifyFields(@Nonnull final List<IRecordType.Field> firsts,
                                    @Nonnull final List<IRecordType.Field> seconds) {
            if (firsts.size() != seconds.size()) {
                return false;
            }
            for (int i = 0; i < firsts.size(); i++) {
                final IRecordType.Field first = firsts.get(i);
                final IRecordType.Field second = seconds.get(i);
                if (!first.name().equals(second.name()) || !first.number().equals(second.number())
                        || !unify(first.type(), second.type())) {
                    return false;
                }
            }
            return true;
        }

        /**
         * Binds a variable so that its occurrence denotes a type. An occurrence {@code T?} binds {@code T} to the type
         * without its nullability, so the type must be nullable. If the type is an occurrence {@code U} of another
         * variable without the {@code ?}, {@code U} can still be nullable, so {@code U} is bound to {@code T?} instead.
         *
         * @param occurrence the occurrence of the variable, with or without the {@code ?}
         * @param type the type, after {@link #walk}
         * @return whether the binding is possible
         */
        private boolean bind(@Nonnull final IGenericType occurrence, @Nonnull final IType type) {
            final IGenericType other = variable(type);
            if (other != null && other.name().equals(occurrence.name())) {
                // T and T? denote the same type only if both are T, or both are T?
                return other.isNullable() == occurrence.isNullable();
            }
            if (occurrence.isNullable()) {
                if (other != null && !other.isNullable()) {
                    return bindName(other.name(), occurrence);
                }
                return type.isNullable() && bindName(occurrence.name(), type.withNullability(false));
            }
            return bindName(occurrence.name(), type);
        }

        private boolean bindName(@Nonnull final String name, @Nonnull final IType type) {
            if (occurs(name, type)) {
                return false;
            }
            if (packs.contains(name) && (type.isNullable()
                    || (!(type instanceof IRecordType) && variable(type) == null))) {
                // a pack stands for a record that is not nullable, so neither a nullable type nor an occurrence T? of
                // a variable, which stands for a nullable type, fits it
                return false;
            }
            bindings.put(name, type);
            return true;
        }

        /**
         * Returns whether a variable occurs in a type, also through the bindings of the variables in it.
         */
        private boolean occurs(@Nonnull final String name, @Nonnull final IType type) {
            final IType walked = walk(type);
            final IGenericType variable = variable(walked);
            if (variable != null) {
                return variable.name().equals(name);
            }
            if (walked instanceof IArrayType arrayType) {
                return occurs(name, arrayType.elementType());
            }
            if (walked instanceof IRecordType recordType) {
                return recordType.fields().stream().anyMatch(field -> occurs(name, field.type()));
            }
            if (walked instanceof IFunctionType functionType) {
                return functionType.parameterTypes().stream().anyMatch(parameterType -> occurs(name, parameterType))
                        || occurs(name, functionType.resultType());
            }
            if (walked instanceof IStreamType streamType) {
                return occurs(name, streamType.elementType());
            }
            if (walked instanceof IMetaType metaType) {
                return occurs(name, metaType.type());
            }
            if (walked instanceof IUnionType || walked instanceof ITagType || walked instanceof ITagsType) {
                return IGenericType.parts(walked).stream().anyMatch(part -> occurs(name, part));
            }
            return false;
        }

        /**
         * Returns the type that an occurrence of a bound variable denotes, until the type is no such occurrence. An
         * occurrence {@code T?} denotes the binding of {@code T} made nullable.
         */
        @Nonnull
        private IType walk(@Nonnull final IType type) {
            IType current = type;
            IGenericType variable = variable(current);
            while (variable != null && bindings.containsKey(variable.name())) {
                final IType binding = Objects.requireNonNull(bindings.get(variable.name()));
                current = variable.isNullable() ? binding.withNullability(true) : binding;
                variable = variable(current);
            }
            return current;
        }

        /**
         * Returns a record that consists of the fields of a pack variable, {@code record<repeat each F>}, as an
         * occurrence of {@code F}, which stands for that record: {@code F} for the record, and {@code F?} for the
         * nullable record. Other types stay as they are.
         */
        @Nonnull
        private IType packVariable(@Nonnull final IType type) {
            return IGenericType.packOf(type)
                    .filter(variables::contains)
                    .<IType>map(pack -> new IGenericType(pack, type.isNullable()))
                    .orElse(type);
        }

        /**
         * Returns the type as an occurrence of a variable, or {@code null} if it is not one.
         */
        @Nullable
        private IGenericType variable(@Nonnull final IType type) {
            return type instanceof IGenericType genericType && variables.contains(genericType.name())
                    ? genericType
                    : null;
        }
    }
}
