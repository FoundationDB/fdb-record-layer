/*
 * IUnionType.java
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

import com.apple.foundationdb.annotation.API;
import com.google.common.base.Preconditions;
import com.google.common.base.Suppliers;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.function.Supplier;
import java.util.function.UnaryOperator;
import java.util.stream.Collectors;

/**
 * A union type: a value of it is a value of one of its member types, together with the tag of that member. A union is
 * a map from the tags of a discriminator type to member types, and there are two kinds:
 * <ul>
 *     <li>A tagged union has an enum type as its discriminator, and each member has a value of that enum as its tag:
 *     {@code union<storeType> { .Restaurant: restaurantType, .Review: reviewType }}. Two tags can have the same member
 *     type, as two record types with the same fields.</li>
 *     <li>A regular union has no written discriminator: the tag of each member is its type, so the member types are
 *     distinct, and a type that occurs twice is one member. {@code int | string} is the union of {@code int} and
 *     {@code string}.</li>
 * </ul>
 *
 * <p>The members are a set: a regular union holds its member types in a set, and a tagged union holds a map from tag
 * to member type. So the order in which a program writes the members does not matter: {@code int | string} and
 * {@code string | int} are equal, with equal hash codes. {@link #toString()} writes the members in the order in which
 * the union got them. A member type is not nullable, {@code void}, a stream type, a meta type, or a token type: a
 * nullable member would make the union nullable, so the union states its nullability itself, as in
 * {@code (int | string)?}. A union of one member stays a union. A union that is a member of another union stays a
 * member: unions do not unnest. Union types are not Cascades types.</p>
 *
 * <p>A union is a subtype of another union of the same kind. A tagged union is one if it has the same discriminator and
 * the same tags, and if each of its member types is a subtype of the member type of the same tag, as for the fields of
 * a record. In a regular union, a member type is its tag, so another member type is another member: a regular union is
 * a subtype of another one only if it has the same member types, and if it is nullable only where the other one is.</p>
 */
@API(API.Status.EXPERIMENTAL)
public final class IUnionType implements IType {
    private final boolean isNullable;
    /**
     * The discriminator of a tagged union, or {@code null} for a regular union.
     */
    @Nullable
    private final IEnumType discriminator;
    /**
     * The members of a tagged union, by tag, and empty for a regular union.
     */
    @Nonnull
    private final ImmutableMap<IEnumType.Value, IType> taggedMembers;
    /**
     * The member types of a regular union, and empty for a tagged union.
     */
    @Nonnull
    private final ImmutableSet<IType> memberTypes;
    @Nonnull
    private final Supplier<Integer> hashCodeSupplier = Suppliers.memoize(this::computeHashCode);

    private IUnionType(final boolean isNullable, @Nullable final IEnumType discriminator,
                       @Nonnull final ImmutableMap<IEnumType.Value, IType> taggedMembers,
                       @Nonnull final ImmutableSet<IType> memberTypes) {
        this.isNullable = isNullable;
        this.discriminator = discriminator;
        this.taggedMembers = taggedMembers;
        this.memberTypes = memberTypes;
        Preconditions.checkArgument(!taggedMembers.isEmpty() || !memberTypes.isEmpty(),
                "a union type needs at least one member");
        taggedMembers.values().forEach(IUnionType::checkMemberType);
        memberTypes.forEach(IUnionType::checkMemberType);
    }

    /**
     * Creates a tagged union.
     *
     * @param isNullable whether values of this type can be null
     * @param discriminator the enum type of the tags, which is not nullable
     * @param members the member type of each tag, in the order in which the union writes them; the tags are values of
     *        the discriminator, with distinct names and distinct numbers
     * @return the tagged union
     */
    @Nonnull
    public static IUnionType tagged(final boolean isNullable, @Nonnull final IEnumType discriminator,
                                    @Nonnull final List<Member> members) {
        Preconditions.checkArgument(!discriminator.isNullable(), "the discriminator of a union is not nullable");
        final ImmutableMap.Builder<IEnumType.Value, IType> byTag = ImmutableMap.builder();
        for (final Member member : members) {
            final IEnumType.Value tag = member.tagOf()
                    .orElseThrow(() -> new IllegalArgumentException("each member of a tagged union has a tag"));
            Preconditions.checkArgument(discriminator.values().contains(tag),
                    "the tag of a member of a union must be a value of the discriminator of the union");
            byTag.put(tag, member.type());
        }
        final ImmutableMap<IEnumType.Value, IType> taggedMembers;
        try {
            taggedMembers = byTag.buildOrThrow();
        } catch (final IllegalArgumentException e) {
            throw new IllegalArgumentException("the tags of a union must be distinct", e);
        }
        Preconditions.checkArgument(taggedMembers.keySet().stream().map(IEnumType.Value::number).distinct().count()
                        == taggedMembers.size(),
                "the tags of a union must have distinct numbers, so two aliases cannot be two tags");
        return new IUnionType(isNullable, discriminator, taggedMembers, ImmutableSet.of());
    }

    /**
     * Creates a regular union, whose tags are its member types. A type that occurs more than once is one member.
     *
     * @param isNullable whether values of this type can be null
     * @param memberTypes the member types, in the order in which the union writes them
     * @return the regular union
     */
    @Nonnull
    public static IUnionType regular(final boolean isNullable, @Nonnull final List<IType> memberTypes) {
        return new IUnionType(isNullable, null, ImmutableMap.of(), ImmutableSet.copyOf(memberTypes));
    }

    private static void checkMemberType(@Nonnull final IType type) {
        Preconditions.checkArgument(!type.isNullable(), "a member of a union is not nullable; the union states its "
                + "nullability itself, as in (int | string)?");
        Preconditions.checkArgument(!type.isVoid() && !(type instanceof IStreamType) && !(type instanceof IMetaType)
                        && !(type instanceof ITagType) && !(type instanceof ITagsType),
                "a member of a union is not void, a stream type, a meta type, or a token type");
    }

    /**
     * {@return whether the union is a regular union, whose tags are its member types}
     */
    public boolean isRegular() {
        return discriminator == null;
    }

    /**
     * {@return the enum type of the tags of a tagged union, or empty for a regular union}
     */
    @Nonnull
    public Optional<IEnumType> discriminator() {
        return Optional.ofNullable(discriminator);
    }

    /**
     * {@return the members, in the order in which the union got them}
     */
    @Nonnull
    public List<Member> members() {
        if (isRegular()) {
            return memberTypes.stream().map(type -> new Member(null, type)).collect(ImmutableList.toImmutableList());
        }
        return taggedMembers.entrySet()
                .stream()
                .map(entry -> new Member(entry.getKey(), entry.getValue()))
                .collect(ImmutableList.toImmutableList());
    }

    /**
     * {@return the member types: those of a regular union, and the distinct member types of a tagged union}
     */
    @Nonnull
    public Set<IType> memberTypes() {
        return isRegular() ? memberTypes : ImmutableSet.copyOf(taggedMembers.values());
    }

    /**
     * Returns the member type of a tag of a tagged union.
     *
     * @param tag a value of the discriminator
     * @return the member type, or empty if the union has no member with this tag
     */
    @Nonnull
    public Optional<IType> memberType(@Nonnull final IEnumType.Value tag) {
        return Optional.ofNullable(taggedMembers.get(tag));
    }

    /**
     * {@return the member types of a tagged union, by tag, and empty for a regular union}
     */
    @Nonnull
    public Map<IEnumType.Value, IType> taggedMembers() {
        return taggedMembers;
    }

    @Override
    public boolean isNullable() {
        return isNullable;
    }

    @Nonnull
    @Override
    public IUnionType withNullability(final boolean isNullable) {
        return new IUnionType(isNullable, discriminator, taggedMembers, memberTypes);
    }

    @Override
    public boolean isSubtypeOf(@Nonnull final IType other) {
        if (!(other instanceof IUnionType that) || (isNullable && !that.isNullable)
                || !Objects.equals(discriminator, that.discriminator)) {
            return false;
        }
        if (isRegular()) {
            return memberTypes.equals(that.memberTypes);
        }
        return taggedMembers.keySet().equals(that.taggedMembers.keySet())
                && taggedMembers.entrySet()
                        .stream()
                        // the two unions have the same tags, so the other union has a member type for each one
                        .allMatch(entry -> entry.getValue()
                                .isSubtypeOf(Objects.requireNonNull(that.taggedMembers.get(entry.getKey()))));
    }

    /**
     * Returns a union of the same kind and the same discriminator with other member types: a tagged union with the same
     * tags, or a regular union with these member types, as a substitution of type arguments gives them.
     *
     * @param rewrite gives the new member type of each member type
     * @return the union with the new member types, or this union if no member type changes
     */
    @Nonnull
    public IUnionType withMemberTypes(@Nonnull final UnaryOperator<IType> rewrite) {
        if (isRegular()) {
            final ImmutableList<IType> rewritten =
                    memberTypes.stream().map(rewrite).collect(ImmutableList.toImmutableList());
            return rewritten.equals(memberTypes.asList()) ? this : regular(isNullable, rewritten);
        }
        final ImmutableMap.Builder<IEnumType.Value, IType> builder = ImmutableMap.builder();
        boolean changed = false;
        for (final Map.Entry<IEnumType.Value, IType> entry : taggedMembers.entrySet()) {
            final IType rewritten = rewrite.apply(entry.getValue());
            changed |= rewritten != entry.getValue();
            builder.put(entry.getKey(), rewritten);
        }
        return changed ? new IUnionType(isNullable, discriminator, builder.buildOrThrow(), ImmutableSet.of()) : this;
    }

    @Override
    public boolean equals(final Object other) {
        if (this == other) {
            return true;
        }
        return other instanceof IUnionType that && hashCode() == that.hashCode()
                && isNullable == that.isNullable
                && Objects.equals(discriminator, that.discriminator) && taggedMembers.equals(that.taggedMembers)
                && memberTypes.equals(that.memberTypes);
    }

    @Override
    public int hashCode() {
        return hashCodeSupplier.get();
    }

    private int computeHashCode() {
        // the hash codes of a map and of a set do not depend on the order of their entries
        return Objects.hash("union type", isNullable, discriminator, taggedMembers, memberTypes);
    }

    @Nonnull
    @Override
    public String toString() {
        if (isRegular()) {
            final String members = memberTypes.stream()
                    .map(IUnionType::memberText)
                    .collect(Collectors.joining(" | "));
            return isNullable ? "(" + members + ")?" : members;
        }
        return taggedMembers.entrySet()
                .stream()
                .map(entry -> "." + ParserHelpers.writeName(entry.getKey().name()) + ": " + entry.getValue())
                .collect(Collectors.joining(", ", "union<" + discriminator + "> { ", " }"))
                + ParserHelpers.nullableSuffix(isNullable);
    }

    /**
     * Returns the text of a member type of a regular union. A function type and a regular union need parentheses: in
     * {@code (int) -> int | string}, the bar belongs to the result type, and a regular union in a regular union is a
     * member of its own.
     */
    @Nonnull
    private static String memberText(@Nonnull final IType type) {
        final boolean needsParentheses =
                type instanceof IFunctionType || (type instanceof IUnionType union && union.isRegular());
        return needsParentheses ? "(" + type + ")" : type.toString();
    }

    /**
     * A member of a union: its tag and its member type.
     *
     * @param tag the tag of a member of a tagged union, or {@code null} for a member of a regular union, whose tag is
     *        its type
     * @param type the member type
     */
    public record Member(@Nullable IEnumType.Value tag, @Nonnull IType type) {
        /**
         * Creates a member.
         *
         * @param tag the tag, or {@code null} in a regular union
         * @param type the member type
         */
        public Member {
            Objects.requireNonNull(type);
        }

        /**
         * {@return the tag of a member of a tagged union, or empty in a regular union}
         */
        @Nonnull
        public Optional<IEnumType.Value> tagOf() {
            return Optional.ofNullable(tag);
        }
    }
}
