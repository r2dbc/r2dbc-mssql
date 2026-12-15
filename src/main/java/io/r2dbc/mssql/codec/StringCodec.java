/*
 * Copyright 2018 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *      https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package io.r2dbc.mssql.codec;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufAllocator;
import io.r2dbc.mssql.message.tds.PlpBuffer;
import io.r2dbc.mssql.message.type.Length;
import io.r2dbc.mssql.message.type.LengthStrategy;
import io.r2dbc.mssql.message.type.PlpLength;
import io.r2dbc.mssql.message.type.SqlServerType;
import io.r2dbc.mssql.message.type.TypeInformation;
import io.r2dbc.mssql.util.Assert;
import reactor.util.annotation.Nullable;

import java.nio.CharBuffer;
import java.nio.charset.Charset;
import java.util.EnumSet;
import java.util.Locale;
import java.util.Set;
import java.util.UUID;
import java.util.function.Function;

/**
 * Codec for character values that are represented as {@link String}, {@code char[]} or {@link CharBuffer}.
 *
 * <ul>
 * <li>Server types: (N)(VAR)CHAR, (N)TEXT {@link SqlServerType#GUID}</li>
 * <li>Java types: {@link String}, {@code char[]}, {@link CharBuffer}</li>
 * <li>Downcast: to {@link UUID#toString()}</li>
 * </ul>
 *
 * @author Mark Paluch
 * @author Anton Duyun
 */
final class StringCodec<T> extends AbstractCodec<T> {

    static final StringCodec<String> INSTANCE = new StringCodec<>(String.class, Function.identity(), Function.identity());

    static final StringCodec<char[]> CHAR_ARRAY = new StringCodec<>(char[].class, String::new, String::toCharArray);

    static final StringCodec<CharBuffer> CHAR_BUFFER = new StringCodec<>(CharBuffer.class, CharBuffer::toString, CharBuffer::wrap);

    private static final Set<SqlServerType> SUPPORTED_TYPES = EnumSet.of(SqlServerType.CHAR, SqlServerType.NCHAR,
        SqlServerType.VARCHAR, SqlServerType.NVARCHAR,
        SqlServerType.VARCHARMAX, SqlServerType.NVARCHARMAX,
        SqlServerType.TEXT, SqlServerType.NTEXT);

    private final Function<T, String> toStringValue;

    private final Function<String, T> fromStringValue;

    private StringCodec(Class<T> type, Function<T, String> toStringValue, Function<String, T> fromStringValue) {
        super(type);
        this.toStringValue = toStringValue;
        this.fromStringValue = fromStringValue;
    }

    @Override
    Encoded doEncode(ByteBufAllocator allocator, RpcParameterContext context, T value) {

        RpcParameterContext.CharacterValueContext valueContext = context.getRequiredValueContext(RpcParameterContext.CharacterValueContext.class);

        return CharacterEncoder.encodeString(allocator, context.getDirection(), context.getServerType(), valueContext, this.toStringValue.apply(value));
    }

    @Override
    public boolean canEncodeNull(SqlServerType serverType) {
        return serverType == SqlServerType.VARCHAR || serverType == SqlServerType.NVARCHAR;
    }

    @Override
    public Encoded doEncodeNull(ByteBufAllocator allocator) {
        return encodeNull(allocator, SqlServerType.NVARCHAR);
    }

    @Override
    public Encoded encodeNull(ByteBufAllocator allocator, SqlServerType serverType) {
        return CharacterEncoder.encodeNull(serverType);
    }

    @Override
    boolean doCanDecode(TypeInformation typeInformation) {
        SqlServerType serverType = typeInformation.getServerType();
        return SUPPORTED_TYPES.contains(serverType) || (serverType == SqlServerType.GUID && getType() == String.class);
    }

    @Nullable
    public T decode(@Nullable ByteBuf buffer, Decodable decodable, Class<? extends T> type) {

        Assert.requireNonNull(decodable, "Decodable must not be null");
        Assert.requireNonNull(type, "Type must not be null");

        if (buffer == null) {
            return null;
        }

        Length length;

        if (decodable.getType().getLengthStrategy() == LengthStrategy.PARTLENTYPE) {
            PlpLength plpLength = PlpLength.decode(buffer, decodable.getType());
            length = Length.of(plpLength);
        } else {
            length = Length.decode(buffer, decodable.getType());
        }

        return doDecode(buffer, length, decodable.getType(), type);
    }

    @Override
    @Nullable
    T doDecode(ByteBuf buffer, Length length, TypeInformation typeInformation, Class<? extends T> valueType) {

        if (length.isNull()) {
            return null;
        }

        String value = decodeString(buffer, length, typeInformation);
        return value == null ? null : this.fromStringValue.apply(value);
    }

    @Nullable
    private static String decodeString(ByteBuf buffer, Length length, TypeInformation typeInformation) {

        if (typeInformation.getServerType() == SqlServerType.GUID) {

            UUID uuid = UuidCodec.INSTANCE.doDecode(buffer, length, typeInformation, UUID.class);
            return uuid != null ? uuid.toString().toUpperCase(Locale.ENGLISH) : null;
        }

        Charset charset = typeInformation.getCharset();

        if (typeInformation.getLengthStrategy() == LengthStrategy.PARTLENTYPE) {

            PlpBuffer result = PlpBuffer.of(buffer, typeInformation);
            return result.decodeMap(it -> it.toString(charset));
        }

        String value = buffer.toString(buffer.readerIndex(), length.getLength(), charset);
        buffer.skipBytes(length.getLength());

        return value;
    }

}
