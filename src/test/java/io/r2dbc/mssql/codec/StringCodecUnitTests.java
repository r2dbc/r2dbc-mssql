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
import io.r2dbc.mssql.codec.RpcParameterContext.ValueContext;
import io.r2dbc.mssql.message.tds.Encode;
import io.r2dbc.mssql.message.tds.ServerCharset;
import io.r2dbc.mssql.message.type.Collation;
import io.r2dbc.mssql.message.type.LengthStrategy;
import io.r2dbc.mssql.message.type.PlpLength;
import io.r2dbc.mssql.message.type.SqlServerType;
import io.r2dbc.mssql.message.type.TdsDataType;
import io.r2dbc.mssql.message.type.TypeInformation;
import io.r2dbc.mssql.util.EncodedAssert;
import io.r2dbc.mssql.util.HexUtils;
import io.r2dbc.mssql.util.TestByteBufAllocator;
import io.r2dbc.mssql.util.TestCollation;
import io.r2dbc.spi.Clob;
import io.r2dbc.spi.Parameters;
import io.r2dbc.spi.R2dbcType;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import reactor.core.publisher.Mono;

import java.nio.ByteBuffer;
import java.nio.CharBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collections;

import static io.r2dbc.mssql.message.type.TypeInformation.builder;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatObject;

/**
 * Unit tests for {@link StringCodec}.
 *
 * @author Mark Paluch
 */
class StringCodecUnitTests {

    private static final DefaultCodecs CODECS = new DefaultCodecs();

    @Test
    void shouldCaptureRemainingCharactersWithoutAdvancingBuffer() {

        RpcParameterContext context = RpcParameterContext.in(ValueContext.character(TestCollation.SQL_LATIN1_GENERAL_CP1_CI_AS, true));
        CharBuffer source = ByteBuffer.allocateDirect(12).asCharBuffer().put("-Abcd-");
        CharBuffer value = source.asReadOnlyBuffer();
        value.position(1).limit(5);

        Encoded encoded = CODECS.encode(TestByteBufAllocator.TEST, context, value);
        source.put(1, 'X');

        assertThat(value.position()).isOne();
        assertThat(value.limit()).isEqualTo(5);
        EncodedAssert.assertThat(encoded).isEqualToHex("40 1f 09 04 d0 00 34 08 00 41 00 62 00 63 00 64 00");
    }

    @Test
    void shouldEncodeCharArray() {

        RpcParameterContext context = RpcParameterContext.in(ValueContext.character(TestCollation.SQL_LATIN1_GENERAL_CP1_CI_AS, true));
        char[] value = "Abcd".toCharArray();

        Encoded encoded = CODECS.encode(TestByteBufAllocator.TEST, context, value);
        Arrays.fill(value, 'X');

        EncodedAssert.assertThat(encoded).isEqualToHex("40 1f 09 04 d0 00 34 08 00 41 00 62 00 63 00 64 00");
    }

    @Test
    void shouldSelectVarcharMaxByUtf8ByteLength() {

        RpcParameterContext context = RpcParameterContext.in(ValueContext.character(TestCollation.EN_US_UTF8, true));
        String prefix = String.join("", Collections.nCopies(2666, "漢"));

        Encoded shortValue = CODECS.encode(TestByteBufAllocator.TEST, context, Parameters.in(R2dbcType.VARCHAR, prefix + "ab"));
        assertThat(shortValue.getFormalType()).isEqualTo("varchar(8000)");
        ByteBuf buffer = shortValue.getValue();
        try {
            assertThat(buffer.getUnsignedShortLE(7)).isEqualTo(8000);
            assertThat(buffer.readableBytes()).isEqualTo(8009);
        } finally {
            buffer.release();
        }

        Encoded longValue = CODECS.encode(TestByteBufAllocator.TEST, context, Parameters.in(R2dbcType.VARCHAR, prefix + "漢"));
        assertThat(longValue.getFormalType()).isEqualTo("VARCHAR(MAX)");
        ByteBuf chunk = ((PlpEncoded) longValue).chunked(() -> 8192).single().block();
        try {
            assertThat(chunk.readableBytes()).isEqualTo(8001);
        } finally {
            chunk.release();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void explicitTypeDeterminesEncoding(boolean unicode) {

        RpcParameterContext context = RpcParameterContext.in(ValueContext.character(TestCollation.SQL_LATIN1_GENERAL_CP1_CI_AS, unicode));

        Encoded varchar = CODECS.encode(TestByteBufAllocator.TEST, context, Parameters.in(R2dbcType.VARCHAR, "Abcd"));
        assertThat(varchar.getDataType()).isEqualTo(TdsDataType.BIGVARCHAR);
        EncodedAssert.assertThat(varchar).isEqualToHex("40 1f 09 04 d0 00 34 04 00 41 62 63 64");

        Encoded nvarchar = CODECS.encode(TestByteBufAllocator.TEST, context, Parameters.in(R2dbcType.NVARCHAR, "Abcd"));
        assertThat(nvarchar.getDataType()).isEqualTo(TdsDataType.NVARCHAR);
        EncodedAssert.assertThat(nvarchar).isEqualToHex("40 1f 09 04 d0 00 34 08 00 41 00 62 00 63 00 64 00");
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void shouldDeclareNullAccordingToParameterType(boolean unicode) {

        RpcParameterContext context = RpcParameterContext.in(ValueContext.character(Collation.RAW, unicode));

        Encoded varchar = CODECS.encode(TestByteBufAllocator.TEST, context, Parameters.in(R2dbcType.VARCHAR));
        assertThat(varchar.getFormalType()).isEqualTo("varchar(8000)");
        assertThat(varchar.getDataType()).isEqualTo(TdsDataType.BIGVARCHAR);

        Encoded nvarchar = CODECS.encode(TestByteBufAllocator.TEST, context, Parameters.in(R2dbcType.NVARCHAR));
        assertThat(nvarchar.getFormalType()).isEqualTo("nvarchar(4000)");
        assertThat(nvarchar.getDataType()).isEqualTo(TdsDataType.NVARCHAR);

        Encoded inferred = CODECS.encode(TestByteBufAllocator.TEST, context, Parameters.in(String.class));
        assertThat(inferred.getDataType()).isEqualTo(unicode ? TdsDataType.NVARCHAR : TdsDataType.BIGVARCHAR);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void explicitMaxTypeDeterminesChunkEncoding(boolean unicode) {

        RpcParameterContext context = RpcParameterContext.in(ValueContext.character(TestCollation.SQL_LATIN1_GENERAL_CP1_CI_AS, unicode));

        for (SqlServerType type : new SqlServerType[]{SqlServerType.VARCHARMAX, SqlServerType.NVARCHARMAX}) {
            String text = "Abcd";
            for (Object value : Arrays.asList(text, text.toCharArray(), CharBuffer.wrap(text), Clob.from(Mono.just(text)))) {
                PlpEncoded encoded = (PlpEncoded) CODECS.encode(TestByteBufAllocator.TEST, context, Parameters.in(type, value));
                boolean national = type == SqlServerType.NVARCHARMAX;
                assertThat(encoded.getFormalType()).isEqualTo(national ? "NVARCHAR(MAX)" : "VARCHAR(MAX)");
                ByteBuf chunk = encoded.chunked(() -> 1024).single().block();
                try {
                    assertThat(chunk.toString(national ? StandardCharsets.UTF_16LE : StandardCharsets.US_ASCII)).isEqualTo(text);
                } finally {
                    chunk.release();
                }
            }
        }
    }

    @Test
    void shouldEncodeNvarchar() {

        Collation collation = TestCollation.SQL_LATIN1_GENERAL_CP1_CI_AS;

        ByteBuf data = TestByteBufAllocator.TEST.buffer();
        Encode.uShort(data, 12);
        data.writeCharSequence("foobar", ServerCharset.UNICODE.charset());

        Encoded encoded = StringCodec.INSTANCE.encode(TestByteBufAllocator.TEST, RpcParameterContext.in(new RpcParameterContext.CharacterValueContext(collation, true)), "foobar");

        EncodedAssert.assertThat(encoded).isEncodedAs(expected ->
        {
            expected.writeShortLE(8000); // max size

            // collation windows-1252
            expected.writeByte(0x09);
            expected.writeByte(0x04);
            expected.writeByte(0xD0);
            expected.writeByte(0x00);
            expected.writeByte(0x34);

            expected.writeShortLE(12); // actual size

            expected.writeCharSequence("foobar", ServerCharset.UNICODE.charset());
        });
        assertThat(encoded.getFormalType()).isEqualTo("nvarchar(4000)");
    }

    @Test
    void shouldEncodeVarchar() {

        Collation collation = TestCollation.SQL_LATIN1_GENERAL_CP1_CI_AS;

        Encoded encoded = StringCodec.INSTANCE.encode(TestByteBufAllocator.TEST, RpcParameterContext.in(ValueContext.character(collation, false)), "foobar");

        EncodedAssert.assertThat(encoded).isEncodedAs(expected ->
        {
            expected.writeShortLE(8000); // max size

            // collation windows-1252
            expected.writeByte(0x09);
            expected.writeByte(0x04);
            expected.writeByte(0xD0);
            expected.writeByte(0x00);
            expected.writeByte(0x34);

            expected.writeShortLE(6); // actual size

            expected.writeCharSequence("foobar", ServerCharset.CP1252.charset());
        });
        assertThat(encoded.getFormalType()).isEqualTo("varchar(8000)");
    }

    @Test
    void shouldEncodeNullCharArray() {

        Encoded encoded = CODECS.encodeNull(TestByteBufAllocator.TEST, char[].class);

        assertThat(encoded.getDataType()).isEqualTo(TdsDataType.NVARCHAR);
        assertThat(encoded.getFormalType()).isEqualTo("nvarchar(4000)");
        EncodedAssert.assertThat(encoded).isEqualToHex("40 1f 00 00 00 00 00 ff ff");
    }

    @Test
    void shouldEncodeNull() {

        Encoded encoded = StringCodec.INSTANCE.encodeNull(TestByteBufAllocator.TEST);

        EncodedAssert.assertThat(encoded).isEqualToHex("40 1f 00 00 00 00 00 ff ff");
        assertThat(encoded.getFormalType()).isEqualTo("nvarchar(4000)");
    }

    @Test
    void shouldBeAbleToDecodeUuid() {

        TypeInformation type = builder().withMaxLength(16).withLengthStrategy(LengthStrategy.FIXEDLENTYPE).withPrecision(16).withServerType(SqlServerType.GUID).build();

        assertThat(StringCodec.INSTANCE.canDecode(ColumnUtil.createColumn(type), String.class)).isTrue();
        assertThat(StringCodec.CHAR_ARRAY.canDecode(ColumnUtil.createColumn(type), char[].class)).isFalse();
    }

    @Test
    void shouldDecodeUuid() {

        TypeInformation type = builder().withMaxLength(16).withLengthStrategy(LengthStrategy.FIXEDLENTYPE).withPrecision(16).withServerType(SqlServerType.GUID).build();
        ByteBuf buffer = HexUtils.decodeToByteBuf("F17B0DC7C7E5C54098C7A12F7E686724FD");

        String value = StringCodec.INSTANCE.decode(buffer, ColumnUtil.createColumn(type), String.class);

        assertThat(value).isEqualTo("C70D7BF1-E5C7-40C5-98C7-A12F7E686724");
    }

    @Test
    void shouldDistinguishNullAndEmptyCharacterValues() {

        TypeInformation type = builder().withServerType(SqlServerType.VARCHAR).withLengthStrategy(LengthStrategy.USHORTLENTYPE)
            .withMaxLength(20).withCharset(StandardCharsets.UTF_8).build();
        ByteBuf data = TestByteBufAllocator.TEST.buffer().writeShortLE(0xffff).writeShortLE(0);

        try {
            ByteBuf copy = data.duplicate();
            assertThatObject(CODECS.decode(copy, ColumnUtil.createColumn(type), CharBuffer.class)).isNull();
            assertThatObject(CODECS.decode(copy, ColumnUtil.createColumn(type), CharBuffer.class)).isEqualTo(CharBuffer.wrap(""));
            assertThat(CODECS.decode(data, ColumnUtil.createColumn(type), char[].class)).isNull();
            assertThat(CODECS.decode(data, ColumnUtil.createColumn(type), char[].class)).isEmpty();
        } finally {
            data.release();
        }
    }

    @Test
    void shouldDecodeVarchar() {

        TypeInformation type =
            builder().withMaxLength(50).withLengthStrategy(LengthStrategy.USHORTLENTYPE).withPrecision(50).withServerType(SqlServerType.VARCHAR).withCharset(ServerCharset.CP1252.charset()).build();

        ByteBuf data = TestByteBufAllocator.TEST.buffer();
        Encode.uShort(data, 6);
        data.writeCharSequence("foobar", ServerCharset.CP1252.charset());

        String value = StringCodec.INSTANCE.decode(data, ColumnUtil.createColumn(type), String.class);

        assertThat(value).isEqualTo("foobar");
    }

    @Test
    void shouldDecodeVarcharMax() {

        TypeInformation type =
            builder().withMaxLength(50).withLengthStrategy(LengthStrategy.PARTLENTYPE).withPrecision(50).withServerType(SqlServerType.VARCHAR).withCharset(ServerCharset.CP1252.charset()).build();

        ByteBuf data = TestByteBufAllocator.TEST.buffer();
        Encode.uLongLong(data, 6);
        Encode.asInt(data, 6);
        data.writeCharSequence("foobar", ServerCharset.CP1252.charset());

        String value = StringCodec.INSTANCE.decode(data, ColumnUtil.createColumn(type), String.class);

        assertThat(value).isEqualTo("foobar");
    }

    @Test
    void shouldDecodeVarcharMaxSplitCharacter() {

        TypeInformation type =
            builder().withMaxLength(50).withLengthStrategy(LengthStrategy.PARTLENTYPE).withPrecision(50).withServerType(SqlServerType.NVARCHARMAX).withCharset(StandardCharsets.UTF_16LE).build();

        ByteBuf data = HexUtils.decodeToByteBuf("62 00 00 00 00 00 00 00 " +
            "2d 00 00 00 " +
            "6c 00 65 00 61 00 6e 00 6e 00 65 00 2e 00 61 00 73 00 68 00 74 00 6f 00 6e 00 40 00 64 00 64 00 2d 00 70 00 75 00 62 00 2e 00 63 00 6f " +
            "35 00 00 00 " +
            "00 6d 00 2c 00 64 00 61 00 76 00 69 00 64 00 2e 00 6d 00 61 00 61 00 73 00 73 00 65 00 6e 00 40 00 64 00 64 00 2d 00 70 00 75 00 62 00 2e 00 63 00 6f 00 6d 00 " +
            "00 00 00 00");

        CharBuffer chars = CODECS.decode(data.duplicate(), ColumnUtil.createColumn(type), CharBuffer.class);
        char[] characters = CODECS.decode(data.duplicate(), ColumnUtil.createColumn(type), char[].class);
        String value = StringCodec.INSTANCE.decode(data, ColumnUtil.createColumn(type), String.class);

        assertThatObject(chars).isEqualTo(CharBuffer.wrap(value));
        assertThat(characters).isEqualTo(value.toCharArray());
        assertThat(value).isEqualTo("leanne.ashton@dd-pub.com,david.maassen@dd-pub.com");
    }

    @Test
    void shouldDecodeNvarchar() {

        TypeInformation type =
            builder().withMaxLength(100).withLengthStrategy(LengthStrategy.USHORTLENTYPE).withPrecision(50).withServerType(SqlServerType.VARCHAR).withCharset(ServerCharset.UNICODE.charset()).build();

        ByteBuf data = TestByteBufAllocator.TEST.buffer();
        Encode.uShort(data, 12);
        data.writeCharSequence("foobar", ServerCharset.UNICODE.charset());

        String value = StringCodec.INSTANCE.decode(data, ColumnUtil.createColumn(type), String.class);

        assertThat(value).isEqualTo("foobar");
    }

    @Test
    void shouldDecodeChar() {

        TypeInformation type =
            builder().withMaxLength(20).withLengthStrategy(LengthStrategy.USHORTLENTYPE).withServerType(SqlServerType.CHAR).withCharset(ServerCharset.CP1252.charset()).build();

        ByteBuf data = TestByteBufAllocator.TEST.buffer();
        Encode.uShort(data, 20);
        data.writeCharSequence("foobar              ", ServerCharset.CP1252.charset());

        String value = StringCodec.INSTANCE.decode(data, ColumnUtil.createColumn(type), String.class);

        assertThat(value).isEqualTo("foobar              ");
    }

    @Test
    void shouldDecodeText() {

        TypeInformation type =
            builder().withMaxLength(2147483647).withLengthStrategy(LengthStrategy.LONGLENTYPE).withServerType(SqlServerType.TEXT).withCharset(ServerCharset.CP1252.charset()).build();

        // Text value
        ByteBuf data = HexUtils.decodeToByteBuf("10 64" +
            "75 6D 6D 79 20 74 65 78 74 70 74 72 00 00 00 64" +
            "75 6D 6D 79 54 53 00 0B 00 00 00 6D 79 74 65 78" +
            "74 76 61 6C 75 65");

        String value = StringCodec.INSTANCE.decode(data, ColumnUtil.createColumn(type), String.class);

        assertThat(value).isEqualTo("mytextvalue");
    }

    @Test
    void shouldDecodeVarcharMaxWithUnknownLength() {

        TypeInformation type =
                builder().withMaxLength(50).withLengthStrategy(LengthStrategy.PARTLENTYPE).withPrecision(50).withServerType(SqlServerType.VARCHAR).withCharset(ServerCharset.CP1252.charset()).build();

        ByteBuf data = TestByteBufAllocator.TEST.buffer();
        PlpLength.unknown().encode(data);
        Encode.asInt(data, 6);
        data.writeCharSequence("foobar", ServerCharset.CP1252.charset());
        Encode.asInt(data, 0);

        String value = StringCodec.INSTANCE.decode(data, ColumnUtil.createColumn(type), String.class);

        assertThat(value).isEqualTo("foobar");
    }
}
