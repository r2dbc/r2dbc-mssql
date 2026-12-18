/*
 * Copyright 2019 the original author or authors.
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

package io.r2dbc.mssql;

import io.netty.buffer.ByteBuf;
import io.r2dbc.mssql.client.ConnectionContext;
import io.r2dbc.mssql.codec.DefaultCodecs;
import io.r2dbc.mssql.message.Message;
import io.r2dbc.mssql.message.token.Column;
import io.r2dbc.mssql.message.token.ColumnMetadataToken;
import io.r2dbc.mssql.message.token.DoneToken;
import io.r2dbc.mssql.message.token.ErrorToken;
import io.r2dbc.mssql.message.token.ReturnValue;
import io.r2dbc.mssql.message.token.RowToken;
import io.r2dbc.mssql.util.TestByteBufAllocator;
import io.r2dbc.mssql.util.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import reactor.core.publisher.Flux;
import reactor.test.StepVerifier;
import reactor.test.publisher.TestPublisher;

import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Unit tests for {@link DefaultMssqlResult}.
 *
 * @author Mark Paluch
 */
class MssqlResultUnitTests {

    private final Column[] columns = {new Column(0, "value", Types.integer())};

    @Test
    void shouldCompleteAfterLastRequestedRow() {

        Flux<Message> messages = Flux.<Message>just(ColumnMetadataToken.create(this.columns), row(42), DoneToken.create(0)).hide();
        MssqlResult result = DefaultMssqlResult.toResult("", new ConnectionContext(), new DefaultCodecs(), messages, false);

        result.map((row, metadata) -> row.get(0, Integer.class))
            .as(rows -> StepVerifier.create(rows, 1))
            .expectNext(42)
            .expectComplete()
            .verify(Duration.ofSeconds(1));
    }

    @Test
    void shouldReleaseUnrequestedRowOnCancel() {

        TestPublisher<Message> messages = TestPublisher.create();
        MssqlResult result = DefaultMssqlResult.toResult("", new ConnectionContext(), new DefaultCodecs(), messages.flux(), false);
        RowToken pending = row(12);
        AtomicInteger mapped = new AtomicInteger();

        result.map((row, metadata) -> mapped.incrementAndGet())
            .as(rows -> StepVerifier.create(rows, 1))
            .then(() -> messages.next(ColumnMetadataToken.create(this.columns), row(11)))
            .expectNext(1)
            .then(() -> messages.next(pending))
            .thenCancel()
            .verify();

        assertThat(mapped.get()).isEqualTo(1);
        assertThat(pending.refCnt()).isZero();
    }

    private RowToken row(int value) {

        ByteBuf buffer = TestByteBufAllocator.TEST.buffer().writeByte(4).writeIntLE(value);
        try {
            return RowToken.decode(buffer, this.columns);
        } finally {
            buffer.release();
        }
    }

    @Test
    void shouldReleaseUnrequestedOutParametersOnCancel() {

        ByteBuf data = TestByteBufAllocator.TEST.buffer().writeByte(4).writeIntLE(42);
        ReturnValue pending = new ReturnValue(6, "@out", 0, Types.integer(), data);
        TestPublisher<Message> messages = TestPublisher.create();
        MssqlResult result = DefaultMssqlResult.toResult("", new ConnectionContext(), new DefaultCodecs(), messages.flux(), true);
        AtomicInteger mapped = new AtomicInteger();

        Flux.from(result.map(readable -> mapped.incrementAndGet()))
            .as(rows -> StepVerifier.create(rows, 1))
            .then(() -> messages.next(ColumnMetadataToken.create(this.columns), row(11)))
            .expectNext(1)
            .then(() -> messages.emit(pending, DoneToken.create(0)))
            .thenCancel()
            .verify();

        assertThat(mapped.get()).isEqualTo(1);
        assertThat(pending.refCnt()).isZero();
    }

    @Test
    void mapReleasesUnconsumedReturnValues() {

        ByteBuf data = TestByteBufAllocator.TEST.buffer();
        data.writeBytes(new byte[]{(byte) 0x4, 0x42, 0, 0, 0});
        ReturnValue returnValue = new ReturnValue(6, "@out", 0, Types.integer(), data);

        MssqlResult result = DefaultMssqlResult.toResult("", new ConnectionContext(), new DefaultCodecs(),
                Flux.just(returnValue, DoneToken.create(0)), true);

        result.map((row, metadata) -> row)
                .as(StepVerifier::create)
                .verifyComplete();

        assertThat(returnValue.refCnt()).isZero();
    }

    @ParameterizedTest
    @MethodSource("factories")
    void shouldEmitErrorSignalInOrder(ResultFactory factory) {

        ErrorToken error = new ErrorToken(0, 0, Byte.MIN_VALUE, Byte.MIN_VALUE, "foo", "", "", 0);
        DoneToken done = DoneToken.create(0);

        MssqlResult countThenError = factory.create(Flux.just(done, error));

        countThenError.getRowsUpdated()
            .as(StepVerifier::create)
            .expectError()
            .verify();

        MssqlResult errorThenCount = factory.create(Flux.just(error, done));

        errorThenCount.getRowsUpdated()
            .as(StepVerifier::create)
            .expectError()
            .verify();
    }

    static List<ResultFactory> factories() {

        return Arrays.asList(new ResultFactory() {

            @Override
            MssqlResult create(Flux<Message> messages) {
                return DefaultMssqlResult.toResult("", new ConnectionContext(), new DefaultCodecs(), messages, false);
            }

            @Override
            public String toString() {
                return "DefaultMssqlResult";
            }
        }, new ResultFactory() {

            @Override
            MssqlResult create(Flux<Message> messages) {
                return MssqlSegmentResult.toResult("", new ConnectionContext(), new DefaultCodecs(), messages, false);
            }

            @Override
            public String toString() {
                return "MssqlSegmentResult";
            }
        });
    }

    static abstract class ResultFactory {

        abstract MssqlResult create(Flux<Message> messages);

    }

}
