/*
 * Copyright 2026 the original author or authors.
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

import io.netty.buffer.UnpooledByteBufAllocator;
import io.netty.buffer.UnpooledHeapByteBuf;
import io.r2dbc.mssql.client.Client;
import io.r2dbc.mssql.client.ConnectionContext;
import io.r2dbc.mssql.client.Conversation;
import io.r2dbc.mssql.message.Message;
import io.r2dbc.mssql.message.token.ColumnMetadataToken;
import io.r2dbc.mssql.message.token.DoneToken;
import io.r2dbc.mssql.message.token.RowToken;
import io.r2dbc.mssql.message.token.RowTokenFactory;
import io.r2dbc.mssql.util.TestByteBufAllocator;
import org.junit.jupiter.api.Test;
import org.reactivestreams.Publisher;
import reactor.core.publisher.Flux;
import reactor.core.scheduler.Schedulers;

import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Function;

import static io.r2dbc.mssql.util.Await.await;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Unit tests for releasing rows of {@link MssqlResult results} that get canceled from another thread.
 */
class StatementCancellationUnitTests {

    @Test
    void simpleStatementShouldReleaseRowsWhenCancelledFromAnotherThread() {
        assertRowsReleased(client -> new SimpleMssqlStatement(client, new TestConnectionOptions(), "SELECT").fetchSize(0).execute());
    }

    @Test
    void singleBindingShouldReleaseRowsWhenCancelledFromAnotherThread() {
        assertRowsReleased(client -> new ParametrizedMssqlStatement(client, new TestConnectionOptions(), "SELECT @id").fetchSize(0).bind("id", 1).execute());
    }

    @Test
    void multipleBindingsShouldReleaseRowsWhenCancelledFromAnotherThread() {
        assertRowsReleased(client -> new ParametrizedMssqlStatement(client, new TestConnectionOptions(), "SELECT @id").fetchSize(0).bind("id", 1).add().bind("id", 2).execute());
    }

    @SuppressWarnings("unchecked")
    static void assertRowsReleased(Function<Client, Flux<MssqlResult>> execute) {

        AtomicLong created = new AtomicLong();

        AtomicLong released = new AtomicLong();

        Client client = mock(Client.class);
        when(client.getByteBufAllocator()).thenReturn(TestByteBufAllocator.TEST);
        when(client.getContext()).thenReturn(new ConnectionContext());
        when(client.execute(any(Publisher.class))).thenAnswer(it -> it.getArgument(0));
        when(client.exchange(any(Publisher.class), any(Conversation.class))).thenAnswer(invocation -> {
            int count = 500 + ThreadLocalRandom.current().nextInt(500);
            return Flux.<Message>just(ColumnMetadataToken.create(SimpleMssqlStatementUnitTests.COLUMNS))
                .concatWith(Flux.range(0, count).map(ignore -> row(created, released)))
                .concatWith(Flux.just(DoneToken.create(count)))
                .subscribeOn(Schedulers.single());
        });

        for (int i = 0; i < 500; i++) {
            ThreadLocalRandom random = ThreadLocalRandom.current();
            execute.apply(client)
                .flatMap(result -> result.map((row, metadata) -> 1))
                .publishOn(Schedulers.boundedElastic(), 1 + random.nextInt(32))
                .take(1 + random.nextInt(500))
                .blockLast();
        }

        await().until(() -> created.get() - released.get(), lost -> lost == 0);
    }

    static RowToken row(AtomicLong created, AtomicLong released) {

        created.incrementAndGet();

        return RowTokenFactory.create(new UnpooledHeapByteBuf(UnpooledByteBufAllocator.DEFAULT, 1, 1) {

            @Override
            protected void deallocate() {
                released.incrementAndGet();
                super.deallocate();
            }

        });
    }

}
