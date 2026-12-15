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

import io.r2dbc.mssql.util.IntegrationTestSupport;
import io.r2dbc.spi.Blob;
import org.junit.jupiter.api.Test;
import org.reactivestreams.Publisher;
import reactor.core.Disposable;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.concurrent.atomic.AtomicInteger;

import static io.r2dbc.mssql.util.Await.await;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Integration tests for discarding {@link Blob} parameters of cancelled or failed statements.
 */
class LobCancellationIntegrationTests extends IntegrationTestSupport {

    @Test
    void shouldDiscardUnsentBlobWhenConnectionCloses() {

        MssqlConnection connection = connectionFactory.create().block();
        TrackedBlob blob = new TrackedBlob(Duration.ZERO);

        connection.createStatement("WAITFOR DELAY '00:00:01'").execute().flatMap(MssqlResult::getRowsUpdated).subscribe(null, e -> {
        });
        connection.createStatement("SELECT @b").bind("b", blob).execute().flatMap(MssqlResult::getRowsUpdated).subscribe(null, e -> {
        });
        connection.close().block();

        await().until(blob.discarded::get, discarded -> discarded == 1);
        assertThat(blob.subscribed).hasValue(0);
    }

    @Test
    void shouldDiscardOnlyBlobsOfBindingsNotSentWhenCancelled() {

        TrackedBlob first = new TrackedBlob(Duration.ofMillis(300));
        TrackedBlob second = new TrackedBlob(Duration.ZERO);

        Disposable subscription = connection.createStatement("SELECT @b").bind("b", first).add().bind("b", second).execute().flatMap(MssqlResult::getRowsUpdated).subscribe();
        await().until(first.subscribed::get, subscribed -> subscribed == 1);
        subscription.dispose();

        await().until(first.completed::get, completed -> completed == 1);
        await().until(second.discarded::get, discarded -> discarded == 1);
        assertThat(first.discarded).hasValue(0);
        assertThat(second.subscribed).hasValue(0);
    }

    @Test
    void shouldSendFirstBindingWhenCancelledWhileQueued() {

        connection.createStatement("DROP TABLE IF EXISTS lob_cancellation").execute().flatMap(MssqlResult::getRowsUpdated).blockLast();
        connection.createStatement("CREATE TABLE lob_cancellation (id int)").execute().flatMap(MssqlResult::getRowsUpdated).blockLast();

        connection.createStatement("WAITFOR DELAY '00:00:01'").execute().flatMap(MssqlResult::getRowsUpdated).subscribe();
        connection.createStatement("INSERT INTO lob_cancellation VALUES (@id)").bind("id", 1).add().bind("id", 2).execute().flatMap(MssqlResult::getRowsUpdated).subscribe().dispose();

        await().until(() -> connection.createStatement("SELECT id FROM lob_cancellation").execute()
            .flatMap(result -> result.map((row, metadata) -> row.get(0, Integer.class))).collectList().block(), ids -> ids.size() == 1 && ids.get(0) == 1);
    }

    static class TrackedBlob implements Blob {

        final AtomicInteger subscribed = new AtomicInteger();

        final AtomicInteger completed = new AtomicInteger();

        final AtomicInteger discarded = new AtomicInteger();

        private final Duration delay;

        TrackedBlob(Duration delay) {
            this.delay = delay;
        }

        @Override
        public Publisher<ByteBuffer> stream() {
            return Flux.range(0, 4).delayElements(this.delay).map(ignore -> ByteBuffer.wrap(new byte[]{1, 2, 3, 4}))
                .doOnSubscribe(ignore -> this.subscribed.incrementAndGet())
                .doOnComplete(this.completed::incrementAndGet);
        }

        @Override
        public Publisher<Void> discard() {
            return Mono.fromRunnable(this.discarded::incrementAndGet);
        }

    }

}
