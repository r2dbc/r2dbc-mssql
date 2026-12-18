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

import io.r2dbc.mssql.util.IntegrationTestSupport;
import io.r2dbc.spi.ColumnMetadata;
import io.r2dbc.spi.R2dbcException;
import io.r2dbc.spi.Result;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;
import reactor.util.function.Tuples;

import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Integration tests for multiple active subscriptions.
 *
 * @author Mark Paluch
 */
class ConcurrentAccessIntegrationTests extends IntegrationTestSupport {

    @Test
    void shouldNotLeaveAnInsertedRowAfterQueuedTimeout() throws Exception {

        MssqlConnection session = connectionFactory.create().block(Duration.ofSeconds(5));
        try {
            session.createStatement("CREATE TABLE #writes (id int); SET XACT_ABORT ON").execute()
                .concatMap(Result::getRowsUpdated).then(session.beginTransaction()).block(Duration.ofSeconds(5));

            CompletableFuture<List<Long>> inserts = session.createStatement("IF @id = 1 WAITFOR DELAY '00:00:04'; ELSE INSERT INTO #writes VALUES (@id)")
                .bind("id", 1).add().bind("id", 2).execute().collectList().flatMapMany(Flux::fromIterable)
                .concatMap(result -> result.getRowsUpdated().onErrorReturn(R2dbcException.class, -1L), 1)
                .collectList().toFuture();

            Thread.sleep(250);
            session.setStatementTimeout(Duration.ofMillis(200)).block();
            session.createStatement("SELECT 17").execute().flatMap(Result::getRowsUpdated)
                .then().onErrorResume(error -> Mono.empty()).block(Duration.ofSeconds(2));
            session.setStatementTimeout(Duration.ZERO).block();
            inserts.get(6, TimeUnit.SECONDS);

            String state = session.createStatement("SELECT CONCAT(@@TRANCOUNT, '/', (SELECT COUNT(*) FROM #writes))").execute()
                .flatMap(result -> result.map((row, metadata) -> row.get(0, String.class))).blockLast();

            assertThat(state).endsWith("/0");
        } finally {
            session.close().block(Duration.ofSeconds(5));
        }
    }

    @Test
    void shouldCompleteSetterRequestedWhileConsumingBindings() {

        MssqlConnection session = connectionFactory.create().block(Duration.ofSeconds(5));
        try {
            session.createStatement("CREATE TABLE #nested (id int)").execute()
                .concatMap(Result::getRowsUpdated)
                .thenMany(session.createStatement("INSERT INTO #nested VALUES (@id)")
                    .bind("id", 1).add().bind("id", 2).execute())
                .concatMap(result -> result.getRowsUpdated()
                    .flatMap(count -> session.setLockWaitTimeout(Duration.ofSeconds(1)).thenReturn(count)), 0)
                .as(StepVerifier::create).expectNext(1L, 1L).expectComplete().verify(Duration.ofSeconds(3));
        } finally {
            session.close().block(Duration.ofSeconds(5));
        }
    }

    @Test
    void shouldFinishAllBindingsBeforeQueuedRollback() {

        connection.createStatement("CREATE TABLE #writes (id int)").execute()
            .flatMap(Result::getRowsUpdated).then(connection.beginTransaction())
            .as(StepVerifier::create).verifyComplete();

        Flux<Long> inserts = connection.createStatement("INSERT INTO #writes VALUES (@id)")
            .bind("id", 1).add().bind("id", 2).add().bind("id", 3)
            .execute().concatMap(Result::getRowsUpdated);

        Flux.merge(inserts, connection.rollbackTransaction())
            .as(StepVerifier::create).expectNext(1L, 1L, 1L).expectComplete().verify(Duration.ofSeconds(10));

        connection.createStatement("SELECT COUNT(*), @@TRANCOUNT FROM #writes").execute()
            .concatMap(result -> result.map((row, metadata) -> Tuples.of(row.get(0, Integer.class), row.get(1, Integer.class))))
            .as(StepVerifier::create).expectNext(Tuples.of(0, 0)).verifyComplete();
    }

    @Test
    void shouldStopMappingOnCancellationAndReuseConnection() {

        AtomicInteger mapped = new AtomicInteger();
        connection.createStatement("SELECT TOP (1024) @v FROM sys.all_objects a CROSS JOIN sys.all_objects b")
            .bind("v", 7).add().bind("v", 8).execute()
            .concatMap(result -> result.map((row, metadata) -> {
                mapped.incrementAndGet();
                return row.get(0, Integer.class);
            }))
            .take(1)
            .concatWith(Flux.defer(() -> connection.createStatement("SELECT 42").execute()
                .concatMap(result -> result.map((row, metadata) -> row.get(0, Integer.class)))))
            .as(StepVerifier::create).expectNext(7, 42).expectComplete().verify(Duration.ofSeconds(10));

        assertThat(mapped.get()).isEqualTo(1);
    }

    @Test
    void shouldSerializeMultipleActiveSubscriptions() {

        createTable(connection);
        connection.beginTransaction().as(StepVerifier::create).verifyComplete();

        Flux<Long> insertOne = insertRecord(connection, 1);
        Flux<Long> insertTwo = insertRecord(connection, 2);
        Flux<Long> insertThree = insertRecord(connection, 3);

        Flux.merge(insertOne, insertTwo, insertThree).as(StepVerifier::create).expectNextCount(3).verifyComplete();

        connection.commitTransaction().as(StepVerifier::create).verifyComplete();

        connection.createStatement("SELECT * FROM r2dbc_example ORDER BY first_name")
            .execute()
            .flatMap(it -> it.map((row, rowMetadata) -> {

                Map<String, Object> values = new LinkedHashMap<>();

                for (ColumnMetadata column : rowMetadata.getColumnMetadatas()) {
                    values.put(column.getName(), row.get(column.getName()));
                }

                return values;
            }))
            .as(StepVerifier::create)
            .expectNextCount(3)
            .verifyComplete();
    }

    private void createTable(MssqlConnection connection) {

        connection.createStatement("DROP TABLE r2dbc_example").execute()
            .flatMap(MssqlResult::getRowsUpdated)
            .onErrorResume(e -> Mono.empty())
            .thenMany(connection.createStatement("CREATE TABLE r2dbc_example (" +
                "id int PRIMARY KEY, " +
                "first_name varchar(255), " +
                "last_name varchar(255))")
                .execute().flatMap(MssqlResult::getRowsUpdated).then())
            .as(StepVerifier::create)
            .verifyComplete();
    }

    private Flux<Long> insertRecord(MssqlConnection connection, int id) {

        return connection.createStatement("INSERT INTO r2dbc_example VALUES(@id, @firstname, @lastname)")
            .bind("id", id)
            .bind("firstname", "Walter")
            .bind("lastname", "White")
            .execute()
            .flatMap(Result::getRowsUpdated);
    }
}
