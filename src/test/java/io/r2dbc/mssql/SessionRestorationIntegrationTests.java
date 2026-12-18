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

import io.r2dbc.mssql.api.MssqlTransactionDefinition;
import io.r2dbc.mssql.util.IntegrationTestSupport;
import io.r2dbc.spi.IsolationLevel;
import io.r2dbc.spi.R2dbcException;
import io.r2dbc.spi.Result;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;

class SessionRestorationIntegrationTests extends IntegrationTestSupport {

    private final MssqlConnection session = connectionFactory.create().block(Duration.ofSeconds(10));

    @AfterEach
    void closeSession() {
        session.close().block(Duration.ofSeconds(10));
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void shouldRestoreSessionBeforeTransactionCompletion(boolean commit) {

        beginWithOverrides()
            .then(commit ? session.commitTransaction() : session.rollbackTransaction())
            .then(Mono.fromSupplier(session::getTransactionIsolationLevel))
            .as(StepVerifier::create).expectNext(IsolationLevel.READ_COMMITTED)
            .expectComplete().verify(Duration.ofSeconds(10));

        assertSessionDefaults();
    }

    @Test
    void shouldRestoreSessionAfterServerRollbackBeforeRecovery() {

        beginWithOverrides()
            .thenMany(session.createStatement("ROLLBACK TRANSACTION; RAISERROR ('rolled back', 16, 1)").execute())
            .concatMap(Result::getRowsUpdated)
            .then(Mono.<Void>error(new AssertionError("Expected rollback error")))
            .onErrorResume(R2dbcException.class, error -> session.beginTransaction())
            .then(Mono.fromSupplier(session::getTransactionIsolationLevel))
            .as(StepVerifier::create).expectNext(IsolationLevel.READ_COMMITTED)
            .expectComplete().verify(Duration.ofSeconds(10));

        session.commitTransaction().as(StepVerifier::create).verifyComplete();
        assertSessionDefaults();
    }

    @Test
    void shouldRestoreIsolationBeforeStartingRecoveryTransaction() {

        session.beginTransaction(IsolationLevel.SERIALIZABLE)
            .thenMany(session.createStatement("RAISERROR ('failed', 16, 1); ROLLBACK TRANSACTION").execute())
            .concatMap(Result::getRowsUpdated, 1)
            .then(Mono.<Void>error(new AssertionError("Expected statement failure")))
            .onErrorResume(R2dbcException.class, error -> session.beginTransaction(session.getTransactionIsolationLevel()))
            .thenMany(session.createStatement("SELECT transaction_isolation_level FROM sys.dm_exec_sessions WHERE session_id = @@SPID").execute())
            .concatMap(result -> result.map((row, metadata) -> row.get(0, Integer.class)))
            .as(StepVerifier::create).expectNext(2).expectComplete().verify(Duration.ofSeconds(5));
    }

    @Test
    void shouldPreserveLockTimeoutSetAfterRollback() {

        beginWithOverrides()
            .thenMany(session.createStatement("ROLLBACK TRANSACTION; SET LOCK_TIMEOUT 3000").execute())
            .concatMap(Result::getRowsUpdated)
            .then(getLockTimeout())
            .as(StepVerifier::create).expectNext(3000).expectComplete().verify(Duration.ofSeconds(4));
    }

    @Test
    void shouldDeferRestorationUntilReplacementTransactionEnds() {

        beginWithOverrides()
            .thenMany(session.createStatement("ROLLBACK TRANSACTION; BEGIN TRANSACTION; SET LOCK_TIMEOUT 3000").execute())
            .concatMap(Result::getRowsUpdated)
            .then(getLockTimeout())
            .as(StepVerifier::create).expectNext(3000).expectComplete().verify(Duration.ofSeconds(10));

        session.rollbackTransaction().as(StepVerifier::create).verifyComplete();
        assertSessionDefaults();
    }

    @Test
    void shouldPreserveSettingsAfterRollbackWhenResultIsCancelled() {

        session.beginTransaction(MssqlTransactionDefinition.from(IsolationLevel.SERIALIZABLE).lockTimeout(Duration.ofSeconds(1)))
            .thenMany(session.createStatement("SELECT 17; ROLLBACK TRANSACTION; SET TRANSACTION ISOLATION LEVEL REPEATABLE READ; SET LOCK_TIMEOUT 3000").execute())
            .concatMap(result -> result.map((row, metadata) -> row.get(0, Integer.class)), 1)
            .take(1)
            .as(StepVerifier::create).expectNext(17).verifyComplete();

        Integer timeout = getLockTimeout().block(Duration.ofSeconds(4));
        Integer isolation = session.createStatement("SELECT transaction_isolation_level FROM sys.dm_exec_sessions WHERE session_id = @@SPID")
            .execute().concatMap(result -> result.map((row, metadata) -> row.get(0, Integer.class))).single().block(Duration.ofSeconds(4));

        assertThat(timeout).isEqualTo(3000);
        assertThat(isolation).isEqualTo(3);
        assertThat(session.getTransactionIsolationLevel()).isEqualTo(IsolationLevel.REPEATABLE_READ);
    }

    @Test
    void shouldRestoreAfterCancellationWhileDrainingRollback() {

        beginWithOverrides()
            .thenMany(session.createStatement("SELECT 7; ROLLBACK TRANSACTION").execute())
            .concatMap(result -> result.map((row, metadata) -> row.get(0, Integer.class)))
            .take(1)
            .concatWith(getLockTimeout())
            .as(StepVerifier::create).expectNext(7, 5000).expectComplete().verify(Duration.ofSeconds(10));

        assertSessionDefaults();
    }

    @Test
    void shouldRestoreBeforeImplicitTransactionStarts() {

        beginWithOverrides()
            .thenMany(session.createStatement("ROLLBACK TRANSACTION").execute())
            .concatMap(Result::getRowsUpdated)
            .then(session.setAutoCommit(false))
            .thenMany(session.createStatement("SELECT @@LOCK_TIMEOUT FROM sys.dm_exec_sessions WHERE session_id = @@SPID").execute())
            .concatMap(result -> result.map((row, metadata) -> row.get(0, Integer.class)))
            .as(StepVerifier::create).expectNext(5000).expectComplete().verify(Duration.ofSeconds(10));

        session.setAutoCommit(true).as(StepVerifier::create).verifyComplete();
        assertSessionDefaults();
    }

    @Test
    void shouldHonorNewDefaultsWhileRestorationIsDeferred() {

        beginWithOverrides()
            .thenMany(session.createStatement("ROLLBACK TRANSACTION; BEGIN TRANSACTION").execute())
            .concatMap(Result::getRowsUpdated)
            .then(session.setLockWaitTimeout(Duration.ofSeconds(7)))
            .then(session.setTransactionIsolationLevel(IsolationLevel.REPEATABLE_READ))
            .then(session.commitTransaction())
            .then(getLockTimeout())
            .as(StepVerifier::create).expectNext(7000).expectComplete().verify(Duration.ofSeconds(10));

        assertThat(session.getTransactionIsolationLevel()).isEqualTo(IsolationLevel.REPEATABLE_READ);
    }

    private Mono<Void> beginWithOverrides() {
        return session.setLockWaitTimeout(Duration.ofSeconds(5))
            .then(session.beginTransaction(MssqlTransactionDefinition.from(IsolationLevel.SERIALIZABLE)
                .lockTimeout(Duration.ofSeconds(1))));
    }

    private Mono<Integer> getLockTimeout() {
        return session.createStatement("SELECT @@LOCK_TIMEOUT").execute()
            .concatMap(it -> it.map((row, metadata) -> row.get(0, Integer.class))).single();
    }

    private void assertSessionDefaults() {
        assertThat(session.getTransactionIsolationLevel()).isEqualTo(IsolationLevel.READ_COMMITTED);
        session.createStatement("SELECT transaction_isolation_level FROM sys.dm_exec_sessions WHERE session_id = @@SPID")
            .execute().concatMap(it -> it.map((row, metadata) -> row.get(0, Integer.class)))
            .as(StepVerifier::create).expectNext(2).verifyComplete();
        getLockTimeout().as(StepVerifier::create).expectNext(5000).verifyComplete();
    }

}
