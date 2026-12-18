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

package io.r2dbc.mssql;

import io.netty.util.ReferenceCountUtil;
import io.netty.util.ReferenceCounted;
import io.r2dbc.mssql.api.MssqlTransactionDefinition;
import io.r2dbc.mssql.client.Client;
import io.r2dbc.mssql.client.ConnectionContext;
import io.r2dbc.mssql.client.TransactionStatus;
import io.r2dbc.mssql.message.Message;
import io.r2dbc.mssql.message.token.AbstractDoneToken;
import io.r2dbc.mssql.util.Assert;
import io.r2dbc.mssql.util.Operators;
import io.r2dbc.spi.Connection;
import io.r2dbc.spi.IsolationLevel;
import io.r2dbc.spi.Option;
import io.r2dbc.spi.TransactionDefinition;
import io.r2dbc.spi.ValidationDepth;
import org.reactivestreams.Subscription;
import reactor.core.CoreSubscriber;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.util.Logger;
import reactor.util.Loggers;

import java.time.Duration;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.regex.Pattern;

/**
 * {@link Connection} to a Microsoft SQL Server.
 *
 * @author Mark Paluch
 * @author Hebert Coelho
 * @author Nayan Hajratwala
 * @see MssqlConnection
 * @see MssqlResult
 * @see MssqlException
 * @see ErrorDetails
 */
public final class MssqlConnection implements Connection {

    private static final Pattern IDENTIFIER_PATTERN = Pattern.compile("[\\d\\w_]{1,32}");

    private static final Pattern IDENTIFIER128_PATTERN = Pattern.compile("[\\d\\w_]{1,128}");

    private static final Logger logger = Loggers.getLogger(MssqlConnection.class);

    private final Client client;

    private final MssqlConnectionMetadata metadata;

    private final ConnectionContext context;

    private final ConnectionOptions connectionOptions;

    private final Flux<Long> validationQuery;

    private volatile boolean autoCommit;

    private volatile IsolationLevel isolationLevel;

    private IsolationLevel configuredIsolationLevel = IsolationLevel.READ_COMMITTED;

    private long configuredLockWaitTimeout = -1;

    MssqlConnection(Client client, MssqlConnectionMetadata connectionMetadata, ConnectionOptions connectionOptions) {

        this.client = Assert.requireNonNull(client, "Client must not be null");
        this.metadata = connectionMetadata;
        this.context = client.getContext();
        this.connectionOptions = Assert.requireNonNull(connectionOptions, "ConnectionOptions must not be null");

        TransactionStatus transactionStatus = client.getTransactionStatus();
        this.autoCommit = transactionStatus == TransactionStatus.AUTO_COMMIT;
        this.isolationLevel = IsolationLevel.READ_COMMITTED;
        this.validationQuery = new SimpleMssqlStatement(this.client, connectionOptions, "SELECT 1").fetchSize(0).execute().flatMap(MssqlResult::getRowsUpdated);
    }

    @Override
    public Mono<Void> beginTransaction() {
        return beginTransaction(EmptyTransactionDefinition.INSTANCE);
    }

    @Override
    public Mono<Void> beginTransaction(TransactionDefinition transactionDefinition) {

        Assert.requireNonNull(transactionDefinition, "Transaction definition must not be null");

        return useTransactionStatus(tx -> {

            if (tx == TransactionStatus.STARTED) {
                logger.debug(this.context.getMessage("Skipping begin transaction because status is [{}]"), tx);
                return Mono.empty();
            }

            String name = transactionDefinition.getAttribute(MssqlTransactionDefinition.NAME);
            String mark = transactionDefinition.getAttribute(MssqlTransactionDefinition.MARK);
            IsolationLevel isolationLevel = transactionDefinition.getAttribute(MssqlTransactionDefinition.ISOLATION_LEVEL);
            Duration lockWaitTime = transactionDefinition.getAttribute(MssqlTransactionDefinition.LOCK_WAIT_TIMEOUT);

            StringBuilder builder = new StringBuilder();

            if (!this.autoCommit) {
                builder.append("SET IMPLICIT_TRANSACTIONS OFF;");
            }
            builder.append("BEGIN TRANSACTION");
            if (name != null) {
                String nameToUse = sanitize(name, 32);
                Assert.isTrue(IDENTIFIER_PATTERN.matcher(nameToUse).matches(), "Transaction names must contain only characters and numbers and must not exceed 32 characters");
                builder.append(" ").append(nameToUse);

                if (mark != null) {
                    String markToUse = sanitize(mark, 128);
                    Assert.isTrue(IDENTIFIER128_PATTERN.matcher(markToUse.substring(0, Math.min(128, markToUse.length()))).matches(), "Transaction names must contain only characters and numbers and" +
                            " must not exceed 128 characters");
                    builder.append(' ').append("WITH MARK '").append(markToUse).append("'");
                }
            }
            builder.append(';');

            if (!this.autoCommit) {
                builder.append("SET IMPLICIT_TRANSACTIONS ON;");
            }

            if (isolationLevel != null) {
                builder.append(renderSetIsolationLevel(isolationLevel)).append(';');
            }

            if (lockWaitTime != null) {
                builder.append("SET LOCK_TIMEOUT ").append(lockWaitTime.isNegative() ? "-1" : lockWaitTime.toMillis()).append(';');
            }

            logger.debug(this.context.getMessage("Beginning transaction from status [{}]"), tx);

            if (isolationLevel != null || lockWaitTime != null) {
                this.client.restoreAtTransactionEnd(Mono.defer(() -> restoreSettings(isolationLevel != null, lockWaitTime != null)));
            }

            Mono<Void> begin = exchange(builder.toString());
            if (!this.autoCommit) {
                begin = begin.onErrorResume(failure -> exchange("SET IMPLICIT_TRANSACTIONS ON;")
                    .onErrorResume(recoveryFailure -> this.client.close())
                    .then(Mono.error(failure)));
            }

            return begin.doOnSuccess(unused -> {
                if (isolationLevel != null) {
                    this.isolationLevel = isolationLevel;
                }
            });
        });
    }

    /**
     * Cancel an ongoing request.
     *
     * @return
     */
    Mono<Void> cancel() {
        return this.client.attention();
    }

    @Override
    public Mono<Void> close() {
        return this.client.close();
    }

    @Override
    public Mono<Void> commitTransaction() {

        return useTransactionStatus(tx -> {

            if (tx != TransactionStatus.STARTED) {
                logger.debug(this.context.getMessage("Skipping commit transaction because status is [{}]"), tx);
                return Mono.empty();
            }

            logger.debug(this.context.getMessage("Committing transaction with status [{}]"), tx);

            return exchange("IF @@TRANCOUNT > 0 COMMIT TRANSACTION;");
        });
    }

    private Mono<Void> restoreSettings(boolean isolation, boolean lockWaitTimeout) {

        StringBuilder sql = new StringBuilder();
        if (isolation) {
            sql.append(renderSetIsolationLevel(this.configuredIsolationLevel)).append(';');
        }
        if (lockWaitTimeout) {
            sql.append("SET LOCK_TIMEOUT ").append(this.configuredLockWaitTimeout).append(';');
        }

        return exchange(sql.toString()).doOnSuccess(ignore -> this.isolationLevel = this.configuredIsolationLevel);
    }

    @Override
    public MssqlBatch createBatch() {
        return new MssqlBatch(this.client, this.connectionOptions);
    }

    @Override
    public Mono<Void> createSavepoint(String name) {

        Assert.requireNonNull(name, "Savepoint name must not be null");

        String nameToUse = sanitize(name, 32);
        Assert.isTrue(IDENTIFIER_PATTERN.matcher(nameToUse).matches(), "Save point names must contain only characters and numbers and must not exceed 32 characters");

        return useTransactionStatus(tx -> {

            logger.debug(this.context.getMessage("Creating savepoint [{}] for transaction with status [{}]"), nameToUse, tx);

            if (tx == TransactionStatus.STARTED) {
                return exchange("SAVE TRAN " + nameToUse + ";");
            }

            if (this.autoCommit) {
                logger.debug(this.context.getMessage("Setting auto-commit mode to [false]"));
            }

            return exchange(String.format("SET IMPLICIT_TRANSACTIONS ON; IF @@TRANCOUNT = 0 BEGIN BEGIN TRAN IF @@TRANCOUNT = 2 COMMIT TRAN END SAVE TRAN %s;", nameToUse)).doOnSuccess(ignore -> {
                this.autoCommit = false;
            });
        });
    }

    @Override
    public MssqlStatement createStatement(String sql) {

        Assert.requireNonNull(sql, "SQL must not be null");
        logger.debug(this.context.getMessage("Creating statement for SQL: [{}]"), sql);

        if (ParametrizedMssqlStatement.supports(sql)) {
            return new ParametrizedMssqlStatement(this.client, this.connectionOptions, sql);
        }

        return new SimpleMssqlStatement(this.client, this.connectionOptions, sql);
    }

    @Override
    public Mono<Void> releaseSavepoint(String name) {

        Assert.requireNonNull(name, "Savepoint name must not be null");
        return Mono.empty();
    }

    @Override
    public Mono<Void> rollbackTransaction() {

        return useTransactionStatus(tx -> {

            if (tx != TransactionStatus.STARTED && tx != TransactionStatus.EXPLICIT) {
                logger.debug(this.context.getMessage("Skipping rollback transaction because status is [{}]"), tx);
                return Mono.empty();
            }

            logger.debug(this.context.getMessage("Rolling back transaction with status [{}]"), tx);

            return exchange("IF @@TRANCOUNT > 0 ROLLBACK TRANSACTION;");
        });
    }

    @Override
    public Mono<Void> rollbackTransactionToSavepoint(String name) {

        Assert.requireNonNull(name, "Savepoint name must not be null");
        String nameToUse = sanitize(name, 32);
        Assert.isTrue(IDENTIFIER_PATTERN.matcher(nameToUse).matches(), "Save point names must contain only characters and numbers and must not exceed 32 characters");

        return useTransactionStatus(tx -> {

            if (tx != TransactionStatus.STARTED) {
                logger.debug(this.context.getMessage("Skipping rollback transaction to savepoint [{}] because status is [{}]"), nameToUse, tx);
                return Mono.empty();
            }

            logger.debug(this.context.getMessage("Rolling back transaction to savepoint [{}] with status [{}]"), nameToUse, tx);

            return exchange(String.format("ROLLBACK TRANSACTION %s", nameToUse));
        });
    }

    public boolean isAutoCommit() {
        return this.autoCommit && this.client.getTransactionStatus() != TransactionStatus.STARTED;
    }

    public Mono<Void> setAutoCommit(boolean autoCommit) {

        return useTransactionStatus(tx -> {

            StringBuilder builder = new StringBuilder();

            logger.debug(this.context.getMessage("Setting auto-commit mode to [{}]"), autoCommit);

            if (this.autoCommit != autoCommit || (autoCommit && tx == TransactionStatus.STARTED)) {

                logger.debug(this.context.getMessage("Committing pending transactions"));
                builder.append("IF @@TRANCOUNT > 0 COMMIT TRAN;");
            }

            builder.append(autoCommit ? "SET IMPLICIT_TRANSACTIONS OFF;" : "SET IMPLICIT_TRANSACTIONS ON;");

            return exchange(builder.toString()).doOnSuccess(ignore -> this.autoCommit = autoCommit);
        });
    }

    /**
     * Configure the lock wait timeout via {@code SET LOCK_TIMEOUT}. {@link Duration#isNegative() Negative values} are translated to {@code -1} meaning infinite wait.
     *
     * @param timeout the timeout to apply.
     * @return a {@link Mono} that indicates that the lock wait timeout has been applied
     * @since 0.9
     */
    @Override
    public Mono<Void> setLockWaitTimeout(Duration timeout) {

        Assert.requireNonNull(timeout, "Timeout must not be null");

        long millis = timeout.isNegative() ? -1 : timeout.toMillis();
        return executeCommand(() -> exchange("SET LOCK_TIMEOUT " + millis)
            .doOnSuccess(ignore -> this.configuredLockWaitTimeout = millis));
    }

    /**
     * Configure the statement wait timeout. Statements exceeding the timeout are being cancelled.
     *
     * @param timeout the timeout to apply.
     * @return a {@link Mono} that indicates that the statement timeout has been applied
     * @since 0.9
     */
    @Override
    public Mono<Void> setStatementTimeout(Duration timeout) {

        Assert.requireNonNull(timeout, "Timeout must not be null");

        return Mono.fromRunnable(() -> this.connectionOptions.setStatementTimeout(timeout));
    }

    @Override
    public MssqlConnectionMetadata getMetadata() {
        return this.metadata;
    }

    public IsolationLevel getTransactionIsolationLevel() {
        return this.isolationLevel;
    }

    @Override
    public Mono<Void> setTransactionIsolationLevel(IsolationLevel isolationLevel) {
        Assert.requireNonNull(isolationLevel, "IsolationLevel must not be null");

        return executeCommand(() -> exchange(renderSetIsolationLevel(isolationLevel)).doOnSuccess(ignore -> {
            this.configuredIsolationLevel = isolationLevel;
            this.isolationLevel = isolationLevel;
        }));
    }

    @Override
    public Mono<Boolean> validate(ValidationDepth depth) {

        Assert.requireNonNull(depth, "Validation depth must not be null");

        if (depth == ValidationDepth.LOCAL) {
            return Mono.fromSupplier(this.client::isConnected);
        }

        return Mono.create(sink -> {

            if (!this.client.isConnected()) {
                sink.success(false);
                return;
            }

            this.validationQuery.subscribe(new CoreSubscriber<Long>() {

                @Override
                public void onSubscribe(Subscription s) {
                    s.request(Integer.MAX_VALUE);
                }

                @Override
                public void onNext(Long integer) {

                }

                @Override
                public void onError(Throwable t) {

                    logger.debug("Validation failed", t);
                    sink.success(false);
                }

                @Override
                public void onComplete() {
                    sink.success(true);
                }
            });
        });
    }

    private Mono<Void> exchange(String sql) {

        ExceptionFactory factory = ExceptionFactory.withSql(sql);
        return QueryMessageFlow.exchange(this.client, sql)
            .<Message>handle((message, sink) -> {
                if (message instanceof AbstractDoneToken && (((AbstractDoneToken) message).isError() || AbstractDoneToken.isAttentionAck(message))) {
                    sink.error(new IllegalStateException("SQL Server did not complete command: " + sql));
                } else {
                    factory.handleErrorResponse(message, sink);
                }
            })
            .then().doOnDiscard(ReferenceCounted.class, ReferenceCountUtil::release);
    }

    private Mono<Void> useTransactionStatus(Function<TransactionStatus, Mono<Void>> function) {
        return executeCommand(() -> function.apply(this.client.getTransactionStatus()));
    }

    private Mono<Void> executeCommand(Supplier<Mono<Void>> command) {
        return this.client.execute(Operators.discardOnCancel(Flux.defer(command))).then();
    }

    private static String renderSetIsolationLevel(IsolationLevel isolationLevel) {
        return "SET TRANSACTION ISOLATION LEVEL " + isolationLevel.asSql();
    }

    static String sanitize(String identifier, int maxLength) {

        return identifier
            .replace('-', '_')
            .replace('.', '_')
            .substring(0, Math.min(identifier.length(), maxLength));
    }

    enum EmptyTransactionDefinition implements TransactionDefinition {

        INSTANCE;

        @Override
        public <T> T getAttribute(Option<T> option) {
            return null;
        }

    }

}
