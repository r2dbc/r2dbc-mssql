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

package io.r2dbc.mssql.client;

import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelDuplexHandler;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelPromise;
import io.r2dbc.mssql.MssqlConnection;
import io.r2dbc.mssql.message.ClientMessage;
import io.r2dbc.mssql.message.Message;
import io.r2dbc.mssql.message.header.Header;
import io.r2dbc.mssql.message.header.Type;
import io.r2dbc.mssql.message.token.AbstractDoneToken;
import io.r2dbc.mssql.message.token.DoneToken;
import io.r2dbc.mssql.message.token.ErrorToken;
import io.r2dbc.mssql.message.token.SqlBatch;
import io.r2dbc.mssql.util.IntegrationTestSupport;
import io.r2dbc.spi.Blob;
import io.r2dbc.spi.R2dbcException;
import io.r2dbc.spi.R2dbcNonTransientResourceException;
import io.r2dbc.spi.Result;
import io.r2dbc.spi.Statement;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.util.ReflectionUtils;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;
import reactor.netty.Connection;
import reactor.test.StepVerifier;

import java.lang.reflect.Field;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.fail;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * Integration tests for {@link ReactorNettyClient}.
 */
class ReactorNettyClientIntegrationTests extends IntegrationTestSupport {

    static final Field CONNECTION = ReflectionUtils.findField(ReactorNettyClient.class, "connection");

    static final Field CLIENT = ReflectionUtils.findField(MssqlConnection.class, "client");

    static {
        ReflectionUtils.makeAccessible(CONNECTION);
        ReflectionUtils.makeAccessible(CLIENT);
    }

    private io.r2dbc.spi.Connection r2dbcConnection;
    private ReactorNettyClient client;

    private Connection connection;

    @BeforeEach
    void setUp() {
        this.r2dbcConnection = connectionFactory.create().block();
        this.client = (ReactorNettyClient) ReflectionUtils.getField(CLIENT, this.r2dbcConnection);
        this.connection = (Connection) ReflectionUtils.getField(CONNECTION, this.client);
    }

    @AfterEach
    void tearDown() {
        Mono.from(r2dbcConnection.close()).subscribe();
    }

    @Test
    void shouldFinishExecutingBindingsWhenCleanupFails() {

        Mono.from(this.r2dbcConnection.beginTransaction()).block(Duration.ofSeconds(5));
        registerCleanup("THROW 50001, 'Cleanup failed', 1;");

        Statement statement = this.r2dbcConnection.createStatement("SELECT @id; RAISERROR ('Statement failed', 16, 1); ROLLBACK TRANSACTION")
            .bind("id", 1).add().bind("id", 2);

        Flux.from(statement.execute())
            .concatMap(result -> Flux.from(result.getRowsUpdated()).onErrorReturn(R2dbcException.class, -1L), 1)
            .then()
            .as(StepVerifier::create).expectComplete().verify(Duration.ofSeconds(2));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void shouldReportRestorationFailureAlongsideMappedStatementError(boolean parameterized) {

        Mono.from(this.r2dbcConnection.beginTransaction()).block(Duration.ofSeconds(5));
        registerCleanup("THROW 50000, 'Cleanup failed', 1;");

        String expression = parameterized ? "@id" : "1";
        Statement statement = this.r2dbcConnection.createStatement("SELECT " + expression +
            "; RAISERROR ('first', 16, 1); SELECT 2; ROLLBACK TRANSACTION; THROW 50001, 'second', 1;");
        if (parameterized) {
            statement.bind("id", 1);
        }

        Flux.from(statement.execute())
            .concatMap(result -> result.map((row, metadata) -> row.get(0, Integer.class)))
            .as(StepVerifier::create)
            .expectNext(1)
            .expectErrorSatisfies(error -> {
                assertThat(error).isInstanceOf(R2dbcException.class).hasMessageContaining("first");
                assertThat(error.getSuppressed()).isNotEmpty();
            })
            .verify(Duration.ofSeconds(10));
    }

    private void registerCleanup(String sql) {

        Mono<SqlBatch> request = Mono.fromSupplier(() -> SqlBatch.create(1, this.client.getTransactionDescriptor(), sql));
        Conversation conversation = Conversation.until(DoneToken::isDone);

        this.client.restoreAtTransactionEnd(this.client.exchange(request, conversation)
            .transform(conversation::detach)
            .ofType(ErrorToken.class)
            .next()
            .flatMap(error -> Mono.error(new R2dbcNonTransientResourceException(error.getMessage()))));
    }

    @Test
    void disconnectedShouldRejectExchange() {

        Connection connection = (Connection) ReflectionUtils.getField(CONNECTION, this.client);
        connection.channel().close().awaitUninterruptibly();

        this.client.close()
            .thenMany(this.client.exchange(Mono.empty(), message -> true))
            .as(StepVerifier::create)
            .verifyErrorSatisfies(t -> assertThat(t).isInstanceOf(R2dbcNonTransientResourceException.class).hasMessage("Cannot exchange messages because the connection is closed"));
    }

    @Test
    void shouldCancelExchangeOnCloseFirstMessage() throws Exception {

        Sinks.Many<ClientMessage> messages = Sinks.many().unicast().onBackpressureBuffer();
        Flux<Message> query = this.client.exchange(messages.asFlux(), message -> true);
        CompletableFuture<List<Message>> future = query.collectList().toFuture();

        this.connection.channel().eventLoop().execute(() -> {

            this.connection.channel().close();

            SqlBatch batch = SqlBatch.create(0, this.client.getTransactionDescriptor(), "SELECT value FROM test");
            messages.tryEmitNext(batch);
        });

        try {
            future.get(9995, TimeUnit.SECONDS);
            fail("Expected MssqlConnectionClosedException");
        } catch (ExecutionException e) {
            assertThat(e).hasCauseInstanceOf(ReactorNettyClient.MssqlConnectionClosedException.class).hasMessageContaining("closed");
        }
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 256 * 1024})
    void shouldInterruptPartialRpc(int length) throws Exception {

        Mono.from(this.r2dbcConnection.beginTransaction()).block(Duration.ofSeconds(5));
        List<Integer> statuses = new CopyOnWriteArrayList<>();
        List<Type> packetTypes = new CopyOnWriteArrayList<>();
        CompletableFuture<Void> firstPacket = new CompletableFuture<>();
        CompletableFuture<Void> serverReply = new CompletableFuture<>();
        CompletableFuture<Void> allowReply = new CompletableFuture<>();
        this.connection.channel().pipeline().addBefore(TdsEncoder.class.getName(), "recordRpc", new ChannelDuplexHandler() {

            private CompletableFuture<Void> delivery = allowReply;

            @Override
            public void channelRead(ChannelHandlerContext ctx, Object msg) {
                serverReply.complete(null);
                this.delivery = this.delivery.thenRunAsync(() -> ctx.fireChannelRead(msg), ctx.executor());
            }

            @Override
            public void write(ChannelHandlerContext ctx, Object msg, ChannelPromise promise) {
                if (msg instanceof ByteBuf) {
                    ByteBuf buffer = (ByteBuf) msg;
                    if (buffer.readableBytes() >= Header.LENGTH) {
                        Type type = Type.valueOf(buffer.getByte(buffer.readerIndex()));
                        packetTypes.add(type);
                        if (type == Type.RPC) {
                            statuses.add((int) buffer.getByte(buffer.readerIndex() + 1));
                            firstPacket.complete(null);
                        }
                    }
                }
                ctx.write(msg, promise);
            }
        });

        CompletableFuture<Void> blobCancelled = new CompletableFuture<>();
        CompletableFuture<Void> subscribed = new CompletableFuture<>();
        Blob blob = Blob.from(Flux.concat(Mono.just(ByteBuffer.allocate(length)), Flux.never())
            .doOnSubscribe(it -> subscribed.complete(null))
            .doOnCancel(() -> blobCancelled.complete(null)));
        CompletableFuture<Void> result = Flux.from(this.r2dbcConnection.createStatement("SELECT DATALENGTH(@p)").bind("p", blob).execute())
            .flatMap(Result::getRowsUpdated).then().toFuture();

        subscribed.get(5, TimeUnit.SECONDS);
        if (length != 0) {
            firstPacket.get(5, TimeUnit.SECONDS);
        }
        CompletableFuture<Integer> queued = Flux.from(this.r2dbcConnection.createStatement("SELECT 42").execute())
            .flatMap(it -> it.map((row, metadata) -> row.get(0, Integer.class))).single().toFuture();
        try {
            this.client.attention().block(Duration.ofSeconds(5));
            blobCancelled.get(5, TimeUnit.SECONDS);
            if (length != 0) {
                serverReply.get(5, TimeUnit.SECONDS);
                assertThat(result).isNotDone();
                assertThat(packetTypes).containsOnly(Type.RPC);
                assertThat(statuses.remove(statuses.size() - 1)).isEqualTo(3);
                assertThat(statuses).isNotEmpty().containsOnly(0);
            }
        } finally {
            allowReply.complete(null);
        }
        assertThat(assertThrows(ExecutionException.class, () -> result.get(5, TimeUnit.SECONDS))).hasRootCauseMessage("Statement cancelled");
        assertThat(queued.get(5, TimeUnit.SECONDS)).isEqualTo(42);
        if (length == 0) {
            assertThat(packetTypes).containsExactly(Type.SQL_BATCH);
        }
    }

    @Test
    void shouldCancelOutboundWhenConversationEnds() throws Exception {

        CompletableFuture<Void> cancelled = new CompletableFuture<>();
        SqlBatch batch = SqlBatch.create(0, this.client.getTransactionDescriptor(), "SELECT 1");

        Flux<ClientMessage> requests = Flux.<ClientMessage>concat(Mono.just(batch), Flux.never())
                .doOnCancel(() -> cancelled.complete(null));

        this.client.exchange(requests, AbstractDoneToken::isDone)
                .then()
                .block(Duration.ofSeconds(10));

        cancelled.get(10, TimeUnit.SECONDS);
    }

}
