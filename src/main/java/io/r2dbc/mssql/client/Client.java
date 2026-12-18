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

package io.r2dbc.mssql.client;

import io.netty.buffer.ByteBufAllocator;
import io.r2dbc.mssql.message.ClientMessage;
import io.r2dbc.mssql.message.Message;
import io.r2dbc.mssql.message.TransactionDescriptor;
import io.r2dbc.mssql.message.tds.Redirect;
import io.r2dbc.mssql.message.type.Collation;
import org.reactivestreams.Publisher;
import org.reactivestreams.Subscriber;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.util.Optional;
import java.util.function.Function;
import java.util.function.Predicate;

/**
 * An abstraction that wraps the networking part of exchanging {@link Message}s.
 *
 * @author Mark Paluch
 * @author Lars Haatveit
 */
public interface Client {

    /**
     * Send an attention token to interrupt an active statement.
     *
     * @return
     * @since 0.9
     */
    Mono<Void> attention();

    /**
     * Release any resources held by the {@link Client}.
     *
     * @return a {@link Mono} that indicates that a client has been closed
     */
    Mono<Void> close();

    /**
     * Run an existing sequence of exchanges as a single operation.
     * <p>For a statement with multiple bindings, pass the entire result sequence to this method
     * so that all bindings share one execution. Use {@link #execute(Function)} to create the
     * exchanges on subscription.
     *
     * @since 1.1
     */
    <T> Flux<T> execute(Publisher<? extends T> source);

    /**
     * Compose one or more exchanges for a single operation.
     * <p>The client invokes the action when the execution starts. Return the composed sequence
     * from the action and let the client subscribe to it.
     * <p>The following example sends SQL batches in order.
     * <pre class="code">
     * client.execute(execution -> batches.concatMap(batch -> {
     *     Conversation conversation = Conversation.until(DoneToken::isDone);
     *     return execution.exchange(Mono.just(batch), conversation).transform(conversation::detach);
     * }));
     * </pre>
     *
     * @see #execute(Publisher)
     * @since 1.1
     */
    default <T> Flux<T> execute(Function<Execution, Flux<? extends T>> action) {
        return execute(Flux.defer(() -> action.apply(this::exchange)));
    }

    default void restoreAtTransactionEnd(Mono<Void> restoration) {
    }

    /**
     * Perform an exchange of messages. Calling this method while a previous exchange is active will return a deferred handle and queue the request until the previous exchange terminates.
     * <p>The {@link Conversation} decides which response frame closes the request/response window and owns that window
     * until it ends. Each conversation is single-use and claimed when the returned {@link Flux} is subscribed.
     * The frame that closes the {@link Conversation} is emitted through the resulting {@link Flux} before it
     * {@link Subscriber#onComplete() completes}.
     * <p>Cancelling the resulting {@link Flux} abandons the window unless the caller applies
     * {@link Conversation#detach(Flux)}, because the remainder of the response would otherwise surface within the next
     * exchange. An abandoned window that already reached the wire closes the connection.
     *
     * @param requests the publisher of outbound messages
     * @param conversation the single-use {@link Conversation} describing the request/response window.
     * @return a {@link Flux} of incoming messages that ends with the end of the frame, or emits an
     * {@link IllegalStateException} if {@code conversation} was already claimed.
     * @since 1.1
     */
    Flux<Message> exchange(Publisher<? extends ClientMessage> requests, Conversation conversation);

    /**
     * Perform an exchange of messages that ends with the first response frame matching {@code takeUntil}.
     * <p>The caller does not obtain the {@link Conversation} and therefore cannot apply
     * {@link Conversation#detach(Flux)}: cancelling the resulting {@link Flux} abandons the request/response window, and
     * closes the connection if the exchange already reached the wire. Use {@link #exchange(Publisher, Conversation)} for
     * exchanges that may be cancelled.
     *
     * @param requests  the publisher of outbound messages
     * @param takeUntil {@link Predicate} determining the last response frame to {@link Subscriber#onComplete() complete} the stream. Note that the last frame that matches {@code takeUntil} is
     *                  emitted through the resulting {@link Flux}.
     * @return a {@link Flux} of incoming messages that ends with the end of the frame.
     * @see #exchange(Publisher, Conversation)
     */
    default Flux<Message> exchange(Publisher<? extends ClientMessage> requests, Predicate<Message> takeUntil) {
        return exchange(requests, Conversation.until(takeUntil));
    }

    /**
     * Returns the {@link ByteBufAllocator}.
     *
     * @return the {@link ByteBufAllocator}
     */
    ByteBufAllocator getByteBufAllocator();

    /**
     * Returns the {@link ConnectionContext}.
     *
     * @return the {@link ConnectionContext}.
     */
    ConnectionContext getContext();

    /**
     * Returns the database {@link Collation}.
     *
     * @return the database {@link Collation}.
     */
    Optional<Collation> getDatabaseCollation();

    /**
     * Returns the database version.
     *
     * @return the database version.
     */
    Optional<String> getDatabaseVersion();

    /**
     * Returns the server {@link Redirect}.
     *
     * @return the server redirect.
     * @since 0.8.2
     */
    Optional<Redirect> getRedirect();

    /**
     * Returns the {@link TransactionDescriptor}.
     *
     * @return the {@link TransactionDescriptor} describing the server-side transaction.
     */
    TransactionDescriptor getTransactionDescriptor();

    /**
     * Returns the {@link TransactionStatus}.
     *
     * @return the current {@link TransactionStatus}.
     */
    TransactionStatus getTransactionStatus();

    /**
     * @return the required {@link Collation} for the current database.
     * @throws IllegalStateException if no {@link Collation} is available.
     */
    default Collation getRequiredCollation() {
        return getDatabaseCollation().orElseThrow(() -> new IllegalStateException("Collation not available"));
    }

    /**
     * Returns whether the server supports column encryption.
     *
     * @return {@code true} if the server supports column encryption.
     */
    boolean isColumnEncryptionSupported();

    /**
     * Returns whether the client is connected to a server.
     *
     * @return {@literal true} if the client is connected to a server.
     */
    boolean isConnected();

    /**
     * A single operation that can span multiple exchanges.
     * <p>Use the execution only to compose the sequence returned by the action passed to
     * {@link Client#execute(Function)}.
     *
     * @since 1.1
     */
    @FunctionalInterface
    interface Execution {

        /**
         * Exchange messages within this execution. Supply a fresh {@link Conversation} for each
         * exchange. The same cancellation rules apply as for {@link Client#exchange(Publisher, Conversation)}.
         *
         * @since 1.1
         */
        Flux<? extends Message> exchange(Publisher<? extends ClientMessage> requests, Conversation conversation);

    }

}
