// port-lint: source client/conn/http2.rs
package io.github.kotlinmania.hyper.client.conn.http2

import io.github.kotlinmania.futurescore.Ready
import io.github.kotlinmania.http.request.Request
import io.github.kotlinmania.http.response.Response
import io.github.kotlinmania.httpbody.Body
import io.github.kotlinmania.hyper.client.dispatch.TrySendError
import io.github.kotlinmania.hyper.client.dispatch.UnboundedSender
import io.github.kotlinmania.hyper.client.dispatch.channel
import io.github.kotlinmania.hyper.common.future.pollFn
import io.github.kotlinmania.hyper.common.time.Time
import io.github.kotlinmania.hyper.proto.Dispatched
import io.github.kotlinmania.hyper.proto.h2.SPEC_WINDOW_SIZE
import io.github.kotlinmania.hyper.proto.h2.client.ClientTask
import io.github.kotlinmania.hyper.proto.h2.client.Config
import io.github.kotlinmania.hyper.proto.h2.client.currentMaxRecvStreams
import io.github.kotlinmania.hyper.proto.h2.client.currentMaxSendStreams
import io.github.kotlinmania.hyper.proto.h2.client.isExtendedConnectProtocolEnabled
import io.github.kotlinmania.hyper.rt.bounds.Http2ClientConnExec
import io.github.kotlinmania.hyper.rt.io.Read
import io.github.kotlinmania.hyper.rt.io.Write
import io.github.kotlinmania.hyper.rt.timer.Timer
import io.github.kotlinmania.rustlang.core.clone.clone
import io.github.kotlinmania.rustlang.core.cmp.max
import io.github.kotlinmania.rustlang.core.fmt.builders.debugStructNew
import io.github.kotlinmania.rustlang.core.future.future.Future
import io.github.kotlinmania.rustlang.core.marker.PhantomData
import io.github.kotlinmania.rustlang.core.pin.Pin
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.task.poll.Poll
import io.github.kotlinmania.rustlang.core.task.wake.Context
import io.github.kotlinmania.rustlang.core.time.Duration
import io.github.kotlinmania.tracing.debug
import io.github.kotlinmania.hyper.body.incoming.Incoming as IncomingBody

// HTTP/2 client connections.

/**
 * The sender side of an established connection.
 */
public open class SendRequest<B> internal constructor(
    dispatchCtorArg: UnboundedSender<Request<B>, Response<IncomingBody>>,
) {
    public var dispatch: UnboundedSender<Request<B>, Response<IncomingBody>> = dispatchCtorArg
        internal set

    public open fun clone(): SendRequest<B> = SendRequest(dispatch = this.dispatch.clone())

    // ===== impl SendRequest

    /**
     * Polls to determine whether this sender can be used yet for a request.
     *
     * If the associated connection is closed, this returns an Error.
     */
    public open fun pollReady(cx: Context): Poll<io.github.kotlinmania.hyper.error.Result<Unit>> =
        if (this.isClosed()) {
            Poll.Ready(Result.Err(io.github.kotlinmania.hyper.error.Error.newClosed()))
        } else {
            Poll.Ready(Result.Ok<Unit, Any?>(Unit))
        }

    /**
     * Waits until the dispatcher is ready.
     *
     * # Errors
     *
     * If the associated connection is closed, this returns an Error.
     */
    public open fun ready(): io.github.kotlinmania.hyper.error.Result<Unit> = pollFn({ cx -> this.pollReady(cx) })

    /**
     * Checks if the connection is currently ready to send a request.
     *
     * # Note
     *
     * This is mostly a hint. Due to inherent latency of networks, it is
     * possible that even after checking this is ready, sending a request
     * may still fail because the connection was closed in the meantime.
     */
    public open fun isReady(): Boolean = this.dispatch.isReady()

    /**
     * Checks if the connection side has been closed.
     */
    public open fun isClosed(): Boolean = this.dispatch.isClosed()

    public open fun fmt(f: StringBuilder): Result<Unit, io.github.kotlinmania.rustlang.core.fmt.Error> =
        run {
            debugStructNew(f, "SendRequest").finish()
            Result.Ok<Unit, io.github.kotlinmania.rustlang.core.fmt.Error>(Unit)
        }

    public companion object {
        public operator fun <B> invoke(
            dispatch: UnboundedSender<Request<B>, Response<IncomingBody>>,
        ): SendRequest<B> = SendRequest<B>(
            dispatchCtorArg = dispatch,
        )
    }
}

/**
 * A future that processes all HTTP state for the IO object.
 *
 * In most cases, this should just be spawned into an executor, so that it
 * can process incoming and outgoing messages, notice hangups, and the like.
 *
 * Instances of this type are typically created via the [handshake] function.
 *
 * # Drop behavior
 *
 * Dropping the `Connection` will close the underlying IO resource.
 * Any in-flight requests that have not received a response will be
 * interrupted. If graceful shutdown is desired, poll the connection
 * until it completes instead of dropping.
 */
public open class Connection<T, B, E> internal constructor(
    innerCtorArg: Pair<PhantomData<T>, ClientTask<B, E, T>>,
) : Future<io.github.kotlinmania.hyper.error.Result<Unit>> where T : Read, T : Write, B : Body, E : Http2ClientConnExec<B, T> {
    public var inner: Pair<PhantomData<T>, ClientTask<B, E, T>> = innerCtorArg
        internal set

    // ===== impl Connection

    /**
     * Returns whether the [extended CONNECT protocol][1] is enabled or not.
     *
     * This setting is configured by the server peer by sending the
     * [`SETTINGS_ENABLE_CONNECT_PROTOCOL` parameter][2] in a `SETTINGS` frame.
     * This method returns the currently acknowledged value received from the
     * remote.
     *
     * [1]: https://datatracker.ietf.org/doc/html/rfc8441#section-4
     * [2]: https://datatracker.ietf.org/doc/html/rfc8441#section-3
     */
    public open fun isExtendedConnectProtocolEnabled(): Boolean = this.inner.second.isExtendedConnectProtocolEnabled()

    /**
     * Returns the current maximum send stream count.
     *
     * This setting is configured in a [`SETTINGS_MAX_CONCURRENT_STREAMS` parameter][1] in a `SETTINGS` frame,
     * and may change throughout the connection scope.
     *
     * [1]: https://datatracker.ietf.org/doc/html/rfc9113#section-5.1.2
     */
    public open fun currentMaxSendStreams(): Int = this.inner.second.currentMaxSendStreams()

    /**
     * Returns the current maximum receive stream count.
     *
     * This setting is configured in a [`SETTINGS_MAX_CONCURRENT_STREAMS` parameter][1] in a `SETTINGS` frame,
     * and may change throughout the connection scope.
     *
     * [1]: https://datatracker.ietf.org/doc/html/rfc9113#section-5.1.2
     */
    public open fun currentMaxRecvStreams(): Int = this.inner.second.currentMaxRecvStreams()

    public open fun fmt(f: StringBuilder): Result<Unit, io.github.kotlinmania.rustlang.core.fmt.Error> =
        run {
            debugStructNew(f, "Connection").finish()
            Result.Ok<Unit, io.github.kotlinmania.rustlang.core.fmt.Error>(Unit)
        }

    public open fun poll(cx: Context): Poll<io.github.kotlinmania.hyper.error.Result<Unit>> {
        return when (when (val tryResult = ready(Pin.new(this.inner.second).poll(cx))) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err(tryResult.errValue()) }) {
            Dispatched.Shutdown -> Poll.Ready(Result.Ok<Unit, Any?>(Unit))
        }
    }

    public companion object {
        public operator fun <T, B, E> invoke(
            inner: Pair<PhantomData<T>, ClientTask<B, E, T>>,
        ): Connection<T, B, E> where T : Read, T : Write, B : Body, E : Http2ClientConnExec<B, T> = Connection<T, B, E>(
            innerCtorArg = inner,
        )
    }
}

/**
 * A builder to configure an HTTP connection.
 *
 * After setting options, the builder is used to create a handshake future.
 *
 * **Note**: The default values of options are *not considered stable*. They
 * are subject to change at any time.
 */
public open class Builder<Ex>(
    public var exec: Ex,
    internal var timer: Time,
    public var h2Builder: Config,
) {
    public open fun clone(): Builder<Ex> = Builder(exec, timer, h2Builder)

    override fun toString(): String = "Builder(exec=$exec, timer=$timer, h2Builder=$h2Builder)"

    // ===== impl Builder

    /**
     * Returns the executor this builder was created with.
     */
    public open fun executor(): Ex = this.exec

    /**
     * Provide a timer to execute background HTTP2 tasks.
     */
    public open fun <M> timer(timer: M): Builder<Ex> where M : Timer {
        this.timer = Time.Timer(timer)
        return this
    }

    /**
     * Sets the [`SettingsInitialWindowSize`][spec] option for HTTP2
     * stream-level flow control.
     *
     * Passing `None` will do nothing.
     *
     * If not set, hyper will use a default.
     *
     * [spec]: https://httpwg.org/specs/rfc9113.html#SETTINGS_INITIAL_WINDOW_SIZE
     */
    public open fun initialStreamWindowSize(sz: UInt?): Builder<Ex> {
        when (val matchVal = sz) {
            null -> {}
            else -> {
                val sz1 = matchVal
                this.h2Builder.adaptiveWindow = false
                this.h2Builder.initialStreamWindowSize = sz1
            }
        }
        return this
    }

    /**
     * Sets the max connection-level flow control for HTTP2.
     *
     * Passing `None` will do nothing.
     *
     * If not set, hyper will use a default.
     */
    public open fun initialConnectionWindowSize(sz: UInt?): Builder<Ex> {
        when (val matchVal = sz) {
            null -> {}
            else -> {
                val sz1 = matchVal
                this.h2Builder.adaptiveWindow = false
                this.h2Builder.initialConnWindowSize = sz1
            }
        }
        return this
    }

    /**
     * Sets the initial maximum of locally initiated (send) streams.
     *
     * This value will be overwritten by the value included in the initial
     * SETTINGS frame received from the peer as part of a [connection preface].
     *
     * Passing `None` will do nothing.
     *
     * If not set, hyper will use a default.
     *
     * [connection preface]: https://httpwg.org/specs/rfc9113.html#preface
     */
    public open fun initialMaxSendStreams(initial: Int?): Builder<Ex> {
        when (val matchVal = initial) {
            null -> {}
            else -> {
                val initial1 = matchVal
                this.h2Builder.initialMaxSendStreams = initial1
            }
        }
        return this
    }

    /**
     * Sets whether to use an adaptive flow control.
     *
     * Enabling this will override the limits set in
     * `initialStreamWindowSize` and
     * `initialConnectionWindowSize`.
     */
    public open fun adaptiveWindow(enabled: Boolean): Builder<Ex> {
        this.h2Builder.adaptiveWindow = enabled
        if (enabled) {
            this.h2Builder.initialConnWindowSize = SPEC_WINDOW_SIZE
            this.h2Builder.initialStreamWindowSize = SPEC_WINDOW_SIZE
        }
        return this
    }

    /**
     * Sets the maximum frame size to use for HTTP2.
     *
     * Default is currently 16KB, but can change.
     */
    public open fun maxFrameSize(sz: UInt?): Builder<Ex> {
        this.h2Builder.maxFrameSize = sz
        return this
    }

    /**
     * Sets the max size of received header frames.
     *
     * Default is currently 16KB, but can change.
     */
    public open fun maxHeaderListSize(max: UInt): Builder<Ex> {
        this.h2Builder.maxHeaderListSize = max
        return this
    }

    /**
     * Sets the header table size.
     *
     * This setting informs the peer of the maximum size of the header compression
     * table used to encode header blocks, in octets. The encoder may select any value
     * equal to or less than the header table size specified by the sender.
     *
     * The default value of crate `h2` is 4,096.
     */
    public open fun headerTableSize(size: UInt?): Builder<Ex> {
        this.h2Builder.headerTableSize = size
        return this
    }

    /**
     * Sets the maximum number of concurrent streams.
     *
     * The maximum concurrent streams setting only controls the maximum number
     * of streams that can be initiated by the remote peer. In other words,
     * when this setting is set to 100, this does not limit the number of
     * concurrent streams that can be created by the caller.
     *
     * It is recommended that this value be no smaller than 100, so as to not
     * unnecessarily limit parallelism. However, any value is legal, including
     * 0. If `max` is set to 0, then the remote will not be permitted to
     * initiate streams.
     *
     * Note that streams in the reserved state, i.e., push promises that have
     * been reserved but the stream has not started, do not count against this
     * setting.
     *
     * Also note that if the remote *does* exceed the value set here, it is not
     * a protocol level error. Instead, the `h2` library will immediately reset
     * the stream.
     *
     * See [Section 5.1.2] in the HTTP/2 spec for more details.
     *
     * [Section 5.1.2]: https://httpwg.org/specs/rfc7540.html#rfc.section.5.1.2
     */
    public open fun maxConcurrentStreams(max: UInt?): Builder<Ex> {
        this.h2Builder.maxConcurrentStreams = max
        return this
    }

    /**
     * Sets an interval for HTTP2 Ping frames should be sent to keep a
     * connection alive.
     *
     * Pass `None` to disable HTTP2 keep-alive.
     *
     * Default is currently disabled.
     */
    public open fun keepAliveInterval(interval: Duration?): Builder<Ex> {
        this.h2Builder.keepAliveInterval = interval
        return this
    }

    /**
     * Sets a timeout for receiving an acknowledgement of the keep-alive ping.
     *
     * If the ping is not acknowledged within the timeout, the connection will
     * be closed. Does nothing if `keepAliveInterval` is disabled.
     *
     * Default is 20 seconds.
     */
    public open fun keepAliveTimeout(timeout: Duration): Builder<Ex> {
        this.h2Builder.keepAliveTimeout = timeout
        return this
    }

    /**
     * Sets whether HTTP2 keep-alive should apply while the connection is idle.
     *
     * If disabled, keep-alive pings are only sent while there are open
     * request/responses streams. If enabled, pings are also sent when no
     * streams are active. Does nothing if `keepAliveInterval` is
     * disabled.
     *
     * Default is `false`.
     */
    public open fun keepAliveWhileIdle(enabled: Boolean): Builder<Ex> {
        this.h2Builder.keepAliveWhileIdle = enabled
        return this
    }

    /**
     * Sets the maximum number of HTTP2 concurrent locally reset streams.
     *
     * See the documentation of [h2.client.Builder.maxConcurrentResetStreams] for more
     * details.
     *
     * The default value is determined by the `h2` crate.
     *
     * [h2.client.Builder.maxConcurrentResetStreams]: https://docs.rs/h2/client/struct.Builder.html#method.maxConcurrentResetStreams
     */
    public open fun maxConcurrentResetStreams(max: Int): Builder<Ex> {
        this.h2Builder.maxConcurrentResetStreams = max
        return this
    }

    /**
     * Set the maximum write buffer size for each HTTP/2 stream.
     *
     * Default is currently 1MB, but may change.
     *
     * # Panics
     *
     * The value must be no larger than `UInt.MAX`.
     */
    public open fun maxSendBufSize(max: Int): Builder<Ex> {
        check(max <= UInt.MAX_VALUE.toInt())
        this.h2Builder.maxSendBufferSize = max
        return this
    }

    /**
     * Configures the maximum number of pending reset streams allowed before a GOAWAY will be sent.
     *
     * This will default to the default value set by the [`h2` crate](https://crates.io/crates/h2).
     * As of v0.4.0, it is 20.
     *
     * See <https://github.com/hyperium/hyper/issues/2877> for more information.
     */
    public open fun maxPendingAcceptResetStreams(max: Int?): Builder<Ex> {
        this.h2Builder.maxPendingAcceptResetStreams = max
        return this
    }

    /**
     * Configures the maximum number of local resets due to protocol errors made by the remote end.
     *
     * See the documentation of [h2.client.Builder.maxLocalErrorResetStreams] for more
     * details.
     *
     * The default value is 1024.
     */
    public open fun maxLocalErrorResetStreams(max: Int?): Builder<Ex> {
        this.h2Builder.maxLocalErrorResetStreams = max
        return this
    }

    /**
     * Sets the duration to remember locally reset streams.
     *
     * When a stream is explicitly reset by either the client or the server,
     * the HTTP/2 specification requires that any further frames received for
     * that stream must be ignored for "some time".
     *
     * In order to satisfy the specification, internal state must be maintained
     * to implement the behavior. This state grows linearly with the number of
     * streams that are locally reset.
     *
     * The `resetStreamDuration` setting configures the max amount of time
     * this state will be maintained in memory. Once the duration elapses, the
     * stream state is purged from memory.
     *
     * Once the stream has been fully purged from memory, any additional frames
     * received for that stream will result in a connection level protocol
     * error, forcing the connection to terminate.
     *
     * The default value is determined by the `h2` crate, and is currently
     * 1 second.
     *
     * See the documentation of [h2.client.Builder.resetStreamDuration] for more
     * details.
     *
     * [h2.client.Builder.resetStreamDuration]: https://docs.rs/h2/client/struct.Builder.html#method.resetStreamDuration
     */
    public open fun resetStreamDuration(dur: Duration): Builder<Ex> {
        this.h2Builder.resetStreamDuration = dur
        return this
    }

    public companion object {
        /**
         * Creates a new connection builder.
         */
        public fun <Ex> new(exec: Ex): Builder<Ex> = Builder(exec = exec, timer = Time.Empty, h2Builder = Config.default())
    }
}

/**
 * Returns a handshake future over some IO.
 *
 * This is a shortcut for `Builder.new(exec).handshake(io)`.
 * See [`client.conn`](client.conn) for more.
 *
 * # Errors
 *
 * Returns an error if the HTTP/2 connection handshake fails.
 */
public fun <E, T, B> handshake(exec: E, io: T): io.github.kotlinmania.hyper.error.Result<Pair<SendRequest<B>, Connection<T, B, E>>> where T : Read, T : Write, B : Body, E : Http2ClientConnExec<B, T> = Builder.new(exec).handshake(io)

/**
 * Sends a `Request` on the associated connection.
 *
 * Returns a future that if successful, yields the `Response`.
 *
 * `req` must have a `Host` header.
 *
 * Absolute-form `Uri`s are not required. If received, they will be serialized
 * as-is.
 *
 * # Cancel safety
 *
 * Dropping the returned future is the supported way to cancel an
 * in-flight HTTP/2 request. The stream is reset with `RST_STREAM`
 * (`CANCEL` error code); the shared connection remains usable for
 * other in-flight and future requests. The peer is notified
 * immediately rather than continuing to send a response body that
 * would be discarded.
 *
 * # Errors
 *
 * Returns an error if the connection is not ready or if an error occurs while
 * processing the request.
 */
public fun <B> SendRequest<B>.sendRequest(req: Request<B>): Future<io.github.kotlinmania.hyper.error.Result<Response<IncomingBody>>> where B : Body {
    val sent = this.dispatch.send(req)
    return when (sent) { is Result.Ok<*, *> -> {
        val rx = sent.okValue()
        when {
            rx is Result.Ok && rx.okValue() is Result.Ok -> {
                val okValueVal = rx.okValue()
                val resp = okValueVal.okValue()
                Result.Ok(resp)
            }
            rx is Result.Ok && rx.okValue() is Result.Err -> {
                val okValueVal1 = rx.okValue()
                val err = okValueVal1.errValue()
                Result.Err(err)
            }
            // this is definite bug if it happens, but it shouldn't happen!
            rx is Result.Err -> error("dispatch dropped without returning error")
            else -> error("unreachable")
        }
    }; is Result.Err<*, *> -> {
        val req1 = sent.errValue()
        run {
            debug("connection was not ready")
        }
        Result.Err(io.github.kotlinmania.hyper.error.Error.newCanceled().with("connection was not ready"))
    } }
}

/**
 * Sends a `Request` on the associated connection.
 *
 * Returns a future that if successful, yields the `Response`.
 *
 * # Errors
 *
 * If there was an error before trying to serialize the request to the
 * connection, the message will be returned as part of this error.
 */
public fun <B> SendRequest<B>.trySendRequest(req: Request<B>): Future<Result<Response<IncomingBody>, TrySendError<Request<B>>>> where B : Body {
    val sent = this.dispatch.trySend(req)
    return when (sent) { is Result.Ok<*, *> -> {
        val rx = sent.okValue()
        when {
            rx is Result.Ok && rx.okValue() is Result.Ok -> {
                val okValueVal = rx.okValue()
                val res = okValueVal.okValue()
                Result.Ok(res)
            }
            rx is Result.Ok && rx.okValue() is Result.Err -> {
                val okValueVal1 = rx.okValue()
                val err = okValueVal1.errValue()
                Result.Err(err)
            }
            // this is definite bug if it happens, but it shouldn't happen!
            rx is Result.Err -> error("dispatch dropped without returning error")
            else -> error("unreachable")
        }
    }; is Result.Err<*, *> -> {
        val req1 = sent.errValue()
        run {
            debug("connection was not ready")
        }
        val error = io.github.kotlinmania.hyper.error.Error.newCanceled().with("connection was not ready")
        Result.Err(TrySendError(error = error, message = req1))
    } }
}

/**
 * Constructs a connection with the configured options and IO.
 * See [`client.conn`](client.conn) for more.
 *
 * Note, if [Connection] is not `await`-ed, [SendRequest] will
 * do nothing.
 *
 * # Errors
 *
 * Returns an error if the HTTP/2 connection handshake fails.
 */
public fun <Ex, T, B> Builder<Ex>.handshake(io: T): Future<io.github.kotlinmania.hyper.error.Result<Pair<SendRequest<B>, Connection<T, B, Ex>>>> where T : Read, T : Write, B : Body, Ex : Http2ClientConnExec<B, T> {
    val opts = this.clone()
    return run {
        val (tx, rx) = channel()
        val h2 = when (val tryResult = io.github.kotlinmania.hyper.proto.h2.client.handshake(io, rx, opts.h2Builder, opts.exec, opts.timer)) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err(tryResult.errValue()) }
        Result.Ok(Pair(SendRequest(dispatch = tx.unbound()), Connection(inner = Pair(PhantomData(), h2))))
    }
}
