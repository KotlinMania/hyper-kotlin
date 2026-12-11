// port-lint: source client/conn/http1.rs
package io.github.kotlinmania.hyper.client.conn.http1

import io.github.kotlinmania.bytes.bytes.Bytes
import io.github.kotlinmania.futurescore.Ready
import io.github.kotlinmania.http.request.Request
import io.github.kotlinmania.http.response.Response
import io.github.kotlinmania.httparse.ParserConfig
import io.github.kotlinmania.httpbody.Body
import io.github.kotlinmania.hyper.client.conn.Context
import io.github.kotlinmania.hyper.client.conn.Future
import io.github.kotlinmania.hyper.client.conn.Poll
import io.github.kotlinmania.hyper.client.dispatch.Sender
import io.github.kotlinmania.hyper.client.dispatch.TrySendError
import io.github.kotlinmania.hyper.client.dispatch.channel
import io.github.kotlinmania.hyper.common.future.pollFn
import io.github.kotlinmania.hyper.proto.Dispatched
import io.github.kotlinmania.hyper.proto.h1.ClientTransaction
import io.github.kotlinmania.hyper.proto.h1.conn.Conn
import io.github.kotlinmania.hyper.proto.h1.dispatch.Client
import io.github.kotlinmania.hyper.proto.h1.dispatch.Dispatch
import io.github.kotlinmania.hyper.proto.h1.io.MINIMUM_MAX_BUFFER_SIZE
import io.github.kotlinmania.hyper.rt.io.Read
import io.github.kotlinmania.hyper.rt.io.Write
import io.github.kotlinmania.hyper.server.conn.http1.intoParts
import io.github.kotlinmania.hyper.server.conn.http1.pollWithoutShutdown
import io.github.kotlinmania.hyper.upgrade.Upgraded
import io.github.kotlinmania.rustlang.core.fmt.Error
import io.github.kotlinmania.rustlang.core.fmt.builders.debugStructNew
import io.github.kotlinmania.rustlang.core.pin.Pin
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.tracing.debug
import io.github.kotlinmania.hyper.body.incoming.Incoming as IncomingBody

// HTTP/1 client connections.

public typealias Dispatcher<T, B> = Dispatch.Dispatcher<Dispatch.Client<B>, B, T, ClientTransaction>

/**
 * The sender side of an established connection.
 */
public open class SendRequest<B> internal constructor(
    dispatchCtorArg: Sender<Request<B>, Response<IncomingBody>>,
) {
    public var dispatch: Sender<Request<B>, Response<IncomingBody>> = dispatchCtorArg
        internal set

    // ===== impl SendRequest

    /**
     * Polls to determine whether this sender can be used yet for a request.
     *
     * If the associated connection is closed, this returns an Error.
     */
    public open fun pollReady(cx: Context): Poll<io.github.kotlinmania.hyper.error.Result<Unit>> = this.dispatch.pollReady(cx)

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

    public open fun fmt(f: StringBuilder): Result<Unit, Error> =
        run {
            debugStructNew(f, "SendRequest").finish()
            Result.Ok<Unit, Error>(Unit)
        }

    public companion object {
        public operator fun <B> invoke(
            dispatch: Sender<Request<B>, Response<IncomingBody>>,
        ): SendRequest<B> = SendRequest<B>(
            dispatchCtorArg = dispatch,
        )
    }
}

/**
 * Deconstructed parts of a `Connection`.
 *
 * This allows taking apart a `Connection` at a later time, in order to
 * reclaim the IO object, and additional related pieces.
 */
public open class Parts<T>(
    /**
     * The original IO object used in the handshake.
     */
    public var io: T,
    /**
     * A buffer of bytes that have been read but not processed as HTTP.
     *
     * For instance, if the `Connection` is used for an HTTP upgrade request,
     * it is possible the server sent back the first bytes of the new protocol
     * along with the response upgrade.
     *
     * You will want to check for any existing bytes if you plan to continue
     * communicating on the IO object.
     */
    public var readBuf: Bytes,
) {
    override fun toString(): String = "Parts(io=$io, readBuf=$readBuf)"

    public companion object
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
public open class Connection<T, B> internal constructor(
    innerCtorArg: Dispatcher<T, B>,
) : Future<io.github.kotlinmania.hyper.error.Result<Unit>> where T : Read, T : Write, B : Body {
    public var inner: Dispatcher<T, B> = innerCtorArg
        internal set

    /**
     * Return the inner IO object, and additional information.
     *
     * Only works for HTTP/1 connections. HTTP/2 connections will panic.
     */
    public open fun intoParts(): Parts<T> {
        val (io, readBuf, _) = this.inner.intoInner()
        return Parts(io = io, readBuf = readBuf)
    }

    /**
     * Poll the connection for completion, but without calling `shutdown`
     * on the underlying IO.
     *
     * This is useful to allow running a connection while doing an HTTP
     * upgrade. Once the upgrade is completed, the connection would be "done",
     * but it is not desired to actually shutdown the IO object. Instead you
     * would take it back using `intoParts`.
     *
     * Use [`pollFn`](https://docs.rs/futures/0.1.25/futures/future/fn.pollFn.html)
     * and [`tryReady`](https://docs.rs/futures/0.1.25/futures/macro.tryReady.html)
     * to work with this function; or use the `withoutShutdown` wrapper.
     */
    public open fun pollWithoutShutdown(cx: Context): Poll<io.github.kotlinmania.hyper.error.Result<Unit>> = this.inner.pollWithoutShutdown(cx)

    /**
     * Prevent shutdown of the underlying IO object at the end of service the request,
     * instead run `intoParts`. This is a convenience wrapper over `pollWithoutShutdown`.
     *
     * # Errors
     *
     * Returns an error if the connection encounters an error while being polled to completion.
     */
    public open fun withoutShutdown(): io.github.kotlinmania.hyper.error.Result<Parts<T>> {
        var conn: Connection<T, B>? = this
        return pollFn(closure@{ cx ->
            when (val tryResult = ready((conn ?: error("client connection polled after completion")).pollWithoutShutdown(cx))) {
                is Result.Ok<*, *> -> tryResult.okValue()
                is Result.Err<*, *> -> return@closure Result.Err(tryResult.errValue())
            }
            Poll.Ready(Result.Ok<Parts<T>, Error>((conn.also { conn = null } ?: error("client connection missing before completion")).intoParts()))
        })
    }

    // ===== impl Connection

    /**
     * Enable this connection to support higher-level HTTP upgrades.
     *
     * See [the `upgrade` module](upgrade) for more.
     */
    public open fun withUpgrades(): UpgradeableConnection<T, B> = UpgradeableConnection(inner = this)

    public open fun fmt(f: StringBuilder): Result<Unit, Error> =
        run {
            debugStructNew(f, "Connection").finish()
            Result.Ok<Unit, Error>(Unit)
        }

    public open fun poll(cx: Context): Poll<io.github.kotlinmania.hyper.error.Result<Unit>> {
        return when (val matchVal = when (val tryResult = ready(Pin.new(this.inner).poll(cx))) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err(tryResult.errValue()) }) {
            Dispatched.Shutdown -> Poll.Ready(Result.Ok<Unit, Any?>(Unit))
            is Dispatched.Upgrade -> {
                val (pending) = matchVal
                // With no `Send` bound on `I`, we can't try to do
                // upgrades here. In case a user was trying to use
                // `upgrade` with this API, send a special
                // error letting them know about that.
                pending.manual()
                Poll.Ready(Result.Ok<Unit, Any?>(Unit))
            }
        }
    }

    public companion object {
        public operator fun <T, B> invoke(
            inner: Dispatcher<T, B>,
        ): Connection<T, B> where T : Read, T : Write, B : Body = Connection<T, B>(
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
public open class Builder(
    public var h09Responses: Boolean,
    public var h1ParserConfig: ParserConfig,
    public var h1Writev: Boolean?,
    public var h1TitleCaseHeaders: Boolean,
    public var h1PreserveHeaderCase: Boolean,
    public var h1MaxHeaders: Int?,
    public var h1MaxHeaderSize: Int?,
    public var h1ReadBufExactSize: Int?,
    public var h1MaxBufSize: Int?,
) {
    public open fun clone(): Builder = Builder(h09Responses, h1ParserConfig, h1Writev, h1TitleCaseHeaders, h1PreserveHeaderCase, h1MaxHeaders, h1MaxHeaderSize, h1ReadBufExactSize, h1MaxBufSize)

    override fun toString(): String = "Builder(h09Responses=$h09Responses, h1ParserConfig=$h1ParserConfig, h1Writev=$h1Writev, h1TitleCaseHeaders=$h1TitleCaseHeaders, h1PreserveHeaderCase=$h1PreserveHeaderCase, h1MaxHeaders=$h1MaxHeaders, h1MaxHeaderSize=$h1MaxHeaderSize, h1ReadBufExactSize=$h1ReadBufExactSize, h1MaxBufSize=$h1MaxBufSize)"

    // ===== impl Builder

    /**
     * Set whether HTTP/0.9 responses should be tolerated.
     *
     * Default is false.
     */
    public open fun http09Responses(enabled: Boolean): Builder {
        this.h09Responses = enabled
        return this
    }

    /**
     * Set whether HTTP/1 connections will accept spaces between header names
     * and the colon that follow them in responses.
     *
     * You probably don't need this, here is what [RFC 7230 Section 3.2.4.] has
     * to say about it:
     *
     * > No whitespace is allowed between the header field-name and colon. In
     * > the past, differences in the handling of such whitespace have led to
     * > security vulnerabilities in request routing and response handling. A
     * > server MUST reject any received request message that contains
     * > whitespace between a header field-name and colon with a response code
     * > of 400 (Bad Request). A proxy MUST remove any such whitespace from a
     * > response message before forwarding the message downstream.
     *
     * Default is false.
     *
     * [RFC 7230 Section 3.2.4.]: https://tools.ietf.org/html/rfc7230#section-3.2.4
     */
    public open fun allowSpacesAfterHeaderNameInResponses(enabled: Boolean): Builder {
        this.h1ParserConfig.allowSpacesAfterHeaderNameInResponses(enabled)
        return this
    }

    /**
     * Set whether HTTP/1 connections will accept obsolete line folding for
     * header values.
     *
     * Newline codepoints (`\r` and `\n`) will be transformed to spaces when
     * parsing.
     *
     * You probably don't need this, here is what [RFC 7230 Section 3.2.4.] has
     * to say about it:
     *
     * > A server that receives an obs-fold in a request message that is not
     * > within a message/http container MUST either reject the message by
     * > sending a 400 (Bad Request), preferably with a representation
     * > explaining that obsolete line folding is unacceptable, or replace
     * > each received obs-fold with one or more SP octets prior to
     * > interpreting the field value or forwarding the message downstream.
     *
     * > A proxy or gateway that receives an obs-fold in a response message
     * > that is not within a message/http container MUST either discard the
     * > message and replace it with a 502 (Bad Gateway) response, preferably
     * > with a representation explaining that unacceptable line folding was
     * > received, or replace each received obs-fold with one or more SP
     * > octets prior to interpreting the field value or forwarding the
     * > message downstream.
     *
     * > A user agent that receives an obs-fold in a response message that is
     * > not within a message/http container MUST replace each received
     * > obs-fold with one or more SP octets prior to interpreting the field
     * > value.
     *
     * Default is false.
     *
     * [RFC 7230 Section 3.2.4.]: https://tools.ietf.org/html/rfc7230#section-3.2.4
     */
    public open fun allowObsoleteMultilineHeadersInResponses(enabled: Boolean): Builder {
        this.h1ParserConfig.allowObsoleteMultilineHeadersInResponses(enabled)
        return this
    }

    /**
     * Set whether HTTP/1 connections will silently ignored malformed header lines.
     *
     * If this is enabled and a header line does not start with a valid header
     * name, or does not include a colon at all, the line will be silently ignored
     * and no error will be reported.
     *
     * Default is false.
     */
    public open fun ignoreInvalidHeadersInResponses(enabled: Boolean): Builder {
        this.h1ParserConfig.ignoreInvalidHeadersInResponses(enabled)
        return this
    }

    /**
     * Set whether HTTP/1 connections should try to use vectored writes,
     * or always flatten into a single buffer.
     *
     * Note that setting this to false may mean more copies of body data,
     * but may also improve performance when an IO transport doesn't
     * support vectored writes well, such as most TLS implementations.
     *
     * Setting this to true will force hyper to use queued strategy,
     * which may eliminate unnecessary cloning on some TLS backends.
     *
     * Default is `auto`. In this mode hyper will try to guess which
     * mode to use.
     */
    public open fun writev(enabled: Boolean): Builder {
        this.h1Writev = enabled
        return this
    }

    /**
     * Set whether HTTP/1 connections will write header names as title case at
     * the socket level.
     *
     * Default is false.
     */
    public open fun titleCaseHeaders(enabled: Boolean): Builder {
        this.h1TitleCaseHeaders = enabled
        return this
    }

    /**
     * Set whether to support preserving original header cases.
     *
     * Currently, this will record the original cases received, and store them
     * in a private extension on the `Response`. It will also look for and use
     * such an extension in any provided `Request`.
     *
     * Since the relevant extension is still private, there is no way to
     * interact with the original cases. The only effect this can have now is
     * to forward the cases in a proxy-like fashion.
     *
     * Default is false.
     */
    public open fun preserveHeaderCase(enabled: Boolean): Builder {
        this.h1PreserveHeaderCase = enabled
        return this
    }

    /**
     * Set the maximum number of headers.
     *
     * When a response is received, the parser will reserve a buffer to store headers for optimal
     * performance.
     *
     * If client receives more headers than the buffer size, the error "message header too large"
     * is returned.
     *
     * Note that headers is allocated on the stack by default, which has higher performance. After
     * setting this value, headers will be allocated in heap memory, that is, heap memory
     * allocation will occur for each response, and there will be a performance drop of about 5%.
     *
     * Default is 100.
     */
    public open fun maxHeaders(value: Int): Builder {
        this.h1MaxHeaders = value
        return this
    }

    /**
     * Set the maximum size of response headers (including the status line) in bytes.
     *
     * If the server sends headers exceeding this limit, the error "message head is too large"
     * is returned.
     *
     * If not configured, then the [`maxBufSize`](Builder.maxBufSize) will naturally be reached and applied.
     *
     * This value is also used as the maximum size limit for chunked trailers.
     *
     * Default is `None`.
     */
    public open fun maxHeaderSize(value: Int): Builder {
        this.h1MaxHeaderSize = value
        return this
    }

    /**
     * Sets the exact size of the read buffer to *always* use.
     *
     * Note that setting this option unsets the `maxBufSize` option.
     *
     * Default is an adaptive read buffer.
     */
    public open fun readBufExactSize(sz: Int?): Builder {
        this.h1ReadBufExactSize = sz
        this.h1MaxBufSize = null
        return this
    }

    /**
     * Set the maximum buffer size for the connection.
     *
     * Default is ~400kb.
     *
     * Note that setting this option unsets the `readExactBufSize` option.
     *
     * # Panics
     *
     * The minimum value allowed is 8192. This method panics if the passed `max` is less than the minimum.
     */
    public open fun maxBufSize(max: Int): Builder {
        check(max >= MINIMUM_MAX_BUFFER_SIZE) { "the max_buf_size cannot be smaller than the minimum that h1 specifies." }
        this.h1MaxBufSize = max
        this.h1ReadBufExactSize = null
        return this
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
     * Returns an error if the HTTP/1connection handshake fails.
     */
    public open fun <T, B> handshake(io: T): Future<io.github.kotlinmania.hyper.error.Result<Pair<SendRequest<B>, Connection<T, B>>>> where T : Read, T : Write, B : Body {
        val opts = this.clone()
        return run {
            val (tx, rx) = channel()
            val conn = Conn.new(io)
            conn.setH1ParserConfig(opts.h1ParserConfig)
            when (val matchVal = opts.h1Writev) {
                null -> {}
                else -> {
                    val writev = matchVal
                    if (writev) {
                        conn.setWriteStrategyQueue()
                    } else {
                        conn.setWriteStrategyFlatten()
                    }
                }
            }
            if (opts.h1TitleCaseHeaders) {
                conn.setTitleCaseHeaders()
            }
            if (opts.h1PreserveHeaderCase) {
                conn.setPreserveHeaderCase()
            }
            when (val matchVal1 = opts.h1MaxHeaders) {
                null -> {}
                else -> {
                    val maxHeaders = matchVal1
                    conn.setHttp1MaxHeaders(maxHeaders)
                }
            }
            when (val matchVal2 = opts.h1MaxHeaderSize) {
                null -> {}
                else -> {
                    val maxHeaderSize = matchVal2
                    conn.setHttp1MaxHeaderSize(maxHeaderSize)
                }
            }
            if (opts.h09Responses) {
                conn.setH09Responses()
            }
            when (val matchVal3 = opts.h1ReadBufExactSize) {
                null -> {}
                else -> {
                    val sz = matchVal3
                    conn.setReadBufExactSize(sz)
                }
            }
            when (val matchVal4 = opts.h1MaxBufSize) {
                null -> {}
                else -> {
                    val max = matchVal4
                    conn.setMaxBufSize(max)
                }
            }
            val cd = Client.new(rx)
            val proto = io.github.kotlinmania.hyper.proto.h1.dispatch.Dispatcher.new(cd, conn)
            Result.Ok(Pair(SendRequest(dispatch = tx), Connection(inner = proto)))
        }
    }

    public companion object {
        /**
         * Creates a new connection builder.
         */
        public fun new(): Builder = Builder(h09Responses = false, h1Writev = null, h1ReadBufExactSize = null, h1ParserConfig = ParserConfig.default(), h1TitleCaseHeaders = false, h1PreserveHeaderCase = false, h1MaxHeaders = null, h1MaxHeaderSize = null, h1MaxBufSize = null)
    }
}

/**
 * Returns a handshake future over some IO.
 *
 * This is a shortcut for `Builder.new().handshake(io)`.
 * See [`client.conn`](client.conn) for more.
 *
 * # Errors
 *
 * Returns an error if the HTTP/1 connection handshake fails.
 */
public fun <T, B> handshake(io: T): io.github.kotlinmania.hyper.error.Result<Pair<SendRequest<B>, Connection<T, B>>> where T : Read, T : Write, B : Body = Builder.new().handshake(io)

/**
 * Sends a `Request` on the associated connection.
 *
 * Returns a future that if successful, yields the `Response`.
 *
 * `req` must have a `Host` header.
 *
 * # Uri
 *
 * The `Uri` of the request is serialized as-is.
 *
 * - Usually you want origin-form (`/ path query`).
 * - For sending to an HTTP proxy, you want to send in absolute-form
 *   (`https:`).
 *
 * This is however not enforced or validated and it is up to the user
 * of this method to ensure the `Uri` is correct for their intended purpose.
 *
 * # Cancel safety
 *
 * Dropping the returned future is the supported way to cancel an
 * in-flight HTTP/1 request. Because HTTP/1 has no in-protocol way to
 * abort a single request without affecting the shared connection,
 * hyper closes the underlying connection when a request future is
 * dropped before completion. Any subsequent calls on the same
 * [SendRequest] will return a `canceled` error.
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

// A future binding a connection with a Service with Upgrade support.
//
// This type is unnameable outside the crate.
public open class UpgradeableConnection<T, B> internal constructor(
    innerCtorArg: Connection<T, B>?,
) : Future<io.github.kotlinmania.hyper.error.Result<Unit>> where T : Read, T : Write, B : Body {
    public var inner: Connection<T, B>? = innerCtorArg
        internal set

    public open fun poll(cx: Context): Poll<io.github.kotlinmania.hyper.error.Result<Unit>> =
        run {
            val matchVal = ready(Pin.new((this.inner ?: error("upgradeable client connection polled after upgrade")).inner).poll(cx))
            when {
                matchVal is Result.Ok && matchVal.okValue() == Dispatched.Shutdown -> Poll.Ready(Result.Ok<Unit, Any?>(Unit))
                matchVal is Result.Ok && matchVal.okValue() is Dispatched.Upgrade -> {
                    val okValueVal1 = matchVal.okValue()
                    val (pending) = okValueVal1 as Dispatched.Upgrade
                    val structVal = (this.inner.also { this.inner = null } ?: error("upgradeable client connection missing after upgrade")).intoParts()
                    val io = structVal.io
                    val readBuf = structVal.readBuf
                    pending.fulfill(Upgraded.new(io, readBuf))
                    Poll.Ready(Result.Ok<Unit, Any?>(Unit))
                }
                matchVal is Result.Err -> {
                    val e = matchVal.errValue()
                    Poll.Ready(Result.Err(e))
                }
                else -> error("unreachable")
            }
        }

    public companion object {
        public operator fun <T, B> invoke(
            inner: Connection<T, B>?,
        ): UpgradeableConnection<T, B> where T : Read, T : Write, B : Body = UpgradeableConnection<T, B>(
            innerCtorArg = inner,
        )
    }
}
