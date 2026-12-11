// port-lint: source server/conn/http1.rs
package io.github.kotlinmania.hyper.server.conn.http1

import io.github.kotlinmania.bytes.bytes.Bytes
import io.github.kotlinmania.futurescore.Ready
import io.github.kotlinmania.httparse.ParserConfig
import io.github.kotlinmania.httpbody.Body
import io.github.kotlinmania.hyper.common.future.pollFn
import io.github.kotlinmania.hyper.common.time.Dur
import io.github.kotlinmania.hyper.common.time.Time
import io.github.kotlinmania.hyper.proto.Dispatched
import io.github.kotlinmania.hyper.proto.h1.ServerTransaction
import io.github.kotlinmania.hyper.proto.h1.conn.Conn
import io.github.kotlinmania.hyper.proto.h1.dispatch.Dispatcher
import io.github.kotlinmania.hyper.proto.h1.dispatch.Server
import io.github.kotlinmania.hyper.proto.h1.io.MINIMUM_MAX_BUFFER_SIZE
import io.github.kotlinmania.hyper.rt.io.Read
import io.github.kotlinmania.hyper.rt.io.Write
import io.github.kotlinmania.hyper.rt.timer.Timer
import io.github.kotlinmania.hyper.upgrade.Upgraded
import io.github.kotlinmania.rustlang.core.clone.clone
import io.github.kotlinmania.rustlang.core.fmt.Error
import io.github.kotlinmania.rustlang.core.fmt.builders.debugStructNew
import io.github.kotlinmania.rustlang.core.fmt.fmt
import io.github.kotlinmania.rustlang.core.future.future.Future
import io.github.kotlinmania.rustlang.core.mem.NativeHandleTypeLayout
import io.github.kotlinmania.rustlang.core.mem.TransparentTypeLayout
import io.github.kotlinmania.rustlang.core.mem.TypeLayout
import io.github.kotlinmania.rustlang.core.mem.allocateNativeCell
import io.github.kotlinmania.rustlang.core.pin.Pin
import io.github.kotlinmania.rustlang.core.ptr.MutPtr
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.task.poll.Poll
import io.github.kotlinmania.rustlang.core.task.wake.Context
import io.github.kotlinmania.rustlang.core.time.Duration
import io.github.kotlinmania.hyper.body.incoming.Incoming as IncomingBody

// HTTP/1 Server Connections.

public typealias Http1Dispatcher<T, B, S> = Dispatcher<Server<S, IncomingBody>, B, T, ServerTransaction>

/**
 * A configuration builder for HTTP/1 server connections.
 *
 * **Note**: The default values of options are *not considered stable*. They
 * are subject to change at any time.
 *
 * # Example
 *
 * ```kotlin
 * var http = Builder.new()
 * // Set options one at a time
 * http.halfClose(false)
 * // Or, chain multiple options
 * http.keepAlive(false).titleCaseHeaders(true).maxBufSize(8192)
 * ```
 *
 * Use [`Builder.serveConnection`](struct.Builder.html#method.serveConnection)
 * to bind the built connection to a service.
 */
public open class Builder(
    public var h1ParserConfig: ParserConfig,
    internal var timer: Time,
    public var h1HalfClose: Boolean,
    public var h1KeepAlive: Boolean,
    public var h1TitleCaseHeaders: Boolean,
    public var h1PreserveHeaderCase: Boolean,
    public var h1MaxHeaders: Int?,
    public var h1MaxHeaderSize: Int?,
    public var h1HeaderReadTimeout: Dur,
    public var h1Writev: Boolean?,
    internal var maxBufSize: Int?,
    internal var pipelineFlush: Boolean,
    public var dateHeader: Boolean,
) {
    public open fun clone(): Builder = Builder(h1ParserConfig, timer, h1HalfClose, h1KeepAlive, h1TitleCaseHeaders, h1PreserveHeaderCase, h1MaxHeaders, h1MaxHeaderSize, h1HeaderReadTimeout, h1Writev, maxBufSize, pipelineFlush, dateHeader)

    override fun toString(): String = "Builder(h1ParserConfig=$h1ParserConfig, timer=$timer, h1HalfClose=$h1HalfClose, h1KeepAlive=$h1KeepAlive, h1TitleCaseHeaders=$h1TitleCaseHeaders, h1PreserveHeaderCase=$h1PreserveHeaderCase, h1MaxHeaders=$h1MaxHeaders, h1MaxHeaderSize=$h1MaxHeaderSize, h1HeaderReadTimeout=$h1HeaderReadTimeout, h1Writev=$h1Writev, maxBufSize=$maxBufSize, pipelineFlush=$pipelineFlush, dateHeader=$dateHeader)"

    // ===== impl Builder =====

    /**
     * Set whether HTTP/1 connections should support half-closures.
     *
     * Clients can chose to shutdown their write-side while waiting
     * for the server to respond. Setting this to `true` will
     * prevent closing the connection immediately if `read`
     * detects an EOF in the middle of a request.
     *
     * Default is `false`.
     */
    public open fun halfClose(value: Boolean): Builder {
        this.h1HalfClose = value
        return this
    }

    /**
     * Enables or disables HTTP/1 keep-alive.
     *
     * Default is `true`.
     */
    public open fun keepAlive(value: Boolean): Builder {
        this.h1KeepAlive = value
        return this
    }

    /**
     * Set whether HTTP/1 connections will write header names as title case at
     * the socket level.
     *
     * Default is `false`.
     */
    public open fun titleCaseHeaders(enabled: Boolean): Builder {
        this.h1TitleCaseHeaders = enabled
        return this
    }

    /**
     * Set whether multiple spaces are allowed as delimiters in request lines.
     *
     * Default is `false`.
     */
    public open fun allowMultipleSpacesInRequestLineDelimiters(enabled: Boolean): Builder {
        this.h1ParserConfig.allowMultipleSpacesInRequestLineDelimiters(enabled)
        return this
    }

    /**
     * Set whether HTTP/1 connections will silently ignored malformed header lines.
     *
     * If this is enabled and a header line does not start with a valid header
     * name, or does not include a colon at all, the line will be silently ignored
     * and no error will be reported.
     *
     * Default is `false`.
     */
    public open fun ignoreInvalidHeaders(enabled: Boolean): Builder {
        this.h1ParserConfig.ignoreInvalidHeadersInRequests(enabled)
        return this
    }

    /**
     * Set whether to support preserving original header cases.
     *
     * Currently, this will record the original cases received, and store them
     * in a private extension on the `Request`. It will also look for and use
     * such an extension in any provided `Response`.
     *
     * Since the relevant extension is still private, there is no way to
     * interact with the original cases. The only effect this can have now is
     * to forward the cases in a proxy-like fashion.
     *
     * Default is `false`.
     */
    public open fun preserveHeaderCase(enabled: Boolean): Builder {
        this.h1PreserveHeaderCase = enabled
        return this
    }

    /**
     * Set the maximum number of headers.
     *
     * When a request is received, the parser will reserve a buffer to store headers for optimal
     * performance.
     *
     * If server receives more headers than the buffer size, it responds to the client with
     * "431 Request Header Fields Too Large".
     *
     * Note that headers is allocated on the stack by default, which has higher performance. After
     * setting this value, headers will be allocated in heap memory, that is, heap memory
     * allocation will occur for each request, and there will be a performance drop of about 5%.
     *
     * Default is 100.
     */
    public open fun maxHeaders(value: Int): Builder {
        this.h1MaxHeaders = value
        return this
    }

    /**
     * Set the maximum size of request headers (including the start line) in bytes.
     *
     * If the client sends headers exceeding this limit, the server responds to the
     * client with "431 Request Header Fields Too Large" and closes the connection.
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
     * Set a timeout for reading client request headers. If a client does not
     * transmit the entire header within this time, the connection is closed.
     *
     * Requires a [Timer] set by [Builder.timer] to take effect. Panics if `headerReadTimeout` is configured
     * without a [Timer].
     *
     * Pass `None` to disable.
     *
     * Default is 30 seconds.
     */
    public open fun headerReadTimeout(readTimeout: Duration?): Builder {
        this.h1HeaderReadTimeout = Dur.Configured(readTimeout)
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
    public open fun writev(value: Boolean): Builder {
        this.h1Writev = value
        return this
    }

    /**
     * Set the maximum buffer size for the connection.
     *
     * Default is ~400kb.
     *
     * # Panics
     *
     * The minimum value allowed is 8192. This method panics if the passed `max` is less than the minimum.
     */
    public open fun maxBufSize(max: Int): Builder {
        check(max >= MINIMUM_MAX_BUFFER_SIZE) { "the max_buf_size cannot be smaller than the minimum that h1 specifies." }
        this.maxBufSize = max
        return this
    }

    /**
     * Set whether the `date` header should be included in HTTP responses.
     *
     * Note that including the `date` header is recommended by RFC 9110.
     *
     * Default is `true`.
     */
    public open fun autoDateHeader(enabled: Boolean): Builder {
        this.dateHeader = enabled
        return this
    }

    /**
     * Aggregates flushes to better support pipelined responses.
     *
     * Experimental, may have bugs.
     *
     * Default is `false`.
     */
    public open fun pipelineFlush(enabled: Boolean): Builder {
        this.pipelineFlush = enabled
        return this
    }

    /**
     * Set the timer used in background tasks.
     */
    public open fun <M> timer(timer: M): Builder where M : Timer {
        this.timer = Time.Timer(timer)
        return this
    }

    /**
     * Bind a connection together with a [`Service`](service.Service).
     *
     * This returns a Future that must be polled in order for HTTP to be
     * driven on the connection.
     *
     * # Panics
     *
     * If a timeout option has been configured, but a `timer` has not been
     * provided, calling `serveConnection` will panic.
     *
     * # Example
     *
     * ```kotlin
     * import io.github.kotlinmania.rustlang.core.result.Result
     *
     * val http = Builder.new()
     * val conn = http.serveConnection(someIo, someService)
     * when (val matchVal = conn) {
     *     is Result.Err -> {
     *         val e = matchVal.errValue()
     *         println("server connection error: $e")
     *     }
     *     else -> {}
     * }
     * ```
     */
    public open fun <I, S> serveConnection(io: I, service: S): Connection<I, S> where I : Read, I : Write {
        var conn = Conn.new(io)
        conn.setH1ParserConfig(this.h1ParserConfig.clone())
        conn.setTimer(this.timer.clone())
        if (!this.h1KeepAlive) {
            conn.disableKeepAlive()
        }
        if (this.h1HalfClose) {
            conn.setAllowHalfClose()
        }
        if (this.h1TitleCaseHeaders) {
            conn.setTitleCaseHeaders()
        }
        if (this.h1PreserveHeaderCase) {
            conn.setPreserveHeaderCase()
        }
        when (val matchVal = this.h1MaxHeaders) {
            null -> {}
            else -> {
                val maxHeaders = matchVal
                conn.setHttp1MaxHeaders(maxHeaders)
            }
        }
        when (val matchVal1 = this.h1MaxHeaderSize) {
            null -> {}
            else -> {
                val maxHeaderSize = matchVal1
                conn.setHttp1MaxHeaderSize(maxHeaderSize)
            }
        }
        when (val matchVal2 = this.timer.check(this.h1HeaderReadTimeout, "header_read_timeout")) {
            null -> {}
            else -> {
                val dur = matchVal2
                conn.setHttp1HeaderReadTimeout(dur)
            }
        }
        when (val matchVal3 = this.h1Writev) {
            null -> {}
            else -> {
                val writev = matchVal3
                if (writev) {
                    conn.setWriteStrategyQueue()
                } else {
                    conn.setWriteStrategyFlatten()
                }
            }
        }
        conn.setFlushPipeline(this.pipelineFlush)
        when (val matchVal4 = this.maxBufSize) {
            null -> {}
            else -> {
                val max = matchVal4
                conn.setMaxBufSize(max)
            }
        }
        if (!this.dateHeader) {
            conn.disableDateHeader()
        }
        val sd = Server.new(service)
        val proto = Dispatcher.new(sd, conn)
        return Connection(conn = proto)
    }

    public companion object {
        /**
         * Create a new connection builder.
         */
        public fun new(): Builder = Builder(h1ParserConfig = ParserConfig.default(), timer = Time.Empty, h1HalfClose = false, h1KeepAlive = true, h1TitleCaseHeaders = false, h1PreserveHeaderCase = false, h1MaxHeaders = null, h1MaxHeaderSize = null, h1HeaderReadTimeout = Dur.Default(Duration.fromSecs(30uL)), h1Writev = null, maxBufSize = null, pipelineFlush = false, dateHeader = true)
    }
}

/**
 * Deconstructed parts of a `Connection`.
 *
 * This allows taking apart a `Connection` at a later time, in order to
 * reclaim the IO object, and additional related pieces.
 */
public open class Parts<T, S>(
    /**
     * The original IO object used in the handshake.
     */
    public var io: T,
    /**
     * A buffer of bytes that have been read but not processed as HTTP.
     *
     * If the client sent additional bytes after its last request, and
     * this connection "ended" with an upgrade, the read buffer will contain
     * those bytes.
     *
     * You will want to check for any existing bytes if you plan to continue
     * communicating on the IO object.
     */
    public var readBuf: Bytes,
    /**
     * The `Service` used to serve this connection.
     */
    public var service: S,
) {
    override fun toString(): String = "Parts(io=$io, readBuf=$readBuf, service=$service)"

    public companion object
}

// ===== impl Connection =====
public fun <Error, I, S> Connection<I, S>.fmt(f: StringBuilder): Result<Unit, Error> =
    run {
        debugStructNew(f, "Connection").finish()
        Result.Ok<Unit, Error>(Unit)
    }

/**
 * Start a graceful shutdown process for this connection.
 *
 * This `Connection` should continue to be polled until shutdown
 * can finish.
 *
 * # Note
 *
 * This should only be called while the `Connection` future is still
 * pending. If called after `Connection.poll` has resolved, this does
 * nothing.
 */
public fun <I, S> Connection<I, S>.gracefulShutdown() where I : Read, I : Write {
    this.conn.disableKeepAlive()
}

/**
 * Return the inner IO object, and additional information.
 *
 * If the IO object has been "rewound" the io will not contain those bytes rewound.
 * This should only be called after `pollWithoutShutdown` signals
 * that the connection is "done". Otherwise, it may not have finished
 * flushing all necessary HTTP bytes.
 *
 * # Panics
 * This method will panic if this connection is using an h2 protocol.
 */
public fun <I, S> Connection<I, S>.intoParts(): Parts<I, S> where I : Read, I : Write {
    val (io, readBuf, dispatch) = this.conn.intoInner()
    return Parts(io = io, readBuf = readBuf, service = dispatch.intoService())
}

/**
 * Poll the connection for completion, but without calling `shutdown`
 * on the underlying IO.
 *
 * This is useful to allow running a connection while doing an HTTP
 * upgrade. Once the upgrade is completed, the connection would be "done",
 * but it is not desired to actually shutdown the IO object. Instead you
 * would take it back using `intoParts`.
 */
public fun <I, S> Connection<I, S>.pollWithoutShutdown(cx: Context): Poll<io.github.kotlinmania.hyper.error.Result<Unit>> where I : Read, I : Write = this.conn.pollWithoutShutdown(cx)

/**
 * Prevent shutdown of the underlying IO object at the end of service the request,
 * instead run `intoParts`. This is a convenience wrapper over `pollWithoutShutdown`.
 *
 * # Error
 *
 * This errors if the underlying connection protocol is not HTTP/1.
 */
public fun <Future, I, S> Connection<I, S>.withoutShutdown(pollFnFutureFn: ((Any?) -> Poll) -> Future<io.github.kotlinmania.hyper.error.Result<Parts<I, S>>>): Future<io.github.kotlinmania.hyper.error.Result<Parts<I, S>>> where I : Read, I : Write {
    var zelf: Connection<I, S>? = this
    return pollFn(closure@{ cx ->
        when (val tryResult = ready((zelf ?: error("server connection polled after completion")).conn.pollWithoutShutdown(cx))) {
            is Result.Ok<*, *> -> tryResult.okValue()
            is Result.Err<*, *> -> return@closure Result.Err(tryResult.errValue())
        }
        Poll.Ready(Result.Ok((zelf.also { zelf = null } ?: error("server connection missing before completion")).intoParts()))
    })
}

/**
 * Enable this connection to support higher-level HTTP upgrades.
 *
 * See [the `upgrade` module](upgrade) for more.
 */
public fun <Error, Future, I, B, S> Connection<I, S>.withUpgrades(): UpgradeableConnection<I, S, B, Error, Future> where I : Read, I : Write, B : Body = UpgradeableConnection(inner = this)

public fun <I, S> Connection<I, S>.poll(cx: Context): Poll<io.github.kotlinmania.hyper.error.Result<Unit>> where I : Read, I : Write =
    run {
        val matchVal = ready(Pin.new(this.conn).poll(cx))
        when (matchVal) { is Result.Ok<*, *> -> {
            val done = matchVal.okValue()
            when (done) {
                Dispatched.Shutdown -> {}
                is Dispatched.Upgrade -> {
                    val (pending) = done
                    // With no `Send` bound on `I`, we can't try to do
                    // upgrades here. In case a user was trying to use
                    // `Body.onUpgrade` with this API, send a special
                    // error letting them know about that.
                    pending.manual()
                }
            }
            Poll.Ready(Result.Ok<Unit, Any?>(Unit))
        }; is Result.Err<*, *> -> {
            val e = matchVal.errValue()
            Poll.Ready(Result.Err(e))
        } }
    }

/**
 * A future binding a connection with a Service with Upgrade support.
 */
public open class UpgradeableConnection<T, S, ResBody, Error, Future> internal constructor(
    public val fieldStorage: MutPtr,
    public val fieldLayout: TypeLayout<Connection<T, S>?> = NativeHandleTypeLayout(),
) {
    public var inner: Connection<T, S>?
        get() = fieldLayout.readNative(fieldStorage.rawAddress)
        internal set(value) { fieldLayout.writeNative(fieldStorage.rawAddress, value) }

    internal constructor(inner: Connection<T, S>?, fieldLayout: TypeLayout<Connection<T, S>?> = NativeHandleTypeLayout()) : this(allocateNativeCell(inner, fieldLayout), fieldLayout)

    public fun pointerLayout(): TypeLayout<UpgradeableConnection<T, S, ResBody, Error, Future>> = TransparentTypeLayout(fieldLayout, { ptr, layout -> UpgradeableConnection<T, S, ResBody, Error, Future>(ptr, layout) }, { it.inner })

    public companion object {
        public operator fun <T, S, ResBody, Error, Future> invoke(inner: Connection<T, S>?, fieldLayout: TypeLayout<Connection<T, S>?> = NativeHandleTypeLayout()): UpgradeableConnection<T, S, ResBody, Error, Future> = UpgradeableConnection<T, S, ResBody, Error, Future>(inner, fieldLayout)

        public fun <T, S, ResBody, Error, Future> fromFieldStorage(fieldStorage: MutPtr, fieldLayout: TypeLayout<Connection<T, S>?> = NativeHandleTypeLayout()): UpgradeableConnection<T, S, ResBody, Error, Future> = UpgradeableConnection<T, S, ResBody, Error, Future>(fieldStorage, fieldLayout)
    }
}

/**
 * Start a graceful shutdown process for this connection.
 *
 * This `Connection` should continue to be polled until shutdown
 * can finish.
 */
public fun <Error, Future, I, B, S> UpgradeableConnection<I, S, B, Error, Future>.gracefulShutdown() where I : Read, I : Write, B : Body {
    // Connection (`inner`) is `None` if it was upgraded (and `poll` is `Ready`).
    // In that case, we don't need to call `gracefulShutdown`.
    when (val matchVal = this.inner) {
        null -> {}
        else -> {
            val conn = matchVal
            Pin.new(conn).gracefulShutdown()
        }
    }
}

/**
 * Return the inner IO object, and additional information provided the connection
 * has not yet been upgraded.
 */
public fun <Error, Future, I, B, S> UpgradeableConnection<I, S, B, Error, Future>.intoParts(): Parts<I, S>? where I : Read, I : Write, B : Body = this.inner?.let({ it.intoParts() })

public fun <Error, Future, I, B, S> UpgradeableConnection<I, S, B, Error, Future>.poll(cx: Context): Poll<io.github.kotlinmania.hyper.error.Result<Unit>> where I : Read, I : Write, B : Body =
    when (val matchVal = this.inner) {
        null -> {
            // inner is `None`, meaning the connection was upgraded, thus it's `Poll.Ready(Ok(()))`
            Poll.Ready(Result.Ok<Unit, Any?>(Unit))
        }
        else -> {
            val conn = matchVal
            run {
                val matchVal1 = ready(Pin.new(conn.conn).poll(cx))
                when {
                    matchVal1 is Result.Ok && matchVal1.okValue() == Dispatched.Shutdown -> Poll.Ready(Result.Ok<Unit, Any?>(Unit))
                    matchVal1 is Result.Ok && matchVal1.okValue() is Dispatched.Upgrade -> {
                        val okValueVal1 = matchVal1.okValue()
                        val (pending) = okValueVal1 as Dispatched.Upgrade
                        val (io, buf, _) = (this.inner.also { this.inner = null } ?: error("upgradeable server connection missing after upgrade")).conn.intoInner()
                        pending.fulfill(Upgraded.new(io, buf))
                        Poll.Ready(Result.Ok<Unit, Any?>(Unit))
                    }
                    matchVal1 is Result.Err -> {
                        val e = matchVal1.errValue()
                        Poll.Ready(Result.Err(e))
                    }
                    else -> error("unreachable")
                }
            }
        }
    }
