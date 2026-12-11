// port-lint: source server/conn/http2.rs
package io.github.kotlinmania.hyper.server.conn.http2

import io.github.kotlinmania.futurescore.Ready
import io.github.kotlinmania.hyper.common.time.Time
import io.github.kotlinmania.hyper.proto.h2.SPEC_WINDOW_SIZE
import io.github.kotlinmania.hyper.proto.h2.server.Config
import io.github.kotlinmania.hyper.proto.h2.server.Server
import io.github.kotlinmania.hyper.proto.h2.server.new
import io.github.kotlinmania.hyper.rt.io.Read
import io.github.kotlinmania.hyper.rt.io.Write
import io.github.kotlinmania.hyper.rt.timer.Timer
import io.github.kotlinmania.pinprojectlite.pinProject
import io.github.kotlinmania.rustlang.core.clone.clone
import io.github.kotlinmania.rustlang.core.cmp.max
import io.github.kotlinmania.rustlang.core.fmt.Error
import io.github.kotlinmania.rustlang.core.fmt.builders.debugStructNew
import io.github.kotlinmania.rustlang.core.fmt.fmt
import io.github.kotlinmania.rustlang.core.pin.Pin
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.task.poll.Poll
import io.github.kotlinmania.rustlang.core.task.wake.Context
import io.github.kotlinmania.rustlang.core.time.Duration

// HTTP/2 Server Connections.

/**
 * A configuration builder for HTTP/2 server connections.
 *
 * **Note**: The default values of options are *not considered stable*. They
 * are subject to change at any time.
 */
public open class Builder<E>(
    public var exec: E,
    internal var timer: Time,
    public var h2Builder: Config,
) {
    public open fun clone(): Builder<E> = Builder(exec, timer, h2Builder)

    override fun toString(): String = "Builder(exec=$exec, timer=$timer, h2Builder=$h2Builder)"

    // ===== impl Builder =====

    /**
     * Returns the executor this builder was created with.
     */
    public open fun executor(): E = this.exec

    /**
     * Configures the maximum number of pending reset streams allowed before a GOAWAY will be sent.
     *
     * This will default to the default value set by the [`h2` crate](https://crates.io/crates/h2).
     * As of v0.4.0, it is 20.
     *
     * See <https://github.com/hyperium/hyper/issues/2877> for more information.
     */
    public open fun maxPendingAcceptResetStreams(max: Int?): Builder<E> {
        this.h2Builder.maxPendingAcceptResetStreams = max
        return this
    }

    /**
     * Configures the maximum number of local reset streams allowed before a GOAWAY will be sent.
     *
     * If not set, hyper will use a default, currently of 1024.
     *
     * If `None` is supplied, hyper will not apply any limit.
     * This is not advised, as it can potentially expose servers to DOS vulnerabilities.
     *
     * See <https://rustsec.org/advisories/RUSTSEC-2024-0003.html> for more information.
     */
    public open fun maxLocalErrorResetStreams(max: Int?): Builder<E> {
        this.h2Builder.maxLocalErrorResetStreams = max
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
    public open fun initialStreamWindowSize(sz: UInt?): Builder<E> {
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
    public open fun initialConnectionWindowSize(sz: UInt?): Builder<E> {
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
     * Sets whether to use an adaptive flow control.
     *
     * Enabling this will override the limits set in
     * `initialStreamWindowSize` and
     * `initialConnectionWindowSize`.
     */
    public open fun adaptiveWindow(enabled: Boolean): Builder<E> {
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
     * Passing `None` will do nothing.
     *
     * If not set, hyper will use a default.
     */
    public open fun maxFrameSize(sz: UInt?): Builder<E> {
        when (val matchVal = sz) {
            null -> {}
            else -> {
                val sz1 = matchVal
                this.h2Builder.maxFrameSize = sz1
            }
        }
        return this
    }

    /**
     * Sets the [`SettingsMaxConcurrentStreams`][spec] option for HTTP2
     * connections.
     *
     * Default is 200, but not part of the stability of hyper. It could change
     * in a future release. You are encouraged to set your own limit.
     *
     * Passing `None` will remove any limit.
     *
     * [spec]: https://httpwg.org/specs/rfc9113.html#SETTINGS_MAX_CONCURRENT_STREAMS
     */
    public open fun maxConcurrentStreams(max: UInt?): Builder<E> {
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
    public open fun keepAliveInterval(interval: Duration?): Builder<E> {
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
    public open fun keepAliveTimeout(timeout: Duration): Builder<E> {
        this.h2Builder.keepAliveTimeout = timeout
        return this
    }

    /**
     * Set the maximum write buffer size for each HTTP/2 stream.
     *
     * Default is currently ~400KB, but may change.
     *
     * # Panics
     *
     * The value must be no larger than `UInt.MAX`.
     */
    public open fun maxSendBufSize(max: Int): Builder<E> {
        check(max <= UInt.MAX_VALUE.toInt())
        this.h2Builder.maxSendBufferSize = max
        return this
    }

    /**
     * Enables the [extended CONNECT protocol].
     *
     * [extended CONNECT protocol]: https://datatracker.ietf.org/doc/html/rfc8441#section-4
     */
    public open fun enableConnectProtocol(): Builder<E> {
        this.h2Builder.enableConnectProtocol = true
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
    public open fun headerTableSize(size: UInt?): Builder<E> {
        this.h2Builder.headerTableSize = size
        return this
    }

    /**
     * Sets the max size of received header frames.
     *
     * Default is currently 16KB, but can change.
     */
    public open fun maxHeaderListSize(max: UInt): Builder<E> {
        this.h2Builder.maxHeaderListSize = max
        return this
    }

    /**
     * Set the timer used in background tasks.
     */
    public open fun <M> timer(timer: M): Builder<E> where M : Timer {
        this.timer = Time.Timer(timer)
        return this
    }

    /**
     * Set whether the `date` header should be included in HTTP responses.
     *
     * Note that including the `date` header is recommended by RFC 9110.
     *
     * Default is true.
     */
    public open fun autoDateHeader(enabled: Boolean): Builder<E> {
        this.h2Builder.dateHeader = enabled
        return this
    }

    public companion object {
        /**
         * Create a new connection builder.
         *
         * This starts with the default options, and an executor which is a type
         * that implements [Http2ServerConnExec] trait.
         */
        public fun <E> new(exec: E): Builder<E> = Builder(exec = exec, timer = Time.Empty, h2Builder = Config.default())
    }
}

// ===== impl Connection =====
public fun <Error, I, S, E> Connection<I, S, E>.fmt(f: StringBuilder): Result<Unit, Error> =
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
public fun <I, S, E> Connection<I, S, E>.gracefulShutdown() where I : Read, I : Write {
    this.conn.gracefulShutdown()
}

public fun <I, S, E> Connection<I, S, E>.poll(cx: Context): Poll<io.github.kotlinmania.hyper.error.Result<Unit>> where I : Read, I : Write =
    run {
        val matchVal = ready(Pin.new(this.conn).poll(cx))
        when (matchVal) { is Result.Ok<*, *> -> {
            val done = matchVal.okValue()
            // Note: the proto.h2.Server no longer needs to return
            // the Dispatched enum
            Poll.Ready(Result.Ok<Unit, Any?>(Unit))
        }; is Result.Err<*, *> -> {
            val e = matchVal.errValue()
            Poll.Ready(Result.Err(e))
        } }
    }

/**
 * Bind a connection together with a [`Service`](service.Service).
 *
 * This returns a Future that must be polled in order for HTTP to be
 * driven on the connection.
 */
public fun <E, S, I> Builder<E>.serveConnection(io: I, service: S): Connection<I, S, E> where I : Read, I : Write {
    val proto = Server.new(io, service, this.h2Builder, this.exec.clone(), this.timer.clone())
    return Connection(conn = proto)
}
