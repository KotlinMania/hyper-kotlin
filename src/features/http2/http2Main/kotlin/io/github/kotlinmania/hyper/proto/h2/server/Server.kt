// port-lint: source proto/h2/server.rs
package io.github.kotlinmania.hyper.proto.h2.server

import io.github.kotlinmania.bytes.bytes.Bytes
import io.github.kotlinmania.futurescore.Ready
import io.github.kotlinmania.h2.frame.reason.Reason
import io.github.kotlinmania.h2.server.Builder
import io.github.kotlinmania.h2.server.Connection
import io.github.kotlinmania.h2.server.Handshake
import io.github.kotlinmania.h2.server.SendResponse
import io.github.kotlinmania.h2.server.abruptShutdown
import io.github.kotlinmania.h2.server.pollAccept
import io.github.kotlinmania.h2.server.pollClosed
import io.github.kotlinmania.h2.server.setInitialWindowSize
import io.github.kotlinmania.h2.server.setTargetWindowSize
import io.github.kotlinmania.h2.share.RecvStream
import io.github.kotlinmania.http.header.name.CONTENT_LENGTH
import io.github.kotlinmania.http.header.name.DATE
import io.github.kotlinmania.http.method.Method
import io.github.kotlinmania.http.request.Request
import io.github.kotlinmania.http.response.Response
import io.github.kotlinmania.httpbody.Body
import io.github.kotlinmania.hyper.Pending
import io.github.kotlinmania.hyper.client.conn.http2.handshake
import io.github.kotlinmania.hyper.common.date.updateAndHeaderValue
import io.github.kotlinmania.hyper.common.io.Compat
import io.github.kotlinmania.hyper.common.time.Time
import io.github.kotlinmania.hyper.error.Error
import io.github.kotlinmania.hyper.ext.Protocol
import io.github.kotlinmania.hyper.headers.contentLengthParseAll
import io.github.kotlinmania.hyper.headers.setContentLengthIfMissing
import io.github.kotlinmania.hyper.pending
import io.github.kotlinmania.hyper.proto.Dispatched
import io.github.kotlinmania.hyper.proto.h2.MessageKind
import io.github.kotlinmania.hyper.proto.h2.PipeToSendStream
import io.github.kotlinmania.hyper.proto.h2.SendBuf
import io.github.kotlinmania.hyper.proto.h2.new
import io.github.kotlinmania.hyper.proto.h2.ping.Ponged
import io.github.kotlinmania.hyper.proto.h2.ping.Ponger
import io.github.kotlinmania.hyper.proto.h2.ping.Recorder
import io.github.kotlinmania.hyper.proto.h2.ping.channel
import io.github.kotlinmania.hyper.proto.h2.ping.disabled
import io.github.kotlinmania.hyper.proto.h2.stripConnectionHeaders
import io.github.kotlinmania.hyper.proto.h2.upgrade.pair
import io.github.kotlinmania.hyper.rt.bounds.Http2ServerConnExec
import io.github.kotlinmania.hyper.rt.bounds.Http2UpgradedExec
import io.github.kotlinmania.hyper.rt.io.Read
import io.github.kotlinmania.hyper.rt.io.Write
import io.github.kotlinmania.hyper.server.conn.http2.gracefulShutdown
import io.github.kotlinmania.hyper.upgrade.OnUpgrade
import io.github.kotlinmania.hyper.upgrade.Upgraded
import io.github.kotlinmania.pinprojectlite.pinProject
import io.github.kotlinmania.rustlang.core.clone.clone
import io.github.kotlinmania.rustlang.core.future.future.Future
import io.github.kotlinmania.rustlang.core.pin.Pin
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.task.poll.Poll
import io.github.kotlinmania.rustlang.core.task.wake.Context
import io.github.kotlinmania.rustlang.core.time.Duration
import io.github.kotlinmania.tracing.debug
import io.github.kotlinmania.tracing.trace
import io.github.kotlinmania.tracing.warn
import io.github.kotlinmania.hyper.body.incoming.Incoming as IncomingBody
import io.github.kotlinmania.rustlang.core.error.Error as StdError

// Our defaults are chosen for the "majority" case, which usually are not
// resource constrained, and so the spec default of 64kb can be too limiting
// for performance.
//
// At the same time, a server more often has multiple clients connected, and
// so is more likely to use more resources than a client would.
public val DEFAULT_CONN_WINDOW: UInt = 1024u * 1024u

// 1mb
public val DEFAULT_STREAM_WINDOW: UInt = 1024u * 1024u

// 1mb
public val DEFAULT_MAX_FRAME_SIZE: UInt = 1024u * 16u

// 16kb
public val DEFAULT_MAX_SEND_BUF_SIZE: Int = 1024 * 400

// 400kb
public val DEFAULT_SETTINGS_MAX_HEADER_LIST_SIZE: UInt = 1024u * 16u

// 16kb
public val DEFAULT_MAX_LOCAL_ERROR_RESET_STREAMS: Int = 1024

public open class Config(
    public var adaptiveWindow: Boolean,
    public var initialConnWindowSize: UInt,
    public var initialStreamWindowSize: UInt,
    public var maxFrameSize: UInt,
    public var enableConnectProtocol: Boolean,
    public var maxConcurrentStreams: UInt?,
    public var maxPendingAcceptResetStreams: Int?,
    public var maxLocalErrorResetStreams: Int?,
    public var keepAliveInterval: Duration?,
    public var keepAliveTimeout: Duration,
    public var maxSendBufferSize: Int,
    public var headerTableSize: UInt?,
    public var maxHeaderListSize: UInt,
    public var dateHeader: Boolean,
) {
    public open fun clone(): Config = Config(adaptiveWindow, initialConnWindowSize, initialStreamWindowSize, maxFrameSize, enableConnectProtocol, maxConcurrentStreams, maxPendingAcceptResetStreams, maxLocalErrorResetStreams, keepAliveInterval, keepAliveTimeout, maxSendBufferSize, headerTableSize, maxHeaderListSize, dateHeader)

    override fun toString(): String = "Config(adaptiveWindow=$adaptiveWindow, initialConnWindowSize=$initialConnWindowSize, initialStreamWindowSize=$initialStreamWindowSize, maxFrameSize=$maxFrameSize, enableConnectProtocol=$enableConnectProtocol, maxConcurrentStreams=$maxConcurrentStreams, maxPendingAcceptResetStreams=$maxPendingAcceptResetStreams, maxLocalErrorResetStreams=$maxLocalErrorResetStreams, keepAliveInterval=$keepAliveInterval, keepAliveTimeout=$keepAliveTimeout, maxSendBufferSize=$maxSendBufferSize, headerTableSize=$headerTableSize, maxHeaderListSize=$maxHeaderListSize, dateHeader=$dateHeader)"

    public companion object {
        public fun default(): Config = Config(adaptiveWindow = false, initialConnWindowSize = DEFAULT_CONN_WINDOW, initialStreamWindowSize = DEFAULT_STREAM_WINDOW, maxFrameSize = DEFAULT_MAX_FRAME_SIZE, enableConnectProtocol = false, maxConcurrentStreams = 200u, maxPendingAcceptResetStreams = null, maxLocalErrorResetStreams = DEFAULT_MAX_LOCAL_ERROR_RESET_STREAMS, headerTableSize = null, keepAliveInterval = null, keepAliveTimeout = Duration.fromSecs(20uL), maxSendBufferSize = DEFAULT_MAX_SEND_BUF_SIZE, maxHeaderListSize = DEFAULT_SETTINGS_MAX_HEADER_LIST_SIZE, dateHeader = true)
    }
}

// @expect(clippy.largeEnumVariant, reason = "the whole future is boxed")
public sealed class State<T, B> {
    public class Handshaking<T, B> internal constructor(public var pingConfig: io.github.kotlinmania.hyper.proto.h2.ping.Config, hsCtorArg: Handshake<Compat<T>, SendBuf<Data>>) : State<T, B>() {
        public var hs: Handshake<Compat<T>, SendBuf<Data>> = hsCtorArg
            internal set

        public operator fun component1(): io.github.kotlinmania.hyper.proto.h2.ping.Config = this.pingConfig

        public operator fun component2(): Handshake<Compat<T>, SendBuf<Data>> = this.hs

        public fun copy(pingConfig: io.github.kotlinmania.hyper.proto.h2.ping.Config = this.pingConfig, hs: Handshake<Compat<T>, SendBuf<Data>> = this.hs): Handshaking<T, B> = Handshaking<T, B>(pingConfig = pingConfig, hsCtorArg = hs)

        override fun equals(other: Any?): Boolean {
            if (this === other) return true
            if (other !is Handshaking<*, *>) return false
            if (this.pingConfig != other.pingConfig) return false
            if (this.hs != other.hs) return false
            return true
        }

        override fun hashCode(): Int {
            var result = this.pingConfig.hashCode()
            result = 31 * result + this.hs.hashCode()
            return result
        }

        public companion object {
            public operator fun <T, B> invoke(
                pingConfig: io.github.kotlinmania.hyper.proto.h2.ping.Config,
                hs: Handshake<Compat<T>, SendBuf<Data>>,
            ): Handshaking<T, B> = Handshaking<T, B>(
                pingConfig = pingConfig,
                hsCtorArg = hs,
            )
        }
    }
    public class Serving<T, B> internal constructor(valueCtorArg: io.github.kotlinmania.hyper.proto.h2.server.Serving<T, B>) : State<T, B>() {
        public var value: io.github.kotlinmania.hyper.proto.h2.server.Serving<T, B> = valueCtorArg
            internal set

        public operator fun component1(): io.github.kotlinmania.hyper.proto.h2.server.Serving<T, B> = this.value

        public fun copy(value: io.github.kotlinmania.hyper.proto.h2.server.Serving<T, B> = this.value): Serving<T, B> = Serving<T, B>(valueCtorArg = value)

        override fun equals(other: Any?): Boolean {
            if (this === other) return true
            if (other !is Serving<*, *>) return false
            if (this.value != other.value) return false
            return true
        }

        override fun hashCode(): Int = this.value.hashCode()

        public companion object {
            public operator fun <T, B> invoke(
                value: io.github.kotlinmania.hyper.proto.h2.server.Serving<T, B>,
            ): Serving<T, B> = Serving<T, B>(
                valueCtorArg = value,
            )
        }
    }
}

public open class Serving<T, B> internal constructor(
    public var ping: Pair<Recorder, Ponger>?,
    connCtorArg: Connection<Compat<T>, SendBuf<Data>>,
    public var closing: Error?,
    public var dateHeader: Boolean,
) where B : Body {
    public var conn: Connection<Compat<T>, SendBuf<Data>> = connCtorArg
        internal set

    public companion object {
        public operator fun <T, B> invoke(
            ping: Pair<Recorder, Ponger>?,
            conn: Connection<Compat<T>, SendBuf<Data>>,
            closing: Error?,
            dateHeader: Boolean,
        ): Serving<T, B> where B : Body = Serving<T, B>(
            ping = ping,
            connCtorArg = conn,
            closing = closing,
            dateHeader = dateHeader,
        )
    }
}

public fun <T, S, B, E> Server.Companion.new(io: T, service: S, config: Config, exec: E, timer: Time): Server<T, S, B, E> where T : Read, T : Write, B : Body {
    val builder = Builder.default()
    builder
        .initialWindowSize(config.initialStreamWindowSize)
        .initialConnectionWindowSize(config.initialConnWindowSize)
        .maxFrameSize(config.maxFrameSize)
        .maxHeaderListSize(config.maxHeaderListSize)
        .maxLocalErrorResetStreams(config.maxLocalErrorResetStreams)
        .maxSendBufferSize(config.maxSendBufferSize)
    when (val matchVal = config.maxConcurrentStreams) {
        null -> {}
        else -> {
            val max = matchVal
            builder.maxConcurrentStreams(max)
        }
    }
    when (val matchVal1 = config.maxPendingAcceptResetStreams) {
        null -> {}
        else -> {
            val max1 = matchVal1
            builder.maxPendingAcceptResetStreams(max1)
        }
    }
    when (val matchVal2 = config.headerTableSize) {
        null -> {}
        else -> {
            val size = matchVal2
            builder.headerTableSize(size)
        }
    }
    if (config.enableConnectProtocol) {
        builder.enableConnectProtocol()
    }
    val handshake = builder.handshake(Compat.new(io))
    val bdp =
        if (config.adaptiveWindow) {
            config.initialStreamWindowSize
        } else {
            null
        }
    val pingConfig = io.github.kotlinmania.hyper.proto.h2.ping.Config(bdpInitialWindow = bdp, keepAliveInterval = config.keepAliveInterval, keepAliveTimeout = config.keepAliveTimeout, keepAliveWhileIdle = true)
    return Server(exec = exec, timer = timer, state = State.Handshaking(pingConfig = pingConfig, hs = handshake), service = service, dateHeader = config.dateHeader, closePending = false)
}

public fun <T, S, B, E> Server<T, S, B, E>.gracefulShutdown() where T : Read, T : Write, B : Body {
    when (val matchVal = this.state) {
        is State.Handshaking<*, *> -> {
            this.closePending = true
        }
        is State.Serving<*, *> -> {
            val (srv) = matchVal as State.Serving<T, B>
            if (srv.closing == null) {
                srv.conn.gracefulShutdown()
            }
        }
    }
}

public fun <T, S, B, E> Server<T, S, B, E>.poll(cx: Context, newH2ErrorFn: (Any?) -> Any?): Poll<io.github.kotlinmania.hyper.error.Result<Dispatched>> where T : Read, T : Write, B : Body {
    val me = this
    while (true) {
        val next =
            when (val matchVal = me.state) {
                is State.Handshaking<*, *> -> {
                    val hs = (matchVal as State.Handshaking<T, B>).hs
                    val pingConfig = (matchVal as State.Handshaking<T, B>).pingConfig
                    var conn = when (val tryResult = ready(Pin.new(hs).poll(cx).mapErr({ newH2ErrorFn(it) }))) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err(tryResult.errValue()) }
                    val ping =
                        if (pingConfig.isEnabled()) {
                            val pp = conn.pingPong().expect("conn.ping_pong")
                            channel(pp, pingConfig, me.timer.clone())
                        } else {
                            null
                        }
                    State.Serving(Serving(ping = ping, conn = conn, closing = null, dateHeader = me.dateHeader))
                }
                is State.Serving<*, *> -> {
                    val (srv) = matchVal as State.Serving<T, B>
                    // gracefulShutdown was called before handshaking finished,
                    if (me.closePending && srv.closing == null) {
                        srv.conn.gracefulShutdown()
                    }
                    when (val tryResult = ready(srv.pollServer(cx, me.service, me.exec, newH2ErrorFn))) {
                        is Result.Ok<*, *> -> tryResult.okValue()
                        is Result.Err<*, *> -> return Result.Err(tryResult.errValue())
                    }
                    return Poll.Ready(Result.Ok(Dispatched.Shutdown))
                }
            }
        me.state = next
    }
}

public fun <Error, Future, T, B, S, E> Serving<T, B>.pollServer(cx: Context, service: S, exec: E, callSFn: (S, Request<IncomingBody>) -> Future, newH2ErrorFn: (Any?) -> Any?): Poll<io.github.kotlinmania.hyper.error.Result<Unit>> where T : Read, T : Write, B : Body, E : Http2ServerConnExec<Future, B> {
    if (this.closing == null) {
        while (true) {
            this.pollPing(cx)
            when (val matchVal = ready(this.conn.pollAccept(cx))) {
                is Result.Ok -> {
                    val okValueVal = matchVal.okValue()
                    val req = okValueVal.first
                    var respond = okValueVal.second
                    run {
                        trace("incoming request")
                    }
                    val contentLength = contentLengthParseAll(req.headers())
                    val ping = (this.ping?.let({ ping -> ping.first.clone() }) ?: disabled())
                    // Record the headers received
                    ping.recordNonData()
                    val isConnect = req.method() == Method.CONNECT
                    var (parts, stream) = req.intoParts()
                    var (req1, connectParts) =
                        if (!isConnect) {
                            Pair(Request.fromParts(parts, IncomingBody.h2(stream, contentLength.into(), ping)), null)
                        } else {
                            if (contentLength.mapOr(false, { len -> len != 0 })) {
                                respond.sendReset(Reason.INTERNAL_ERROR)
                                continue
                            }
                            val (pending, upgrade) = pending()
                            check(parts.extensions.get<OnUpgrade>() == null)
                            parts.extensions.insert(upgrade)
                            Pair(Request.fromParts(parts, IncomingBody.empty()), ConnectParts(pending = ::pending, ping = ping, recvStream = stream))
                        }
                    when (val matchVal1 = req1.extensionsMut().remove<io.github.kotlinmania.h2.ext.Protocol>()) {
                        null -> {}
                        else -> {
                            val protocol = matchVal1
                            req1.extensionsMut().insert(Protocol.fromInner(protocol))
                        }
                    }
                    val fut = H2Stream.new(callSFn(service, req1), connectParts, respond, this.dateHeader, exec.clone())
                    exec.executeH2stream(fut)
                }
                is Result.Err -> {
                    val e = matchVal.errValue()
                    return Poll.Ready(Result.Err(newH2ErrorFn(e)))
                }
                null -> {
                    // no more incoming streams...
                    when (val matchVal2 = this.ping) {
                        null -> {}
                        else -> {
                            val ping1 = matchVal2.first
                            when (val tryResult = ping1.ensureNotTimedOut()) {
                                is Result.Ok<*, *> -> tryResult.okValue()
                                is Result.Err<*, *> -> return Result.Err(tryResult.errValue())
                            }
                        }
                    }
                    return Poll.Ready(Result.Ok<Unit, Any?>(Unit))
                }
            }
        }
    }
    check(this.closing != null) { "poll_server broke loop without closing" }
    when (val tryResult = ready(this.conn.pollClosed(cx).mapErr({ newH2ErrorFn(it) }))) {
        is Result.Ok<*, *> -> tryResult.okValue()
        is Result.Err<*, *> -> return Result.Err(tryResult.errValue())
    }
    return Poll.Ready(Result.Err((this.closing.also { this.closing = null } ?: error("polled after error"))))
}

public fun <T, B> Serving<T, B>.pollPing(cx: Context) where T : Read, T : Write, B : Body {
    when (val matchVal = this.ping) {
        null -> {}
        else -> {
            val estimator = matchVal.second
            run {
                val matchVal1 = estimator.poll(cx)
                when {
                    matchVal1 is Poll.Ready && matchVal1.value is Ponged.SizeUpdate -> {
                        val (wnd) = matchVal1.value as Ponged.SizeUpdate
                        this.conn.setTargetWindowSize(wnd)
                        this.conn.setInitialWindowSize(wnd)
                    }
                    matchVal1 is Poll.Ready && matchVal1.value == Ponged.KeepAliveTimedOut -> {
                        this.conn.abruptShutdown(Reason.NO_ERROR)
                    }
                    else -> {}
                }
            }
        }
    }
}

public open class ConnectParts(
    public var pending: Pending,
    public var ping: Recorder,
    public var recvStream: RecvStream,
) {
    public companion object
}

public fun <F, B, E> H2Stream.Companion.new(fut: F, connectParts: ConnectParts?, respond: SendResponse<SendBuf<Data>>, dateHeader: Boolean, exec: E): H2Stream<F, B, E> where B : Body = H2Stream(reply = respond, state = H2StreamState.Service(fut = fut, connectParts = connectParts), dateHeader = dateHeader, exec = exec)

public fun <F, B, Ex> H2Stream<F, B, Ex>.poll2(cx: Context, newH2ErrorFn: (Any?) -> Any?, newUserHeaderErrorFn: () -> Error, newUserServiceErrorFn: (Any?) -> Any?): Poll<io.github.kotlinmania.hyper.error.Result<Unit>> where F : Future<Result<Response<B>, StdError>>, B : Body, Ex : Http2UpgradedExec<Data> {
    val me = this.asMut().project()
    while (true) {
        val next =
            when (val matchVal = me.state.asMut().project()) {
                is H2StreamStateProj.Service -> {
                    val h = matchVal.fut
                    var connectParts = matchVal.connectParts
                    val res =
                        run {
                            val matchVal1 = h.poll(cx)
                            when {
                                matchVal1 is Poll.Ready && matchVal1.value is Result.Ok -> {
                                    val r = matchVal1.value.okValue()
                                    r
                                }
                                matchVal1 == Poll.Pending -> {
                                    // Response is not yet ready, so we want to check if the client has sent a
                                    // RST_STREAM frame which would cancel the current request.
                                    when (val matchVal2 = when (val tryResult = me.reply.pollReset(cx).mapErr({ newH2ErrorFn(it) })) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err(tryResult.errValue()) }) {
                                        is Poll.Ready -> {
                                            val (reason) = matchVal2
                                            return Poll.Ready(Result.Err(newH2ErrorFn(reason.into())))
                                        }
                                        else -> {}
                                    }
                                    return Poll.Pending
                                }
                                matchVal1 is Poll.Ready && matchVal1.value is Result.Err -> {
                                    val e = matchVal1.value.errValue()
                                    val err = newUserServiceErrorFn(e)
                                    run {
                                        warn("http2 service errored: {}", err)
                                    }
                                    me.reply.sendReset(err.h2Reason())
                                    return Poll.Ready(Result.Err(err))
                                }
                                else -> error("unreachable")
                            }
                        }
                    val (head, body) = res.intoParts()
                    var res1 = Response.fromParts(head, Unit)
                    stripConnectionHeaders(res1.headersMut(), MessageKind.Response)
                    // set Date header if it isn't already set if instructed
                    if (me.dateHeader) {
                        res1.headersMut().entry(DATE).orInsertWith(updateAndHeaderValue)
                    }
                    when (val matchVal3 = connectParts.take()) {
                        null -> {}
                        else -> {
                            val connectParts1 = matchVal3
                            if (res1.status().isSuccess()) {
                                if (contentLengthParseAll(res1.headers()).mapOr(false, { len -> len != 0 })) {
                                    me.reply.sendReset(Reason.INTERNAL_ERROR)
                                    return Poll.Ready(Result.Err(newUserHeaderErrorFn()))
                                }
                                if (res1.headersMut().remove(CONTENT_LENGTH) != null) {}
                                val sendStream = run {
                                    val matchVal4 = me.reply.sendResponse(res1, false)
                                    when (matchVal4) { is Result.Ok<*, *> -> {
                                        val tx = matchVal4.okValue()
                                        tx
                                    }; is Result.Err<*, *> -> {
                                        val e1 = matchVal4.errValue()
                                        run {
                                            debug("send response error: {}", e1)
                                        }
                                        me.reply.sendReset(Reason.INTERNAL_ERROR)
                                        return Poll.Ready(Result.Err(newH2ErrorFn(e1)))
                                    } }
                                }
                                val (h2Up, upTask) = pair(sendStream, connectParts1.recvStream, connectParts1.ping)
                                connectParts1.pending.fulfill(Upgraded.new(h2Up, Bytes.new()))
                                this.exec.executeUpgrade(upTask)
                                return Poll.Ready(Result.Ok<Unit, Any?>(Unit))
                            }
                        }
                    }
                    if (!body.isEndStream()) {
                        // automatically set Content-Length from body...
                        when (val matchVal5 = body.sizeHint().exact()) {
                            null -> {}
                            else -> {
                                val len = matchVal5
                                setContentLengthIfMissing(res1.headersMut(), len)
                            }
                        }
                        val bodyTx = run {
                            val matchVal6 = me.reply.sendResponse(res1, false)
                            when (matchVal6) { is Result.Ok<*, *> -> {
                                val tx1 = matchVal6.okValue()
                                tx1
                            }; is Result.Err<*, *> -> {
                                val e2 = matchVal6.errValue()
                                run {
                                    debug("send response error: {}", e2)
                                }
                                me.reply.sendReset(Reason.INTERNAL_ERROR)
                                return Poll.Ready(Result.Err(newH2ErrorFn(e2)))
                            } }
                        }
                        H2StreamState.Body(pipe = PipeToSendStream.new(body, bodyTx))
                    } else {
                        run {
                            val matchVal7 = me.reply.sendResponse(res1, true)
                            when (matchVal7) { is Result.Ok<*, *> -> {
                                val tx2 = matchVal7.okValue()
                                tx2
                            }; is Result.Err<*, *> -> {
                                val e3 = matchVal7.errValue()
                                run {
                                    debug("send response error: {}", e3)
                                }
                                me.reply.sendReset(Reason.INTERNAL_ERROR)
                                return Poll.Ready(Result.Err(newH2ErrorFn(e3)))
                            } }
                        }
                        return Poll.Ready(Result.Ok<Unit, Any?>(Unit))
                    }
                }
                is H2StreamStateProj.Body -> {
                    val pipe = matchVal.pipe
                    return pipe.poll(cx)
                }
            }
        me.state.set(next)
    }
}

public fun <F, B, Ex> H2Stream<F, B, Ex>.poll(cx: Context, newH2ErrorFn: (Any?) -> Any?, newUserHeaderErrorFn: () -> Error, newUserServiceErrorFn: (Any?) -> Any?): Poll<Unit> where F : Future<Result<Response<B>, StdError>>, B : Body, Ex : Http2UpgradedExec<Data> =
    this.poll2(cx, newH2ErrorFn, newUserHeaderErrorFn, newUserServiceErrorFn).map({ res ->
        if (res is Result.Err) {
            res.errValue()
        }
    })
