// port-lint: source proto/h2/client.rs
package io.github.kotlinmania.hyper.proto.h2.client

import io.github.kotlinmania.bytes.bytes.Bytes
import io.github.kotlinmania.futureschannel.mpsc
import io.github.kotlinmania.futureschannel.mpsc.Receiver
import io.github.kotlinmania.futureschannel.mpsc.Sender
import io.github.kotlinmania.futureschannel.mpsc.channel
import io.github.kotlinmania.futureschannel.oneshot
import io.github.kotlinmania.futurescore.FusedFuture
import io.github.kotlinmania.futurescore.FusedStream
import io.github.kotlinmania.futurescore.Ready
import io.github.kotlinmania.futurescore.Stream
import io.github.kotlinmania.h2.client.Builder
import io.github.kotlinmania.h2.client.Connection
import io.github.kotlinmania.h2.client.ResponseFuture
import io.github.kotlinmania.h2.client.SendRequest
import io.github.kotlinmania.h2.codec.Error
import io.github.kotlinmania.h2.frame.reason.Reason
import io.github.kotlinmania.h2.share.SendStream
import io.github.kotlinmania.http.method.Method
import io.github.kotlinmania.http.request.Request
import io.github.kotlinmania.http.response.Response
import io.github.kotlinmania.http.status.StatusCode
import io.github.kotlinmania.httpbody.Body
import io.github.kotlinmania.hyper.body.incoming.Incoming
import io.github.kotlinmania.hyper.client.conn.http2.handshake
import io.github.kotlinmania.hyper.client.conn.http2.sendRequest
import io.github.kotlinmania.hyper.client.dispatch.Callback
import io.github.kotlinmania.hyper.client.dispatch.SendWhen
import io.github.kotlinmania.hyper.client.dispatch.TrySendError
import io.github.kotlinmania.hyper.common.either.Either
import io.github.kotlinmania.hyper.common.io.Compat
import io.github.kotlinmania.hyper.common.time.Time
import io.github.kotlinmania.hyper.ext.Protocol
import io.github.kotlinmania.hyper.headers.contentLengthParseAll
import io.github.kotlinmania.hyper.headers.methodHasDefinedPayloadSemantics
import io.github.kotlinmania.hyper.headers.setContentLengthIfMissing
import io.github.kotlinmania.hyper.pending
import io.github.kotlinmania.hyper.proto.Dispatched
import io.github.kotlinmania.hyper.proto.h1.conn.Conn
import io.github.kotlinmania.hyper.proto.h2.MessageKind
import io.github.kotlinmania.hyper.proto.h2.PipeToSendStream
import io.github.kotlinmania.hyper.proto.h2.SendBuf
import io.github.kotlinmania.hyper.proto.h2.new
import io.github.kotlinmania.hyper.proto.h2.ping.Ponged
import io.github.kotlinmania.hyper.proto.h2.ping.Ponger
import io.github.kotlinmania.hyper.proto.h2.ping.Recorder
import io.github.kotlinmania.hyper.proto.h2.ping.disabled
import io.github.kotlinmania.hyper.proto.h2.stripConnectionHeaders
import io.github.kotlinmania.hyper.proto.h2.upgrade.pair
import io.github.kotlinmania.hyper.rt.bounds.Http2ClientConnExec
import io.github.kotlinmania.hyper.rt.bounds.Http2UpgradedExec
import io.github.kotlinmania.hyper.rt.io.Read
import io.github.kotlinmania.hyper.rt.io.Write
import io.github.kotlinmania.hyper.upgrade.Upgraded
import io.github.kotlinmania.pinprojectlite.pinProject
import io.github.kotlinmania.rustlang.core.clone.clone
import io.github.kotlinmania.rustlang.core.convert.Infallible
import io.github.kotlinmania.rustlang.core.marker.PhantomData
import io.github.kotlinmania.rustlang.core.mem.drop
import io.github.kotlinmania.rustlang.core.option.Option
import io.github.kotlinmania.rustlang.core.pin.Pin
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.task.poll.Poll
import io.github.kotlinmania.rustlang.core.task.wake.Context
import io.github.kotlinmania.rustlang.core.time.Duration
import io.github.kotlinmania.tracing.debug
import io.github.kotlinmania.tracing.trace
import io.github.kotlinmania.hyper.body.incoming.Incoming as IncomingBody

public typealias ClientRx<B> = io.github.kotlinmania.hyper.client.dispatch.Receiver<Request<B>, Response<IncomingBody>>

// An mpsc channel is used to help notify the `Connection` task when *all*
// other handles to it have been dropped, so that it can shutdown.
public typealias ConnDropRef = Sender<Infallible>

// A oneshot channel watches the `Connection` task, and when it completes,
// the "dispatch" task will be notified and can shutdown sooner.
public typealias ConnEof = io.github.kotlinmania.futureschannel.oneshot.Receiver<Infallible>

// Our defaults are chosen for the "majority" case, which usually are not
// resource constrained, and so the spec default of 64kb can be too limiting
// for performance.
public val DEFAULT_CONN_WINDOW: UInt = 1024u * 1024u * 5u

// 5mb
public val DEFAULT_STREAM_WINDOW: UInt = 1024u * 1024u * 2u

// 2mb
public val DEFAULT_MAX_FRAME_SIZE: UInt = 1024u * 16u

// 16kb
public val DEFAULT_MAX_SEND_BUF_SIZE: Int = 1024 * 1024

// 1mb
public val DEFAULT_MAX_HEADER_LIST_SIZE: UInt = 1024u * 16u

// 16kb
// The maximum number of concurrent streams that the client is allowed to open
// before it receives the initial SETTINGS frame from the server.
// This default value is derived from what the HTTP/2 spec recommends as the
// minimum value that endpoints advertise to their peers. It means that using
// this value will minimize the chance of the failure where the local endpoint
// attempts to open too many streams and gets rejected by the remote peer with
// the `REFUSED_STREAM` error.
public val DEFAULT_INITIAL_MAX_SEND_STREAMS: Int = 100

public open class Config(
    public var adaptiveWindow: Boolean,
    public var initialConnWindowSize: UInt,
    public var initialStreamWindowSize: UInt,
    public var initialMaxSendStreams: Int,
    public var maxFrameSize: UInt?,
    public var maxHeaderListSize: UInt,
    public var keepAliveInterval: Duration?,
    public var keepAliveTimeout: Duration,
    public var keepAliveWhileIdle: Boolean,
    public var maxConcurrentResetStreams: Int?,
    public var maxSendBufferSize: Int,
    public var maxPendingAcceptResetStreams: Int?,
    public var maxLocalErrorResetStreams: Int?,
    public var headerTableSize: UInt?,
    public var maxConcurrentStreams: UInt?,
    public var resetStreamDuration: Duration?,
) {
    public open fun clone(): Config = Config(adaptiveWindow, initialConnWindowSize, initialStreamWindowSize, initialMaxSendStreams, maxFrameSize, maxHeaderListSize, keepAliveInterval, keepAliveTimeout, keepAliveWhileIdle, maxConcurrentResetStreams, maxSendBufferSize, maxPendingAcceptResetStreams, maxLocalErrorResetStreams, headerTableSize, maxConcurrentStreams, resetStreamDuration)

    override fun toString(): String = "Config(adaptiveWindow=$adaptiveWindow, initialConnWindowSize=$initialConnWindowSize, initialStreamWindowSize=$initialStreamWindowSize, initialMaxSendStreams=$initialMaxSendStreams, maxFrameSize=$maxFrameSize, maxHeaderListSize=$maxHeaderListSize, keepAliveInterval=$keepAliveInterval, keepAliveTimeout=$keepAliveTimeout, keepAliveWhileIdle=$keepAliveWhileIdle, maxConcurrentResetStreams=$maxConcurrentResetStreams, maxSendBufferSize=$maxSendBufferSize, maxPendingAcceptResetStreams=$maxPendingAcceptResetStreams, maxLocalErrorResetStreams=$maxLocalErrorResetStreams, headerTableSize=$headerTableSize, maxConcurrentStreams=$maxConcurrentStreams, resetStreamDuration=$resetStreamDuration)"

    public companion object {
        public fun default(): Config = Config(adaptiveWindow = false, initialConnWindowSize = DEFAULT_CONN_WINDOW, initialStreamWindowSize = DEFAULT_STREAM_WINDOW, initialMaxSendStreams = DEFAULT_INITIAL_MAX_SEND_STREAMS, maxFrameSize = DEFAULT_MAX_FRAME_SIZE, maxHeaderListSize = DEFAULT_MAX_HEADER_LIST_SIZE, keepAliveInterval = null, keepAliveTimeout = Duration.fromSecs(20uL), keepAliveWhileIdle = false, maxConcurrentResetStreams = null, maxSendBufferSize = DEFAULT_MAX_SEND_BUF_SIZE, maxPendingAcceptResetStreams = null, maxLocalErrorResetStreams = 1024, headerTableSize = null, maxConcurrentStreams = null, resetStreamDuration = null)
    }
}

internal fun newBuilder(config: Config): Builder {
    val builder = Builder.default()
    builder
        .initialMaxSendStreams(config.initialMaxSendStreams)
        .initialWindowSize(config.initialStreamWindowSize)
        .initialConnectionWindowSize(config.initialConnWindowSize)
        .maxHeaderListSize(config.maxHeaderListSize)
        .maxSendBufferSize(config.maxSendBufferSize)
        .maxLocalErrorResetStreams(config.maxLocalErrorResetStreams)
        .enablePush(false)
    when (val matchVal = config.maxFrameSize) {
        null -> {}
        else -> {
            val max = matchVal
            builder.maxFrameSize(max)
        }
    }
    when (val matchVal1 = config.maxConcurrentResetStreams) {
        null -> {}
        else -> {
            val max1 = matchVal1
            builder.maxConcurrentResetStreams(max1)
        }
    }
    when (val matchVal2 = config.maxPendingAcceptResetStreams) {
        null -> {}
        else -> {
            val max2 = matchVal2
            builder.maxPendingAcceptResetStreams(max2)
        }
    }
    when (val matchVal3 = config.headerTableSize) {
        null -> {}
        else -> {
            val size = matchVal3
            builder.headerTableSize(size)
        }
    }
    when (val matchVal4 = config.maxConcurrentStreams) {
        null -> {}
        else -> {
            val max3 = matchVal4
            builder.maxConcurrentStreams(max3)
        }
    }
    when (val matchVal5 = config.resetStreamDuration) {
        null -> {}
        else -> {
            val dur = matchVal5
            builder.resetStreamDuration(dur)
        }
    }
    return builder
}

internal fun newPingConfig(config: Config): io.github.kotlinmania.hyper.proto.h2.ping.Config =
    io.github.kotlinmania.hyper.proto.h2.ping.Config(bdpInitialWindow = if (config.adaptiveWindow) {
        config.initialStreamWindowSize
    } else {
        null
    }, keepAliveInterval = config.keepAliveInterval, keepAliveTimeout = config.keepAliveTimeout, keepAliveWhileIdle = config.keepAliveWhileIdle)

public fun <T, B, E> handshake(io: T, reqRx: ClientRx<B>, config: Config, exec: E, timer: Time, newH2ErrorFn: (Any?) -> Any?): io.github.kotlinmania.hyper.error.Result<ClientTask<B, E, T>> where T : Read, T : Write, B : Body, E : Http2ClientConnExec<B, T> {
    var (h2Tx, conn) = when (val tryResult = newBuilder(config).handshake(Compat.new(io), newH2ErrorFn).mapErr({ newH2ErrorFn(it) })) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err(tryResult.errValue()) }
    // An mpsc channel is used entirely to detect when the
    // `Client` has been dropped. This is to get around a bug
    // in h2 where dropping all SendRequests won't notify a
    // parked Connection.
    val (connDropRef, connDropRx) = channel(1)
    val (cancelTx, connEof) = io.github.kotlinmania.futureschannel.oneshot.channel()
    val pingConfig = newPingConfig(config)
    val (conn2, ping) =
        if (pingConfig.isEnabled()) {
            val pp = conn.pingPong().expect("conn.ping_pong")
            val (recorder, ponger) = io.github.kotlinmania.hyper.proto.h2.ping.channel(pp, pingConfig, timer)
            val conn1 = Conn.new(ponger, conn)
            Pair(Either.left(conn1), recorder)
        } else {
            Pair(Either.right(conn), disabled())
        }
    val conn3: ConnMapErr<T, B> = ConnMapErr(conn = conn2, isTerminated = false)
    exec.executeH2Future(H2ClientFuture.Task(task = ConnTask.new(conn3, connDropRx, cancelTx)))
    return Result.Ok(ClientTask<B, E, T>(ping = ping, connDropRef = connDropRef, connEof = connEof, executor = exec, h2Tx = h2Tx, reqRx = reqRx, futCtx = null, closing = null, marker = PhantomData()))
}

public fun <T, B> Conn.Companion.new(ponger: Ponger, conn: Connection<Compat<T>, SendBuf<Data>>): Conn<T, B> where B : Body, T : Read, T : Write = Conn(ponger = ponger, conn = conn)

public fun <T, B> Conn<T, B>.poll(cx: Context): Poll<Result<Unit, Error>> where B : Body, T : Read, T : Write {
    val thisRef = this.project()
    run {
        val matchVal = thisRef.ponger.poll(cx)
        when {
            matchVal is Poll.Ready && matchVal.value is Ponged.SizeUpdate -> {
                val (wnd) = matchVal.value as Ponged.SizeUpdate
                thisRef.conn.setTargetWindowSize(wnd)
                when (val tryResult = thisRef.conn.setInitialWindowSize(wnd)) {
                    is Result.Ok<*, *> -> tryResult.okValue()
                    is Result.Err<*, *> -> return Result.Err(tryResult.errValue())
                }
            }
            matchVal is Poll.Ready && matchVal.value == Ponged.KeepAliveTimedOut -> {
                return Poll.Ready(Result.Ok<Unit, Any?>(Unit))
            }
            else -> {}
        }
    }
    return Pin.new(thisRef.conn).poll(cx)
}

public fun <T, B> ConnMapErr<T, B>.poll(cx: Context): Poll<Result<Unit, Unit>> where B : Body, T : Read, T : Write {
    val thisRef = this.project()
    if (thisRef.isTerminated) {
        return Poll.Pending
    }
    val polled = thisRef.conn.poll(cx)
    if (polled.isReady()) {
        thisRef.isTerminated = true
    }
    return polled.mapErr({ e ->
        run {
            debug(error, e, "connection error")
        }
    })
}

public fun <T, B> ConnMapErr<T, B>.isTerminated(): Boolean where B : Body, T : Read, T : Write = this.isTerminated

public fun <T, B> ConnTask.Companion.new(conn: ConnMapErr<T, B>, dropRx: Receiver<Infallible>, cancelTx: io.github.kotlinmania.futureschannel.oneshot.Sender<Infallible>): ConnTask<T, B> where B : Body, T : Read, T : Write = ConnTask(dropRx = dropRx, cancelTx = cancelTx, conn = conn)

public fun <T, B> ConnTask<T, B>.poll(cx: Context): Poll<Unit> where B : Body, T : Read, T : Write {
    val thisRef = this.project()
    if (!thisRef.conn.isTerminated() && Pin.new(thisRef.conn).poll(cx).isReady()) {
        // ok or err, the `conn` has finished.
        return Poll.Ready(Unit)
    }
    if (!thisRef.dropRx.isTerminated() && Pin.new(thisRef.dropRx).pollNext(cx).isReady()) {
        drop((thisRef.cancelTx.take() ?: error("ConnTask Future polled twice")))
    }
    return Poll.Pending
}

public fun <B, T, E> H2ClientFuture<B, T, E>.poll(cx: Context): Poll<Unit> where B : Body, T : Read, T : Write, E : Http2UpgradedExec<Data> {
    val thisRef = this.project()
    return when (thisRef) {
        is H2ClientFutureProject.Pipe -> {
            val pipe = thisRef.pipe
            pipe.poll(cx)
        }
        is H2ClientFutureProject.Send -> {
            val sendWhen = thisRef.sendWhen
            sendWhen.poll(cx)
        }
        is H2ClientFutureProject.Task -> {
            val task = thisRef.task
            task.poll(cx)
        }
    }
}

public open class FutCtx<B> internal constructor(
    public var isConnect: Boolean,
    public var isHead: Boolean,
    public var eos: Boolean,
    public var fut: ResponseFuture,
    bodyTxCtorArg: SendStream<SendBuf<Data>>,
    public var body: B,
    cbCtorArg: Callback<Request<B>, Response<IncomingBody>>,
) where B : Body {
    public var bodyTx: SendStream<SendBuf<Data>> = bodyTxCtorArg
        internal set

    public var cb: Callback<Request<B>, Response<IncomingBody>> = cbCtorArg
        internal set

    public companion object {
        public operator fun <B> invoke(
            isConnect: Boolean,
            isHead: Boolean,
            eos: Boolean,
            fut: ResponseFuture,
            bodyTx: SendStream<SendBuf<Data>>,
            body: B,
            cb: Callback<Request<B>, Response<IncomingBody>>,
        ): FutCtx<B> where B : Body = FutCtx<B>(
            isConnect = isConnect,
            isHead = isHead,
            eos = eos,
            fut = fut,
            bodyTxCtorArg = bodyTx,
            body = body,
            cbCtorArg = cb,
        )
    }
}

public open class ClientTask<B, E, T> internal constructor(
    public var ping: Recorder,
    connDropRefCtorArg: ConnDropRef,
    connEofCtorArg: ConnEof,
    public var executor: E,
    h2TxCtorArg: SendRequest<SendBuf<Data>>,
    reqRxCtorArg: ClientRx<B>,
    futCtxCtorArg: FutCtx<B>?,
    closingCtorArg: io.github.kotlinmania.hyper.error.Result<Dispatched>?,
    public var marker: PhantomData<T>,
) where B : Body {
    public var connDropRef: ConnDropRef = connDropRefCtorArg
        internal set

    public var connEof: ConnEof = connEofCtorArg
        internal set

    public var h2Tx: SendRequest<SendBuf<Data>> = h2TxCtorArg
        internal set

    public var reqRx: ClientRx<B> = reqRxCtorArg
        internal set

    public var futCtx: FutCtx<B>? = futCtxCtorArg
        internal set

    public var closing: io.github.kotlinmania.hyper.error.Result<Dispatched>? = closingCtorArg
        internal set

    public companion object {
        public operator fun <B, E, T> invoke(
            ping: Recorder,
            connDropRef: ConnDropRef,
            connEof: ConnEof,
            executor: E,
            h2Tx: SendRequest<SendBuf<Data>>,
            reqRx: ClientRx<B>,
            futCtx: FutCtx<B>?,
            closing: io.github.kotlinmania.hyper.error.Result<Dispatched>?,
            marker: PhantomData<T>,
        ): ClientTask<B, E, T> where B : Body = ClientTask<B, E, T>(
            ping = ping,
            connDropRefCtorArg = connDropRef,
            connEofCtorArg = connEof,
            executor = executor,
            h2TxCtorArg = h2Tx,
            reqRxCtorArg = reqRx,
            futCtxCtorArg = futCtx,
            closingCtorArg = closing,
            marker = marker,
        )
    }
}

public fun <B, E, T> ClientTask<B, E, T>.isExtendedConnectProtocolEnabled(): Boolean where B : Body, E : Http2ClientConnExec<B, T>, T : Read, T : Write = this.h2Tx.isExtendedConnectProtocolEnabled()

public fun <B, E, T> ClientTask<B, E, T>.currentMaxSendStreams(): Int where B : Body, E : Http2ClientConnExec<B, T>, T : Read, T : Write = this.h2Tx.currentMaxSendStreams()

public fun <B, E, T> ClientTask<B, E, T>.currentMaxRecvStreams(): Int where B : Body, E : Http2ClientConnExec<B, T>, T : Read, T : Write = this.h2Tx.currentMaxRecvStreams()

public fun <B> PipeMap<B>.poll(cx: Context): Poll<Unit> where B : Body {
    val thisRef = this.project()
    // Check if the client cancelled the request (e.g. dropped the
    // response future due to a timeout). If so, reset the h2 stream
    // so that a RST_STREAM is sent and flow-control capacity is freed.
    val cancelResult = thisRef.cancelRx.asMut().map({ rx -> Pin.new(rx).poll(cx) })
    when {
        cancelResult != null && cancelResult is Poll.Ready && cancelResult.value is Result.Ok -> {
            thisRef.pipe.asMut().sendReset(Reason.CANCEL)
            drop((thisRef.connDropRef.take() ?: error("Future polled twice")))
            drop((thisRef.ping.take() ?: error("Future polled twice")))
            return Poll.Ready(Unit)
        }
        cancelResult != null && cancelResult is Poll.Ready && cancelResult.value is Result.Err -> {
            // Sender dropped without cancelling (normal response or error).
            // Stop polling the receiver.
            thisRef.cancelRx = null
        }
        cancelResult != null && cancelResult == Poll.Pending -> {}
        else -> {}
    }
    when (val matchVal = Pin.new(thisRef.pipe).poll(cx)) {
        is Poll.Ready -> {
            val (result) = matchVal
            if (result is Result.Err) {
                result.errValue()
            }
            drop((thisRef.connDropRef.take() ?: error("Future polled twice")))
            drop((thisRef.ping.take() ?: error("Future polled twice")))
            return Poll.Ready(Unit)
        }
        Poll.Pending -> Unit
    }
    return Poll.Pending
}

public fun <B, E, T> ClientTask<B, E, T>.pollPipe(f: FutCtx<B>, cx: Context) where B : Body, E : Http2ClientConnExec<B, T>, T : Read, T : Write {
    val ping = this.ping.clone()
    // A one-shot channel so that sendTask can tell pipeTask to
    // reset the stream when the client cancels the request.
    val (cancelTx, cancelRx) = io.github.kotlinmania.futureschannel.oneshot.channel<Unit>()
    val sendStream =
        if (!f.isConnect) {
            if (!f.eos) {
                var pipe = PipeToSendStream.new(f.body, f.bodyTx)
                // eagerly see if the body pipe is ready and
                // can thus skip allocating in the executor
                when (Pin.new(pipe).poll(cx)) {
                    is Poll.Ready -> Unit
                    Poll.Pending -> {
                        val connDropRef = this.connDropRef.clone()
                        // keep the ping recorder's knowledge of an
                        // "open stream" alive while this body is
                        // still sending...
                        val ping1 = ping.clone()
                        val pipe1 = PipeMap(pipe = pipe, connDropRef = connDropRef, ping = ping1, cancelRx = cancelRx)
                        // Clear send task
                        this.executor.executeH2Future(H2ClientFuture.Pipe(pipe = pipe1))
                    }
                }
            }
            null
        } else {
            f.bodyTx
        }
    this.executor.executeH2Future(H2ClientFuture.Send(sendWhen = SendWhen(whenBranch = ResponseFutMap(fut = f.fut, isHead = f.isHead, ping = ping, sendStream = Option.Some<SendStream<SendBuf<Data>>?>(sendStream), exec = this.executor.clone(), cancelTx = cancelTx), callBack = f.cb)))
}

/**
 * Signal the `pipeTask` to reset the stream (e.g. on client cancellation).
 */
public fun <B : Body, E> ResponseFutMap<B, E>.cancel() {
    when (val matchVal = this.project().cancelTx.take()) {
        null -> {}
        else -> {
            val cancelTx = matchVal
            cancelTx.send(Unit)
        }
    }
}

public fun <B, E> ResponseFutMap<B, E>.poll(cx: Context): Poll<Result<Response<Incoming>, Pair<io.github.kotlinmania.hyper.error.Error, Request<B>?>>> where B : Body, E : Http2UpgradedExec<Data> {
    val thisRef = this.asMut().project()
    val result = ready(thisRef.fut.poll(cx))
    val ping = (thisRef.ping.take() ?: error("Future polled twice"))
    val sendStream = (thisRef.sendStream.take() ?: error("Future polled twice"))
    return when (result) { is Result.Ok<*, *> -> {
        val res = result.okValue()
        // record that we got the response headers
        ping.recordNonData()
        val contentLength =
            if (thisRef.isHead) {
                // HEAD Content-Length describes the corresponding GET response body.
                0
            } else {
                contentLengthParseAll(res.headers())
            }
        run {
            val matchVal = Pair(sendStream, res.status())
            if (matchVal.first != null && matchVal.second == StatusCode.OK) {
                val sendStream1 = matchVal.first!!
                if ((contentLength?.let({ len -> len != 0 }) ?: false)) {
                    sendStream1.sendReset(Reason.INTERNAL_ERROR)
                    return Poll.Ready(Result.Err(Pair(io.github.kotlinmania.hyper.error.Error.newH2(Reason.INTERNAL_ERROR.into()), null)))
                }
                val (parts, recvStream) = res.intoParts()
                val res2 = Response.fromParts(parts, IncomingBody.empty())
                val (pending, onUpgrade) = pending()
                val (h2Up, upTask) = pair(sendStream1, recvStream, ping)
                this.exec.executeUpgrade(upTask)
                val upgraded = Upgraded.new(h2Up, Bytes.new())
                pending.fulfill(upgraded)
                res2.extensionsMut().insert(onUpgrade)
                Poll.Ready(Result.Ok(res2))
            } else {
                val res1 =
                    res.map({ stream ->
                        val ping1 = ping.forStream(stream)
                        IncomingBody.h2(stream, contentLength.into(), ping1)
                    })
                Poll.Ready(Result.Ok(res1))
            }
        }
    }; is Result.Err<*, *> -> {
        val err = result.errValue()
        when (val tryResult = ping.ensureNotTimedOut().mapErr({ e -> Pair(e, null) })) {
            is Result.Ok<*, *> -> tryResult.okValue()
            is Result.Err<*, *> -> return Result.Err(tryResult.errValue())
        }
        run {
            debug("client response error: {}", err)
        }
        Poll.Ready(Result.Err(Pair(io.github.kotlinmania.hyper.error.Error.newH2(err), null)))
    } }
}

public fun <B, E, T> ClientTask<B, E, T>.poll(cx: Context): Poll<io.github.kotlinmania.hyper.error.Result<Dispatched>> where B : Body, E : Http2ClientConnExec<B, T>, T : Read, T : Write {
    if (this.closing == null) {
        val res = ready(this.pollDispatch(cx))
        this.closing = res
    }
    ready(this.reqRx.pollClose(cx))
    return Poll.Ready((this.closing.also { this.closing = null } ?: error("Future polled twice")))
}

public fun <B, E, T> ClientTask<B, E, T>.pollDispatch(cx: Context, newCanceledErrorFn: () -> Error, newH2ErrorFn: (Any?) -> Any?, newUserInvalidConnectErrorFn: () -> Error): Poll<io.github.kotlinmania.hyper.error.Result<Dispatched>> where B : Body, E : Http2ClientConnExec<B, T>, T : Read, T : Write {
    while (true) {
        run {
            val matchVal = ready(this.h2Tx.pollReady(cx))
            when (matchVal) { is Result.Ok<*, *> -> {
                Unit
            }; is Result.Err<*, *> -> {
                val err = matchVal.errValue()
                when (val tryResult = this.ping.ensureNotTimedOut()) {
                    is Result.Ok<*, *> -> tryResult.okValue()
                    is Result.Err<*, *> -> return Result.Err(tryResult.errValue())
                }
                val graceful = err.reason() == Reason.NO_ERROR
                // A request may be parked in futCtx waiting for its
                // stream to open. Fail it here with the connection
                // error instead of letting it fall through to
                // Callback.drop, which reports a misleading
                // DispatchGone user error.
                when (val matchVal1 = this.futCtx.also { this.futCtx = null }) {
                    null -> {}
                    else -> {
                        val f = matchVal1
                        val cbErr =
                            if (graceful) {
                                newCanceledErrorFn().with("connection closed")
                            } else {
                                when (val matchVal2 = err.reason()) {
                                    null -> newCanceledErrorFn().with("connection closed")
                                    else -> {
                                        val reason = matchVal2
                                        newH2ErrorFn(reason.into())
                                    }
                                }
                            }
                        f.cb.send(Result.Err(TrySendError(error = cbErr, message = null)))
                    }
                }
                return if (graceful) {
                    Poll.Ready(Result.Ok(Dispatched.Shutdown))
                } else {
                    Poll.Ready(Result.Err(newH2ErrorFn(err)))
                }
            } }
        }
        // If we were waiting on pending open
        // continue where we left off.
        when (val matchVal3 = this.futCtx.also { this.futCtx = null }) {
            null -> {}
            else -> {
                val f1 = matchVal3
                this.pollPipe(f1, cx)
                continue
            }
        }
        run {
            val matchVal4 = this.reqRx.pollRecv(cx)
            when {
                matchVal4 is Poll.Ready && matchVal4.value != null -> {
                    val req = matchVal4.value!!.first
                    val cb = matchVal4.value!!.second
                    // check that future hasn't been canceled already
                    if (cb.isCanceled()) {
                        continue
                    }
                    val (head, body) = req.intoParts()
                    var req1 = Request.fromParts(head, Unit)
                    stripConnectionHeaders(req1.headersMut(), MessageKind.Request)
                    when (val matchVal5 = body.sizeHint().exact()) {
                        null -> {}
                        else -> {
                            val len = matchVal5
                            if (len != 0 || methodHasDefinedPayloadSemantics(req1.method())) {
                                setContentLengthIfMissing(req1.headersMut(), len)
                            }
                        }
                    }
                    val isConnect = req1.method() == Method.CONNECT
                    val isHead = req1.method() == Method.HEAD
                    val eos = body.isEndStream()
                    if (isConnect && contentLengthParseAll(req1.headers()).mapOr(false, { len1 -> len1 != 0 })) {
                        cb.send(Result.Err(TrySendError(error = newUserInvalidConnectErrorFn(), message = null)))
                        continue
                    }
                    when (val matchVal6 = req1.extensionsMut().remove<Protocol>()) {
                        null -> {}
                        else -> {
                            val protocol = matchVal6
                            req1.extensionsMut().insert(protocol.intoInner())
                        }
                    }
                    val (fut, bodyTx) =
                        run {
                            val matchVal7 = this.h2Tx.sendRequest(req1, !isConnect && eos)
                            when (matchVal7) { is Result.Ok<*, *> -> {
                                val ok = matchVal7.okValue()
                                ok
                            }; is Result.Err<*, *> -> {
                                val err1 = matchVal7.errValue()
                                run {
                                    debug("client send request error: {}", err1)
                                }
                                cb.send(Result.Err(TrySendError(error = newH2ErrorFn(err1), message = null)))
                                continue
                            } }
                        }
                    val f2 = FutCtx(isConnect = isConnect, isHead = isHead, eos = eos, fut = fut, bodyTx = bodyTx, body = body, cb = ::cb)
                    // Check pollReady() again.
                    // If the call to sendRequest() resulted in the new stream being pending open
                    // we have to wait for the open to complete before accepting new requests.
                    run {
                        val matchVal8 = this.h2Tx.pollReady(cx)
                        when {
                            matchVal8 == Poll.Pending -> {
                                // Save Context
                                this.futCtx = f2
                                return Poll.Pending
                            }
                            matchVal8 is Poll.Ready && matchVal8.value is Result.Ok -> Unit
                            matchVal8 is Poll.Ready && matchVal8.value is Result.Err -> {
                                val err2 = matchVal8.value.errValue()
                                f2.cb.send(Result.Err<U, TrySendError<T>>(TrySendError(error = newH2ErrorFn(err2), message = null)))
                                continue
                            }
                            else -> error("unreachable")
                        }
                    }
                    this.pollPipe(f2, cx)
                }
                matchVal4 is Poll.Ready && matchVal4.value == null -> {
                    return Poll.Ready(Result.Ok(Dispatched.Shutdown))
                }
                else -> run {
                    val matchVal9 = ready(Pin.new(this.connEof).poll(cx))
                    when (matchVal9) { is Result.Ok<*, *> -> {
                        val never = matchVal9.okValue()
                        error("unreachable")
                    }; is Result.Err<*, *> -> {
                        val connIsEof = matchVal9.errValue()
                        run {
                            trace("connection task is closed, closing dispatch task")
                        }
                        return Poll.Ready(Result.Ok(Dispatched.Shutdown))
                    } }
                }
            }
        }
    }
}
