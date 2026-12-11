// port-lint: tests tests/h1_shutdown_while_buffered.rs
package io.github.kotlinmania.hyper.tests.h1shutdownwhilebuffered

import io.github.kotlinmania.bytes.buf.bufimpl.Buf
import io.github.kotlinmania.bytes.bytes.Bytes
import io.github.kotlinmania.futuresutil.stream.Stream
import io.github.kotlinmania.http.request.Request
import io.github.kotlinmania.http.response.Response
import io.github.kotlinmania.httpbody.Body
import io.github.kotlinmania.httpbody.frame.Frame
import io.github.kotlinmania.httpbodyutil.BodyExt
import io.github.kotlinmania.httpbodyutil.Full
import io.github.kotlinmania.hyper.HeaderMap
import io.github.kotlinmania.hyper.StatusCode
import io.github.kotlinmania.hyper.Version
import io.github.kotlinmania.hyper.body.incoming.Incoming
import io.github.kotlinmania.hyper.body.incoming.Incoming as IncomingBody
import io.github.kotlinmania.hyper.proto.h1.dispatch.Server
import io.github.kotlinmania.hyper.rt.Executor
import io.github.kotlinmania.hyper.rt.io.Read
import io.github.kotlinmania.hyper.rt.io.ReadBufCursor
import io.github.kotlinmania.hyper.rt.timer.Sleep
import io.github.kotlinmania.hyper.rt.timer.Timer
import io.github.kotlinmania.hyper.service.util.serviceFn
import io.github.kotlinmania.pinprojectlite.pinProject
import io.github.kotlinmania.prettyenvlogger.tryInit
import io.github.kotlinmania.rustlang.alloc.alloc.Global
import io.github.kotlinmania.rustlang.alloc.boxed.pin
import io.github.kotlinmania.rustlang.alloc.string.RustAllocString
import io.github.kotlinmania.rustlang.alloc.vec.Vec
import io.github.kotlinmania.rustlang.alloc.vec.new
import io.github.kotlinmania.rustlang.core.clone.clone
import io.github.kotlinmania.rustlang.core.future.future.Future
import io.github.kotlinmania.rustlang.core.io.error.Error
import io.github.kotlinmania.rustlang.core.io.ioslice.IoSlice
import io.github.kotlinmania.rustlang.core.mem.FieldSpec
import io.github.kotlinmania.rustlang.core.mem.PrimitiveLayouts
import io.github.kotlinmania.rustlang.core.mem.ReprKind
import io.github.kotlinmania.rustlang.core.mem.StructLayout
import io.github.kotlinmania.rustlang.core.mem.StructTypeLayout
import io.github.kotlinmania.rustlang.core.mem.drop
import io.github.kotlinmania.rustlang.core.net.socketaddr.SocketAddr
import io.github.kotlinmania.rustlang.core.pin.Pin
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.slice.len
import io.github.kotlinmania.rustlang.core.str.len
import io.github.kotlinmania.rustlang.core.sync.atomic.AtomicUsize
import io.github.kotlinmania.rustlang.core.sync.atomic.Ordering
import io.github.kotlinmania.rustlang.core.sync.atomic.fetchAdd
import io.github.kotlinmania.rustlang.core.sync.atomic.new
import io.github.kotlinmania.rustlang.core.task.poll.Poll
import io.github.kotlinmania.rustlang.core.task.wake.Context
import io.github.kotlinmania.rustlang.core.time.Duration
import io.github.kotlinmania.rustlang.std.sync.nonpoison.mutex.Mutex
import io.github.kotlinmania.rustlang.std.time.Instant
import io.github.kotlinmania.serdejson.read.pollRead
import io.github.kotlinmania.tokio.io.AsyncRead
import io.github.kotlinmania.tokio.io.AsyncWrite
import io.github.kotlinmania.tokio.io.AsyncWriteExt
import io.github.kotlinmania.tokio.io.ReadBuf
import io.github.kotlinmania.tokio.io.pollFlush
import io.github.kotlinmania.tokio.io.pollRead
import io.github.kotlinmania.tokio.io.pollShutdown
import io.github.kotlinmania.tokio.io.pollWrite
import io.github.kotlinmania.tokio.io.pollWriteVectored
import io.github.kotlinmania.tokio.net.TcpListener
import io.github.kotlinmania.tokio.net.TcpStream
import io.github.kotlinmania.tokio.runtime.Builder
import io.github.kotlinmania.tokio.runtime.Runtime
import io.github.kotlinmania.tokio.task.spawn
import io.github.kotlinmania.tokio.time.sleep

public open class Creq internal constructor(
    public var method: String,
    public var uri: String,
    public var headers: HeaderMap,
    bodyCtorArg: Vec<UByte, Global>,
) {
    public var body: Vec<UByte, Global> = bodyCtorArg
        internal set

    public open fun clone(): Creq = Creq(method, uri, headers, body)

    override fun toString(): String = "Creq(method=$method, uri=$uri, headers=$headers, body=$body)"

    public companion object {
        public operator fun invoke(
            method: String,
            uri: String,
            headers: HeaderMap,
            body: Vec<UByte, Global>,
        ): Creq = Creq(
            method = method,
            uri = uri,
            headers = headers,
            bodyCtorArg = body,
        )

        public fun default(): Creq {
            return Creq(method = "GET", uri = "/", headers = HeaderMap.new(), body = Vec.new<UByte>(PrimitiveLayouts.U8))
        }
    }
}

public open class Cres internal constructor(
    public var status: StatusCode,
    bodyCtorArg: Vec<UByte, Global>,
    public var headers: HeadersEq,
) {
    public var body: Vec<UByte, Global> = bodyCtorArg
        internal set

    public open fun clone(): Cres = Cres(status, body, headers)

    public companion object {
        public operator fun invoke(
            status: StatusCode,
            body: Vec<UByte, Global>,
            headers: HeadersEq,
        ): Cres = Cres(
            status = status,
            bodyCtorArg = body,
            headers = headers,
        )

        public fun default(): Cres = Cres(null as StatusCode, Vec.new(), null as HeadersEq)
    }
}

public open class Sreq internal constructor(
    public var method: String,
    public var uri: String,
    public var headers: HeadersEq,
    bodyCtorArg: Vec<UByte, Global>,
) {
    public var body: Vec<UByte, Global> = bodyCtorArg
        internal set

    public open fun clone(): Sreq = Sreq(method, uri, headers, body)

    public companion object {
        public operator fun invoke(
            method: String,
            uri: String,
            headers: HeadersEq,
            body: Vec<UByte, Global>,
        ): Sreq = Sreq(
            method = method,
            uri = uri,
            headers = headers,
            bodyCtorArg = body,
        )

        public fun default(): Sreq {
            return Sreq(method = "GET", uri = "/", headers = Vec.new(), body = Vec.new<UByte>(PrimitiveLayouts.U8))
        }
    }
}

public open class Sres internal constructor(
    public var status: StatusCode,
    bodyCtorArg: Vec<UByte, Global>,
    public var headers: HeaderMap,
) {
    public var body: Vec<UByte, Global> = bodyCtorArg
        internal set

    public open fun clone(): Sres = Sres(status, body, headers)

    override fun toString(): String = "Sres(status=$status, body=$body, headers=$headers)"

    public companion object {
        public operator fun invoke(
            status: StatusCode,
            body: Vec<UByte, Global>,
            headers: HeaderMap,
        ): Sres = Sres(
            status = status,
            bodyCtorArg = body,
            headers = headers,
        )

        public fun default(): Sres = Sres(null as StatusCode, Vec.new(), null as HeaderMap)
    }
}

public typealias HeadersEq = Vec<(HeaderMap) -> Unit, Global>

public open class TestConfig internal constructor(
    public var clientVersion: Int,
    clientMsgsCtorArg: Vec<Pair<Creq, Cres>, Global>,
    public var serverVersion: Int,
    serverMsgsCtorArg: Vec<Pair<Sreq, Sres>, Global>,
    public var parallel: Boolean,
    public var connections: Int,
    public var proxy: Boolean,
) {
    public var clientMsgs: Vec<Pair<Creq, Cres>, Global> = clientMsgsCtorArg
        internal set

    public var serverMsgs: Vec<Pair<Sreq, Sres>, Global> = serverMsgsCtorArg
        internal set

    public companion object {
        public operator fun invoke(
            clientVersion: Int,
            clientMsgs: Vec<Pair<Creq, Cres>, Global>,
            serverVersion: Int,
            serverMsgs: Vec<Pair<Sreq, Sres>, Global>,
            parallel: Boolean,
            connections: Int,
            proxy: Boolean,
        ): TestConfig = TestConfig(
            clientVersion = clientVersion,
            clientMsgsCtorArg = clientMsgs,
            serverVersion = serverVersion,
            serverMsgsCtorArg = serverMsgs,
            parallel = parallel,
            connections = connections,
            proxy = proxy,
        )
    }
}

public fun runtime(): Runtime {
    return Builder.newCurrentThread().enableAll().build().expect("new rt")
}

public fun runTest(cfg: TestConfig) {
    tryInit()
    runtime().blockOn(asyncTest(cfg))
}

internal fun asyncTest(cfg: TestConfig) {
    check(cfg.clientVersion == cfg.serverVersion)
    val version = if (cfg.clientVersion == 2) {
        Version.HTTP_2
    } else {
        Version.HTTP_11
    }
    val http2Only = cfg.serverVersion == 2
    val serveHandles = Mutex.new(cfg.serverMsgs)
    val listener = TcpListener.bind(SocketAddr.from(Pair(listOf(127, 0, 0, 1), 0))).unwrap()
    var addr = listener.localAddr().unwrap()
    val expectedConnections = cfg.connections
    spawn(run {
        var cnt = 0
        cnt += 1
        check(cnt <= expectedConnections) { "server expected $expectedConnections connections, received $cnt" }
        while (true) {
            val (stream, _) = listener.accept().expect("server error")
            val io = TokioIo.new(stream)
            // Move a clone into the serviceFn
            val serveHandles1 = serveHandles.clone()
            val service = serviceFn({ req: Request<IncomingBody> ->
                val (sreq, sres) = serveHandles1.lock().unwrap().remove(0)
                check(req.uri().path() == sreq.uri)
                check(req.method() == sreq.method)
                check(req.version() == version)
                for (func in sreq.headers) {
                    func(req.headers())
                }
                val sbody = sreq.body
                req.collect().mapOk({ collected ->
                    val body = collected.toBytes()
                    check(body == sbody.asSlice())
                    var res = Response.builder().status(sres.status).body(Full.new(Bytes.from(sres.body))).expect("Response::build")
                    res.headersMut() = sres.headers
                    res
                })
            })
            spawn(if (http2Only) {
                Server.conn.http2.Builder.new(TokioExecutor()).serveConnection(io, service).expect("server error")
            } else {
                Server.conn.http1.Builder.new().serveConnection(io, service).expect("server error")
            })
        }
    })
    if (cfg.proxy) {
        val (proxyAddr, proxy) = naiveProxy(ProxyConfig(connections = cfg.connections, dst = addr, version = cfg.serverVersion))
        spawn(proxy)
        addr = proxyAddr
    }
    val makeRequest = { creq: Creq, cres: Cres ->
        val uri = RustAllocString.from("http://$addr${creq.uri}")
        var req = Request.builder().method(creq.method).uri(uri).body(Full.new(Bytes.from(creq.body))).expect("Request::build")
        req.headersMut() = creq.headers
        val cstatus = cres.status
        val cheaders = cres.headers
        val cbody = cres.body
        run {
            val stream1 = TcpStream.connect(addr).unwrap()
            val io1 = TokioIo.new(stream1)
            val res = if (http2Only) {
                var (sender, conn) = io.github.kotlinmania.hyper.client.conn.http2.Builder.new(TokioExecutor()).handshake(io1).unwrap()
                spawn(when (val matchVal = conn) {
                    is Result.Err -> {
                        val err = matchVal.errValue()
                        error("$err")
                    }
                    else -> {}
                })
                sender.sendRequest(req).unwrap()
            } else {
                var (sender1, conn1) = io.github.kotlinmania.hyper.client.conn.http1.Builder.new().handshake(io1).unwrap()
                spawn(when (val matchVal1 = conn1) {
                    is Result.Err -> {
                        val err1 = matchVal1.errValue()
                        error("$err1")
                    }
                    else -> {}
                })
                sender1.sendRequest(req).unwrap()
            }
            check(res.status() == cstatus)
            check(res.version() == version)
            for (func in cheaders) {
                func(res.headers())
            }
            val body = res.collect().unwrap().toBytes()
            check(body == cbody.asSlice())
        }
    }
    val clientFutures2: Pin<Future<Unit>> = if (cfg.parallel) {
        val clientFutures = Vec.new()
        for ((creq, cres) in cfg.clientMsgs) {
            clientFutures.push(makeRequest(creq, cres))
        }
        Box.pin(Future.joinAll(clientFutures).map({ Unit }))
    } else {
        var clientFutures1: Pin<Future<Unit>> = Box.pin(Future.ready(Unit))
        for ((creq1, cres1) in cfg.clientMsgs) {
            val mkRequest = makeRequest.clone()
            clientFutures1 = Box.pin(clientFutures1.then({ mkRequest(creq1, cres1) }))
        }
        Box.pin(clientFutures1.map({ Unit }))
    }
    clientFutures2
}

public open class ProxyConfig(
    public var connections: Int,
    public var dst: SocketAddr,
    public var version: Int,
)

internal fun naiveProxy(cfg: ProxyConfig): Pair<SocketAddr, Future<Unit>> {
    val dstAddr = cfg.dst
    val maxConnections = cfg.connections
    val counter = AtomicUsize.new(0)
    val http2Only = cfg.version == 2
    val listener = TcpListener.bind(SocketAddr.from(Pair(listOf(127, 0, 0, 1), 0))).unwrap()
    val proxyAddr = listener.localAddr().unwrap()
    val fut = run {
        spawn(run {
            val prev = counter.fetchAdd(1, Ordering.Relaxed)
            check(maxConnections > prev) { "proxy max connections" }
            while (true) {
                val (stream, _) = listener.accept().unwrap()
                val io = TokioIo.new(stream)
                val service = serviceFn(closure@{ req ->
                    run {
                        val uri = RustAllocString.from("http://$dstAddr${req.uri().path()}").parse().expect("proxy new uri parse")
                        req.uriMut() = uri
                        // Make the client request
                        val uri1 = req.uri().host().expect("uri has no host")
                        val port = req.uri().portU16().expect("uri has no port")
                        val stream1 = TcpStream.connect(RustAllocString.from("$uri1:$port")).unwrap()
                        val io1 = TokioIo.new(stream1)
                        val resp = if (http2Only) {
                            var (sender, conn) = io.github.kotlinmania.hyper.client.conn.http2.Builder.new(TokioExecutor()).handshake(io1).unwrap()
                            spawn(when (val matchVal = conn) {
                                is Result.Err -> {
                                    val err = matchVal.errValue()
                                    error("$err")
                                }
                                else -> {}
                            })
                            when (val tryResult = sender.sendRequest(req)) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return@closure Result.Err(tryResult.errValue()) }
                        } else {
                            val builder = io.github.kotlinmania.hyper.client.conn.http1.Builder.new()
                            var (sender1, conn1) = builder.handshake(io1).unwrap()
                            spawn(when (val matchVal1 = conn1) {
                                is Result.Err -> {
                                    val err1 = matchVal1.errValue()
                                    error("$err1")
                                }
                                else -> {}
                            })
                            when (val tryResult = sender1.sendRequest(req)) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return@closure Result.Err(tryResult.errValue()) }
                        }
                        var (parts, body) = resp.intoParts()
                        // Remove the Connection header for HTTP/1.1 proxy connections.
                        if (!http2Only) {
                            parts.headers.remove("Connection")
                        }
                        var builder1 = Response.builder().status(parts.status)
                        builder1.headersMut().unwrap() = parts.headers
                        Result.Ok(builder1.body(body).unwrap())
                    }
                })
                if (http2Only) {
                    Server.conn.http2.Builder.new(TokioExecutor()).serveConnection(io, service).unwrap()
                } else {
                    Server.conn.http1.Builder.new().serveConnection(io, service).unwrap()
                }
            }
        })
    }
    return Pair(proxyAddr, fut)
}

/**
 * An Executor that uses the tokio runtime.
 */
public open class TokioExecutor : Executor<F> {
    public open fun clone(): TokioExecutor = TokioExecutor()

    public open fun execute(fut: F) {
        spawn(fut)
    }

    public companion object {
        public val TYPE_LAYOUT: StructTypeLayout<TokioExecutor> =
            StructTypeLayout(
                StructLayout.compute(
                    name = "TokioExecutor",
                    fields = emptyList(),
                    repr = ReprKind.RUST,
                ),
                { addr ->
                    TokioExecutor()
                },
                { addr, value ->
                },
            )

        public fun typeLayout(): StructTypeLayout<TokioExecutor> = TYPE_LAYOUT
    }
}

/**
 * A Timer that uses the tokio runtime.
 */
public open class TokioTimer : Timer {
    public open fun clone(): TokioTimer = TokioTimer()

    override fun toString(): String = "TokioTimer()"

    public open fun sleep(duration: Duration): Pin<Sleep> {
        return Box.pin(TokioSleep(inner = io.github.kotlinmania.tokio.time.sleep(duration)))
    }

    public open fun sleepUntil(deadline: Instant): Pin<Sleep> {
        return Box.pin(TokioSleep(inner = io.github.kotlinmania.tokio.time.sleepUntil(deadline.into())))
    }

    public open fun now(): Instant {
        return io.github.kotlinmania.tokio.time.Instant.now().into()
    }

    public open fun reset(sleep: Pin<Sleep>, newDeadline: Instant) {
        when (val matchVal = sleep.asMut().downcastMutPin<TokioSleep>()) {
            null -> {}
            else -> {
                val sleep1 = matchVal
                sleep1.reset(newDeadline)
            }
        }
    }

    public companion object {
        public val TYPE_LAYOUT: StructTypeLayout<TokioTimer> =
            StructTypeLayout(
                StructLayout.compute(
                    name = "TokioTimer",
                    fields = emptyList(),
                    repr = ReprKind.RUST,
                ),
                { addr ->
                    TokioTimer()
                },
                { addr, value ->
                },
            )

        public fun typeLayout(): StructTypeLayout<TokioTimer> = TYPE_LAYOUT

        /**
         * Create a new TokioTimer
         */
        public fun new(): TokioTimer {
            return TokioTimer()
        }
    }
}

public fun TokioSleep.poll(cx: Context): Poll<Unit> {
    return this.project().inner.poll(cx)
}

public fun TokioSleep.reset(deadline: Instant) {
    this.project().inner.asMut().reset(deadline.into())
}

public fun <T> TokioIo.Companion.new(inner: T): TokioIo<T> {
    return TokioIo(inner = inner)
}

public fun <T> TokioIo<T>.inner(): T {
    return this.inner
}

public fun <T> TokioIo<T>.pollRead(cx: Context, buf: ReadBufCursor): Poll<Result<Unit, Error>> where T : AsyncRead {
    val n = run {
        var tbuf = ReadBuf.uninit(buf.asMut())
        run {
            val matchVal = this.project().inner.pollRead(cx, tbuf)
            when {
                matchVal is Poll.Ready && matchVal.value is Result.Ok -> tbuf.filled().len()
                else -> {
                    val other = matchVal
                    return other
                }
            }
        }
    }
    run {
        buf.advance(n)
    }
    return Poll.Ready(Result.Ok<Unit, Any?>(Unit))
}

public fun <T> TokioIo<T>.pollWrite(cx: Context, buf: List<UByte>): Poll<Result<Int, Error>> where T : AsyncWrite {
    return this.project().inner.pollWrite(cx, buf)
}

public fun <T> TokioIo<T>.pollFlush(cx: Context): Poll<Result<Unit, Error>> where T : AsyncWrite {
    return this.project().inner.pollFlush(cx)
}

public fun <T> TokioIo<T>.pollShutdown(cx: Context): Poll<Result<Unit, Error>> where T : AsyncWrite {
    return this.project().inner.pollShutdown(cx)
}

public fun <T> TokioIo<T>.isWriteVectored(): Boolean where T : AsyncWrite {
    return this.inner.isWriteVectored()
}

public fun <T> TokioIo<T>.pollWriteVectored(cx: Context, bufs: List<IoSlice>): Poll<Result<Int, Error>> where T : AsyncWrite {
    return this.project().inner.pollWriteVectored(cx, bufs)
}

public fun <T> TokioIo<T>.pollRead(cx: Context, tbuf: ReadBuf): Poll<Result<Unit, Error>> where T : Read<T> {
    // let init = tbuf.initialized().len();
    val filled = tbuf.filled().len()
    val subFilled = run {
        var buf = io.github.kotlinmania.hyper.rt.io.ReadBuf.uninit(tbuf.unfilledMut())
        run {
            val matchVal = this.project().inner.pollRead(cx, buf.unfilled())
            when {
                matchVal is Poll.Ready && matchVal.value is Result.Ok -> buf.filled().len()
                else -> {
                    val other = matchVal
                    return other
                }
            }
        }
    }
    val nFilled = filled + subFilled
    // At least subFilled bytes had to have been initialized.
    val nInit = subFilled
    run {
        tbuf.assumeInit(nInit)
        tbuf.setFilled(nFilled)
    }
    return Poll.Ready(Result.Ok<Unit, Any?>(Unit))
}

/**
 * Create a new `StreamBodyWithTrailers`.
 */
public fun <S> StreamBodyWithTrailers.Companion.new(stream: S): StreamBodyWithTrailers<S> {
    return StreamBodyWithTrailers(stream = stream, trailers = null)
}

public fun <S> StreamBodyWithTrailers.Companion.withTrailers(stream: S, trailers: HeaderMap): StreamBodyWithTrailers<S> {
    return StreamBodyWithTrailers(stream = stream, trailers = trailers)
}

public fun <S> StreamBodyWithTrailers<S>.setTrailers(trailers: HeaderMap) {
    this.trailers = trailers
}

public fun <S, D, E> StreamBodyWithTrailers<S>.pollFrame(cx: Context): Poll<Result<Frame<D>, E>?> where S : Stream<Result<Frame<D>, E>>, D : Buf {
    val project = this.project()
    return run {
        val matchVal = project.stream.pollNext(cx)
        when {
            matchVal is Poll.Ready && matchVal.value != null -> {
                val result = matchVal.value!!
                Poll.Ready(result)
            }
            matchVal is Poll.Ready && matchVal.value == null -> when (val matchVal1 = project.trailers.take()) {
                null -> Poll.Ready(null)
                else -> {
                    val trailers = matchVal1
                    Poll.Ready(Result.Ok(Frame.trailers(trailers)))
                }
            }
            else -> Poll.Pending
        }
    }
}

public fun <S : Stream> StreamBodyWithTrailers<S>.pollNext(cx: Context): Poll<Item?> {
    return this.project().stream.pollNext(cx)
}

public fun <S : Stream> StreamBodyWithTrailers<S>.sizeHint(): Pair<Int, Int?> {
    return this.stream.sizeHint()
}

public open class PendingStreamStatistics(
    public var bytesWritten: Int,
    public var totalAttempted: Int,
    public var shutdownCalledWithBuffered: Boolean,
    public var bufferedAtShutdown: Int,
) {
    override fun toString(): String = "PendingStreamStatistics(bytesWritten=$bytesWritten, totalAttempted=$totalAttempted, shutdownCalledWithBuffered=$shutdownCalledWithBuffered, bufferedAtShutdown=$bufferedAtShutdown)"

    public companion object {
        public val TYPE_LAYOUT: StructTypeLayout<PendingStreamStatistics> =
            StructTypeLayout(
                StructLayout.compute(
                    name = "PendingStreamStatistics",
                    fields = listOf(
                        FieldSpec("bytesWritten", 4L, 4L),
                        FieldSpec("totalAttempted", 4L, 4L),
                        FieldSpec("shutdownCalledWithBuffered", 1L, 1L),
                        FieldSpec("bufferedAtShutdown", 4L, 4L),
                    ),
                    repr = ReprKind.RUST,
                ),
                { addr ->
                    PendingStreamStatistics(
                        (PrimitiveLayouts.USIZE32).readNative(addr),
                        (PrimitiveLayouts.USIZE32).readNative(addr + 4L),
                        (PrimitiveLayouts.BOOL).readNative(addr + 8L),
                        (PrimitiveLayouts.USIZE32).readNative(addr + 12L),
                    )
                },
                { addr, value ->
                    (PrimitiveLayouts.USIZE32).writeNative(addr, value.bytesWritten)
                    (PrimitiveLayouts.USIZE32).writeNative(addr + 4L, value.totalAttempted)
                    (PrimitiveLayouts.BOOL).writeNative(addr + 8L, value.shutdownCalledWithBuffered)
                    (PrimitiveLayouts.USIZE32).writeNative(addr + 12L, value.bufferedAtShutdown)
                },
            )

        public fun typeLayout(): StructTypeLayout<PendingStreamStatistics> = TYPE_LAYOUT

        public fun default(): PendingStreamStatistics = PendingStreamStatistics(0, 0, false, 0)
    }
}

// Simple struct that simply does one write and then pends perpetually
public open class PendingStream internal constructor(
    public var inner: TcpStream,
    // Keep track of how many times we entered pollWrite so as to be able to write only the first
    // time out
    public var writeCount: Int,
    // Only write this chunk size out of full buffer
    public var writeChunkSize: Int,
    statsCtorArg: Mutex<PendingStreamStatistics>,
) : AsyncRead,
    AsyncWrite {
    public var stats: Mutex<PendingStreamStatistics> = statsCtorArg
        internal set

    public open fun pollRead(cx: Context, buf: ReadBuf): Poll<Result<Unit, Error>> {
        return Pin.new(this.inner).pollRead(cx, buf)
    }

    public open fun pollWrite(cx: Context, buf: List<UByte>): Poll<Result<Int, Error>> {
        this.writeCount += 1
        var stats = this.stats.lock()
        (stats).deref().totalAttempted += buf.size
        if (this.writeCount == 1) {
            // First write: partial only
            val partial = minOf(buf.size, this.writeChunkSize)
            drop(stats)
            val result = Pin.new(this.inner).pollWrite(cx, ((buf).subList(0, partial)))
            if (result is Poll.Ready && result.value is Result.Ok) {
                val n = result.value.okValue()
                (this.stats.lock()).deref().bytesWritten += n
            }
            return result
        }
        // Block all further writes to simulate pending buffer
        return Poll.Pending
    }

    public open fun pollShutdown(cx: Context): Poll<Result<Unit, Error>> {
        var stats = this.stats.lock()
        val buffered = (stats).deref().totalAttempted - (stats).deref().bytesWritten
        if (buffered > 0) {
            println("\n❌BUG: shutdown() called with $buffered bytes buffered")
            (stats).deref().shutdownCalledWithBuffered = true
            (stats).deref().bufferedAtShutdown = buffered
        }
        drop(stats)
        return Pin.new(this.inner).pollShutdown(cx)
    }

    public open fun pollFlush(cx: Context): Poll<Result<Unit, Error>> {
        val stats = this.stats.lock()
        val buffered = (stats).deref().totalAttempted - (stats).deref().bytesWritten
        if (buffered > 0) {
            return Poll.Pending
        }
        drop(stats)
        return Pin.new(this.inner).pollFlush(cx)
    }

    public companion object {
        public operator fun invoke(
            inner: TcpStream,
            writeCount: Int,
            writeChunkSize: Int,
            stats: Mutex<PendingStreamStatistics>,
        ): PendingStream = PendingStream(
            inner = inner,
            writeCount = writeCount,
            writeChunkSize = writeChunkSize,
            statsCtorArg = stats,
        )

        public fun new(inner: TcpStream, writeChunkSize: Int, stats: Mutex<PendingStreamStatistics>): PendingStream {
            return PendingStream(inner = inner, stats = stats, writeChunkSize = writeChunkSize, writeCount = 0)
        }
    }
}

public class H1ShutdownWhileBufferedTests {
    // Test doesn't necessarily check that the connections ended successfully but mainly that shutdown
    // wasn't called with data still remaining within hyper's internal buffer
    @kotlin.test.Test
    public fun testNoPrematureShutdownWhileBuffered() {
        val listener = TcpListener.bind("127.0.0.1:0").unwrap()
        val addr = listener.localAddr().unwrap()
        val stats = Mutex.new(PendingStreamStatistics.default())
        val statsClone = stats.clone()
        val server = io.github.kotlinmania.tokio.spawn(run {
            val (stream, _) = listener.accept().unwrap()
            val pendingStream = PendingStream.new(stream, 212992, statsClone)
            val io = TokioIo.new(pendingStream)
            val service = serviceFn({ req: Request<Incoming> -> run {
                // Larger Full response than writeChunkSize
                val body = Full.new(Bytes.from(Vec.fromElem(88u.toUByte(), 500000, PrimitiveLayouts.U8)))
                Result.Ok<Any?, io.github.kotlinmania.hyper.error.Error>(Response.new(body))
            } })
            io.github.kotlinmania.hyper.server.conn.http1.Builder.new().serveConnection(io, service)
        })
        // Wait for server to be ready
        sleep(Duration.fromMillis(50uL))
        // Client sends request
        io.github.kotlinmania.tokio.spawn(run {
            var stream1 = TcpStream.connect(addr).unwrap()
            stream1.writeAll("POST / HTTP/1.1\r\nHost: localhost\r\nTransfer-Encoding: chunked\r\n\r\n".encodeToByteArray()).unwrap()
            stream1.writeAll("A\r\nHello World\r\n".encodeToByteArray()).unwrap()
            stream1.writeAll("0\r\n\r\n".encodeToByteArray()).unwrap()
            stream1.flush().unwrap()
            // keep connection open
            sleep(Duration.fromSecs(2uL))
        })
        // Wait for completion
        val result = timeout(Duration.fromMillis(900uL), server)
        val stats1 = stats.lock().unwrap()
        check(!stats1.shutdownCalledWithBuffered) { "shutdown() called with ${stats1.bufferedAtShutdown} bytes still buffered (wrote ${stats1.bytesWritten} of ${stats1.totalAttempted} bytes)" }
        if (result is Result.Ok && result.okValue() is Result.Ok) {
            val okValueVal = result.okValue()
            val connResult = okValueVal.okValue()
            connResult.ok()
        }
    }
}
