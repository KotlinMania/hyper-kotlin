// port-lint: tests tests/integration.rs
package io.github.kotlinmania.hyper.tests.integration

import io.github.kotlinmania.bytes.buf.bufimpl.Buf
import io.github.kotlinmania.bytes.bytes.Bytes
import io.github.kotlinmania.futuresutil.stream.Stream
import io.github.kotlinmania.httpbody.Body
import io.github.kotlinmania.httpbody.frame.Frame
import io.github.kotlinmania.httpbodyutil.BodyExt
import io.github.kotlinmania.httpbodyutil.Full
import io.github.kotlinmania.hyper.HeaderMap
import io.github.kotlinmania.hyper.Request
import io.github.kotlinmania.hyper.Response
import io.github.kotlinmania.hyper.StatusCode
import io.github.kotlinmania.hyper.Version
import io.github.kotlinmania.hyper.body.incoming.Incoming as IncomingBody
import io.github.kotlinmania.hyper.proto.h1.dispatch.Server
import io.github.kotlinmania.hyper.rt.Executor
import io.github.kotlinmania.hyper.rt.io.Read
import io.github.kotlinmania.hyper.rt.io.ReadBufCursor
import io.github.kotlinmania.hyper.rt.timer.Sleep
import io.github.kotlinmania.hyper.rt.timer.Timer
import io.github.kotlinmania.hyper.service.util.serviceFn
import io.github.kotlinmania.hyper.tests.integration.support.*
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
import io.github.kotlinmania.rustlang.core.mem.NativeHandleTypeLayout
import io.github.kotlinmania.rustlang.core.mem.PrimitiveLayouts
import io.github.kotlinmania.rustlang.core.mem.ReprKind
import io.github.kotlinmania.rustlang.core.mem.StructLayout
import io.github.kotlinmania.rustlang.core.mem.StructTypeLayout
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

public class IntegrationTests {
    @kotlin.test.Test
    public fun get1() {
        val c = Vec.from(listOf(Pair(Unit.let { structBase1 -> Creq(method = structBase1.method, uri = internalMapProp(uri, "/"), headers = structBase1.headers, body = structBase1.body) }, Unit.let { structBase2 -> Cres(status = internalEqProp(status, 200), body = structBase2.body, headers = internalEqProp(headers, "date", SOME)) })), NativeHandleTypeLayout<Pair<Creq, Cres>>())
        val s = Vec.from(listOf(Pair(Unit.let { structBase3 -> Sreq(method = structBase3.method, uri = internalEqProp(uri, "/"), headers = structBase3.headers, body = structBase3.body) }, Unit.let { structBase4 -> Sres(status = structBase4.status, body = structBase4.body, headers = structBase4.headers) })), NativeHandleTypeLayout<Pair<Sreq, Sres>>())
        runTest(TestConfig(clientVersion = 1, clientMsgs = c.clone(), serverVersion = 1, serverMsgs = s.clone(), parallel = false, connections = 1, proxy = false))
        runTest(TestConfig(clientVersion = 2, clientMsgs = c.clone(), serverVersion = 2, serverMsgs = s.clone(), parallel = false, connections = 1, proxy = false))
        runTest(TestConfig(clientVersion = 1, clientMsgs = c.clone(), serverVersion = 1, serverMsgs = s.clone(), parallel = false, connections = 1, proxy = true))
        runTest(TestConfig(clientVersion = 2, clientMsgs = c, serverVersion = 2, serverMsgs = s, parallel = false, connections = 1, proxy = true))
    }

    @kotlin.test.Test
    public fun getImplicitPath() {
        val c = Vec.from(listOf(Pair(Unit.let { structBase5 -> Creq(method = structBase5.method, uri = internalMapProp(uri, ""), headers = structBase5.headers, body = structBase5.body) }, Unit.let { structBase6 -> Cres(status = internalEqProp(status, 200), body = structBase6.body, headers = structBase6.headers) })), NativeHandleTypeLayout<Pair<Creq, Cres>>())
        val s = Vec.from(listOf(Pair(Unit.let { structBase7 -> Sreq(method = structBase7.method, uri = internalEqProp(uri, "/"), headers = structBase7.headers, body = structBase7.body) }, Unit.let { structBase8 -> Sres(status = structBase8.status, body = structBase8.body, headers = structBase8.headers) })), NativeHandleTypeLayout<Pair<Sreq, Sres>>())
        runTest(TestConfig(clientVersion = 1, clientMsgs = c.clone(), serverVersion = 1, serverMsgs = s.clone(), parallel = false, connections = 1, proxy = false))
        runTest(TestConfig(clientVersion = 2, clientMsgs = c.clone(), serverVersion = 2, serverMsgs = s.clone(), parallel = false, connections = 1, proxy = false))
        runTest(TestConfig(clientVersion = 1, clientMsgs = c.clone(), serverVersion = 1, serverMsgs = s.clone(), parallel = false, connections = 1, proxy = true))
        runTest(TestConfig(clientVersion = 2, clientMsgs = c, serverVersion = 2, serverMsgs = s, parallel = false, connections = 1, proxy = true))
    }

    @kotlin.test.Test
    public fun dateIsntOverwritten() {
        val c = Vec.from(listOf(Pair(Unit.let { structBase9 -> Creq(method = structBase9.method, uri = structBase9.uri, headers = structBase9.headers, body = structBase9.body) }, Unit.let { structBase10 -> Cres(status = internalEqProp(status, 200), body = structBase10.body, headers = internalEqProp(headers, "date", "let me through")) })), NativeHandleTypeLayout<Pair<Creq, Cres>>())
        val s = Vec.from(listOf(Pair(Unit.let { structBase11 -> Sreq(method = structBase11.method, uri = structBase11.uri, headers = structBase11.headers, body = structBase11.body) }, Unit.let { structBase12 -> Sres(status = structBase12.status, body = structBase12.body, headers = internalMapProp(headers, "date", "let me through")) })), NativeHandleTypeLayout<Pair<Sreq, Sres>>())
        runTest(TestConfig(clientVersion = 1, clientMsgs = c.clone(), serverVersion = 1, serverMsgs = s.clone(), parallel = false, connections = 1, proxy = false))
        runTest(TestConfig(clientVersion = 2, clientMsgs = c.clone(), serverVersion = 2, serverMsgs = s.clone(), parallel = false, connections = 1, proxy = false))
        runTest(TestConfig(clientVersion = 1, clientMsgs = c.clone(), serverVersion = 1, serverMsgs = s.clone(), parallel = false, connections = 1, proxy = true))
        runTest(TestConfig(clientVersion = 2, clientMsgs = c, serverVersion = 2, serverMsgs = s, parallel = false, connections = 1, proxy = true))
    }

    @kotlin.test.Test
    public fun getBody() {
        val c = Vec.from(listOf(Pair(Unit.let { structBase13 -> Creq(method = structBase13.method, uri = internalMapProp(uri, "/"), headers = structBase13.headers, body = structBase13.body) }, Unit.let { structBase14 -> Cres(status = internalEqProp(status, 200), body = internalEqProp(body, "hello world"), headers = internalEqProp(headers, "content-length", 11)) })), NativeHandleTypeLayout<Pair<Creq, Cres>>())
        val s = Vec.from(listOf(Pair(Unit.let { structBase15 -> Sreq(method = structBase15.method, uri = internalEqProp(uri, "/"), headers = structBase15.headers, body = structBase15.body) }, Unit.let { structBase16 -> Sres(status = structBase16.status, body = internalMapProp(body, "hello world"), headers = internalMapProp(headers, "content-length", 11)) })), NativeHandleTypeLayout<Pair<Sreq, Sres>>())
        runTest(TestConfig(clientVersion = 1, clientMsgs = c.clone(), serverVersion = 1, serverMsgs = s.clone(), parallel = false, connections = 1, proxy = false))
        runTest(TestConfig(clientVersion = 2, clientMsgs = c.clone(), serverVersion = 2, serverMsgs = s.clone(), parallel = false, connections = 1, proxy = false))
        runTest(TestConfig(clientVersion = 1, clientMsgs = c.clone(), serverVersion = 1, serverMsgs = s.clone(), parallel = false, connections = 1, proxy = true))
        runTest(TestConfig(clientVersion = 2, clientMsgs = c, serverVersion = 2, serverMsgs = s, parallel = false, connections = 1, proxy = true))
    }

    @kotlin.test.Test
    public fun getBody2KeepsAlive() {
        val c = Vec.from(listOf(Pair(Unit.let { structBase17 -> Creq(method = structBase17.method, uri = internalMapProp(uri, "/"), headers = structBase17.headers, body = structBase17.body) }, Unit.let { structBase18 -> Cres(status = internalEqProp(status, 200), body = internalEqProp(body, "hello world"), headers = internalEqProp(headers, "content-length", 11)) }), Pair(Unit.let { structBase19 -> Creq(method = structBase19.method, uri = internalMapProp(uri, "/"), headers = structBase19.headers, body = structBase19.body) }, Unit.let { structBase20 -> Cres(status = internalEqProp(status, 200), body = internalEqProp(body, "hello world"), headers = internalEqProp(headers, "content-length", 11)) })), NativeHandleTypeLayout<Pair<Creq, Cres>>())
        val s = Vec.from(listOf(Pair(Unit.let { structBase21 -> Sreq(method = structBase21.method, uri = internalEqProp(uri, "/"), headers = structBase21.headers, body = structBase21.body) }, Unit.let { structBase22 -> Sres(status = structBase22.status, body = internalMapProp(body, "hello world"), headers = internalMapProp(headers, "content-length", 11)) }), Pair(Unit.let { structBase23 -> Sreq(method = structBase23.method, uri = internalEqProp(uri, "/"), headers = structBase23.headers, body = structBase23.body) }, Unit.let { structBase24 -> Sres(status = structBase24.status, body = internalMapProp(body, "hello world"), headers = internalMapProp(headers, "content-length", 11)) })), NativeHandleTypeLayout<Pair<Sreq, Sres>>())
        runTest(TestConfig(clientVersion = 1, clientMsgs = c.clone(), serverVersion = 1, serverMsgs = s.clone(), parallel = false, connections = 1, proxy = false))
        runTest(TestConfig(clientVersion = 2, clientMsgs = c.clone(), serverVersion = 2, serverMsgs = s.clone(), parallel = false, connections = 1, proxy = false))
        runTest(TestConfig(clientVersion = 1, clientMsgs = c.clone(), serverVersion = 1, serverMsgs = s.clone(), parallel = false, connections = 1, proxy = true))
        runTest(TestConfig(clientVersion = 2, clientMsgs = c, serverVersion = 2, serverMsgs = s, parallel = false, connections = 1, proxy = true))
    }

    @kotlin.test.Test
    public fun getStripConnectionHeader() {
        val c = Vec.from(listOf(Pair(Unit.let { structBase25 -> Creq(method = structBase25.method, uri = internalMapProp(uri, "/"), headers = structBase25.headers, body = structBase25.body) }, Unit.let { structBase26 -> Cres(status = internalEqProp(status, 200), body = internalEqProp(body, "hello world"), headers = internalEqProp(headers)) })), NativeHandleTypeLayout<Pair<Creq, Cres>>())
        val s = Vec.from(listOf(Pair(Unit.let { structBase27 -> Sreq(method = structBase27.method, uri = internalEqProp(uri, "/"), headers = structBase27.headers, body = structBase27.body) }, Unit.let { structBase28 -> Sres(status = structBase28.status, body = internalMapProp(body, "hello world"), headers = internalMapProp(headers, "connection", "close")) })), NativeHandleTypeLayout<Pair<Sreq, Sres>>())
        runTest(TestConfig(clientVersion = 1, clientMsgs = c.clone(), serverVersion = 1, serverMsgs = s.clone(), parallel = false, connections = 1, proxy = false))
        runTest(TestConfig(clientVersion = 2, clientMsgs = c.clone(), serverVersion = 2, serverMsgs = s.clone(), parallel = false, connections = 1, proxy = false))
        runTest(TestConfig(clientVersion = 1, clientMsgs = c.clone(), serverVersion = 1, serverMsgs = s.clone(), parallel = false, connections = 1, proxy = true))
        runTest(TestConfig(clientVersion = 2, clientMsgs = c, serverVersion = 2, serverMsgs = s, parallel = false, connections = 1, proxy = true))
    }

    @kotlin.test.Test
    public fun getStripKeepAliveHeader() {
        val c = Vec.from(listOf(Pair(Unit.let { structBase29 -> Creq(method = structBase29.method, uri = internalMapProp(uri, "/"), headers = structBase29.headers, body = structBase29.body) }, Unit.let { structBase30 -> Cres(status = internalEqProp(status, 200), body = internalEqProp(body, "hello world"), headers = internalEqProp(headers)) })), NativeHandleTypeLayout<Pair<Creq, Cres>>())
        val s = Vec.from(listOf(Pair(Unit.let { structBase31 -> Sreq(method = structBase31.method, uri = internalEqProp(uri, "/"), headers = structBase31.headers, body = structBase31.body) }, Unit.let { structBase32 -> Sres(status = structBase32.status, body = internalMapProp(body, "hello world"), headers = internalMapProp(headers, "keep-alive", "timeout=5, max=1000")) })), NativeHandleTypeLayout<Pair<Sreq, Sres>>())
        runTest(TestConfig(clientVersion = 1, clientMsgs = c.clone(), serverVersion = 1, serverMsgs = s.clone(), parallel = false, connections = 1, proxy = false))
        runTest(TestConfig(clientVersion = 2, clientMsgs = c.clone(), serverVersion = 2, serverMsgs = s.clone(), parallel = false, connections = 1, proxy = false))
        runTest(TestConfig(clientVersion = 1, clientMsgs = c.clone(), serverVersion = 1, serverMsgs = s.clone(), parallel = false, connections = 1, proxy = true))
        runTest(TestConfig(clientVersion = 2, clientMsgs = c, serverVersion = 2, serverMsgs = s, parallel = false, connections = 1, proxy = true))
    }

    @kotlin.test.Test
    public fun getStripUpgradeHeader() {
        val c = Vec.from(listOf(Pair(Unit.let { structBase33 -> Creq(method = structBase33.method, uri = internalMapProp(uri, "/"), headers = structBase33.headers, body = structBase33.body) }, Unit.let { structBase34 -> Cres(status = internalEqProp(status, 200), body = internalEqProp(body, "hello world"), headers = internalEqProp(headers)) })), NativeHandleTypeLayout<Pair<Creq, Cres>>())
        val s = Vec.from(listOf(Pair(Unit.let { structBase35 -> Sreq(method = structBase35.method, uri = internalEqProp(uri, "/"), headers = structBase35.headers, body = structBase35.body) }, Unit.let { structBase36 -> Sres(status = structBase36.status, body = internalMapProp(body, "hello world"), headers = internalMapProp(headers, "upgrade", "h2c")) })), NativeHandleTypeLayout<Pair<Sreq, Sres>>())
        runTest(TestConfig(clientVersion = 1, clientMsgs = c.clone(), serverVersion = 1, serverMsgs = s.clone(), parallel = false, connections = 1, proxy = false))
        runTest(TestConfig(clientVersion = 2, clientMsgs = c.clone(), serverVersion = 2, serverMsgs = s.clone(), parallel = false, connections = 1, proxy = false))
        runTest(TestConfig(clientVersion = 1, clientMsgs = c.clone(), serverVersion = 1, serverMsgs = s.clone(), parallel = false, connections = 1, proxy = true))
        runTest(TestConfig(clientVersion = 2, clientMsgs = c, serverVersion = 2, serverMsgs = s, parallel = false, connections = 1, proxy = true))
    }

    @kotlin.test.Test
    public fun getAllowTeTrailersHeader() {
        val c = Vec.from(listOf(Pair(Unit.let { structBase37 -> Creq(method = structBase37.method, uri = internalMapProp(uri, "/"), headers = internalMapProp(headers, "te", "trailers"), body = structBase37.body) }, Unit.let { structBase38 -> Cres(status = internalEqProp(status, 200), body = structBase38.body, headers = structBase38.headers) })), NativeHandleTypeLayout<Pair<Creq, Cres>>())
        val s = Vec.from(listOf(Pair(Unit.let { structBase39 -> Sreq(method = structBase39.method, uri = internalEqProp(uri, "/"), headers = internalEqProp(headers, "te", "trailers"), body = structBase39.body) }, Unit.let { structBase40 -> Sres(status = structBase40.status, body = structBase40.body, headers = structBase40.headers) })), NativeHandleTypeLayout<Pair<Sreq, Sres>>())
        runTest(TestConfig(clientVersion = 1, clientMsgs = c.clone(), serverVersion = 1, serverMsgs = s.clone(), parallel = false, connections = 1, proxy = false))
        runTest(TestConfig(clientVersion = 2, clientMsgs = c.clone(), serverVersion = 2, serverMsgs = s.clone(), parallel = false, connections = 1, proxy = false))
        runTest(TestConfig(clientVersion = 1, clientMsgs = c.clone(), serverVersion = 1, serverMsgs = s.clone(), parallel = false, connections = 1, proxy = true))
        runTest(TestConfig(clientVersion = 2, clientMsgs = c, serverVersion = 2, serverMsgs = s, parallel = false, connections = 1, proxy = true))
    }

    @kotlin.test.Test
    public fun getBodyChunked() {
        val c = Vec.from(listOf(Pair(Unit.let { structBase41 -> Creq(method = structBase41.method, uri = internalMapProp(uri, "/"), headers = structBase41.headers, body = structBase41.body) }, Unit.let { structBase42 -> Cres(status = internalEqProp(status, 200), body = internalEqProp(body, "hello world"), headers = internalEqProp(headers)) })), NativeHandleTypeLayout<Pair<Creq, Cres>>())
        val s = Vec.from(listOf(Pair(Unit.let { structBase43 -> Sreq(method = structBase43.method, uri = internalEqProp(uri, "/"), headers = structBase43.headers, body = structBase43.body) }, Unit.let { structBase44 -> Sres(status = structBase44.status, body = internalMapProp(body, "hello world"), headers = internalMapProp(headers, "transfer-encoding", "chunked")) })), NativeHandleTypeLayout<Pair<Sreq, Sres>>())
        runTest(TestConfig(clientVersion = 1, clientMsgs = c.clone(), serverVersion = 1, serverMsgs = s.clone(), parallel = false, connections = 1, proxy = false))
        runTest(TestConfig(clientVersion = 2, clientMsgs = c.clone(), serverVersion = 2, serverMsgs = s.clone(), parallel = false, connections = 1, proxy = false))
        runTest(TestConfig(clientVersion = 1, clientMsgs = c.clone(), serverVersion = 1, serverMsgs = s.clone(), parallel = false, connections = 1, proxy = true))
        runTest(TestConfig(clientVersion = 2, clientMsgs = c, serverVersion = 2, serverMsgs = s, parallel = false, connections = 1, proxy = true))
    }

    @kotlin.test.Test
    public fun postOutgoingLength() {
        val c = Vec.from(listOf(Pair(Unit.let { structBase45 -> Creq(method = internalMapProp(method, "POST"), uri = internalMapProp(uri, "/hello"), headers = structBase45.headers, body = internalMapProp(body, "hello, world!")) }, Unit.let { structBase46 -> Cres(status = structBase46.status, body = structBase46.body, headers = structBase46.headers) })), NativeHandleTypeLayout<Pair<Creq, Cres>>())
        val s = Vec.from(listOf(Pair(Unit.let { structBase47 -> Sreq(method = internalEqProp(method, "POST"), uri = internalEqProp(uri, "/hello"), headers = internalEqProp(headers, "content-length", "13"), body = internalEqProp(body, "hello, world!")) }, Unit.let { structBase48 -> Sres(status = structBase48.status, body = structBase48.body, headers = structBase48.headers) })), NativeHandleTypeLayout<Pair<Sreq, Sres>>())
        runTest(TestConfig(clientVersion = 1, clientMsgs = c.clone(), serverVersion = 1, serverMsgs = s.clone(), parallel = false, connections = 1, proxy = false))
        runTest(TestConfig(clientVersion = 2, clientMsgs = c.clone(), serverVersion = 2, serverMsgs = s.clone(), parallel = false, connections = 1, proxy = false))
        runTest(TestConfig(clientVersion = 1, clientMsgs = c.clone(), serverVersion = 1, serverMsgs = s.clone(), parallel = false, connections = 1, proxy = true))
        runTest(TestConfig(clientVersion = 2, clientMsgs = c, serverVersion = 2, serverMsgs = s, parallel = false, connections = 1, proxy = true))
    }

    @kotlin.test.Test
    public fun postChunked() {
        val c = Vec.from(listOf(Pair(Unit.let { structBase49 -> Creq(method = internalMapProp(method, "POST"), uri = internalMapProp(uri, "/post_chunked"), headers = internalMapProp(headers, "transfer-encoding", "chunked"), body = internalMapProp(body, "hello world")) }, Unit.let { structBase50 -> Cres(status = structBase50.status, body = structBase50.body, headers = structBase50.headers) })), NativeHandleTypeLayout<Pair<Creq, Cres>>())
        val s = Vec.from(listOf(Pair(Unit.let { structBase51 -> Sreq(method = internalEqProp(method, "POST"), uri = internalEqProp(uri, "/post_chunked"), headers = structBase51.headers, body = internalEqProp(body, "hello world")) }, Unit.let { structBase52 -> Sres(status = structBase52.status, body = structBase52.body, headers = structBase52.headers) })), NativeHandleTypeLayout<Pair<Sreq, Sres>>())
        runTest(TestConfig(clientVersion = 1, clientMsgs = c.clone(), serverVersion = 1, serverMsgs = s.clone(), parallel = false, connections = 1, proxy = false))
        runTest(TestConfig(clientVersion = 2, clientMsgs = c.clone(), serverVersion = 2, serverMsgs = s.clone(), parallel = false, connections = 1, proxy = false))
        runTest(TestConfig(clientVersion = 1, clientMsgs = c.clone(), serverVersion = 1, serverMsgs = s.clone(), parallel = false, connections = 1, proxy = true))
        runTest(TestConfig(clientVersion = 2, clientMsgs = c, serverVersion = 2, serverMsgs = s, parallel = false, connections = 1, proxy = true))
    }

    @kotlin.test.Test
    public fun get2() {
        val c = Vec.from(listOf(Pair(Unit.let { structBase53 -> Creq(method = structBase53.method, uri = internalMapProp(uri, "/1"), headers = structBase53.headers, body = structBase53.body) }, Unit.let { structBase54 -> Cres(status = internalEqProp(status, 200), body = structBase54.body, headers = structBase54.headers) }), Pair(Unit.let { structBase55 -> Creq(method = structBase55.method, uri = internalMapProp(uri, "/2"), headers = structBase55.headers, body = structBase55.body) }, Unit.let { structBase56 -> Cres(status = internalEqProp(status, 200), body = structBase56.body, headers = structBase56.headers) })), NativeHandleTypeLayout<Pair<Creq, Cres>>())
        val s = Vec.from(listOf(Pair(Unit.let { structBase57 -> Sreq(method = structBase57.method, uri = internalEqProp(uri, "/1"), headers = structBase57.headers, body = structBase57.body) }, Unit.let { structBase58 -> Sres(status = structBase58.status, body = structBase58.body, headers = structBase58.headers) }), Pair(Unit.let { structBase59 -> Sreq(method = structBase59.method, uri = internalEqProp(uri, "/2"), headers = structBase59.headers, body = structBase59.body) }, Unit.let { structBase60 -> Sres(status = structBase60.status, body = structBase60.body, headers = structBase60.headers) })), NativeHandleTypeLayout<Pair<Sreq, Sres>>())
        runTest(TestConfig(clientVersion = 1, clientMsgs = c.clone(), serverVersion = 1, serverMsgs = s.clone(), parallel = false, connections = 1, proxy = false))
        runTest(TestConfig(clientVersion = 2, clientMsgs = c.clone(), serverVersion = 2, serverMsgs = s.clone(), parallel = false, connections = 1, proxy = false))
        runTest(TestConfig(clientVersion = 1, clientMsgs = c.clone(), serverVersion = 1, serverMsgs = s.clone(), parallel = false, connections = 1, proxy = true))
        runTest(TestConfig(clientVersion = 2, clientMsgs = c, serverVersion = 2, serverMsgs = s, parallel = false, connections = 1, proxy = true))
    }

    @kotlin.test.Test
    public fun http2Parallel10() {
        val c = Vec.new<Pair<Creq, Cres>>(NativeHandleTypeLayout<Pair<Creq, Cres>>())
        val s = Vec.new<Pair<Sreq, Sres>>(NativeHandleTypeLayout<Pair<Sreq, Sres>>())
        for (i in 0 until 10) {
            c.push(Pair(Unit.let { structBase61 -> Creq(method = structBase61.method, uri = "/", headers = structBase61.headers, body = Vec.fromElem(120u.toUByte(), 8192, PrimitiveLayouts.U8)) }, Unit.let { structBase62 -> Cres(status = structBase62.status, body = Vec.fromElem(120u.toUByte(), 8192, PrimitiveLayouts.U8), headers = structBase62.headers) }))
            s.push(Pair(Unit.let { structBase63 -> Sreq(method = structBase63.method, uri = "/", headers = structBase63.headers, body = Vec.fromElem(120u.toUByte(), 8192, PrimitiveLayouts.U8)) }, Unit.let { structBase64 -> Sres(status = structBase64.status, body = Vec.fromElem(120u.toUByte(), 8192, PrimitiveLayouts.U8), headers = structBase64.headers) }))
        }
        runTest(TestConfig(clientVersion = 2, clientMsgs = c.clone(), serverVersion = 2, serverMsgs = s.clone(), parallel = true, connections = 1, proxy = false))
        runTest(TestConfig(clientVersion = 2, clientMsgs = c, serverVersion = 2, serverMsgs = s, parallel = true, connections = 1, proxy = true))
    }
}
