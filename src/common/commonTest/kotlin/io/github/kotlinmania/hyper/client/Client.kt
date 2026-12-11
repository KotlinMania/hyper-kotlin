// port-lint: tests tests/client.rs
@file:OptIn(ExperimentalUnsignedTypes::class)

package io.github.kotlinmania.hyper.client

import io.github.kotlinmania.bytes.buf.bufimpl.Buf
import io.github.kotlinmania.bytes.bytes.Bytes
import io.github.kotlinmania.futureschannel.mpsc
import io.github.kotlinmania.futureschannel.mpsc.Receiver
import io.github.kotlinmania.futureschannel.oneshot
import io.github.kotlinmania.futureschannel.oneshot.channel
import io.github.kotlinmania.futuresutil.SinkExt
import io.github.kotlinmania.futuresutil.TryStreamExt
import io.github.kotlinmania.futuresutil.future
import io.github.kotlinmania.futuresutil.future.FutureExt
import io.github.kotlinmania.futuresutil.future.TryFuture
import io.github.kotlinmania.futuresutil.future.TryFutureExt
import io.github.kotlinmania.futuresutil.future.join
import io.github.kotlinmania.futuresutil.future.join3
import io.github.kotlinmania.futuresutil.future.pollFn
import io.github.kotlinmania.futuresutil.future.tryJoin
import io.github.kotlinmania.futuresutil.stream.Iter
import io.github.kotlinmania.h2.frame.reason.Reason
import io.github.kotlinmania.h2.server.handshake
import io.github.kotlinmania.http.header.name.CONTENT_LENGTH
import io.github.kotlinmania.http.response.Response
import io.github.kotlinmania.http.response.builder
import io.github.kotlinmania.http.uri.path.PathAndQuery
import io.github.kotlinmania.httpbodyutil.BodyExt
import io.github.kotlinmania.httpbodyutil.Empty
import io.github.kotlinmania.httpbodyutil.Full
import io.github.kotlinmania.httpbodyutil.StreamBody
import io.github.kotlinmania.httpbodyutil.combinators.BoxBody
import io.github.kotlinmania.hyper.Method
import io.github.kotlinmania.hyper.Request
import io.github.kotlinmania.hyper.StatusCode
import io.github.kotlinmania.hyper.Uri
import io.github.kotlinmania.hyper.Version
import io.github.kotlinmania.hyper.body.Body
import io.github.kotlinmania.hyper.body.Frame
import io.github.kotlinmania.hyper.body.SizeHint
import io.github.kotlinmania.hyper.body.incoming.Incoming
import io.github.kotlinmania.hyper.client.conn.http1.Builder
import io.github.kotlinmania.hyper.client.support.TokioExecutor
import io.github.kotlinmania.hyper.client.support.TokioIo
import io.github.kotlinmania.hyper.client.support.TokioTimer
import io.github.kotlinmania.hyper.client.support.runtime
import io.github.kotlinmania.hyper.client.support.trailers.StreamBodyWithTrailers
import io.github.kotlinmania.hyper.ext.h1reasonphrase.ReasonPhrase
import io.github.kotlinmania.hyper.ext.informational.onInformational
import io.github.kotlinmania.hyper.header.HeaderMap
import io.github.kotlinmania.hyper.header.HeaderName
import io.github.kotlinmania.hyper.header.HeaderValue
import io.github.kotlinmania.hyper.proto.h1.conn.Conn
import io.github.kotlinmania.hyper.rt.io.ReadBufCursor
import io.github.kotlinmania.hyper.rt.timer.Timer
import io.github.kotlinmania.hyper.service.util.serviceFn
import io.github.kotlinmania.hyper.support.tokiort.inner
import io.github.kotlinmania.hyper.support.tokiort.new
import io.github.kotlinmania.hyper.support.tokiort.poll
import io.github.kotlinmania.hyper.support.trailers.pollFrame
import io.github.kotlinmania.hyper.support.trailers.sizeHint
import io.github.kotlinmania.hyper.support.trailers.withTrailers
import io.github.kotlinmania.hyper.upgrade.OnUpgrade
import io.github.kotlinmania.hyper.upgrade.on
import io.github.kotlinmania.prettyenvlogger.tryInit
import io.github.kotlinmania.rustlang.alloc.boxed.pin
import io.github.kotlinmania.rustlang.alloc.string.RustAllocString
import io.github.kotlinmania.rustlang.alloc.vec.Vec
import io.github.kotlinmania.rustlang.core.clone.clone
import io.github.kotlinmania.rustlang.core.convert.Infallible
import io.github.kotlinmania.rustlang.core.fmt.fmt
import io.github.kotlinmania.rustlang.core.future.future.Future
import io.github.kotlinmania.rustlang.core.io.error.ErrorKind
import io.github.kotlinmania.rustlang.core.mem.PrimitiveLayouts
import io.github.kotlinmania.rustlang.core.mem.drop
import io.github.kotlinmania.rustlang.core.mem.get
import io.github.kotlinmania.rustlang.core.net.ipaddr.IpAddr
import io.github.kotlinmania.rustlang.core.net.ipaddr.Ipv6Addr
import io.github.kotlinmania.rustlang.core.net.socketaddr.SocketAddr
import io.github.kotlinmania.rustlang.core.pin.Pin
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.result.cloned
import io.github.kotlinmania.rustlang.core.slice.len
import io.github.kotlinmania.rustlang.core.str.fromUtf8
import io.github.kotlinmania.rustlang.core.str.len
import io.github.kotlinmania.rustlang.core.sync.atomic.AtomicUsize
import io.github.kotlinmania.rustlang.core.sync.atomic.Ordering
import io.github.kotlinmania.rustlang.core.sync.atomic.fetchAdd
import io.github.kotlinmania.rustlang.core.sync.atomic.load
import io.github.kotlinmania.rustlang.core.sync.atomic.new
import io.github.kotlinmania.rustlang.core.task.poll.Poll
import io.github.kotlinmania.rustlang.core.task.wake.Context
import io.github.kotlinmania.rustlang.core.time.Duration
import io.github.kotlinmania.rustlang.std.net.TcpListener
import io.github.kotlinmania.rustlang.std.sync.mpsc.Sender
import io.github.kotlinmania.rustlang.std.sync.nonpoison.mutex.Mutex
import io.github.kotlinmania.rustlang.std.thread.functions.sleep
import io.github.kotlinmania.tokio.io.AsyncRead
import io.github.kotlinmania.tokio.io.AsyncReadExt
import io.github.kotlinmania.tokio.io.AsyncWriteExt
import io.github.kotlinmania.tokio.io.util.DuplexStream
import io.github.kotlinmania.tokio.io.util.duplex
import io.github.kotlinmania.tokio.net.TcpStream
import io.github.kotlinmania.tokio.select
import io.github.kotlinmania.tokio.task.consumeBudget
import io.github.kotlinmania.tokio.task.spawn
import io.github.kotlinmania.tokio.task.yieldNow
import io.github.kotlinmania.tokio.time.timeout
import io.github.kotlinmania.tokio.net.TcpListener as TkTcpListener

public typealias Data = Bytes

internal fun s(buf: List<UByte>): String = fromUtf8(buf).expect("from_utf8")

internal fun <B> concat(b: B): Result<Bytes, Error> where B : Body = b.collect().map({ c -> c.toBytes() })

internal fun <B> concatWithTrailers(b: B): Result<Pair<Bytes, HeaderMap?>, Error> where B : Body {
    val collect = when (val tryResult = b.collect()) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err<Pair<Bytes, HeaderMap?>, Error>(tryResult.errValue()) }
    val trailers = collect.trailers().cloned()
    val bytes = collect.toBytes()
    return Result.Ok<Pair<Bytes, HeaderMap?>, Error>(Pair(bytes, trailers))
}

internal fun tcpConnect(addr: SocketAddr): Result<TokioIo<TcpStream>, io.github.kotlinmania.rustlang.core.io.error.Error> = TcpStream.connect(addr).map({ TokioIo.new(it) })

public open class HttpInfo(
    public var remoteAddr: SocketAddr,
) {
    public open fun clone(): HttpInfo = HttpInfo(remoteAddr)

    public companion object
}

public sealed class Error {
    public data class Io(
        public var value: io.github.kotlinmania.rustlang.core.io.error.Error,
    ) : Error()
    public data class Hyper(
        public var value: io.github.kotlinmania.hyper.error.Error,
    ) : Error()
    public data object AbsoluteUriRequired : Error()
    public data object UnsupportedVersion : Error()

    public open fun isIncompleteMessage(): Boolean =
        when (this) {
            is Error.Hyper -> {
                val (err) = this
                err.isIncompleteMessage()
            }
            else -> false
        }

    public open fun isParse(): Boolean =
        when (this) {
            is Error.Hyper -> {
                val (err) = this
                err.isParse()
            }
            else -> false
        }

    public open fun isParseTooLarge(): Boolean =
        when (this) {
            is Error.Hyper -> {
                val (err) = this
                err.isParseTooLarge()
            }
            else -> false
        }

    public open fun isParseStatus(): Boolean =
        when (this) {
            is Error.Hyper -> {
                val (err) = this
                err.isParseStatus()
            }
            else -> false
        }

    public open fun fmt(fmt: StringBuilder): Result<Unit, io.github.kotlinmania.rustlang.core.fmt.Error> =
        when (this) {
            is Error.Io -> {
                val (err) = this
                err.fmt(fmt)
            }
            is Error.Hyper -> {
                val (err1) = this
                err1.fmt(fmt)
            }
            Error.AbsoluteUriRequired -> run {
                fmt.append("client requires absolute-form URIs")
                Result.Ok<Unit, io.github.kotlinmania.rustlang.core.fmt.Error>(Unit)
            }
            Error.UnsupportedVersion -> run {
                fmt.append("request has unsupported HTTP version")
                Result.Ok<Unit, io.github.kotlinmania.rustlang.core.fmt.Error>(Unit)
            }
        }

    final override fun toString(): String = StringBuilder().also { this.fmt(it) }.toString()

    public companion object {
        public fun from(err: io.github.kotlinmania.rustlang.core.io.error.Error): Error = Error.Io(err)

        public fun from(err: io.github.kotlinmania.hyper.error.Error): Error = Error.Hyper(err)
    }
}

public val REPLY_OK: String = "HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n"

internal fun setupLogger() {
    tryInit()
}

internal fun setupTkTestServer(): Pair<TkTcpListener, SocketAddr> {
    setupLogger()
    val listener = TkTcpListener.bind(SocketAddr.from(Pair(listOf(127, 0, 0, 1), 0))).unwrap()
    val addr = listener.localAddr().unwrap()
    return Pair(listener, addr)
}

internal fun setupStdTestServer(): Pair<TcpListener, SocketAddr> {
    setupLogger()
    val listener = TcpListener.bind(SocketAddr.from(Pair(listOf(127, 0, 0, 1), 0))).unwrap()
    val addr = listener.localAddr().unwrap()
    return Pair(listener, addr)
}

internal fun setupDuplexTestServer(): Triple<DuplexStream, DuplexStream, SocketAddr> {
    val BUF_SIZE: Int = 1024

        /**
     * A test address inside the `documentation` address range.
     * See: <https://www.iana.org/assignments/iana-ipv6-special-registry/iana-ipv6-special-registry.xhtml>
     */
    val TEST_ADDR: IpAddr = IpAddr.V6(Ipv6Addr.new(0x3fffu.toUShort(), 0u.toUShort(), 0u.toUShort(), 0u.toUShort(), 0u.toUShort(), 0u.toUShort(), 0u.toUShort(), 1u.toUShort()))
    val TEST_SOCKET: SocketAddr = SocketAddr.new(TEST_ADDR, 8080u.toUShort())
    setupLogger()
    val (ioa, iob) = duplex(BUF_SIZE)
    return Triple(ioa, iob, TEST_SOCKET)
}

internal fun <T : AsyncRead> drainTilEof(sock: T): Result<Unit, io.github.kotlinmania.rustlang.core.io.error.Error> {
    val buf = UByteArray(1024) { 0u.toUByte() }
    while (true) {
        val n = when (val tryResult = sock.read(buf)) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err<Unit, io.github.kotlinmania.rustlang.core.io.error.Error>(tryResult.errValue()) }
        if (n == 0) {
            // socket closed, lets go!
            return Result.Ok<Unit, io.github.kotlinmania.rustlang.core.io.error.Error>(Unit)
        }
    }
}

public open class DebugStream internal constructor(
    tcpCtorArg: io.github.kotlinmania.hyper.support.TokioIo<TcpStream>,
    public var shutdownCalled: Boolean,
) : io.github.kotlinmania.hyper.rt.io.Write<DebugStream>,
    io.github.kotlinmania.hyper.rt.io.Read<DebugStream> {
    public var tcp: io.github.kotlinmania.hyper.support.TokioIo<TcpStream> = tcpCtorArg
        internal set

    public override fun byRef(): DebugStream = this

    public override fun pollShutdown(cx: Context): Poll<Result<Unit, io.github.kotlinmania.rustlang.core.io.error.Error>> {
        this.shutdownCalled = true
        return Pin.new(this.tcp).pollShutdown(cx)
    }

    public override fun pollFlush(cx: Context): Poll<Result<Unit, io.github.kotlinmania.rustlang.core.io.error.Error>> = Pin.new(this.tcp).pollFlush(cx)

    public override fun pollWrite(cx: Context, buf: List<UByte>): Poll<Result<Int, io.github.kotlinmania.rustlang.core.io.error.Error>> = Pin.new(this.tcp).pollWrite(cx, buf)

    public override fun pollRead(cx: Context, buf: ReadBufCursor): Poll<Result<Unit, io.github.kotlinmania.rustlang.core.io.error.Error>> = Pin.new(this.tcp).pollRead(cx, buf)

    public companion object {
        public operator fun invoke(
            tcp: io.github.kotlinmania.hyper.support.TokioIo<TcpStream>,
            shutdownCalled: Boolean,
        ): DebugStream = DebugStream(
            tcpCtorArg = tcp,
            shutdownCalled = shutdownCalled,
        )
    }
}

public open class CountingStream internal constructor(
    tcpCtorArg: io.github.kotlinmania.hyper.support.TokioIo<TcpStream>,
    public var flushCount: AtomicUsize,
) : io.github.kotlinmania.hyper.rt.io.Write<CountingStream>,
    io.github.kotlinmania.hyper.rt.io.Read<CountingStream> {
    public var tcp: io.github.kotlinmania.hyper.support.TokioIo<TcpStream> = tcpCtorArg
        internal set

    public override fun byRef(): CountingStream = this

    public override fun pollShutdown(cx: Context): Poll<Result<Unit, io.github.kotlinmania.rustlang.core.io.error.Error>> = Pin.new(this.tcp).pollShutdown(cx)

    public override fun pollFlush(cx: Context): Poll<Result<Unit, io.github.kotlinmania.rustlang.core.io.error.Error>> {
        this.flushCount.fetchAdd(1, Ordering.Relaxed)
        return Pin.new(this.tcp).pollFlush(cx)
    }

    public override fun pollWrite(cx: Context, buf: List<UByte>): Poll<Result<Int, io.github.kotlinmania.rustlang.core.io.error.Error>> = Pin.new(this.tcp).pollWrite(cx, buf)

    public override fun pollRead(cx: Context, buf: ReadBufCursor): Poll<Result<Unit, io.github.kotlinmania.rustlang.core.io.error.Error>> = Pin.new(this.tcp).pollRead(cx, buf)

    public companion object {
        public operator fun invoke(
            tcp: io.github.kotlinmania.hyper.support.TokioIo<TcpStream>,
            flushCount: AtomicUsize,
        ): CountingStream = CountingStream(
            tcpCtorArg = tcp,
            flushCount = flushCount,
        )
    }
}

public class ClientConnTests {
    @kotlin.test.Test
    public fun get() {
        val (listener, addr) = setupTkTestServer()
        val server =
            run {
                val sock = listener.accept().unwrap().first
                val buf = MutableList(4096) { 0 }
                val n = sock.read(buf).expect("read 1")
                // Notably:
                // - Just a path, since just a path was set
                // - No host, since no host was set
                val expected = "GET /a HTTP/1.1\r\n\r\n"
                check(s(buf[0 until n]) == expected)
                sock.writeAll("HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n".encodeToByteArray()).unwrap()
            }
        val client1 =
            run {
                val tcp = tcpConnect(addr).expect("connect")
                var (client, conn) = Conn.http1.handshake(tcp).expect("handshake")
                spawn(run {
                    conn.expect("http conn")
                })
                val req =
                    Request
                        .builder()
                        .uri("/a")
                        .body(Empty.new())
                        .unwrap()
                val res = client.sendRequest(req).expect("send_request")
                check(res.status() == StatusCode.OK)
                check(res.bodyMut().frame() == null)
            }
        join(server, client1)
    }

    @kotlin.test.Test
    public fun getCustomReasonPhrase() {
        val (listener, addr) = setupTkTestServer()
        val server =
            run {
                val sock = listener.accept().unwrap().first
                val buf = MutableList(4096) { 0 }
                val n = sock.read(buf).expect("read 1")
                // Notably:
                // - Just a path, since just a path was set
                // - No host, since no host was set
                val expected = "GET /a HTTP/1.1\r\n\r\n"
                check(s(buf[0 until n]) == expected)
                sock.writeAll("HTTP/1.1 200 Alright\r\nContent-Length: 0\r\n\r\n".encodeToByteArray()).unwrap()
            }
        val client1 =
            run {
                val tcp = tcpConnect(addr).expect("connect")
                var (client, conn) = Conn.http1.handshake(tcp).expect("handshake")
                spawn(run {
                    conn.expect("http conn")
                })
                val req =
                    Request
                        .builder()
                        .uri("/a")
                        .body(Empty.new())
                        .unwrap()
                val res = client.sendRequest(req).expect("send_request")
                check(res.status() == StatusCode.OK)
                check((res
                    .extensions()
                    .get<ReasonPhrase>() ?: error("custom reason phrase is present")).encodeToByteArray().map { it.toUByte() } == "Alright".encodeToByteArray())
                check(res.headers().len() == 1)
                check(res.headers().get(CONTENT_LENGTH)!! == "0")
                check(res.bodyMut().frame() == null)
            }
        join(server, client1)
    }

    @kotlin.test.Test
    public fun incomingContentLength() {
        val (server, addr) = setupStdTestServer()
        val rt = io.github.kotlinmania.hyper.support.runtime()
        val (tx1, rx1) = channel()
        io.github.kotlinmania.rustlang.std.thread.functions.spawn({
            var sock = server.accept().unwrap().first
            sock.setReadTimeout(Duration.fromSecs(5uL)).unwrap()
            sock.setWriteTimeout(Duration.fromSecs(5uL)).unwrap()
            val buf = MutableList(4096) { 0 }
            val n = sock.read(buf).expect("read 1")
            val expected = "GET / HTTP/1.1\r\n\r\n"
            check(s(buf[0 until n]) == expected)
            sock.writeAll("HTTP/1.1 200 OK\r\nContent-Length: 5\r\n\r\nhello".encodeToByteArray()).unwrap()
            tx1.send(Unit)
        })
        val tcp = rt.blockOn(tcpConnect(addr)).unwrap()
        var (client, conn) = rt.blockOn(Conn.http1.handshake(tcp)).unwrap()
        rt.spawn(conn.mapErr({ e -> error("conn error: $e") }).map({ Unit }))
        val req =
            Request
                .builder()
                .uri("/")
                .body(Empty.new())
                .unwrap()
        val res =
            client.sendRequest(req).andThen({ res ->
                check(res.status() == StatusCode.OK)
                check(res.body().sizeHint().exact() == 5)
                check(!res.body().isEndStream())
                pollFn({ ctx -> Pin.new(res.bodyMut()).pollFrame(ctx) }).map(Option::unwrap)
            })
        val rx = rx1.expect("thread panicked")
        val rx2 = rx.then({ TokioTimer().sleep(Duration.fromMillis(200uL)) })
        val chunk = rt.blockOn(join(res, rx2).map({ r -> r.first })).unwrap()
        check(chunk.dataRef().unwrap().len() == 5)
    }

    @kotlin.test.Test
    public fun droppedConnSendsIncompleteBodyError() {
        val (listener, addr) = setupTkTestServer()
        val (releaseTx, releaseRx) = channel()
        val server =
            run {
                val sock = listener.accept().unwrap().first
                val buf = MutableList(4096) { 0 }
                val n = sock.read(buf).expect("read 1")
                val expected = "GET / HTTP/1.1\r\n\r\n"
                check(s(buf[0 until n]) == expected)
                sock.writeAll("HTTP/1.1 200 OK\r\nContent-Length: 5\r\n\r\n".encodeToByteArray()).unwrap()
                releaseRx.expect("release server")
            }
        val client1 =
            run {
                val tcp = tcpConnect(addr).expect("connect")
                var (client, conn) = Conn.http1.handshake(tcp).expect("handshake")
                val conn1 =
                    spawn(run {
                        conn.expect("http conn")
                    })
                val req =
                    Request
                        .builder()
                        .uri("/")
                        .body(Empty.new())
                        .unwrap()
                val res = client.sendRequest(req).expect("send_request")
                check(res.status() == StatusCode.OK)
                check(res.body().sizeHint().exact() == 5)
                check(!res.body().isEndStream())
                conn1.abort()
                val err = conn1.expectErr("conn task should be aborted")
                check(err.isCancelled()) { "$err" }
                val err1 = res.bodyMut().frame().expect("body frame").unwrapErr()
                check(err1.isIncompleteMessage()) { "$err1" }
                releaseTx.send(Unit).expect("release server")
            }
        join(server, client1)
    }

    @kotlin.test.Test
    public fun abortedBodyIsntCompleted() {
        tryInit()
        val (server, addr) = setupStdTestServer()
        val rt = io.github.kotlinmania.hyper.support.runtime()
        val (tx, rx) = channel()
        val server1 =
            io.github.kotlinmania.rustlang.std.thread.functions.spawn({
                var sock = server.accept().unwrap().first
                sock.setReadTimeout(Duration.fromSecs(5uL)).unwrap()
                sock.setWriteTimeout(Duration.fromSecs(5uL)).unwrap()
                val expected = "POST / HTTP/1.1\r\ntransfer-encoding: chunked\r\n\r\n5\r\nhello\r\n"
                val buf = Vec.fromElem(0, expected.length)
                sock.readExact(buf).expect("read 1")
                check(s(buf.asSlice()) == expected)
                tx.send(Unit)
                check(sock.read(buf).expect("read 2") == 0)
            })
        val tcp = rt.blockOn(tcpConnect(addr)).unwrap()
        var (client, conn) = rt.blockOn(Conn.http1.handshake(tcp)).unwrap()
        rt.spawn(conn.mapErr({ e -> error("conn error: $e") }).map({ Unit }))
        var (sender, recv) = io.github.kotlinmania.futureschannel.mpsc.channel<Result<Frame<Bytes>, Error>>(0)
        val sender1 =
            io.github.kotlinmania.rustlang.std.thread.functions.spawn({
                sender.trySend(Result.Ok(Frame.Data("hello"))).expect("try_send_data")
                io.github.kotlinmania.hyper.support.runtime().blockOn(rx).unwrap()
                // Aborts the body in an abnormal fashion.
                sender.trySend(Result.Err(io.github.kotlinmania.rustlang.core.io.error.Error.new(ErrorKind.Other, "body write aborted")))
            })
        val req =
            Request
                .builder()
                .method(Method.POST)
                .uri("/")
                .body(StreamBody.new(recv))
                .unwrap()
        val res = client.sendRequest(req)
        rt.blockOn(res).unwrapErr()
        server1.join().expect("server thread panicked")
        sender1.join().expect("sender thread panicked")
    }

    @kotlin.test.Test
    public fun uriAbsoluteForm() {
        val (server, addr) = setupStdTestServer()
        val rt = io.github.kotlinmania.hyper.support.runtime()
        val (tx1, rx1) = channel()
        io.github.kotlinmania.rustlang.std.thread.functions.spawn({
            var sock = server.accept().unwrap().first
            sock.setReadTimeout(Duration.fromSecs(5uL)).unwrap()
            sock.setWriteTimeout(Duration.fromSecs(5uL)).unwrap()
            val buf = MutableList(4096) { 0 }
            val n = sock.read(buf).expect("read 1")
            // Notably:
            // - Still no Host header, since it wasn't set
            val expected = "GET http://hyper.local/a HTTP/1.1\r\n\r\n"
            check(s(buf[0 until n]) == expected)
            sock.writeAll("HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n".encodeToByteArray()).unwrap()
            tx1.send(Unit)
        })
        val tcp = rt.blockOn(tcpConnect(addr)).unwrap()
        var (client, conn) = rt.blockOn(Conn.http1.handshake(tcp)).unwrap()
        rt.spawn(conn.mapErr({ e -> error("conn error: $e") }).map({ Unit }))
        val req =
            Request
                .builder()
                .uri("http://hyper.local/a")
                .body(Empty.new())
                .unwrap()
        val res =
            client.sendRequest(req).andThen({ res ->
                check(res.status() == StatusCode.OK)
                concat(res)
            })
        val rx = rx1.expect("thread panicked")
        val rx2 = rx.then({ TokioTimer().sleep(Duration.fromMillis(200uL)) })
        rt.blockOn(join(res, rx2).map({ r -> r.first })).unwrap()
    }

    @kotlin.test.Test
    public fun http1ConnCoercesHttp2Request() {
        val (server, addr) = setupStdTestServer()
        val rt = io.github.kotlinmania.hyper.support.runtime()
        val (tx1, rx1) = channel()
        io.github.kotlinmania.rustlang.std.thread.functions.spawn({
            var sock = server.accept().unwrap().first
            sock.setReadTimeout(Duration.fromSecs(5uL)).unwrap()
            sock.setWriteTimeout(Duration.fromSecs(5uL)).unwrap()
            val buf = MutableList(4096) { 0 }
            val n = sock.read(buf).expect("read 1")
            // Not HTTP/2, nor panicked
            val expected = "GET /a HTTP/1.1\r\n\r\n"
            check(s(buf[0 until n]) == expected)
            sock.writeAll("HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n".encodeToByteArray()).unwrap()
            tx1.send(Unit)
        })
        val tcp = rt.blockOn(tcpConnect(addr)).unwrap()
        var (client, conn) = rt.blockOn(Conn.http1.handshake(tcp)).unwrap()
        rt.spawn(conn.mapErr({ e -> error("conn error: $e") }).map({ Unit }))
        val req =
            Request
                .builder()
                .uri("/a")
                .version(Version.HTTP_2)
                .body(Empty.new())
                .unwrap()
        val res =
            client.sendRequest(req).andThen({ res ->
                check(res.status() == StatusCode.OK)
                concat(res)
            })
        val rx = rx1.expect("thread panicked")
        val rx2 = rx.then({ TokioTimer().sleep(Duration.fromMillis(200uL)) })
        rt.blockOn(join(res, rx2).map({ r -> r.first })).unwrap()
    }

    @kotlin.test.Test
    public fun http1ConnCoercesHttp2StreamingRequest() {
        timeout(Duration.fromSecs(5uL), run {
            val (clientIo1, serverIo1) = duplex(1024)
            val svc1 =
                serviceFn(closure1@{ req1: Request<Incoming> -> run {
                    check(req1.method() == Method.POST)
                    check(req1.version() == Version.HTTP_11)
                    val chunked = req1.headers().get("transfer-encoding")
                    val body1 = when (val tryResult = concat(req1)) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return@closure1 Result.Err(tryResult.errValue()) }
                    check(body1 == "hello world")
                    check(chunked!! == "chunked")
                    Result.Ok<Any?, io.github.kotlinmania.hyper.error.Error>(Response.new(Full.new(body1)))
                } })
            val server1 = io.github.kotlinmania.tokio.spawn(io.github.kotlinmania.hyper.server.conn.http1.Builder.new().serveConnection(TokioIo.new(serverIo1), svc1))
            var (client1, connection2) = Conn.http1.handshake(TokioIo.new(clientIo1)).unwrap()
            val connection3 = io.github.kotlinmania.tokio.spawn(connection2)
            val body1 = StreamBody.new(Iter(listOf(Result.Ok<Any?, Infallible>(Frame.Data(Bytes.fromStatic("hello".encodeToByteArray().map { it.toUByte() }))), Result.Ok(Frame.Data(Bytes.fromStatic(" world".encodeToByteArray().map { it.toUByte() }))))))
            check(body1.sizeHint().exact() == null)
            val req1 =
                Request
                    .post("/a")
                    .version(Version.HTTP_2)
                    .body(body1)
                    .unwrap()
            val response1 = client1.sendRequest(req1).unwrap()
            check(response1.status() == StatusCode.OK)
            check(concat(response1).unwrap() == "hello world")
            drop(client1)
            connection3.unwrap().unwrap()
            server1.unwrap().unwrap()
        }).expect("coerced request body should reach the server")
    }

    @kotlin.test.Test
    public fun pipeline() {
        val (server, addr) = setupStdTestServer()
        val rt = io.github.kotlinmania.hyper.support.runtime()
        val (tx1, rx1) = channel()
        io.github.kotlinmania.rustlang.std.thread.functions.spawn({
            var sock = server.accept().unwrap().first
            sock.setReadTimeout(Duration.fromSecs(5uL)).unwrap()
            sock.setWriteTimeout(Duration.fromSecs(5uL)).unwrap()
            val buf = MutableList(4096) { 0 }
            sock.read(buf).expect("read 1")
            sock.writeAll("HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n".encodeToByteArray()).unwrap()
            tx1.send(Result.Ok<Any?, Unit>(Unit))
        })
        val tcp = rt.blockOn(tcpConnect(addr)).unwrap()
        var (client, conn) = rt.blockOn(Conn.http1.handshake(tcp)).unwrap()
        rt.spawn(conn.mapErr({ e -> error("conn error: $e") }).map({ Unit }))
        val req =
            Request
                .builder()
                .uri("/a")
                .body(Empty.new())
                .unwrap()
        val res1 =
            client.sendRequest(req).andThen({ res ->
                check(res.status() == StatusCode.OK)
                concat(res)
            })
        // pipelined request will hit NotReady, and thus should return an Error.Cancel
        val req1 =
            Request
                .builder()
                .uri("/b")
                .body(Empty.new())
                .unwrap()
        val res2 =
            client.sendRequest(req1).map({ result ->
                val err = result.expectErr("res2")
                check(err.isCanceled()) { "err not canceled, $err" }
                Result.Ok<Any?, Unit>(Unit)
            })
        val rx = rx1.expect("thread panicked")
        val rx2 = rx.then({ TokioTimer().sleep(Duration.fromMillis(200uL)) })
        rt.blockOn(join3(res1, res2, rx2).map({ r -> r.first })).unwrap()
    }

    @kotlin.test.Test
    public fun upgrade() {
        val (server, addr) = setupStdTestServer()
        val rt = io.github.kotlinmania.hyper.support.runtime()
        val (tx1, rx1) = channel()
        io.github.kotlinmania.rustlang.std.thread.functions.spawn({
            var sock = server.accept().unwrap().first
            sock.setReadTimeout(Duration.fromSecs(5uL)).unwrap()
            sock.setWriteTimeout(Duration.fromSecs(5uL)).unwrap()
            val buf = MutableList(4096) { 0 }
            sock.read(buf).expect("read 1")
            sock.writeAll("HTTP/1.1 101 Switching Protocols\r\nUpgrade: foobar\r\n\r\nfoobar=ready".encodeToByteArray()).unwrap()
            tx1.send(Unit)
            val n = sock.read(buf).expect("read 2")
            check(buf[0 until n] == "foo=bar".encodeToByteArray())
            sock.writeAll("bar=foo".encodeToByteArray()).expect("write 2")
        })
        val tcp = rt.blockOn(tcpConnect(addr)).unwrap()
        val io = DebugStream(tcp = tcp, shutdownCalled = false)
        var (client, conn) = rt.blockOn(Conn.http1.handshake(io)).unwrap()
        run {
            val untilUpgrade = pollFn({ ctx -> conn.pollWithoutShutdown(ctx) })
            val req =
                Request
                    .builder()
                    .uri("/a")
                    .body(Empty.new())
                    .unwrap()
            val res =
                client.sendRequest(req).andThen({ res ->
                    check(res.status() == StatusCode.SWITCHING_PROTOCOLS)
                    check(res.headers()["Upgrade"] == "foobar")
                    concat(res)
                })
            val rx = rx1.expect("thread panicked")
            val rx2 = rx.then({ TokioTimer().sleep(Duration.fromMillis(200uL)) })
            rt.blockOn(join3(untilUpgrade, res, rx2).map({ r -> r.first })).unwrap()
            // should not be ready now
            rt
                .blockOn(
                    pollFn({ ctx ->
                        check(client.pollReady(ctx).isPending())
                        Poll.Ready(Result.Ok<Any?, Unit>(Unit))
                    }),
                )
                .unwrap()
        }
        val parts = conn.intoParts()
        val io1 = parts.io
        val buf = parts.readBuf
        check(buf == "foobar=ready".encodeToByteArray())
        check(!io1.shutdownCalled) { "upgrade shouldn't shutdown AsyncWrite" }
        rt
            .blockOn(
                pollFn({ ctx ->
                    val ready = client.pollReady(ctx)
                    check(when {
                        ready is Poll.Ready && ready.value is Result.Err -> true
                        else -> false
                    })
                    ready
                }),
            )
            .unwrapErr()
        val io2 = io1.tcp.inner()
        val vec = Vec.new()
        rt.blockOn(io2.writeAll("foo=bar".encodeToByteArray())).unwrap()
        rt.blockOn(io2.readToEnd(vec)).unwrap()
        check(vec == "bar=foo".encodeToByteArray())
    }

    @kotlin.test.Test
    public fun connectMethod() {
        val (server, addr) = setupStdTestServer()
        val rt = io.github.kotlinmania.hyper.support.runtime()
        val (tx1, rx1) = channel()
        io.github.kotlinmania.rustlang.std.thread.functions.spawn({
            var sock = server.accept().unwrap().first
            sock.setReadTimeout(Duration.fromSecs(5uL)).unwrap()
            sock.setWriteTimeout(Duration.fromSecs(5uL)).unwrap()
            val buf = MutableList(4096) { 0 }
            sock.read(buf).expect("read 1")
            sock.writeAll("HTTP/1.1 200 OK\r\n\r\nfoobar=ready".encodeToByteArray()).unwrap()
            tx1.send(Result.Ok<Any?, Unit>(Unit))
            val n = sock.read(buf).expect("read 2")
            check(buf[0 until n] == "foo=bar".encodeToByteArray())
            sock.writeAll("bar=foo".encodeToByteArray()).expect("write 2")
        })
        val tcp = rt.blockOn(tcpConnect(addr)).unwrap()
        val io = DebugStream(tcp = tcp, shutdownCalled = false)
        var (client, conn) = rt.blockOn(Conn.http1.handshake(io)).unwrap()
        run {
            val untilTunneled = pollFn({ ctx -> conn.pollWithoutShutdown(ctx) })
            val req =
                Request
                    .builder()
                    .method("CONNECT")
                    .uri(addr.toString())
                    .body(Empty.new())
                    .unwrap()
            val res =
                client.sendRequest(req).andThen({ res ->
                    check(res.status() == StatusCode.OK)
                    concat(res)
                }).mapOk({ body ->
                    check(body.asRef() == "".encodeToByteArray())
                })
            val rx = rx1.expect("thread panicked")
            val rx2 = rx.then({ TokioTimer().sleep(Duration.fromMillis(200uL)) })
            rt.blockOn(join3(untilTunneled, res, rx2).map({ r -> r.first })).unwrap()
            // should not be ready now
            rt
                .blockOn(
                    pollFn({ ctx ->
                        check(client.pollReady(ctx).isPending())
                        Poll.Ready(Result.Ok<Any?, Unit>(Unit))
                    }),
                )
                .unwrap()
        }
        val parts = conn.intoParts()
        val io1 = parts.io
        val buf = parts.readBuf
        check(buf == "foobar=ready".encodeToByteArray())
        check(!io1.shutdownCalled) { "tunnel shouldn't shutdown AsyncWrite" }
        rt
            .blockOn(
                pollFn({ ctx ->
                    val ready = client.pollReady(ctx)
                    check(when {
                        ready is Poll.Ready && ready.value is Result.Err -> true
                        else -> false
                    })
                    ready
                }),
            )
            .unwrapErr()
        val io2 = io1.tcp.inner()
        val vec = Vec.new()
        rt.blockOn(io2.writeAll("foo=bar".encodeToByteArray())).unwrap()
        rt.blockOn(io2.readToEnd(vec)).unwrap()
        check(vec == "bar=foo".encodeToByteArray())
    }

    @kotlin.test.Test
    public fun client100ThenHttp09() {
        val (server, addr) = setupStdTestServer()
        io.github.kotlinmania.rustlang.std.thread.functions.spawn({
            var sock = server.accept().unwrap().first
            sock.setReadTimeout(Duration.fromSecs(5uL)).unwrap()
            sock.setWriteTimeout(Duration.fromSecs(5uL)).unwrap()
            val buf = MutableList(4096) { 0 }
            sock.read(buf).expect("read 1")
            sock.writeAll("HTTP/1.1 100 Continue\r\nContent-Type: text/plain\r\nServer: BaseHTTP/0.6 Python/3.12.5\r\nDate: Mon, 16 Dec 2024 03:08:27 GMT\r\n".encodeToByteArray()).unwrap()
            // That it's separate writes is important to this test
            sleep(Duration.fromMillis(50uL))
            sock.writeAll("\r\n".encodeToByteArray()).expect("write 2")
            sleep(Duration.fromMillis(50uL))
            sock.writeAll("This is a sample text/plain document, without final headers.\n\n".encodeToByteArray()).expect("write 3")
        })
        val tcp = tcpConnect(addr).unwrap()
        var (client, conn) = Conn.http1.Builder.new().http09Responses(true).handshake(tcp).unwrap()
        io.github.kotlinmania.tokio.spawn(run {})
        val req =
            Request
                .builder()
                .uri("/a")
                .body(Empty.new())
                .unwrap()
        client.sendRequest(req).expect("send_request")
    }

    @kotlin.test.Test
    public fun clientMaxHeaderSizeExceeded() {
        val (server, addr) = setupStdTestServer()
        io.github.kotlinmania.rustlang.std.thread.functions.spawn({
            var sock = server.accept().unwrap().first
            val buf = MutableList(1024) { 0 }
            sock.read(buf).unwrap()
            sock.writeAll("HTTP/1.1 200 OK\r\nX-Long: ".encodeToByteArray()).unwrap()
            sock.writeAll(UByteArray(1000) { 97u.toUByte() }).unwrap()
            sock.writeAll("\r\n\r\n".encodeToByteArray()).unwrap()
        })
        val tcp = tcpConnect(addr).unwrap()
        var (client, conn) = Conn.http1.Builder.new().maxHeaderSize(512).handshake(tcp).unwrap()
        io.github.kotlinmania.tokio.spawn(run {})
        val req =
            Request
                .builder()
                .uri("/a")
                .body(Empty.new())
                .unwrap()
        val err = client.sendRequest(req).unwrapErr()
        check(err.isParseTooLarge())
    }

    @kotlin.test.Test
    public fun clientMaxHeaderSizeAccepted() {
        val (server, addr) = setupStdTestServer()
        io.github.kotlinmania.rustlang.std.thread.functions.spawn({
            var sock = server.accept().unwrap().first
            val buf = MutableList(1024) { 0 }
            sock.read(buf).unwrap()
            sock.writeAll("HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n".encodeToByteArray()).unwrap()
        })
        val tcp = tcpConnect(addr).unwrap()
        var (client, conn) = Conn.http1.Builder.new().maxHeaderSize(512).handshake(tcp).unwrap()
        io.github.kotlinmania.tokio.spawn(run {})
        val req =
            Request
                .builder()
                .uri("/a")
                .body(Empty.new())
                .unwrap()
        val res = client.sendRequest(req).expect("send_request")
        check(res.status() == StatusCode.OK)
    }

    @kotlin.test.Test
    public fun clientOnInformationalExt() {
        val (server, addr) = setupStdTestServer()
        io.github.kotlinmania.rustlang.std.thread.functions.spawn({
            var sock = server.accept().unwrap().first
            sock.setReadTimeout(Duration.fromSecs(5uL)).unwrap()
            sock.setWriteTimeout(Duration.fromSecs(5uL)).unwrap()
            val buf = MutableList(4096) { 0 }
            sock.read(buf).expect("read 1")
            sock.writeAll("HTTP/1.1 100 Continue\r\n\r\n".encodeToByteArray()).unwrap()
            sock.writeAll("HTTP/1.1 200 OK\r\ncontent-length: 0\r\n\r\n".encodeToByteArray()).unwrap()
        })
        val tcp = tcpConnect(addr).unwrap()
        var (client, conn) = Conn.http1.handshake(tcp).unwrap()
        io.github.kotlinmania.tokio.spawn(run {})
        var req =
            Request
                .builder()
                .uri("/a")
                .body(Empty.new())
                .unwrap()
        val cnt = AtomicUsize.new(0)
        val cnt2 = cnt.clone()
        onInformational(req, { res ->
            check(res.status() == 100)
            cnt2.fetchAdd(1, Ordering.Relaxed)
        })
        client.sendRequest(req).expect("send_request")
        check(1 == cnt.load(Ordering.Relaxed))
    }

    @kotlin.test.Test
    public fun testTrySendRequest() {
        val (doneTx, doneRx) = io.github.kotlinmania.tokio.sync.oneshot.channel<Unit>()
        val (ioSrv, ioCli) =
            io
                .github.kotlinmania.tokiotest.io.Builder.new()
                .write("GET / HTTP/1.1\r\n\r\n".encodeToByteArray().map { it.toUByte() })
                .read("HTTP/1.1 200 OK\r\ncontent-length: 0\r\n\r\n".encodeToByteArray())
                .buildWithHandle()
        io.github.kotlinmania.tokio.spawn(run {})
        // make polling fair by putting both in spawns
        io
            .github.kotlinmania.tokio.spawn(run {
                val io = TokioIo.new(ioSrv)
                var (client, conn) = Conn.http1.Builder.new().handshake<Empty<Bytes>>(io).expect("http handshake")
                // get the conn ready
                check(pollFn({ cx -> Poll.Ready(Pin.new(conn).poll(cx)) }).isPending())
                check(client.isReady())
                // use the connection once
                val fut1 = Pin(client.sendRequest(io.github.kotlinmania.http.request.Request.new(Empty.new())))
                pollFn(closure2@{ cx -> while (true) {
                    when (val matchVal = fut1.asMut().poll(cx)) {
                        is Poll.Ready -> {
                            val (res) = matchVal
                            return@closure2 Poll.Ready(res)
                        }
                        else -> {}
                    }
                    return@closure2 when (Pin.new(conn).poll(cx)) {
                        is Poll.Ready -> error("ruh roh")
                        Poll.Pending -> Poll.Pending
                    }
                } }).expect("resp 1")
                check(client.isReady())
                // simulate the server dropping the conn
                doneTx.send(Unit)
                // let the server task die
                yieldNow()
                val fut2 = Pin(client.trySendRequest(io.github.kotlinmania.http.request.Request.new(Empty.new())))
                val poll1 = pollFn({ cx -> Poll.Ready(fut2.asMut().poll(cx)) })
                check(poll1.isPending()) { "not already known to error" }
                var connOpt = conn
                // wasn't a known error, req is in queue, and now the next poll, the
                // conn will be noticed as errored
                var err =
                    pollFn(closure3@{ cx ->
                        while (true) {
                            when (val matchVal = fut2.asMut().poll(cx)) {
                                is Poll.Ready -> {
                                    val (res) = matchVal
                                    return@closure3 Poll.Ready(res)
                                }
                                else -> {}
                            }
                            if (connOpt != null) {
                                val conn1 = connOpt!!
                                when (Pin.new(conn1).poll(cx)) {
                                    is Poll.Ready -> {
                                        connOpt = null
                                    }
                                    // ok
                                    Poll.Pending -> {
                                        return@closure3 Poll.Pending
                                    }
                                }
                            }
                        }
                    }).expectErr("resp 2")
                check(err.takeMessage() != null) { "request was returned" }
            })
            .unwrap()
    }

    @kotlin.test.Test
    public fun http2ShutdownDrainsQueuedRequestBeforeResolving() {
        Http2ShutdownDrainsQueuedRequestBeforeResolvingScope.run()
    }

    @kotlin.test.Test
    public fun http2DetectConnEof() {
        val (listener, addr) = setupTkTestServer()
        var (shdnTx, shdnRx) = io.github.kotlinmania.tokio.sync.watch.channel(false)
        spawn(run {
            while (true) {
                select(res, listener, accept, stream, res, unwrap, stream, TokioIo, new, stream, service, serviceFn, Request, hyper, body, Incoming, future, ok, hyper, Error, Response, new, Empty, Bytes, new, shdnRx, shdnRx, clone, tokio, task, spawn, conn, http2, Builder, new, TokioExecutor, serveConnection, stream, service, tokio, select, res, conn, res, unwrap, shdnRx, changed, Pin, new, conn, gracefulShutdown, conn, unwrap, shdnRx, changed)
            }
        })
        val io = tcpConnect(addr).expect("tcp connect")
        var (client, conn) = Conn.http2.Builder.new(TokioExecutor()).handshake(io).expect("http handshake")
        spawn(run {
            conn.expect("client conn")
        })
        // Sanity check that client is ready
        Future.pollFn({ ctx -> client.pollReady(ctx) }).expect("client poll ready sanity")
        val req =
            Request
                .builder()
                .uri(RustAllocString.from("http://$addr/"))
                .body(Empty.new())
                .expect("request builder")
        client.sendRequest(req).expect("req1 send")
        // Sanity check that client is STILL ready
        Future.pollFn({ ctx -> client.pollReady(ctx) }).expect("client poll ready after")
        // Trigger the server shutdown...
        shdnTx.send(true)
        // Allow time for graceful shutdown roundtrips...
        TokioTimer().sleep(Duration.fromMillis(100uL))
        // After graceful shutdown roundtrips, the client should be closed...
        Future.pollFn({ ctx -> client.pollReady(ctx) }).expectErr("client should be closed")
    }

    @kotlin.test.Test
    public fun http2ConnectDetectClose() {
        val (clientIo, serverIo, addr) = setupDuplexTestServer()
        val (tx, rxx) = channel<Unit>()
        spawn(run {
            val stream = TokioIo.new(serverIo)
            val service =
                serviceFn({ req: Request<Incoming> ->
                    spawn(run {
                        val io = TokioIo.new(on(req).unwrap())
                        io.writeAll("hello\n".encodeToByteArray()).unwrap()
                    })
                    Future.ok<io.github.kotlinmania.hyper.error.Error>(Response.new(Empty.new()))
                })
            spawn(run {
                io.github.kotlinmania.hyper.server.Builder.new(TokioExecutor()).serveConnection(stream, service)
                tx.send(Unit).unwrap()
            })
        })
        val io = TokioIo.new(clientIo)
        var (client, conn1) = Conn.http2.Builder.new(TokioExecutor()).handshake(io).expect("http handshake")
        spawn(run {
            conn1.expect("client conn")
        })
        // Sanity check that client is ready
        Future.pollFn({ ctx -> client.pollReady(ctx) }).expect("client poll ready sanity")
        val requests = 2
        val clients = Vec.from(listOf(client.clone(), client))
        val (tx1, rx) = channel<Unit>()
        val (tx2, rx2) = channel<Unit>()
        val rxs = Vec.from(listOf(rx, rx2))
        for (i in 0 until requests) {
            val client1 = clients.pop()!!
            rxs.pop()!!
            val req =
                Request
                    .builder()
                    .method(Method.CONNECT)
                    .uri(RustAllocString.from("$addr"))
                    .body(Empty.new())
                    .expect("request builder")
            val resp = client1.sendRequest(req).expect("req1 send")
            check(resp.status() == 200)
            val upgrade = on(resp).unwrap()
            spawn(run {
                drop(upgrade)
            })
        }
        drop(tx1)
        drop(tx2)
        timeout(Duration.fromSecs(1uL), rxx).expect("drop with 1s").expect("tx dropped without sending")
    }

    @kotlin.test.Test
    public fun http2KeepAliveDetectsUnresponsiveServer() {
        val (clientIo, serverIo, _) = setupDuplexTestServer()
        // spawn a server that reads but doesn't write
        io.github.kotlinmania.tokio.spawn(run {
            val sock = serverIo
            val buf = UByteArray(1024) { 0u.toUByte() }
            while (true) {
                val n = sock.read(buf).expect("server read")
                if (n == 0) {
                    // server closed, lets go!
                    break
                }
            }
        })
        val io = TokioIo.new(clientIo)
        val (client, conn) =
            Conn
                .http2.Builder.new(TokioExecutor())
                .timer(TokioTimer())
                .keepAliveInterval(Duration.fromSecs(1uL))
                .keepAliveTimeout(Duration.fromSecs(1uL))
                .keepAliveWhileIdle(true)
                .handshake<Incoming>(io).expect("http handshake")
        conn.expectErr("conn should time out")
    }

    @kotlin.test.Test
    public fun http2KeepAliveNotWhileIdle() {
        // This tests that not setting `http2KeepAliveWhileIdle(true)`
        // will use the default behavior which will NOT detect the server
        // is unresponsive while no streams are active.
        val (clientIo, serverIo, _) = setupDuplexTestServer()
        // spawn a server that reads but doesn't write
        io.github.kotlinmania.tokio.spawn(run {
            drainTilEof(serverIo).expect("server read")
        })
        val io = TokioIo.new(clientIo)
        var (client, conn) =
            Conn
                .http2.Builder.new(TokioExecutor())
                .timer(TokioTimer())
                .keepAliveInterval(Duration.fromSecs(1uL))
                .keepAliveTimeout(Duration.fromSecs(1uL))
                .handshake<Incoming>(io).expect("http handshake")
        io.github.kotlinmania.tokio.spawn(run {
            conn.expect("client conn shouldn't error")
        })
        // sleep longer than keepalive would trigger
        TokioTimer().sleep(Duration.fromSecs(4uL))
        Future.pollFn({ ctx -> client.pollReady(ctx) }).expect("client should be open")
    }

    @kotlin.test.Test
    public fun http2KeepAliveClosesOpenStreams() {
        val (clientIo, serverIo, addr) = setupDuplexTestServer()
        // spawn a server that reads but doesn't write
        io.github.kotlinmania.tokio.spawn(run {
            drainTilEof(serverIo).expect("server read")
        })
        val io = TokioIo.new(clientIo)
        var (client, conn) =
            Conn
                .http2.Builder.new(TokioExecutor())
                .timer(TokioTimer())
                .keepAliveInterval(Duration.fromSecs(1uL))
                .keepAliveTimeout(Duration.fromSecs(1uL))
                .handshake(io).expect("http handshake")
        io.github.kotlinmania.tokio.spawn(run {
            val err = conn.expectErr("client conn should timeout")
            check(err.isTimeout())
        })
        val req = io.github.kotlinmania.http.request.Request.new(Empty.new())
        val err1 = client.sendRequest(req).expectErr("request should timeout")
        check(err1.isTimeout())
        val err2 = Future.pollFn({ ctx -> client.pollReady(ctx) }).expectErr("client should be closed")
        check(err2.isClosed()) { "poll_ready error should be closed: $err2" }
    }

    @kotlin.test.Test
    public fun http2KeepAliveWithResponsiveServer() {
        val (clientIo, serverIo, addr) = setupDuplexTestServer()
        // Spawn an HTTP2 server that reads the whole body and responds
        io.github.kotlinmania.tokio.spawn(run {
            val sock = TokioIo.new(serverIo)
            io.github.kotlinmania.hyper.server.conn.http2.Builder.new(TokioExecutor()).timer(TokioTimer()).serveConnection(sock, serviceFn({ req -> run {
                io.github.kotlinmania.tokio.spawn(run {
                    concat(req.intoBody()).expect("server req body aggregate")
                })
                Result.Ok<Any?, io.github.kotlinmania.hyper.error.Error>(io.github.kotlinmania.http.response.Response.new(Empty.new()))
            } })).expect("serve_connection")
        })
        val io = TokioIo.new(clientIo)
        var (client, conn) =
            Conn
                .http2.Builder.new(TokioExecutor())
                .timer(TokioTimer())
                .keepAliveInterval(Duration.fromSecs(1uL))
                .keepAliveTimeout(Duration.fromSecs(1uL))
                .handshake(io).expect("http handshake")
        io.github.kotlinmania.tokio.spawn(run {
            conn.expect("client conn shouldn't error")
        })
        // Use a channel to keep request stream open
        val (tx, recv) = io.github.kotlinmania.futureschannel.mpsc.channel<Result<Frame<Bytes>, Error>>(0)
        val req = io.github.kotlinmania.http.request.Request.new(StreamBody.new(recv))
        client.sendRequest(req).expect("send_request")
        // sleep longer than keepalive would trigger
        TokioTimer().sleep(Duration.fromSecs(4uL))
        Future.pollFn({ ctx -> client.pollReady(ctx) }).expect("client should be open")
    }

    @kotlin.test.Test
    public fun http2RespondsBeforeConsumingRequestBodyNoTrailers() {
        tryInit()
        val (listener, addr) = setupTkTestServer()
        // Spawn an HTTP2 server that responds before reading the whole request body.
        // It's normal case to decline the request due to headers or size of the body.
        io.github.kotlinmania.tokio.spawn(run {
            val sock = TokioIo.new(listener.accept().unwrap().first)
            io.github.kotlinmania.hyper.server.conn.http2.Builder.new(TokioExecutor()).timer(TokioTimer()).serveConnection(sock, serviceFn({ req -> Result.Ok<Any?, io.github.kotlinmania.hyper.error.Error>(Response.new(Full.new(Bytes.from("No bread for you!")))) })).expect("serve_connection")
        })
        val io = tcpConnect(addr).expect("tcp connect")
        var (client, conn) = Conn.http2.Builder.new(TokioExecutor()).timer(TokioTimer()).handshake(io).expect("http handshake")
        io.github.kotlinmania.tokio.spawn(run {
            conn.expect("client conn shouldn't error")
        })
        // Use a channel to keep request stream open
        val (tx, recv) = io.github.kotlinmania.futureschannel.mpsc.channel<Result<Frame<Bytes>, Error>>(0)
        val req = Request.post("/a").body(StreamBody.new(recv)).unwrap()
        val resp = client.sendRequest(req).expect("send_request")
        check(resp.status().isSuccess())
        val (body, trailers) = concatWithTrailers(resp.intoBody()).unwrap()
        check(body.asRef() == "No bread for you!".encodeToByteArray())
        check(trailers == null)
    }

    @kotlin.test.Test
    public fun http2RespondsBeforeConsumingRequestBodyWithTrailers() {
        Http2RespondsBeforeConsumingRequestBodyWithTrailersScope.run()
    }

    @kotlin.test.Test
    public fun h2ResponseBodyResetWithoutEndStream() {
        timeout(Duration.fromSecs(5uL), for (contentLength1 in listOf(null, "10", "3")) {
            val (clientIo1, serverIo1) = duplex(4096)
            val (resetTx1, resetRx1) = channel()
            val server1 =
                io.github.kotlinmania.tokio.spawn(run {
                    val h21 = handshake(serverIo1).unwrap()
                    var (request2, respond1) = h21.accept().unwrap().unwrap()
                    var response1 = Response.builder()
                    if (contentLength1 != null) {
                        val length1 = contentLength1
                        response1 = response1.header("content-length", length1)
                    }
                    val stream1 = respond1.sendResponse(response1.body(Unit).unwrap(), false).unwrap()
                    stream1.sendData(Bytes.fromStatic("abc".encodeToByteArray().map { it.toUByte() }), false).unwrap()
                    val reset1 =
                        run {
                            resetRx1.unwrap()
                            stream1.sendReset(Reason.NO_ERROR)
                        }
                    val (_, result1) = Future.join(reset1, pollFn({ cx -> h21.pollClosed(cx) }))
                    result1.unwrap()
                })
            var (client1, connection2) = Conn.http2.Builder.new(TokioExecutor()).handshake(TokioIo.new(clientIo1)).unwrap()
            val connection3 = io.github.kotlinmania.tokio.spawn(connection2)
            val request3 = Request.get("https://localhost/").body(Empty.new()).unwrap()
            val body1 = client1.sendRequest(request3).unwrap().intoBody()
            check(body1
                .frame()
                .unwrap()
                .unwrap()
                .intoData()
                .unwrap() == "abc")
            resetTx1.send(Unit).unwrap()
            val err3 =
                run {
                    val matchVal1 = body1.collect()
                    when (matchVal1) { is Result.Ok<*, *> -> {
                        error("reset ended the response body cleanly with Content-Length $contentLength1")
                    }; is Result.Err<*, *> -> {
                        val err2 = matchVal1.errValue()
                        err2
                    } }
                }
            val source1 = err3.source().unwrap()
            check(source1.downcastRef<io.github.kotlinmania.h2.codec.Error>().unwrap().reason() == Reason.NO_ERROR)
            drop(client1)
            connection3.unwrap().unwrap()
            server1.unwrap()
        }).expect("response body reset test timed out")
    }

    @kotlin.test.Test
    public fun http2HeadResponseSizeHint() {
        (timeout(Duration.fromSecs(5uL), for ((method1, endStream1, trailers1, contentLength1) in listOf(
            listOf(Method.HEAD, true, false, "5"),
            listOf(Method.HEAD, false, false, "5"),
            listOf(Method.HEAD, false, true, "5"),
            listOf(Method.HEAD, false, false, null),
            listOf(Method.GET, false, false, "5"),
        )) {
            val (clientIo1, serverIo1) = duplex(4096)
            val (finishTx1, finishRx1) = channel()
            val expectedBody1 =
                if (method1 == Method.HEAD) {
                    Bytes.new()
                } else {
                    Bytes.fromStatic("hello".encodeToByteArray().map { it.toUByte() })
                }
            val responseBody1 = expectedBody1.clone()
            val expectedMethod1 = method1.clone()
            val server1 =
                io.github.kotlinmania.tokio.spawn(run {
                    val h21 = handshake(serverIo1).unwrap()
                    var (req1, respond1) = h21.accept().unwrap().unwrap()
                    check(req1.method() == expectedMethod1)
                    drop(req1)
                    var response2 = Response.builder()
                    if (contentLength1 != null) {
                        val value1 = contentLength1
                        response2 = response2.header("content-length", value1)
                    }
                    val stream1 = respond1.sendResponse(response2.body(Unit).unwrap(), endStream1).unwrap()
                    val finish1 =
                        run {
                            finishRx1.unwrap()
                            if (!endStream1) {
                                if (trailers1) {
                                    val headers1 = io.github.kotlinmania.hyper.HeaderMap.new()
                                    headers1.insert("x-finished", "yes".parse().unwrap())
                                    stream1.sendTrailers(headers1).unwrap()
                                } else {
                                    stream1.sendData(responseBody1, true).unwrap()
                                }
                            }
                        }
                    val (_, result1) = Future.join(finish1, pollFn({ cx -> h21.pollClosed(cx) }))
                    result1.unwrap()
                })
            var (client1, connection2) = Conn.http2.Builder.new(TokioExecutor()).handshake(TokioIo.new(clientIo1)).unwrap()
            val connection3 = io.github.kotlinmania.tokio.spawn(connection2)
            val request1 =
                Request
                    .builder()
                    .method(method1)
                    .uri("https://localhost/")
                    .body(Empty.new())
                    .unwrap()
            val response3 = client1.sendRequest(request1).unwrap()
            check(response3.status() == StatusCode.OK)
            check(response3.headers().get("content-length")?.let({ v -> v.toStr().unwrap() }) == contentLength1)
            val body1 = response3.intoBody()
            check(body1.sizeHint().exact() == expectedBody1.len().toULong())
            check(body1.isEndStream() == endStream1)
            finishTx1.send(Unit).unwrap()
            val collected1 = (body1).collect().unwrap()
            if (trailers1) {
                check(collected1.trailers().unwrap()["x-finished"] == "yes")
            } else {
                check(collected1.trailers() == null)
            }
            check(collected1.toBytes() == expectedBody1)
            check(body1.sizeHint().exact() == 0)
            check(body1.isEndStream())
            drop(body1)
            drop(client1)
            connection3.unwrap().unwrap()
            server1.unwrap()
        }) ?: error("response bodies should complete"))
    }

    @kotlin.test.Test
    public fun h2Connect() {
        val (clientIo, serverIo, _) = setupDuplexTestServer()
        // Spawn an HTTP2 server that asks for bread and responds with baguette.
        io.github.kotlinmania.tokio.spawn(run {
            val sock = serverIo
            val h2 = handshake(sock).unwrap()
            var (req, respond) = h2.accept().unwrap().unwrap()
            io.github.kotlinmania.tokio.spawn(run {
                pollFn({ cx -> h2.pollClosed(cx) }).unwrap()
            })
            check(req.method() == Method.CONNECT)
            val body = req.intoBody()
            val sendStream = respond.sendResponse(Response.new(Unit), false).unwrap()
            sendStream.sendData("Bread?", true).unwrap()
            val bytes = body.data().unwrap().unwrap()
            check(bytes == "Baguette!".encodeToByteArray())
            body.flowControl().releaseCapacity(bytes.len())
            check(body.data() == null)
        })
        val io = TokioIo.new(clientIo)
        var (client, conn) = Conn.http2.Builder.new(TokioExecutor()).handshake(io).expect("http handshake")
        io.github.kotlinmania.tokio.spawn(run {
            conn.expect("client conn shouldn't error")
        })
        val req1 = Request.connect("localhost").body(Empty.new()).unwrap()
        val res = client.sendRequest(req1).expect("send_request")
        check(res.status() == StatusCode.OK)
        val upgraded = TokioIo.new(on(res).unwrap())
        val vec = Vec.new()
        upgraded.readToEnd(vec).unwrap()
        check(s(vec) == "Bread?")
        upgraded.writeAll("Baguette!".encodeToByteArray()).unwrap()
        upgraded.shutdown().unwrap()
    }

    @kotlin.test.Test
    public fun h2PendingOpenFailsWithConnectionErrorOnClose() {
        // A request parked waiting for a stream slot (the server only
        // allows one concurrent stream and the first is still open) must
        // fail with a connection error when the peer goes away, not with
        // a misleading DispatchGone user error.
        val (clientIo, serverIo, _) = setupDuplexTestServer()
        io.github.kotlinmania.tokio.spawn(run {
            val sock = serverIo
            val h2 = io.github.kotlinmania.h2.server.Builder.new().maxConcurrentStreams(1u).handshake<Bytes>(sock).unwrap()
            // Accept the first request and hold its stream open, so the
            // second request parks waiting for a stream slot.
            val (req, respond) = h2.accept().unwrap().unwrap()
            io.github.kotlinmania.tokio.time.sleep(Duration.fromMillis(200uL))
            // Close the connection while the second request is parked.
            drop(respond)
            drop(h2)
        })
        val io = TokioIo.new(clientIo)
        var (client, conn) = Conn.http2.Builder.new(TokioExecutor()).handshake(io).expect("http handshake")
        io.github.kotlinmania.tokio.spawn(run {})
        val client2 = client.clone()
        val req1 =
            Request
                .builder()
                .uri("http://localhost/")
                .body(Empty.new())
                .unwrap()
        io.github.kotlinmania.tokio.spawn(client.sendRequest(req1))
        val req2 =
            Request
                .builder()
                .uri("http://localhost/")
                .body(Empty.new())
                .unwrap()
        val res2 = io.github.kotlinmania.tokio.spawn(client2.sendRequest(req2))
        // The first request stays open on the server, the second parks.
        // Both fail once the connection closes; the parked one must not
        // come back as a user (DispatchGone) error.
        val err = res2.unwrap().expectErr("parked request must fail")
        check(!err.isUser()) { "parked request failed with a user error instead of a connection error: $err" }
        check(err.isCanceled()) { "parked request should fail as canceled when the connection closes: $err" }
    }

    @kotlin.test.Test
    public fun h2ConnectRejected() {
        val (clientIo, serverIo, _) = setupDuplexTestServer()
        val (doneTx, doneRx) = channel()
        io.github.kotlinmania.tokio.spawn(run {
            val sock = serverIo
            val h2 = handshake(sock).unwrap()
            var (req, respond) = h2.accept().unwrap().unwrap()
            io.github.kotlinmania.tokio.spawn(run {
                pollFn({ cx -> h2.pollClosed(cx) }).unwrap()
            })
            check(req.method() == Method.CONNECT)
            val res =
                Response
                    .builder()
                    .status(400)
                    .body(Unit)
                    .unwrap()
            val sendStream = respond.sendResponse(res, false).unwrap()
            sendStream.sendData("No bread for you!", true).unwrap()
            doneRx.unwrap()
        })
        val io = TokioIo.new(clientIo)
        var (client, conn) = Conn.http2.Builder.new(TokioExecutor()).handshake<Empty<Bytes>>(io).expect("http handshake")
        io.github.kotlinmania.tokio.spawn(run {
            conn.expect("client conn shouldn't error")
        })
        val req1 = Request.connect("localhost").body(Empty.new()).unwrap()
        val res1 = client.sendRequest(req1).expect("send_request")
        check(res1.status() == StatusCode.BAD_REQUEST)
        check(res1.extensions().get<OnUpgrade>() == null)
        val body = RustAllocString.new()
        concat(res1
            .intoBody())
            .unwrap()
            .reader()
            .readToString(body)
            .unwrap()
        check(body == "No bread for you!")
        doneTx.send(Unit).unwrap()
    }

    @kotlin.test.Test
    public fun testBodyPanics() {
        val (clientIo, serverIo, _) = setupDuplexTestServer()
        // spawn a server that reads but doesn't write
        io.github.kotlinmania.tokio.spawn(run {
            val sock = serverIo
            drainTilEof(sock).expect("server read")
        })
        val io = TokioIo.new(clientIo)
        var (client, conn) = Conn.http1.Builder.new().handshake(io).expect("handshake")
        io.github.kotlinmania.tokio.spawn(run {
            conn.expect("client conn shouldn't error")
        })
        val req = Request.post("/a").body(BodyExt.mapFrame<Bytes>(Full.from("baguette"), { error("oopsie") })).unwrap()
        val error = client.sendRequest(req).unwrapErr()
        check(error.isUser())
    }

    // https://github.com/hyperium/hyper/issues/4085
    @kotlin.test.Test
    public fun http1HalfClosedPeerWithOpenRequestBodyDoesNotSpin() {
        val (listener, addr) = setupTkTestServer()
        val (headersSeenTx, headersSeenRx) = channel()
        io.github.kotlinmania.tokio.spawn(run {
            val sock = listener.accept().unwrap().first
            val buf = MutableList(1024) { 0 }
            val received = Vec.new()
            while (true) {
                val n = sock.read(buf).expect("server read request")
                check(n != 0)
                received.extendFromSlice(buf[0 until n])
                if (received.windows(4).any({ window -> window.contentEquals("\r\n\r\n".encodeToByteArray()) })) {
                    break
                }
            }
            headersSeenTx.send(Unit).unwrap()
            sock.shutdown().expect("server half-close write")
            io.github.kotlinmania.tokio.time.sleep(Duration.fromMillis(200uL))
        })
        val flushCount = AtomicUsize.new(0)
        val io = CountingStream(tcp = tcpConnect(addr).unwrap(), flushCount = flushCount.clone())
        var (client, conn) = Conn.http1.Builder.new().handshake<StreamBody<Receiver<Result<Frame<Bytes>, io.github.kotlinmania.rustlang.core.io.error.Error>>>>(io).expect("handshake")
        val connTask = io.github.kotlinmania.tokio.spawn(run {})
        val (tx, rx) = io.github.kotlinmania.futureschannel.mpsc.channel<Result<Frame<Bytes>, io.github.kotlinmania.rustlang.core.io.error.Error>>(0)
        val req = Request.post("/a").body(StreamBody.new(rx)).unwrap()
        val responseTask =
            io.github.kotlinmania.tokio.spawn(run {
                client.sendRequest(req)
            })
        headersSeenRx.unwrap()
        io.github.kotlinmania.tokio.time.sleep(Duration.fromMillis(100uL))
        val flushes = flushCount.load(Ordering.Relaxed)
        check(flushes < 100) { "client spun after peer half-close with open request body: poll_flush=$flushes" }
        responseTask.abort()
        connTask.abort()
    }

    // https://github.com/hyperium/hyper/issues/4040
    @kotlin.test.Test
    public fun h2PipeTaskCancelledOnResponseFutureDrop() {
        val (clientIo, serverIo, _) = setupDuplexTestServer()
        val (rstTx, rstRx) = channel<Boolean>()
        io.github.kotlinmania.tokio.spawn(run {
            val builder = io.github.kotlinmania.h2.server.Builder.new()
            builder.initialWindowSize(0u)
            val h2 = builder.handshake<Bytes>(serverIo).unwrap()
            val (req, respond) = h2.accept().unwrap().unwrap()
            io.github.kotlinmania.tokio.spawn(run {
                pollFn({ cx -> h2.pollClosed(cx) })
            })
            val body = req.intoBody()
            val gotRst =
                timeout(Duration.fromSecs(2uL), body.data()).mapOr(false, { frame -> when (frame) {
                    is Result.Err -> true
                    null -> true
                    else -> false
                } })
            rstTx.send(gotRst)
        })
        val io = TokioIo.new(clientIo)
        var (client, conn) = Conn.http2.Builder.new(TokioExecutor()).handshake(io).expect("http handshake")
        io.github.kotlinmania.tokio.spawn(run {})
        val req1 = Request.post("http://localhost/").body(Full.new(Bytes.from(Vec.fromElem(120u.toUByte(), 50, PrimitiveLayouts.U8)))).unwrap()
        val res = timeout(Duration.fromMillis(5uL), client.sendRequest(req1))
        check(res.isErr()) { "should timeout waiting for response" }
        val gotRst1 = rstRx.expect("server task should complete")
        check(gotRst1) { "server should receive RST_STREAM" }
    }

    // https://github.com/hyperium/hyper/issues/4003
    //
    // An idle `PipeToSendStream` must not reserve any connection-level flow
    // control capacity speculatively. If it does, a first stream that has
    // filled the connection window will pin the remaining byte(s), and no
    // second stream can make progress when talking to a peer that only emits
    // `WINDOW_UPDATE` after its receive window is fully exhausted.
    @kotlin.test.Test
    public fun h2IdleStreamDoesNotPinConnectionWindow() {
        // The HTTP/2 spec fixes the initial connection-level window at 65535
        // (RFC 9113 section 6.9.2), and it can only be increased via
        // WINDOW_UPDATE. Stream A therefore sends 65534 bytes to leave exactly
        // one byte of connection window for stream B.
        val STREAM_A_LEN: Int = 65534
        val (clientIo, serverIo, _) = setupDuplexTestServer()
        val (streamAFullTx, streamAFullRx) = channel<Unit>()
        val (streamBGotTx, streamBGotRx) = channel<Int>()
        // Raw h2 server that never calls `releaseCapacity`, so no
        // connection-level WINDOW_UPDATE is ever sent — mimicking peers that
        // only emit WINDOW_UPDATE after their receive window is fully
        // exhausted. The main server task accepts streams in a loop so the
        // h2 codec is driven continuously; each stream is dispatched to a
        // spawned handler that reads the body without ever releasing
        // capacity.
        //
        // The `streamADone` channel keeps stream A's server-side request
        // alive until the test is done. Dropping the recv side of stream A
        // would let h2 auto-release its in-flight recv capacity and emit a
        // WINDOW_UPDATE, which would hide the bug.
        val (streamADoneTx, streamADoneRx) = channel<Unit>()
        val streamAFullTx1 = Mutex.new(streamAFullTx)
        val streamBGotTx1 = Mutex.new(streamBGotTx)
        val streamADoneRx1 = Mutex.new(streamADoneRx)
        io.github.kotlinmania.tokio.spawn(run {
            val h2 = handshake(serverIo).unwrap()
            var seen = 0u
            while (true) {
                val matchVal = h2.accept()
                if (matchVal == null) break
                val result = matchVal
                var (req, respond) = result.unwrap()
                seen += 1u
                val which = seen
                val streamAFullTx2 = streamAFullTx1.clone()
                val streamBGotTx2 = streamBGotTx1.clone()
                val streamADoneRx2 = streamADoneRx1.clone()
                io.github.kotlinmania.tokio.spawn(run {
                    val body = req.intoBody()
                    if (which == 1u) {
                        // Stream A: drain the burst of body data without ever
                        // releasing recv capacity, then park on the done
                        // channel to hold on to the recv stream.
                        var received = 0
                        while (received < STREAM_A_LEN) {
                            val frame =
                                when (val matchVal1 = body.data()) {
                                    is Result.Ok -> {
                                        val f = matchVal1.okValue()
                                        f
                                    }
                                    else -> {
                                        return
                                    }
                                }
                            received += frame.len()
                            // Intentionally do NOT call releaseCapacity.
                        }
                        when (val matchVal2 = streamAFullTx2.lock().unwrap().take()) {
                            null -> {}
                            else -> {
                                val tx = matchVal2
                                tx.send(Unit)
                            }
                        }
                        // Keep the recv stream alive so that dropping it
                        // cannot auto-release connection-level recv capacity
                        // and emit a WINDOW_UPDATE mid-test.
                        val done = streamADoneRx2.lock().unwrap().take()
                        if (done != null) {}
                        // Keep `body` in scope until here.
                        drop(body)
                    } else {
                        // Stream B: record the first data frame and respond.
                        var received1 = 0
                        when (val matchVal3 = body.data()) {
                            is Ok -> {
                                val frame1 = matchVal3.okValue()
                                received1 += frame1.len()
                            }
                            else -> {}
                        }
                        when (val matchVal4 = streamBGotTx2.lock().unwrap().take()) {
                            null -> {}
                            else -> {
                                val tx1 = matchVal4
                                tx1.send(received1)
                            }
                        }
                        val send = respond.sendResponse(Response.new(Unit), false).unwrap()
                        send.sendData(Bytes.fromStatic("ok".encodeToByteArray().map { it.toUByte() }), true)
                    }
                })
            }
        })
        val io = TokioIo.new(clientIo)
        var (client, conn) = Conn.http2.Builder.new(TokioExecutor()).handshake<BoxBody<Bytes, Error>>(io).expect("http handshake")
        io.github.kotlinmania.tokio.spawn(run {})
        // Request A: streaming body that sends STREAM_A_LEN bytes and then
        // stays open, waiting for more data. This fills the advertised
        // connection-level window down to one byte remaining.
        var (txA, rxA) = io.github.kotlinmania.futureschannel.mpsc.channel<Result<Frame<Bytes>, Error>>(4)
        val bodyA: BoxBody<Bytes, Error> = BodyExt.boxed(StreamBody.new(rxA))
        val reqA = Request.post("http://localhost/a").body(bodyA).unwrap()
        val clientA = client.clone()
        val aHandle = io.github.kotlinmania.tokio.spawn(clientA.sendRequest(reqA))
        var remaining = STREAM_A_LEN
        while (remaining > 0) {
            val take = minOf(remaining, 16384)
            val bytes = Bytes.from(Vec.fromElem(65u.toUByte(), take, PrimitiveLayouts.U8))
            txA.send(Result.Ok(Frame.Data(bytes))).expect("stream A channel send")
            remaining -= take
        }
        // Wait for the server to confirm it received the full body on stream
        // A, which means the connection window is now down to its last byte.
        timeout(Duration.fromSecs(5uL), streamAFullRx).expect("server should receive full stream A body in time").expect("stream_a_full_rx")
        // Give the client's `PipeToSendStream` for stream A a moment to park
        // itself waiting for more body frames, which (with the bug) would
        // speculatively reserve the last byte of connection-level capacity.
        for (unused in 0 until 16) {
            yieldNow()
        }
        // Request B: one byte of body. With the bug in `PipeToSendStream`,
        // stream A pins the last byte of connection window via a speculative
        // reserve, so stream B can never ship its data frame.
        val bodyB: BoxBody<Bytes, Error> = BodyExt.boxed(Full.new(Bytes.fromStatic("b".encodeToByteArray().map { it.toUByte() })).mapErr({ never: Infallible -> error("unreachable") }))
        val reqB = Request.post("http://localhost/b").body(bodyB).unwrap()
        val bFut = client.sendRequest(reqB)
        val receivedB = timeout(Duration.fromSecs(5uL), streamBGotRx).expect("stream B must reach the server even while stream A is idle").expect("stream_b_got_rx")
        check(receivedB == 1)
        // Drive request B to completion so we don't leak the future.
        timeout(Duration.fromSecs(5uL), bFut)
        // Close stream A cleanly: first release the server-side handler so
        // it drops the recv stream, then drop the body sender.
        streamADoneTx.send(Unit)
        drop(txA)
        timeout(Duration.fromSecs(5uL), aHandle)
    }

    // https://github.com/hyperium/hyper/issues/4003, for HTTP/2 CONNECT
    //
    // Like `h2IdleStreamDoesNotPinConnectionWindow`, but the idle
    // stream is the send side of an `Upgraded` tunnel. It must not reserve
    // connection-level flow control capacity while it has nothing to write.
    @kotlin.test.Test
    public fun h2IdleUpgradedDoesNotPinConnectionWindow() {
        // One byte short of the initial connection-level window.
        val STREAM_A_LEN: Int = 65534
        val (clientIo, serverIo, _) = setupDuplexTestServer()
        val (streamAFullTx, streamAFullRx) = channel<Unit>()
        val (streamADoneTx, streamADoneRx) = channel<Unit>()
        val (streamBGotTx, streamBGotRx) = channel<Int>()
        // Raw h2 server that never calls `releaseCapacity`, so it never
        // sends a connection-level WINDOW_UPDATE.
        io.github.kotlinmania.tokio.spawn(run {
            val h2 = handshake(serverIo).unwrap()
            var streamAFullTx1 = streamAFullTx
            var streamBGotTx1 = streamBGotTx
            while (true) {
                val matchVal = h2.accept()
                if (matchVal == null) break
                val result = matchVal
                var (req, respond) = result.unwrap()
                if (req.method() == Method.CONNECT) {
                    val fullTx = (streamAFullTx1.also { streamAFullTx1 = null })!!
                    io.github.kotlinmania.tokio.spawn(run {
                        respond.sendResponse(Response.new(Unit), false).unwrap()
                        val body = req.intoBody()
                        var received = 0
                        while (received < STREAM_A_LEN) {
                            when (val matchVal1 = body.data()) {
                                is Result.Ok -> {
                                    val frame = matchVal1.okValue()
                                    received += frame.len()
                                }
                                else -> {
                                    return
                                }
                            }
                        }
                        fullTx.send(Unit)
                        // Hold on to the recv stream, dropping it would release
                        // its capacity and send a WINDOW_UPDATE.
                        drop(body)
                    })
                } else {
                    val gotTx = (streamBGotTx1.also { streamBGotTx1 = null })!!
                    io.github.kotlinmania.tokio.spawn(run {
                        val body1 = req.intoBody()
                        var received1 = 0
                        when (val matchVal2 = body1.data()) {
                            is Ok -> {
                                val frame1 = matchVal2.okValue()
                                received1 += frame1.len()
                            }
                            else -> {}
                        }
                        gotTx.send(received1)
                        val send = respond.sendResponse(Response.new(Unit), false).unwrap()
                        send.sendData(Bytes.fromStatic("ok".encodeToByteArray().map { it.toUByte() }), true)
                    })
                }
            }
        })
        val io = TokioIo.new(clientIo)
        var (client, conn) = Conn.http2.Builder.new(TokioExecutor()).handshake<Full<Bytes>>(io).expect("http handshake")
        io.github.kotlinmania.tokio.spawn(run {})
        // Stream A: a tunnel that writes STREAM_A_LEN bytes and then stays
        // open, leaving one byte of connection window.
        val reqA = Request.connect("localhost").body(Full.new(Bytes.new())).unwrap()
        val resA = client.sendRequest(reqA).expect("send_request A")
        check(resA.status() == StatusCode.OK)
        val upgraded = TokioIo.new(on(resA).unwrap())
        upgraded.writeAll(Vec.fromElem(65u.toUByte(), STREAM_A_LEN, PrimitiveLayouts.U8)).expect("write to tunnel")
        timeout(Duration.fromSecs(5uL), streamAFullRx).expect("server should receive all of stream A in time").expect("stream_a_full_rx")
        // Let the tunnel's send task park waiting for more writes.
        for (unused in 0 until 16) {
            yieldNow()
        }
        // Stream B: one byte of body, which needs the last byte of window.
        val reqB = Request.post("http://localhost/b").body(Full.new(Bytes.fromStatic("b".encodeToByteArray().map { it.toUByte() }))).unwrap()
        val bFut = client.sendRequest(reqB)
        val receivedB = timeout(Duration.fromSecs(5uL), streamBGotRx).expect("stream B must reach the server even while the tunnel is idle").expect("stream_b_got_rx")
        check(receivedB == 1)
        timeout(Duration.fromSecs(5uL), bFut)
        streamADoneTx.send(Unit)
        drop(upgraded)
    }
}

public interface FutureHyperExt : TryFuture {
    public fun expect(msg: String): Pin<Future<Ok>>
}

public fun <F> F.expect(msg: String): Pin<Future<Ok>> where F : TryFuture = Box.pin(this.inspectErr({ e -> error("expect: $msg; error=$e") }).map(Result::unwrap))

public class ClientTests {
    // https://github.com/hyperium/hyper/issues/4195
    @kotlin.test.Test
    public fun clientGet() {
        tryInit()
        val rt = runtime()
        val res1 =
            run {
                val server = TcpListener.bind("127.0.0.1:0").expect("bind")
                val addr = server.localAddr().expect("local_addr")
                val rt1 = rt
                val body = BodyExt.boxed(Empty.new())
                var reqBuilder = Request.builder()
                run {
                    reqBuilder = reqBuilder.method(Method.GET)
                }
                run {
                    reqBuilder = reqBuilder.uri(RustAllocString.from("http://$addr/"))
                }
                val req = reqBuilder.body(body).expect("request builder")
                val res =
                    run {
                        open class Builder(
                            public var inner: Builder,
                            public var setHost: Boolean,
                            public var http09Responses: Boolean,
                        ) {
                            public open fun setHost(value: Boolean): Builder {
                                this.setHost = value
                                return this
                            }
            
                            public open fun http09Responses(value: Boolean): Builder {
                                this.http09Responses = value
                                this.inner.http09Responses(value)
                                return this
                            }
            
                            public open fun deref(): Builder = this.inner
            
                            public open fun derefMut(): Builder = this.inner
                        }
                        fun builderNew(): Builder = Builder(inner = builderNew(), setHost = true, http09Responses = false)
                        val builder = builderNew()
                        if (req.version() == Version.HTTP_09 && !builder.http09Responses) {
                            return Result.Err(Error.UnsupportedVersion)
                        }
                        if (req.version() == Version.HTTP_2) {
                            return Result.Err(Error.UnsupportedVersion)
                        }
                        val host = req.uri().host().okOr(Error.AbsoluteUriRequired)
                        val port = req.uri().portU16().unwrapOr(80)
                        val stream = TcpStream.connect(RustAllocString.from("$host:$port"))
                        val extra = HttpInfo(remoteAddr = stream.peerAddr().unwrap())
                        if (builder.setHost) {
                            val host1 = req.uri().host().expect("no host in uri")
                            val port1 = req.uri().portU16().expect("no port in uri")
                            val host2 = RustAllocString.from("$host1:$port1")
                            req.headersMut().append("Host", HeaderValue.fromStr(host2.asStr()).unwrap())
                        }
                        var (sender, conn) = builder.handshake(TokioIo.new(stream))
                        spawn(when (val matchVal = conn) {
                            is Result.Err -> {
                                val err = matchVal.errValue()
                                error("$err")
                            }
                            else -> {}
                        })
                        var builder1 = Uri.builder()
                        if (req.method() == Method.CONNECT) {
                            builder1 = builder1.authority(RustAllocString.from("${req.uri().host().unwrap()}:${req.uri().portU16().unwrap()}"))
                        } else {
                            builder1 = builder1.pathAndQuery(
                                req
                                    .uri()
                                    .pathAndQuery()
                                    .cloned()
                                    .unwrapOr(PathAndQuery.fromStatic("/")),
                            )
                        }
                        req.uriMut() = builder1.build().unwrap()
                        val resp = sender.sendRequest(req)
                        resp.extensionsMut().insert(extra)
                        Result.Ok(resp)
                    }
                val (tx, rx) = channel()
                val thread = io.github.kotlinmania.rustlang.std.thread.builder.Builder.new().name((RustAllocString.from("tcp-server<" + "client_get" + ">")).asStr())
                thread.spawn({
                    var inc = server.accept().expect("accept").first
                    inc.setReadTimeout(Duration.fromSecs(5uL)).expect("set_read_timeout")
                    inc.setWriteTimeout(Duration.fromSecs(5uL)).expect("set_write_timeout")
                    val expected = RustAllocString.from("GET / HTTP/1.1\r\nhost: $addr\r\n\r\n")
                    val buf = MutableList(4096) { 0 }
                    var n = 0
                    while (n < buf.len() && n < expected.len()) {
                        n +=
                            run {
                                val matchVal1 = inc.read(buf.subList(n, buf.size))
                                when (matchVal1) { is Result.Ok<*, *> -> {
                                    val n1 = matchVal1.okValue()
                                    n1
                                }; is Result.Err<*, *> -> {
                                    val e = matchVal1.errValue()
                                    error("failed to read request, partially read = ${s(buf[0 until n])}, error: $e")
                                } }
                            }
                    }
                    check(s(buf[0 until n]) == expected)
                    inc.writeAll(REPLY_OK).expect("write_all")
                    tx.send(Result.Ok<Any?, Error>(Unit))
                }).expect("thread spawn")
                val rx1 = rx.expect("thread panicked")
                rt1.blockOn(tryJoin(res, rx1).mapOk({ r -> r.first })).map({ resp1 ->
                    val extra1 = resp1.extensionsMut().remove<HttpInfo>().expect("HttpConnector should set HttpInfo")
                    check(extra1.remoteAddr == addr)
                    resp1
                })
            }.expect("test")
        check(res1.status() == StatusCode.OK)
        check((res1.headers().get("Content-Length") ?: error("response header '\"Content-Length\"'")) == "0")
        val (body1, trailers) = rt.blockOn(concatWithTrailers(res1)).expect("body concat wait")
        val expectedResBody = Option.from(null).unwrapOrDefault()
        check(body1.asRef() == expectedResBody)
    }

    @kotlin.test.Test
    public fun clientGetQuery() {
        tryInit()
        val rt = runtime()
        val res1 =
            run {
                val server = TcpListener.bind("127.0.0.1:0").expect("bind")
                val addr = server.localAddr().expect("local_addr")
                val rt1 = rt
                val body = BodyExt.boxed(Empty.new())
                var reqBuilder = Request.builder()
                run {
                    reqBuilder = reqBuilder.method(Method.GET)
                }
                run {
                    reqBuilder = reqBuilder.uri(RustAllocString.from("http://$addr/foo?key=val#dont_send_me"))
                }
                val req = reqBuilder.body(body).expect("request builder")
                val res =
                    run {
                        open class Builder(
                            public var inner: Builder,
                            public var setHost: Boolean,
                            public var http09Responses: Boolean,
                        ) {
                            public open fun setHost(value: Boolean): Builder {
                                this.setHost = value
                                return this
                            }
            
                            public open fun http09Responses(value: Boolean): Builder {
                                this.http09Responses = value
                                this.inner.http09Responses(value)
                                return this
                            }
            
                            public open fun deref(): Builder = this.inner
            
                            public open fun derefMut(): Builder = this.inner
                        }
                        fun builderNew(): Builder = Builder(inner = builderNew(), setHost = true, http09Responses = false)
                        val builder = builderNew()
                        if (req.version() == Version.HTTP_09 && !builder.http09Responses) {
                            return Result.Err(Error.UnsupportedVersion)
                        }
                        if (req.version() == Version.HTTP_2) {
                            return Result.Err(Error.UnsupportedVersion)
                        }
                        val host = req.uri().host().okOr(Error.AbsoluteUriRequired)
                        val port = req.uri().portU16().unwrapOr(80)
                        val stream = TcpStream.connect(RustAllocString.from("$host:$port"))
                        val extra = HttpInfo(remoteAddr = stream.peerAddr().unwrap())
                        if (builder.setHost) {
                            val host1 = req.uri().host().expect("no host in uri")
                            val port1 = req.uri().portU16().expect("no port in uri")
                            val host2 = RustAllocString.from("$host1:$port1")
                            req.headersMut().append("Host", HeaderValue.fromStr(host2.asStr()).unwrap())
                        }
                        var (sender, conn) = builder.handshake(TokioIo.new(stream))
                        spawn(when (val matchVal = conn) {
                            is Result.Err -> {
                                val err = matchVal.errValue()
                                error("$err")
                            }
                            else -> {}
                        })
                        var builder1 = Uri.builder()
                        if (req.method() == Method.CONNECT) {
                            builder1 = builder1.authority(RustAllocString.from("${req.uri().host().unwrap()}:${req.uri().portU16().unwrap()}"))
                        } else {
                            builder1 = builder1.pathAndQuery(
                                req
                                    .uri()
                                    .pathAndQuery()
                                    .cloned()
                                    .unwrapOr(PathAndQuery.fromStatic("/")),
                            )
                        }
                        req.uriMut() = builder1.build().unwrap()
                        val resp = sender.sendRequest(req)
                        resp.extensionsMut().insert(extra)
                        Result.Ok(resp)
                    }
                val (tx, rx) = channel()
                val thread = io.github.kotlinmania.rustlang.std.thread.builder.Builder.new().name((RustAllocString.from("tcp-server<" + "client_get_query" + ">")).asStr())
                thread.spawn({
                    var inc = server.accept().expect("accept").first
                    inc.setReadTimeout(Duration.fromSecs(5uL)).expect("set_read_timeout")
                    inc.setWriteTimeout(Duration.fromSecs(5uL)).expect("set_write_timeout")
                    val expected = RustAllocString.from("GET /foo?key=val HTTP/1.1\r\nhost: $addr\r\n\r\n")
                    val buf = MutableList(4096) { 0 }
                    var n = 0
                    while (n < buf.len() && n < expected.len()) {
                        n +=
                            run {
                                val matchVal1 = inc.read(buf.subList(n, buf.size))
                                when (matchVal1) { is Result.Ok<*, *> -> {
                                    val n1 = matchVal1.okValue()
                                    n1
                                }; is Result.Err<*, *> -> {
                                    val e = matchVal1.errValue()
                                    error("failed to read request, partially read = ${s(buf[0 until n])}, error: $e")
                                } }
                            }
                    }
                    check(s(buf[0 until n]) == expected)
                    inc.writeAll(REPLY_OK).expect("write_all")
                    tx.send(Result.Ok<Any?, Error>(Unit))
                }).expect("thread spawn")
                val rx1 = rx.expect("thread panicked")
                rt1.blockOn(tryJoin(res, rx1).mapOk({ r -> r.first })).map({ resp1 ->
                    val extra1 = resp1.extensionsMut().remove<HttpInfo>().expect("HttpConnector should set HttpInfo")
                    check(extra1.remoteAddr == addr)
                    resp1
                })
            }.expect("test")
        check(res1.status() == StatusCode.OK)
        check((res1.headers().get("Content-Length") ?: error("response header '\"Content-Length\"'")) == "0")
        val (body1, trailers) = rt.blockOn(concatWithTrailers(res1)).expect("body concat wait")
        val expectedResBody = Option.from(null).unwrapOrDefault()
        check(body1.asRef() == expectedResBody)
    }

    @kotlin.test.Test
    public fun clientGetReqBodyImplicitlyEmpty() {
        tryInit()
        val rt = runtime()
        val res1 =
            run {
                val server = TcpListener.bind("127.0.0.1:0").expect("bind")
                val addr = server.localAddr().expect("local_addr")
                val rt1 = rt
                var body = BodyExt.boxed(Empty.new())
                var reqBuilder = Request.builder()
                run {
                    reqBuilder = reqBuilder.method(Method.GET)
                }
                run {
                    reqBuilder = reqBuilder.uri(RustAllocString.from("http://$addr/"))
                }
                run {
                    body = BodyExt.boxed(Full.from(""))
                }
                val req = reqBuilder.body(body).expect("request builder")
                val res =
                    run {
                        open class Builder(
                            public var inner: Builder,
                            public var setHost: Boolean,
                            public var http09Responses: Boolean,
                        ) {
                            public open fun setHost(value: Boolean): Builder {
                                this.setHost = value
                                return this
                            }
            
                            public open fun http09Responses(value: Boolean): Builder {
                                this.http09Responses = value
                                this.inner.http09Responses(value)
                                return this
                            }
            
                            public open fun deref(): Builder = this.inner
            
                            public open fun derefMut(): Builder = this.inner
                        }
                        fun builderNew(): Builder = Builder(inner = builderNew(), setHost = true, http09Responses = false)
                        val builder = builderNew()
                        if (req.version() == Version.HTTP_09 && !builder.http09Responses) {
                            return Result.Err(Error.UnsupportedVersion)
                        }
                        if (req.version() == Version.HTTP_2) {
                            return Result.Err(Error.UnsupportedVersion)
                        }
                        val host = req.uri().host().okOr(Error.AbsoluteUriRequired)
                        val port = req.uri().portU16().unwrapOr(80)
                        val stream = TcpStream.connect(RustAllocString.from("$host:$port"))
                        val extra = HttpInfo(remoteAddr = stream.peerAddr().unwrap())
                        if (builder.setHost) {
                            val host1 = req.uri().host().expect("no host in uri")
                            val port1 = req.uri().portU16().expect("no port in uri")
                            val host2 = RustAllocString.from("$host1:$port1")
                            req.headersMut().append("Host", HeaderValue.fromStr(host2.asStr()).unwrap())
                        }
                        var (sender, conn) = builder.handshake(TokioIo.new(stream))
                        spawn(when (val matchVal = conn) {
                            is Result.Err -> {
                                val err = matchVal.errValue()
                                error("$err")
                            }
                            else -> {}
                        })
                        var builder1 = Uri.builder()
                        if (req.method() == Method.CONNECT) {
                            builder1 = builder1.authority(RustAllocString.from("${req.uri().host().unwrap()}:${req.uri().portU16().unwrap()}"))
                        } else {
                            builder1 = builder1.pathAndQuery(
                                req
                                    .uri()
                                    .pathAndQuery()
                                    .cloned()
                                    .unwrapOr(PathAndQuery.fromStatic("/")),
                            )
                        }
                        req.uriMut() = builder1.build().unwrap()
                        val resp = sender.sendRequest(req)
                        resp.extensionsMut().insert(extra)
                        Result.Ok(resp)
                    }
                val (tx, rx) = channel()
                val thread = io.github.kotlinmania.rustlang.std.thread.builder.Builder.new().name((RustAllocString.from("tcp-server<" + "client_get_req_body_implicitly_empty" + ">")).asStr())
                thread.spawn({
                    var inc = server.accept().expect("accept").first
                    inc.setReadTimeout(Duration.fromSecs(5uL)).expect("set_read_timeout")
                    inc.setWriteTimeout(Duration.fromSecs(5uL)).expect("set_write_timeout")
                    val expected = RustAllocString.from("GET / HTTP/1.1\r\nhost: $addr\r\n\r\n")
                    val buf = MutableList(4096) { 0 }
                    var n = 0
                    while (n < buf.len() && n < expected.len()) {
                        n +=
                            run {
                                val matchVal1 = inc.read(buf.subList(n, buf.size))
                                when (matchVal1) { is Result.Ok<*, *> -> {
                                    val n1 = matchVal1.okValue()
                                    n1
                                }; is Result.Err<*, *> -> {
                                    val e = matchVal1.errValue()
                                    error("failed to read request, partially read = ${s(buf[0 until n])}, error: $e")
                                } }
                            }
                    }
                    check(s(buf[0 until n]) == expected)
                    inc.writeAll(REPLY_OK).expect("write_all")
                    tx.send(Result.Ok<Any?, Error>(Unit))
                }).expect("thread spawn")
                val rx1 = rx.expect("thread panicked")
                rt1.blockOn(tryJoin(res, rx1).mapOk({ r -> r.first })).map({ resp1 ->
                    val extra1 = resp1.extensionsMut().remove<HttpInfo>().expect("HttpConnector should set HttpInfo")
                    check(extra1.remoteAddr == addr)
                    resp1
                })
            }.expect("test")
        check(res1.status() == StatusCode.OK)
        val (body1, trailers) = rt.blockOn(concatWithTrailers(res1)).expect("body concat wait")
        val expectedResBody = Option.from(null).unwrapOrDefault()
        check(body1.asRef() == expectedResBody)
    }

    @kotlin.test.Test
    public fun clientGetReqBodyChunked() {
        tryInit()
        val rt = runtime()
        val res1 =
            run {
                val server = TcpListener.bind("127.0.0.1:0").expect("bind")
                val addr = server.localAddr().expect("local_addr")
                val rt1 = rt
                var body = BodyExt.boxed(Empty.new())
                var reqBuilder = Request.builder()
                run {
                    reqBuilder = reqBuilder.method(Method.GET)
                }
                run {
                    reqBuilder = reqBuilder.uri(RustAllocString.from("http://$addr/"))
                }
                run {
                    reqBuilder = reqBuilder.header("transfer-encoding", "chunked")
                }
                run {
                    body = BodyExt.boxed(Full.from("hello"))
                }
                val req = reqBuilder.body(body).expect("request builder")
                val res =
                    run {
                        open class Builder(
                            public var inner: Builder,
                            public var setHost: Boolean,
                            public var http09Responses: Boolean,
                        ) {
                            public open fun setHost(value: Boolean): Builder {
                                this.setHost = value
                                return this
                            }
            
                            public open fun http09Responses(value: Boolean): Builder {
                                this.http09Responses = value
                                this.inner.http09Responses(value)
                                return this
                            }
            
                            public open fun deref(): Builder = this.inner
            
                            public open fun derefMut(): Builder = this.inner
                        }
                        fun builderNew(): Builder = Builder(inner = builderNew(), setHost = true, http09Responses = false)
                        val builder = builderNew()
                        if (req.version() == Version.HTTP_09 && !builder.http09Responses) {
                            return Result.Err(Error.UnsupportedVersion)
                        }
                        if (req.version() == Version.HTTP_2) {
                            return Result.Err(Error.UnsupportedVersion)
                        }
                        val host = req.uri().host().okOr(Error.AbsoluteUriRequired)
                        val port = req.uri().portU16().unwrapOr(80)
                        val stream = TcpStream.connect(RustAllocString.from("$host:$port"))
                        val extra = HttpInfo(remoteAddr = stream.peerAddr().unwrap())
                        if (builder.setHost) {
                            val host1 = req.uri().host().expect("no host in uri")
                            val port1 = req.uri().portU16().expect("no port in uri")
                            val host2 = RustAllocString.from("$host1:$port1")
                            req.headersMut().append("Host", HeaderValue.fromStr(host2.asStr()).unwrap())
                        }
                        var (sender, conn) = builder.handshake(TokioIo.new(stream))
                        spawn(when (val matchVal = conn) {
                            is Result.Err -> {
                                val err = matchVal.errValue()
                                error("$err")
                            }
                            else -> {}
                        })
                        var builder1 = Uri.builder()
                        if (req.method() == Method.CONNECT) {
                            builder1 = builder1.authority(RustAllocString.from("${req.uri().host().unwrap()}:${req.uri().portU16().unwrap()}"))
                        } else {
                            builder1 = builder1.pathAndQuery(
                                req
                                    .uri()
                                    .pathAndQuery()
                                    .cloned()
                                    .unwrapOr(PathAndQuery.fromStatic("/")),
                            )
                        }
                        req.uriMut() = builder1.build().unwrap()
                        val resp = sender.sendRequest(req)
                        resp.extensionsMut().insert(extra)
                        Result.Ok(resp)
                    }
                val (tx, rx) = channel()
                val thread = io.github.kotlinmania.rustlang.std.thread.builder.Builder.new().name((RustAllocString.from("tcp-server<" + "client_get_req_body_chunked" + ">")).asStr())
                thread.spawn({
                    var inc = server.accept().expect("accept").first
                    inc.setReadTimeout(Duration.fromSecs(5uL)).expect("set_read_timeout")
                    inc.setWriteTimeout(Duration.fromSecs(5uL)).expect("set_write_timeout")
                    val expected = RustAllocString.from("GET / HTTP/1.1\r\ntransfer-encoding: chunked\r\nhost: $addr\r\n\r\n5\r\nhello\r\n0\r\n\r\n")
                    val buf = MutableList(4096) { 0 }
                    var n = 0
                    while (n < buf.len() && n < expected.len()) {
                        n +=
                            run {
                                val matchVal1 = inc.read(buf.subList(n, buf.size))
                                when (matchVal1) { is Result.Ok<*, *> -> {
                                    val n1 = matchVal1.okValue()
                                    n1
                                }; is Result.Err<*, *> -> {
                                    val e = matchVal1.errValue()
                                    error("failed to read request, partially read = ${s(buf[0 until n])}, error: $e")
                                } }
                            }
                    }
                    check(s(buf[0 until n]) == expected)
                    inc.writeAll(REPLY_OK).expect("write_all")
                    tx.send(Result.Ok<Any?, Error>(Unit))
                }).expect("thread spawn")
                val rx1 = rx.expect("thread panicked")
                rt1.blockOn(tryJoin(res, rx1).mapOk({ r -> r.first })).map({ resp1 ->
                    val extra1 = resp1.extensionsMut().remove<HttpInfo>().expect("HttpConnector should set HttpInfo")
                    check(extra1.remoteAddr == addr)
                    resp1
                })
            }.expect("test")
        check(res1.status() == StatusCode.OK)
        val (body1, trailers) = rt.blockOn(concatWithTrailers(res1)).expect("body concat wait")
        val expectedResBody = Option.from(null).unwrapOrDefault()
        check(body1.asRef() == expectedResBody)
    }

    @kotlin.test.Test
    public fun clientTransferEncodingRepair() {
        tryInit()
        val rt = runtime()
        val res1 =
            run {
                val server = TcpListener.bind("127.0.0.1:0").expect("bind")
                val addr = server.localAddr().expect("local_addr")
                val rt1 = rt
                var body = BodyExt.boxed(Empty.new())
                var reqBuilder = Request.builder()
                run {
                    reqBuilder = reqBuilder.method(Method.GET)
                }
                run {
                    reqBuilder = reqBuilder.uri(RustAllocString.from("http://$addr/"))
                }
                run {
                    reqBuilder = reqBuilder.header("transfer-encoding", "foo")
                }
                run {
                    body = BodyExt.boxed(Full.from("hello"))
                }
                val req = reqBuilder.body(body).expect("request builder")
                val res =
                    run {
                        open class Builder(
                            public var inner: Builder,
                            public var setHost: Boolean,
                            public var http09Responses: Boolean,
                        ) {
                            public open fun setHost(value: Boolean): Builder {
                                this.setHost = value
                                return this
                            }
            
                            public open fun http09Responses(value: Boolean): Builder {
                                this.http09Responses = value
                                this.inner.http09Responses(value)
                                return this
                            }
            
                            public open fun deref(): Builder = this.inner
            
                            public open fun derefMut(): Builder = this.inner
                        }
                        fun builderNew(): Builder = Builder(inner = builderNew(), setHost = true, http09Responses = false)
                        val builder = builderNew()
                        if (req.version() == Version.HTTP_09 && !builder.http09Responses) {
                            return Result.Err(Error.UnsupportedVersion)
                        }
                        if (req.version() == Version.HTTP_2) {
                            return Result.Err(Error.UnsupportedVersion)
                        }
                        val host = req.uri().host().okOr(Error.AbsoluteUriRequired)
                        val port = req.uri().portU16().unwrapOr(80)
                        val stream = TcpStream.connect(RustAllocString.from("$host:$port"))
                        val extra = HttpInfo(remoteAddr = stream.peerAddr().unwrap())
                        if (builder.setHost) {
                            val host1 = req.uri().host().expect("no host in uri")
                            val port1 = req.uri().portU16().expect("no port in uri")
                            val host2 = RustAllocString.from("$host1:$port1")
                            req.headersMut().append("Host", HeaderValue.fromStr(host2.asStr()).unwrap())
                        }
                        var (sender, conn) = builder.handshake(TokioIo.new(stream))
                        spawn(when (val matchVal = conn) {
                            is Result.Err -> {
                                val err = matchVal.errValue()
                                error("$err")
                            }
                            else -> {}
                        })
                        var builder1 = Uri.builder()
                        if (req.method() == Method.CONNECT) {
                            builder1 = builder1.authority(RustAllocString.from("${req.uri().host().unwrap()}:${req.uri().portU16().unwrap()}"))
                        } else {
                            builder1 = builder1.pathAndQuery(
                                req
                                    .uri()
                                    .pathAndQuery()
                                    .cloned()
                                    .unwrapOr(PathAndQuery.fromStatic("/")),
                            )
                        }
                        req.uriMut() = builder1.build().unwrap()
                        val resp = sender.sendRequest(req)
                        resp.extensionsMut().insert(extra)
                        Result.Ok(resp)
                    }
                val (tx, rx) = channel()
                val thread = io.github.kotlinmania.rustlang.std.thread.builder.Builder.new().name((RustAllocString.from("tcp-server<" + "client_transfer_encoding_repair" + ">")).asStr())
                thread.spawn({
                    var inc = server.accept().expect("accept").first
                    inc.setReadTimeout(Duration.fromSecs(5uL)).expect("set_read_timeout")
                    inc.setWriteTimeout(Duration.fromSecs(5uL)).expect("set_write_timeout")
                    val expected = RustAllocString.from("GET / HTTP/1.1\r\ntransfer-encoding: foo, chunked\r\nhost: $addr\r\n\r\n5\r\nhello\r\n0\r\n\r\n")
                    val buf = MutableList(4096) { 0 }
                    var n = 0
                    while (n < buf.len() && n < expected.len()) {
                        n +=
                            run {
                                val matchVal1 = inc.read(buf.subList(n, buf.size))
                                when (matchVal1) { is Result.Ok<*, *> -> {
                                    val n1 = matchVal1.okValue()
                                    n1
                                }; is Result.Err<*, *> -> {
                                    val e = matchVal1.errValue()
                                    error("failed to read request, partially read = ${s(buf[0 until n])}, error: $e")
                                } }
                            }
                    }
                    check(s(buf[0 until n]) == expected)
                    inc.writeAll(REPLY_OK).expect("write_all")
                    tx.send(Result.Ok<Any?, Error>(Unit))
                }).expect("thread spawn")
                val rx1 = rx.expect("thread panicked")
                rt1.blockOn(tryJoin(res, rx1).mapOk({ r -> r.first })).map({ resp1 ->
                    val extra1 = resp1.extensionsMut().remove<HttpInfo>().expect("HttpConnector should set HttpInfo")
                    check(extra1.remoteAddr == addr)
                    resp1
                })
            }.expect("test")
        check(res1.status() == StatusCode.OK)
        val (body1, trailers) = rt.blockOn(concatWithTrailers(res1)).expect("body concat wait")
        val expectedResBody = Option.from(null).unwrapOrDefault()
        check(body1.asRef() == expectedResBody)
    }

    @kotlin.test.Test
    public fun clientGetReqBodyChunkedHttp10() {
        tryInit()
        val rt = runtime()
        val res1 =
            run {
                val server = TcpListener.bind("127.0.0.1:0").expect("bind")
                val addr = server.localAddr().expect("local_addr")
                val rt1 = rt
                var body = BodyExt.boxed(Empty.new())
                var reqBuilder = Request.builder()
                run {
                    reqBuilder = reqBuilder.method(Method.GET)
                }
                run {
                    reqBuilder = reqBuilder.uri(RustAllocString.from("http://$addr/"))
                }
                run {
                    reqBuilder = reqBuilder.header("transfer-encoding", "chunked")
                }
                run {
                    reqBuilder = reqBuilder.version(Version.HTTP_10)
                }
                run {
                    body = BodyExt.boxed(Full.from("hello"))
                }
                val req = reqBuilder.body(body).expect("request builder")
                val res =
                    run {
                        open class Builder(
                            public var inner: Builder,
                            public var setHost: Boolean,
                            public var http09Responses: Boolean,
                        ) {
                            public open fun setHost(value: Boolean): Builder {
                                this.setHost = value
                                return this
                            }
            
                            public open fun http09Responses(value: Boolean): Builder {
                                this.http09Responses = value
                                this.inner.http09Responses(value)
                                return this
                            }
            
                            public open fun deref(): Builder = this.inner
            
                            public open fun derefMut(): Builder = this.inner
                        }
                        fun builderNew(): Builder = Builder(inner = builderNew(), setHost = true, http09Responses = false)
                        val builder = builderNew()
                        if (req.version() == Version.HTTP_09 && !builder.http09Responses) {
                            return Result.Err(Error.UnsupportedVersion)
                        }
                        if (req.version() == Version.HTTP_2) {
                            return Result.Err(Error.UnsupportedVersion)
                        }
                        val host = req.uri().host().okOr(Error.AbsoluteUriRequired)
                        val port = req.uri().portU16().unwrapOr(80)
                        val stream = TcpStream.connect(RustAllocString.from("$host:$port"))
                        val extra = HttpInfo(remoteAddr = stream.peerAddr().unwrap())
                        if (builder.setHost) {
                            val host1 = req.uri().host().expect("no host in uri")
                            val port1 = req.uri().portU16().expect("no port in uri")
                            val host2 = RustAllocString.from("$host1:$port1")
                            req.headersMut().append("Host", HeaderValue.fromStr(host2.asStr()).unwrap())
                        }
                        var (sender, conn) = builder.handshake(TokioIo.new(stream))
                        spawn(when (val matchVal = conn) {
                            is Result.Err -> {
                                val err = matchVal.errValue()
                                error("$err")
                            }
                            else -> {}
                        })
                        var builder1 = Uri.builder()
                        if (req.method() == Method.CONNECT) {
                            builder1 = builder1.authority(RustAllocString.from("${req.uri().host().unwrap()}:${req.uri().portU16().unwrap()}"))
                        } else {
                            builder1 = builder1.pathAndQuery(
                                req
                                    .uri()
                                    .pathAndQuery()
                                    .cloned()
                                    .unwrapOr(PathAndQuery.fromStatic("/")),
                            )
                        }
                        req.uriMut() = builder1.build().unwrap()
                        val resp = sender.sendRequest(req)
                        resp.extensionsMut().insert(extra)
                        Result.Ok(resp)
                    }
                val (tx, rx) = channel()
                val thread = io.github.kotlinmania.rustlang.std.thread.builder.Builder.new().name((RustAllocString.from("tcp-server<" + "client_get_req_body_chunked_http10" + ">")).asStr())
                thread.spawn({
                    var inc = server.accept().expect("accept").first
                    inc.setReadTimeout(Duration.fromSecs(5uL)).expect("set_read_timeout")
                    inc.setWriteTimeout(Duration.fromSecs(5uL)).expect("set_write_timeout")
                    val expected = RustAllocString.from("GET / HTTP/1.0\r\nhost: $addr\r\ncontent-length: 5\r\n\r\nhello")
                    val buf = MutableList(4096) { 0 }
                    var n = 0
                    while (n < buf.len() && n < expected.len()) {
                        n +=
                            run {
                                val matchVal1 = inc.read(buf.subList(n, buf.size))
                                when (matchVal1) { is Result.Ok<*, *> -> {
                                    val n1 = matchVal1.okValue()
                                    n1
                                }; is Result.Err<*, *> -> {
                                    val e = matchVal1.errValue()
                                    error("failed to read request, partially read = ${s(buf[0 until n])}, error: $e")
                                } }
                            }
                    }
                    check(s(buf[0 until n]) == expected)
                    inc.writeAll("HTTP/1.0 200 OK\r\ncontent-length: 0\r\n\r\n").expect("write_all")
                    tx.send(Result.Ok<Any?, Error>(Unit))
                }).expect("thread spawn")
                val rx1 = rx.expect("thread panicked")
                rt1.blockOn(tryJoin(res, rx1).mapOk({ r -> r.first })).map({ resp1 ->
                    val extra1 = resp1.extensionsMut().remove<HttpInfo>().expect("HttpConnector should set HttpInfo")
                    check(extra1.remoteAddr == addr)
                    resp1
                })
            }.expect("test")
        check(res1.status() == StatusCode.OK)
        val (body1, trailers) = rt.blockOn(concatWithTrailers(res1)).expect("body concat wait")
        val expectedResBody = Option.from(null).unwrapOrDefault()
        check(body1.asRef() == expectedResBody)
    }

    @kotlin.test.Test
    public fun clientGetReqBodyChunkedWithTrailer() {
        tryInit()
        val rt = runtime()
        val res1 =
            run {
                val server = TcpListener.bind("127.0.0.1:0").expect("bind")
                val addr = server.localAddr().expect("local_addr")
                val rt1 = rt
                val body = BodyExt.boxed(Empty.new())
                var reqBuilder = Request.builder()
                run {
                    reqBuilder = reqBuilder.method(Method.GET)
                }
                run {
                    reqBuilder = reqBuilder.uri(RustAllocString.from("http://$addr/"))
                }
                val req = reqBuilder.body(body).expect("request builder")
                val res =
                    run {
                        open class Builder(
                            public var inner: Builder,
                            public var setHost: Boolean,
                            public var http09Responses: Boolean,
                        ) {
                            public open fun setHost(value: Boolean): Builder {
                                this.setHost = value
                                return this
                            }
            
                            public open fun http09Responses(value: Boolean): Builder {
                                this.http09Responses = value
                                this.inner.http09Responses(value)
                                return this
                            }
            
                            public open fun deref(): Builder = this.inner
            
                            public open fun derefMut(): Builder = this.inner
                        }
                        fun builderNew(): Builder = Builder(inner = builderNew(), setHost = true, http09Responses = false)
                        val builder = builderNew()
                        if (req.version() == Version.HTTP_09 && !builder.http09Responses) {
                            return Result.Err(Error.UnsupportedVersion)
                        }
                        if (req.version() == Version.HTTP_2) {
                            return Result.Err(Error.UnsupportedVersion)
                        }
                        val host = req.uri().host().okOr(Error.AbsoluteUriRequired)
                        val port = req.uri().portU16().unwrapOr(80)
                        val stream = TcpStream.connect(RustAllocString.from("$host:$port"))
                        val extra = HttpInfo(remoteAddr = stream.peerAddr().unwrap())
                        if (builder.setHost) {
                            val host1 = req.uri().host().expect("no host in uri")
                            val port1 = req.uri().portU16().expect("no port in uri")
                            val host2 = RustAllocString.from("$host1:$port1")
                            req.headersMut().append("Host", HeaderValue.fromStr(host2.asStr()).unwrap())
                        }
                        var (sender, conn) = builder.handshake(TokioIo.new(stream))
                        spawn(when (val matchVal = conn) {
                            is Result.Err -> {
                                val err = matchVal.errValue()
                                error("$err")
                            }
                            else -> {}
                        })
                        var builder1 = Uri.builder()
                        if (req.method() == Method.CONNECT) {
                            builder1 = builder1.authority(RustAllocString.from("${req.uri().host().unwrap()}:${req.uri().portU16().unwrap()}"))
                        } else {
                            builder1 = builder1.pathAndQuery(
                                req
                                    .uri()
                                    .pathAndQuery()
                                    .cloned()
                                    .unwrapOr(PathAndQuery.fromStatic("/")),
                            )
                        }
                        req.uriMut() = builder1.build().unwrap()
                        val resp = sender.sendRequest(req)
                        resp.extensionsMut().insert(extra)
                        Result.Ok(resp)
                    }
                val (tx, rx) = channel()
                val thread = io.github.kotlinmania.rustlang.std.thread.builder.Builder.new().name((RustAllocString.from("tcp-server<" + "client_get_req_body_chunked_with_trailer" + ">")).asStr())
                thread.spawn({
                    var inc = server.accept().expect("accept").first
                    inc.setReadTimeout(Duration.fromSecs(5uL)).expect("set_read_timeout")
                    inc.setWriteTimeout(Duration.fromSecs(5uL)).expect("set_write_timeout")
                    val expected = RustAllocString.from("GET / HTTP/1.1\r\nhost: $addr\r\n\r\n")
                    val buf = MutableList(4096) { 0 }
                    var n = 0
                    while (n < buf.len() && n < expected.len()) {
                        n +=
                            run {
                                val matchVal1 = inc.read(buf.subList(n, buf.size))
                                when (matchVal1) { is Result.Ok<*, *> -> {
                                    val n1 = matchVal1.okValue()
                                    n1
                                }; is Result.Err<*, *> -> {
                                    val e = matchVal1.errValue()
                                    error("failed to read request, partially read = ${s(buf[0 until n])}, error: $e")
                                } }
                            }
                    }
                    check(s(buf[0 until n]) == expected)
                    inc.writeAll("HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n5\r\nhello\r\n0\r\nTrailer: value\r\n\r\n").expect("write_all")
                    tx.send(Result.Ok<Any?, Error>(Unit))
                }).expect("thread spawn")
                val rx1 = rx.expect("thread panicked")
                rt1.blockOn(tryJoin(res, rx1).mapOk({ r -> r.first })).map({ resp1 ->
                    val extra1 = resp1.extensionsMut().remove<HttpInfo>().expect("HttpConnector should set HttpInfo")
                    check(extra1.remoteAddr == addr)
                    resp1
                })
            }.expect("test")
        check(res1.status() == StatusCode.OK)
        val (body1, trailers) = rt.blockOn(concatWithTrailers(res1)).expect("body concat wait")
        val expectedResBody = Option.from("hello".encodeToByteArray()).unwrapOrDefault()
        check(body1.asRef() == expectedResBody)
    }

    @kotlin.test.Test
    public fun clientGetReqBodyChunkedWithMultipleTrailers() {
        tryInit()
        val rt = runtime()
        val res1 =
            run {
                val server = TcpListener.bind("127.0.0.1:0").expect("bind")
                val addr = server.localAddr().expect("local_addr")
                val rt1 = rt
                val body = BodyExt.boxed(Empty.new())
                var reqBuilder = Request.builder()
                run {
                    reqBuilder = reqBuilder.method(Method.GET)
                }
                run {
                    reqBuilder = reqBuilder.uri(RustAllocString.from("http://$addr/"))
                }
                val req = reqBuilder.body(body).expect("request builder")
                val res =
                    run {
                        open class Builder(
                            public var inner: Builder,
                            public var setHost: Boolean,
                            public var http09Responses: Boolean,
                        ) {
                            public open fun setHost(value: Boolean): Builder {
                                this.setHost = value
                                return this
                            }
            
                            public open fun http09Responses(value: Boolean): Builder {
                                this.http09Responses = value
                                this.inner.http09Responses(value)
                                return this
                            }
            
                            public open fun deref(): Builder = this.inner
            
                            public open fun derefMut(): Builder = this.inner
                        }
                        fun builderNew(): Builder = Builder(inner = builderNew(), setHost = true, http09Responses = false)
                        val builder = builderNew()
                        if (req.version() == Version.HTTP_09 && !builder.http09Responses) {
                            return Result.Err(Error.UnsupportedVersion)
                        }
                        if (req.version() == Version.HTTP_2) {
                            return Result.Err(Error.UnsupportedVersion)
                        }
                        val host = req.uri().host().okOr(Error.AbsoluteUriRequired)
                        val port = req.uri().portU16().unwrapOr(80)
                        val stream = TcpStream.connect(RustAllocString.from("$host:$port"))
                        val extra = HttpInfo(remoteAddr = stream.peerAddr().unwrap())
                        if (builder.setHost) {
                            val host1 = req.uri().host().expect("no host in uri")
                            val port1 = req.uri().portU16().expect("no port in uri")
                            val host2 = RustAllocString.from("$host1:$port1")
                            req.headersMut().append("Host", HeaderValue.fromStr(host2.asStr()).unwrap())
                        }
                        var (sender, conn) = builder.handshake(TokioIo.new(stream))
                        spawn(when (val matchVal = conn) {
                            is Result.Err -> {
                                val err = matchVal.errValue()
                                error("$err")
                            }
                            else -> {}
                        })
                        var builder1 = Uri.builder()
                        if (req.method() == Method.CONNECT) {
                            builder1 = builder1.authority(RustAllocString.from("${req.uri().host().unwrap()}:${req.uri().portU16().unwrap()}"))
                        } else {
                            builder1 = builder1.pathAndQuery(
                                req
                                    .uri()
                                    .pathAndQuery()
                                    .cloned()
                                    .unwrapOr(PathAndQuery.fromStatic("/")),
                            )
                        }
                        req.uriMut() = builder1.build().unwrap()
                        val resp = sender.sendRequest(req)
                        resp.extensionsMut().insert(extra)
                        Result.Ok(resp)
                    }
                val (tx, rx) = channel()
                val thread = io.github.kotlinmania.rustlang.std.thread.builder.Builder.new().name((RustAllocString.from("tcp-server<" + "client_get_req_body_chunked_with_multiple_trailers" + ">")).asStr())
                thread.spawn({
                    var inc = server.accept().expect("accept").first
                    inc.setReadTimeout(Duration.fromSecs(5uL)).expect("set_read_timeout")
                    inc.setWriteTimeout(Duration.fromSecs(5uL)).expect("set_write_timeout")
                    val expected = RustAllocString.from("GET / HTTP/1.1\r\nhost: $addr\r\n\r\n")
                    val buf = MutableList(4096) { 0 }
                    var n = 0
                    while (n < buf.len() && n < expected.len()) {
                        n +=
                            run {
                                val matchVal1 = inc.read(buf.subList(n, buf.size))
                                when (matchVal1) { is Result.Ok<*, *> -> {
                                    val n1 = matchVal1.okValue()
                                    n1
                                }; is Result.Err<*, *> -> {
                                    val e = matchVal1.errValue()
                                    error("failed to read request, partially read = ${s(buf[0 until n])}, error: $e")
                                } }
                            }
                    }
                    check(s(buf[0 until n]) == expected)
                    inc.writeAll("HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n5\r\nhello\r\n0\r\nTrailer: value\r\nanother-trainer: another-value\r\n\r\n").expect("write_all")
                    tx.send(Result.Ok<Any?, Error>(Unit))
                }).expect("thread spawn")
                val rx1 = rx.expect("thread panicked")
                rt1.blockOn(tryJoin(res, rx1).mapOk({ r -> r.first })).map({ resp1 ->
                    val extra1 = resp1.extensionsMut().remove<HttpInfo>().expect("HttpConnector should set HttpInfo")
                    check(extra1.remoteAddr == addr)
                    resp1
                })
            }.expect("test")
        check(res1.status() == StatusCode.OK)
        val (body1, trailers) = rt.blockOn(concatWithTrailers(res1)).expect("body concat wait")
        val expectedResBody = Option.from("hello".encodeToByteArray()).unwrapOrDefault()
        check(body1.asRef() == expectedResBody)
    }

    @kotlin.test.Test
    public fun clientPostReqBodyChunkedWithTrailer() {
        tryInit()
        val rt = runtime()
        val res1 =
            run {
                val server = TcpListener.bind("127.0.0.1:0").expect("bind")
                val addr = server.localAddr().expect("local_addr")
                val rt1 = rt
                val body = BodyExt.boxed(Empty.new())
                var reqBuilder = Request.builder()
                run {
                    reqBuilder = reqBuilder.method(Method.POST)
                }
                run {
                    reqBuilder = reqBuilder.uri(RustAllocString.from("http://$addr/"))
                }
                run {
                    reqBuilder = reqBuilder.header("trailer", "chunky-trailer")
                }
                run {
                    val (body1, trailers) = Pair((listOf(Result.Ok<Any?, Infallible>(Bytes.from("hello")))), HeaderMap.fromIter(Vec.from(listOf(Pair(HeaderName.fromStatic("chunky-trailer"), HeaderValue.fromStatic("header data")))).intoIter()))
                    body1 = BodyExt.boxed(StreamBodyWithTrailers.withTrailers(TryStreamExt.mapOk(body1, Frame.Data), trailers))
                }
                val req = reqBuilder.body(body).expect("request builder")
                val res =
                    run {
                        open class Builder(
                            public var inner: Builder,
                            public var setHost: Boolean,
                            public var http09Responses: Boolean,
                        ) {
                            public open fun setHost(value: Boolean): Builder {
                                this.setHost = value
                                return this
                            }
            
                            public open fun http09Responses(value: Boolean): Builder {
                                this.http09Responses = value
                                this.inner.http09Responses(value)
                                return this
                            }
            
                            public open fun deref(): Builder = this.inner
            
                            public open fun derefMut(): Builder = this.inner
                        }
                        fun builderNew(): Builder = Builder(inner = builderNew(), setHost = true, http09Responses = false)
                        val builder = builderNew()
                        if (req.version() == Version.HTTP_09 && !builder.http09Responses) {
                            return Result.Err(Error.UnsupportedVersion)
                        }
                        if (req.version() == Version.HTTP_2) {
                            return Result.Err(Error.UnsupportedVersion)
                        }
                        val host = req.uri().host().okOr(Error.AbsoluteUriRequired)
                        val port = req.uri().portU16().unwrapOr(80)
                        val stream = TcpStream.connect(RustAllocString.from("$host:$port"))
                        val extra = HttpInfo(remoteAddr = stream.peerAddr().unwrap())
                        if (builder.setHost) {
                            val host1 = req.uri().host().expect("no host in uri")
                            val port1 = req.uri().portU16().expect("no port in uri")
                            val host2 = RustAllocString.from("$host1:$port1")
                            req.headersMut().append("Host", HeaderValue.fromStr(host2.asStr()).unwrap())
                        }
                        var (sender, conn) = builder.handshake(TokioIo.new(stream))
                        spawn(when (val matchVal = conn) {
                            is Result.Err -> {
                                val err = matchVal.errValue()
                                error("$err")
                            }
                            else -> {}
                        })
                        var builder1 = Uri.builder()
                        if (req.method() == Method.CONNECT) {
                            builder1 = builder1.authority(RustAllocString.from("${req.uri().host().unwrap()}:${req.uri().portU16().unwrap()}"))
                        } else {
                            builder1 = builder1.pathAndQuery(
                                req
                                    .uri()
                                    .pathAndQuery()
                                    .cloned()
                                    .unwrapOr(PathAndQuery.fromStatic("/")),
                            )
                        }
                        req.uriMut() = builder1.build().unwrap()
                        val resp = sender.sendRequest(req)
                        resp.extensionsMut().insert(extra)
                        Result.Ok(resp)
                    }
                val (tx, rx) = channel()
                val thread = io.github.kotlinmania.rustlang.std.thread.builder.Builder.new().name((RustAllocString.from("tcp-server<" + "client_post_req_body_chunked_with_trailer" + ">")).asStr())
                thread.spawn({
                    var inc = server.accept().expect("accept").first
                    inc.setReadTimeout(Duration.fromSecs(5uL)).expect("set_read_timeout")
                    inc.setWriteTimeout(Duration.fromSecs(5uL)).expect("set_write_timeout")
                    val expected = RustAllocString.from("POST / HTTP/1.1\r\ntrailer: chunky-trailer\r\nhost: $addr\r\ntransfer-encoding: chunked\r\n\r\n5\r\nhello\r\n0\r\nchunky-trailer: header data\r\n\r\n")
                    val buf = MutableList(4096) { 0 }
                    var n = 0
                    while (n < buf.len() && n < expected.len()) {
                        n +=
                            run {
                                val matchVal1 = inc.read(buf.subList(n, buf.size))
                                when (matchVal1) { is Result.Ok<*, *> -> {
                                    val n1 = matchVal1.okValue()
                                    n1
                                }; is Result.Err<*, *> -> {
                                    val e = matchVal1.errValue()
                                    error("failed to read request, partially read = ${s(buf[0 until n])}, error: $e")
                                } }
                            }
                    }
                    check(s(buf[0 until n]) == expected)
                    inc.writeAll(REPLY_OK).expect("write_all")
                    tx.send(Result.Ok<Any?, Error>(Unit))
                }).expect("thread spawn")
                val rx1 = rx.expect("thread panicked")
                rt1.blockOn(tryJoin(res, rx1).mapOk({ r -> r.first })).map({ resp1 ->
                    val extra1 = resp1.extensionsMut().remove<HttpInfo>().expect("HttpConnector should set HttpInfo")
                    check(extra1.remoteAddr == addr)
                    resp1
                })
            }.expect("test")
        check(res1.status() == StatusCode.OK)
        val (body2, trailers1) = rt.blockOn(concatWithTrailers(res1)).expect("body concat wait")
        val expectedResBody = Option.from(null).unwrapOrDefault()
        check(body2.asRef() == expectedResBody)
    }

    @kotlin.test.Test
    public fun clientPostReqBodyChunkedWithTrailerTitlecase() {
        tryInit()
        val rt = runtime()
        val res1 =
            run {
                val server = TcpListener.bind("127.0.0.1:0").expect("bind")
                val addr = server.localAddr().expect("local_addr")
                val rt1 = rt
                val body = BodyExt.boxed(Empty.new())
                var reqBuilder = Request.builder()
                run {
                    reqBuilder = reqBuilder.method(Method.POST)
                }
                run {
                    reqBuilder = reqBuilder.uri(RustAllocString.from("http://$addr/"))
                }
                run {
                    reqBuilder = reqBuilder.header("trailer", "Chunky-Trailer")
                }
                run {
                    val (body1, trailers) = Pair((listOf(Result.Ok<Any?, Infallible>(Bytes.from("hello")))), HeaderMap.fromIter(Vec.from(listOf(Pair(HeaderName.fromStatic("chunky-trailer"), HeaderValue.fromStatic("header data")))).intoIter()))
                    body1 = BodyExt.boxed(StreamBodyWithTrailers.withTrailers(TryStreamExt.mapOk(body1, Frame.Data), trailers))
                }
                val req = reqBuilder.body(body).expect("request builder")
                val res =
                    run {
                        open class Builder(
                            public var inner: Builder,
                            public var setHost: Boolean,
                            public var http09Responses: Boolean,
                        ) {
                            public open fun setHost(value: Boolean): Builder {
                                this.setHost = value
                                return this
                            }
            
                            public open fun http09Responses(value: Boolean): Builder {
                                this.http09Responses = value
                                this.inner.http09Responses(value)
                                return this
                            }
            
                            public open fun deref(): Builder = this.inner
            
                            public open fun derefMut(): Builder = this.inner
                        }
                        fun builderNew(): Builder = Builder(inner = builderNew(), setHost = true, http09Responses = false)
                        val builder = builderNew()
                        if (req.version() == Version.HTTP_09 && !builder.http09Responses) {
                            return Result.Err(Error.UnsupportedVersion)
                        }
                        if (req.version() == Version.HTTP_2) {
                            return Result.Err(Error.UnsupportedVersion)
                        }
                        val host = req.uri().host().okOr(Error.AbsoluteUriRequired)
                        val port = req.uri().portU16().unwrapOr(80)
                        val stream = TcpStream.connect(RustAllocString.from("$host:$port"))
                        val extra = HttpInfo(remoteAddr = stream.peerAddr().unwrap())
                        if (builder.setHost) {
                            val host1 = req.uri().host().expect("no host in uri")
                            val port1 = req.uri().portU16().expect("no port in uri")
                            val host2 = RustAllocString.from("$host1:$port1")
                            req.headersMut().append("Host", HeaderValue.fromStr(host2.asStr()).unwrap())
                        }
                        var (sender, conn) = builder.handshake(TokioIo.new(stream))
                        spawn(when (val matchVal = conn) {
                            is Result.Err -> {
                                val err = matchVal.errValue()
                                error("$err")
                            }
                            else -> {}
                        })
                        var builder1 = Uri.builder()
                        if (req.method() == Method.CONNECT) {
                            builder1 = builder1.authority(RustAllocString.from("${req.uri().host().unwrap()}:${req.uri().portU16().unwrap()}"))
                        } else {
                            builder1 = builder1.pathAndQuery(
                                req
                                    .uri()
                                    .pathAndQuery()
                                    .cloned()
                                    .unwrapOr(PathAndQuery.fromStatic("/")),
                            )
                        }
                        req.uriMut() = builder1.build().unwrap()
                        val resp = sender.sendRequest(req)
                        resp.extensionsMut().insert(extra)
                        Result.Ok(resp)
                    }
                val (tx, rx) = channel()
                val thread = io.github.kotlinmania.rustlang.std.thread.builder.Builder.new().name((RustAllocString.from("tcp-server<" + "client_post_req_body_chunked_with_trailer_titlecase" + ">")).asStr())
                thread.spawn({
                    var inc = server.accept().expect("accept").first
                    inc.setReadTimeout(Duration.fromSecs(5uL)).expect("set_read_timeout")
                    inc.setWriteTimeout(Duration.fromSecs(5uL)).expect("set_write_timeout")
                    val expected = RustAllocString.from("POST / HTTP/1.1\r\ntrailer: Chunky-Trailer\r\nhost: $addr\r\ntransfer-encoding: chunked\r\n\r\n5\r\nhello\r\n0\r\nchunky-trailer: header data\r\n\r\n")
                    val buf = MutableList(4096) { 0 }
                    var n = 0
                    while (n < buf.len() && n < expected.len()) {
                        n +=
                            run {
                                val matchVal1 = inc.read(buf.subList(n, buf.size))
                                when (matchVal1) { is Result.Ok<*, *> -> {
                                    val n1 = matchVal1.okValue()
                                    n1
                                }; is Result.Err<*, *> -> {
                                    val e = matchVal1.errValue()
                                    error("failed to read request, partially read = ${s(buf[0 until n])}, error: $e")
                                } }
                            }
                    }
                    check(s(buf[0 until n]) == expected)
                    inc.writeAll(REPLY_OK).expect("write_all")
                    tx.send(Result.Ok<Any?, Error>(Unit))
                }).expect("thread spawn")
                val rx1 = rx.expect("thread panicked")
                rt1.blockOn(tryJoin(res, rx1).mapOk({ r -> r.first })).map({ resp1 ->
                    val extra1 = resp1.extensionsMut().remove<HttpInfo>().expect("HttpConnector should set HttpInfo")
                    check(extra1.remoteAddr == addr)
                    resp1
                })
            }.expect("test")
        check(res1.status() == StatusCode.OK)
        val (body2, trailers1) = rt.blockOn(concatWithTrailers(res1)).expect("body concat wait")
        val expectedResBody = Option.from(null).unwrapOrDefault()
        check(body2.asRef() == expectedResBody)
    }

    @kotlin.test.Test
    public fun clientResBodyChunkedWithTrailer() {
        tryInit()
        val rt = runtime()
        val res1 =
            run {
                val server = TcpListener.bind("127.0.0.1:0").expect("bind")
                val addr = server.localAddr().expect("local_addr")
                val rt1 = rt
                val body = BodyExt.boxed(Empty.new())
                var reqBuilder = Request.builder()
                run {
                    reqBuilder = reqBuilder.method(Method.GET)
                }
                run {
                    reqBuilder = reqBuilder.uri(RustAllocString.from("http://$addr/"))
                }
                run {
                    reqBuilder = reqBuilder.header("te", "trailers")
                }
                val req = reqBuilder.body(body).expect("request builder")
                val res =
                    run {
                        open class Builder(
                            public var inner: Builder,
                            public var setHost: Boolean,
                            public var http09Responses: Boolean,
                        ) {
                            public open fun setHost(value: Boolean): Builder {
                                this.setHost = value
                                return this
                            }
            
                            public open fun http09Responses(value: Boolean): Builder {
                                this.http09Responses = value
                                this.inner.http09Responses(value)
                                return this
                            }
            
                            public open fun deref(): Builder = this.inner
            
                            public open fun derefMut(): Builder = this.inner
                        }
                        fun builderNew(): Builder = Builder(inner = builderNew(), setHost = true, http09Responses = false)
                        val builder = builderNew()
                        if (req.version() == Version.HTTP_09 && !builder.http09Responses) {
                            return Result.Err(Error.UnsupportedVersion)
                        }
                        if (req.version() == Version.HTTP_2) {
                            return Result.Err(Error.UnsupportedVersion)
                        }
                        val host = req.uri().host().okOr(Error.AbsoluteUriRequired)
                        val port = req.uri().portU16().unwrapOr(80)
                        val stream = TcpStream.connect(RustAllocString.from("$host:$port"))
                        val extra = HttpInfo(remoteAddr = stream.peerAddr().unwrap())
                        if (builder.setHost) {
                            val host1 = req.uri().host().expect("no host in uri")
                            val port1 = req.uri().portU16().expect("no port in uri")
                            val host2 = RustAllocString.from("$host1:$port1")
                            req.headersMut().append("Host", HeaderValue.fromStr(host2.asStr()).unwrap())
                        }
                        var (sender, conn) = builder.handshake(TokioIo.new(stream))
                        spawn(when (val matchVal = conn) {
                            is Result.Err -> {
                                val err = matchVal.errValue()
                                error("$err")
                            }
                            else -> {}
                        })
                        var builder1 = Uri.builder()
                        if (req.method() == Method.CONNECT) {
                            builder1 = builder1.authority(RustAllocString.from("${req.uri().host().unwrap()}:${req.uri().portU16().unwrap()}"))
                        } else {
                            builder1 = builder1.pathAndQuery(
                                req
                                    .uri()
                                    .pathAndQuery()
                                    .cloned()
                                    .unwrapOr(PathAndQuery.fromStatic("/")),
                            )
                        }
                        req.uriMut() = builder1.build().unwrap()
                        val resp = sender.sendRequest(req)
                        resp.extensionsMut().insert(extra)
                        Result.Ok(resp)
                    }
                val (tx, rx) = channel()
                val thread = io.github.kotlinmania.rustlang.std.thread.builder.Builder.new().name((RustAllocString.from("tcp-server<" + "client_res_body_chunked_with_trailer" + ">")).asStr())
                thread.spawn({
                    var inc = server.accept().expect("accept").first
                    inc.setReadTimeout(Duration.fromSecs(5uL)).expect("set_read_timeout")
                    inc.setWriteTimeout(Duration.fromSecs(5uL)).expect("set_write_timeout")
                    val expected = RustAllocString.from("GET / HTTP/1.1\r\nte: trailers\r\nhost: $addr\r\n\r\n")
                    val buf = MutableList(4096) { 0 }
                    var n = 0
                    while (n < buf.len() && n < expected.len()) {
                        n +=
                            run {
                                val matchVal1 = inc.read(buf.subList(n, buf.size))
                                when (matchVal1) { is Result.Ok<*, *> -> {
                                    val n1 = matchVal1.okValue()
                                    n1
                                }; is Result.Err<*, *> -> {
                                    val e = matchVal1.errValue()
                                    error("failed to read request, partially read = ${s(buf[0 until n])}, error: $e")
                                } }
                            }
                    }
                    check(s(buf[0 until n]) == expected)
                    inc.writeAll("HTTP/1.1 200 OK\r\ntransfer-encoding: chunked\r\ntrailer: chunky-trailer\r\n\r\n5\r\nhello\r\n0\r\nchunky-trailer: header data\r\n\r\n").expect("write_all")
                    tx.send(Result.Ok<Any?, Error>(Unit))
                }).expect("thread spawn")
                val rx1 = rx.expect("thread panicked")
                rt1.blockOn(tryJoin(res, rx1).mapOk({ r -> r.first })).map({ resp1 ->
                    val extra1 = resp1.extensionsMut().remove<HttpInfo>().expect("HttpConnector should set HttpInfo")
                    check(extra1.remoteAddr == addr)
                    resp1
                })
            }.expect("test")
        check(res1.status() == StatusCode.OK)
        check((res1.headers().get("Transfer-Encoding") ?: error("response header '\"Transfer-Encoding\"'")) == "chunked")
        val (body1, trailers) = rt.blockOn(concatWithTrailers(res1)).expect("body concat wait")
        val expectedResBody = Option.from("hello".encodeToByteArray()).unwrapOrDefault()
        check(body1.asRef() == expectedResBody)
        check((trailers
            .asRef()
            .expect("trailers is None")
            .get("chunky-trailer") ?: error("trailer header '\"chunky-trailer\"'")) == "header data")
    }

    @kotlin.test.Test
    public fun clientResBodyChunkedWithTrailerTitlecase() {
        tryInit()
        val rt = runtime()
        val res1 =
            run {
                val server = TcpListener.bind("127.0.0.1:0").expect("bind")
                val addr = server.localAddr().expect("local_addr")
                val rt1 = rt
                val body = BodyExt.boxed(Empty.new())
                var reqBuilder = Request.builder()
                run {
                    reqBuilder = reqBuilder.method(Method.GET)
                }
                run {
                    reqBuilder = reqBuilder.uri(RustAllocString.from("http://$addr/"))
                }
                run {
                    reqBuilder = reqBuilder.header("te", "trailers")
                }
                val req = reqBuilder.body(body).expect("request builder")
                val res =
                    run {
                        open class Builder(
                            public var inner: Builder,
                            public var setHost: Boolean,
                            public var http09Responses: Boolean,
                        ) {
                            public open fun setHost(value: Boolean): Builder {
                                this.setHost = value
                                return this
                            }
            
                            public open fun http09Responses(value: Boolean): Builder {
                                this.http09Responses = value
                                this.inner.http09Responses(value)
                                return this
                            }
            
                            public open fun deref(): Builder = this.inner
            
                            public open fun derefMut(): Builder = this.inner
                        }
                        fun builderNew(): Builder = Builder(inner = builderNew(), setHost = true, http09Responses = false)
                        val builder = builderNew()
                        if (req.version() == Version.HTTP_09 && !builder.http09Responses) {
                            return Result.Err(Error.UnsupportedVersion)
                        }
                        if (req.version() == Version.HTTP_2) {
                            return Result.Err(Error.UnsupportedVersion)
                        }
                        val host = req.uri().host().okOr(Error.AbsoluteUriRequired)
                        val port = req.uri().portU16().unwrapOr(80)
                        val stream = TcpStream.connect(RustAllocString.from("$host:$port"))
                        val extra = HttpInfo(remoteAddr = stream.peerAddr().unwrap())
                        if (builder.setHost) {
                            val host1 = req.uri().host().expect("no host in uri")
                            val port1 = req.uri().portU16().expect("no port in uri")
                            val host2 = RustAllocString.from("$host1:$port1")
                            req.headersMut().append("Host", HeaderValue.fromStr(host2.asStr()).unwrap())
                        }
                        var (sender, conn) = builder.handshake(TokioIo.new(stream))
                        spawn(when (val matchVal = conn) {
                            is Result.Err -> {
                                val err = matchVal.errValue()
                                error("$err")
                            }
                            else -> {}
                        })
                        var builder1 = Uri.builder()
                        if (req.method() == Method.CONNECT) {
                            builder1 = builder1.authority(RustAllocString.from("${req.uri().host().unwrap()}:${req.uri().portU16().unwrap()}"))
                        } else {
                            builder1 = builder1.pathAndQuery(
                                req
                                    .uri()
                                    .pathAndQuery()
                                    .cloned()
                                    .unwrapOr(PathAndQuery.fromStatic("/")),
                            )
                        }
                        req.uriMut() = builder1.build().unwrap()
                        val resp = sender.sendRequest(req)
                        resp.extensionsMut().insert(extra)
                        Result.Ok(resp)
                    }
                val (tx, rx) = channel()
                val thread = io.github.kotlinmania.rustlang.std.thread.builder.Builder.new().name((RustAllocString.from("tcp-server<" + "client_res_body_chunked_with_trailer_titlecase" + ">")).asStr())
                thread.spawn({
                    var inc = server.accept().expect("accept").first
                    inc.setReadTimeout(Duration.fromSecs(5uL)).expect("set_read_timeout")
                    inc.setWriteTimeout(Duration.fromSecs(5uL)).expect("set_write_timeout")
                    val expected = RustAllocString.from("GET / HTTP/1.1\r\nte: trailers\r\nhost: $addr\r\n\r\n")
                    val buf = MutableList(4096) { 0 }
                    var n = 0
                    while (n < buf.len() && n < expected.len()) {
                        n +=
                            run {
                                val matchVal1 = inc.read(buf.subList(n, buf.size))
                                when (matchVal1) { is Result.Ok<*, *> -> {
                                    val n1 = matchVal1.okValue()
                                    n1
                                }; is Result.Err<*, *> -> {
                                    val e = matchVal1.errValue()
                                    error("failed to read request, partially read = ${s(buf[0 until n])}, error: $e")
                                } }
                            }
                    }
                    check(s(buf[0 until n]) == expected)
                    inc.writeAll("HTTP/1.1 200 OK\r\ntransfer-encoding: chunked\r\ntrailer: Chunky-Trailer\r\n\r\n5\r\nhello\r\n0\r\nchunky-trailer: header data\r\n\r\n").expect("write_all")
                    tx.send(Result.Ok<Any?, Error>(Unit))
                }).expect("thread spawn")
                val rx1 = rx.expect("thread panicked")
                rt1.blockOn(tryJoin(res, rx1).mapOk({ r -> r.first })).map({ resp1 ->
                    val extra1 = resp1.extensionsMut().remove<HttpInfo>().expect("HttpConnector should set HttpInfo")
                    check(extra1.remoteAddr == addr)
                    resp1
                })
            }.expect("test")
        check(res1.status() == StatusCode.OK)
        check((res1.headers().get("Transfer-Encoding") ?: error("response header '\"Transfer-Encoding\"'")) == "chunked")
        val (body1, trailers) = rt.blockOn(concatWithTrailers(res1)).expect("body concat wait")
        val expectedResBody = Option.from("hello".encodeToByteArray()).unwrapOrDefault()
        check(body1.asRef() == expectedResBody)
        check((trailers
            .asRef()
            .expect("trailers is None")
            .get("chunky-trailer") ?: error("trailer header '\"chunky-trailer\"'")) == "header data")
    }

    @kotlin.test.Test
    public fun clientResBodyChunkedWithPathologicalTrailers() {
        tryInit()
        val rt = runtime()
        val res1 =
            run {
                val server = TcpListener.bind("127.0.0.1:0").expect("bind")
                val addr = server.localAddr().expect("local_addr")
                val rt1 = rt
                val body = BodyExt.boxed(Empty.new())
                var reqBuilder = Request.builder()
                run {
                    reqBuilder = reqBuilder.method(Method.GET)
                }
                run {
                    reqBuilder = reqBuilder.uri(RustAllocString.from("http://$addr/"))
                }
                run {
                    reqBuilder = reqBuilder.header("te", "trailers")
                }
                val req = reqBuilder.body(body).expect("request builder")
                val res =
                    run {
                        open class Builder(
                            public var inner: Builder,
                            public var setHost: Boolean,
                            public var http09Responses: Boolean,
                        ) {
                            public open fun setHost(value: Boolean): Builder {
                                this.setHost = value
                                return this
                            }
            
                            public open fun http09Responses(value: Boolean): Builder {
                                this.http09Responses = value
                                this.inner.http09Responses(value)
                                return this
                            }
            
                            public open fun deref(): Builder = this.inner
            
                            public open fun derefMut(): Builder = this.inner
                        }
                        fun builderNew(): Builder = Builder(inner = builderNew(), setHost = true, http09Responses = false)
                        val builder = builderNew()
                        if (req.version() == Version.HTTP_09 && !builder.http09Responses) {
                            return Result.Err(Error.UnsupportedVersion)
                        }
                        if (req.version() == Version.HTTP_2) {
                            return Result.Err(Error.UnsupportedVersion)
                        }
                        val host = req.uri().host().okOr(Error.AbsoluteUriRequired)
                        val port = req.uri().portU16().unwrapOr(80)
                        val stream = TcpStream.connect(RustAllocString.from("$host:$port"))
                        val extra = HttpInfo(remoteAddr = stream.peerAddr().unwrap())
                        if (builder.setHost) {
                            val host1 = req.uri().host().expect("no host in uri")
                            val port1 = req.uri().portU16().expect("no port in uri")
                            val host2 = RustAllocString.from("$host1:$port1")
                            req.headersMut().append("Host", HeaderValue.fromStr(host2.asStr()).unwrap())
                        }
                        var (sender, conn) = builder.handshake(TokioIo.new(stream))
                        spawn(when (val matchVal = conn) {
                            is Result.Err -> {
                                val err = matchVal.errValue()
                                error("$err")
                            }
                            else -> {}
                        })
                        var builder1 = Uri.builder()
                        if (req.method() == Method.CONNECT) {
                            builder1 = builder1.authority(RustAllocString.from("${req.uri().host().unwrap()}:${req.uri().portU16().unwrap()}"))
                        } else {
                            builder1 = builder1.pathAndQuery(
                                req
                                    .uri()
                                    .pathAndQuery()
                                    .cloned()
                                    .unwrapOr(PathAndQuery.fromStatic("/")),
                            )
                        }
                        req.uriMut() = builder1.build().unwrap()
                        val resp = sender.sendRequest(req)
                        resp.extensionsMut().insert(extra)
                        Result.Ok(resp)
                    }
                val (tx, rx) = channel()
                val thread = io.github.kotlinmania.rustlang.std.thread.builder.Builder.new().name((RustAllocString.from("tcp-server<" + "client_res_body_chunked_with_pathological_trailers" + ">")).asStr())
                thread.spawn({
                    var inc = server.accept().expect("accept").first
                    inc.setReadTimeout(Duration.fromSecs(5uL)).expect("set_read_timeout")
                    inc.setWriteTimeout(Duration.fromSecs(5uL)).expect("set_write_timeout")
                    val expected = RustAllocString.from("GET / HTTP/1.1\r\nte: trailers\r\nhost: $addr\r\n\r\n")
                    val buf = MutableList(4096) { 0 }
                    var n = 0
                    while (n < buf.len() && n < expected.len()) {
                        n +=
                            run {
                                val matchVal1 = inc.read(buf.subList(n, buf.size))
                                when (matchVal1) { is Result.Ok<*, *> -> {
                                    val n1 = matchVal1.okValue()
                                    n1
                                }; is Result.Err<*, *> -> {
                                    val e = matchVal1.errValue()
                                    error("failed to read request, partially read = ${s(buf[0 until n])}, error: $e")
                                } }
                            }
                    }
                    check(s(buf[0 until n]) == expected)
                    inc.writeAll("HTTP/1.1 200 OK\r\ntransfer-encoding: chunked\r\ntrailer: chunky-trailer1, chunky-trailer2, chunky-trailer3, chunky-trailer4, chunky-trailer5\r\n\r\n5\r\nhello\r\n0\r\nchunky-trailer1: header data1\r\nchunky-trailer2: header data2\r\nchunky-trailer3: header data3\r\nchunky-trailer4: header data4\r\nchunky-trailer5: header data5\r\nsneaky-trailer: not in trailer header\r\ntransfer-encoding: chunked\r\ncontent-length: 5\r\ntrailer: foo\r\n\r\n").expect("write_all")
                    tx.send(Result.Ok<Any?, Error>(Unit))
                }).expect("thread spawn")
                val rx1 = rx.expect("thread panicked")
                rt1.blockOn(tryJoin(res, rx1).mapOk({ r -> r.first })).map({ resp1 ->
                    val extra1 = resp1.extensionsMut().remove<HttpInfo>().expect("HttpConnector should set HttpInfo")
                    check(extra1.remoteAddr == addr)
                    resp1
                })
            }.expect("test")
        check(res1.status() == StatusCode.OK)
        check((res1.headers().get("Transfer-Encoding") ?: error("response header '\"Transfer-Encoding\"'")) == "chunked")
        val (body1, trailers) = rt.blockOn(concatWithTrailers(res1)).expect("body concat wait")
        val expectedResBody = Option.from("hello".encodeToByteArray()).unwrapOrDefault()
        check(body1.asRef() == expectedResBody)
        check((trailers
            .asRef()
            .expect("trailers is None")
            .get("chunky-trailer1") ?: error("trailer header '\"chunky-trailer1\"'")) == "header data1")
        check((trailers
            .asRef()
            .expect("trailers is None")
            .get("chunky-trailer2") ?: error("trailer header '\"chunky-trailer2\"'")) == "header data2")
        check((trailers
            .asRef()
            .expect("trailers is None")
            .get("chunky-trailer3") ?: error("trailer header '\"chunky-trailer3\"'")) == "header data3")
        check((trailers
            .asRef()
            .expect("trailers is None")
            .get("chunky-trailer4") ?: error("trailer header '\"chunky-trailer4\"'")) == "header data4")
        check((trailers
            .asRef()
            .expect("trailers is None")
            .get("chunky-trailer5") ?: error("trailer header '\"chunky-trailer5\"'")) == "header data5")
        check((trailers
            .asRef()
            .expect("trailers is None")
            .get("sneaky-trailer") ?: error("trailer header '\"sneaky-trailer\"'")) == "not in trailer header")
        check((trailers
            .asRef()
            .expect("trailers is None")
            .get("transfer-encoding") ?: error("trailer header '\"transfer-encoding\"'")) == "chunked")
        check((trailers
            .asRef()
            .expect("trailers is None")
            .get("content-length") ?: error("trailer header '\"content-length\"'")) == "5")
        check((trailers
            .asRef()
            .expect("trailers is None")
            .get("trailer") ?: error("trailer header '\"trailer\"'")) == "foo")
    }

    @kotlin.test.Test
    public fun clientGetReqBodySized() {
        tryInit()
        val rt = runtime()
        val res1 =
            run {
                val server = TcpListener.bind("127.0.0.1:0").expect("bind")
                val addr = server.localAddr().expect("local_addr")
                val rt1 = rt
                var body = BodyExt.boxed(Empty.new())
                var reqBuilder = Request.builder()
                run {
                    reqBuilder = reqBuilder.method(Method.GET)
                }
                run {
                    reqBuilder = reqBuilder.uri(RustAllocString.from("http://$addr/"))
                }
                run {
                    reqBuilder = reqBuilder.header("Content-Length", "5")
                }
                run {
                    body = BodyExt.boxed(StreamBody.new(TryStreamExt.mapOk((listOf(Result.Ok<Any?, Infallible>(Bytes.from("hello")))), Frame.Data)))
                }
                val req = reqBuilder.body(body).expect("request builder")
                val res =
                    run {
                        open class Builder(
                            public var inner: Builder,
                            public var setHost: Boolean,
                            public var http09Responses: Boolean,
                        ) {
                            public open fun setHost(value: Boolean): Builder {
                                this.setHost = value
                                return this
                            }
            
                            public open fun http09Responses(value: Boolean): Builder {
                                this.http09Responses = value
                                this.inner.http09Responses(value)
                                return this
                            }
            
                            public open fun deref(): Builder = this.inner
            
                            public open fun derefMut(): Builder = this.inner
                        }
                        fun builderNew(): Builder = Builder(inner = builderNew(), setHost = true, http09Responses = false)
                        val builder = builderNew()
                        if (req.version() == Version.HTTP_09 && !builder.http09Responses) {
                            return Result.Err(Error.UnsupportedVersion)
                        }
                        if (req.version() == Version.HTTP_2) {
                            return Result.Err(Error.UnsupportedVersion)
                        }
                        val host = req.uri().host().okOr(Error.AbsoluteUriRequired)
                        val port = req.uri().portU16().unwrapOr(80)
                        val stream = TcpStream.connect(RustAllocString.from("$host:$port"))
                        val extra = HttpInfo(remoteAddr = stream.peerAddr().unwrap())
                        if (builder.setHost) {
                            val host1 = req.uri().host().expect("no host in uri")
                            val port1 = req.uri().portU16().expect("no port in uri")
                            val host2 = RustAllocString.from("$host1:$port1")
                            req.headersMut().append("Host", HeaderValue.fromStr(host2.asStr()).unwrap())
                        }
                        var (sender, conn) = builder.handshake(TokioIo.new(stream))
                        spawn(when (val matchVal = conn) {
                            is Result.Err -> {
                                val err = matchVal.errValue()
                                error("$err")
                            }
                            else -> {}
                        })
                        var builder1 = Uri.builder()
                        if (req.method() == Method.CONNECT) {
                            builder1 = builder1.authority(RustAllocString.from("${req.uri().host().unwrap()}:${req.uri().portU16().unwrap()}"))
                        } else {
                            builder1 = builder1.pathAndQuery(
                                req
                                    .uri()
                                    .pathAndQuery()
                                    .cloned()
                                    .unwrapOr(PathAndQuery.fromStatic("/")),
                            )
                        }
                        req.uriMut() = builder1.build().unwrap()
                        val resp = sender.sendRequest(req)
                        resp.extensionsMut().insert(extra)
                        Result.Ok(resp)
                    }
                val (tx, rx) = channel()
                val thread = io.github.kotlinmania.rustlang.std.thread.builder.Builder.new().name((RustAllocString.from("tcp-server<" + "client_get_req_body_sized" + ">")).asStr())
                thread.spawn({
                    var inc = server.accept().expect("accept").first
                    inc.setReadTimeout(Duration.fromSecs(5uL)).expect("set_read_timeout")
                    inc.setWriteTimeout(Duration.fromSecs(5uL)).expect("set_write_timeout")
                    val expected = RustAllocString.from("GET / HTTP/1.1\r\ncontent-length: 5\r\nhost: $addr\r\n\r\nhello")
                    val buf = MutableList(4096) { 0 }
                    var n = 0
                    while (n < buf.len() && n < expected.len()) {
                        n +=
                            run {
                                val matchVal1 = inc.read(buf.subList(n, buf.size))
                                when (matchVal1) { is Result.Ok<*, *> -> {
                                    val n1 = matchVal1.okValue()
                                    n1
                                }; is Result.Err<*, *> -> {
                                    val e = matchVal1.errValue()
                                    error("failed to read request, partially read = ${s(buf[0 until n])}, error: $e")
                                } }
                            }
                    }
                    check(s(buf[0 until n]) == expected)
                    inc.writeAll(REPLY_OK).expect("write_all")
                    tx.send(Result.Ok<Any?, Error>(Unit))
                }).expect("thread spawn")
                val rx1 = rx.expect("thread panicked")
                rt1.blockOn(tryJoin(res, rx1).mapOk({ r -> r.first })).map({ resp1 ->
                    val extra1 = resp1.extensionsMut().remove<HttpInfo>().expect("HttpConnector should set HttpInfo")
                    check(extra1.remoteAddr == addr)
                    resp1
                })
            }.expect("test")
        check(res1.status() == StatusCode.OK)
        val (body1, trailers) = rt.blockOn(concatWithTrailers(res1)).expect("body concat wait")
        val expectedResBody = Option.from(null).unwrapOrDefault()
        check(body1.asRef() == expectedResBody)
    }

    @kotlin.test.Test
    public fun clientGetReqBodyUnknown() {
        tryInit()
        val rt = runtime()
        val res1 =
            run {
                val server = TcpListener.bind("127.0.0.1:0").expect("bind")
                val addr = server.localAddr().expect("local_addr")
                val rt1 = rt
                var body = BodyExt.boxed(Empty.new())
                var reqBuilder = Request.builder()
                run {
                    reqBuilder = reqBuilder.method(Method.GET)
                }
                run {
                    reqBuilder = reqBuilder.uri(RustAllocString.from("http://$addr/"))
                }
                run {
                    body = BodyExt.boxed(StreamBody.new(TryStreamExt.mapOk((listOf(Result.Ok<Any?, Infallible>(Bytes.from("hello")))), Frame.Data)))
                }
                val req = reqBuilder.body(body).expect("request builder")
                val res =
                    run {
                        open class Builder(
                            public var inner: Builder,
                            public var setHost: Boolean,
                            public var http09Responses: Boolean,
                        ) {
                            public open fun setHost(value: Boolean): Builder {
                                this.setHost = value
                                return this
                            }
            
                            public open fun http09Responses(value: Boolean): Builder {
                                this.http09Responses = value
                                this.inner.http09Responses(value)
                                return this
                            }
            
                            public open fun deref(): Builder = this.inner
            
                            public open fun derefMut(): Builder = this.inner
                        }
                        fun builderNew(): Builder = Builder(inner = builderNew(), setHost = true, http09Responses = false)
                        val builder = builderNew()
                        if (req.version() == Version.HTTP_09 && !builder.http09Responses) {
                            return Result.Err(Error.UnsupportedVersion)
                        }
                        if (req.version() == Version.HTTP_2) {
                            return Result.Err(Error.UnsupportedVersion)
                        }
                        val host = req.uri().host().okOr(Error.AbsoluteUriRequired)
                        val port = req.uri().portU16().unwrapOr(80)
                        val stream = TcpStream.connect(RustAllocString.from("$host:$port"))
                        val extra = HttpInfo(remoteAddr = stream.peerAddr().unwrap())
                        if (builder.setHost) {
                            val host1 = req.uri().host().expect("no host in uri")
                            val port1 = req.uri().portU16().expect("no port in uri")
                            val host2 = RustAllocString.from("$host1:$port1")
                            req.headersMut().append("Host", HeaderValue.fromStr(host2.asStr()).unwrap())
                        }
                        var (sender, conn) = builder.handshake(TokioIo.new(stream))
                        spawn(when (val matchVal = conn) {
                            is Result.Err -> {
                                val err = matchVal.errValue()
                                error("$err")
                            }
                            else -> {}
                        })
                        var builder1 = Uri.builder()
                        if (req.method() == Method.CONNECT) {
                            builder1 = builder1.authority(RustAllocString.from("${req.uri().host().unwrap()}:${req.uri().portU16().unwrap()}"))
                        } else {
                            builder1 = builder1.pathAndQuery(
                                req
                                    .uri()
                                    .pathAndQuery()
                                    .cloned()
                                    .unwrapOr(PathAndQuery.fromStatic("/")),
                            )
                        }
                        req.uriMut() = builder1.build().unwrap()
                        val resp = sender.sendRequest(req)
                        resp.extensionsMut().insert(extra)
                        Result.Ok(resp)
                    }
                val (tx, rx) = channel()
                val thread = io.github.kotlinmania.rustlang.std.thread.builder.Builder.new().name((RustAllocString.from("tcp-server<" + "client_get_req_body_unknown" + ">")).asStr())
                thread.spawn({
                    var inc = server.accept().expect("accept").first
                    inc.setReadTimeout(Duration.fromSecs(5uL)).expect("set_read_timeout")
                    inc.setWriteTimeout(Duration.fromSecs(5uL)).expect("set_write_timeout")
                    val expected = RustAllocString.from("GET / HTTP/1.1\r\nhost: $addr\r\n\r\n")
                    val buf = MutableList(4096) { 0 }
                    var n = 0
                    while (n < buf.len() && n < expected.len()) {
                        n +=
                            run {
                                val matchVal1 = inc.read(buf.subList(n, buf.size))
                                when (matchVal1) { is Result.Ok<*, *> -> {
                                    val n1 = matchVal1.okValue()
                                    n1
                                }; is Result.Err<*, *> -> {
                                    val e = matchVal1.errValue()
                                    error("failed to read request, partially read = ${s(buf[0 until n])}, error: $e")
                                } }
                            }
                    }
                    check(s(buf[0 until n]) == expected)
                    inc.writeAll(REPLY_OK).expect("write_all")
                    tx.send(Result.Ok<Any?, Error>(Unit))
                }).expect("thread spawn")
                val rx1 = rx.expect("thread panicked")
                rt1.blockOn(tryJoin(res, rx1).mapOk({ r -> r.first })).map({ resp1 ->
                    val extra1 = resp1.extensionsMut().remove<HttpInfo>().expect("HttpConnector should set HttpInfo")
                    check(extra1.remoteAddr == addr)
                    resp1
                })
            }.expect("test")
        check(res1.status() == StatusCode.OK)
        val (body1, trailers) = rt.blockOn(concatWithTrailers(res1)).expect("body concat wait")
        val expectedResBody = Option.from(null).unwrapOrDefault()
        check(body1.asRef() == expectedResBody)
    }

    @kotlin.test.Test
    public fun clientGetReqBodyUnknownHttp10() {
        tryInit()
        val rt = runtime()
        val res1 =
            run {
                val server = TcpListener.bind("127.0.0.1:0").expect("bind")
                val addr = server.localAddr().expect("local_addr")
                val rt1 = rt
                var body = BodyExt.boxed(Empty.new())
                var reqBuilder = Request.builder()
                run {
                    reqBuilder = reqBuilder.method(Method.GET)
                }
                run {
                    reqBuilder = reqBuilder.uri(RustAllocString.from("http://$addr/"))
                }
                run {
                    reqBuilder = reqBuilder.header("transfer-encoding", "chunked")
                }
                run {
                    reqBuilder = reqBuilder.version(Version.HTTP_10)
                }
                run {
                    body = BodyExt.boxed(StreamBody.new(TryStreamExt.mapOk((listOf(Result.Ok<Any?, Infallible>(Bytes.from("hello")))), Frame.Data)))
                }
                val req = reqBuilder.body(body).expect("request builder")
                val res =
                    run {
                        open class Builder(
                            public var inner: Builder,
                            public var setHost: Boolean,
                            public var http09Responses: Boolean,
                        ) {
                            public open fun setHost(value: Boolean): Builder {
                                this.setHost = value
                                return this
                            }
            
                            public open fun http09Responses(value: Boolean): Builder {
                                this.http09Responses = value
                                this.inner.http09Responses(value)
                                return this
                            }
            
                            public open fun deref(): Builder = this.inner
            
                            public open fun derefMut(): Builder = this.inner
                        }
                        fun builderNew(): Builder = Builder(inner = builderNew(), setHost = true, http09Responses = false)
                        val builder = builderNew()
                        if (req.version() == Version.HTTP_09 && !builder.http09Responses) {
                            return Result.Err(Error.UnsupportedVersion)
                        }
                        if (req.version() == Version.HTTP_2) {
                            return Result.Err(Error.UnsupportedVersion)
                        }
                        val host = req.uri().host().okOr(Error.AbsoluteUriRequired)
                        val port = req.uri().portU16().unwrapOr(80)
                        val stream = TcpStream.connect(RustAllocString.from("$host:$port"))
                        val extra = HttpInfo(remoteAddr = stream.peerAddr().unwrap())
                        if (builder.setHost) {
                            val host1 = req.uri().host().expect("no host in uri")
                            val port1 = req.uri().portU16().expect("no port in uri")
                            val host2 = RustAllocString.from("$host1:$port1")
                            req.headersMut().append("Host", HeaderValue.fromStr(host2.asStr()).unwrap())
                        }
                        var (sender, conn) = builder.handshake(TokioIo.new(stream))
                        spawn(when (val matchVal = conn) {
                            is Result.Err -> {
                                val err = matchVal.errValue()
                                error("$err")
                            }
                            else -> {}
                        })
                        var builder1 = Uri.builder()
                        if (req.method() == Method.CONNECT) {
                            builder1 = builder1.authority(RustAllocString.from("${req.uri().host().unwrap()}:${req.uri().portU16().unwrap()}"))
                        } else {
                            builder1 = builder1.pathAndQuery(
                                req
                                    .uri()
                                    .pathAndQuery()
                                    .cloned()
                                    .unwrapOr(PathAndQuery.fromStatic("/")),
                            )
                        }
                        req.uriMut() = builder1.build().unwrap()
                        val resp = sender.sendRequest(req)
                        resp.extensionsMut().insert(extra)
                        Result.Ok(resp)
                    }
                val (tx, rx) = channel()
                val thread = io.github.kotlinmania.rustlang.std.thread.builder.Builder.new().name((RustAllocString.from("tcp-server<" + "client_get_req_body_unknown_http10" + ">")).asStr())
                thread.spawn({
                    var inc = server.accept().expect("accept").first
                    inc.setReadTimeout(Duration.fromSecs(5uL)).expect("set_read_timeout")
                    inc.setWriteTimeout(Duration.fromSecs(5uL)).expect("set_write_timeout")
                    val expected = RustAllocString.from("GET / HTTP/1.0\r\nhost: $addr\r\n\r\n")
                    val buf = MutableList(4096) { 0 }
                    var n = 0
                    while (n < buf.len() && n < expected.len()) {
                        n +=
                            run {
                                val matchVal1 = inc.read(buf.subList(n, buf.size))
                                when (matchVal1) { is Result.Ok<*, *> -> {
                                    val n1 = matchVal1.okValue()
                                    n1
                                }; is Result.Err<*, *> -> {
                                    val e = matchVal1.errValue()
                                    error("failed to read request, partially read = ${s(buf[0 until n])}, error: $e")
                                } }
                            }
                    }
                    check(s(buf[0 until n]) == expected)
                    inc.writeAll("HTTP/1.0 200 OK\r\ncontent-length: 0\r\n\r\n").expect("write_all")
                    tx.send(Result.Ok<Any?, Error>(Unit))
                }).expect("thread spawn")
                val rx1 = rx.expect("thread panicked")
                rt1.blockOn(tryJoin(res, rx1).mapOk({ r -> r.first })).map({ resp1 ->
                    val extra1 = resp1.extensionsMut().remove<HttpInfo>().expect("HttpConnector should set HttpInfo")
                    check(extra1.remoteAddr == addr)
                    resp1
                })
            }.expect("test")
        check(res1.status() == StatusCode.OK)
        val (body1, trailers) = rt.blockOn(concatWithTrailers(res1)).expect("body concat wait")
        val expectedResBody = Option.from(null).unwrapOrDefault()
        check(body1.asRef() == expectedResBody)
    }

    @kotlin.test.Test
    public fun clientPostSized() {
        tryInit()
        val rt = runtime()
        val res1 =
            run {
                val server = TcpListener.bind("127.0.0.1:0").expect("bind")
                val addr = server.localAddr().expect("local_addr")
                val rt1 = rt
                var body = BodyExt.boxed(Empty.new())
                var reqBuilder = Request.builder()
                run {
                    reqBuilder = reqBuilder.method(Method.POST)
                }
                run {
                    reqBuilder = reqBuilder.uri(RustAllocString.from("http://$addr/length"))
                }
                run {
                    reqBuilder = reqBuilder.header("Content-Length", "7")
                }
                run {
                    body = BodyExt.boxed(Full.from("foo bar"))
                }
                val req = reqBuilder.body(body).expect("request builder")
                val res =
                    run {
                        open class Builder(
                            public var inner: Builder,
                            public var setHost: Boolean,
                            public var http09Responses: Boolean,
                        ) {
                            public open fun setHost(value: Boolean): Builder {
                                this.setHost = value
                                return this
                            }
            
                            public open fun http09Responses(value: Boolean): Builder {
                                this.http09Responses = value
                                this.inner.http09Responses(value)
                                return this
                            }
            
                            public open fun deref(): Builder = this.inner
            
                            public open fun derefMut(): Builder = this.inner
                        }
                        fun builderNew(): Builder = Builder(inner = builderNew(), setHost = true, http09Responses = false)
                        val builder = builderNew()
                        if (req.version() == Version.HTTP_09 && !builder.http09Responses) {
                            return Result.Err(Error.UnsupportedVersion)
                        }
                        if (req.version() == Version.HTTP_2) {
                            return Result.Err(Error.UnsupportedVersion)
                        }
                        val host = req.uri().host().okOr(Error.AbsoluteUriRequired)
                        val port = req.uri().portU16().unwrapOr(80)
                        val stream = TcpStream.connect(RustAllocString.from("$host:$port"))
                        val extra = HttpInfo(remoteAddr = stream.peerAddr().unwrap())
                        if (builder.setHost) {
                            val host1 = req.uri().host().expect("no host in uri")
                            val port1 = req.uri().portU16().expect("no port in uri")
                            val host2 = RustAllocString.from("$host1:$port1")
                            req.headersMut().append("Host", HeaderValue.fromStr(host2.asStr()).unwrap())
                        }
                        var (sender, conn) = builder.handshake(TokioIo.new(stream))
                        spawn(when (val matchVal = conn) {
                            is Result.Err -> {
                                val err = matchVal.errValue()
                                error("$err")
                            }
                            else -> {}
                        })
                        var builder1 = Uri.builder()
                        if (req.method() == Method.CONNECT) {
                            builder1 = builder1.authority(RustAllocString.from("${req.uri().host().unwrap()}:${req.uri().portU16().unwrap()}"))
                        } else {
                            builder1 = builder1.pathAndQuery(
                                req
                                    .uri()
                                    .pathAndQuery()
                                    .cloned()
                                    .unwrapOr(PathAndQuery.fromStatic("/")),
                            )
                        }
                        req.uriMut() = builder1.build().unwrap()
                        val resp = sender.sendRequest(req)
                        resp.extensionsMut().insert(extra)
                        Result.Ok(resp)
                    }
                val (tx, rx) = channel()
                val thread = io.github.kotlinmania.rustlang.std.thread.builder.Builder.new().name((RustAllocString.from("tcp-server<" + "client_post_sized" + ">")).asStr())
                thread.spawn({
                    var inc = server.accept().expect("accept").first
                    inc.setReadTimeout(Duration.fromSecs(5uL)).expect("set_read_timeout")
                    inc.setWriteTimeout(Duration.fromSecs(5uL)).expect("set_write_timeout")
                    val expected = RustAllocString.from("POST /length HTTP/1.1\r\ncontent-length: 7\r\nhost: $addr\r\n\r\nfoo bar")
                    val buf = MutableList(4096) { 0 }
                    var n = 0
                    while (n < buf.len() && n < expected.len()) {
                        n +=
                            run {
                                val matchVal1 = inc.read(buf.subList(n, buf.size))
                                when (matchVal1) { is Result.Ok<*, *> -> {
                                    val n1 = matchVal1.okValue()
                                    n1
                                }; is Result.Err<*, *> -> {
                                    val e = matchVal1.errValue()
                                    error("failed to read request, partially read = ${s(buf[0 until n])}, error: $e")
                                } }
                            }
                    }
                    check(s(buf[0 until n]) == expected)
                    inc.writeAll(REPLY_OK).expect("write_all")
                    tx.send(Result.Ok<Any?, Error>(Unit))
                }).expect("thread spawn")
                val rx1 = rx.expect("thread panicked")
                rt1.blockOn(tryJoin(res, rx1).mapOk({ r -> r.first })).map({ resp1 ->
                    val extra1 = resp1.extensionsMut().remove<HttpInfo>().expect("HttpConnector should set HttpInfo")
                    check(extra1.remoteAddr == addr)
                    resp1
                })
            }.expect("test")
        check(res1.status() == StatusCode.OK)
        val (body1, trailers) = rt.blockOn(concatWithTrailers(res1)).expect("body concat wait")
        val expectedResBody = Option.from(null).unwrapOrDefault()
        check(body1.asRef() == expectedResBody)
    }

    @kotlin.test.Test
    public fun clientPostChunked() {
        tryInit()
        val rt = runtime()
        val res1 =
            run {
                val server = TcpListener.bind("127.0.0.1:0").expect("bind")
                val addr = server.localAddr().expect("local_addr")
                val rt1 = rt
                var body = BodyExt.boxed(Empty.new())
                var reqBuilder = Request.builder()
                run {
                    reqBuilder = reqBuilder.method(Method.POST)
                }
                run {
                    reqBuilder = reqBuilder.uri(RustAllocString.from("http://$addr/chunks"))
                }
                run {
                    reqBuilder = reqBuilder.header("Transfer-Encoding", "chunked")
                }
                run {
                    body = BodyExt.boxed(Full.from("foo bar baz"))
                }
                val req = reqBuilder.body(body).expect("request builder")
                val res =
                    run {
                        open class Builder(
                            public var inner: Builder,
                            public var setHost: Boolean,
                            public var http09Responses: Boolean,
                        ) {
                            public open fun setHost(value: Boolean): Builder {
                                this.setHost = value
                                return this
                            }
            
                            public open fun http09Responses(value: Boolean): Builder {
                                this.http09Responses = value
                                this.inner.http09Responses(value)
                                return this
                            }
            
                            public open fun deref(): Builder = this.inner
            
                            public open fun derefMut(): Builder = this.inner
                        }
                        fun builderNew(): Builder = Builder(inner = builderNew(), setHost = true, http09Responses = false)
                        val builder = builderNew()
                        if (req.version() == Version.HTTP_09 && !builder.http09Responses) {
                            return Result.Err(Error.UnsupportedVersion)
                        }
                        if (req.version() == Version.HTTP_2) {
                            return Result.Err(Error.UnsupportedVersion)
                        }
                        val host = req.uri().host().okOr(Error.AbsoluteUriRequired)
                        val port = req.uri().portU16().unwrapOr(80)
                        val stream = TcpStream.connect(RustAllocString.from("$host:$port"))
                        val extra = HttpInfo(remoteAddr = stream.peerAddr().unwrap())
                        if (builder.setHost) {
                            val host1 = req.uri().host().expect("no host in uri")
                            val port1 = req.uri().portU16().expect("no port in uri")
                            val host2 = RustAllocString.from("$host1:$port1")
                            req.headersMut().append("Host", HeaderValue.fromStr(host2.asStr()).unwrap())
                        }
                        var (sender, conn) = builder.handshake(TokioIo.new(stream))
                        spawn(when (val matchVal = conn) {
                            is Result.Err -> {
                                val err = matchVal.errValue()
                                error("$err")
                            }
                            else -> {}
                        })
                        var builder1 = Uri.builder()
                        if (req.method() == Method.CONNECT) {
                            builder1 = builder1.authority(RustAllocString.from("${req.uri().host().unwrap()}:${req.uri().portU16().unwrap()}"))
                        } else {
                            builder1 = builder1.pathAndQuery(
                                req
                                    .uri()
                                    .pathAndQuery()
                                    .cloned()
                                    .unwrapOr(PathAndQuery.fromStatic("/")),
                            )
                        }
                        req.uriMut() = builder1.build().unwrap()
                        val resp = sender.sendRequest(req)
                        resp.extensionsMut().insert(extra)
                        Result.Ok(resp)
                    }
                val (tx, rx) = channel()
                val thread = io.github.kotlinmania.rustlang.std.thread.builder.Builder.new().name((RustAllocString.from("tcp-server<" + "client_post_chunked" + ">")).asStr())
                thread.spawn({
                    var inc = server.accept().expect("accept").first
                    inc.setReadTimeout(Duration.fromSecs(5uL)).expect("set_read_timeout")
                    inc.setWriteTimeout(Duration.fromSecs(5uL)).expect("set_write_timeout")
                    val expected = RustAllocString.from("POST /chunks HTTP/1.1\r\ntransfer-encoding: chunked\r\nhost: $addr\r\n\r\nB\r\nfoo bar baz\r\n0\r\n\r\n")
                    val buf = MutableList(4096) { 0 }
                    var n = 0
                    while (n < buf.len() && n < expected.len()) {
                        n +=
                            run {
                                val matchVal1 = inc.read(buf.subList(n, buf.size))
                                when (matchVal1) { is Result.Ok<*, *> -> {
                                    val n1 = matchVal1.okValue()
                                    n1
                                }; is Result.Err<*, *> -> {
                                    val e = matchVal1.errValue()
                                    error("failed to read request, partially read = ${s(buf[0 until n])}, error: $e")
                                } }
                            }
                    }
                    check(s(buf[0 until n]) == expected)
                    inc.writeAll(REPLY_OK).expect("write_all")
                    tx.send(Result.Ok<Any?, Error>(Unit))
                }).expect("thread spawn")
                val rx1 = rx.expect("thread panicked")
                rt1.blockOn(tryJoin(res, rx1).mapOk({ r -> r.first })).map({ resp1 ->
                    val extra1 = resp1.extensionsMut().remove<HttpInfo>().expect("HttpConnector should set HttpInfo")
                    check(extra1.remoteAddr == addr)
                    resp1
                })
            }.expect("test")
        check(res1.status() == StatusCode.OK)
        val (body1, trailers) = rt.blockOn(concatWithTrailers(res1)).expect("body concat wait")
        val expectedResBody = Option.from(null).unwrapOrDefault()
        check(body1.asRef() == expectedResBody)
    }

    @kotlin.test.Test
    public fun clientPostUnknown() {
        tryInit()
        val rt = runtime()
        val res1 =
            run {
                val server = TcpListener.bind("127.0.0.1:0").expect("bind")
                val addr = server.localAddr().expect("local_addr")
                val rt1 = rt
                var body = BodyExt.boxed(Empty.new())
                var reqBuilder = Request.builder()
                run {
                    reqBuilder = reqBuilder.method(Method.POST)
                }
                run {
                    reqBuilder = reqBuilder.uri(RustAllocString.from("http://$addr/chunks"))
                }
                run {
                    body = BodyExt.boxed(StreamBody.new(TryStreamExt.mapOk((listOf(Result.Ok<Any?, Infallible>(Bytes.from("foo bar baz")))), Frame.Data)))
                }
                val req = reqBuilder.body(body).expect("request builder")
                val res =
                    run {
                        open class Builder(
                            public var inner: Builder,
                            public var setHost: Boolean,
                            public var http09Responses: Boolean,
                        ) {
                            public open fun setHost(value: Boolean): Builder {
                                this.setHost = value
                                return this
                            }
            
                            public open fun http09Responses(value: Boolean): Builder {
                                this.http09Responses = value
                                this.inner.http09Responses(value)
                                return this
                            }
            
                            public open fun deref(): Builder = this.inner
            
                            public open fun derefMut(): Builder = this.inner
                        }
                        fun builderNew(): Builder = Builder(inner = builderNew(), setHost = true, http09Responses = false)
                        val builder = builderNew()
                        if (req.version() == Version.HTTP_09 && !builder.http09Responses) {
                            return Result.Err(Error.UnsupportedVersion)
                        }
                        if (req.version() == Version.HTTP_2) {
                            return Result.Err(Error.UnsupportedVersion)
                        }
                        val host = req.uri().host().okOr(Error.AbsoluteUriRequired)
                        val port = req.uri().portU16().unwrapOr(80)
                        val stream = TcpStream.connect(RustAllocString.from("$host:$port"))
                        val extra = HttpInfo(remoteAddr = stream.peerAddr().unwrap())
                        if (builder.setHost) {
                            val host1 = req.uri().host().expect("no host in uri")
                            val port1 = req.uri().portU16().expect("no port in uri")
                            val host2 = RustAllocString.from("$host1:$port1")
                            req.headersMut().append("Host", HeaderValue.fromStr(host2.asStr()).unwrap())
                        }
                        var (sender, conn) = builder.handshake(TokioIo.new(stream))
                        spawn(when (val matchVal = conn) {
                            is Result.Err -> {
                                val err = matchVal.errValue()
                                error("$err")
                            }
                            else -> {}
                        })
                        var builder1 = Uri.builder()
                        if (req.method() == Method.CONNECT) {
                            builder1 = builder1.authority(RustAllocString.from("${req.uri().host().unwrap()}:${req.uri().portU16().unwrap()}"))
                        } else {
                            builder1 = builder1.pathAndQuery(
                                req
                                    .uri()
                                    .pathAndQuery()
                                    .cloned()
                                    .unwrapOr(PathAndQuery.fromStatic("/")),
                            )
                        }
                        req.uriMut() = builder1.build().unwrap()
                        val resp = sender.sendRequest(req)
                        resp.extensionsMut().insert(extra)
                        Result.Ok(resp)
                    }
                val (tx, rx) = channel()
                val thread = io.github.kotlinmania.rustlang.std.thread.builder.Builder.new().name((RustAllocString.from("tcp-server<" + "client_post_unknown" + ">")).asStr())
                thread.spawn({
                    var inc = server.accept().expect("accept").first
                    inc.setReadTimeout(Duration.fromSecs(5uL)).expect("set_read_timeout")
                    inc.setWriteTimeout(Duration.fromSecs(5uL)).expect("set_write_timeout")
                    val expected = RustAllocString.from("POST /chunks HTTP/1.1\r\nhost: $addr\r\ntransfer-encoding: chunked\r\n\r\nB\r\nfoo bar baz\r\n0\r\n\r\n")
                    val buf = MutableList(4096) { 0 }
                    var n = 0
                    while (n < buf.len() && n < expected.len()) {
                        n +=
                            run {
                                val matchVal1 = inc.read(buf.subList(n, buf.size))
                                when (matchVal1) { is Result.Ok<*, *> -> {
                                    val n1 = matchVal1.okValue()
                                    n1
                                }; is Result.Err<*, *> -> {
                                    val e = matchVal1.errValue()
                                    error("failed to read request, partially read = ${s(buf[0 until n])}, error: $e")
                                } }
                            }
                    }
                    check(s(buf[0 until n]) == expected)
                    inc.writeAll(REPLY_OK).expect("write_all")
                    tx.send(Result.Ok<Any?, Error>(Unit))
                }).expect("thread spawn")
                val rx1 = rx.expect("thread panicked")
                rt1.blockOn(tryJoin(res, rx1).mapOk({ r -> r.first })).map({ resp1 ->
                    val extra1 = resp1.extensionsMut().remove<HttpInfo>().expect("HttpConnector should set HttpInfo")
                    check(extra1.remoteAddr == addr)
                    resp1
                })
            }.expect("test")
        check(res1.status() == StatusCode.OK)
        val (body1, trailers) = rt.blockOn(concatWithTrailers(res1)).expect("body concat wait")
        val expectedResBody = Option.from(null).unwrapOrDefault()
        check(body1.asRef() == expectedResBody)
    }

    @kotlin.test.Test
    public fun clientPostEmpty() {
        tryInit()
        val rt = runtime()
        val res1 =
            run {
                val server = TcpListener.bind("127.0.0.1:0").expect("bind")
                val addr = server.localAddr().expect("local_addr")
                val rt1 = rt
                val body = BodyExt.boxed(Empty.new())
                var reqBuilder = Request.builder()
                run {
                    reqBuilder = reqBuilder.method(Method.POST)
                }
                run {
                    reqBuilder = reqBuilder.uri(RustAllocString.from("http://$addr/empty"))
                }
                run {
                    reqBuilder = reqBuilder.header("Content-Length", "0")
                }
                val req = reqBuilder.body(body).expect("request builder")
                val res =
                    run {
                        open class Builder(
                            public var inner: Builder,
                            public var setHost: Boolean,
                            public var http09Responses: Boolean,
                        ) {
                            public open fun setHost(value: Boolean): Builder {
                                this.setHost = value
                                return this
                            }
            
                            public open fun http09Responses(value: Boolean): Builder {
                                this.http09Responses = value
                                this.inner.http09Responses(value)
                                return this
                            }
            
                            public open fun deref(): Builder = this.inner
            
                            public open fun derefMut(): Builder = this.inner
                        }
                        fun builderNew(): Builder = Builder(inner = builderNew(), setHost = true, http09Responses = false)
                        val builder = builderNew()
                        if (req.version() == Version.HTTP_09 && !builder.http09Responses) {
                            return Result.Err(Error.UnsupportedVersion)
                        }
                        if (req.version() == Version.HTTP_2) {
                            return Result.Err(Error.UnsupportedVersion)
                        }
                        val host = req.uri().host().okOr(Error.AbsoluteUriRequired)
                        val port = req.uri().portU16().unwrapOr(80)
                        val stream = TcpStream.connect(RustAllocString.from("$host:$port"))
                        val extra = HttpInfo(remoteAddr = stream.peerAddr().unwrap())
                        if (builder.setHost) {
                            val host1 = req.uri().host().expect("no host in uri")
                            val port1 = req.uri().portU16().expect("no port in uri")
                            val host2 = RustAllocString.from("$host1:$port1")
                            req.headersMut().append("Host", HeaderValue.fromStr(host2.asStr()).unwrap())
                        }
                        var (sender, conn) = builder.handshake(TokioIo.new(stream))
                        spawn(when (val matchVal = conn) {
                            is Result.Err -> {
                                val err = matchVal.errValue()
                                error("$err")
                            }
                            else -> {}
                        })
                        var builder1 = Uri.builder()
                        if (req.method() == Method.CONNECT) {
                            builder1 = builder1.authority(RustAllocString.from("${req.uri().host().unwrap()}:${req.uri().portU16().unwrap()}"))
                        } else {
                            builder1 = builder1.pathAndQuery(
                                req
                                    .uri()
                                    .pathAndQuery()
                                    .cloned()
                                    .unwrapOr(PathAndQuery.fromStatic("/")),
                            )
                        }
                        req.uriMut() = builder1.build().unwrap()
                        val resp = sender.sendRequest(req)
                        resp.extensionsMut().insert(extra)
                        Result.Ok(resp)
                    }
                val (tx, rx) = channel()
                val thread = io.github.kotlinmania.rustlang.std.thread.builder.Builder.new().name((RustAllocString.from("tcp-server<" + "client_post_empty" + ">")).asStr())
                thread.spawn({
                    var inc = server.accept().expect("accept").first
                    inc.setReadTimeout(Duration.fromSecs(5uL)).expect("set_read_timeout")
                    inc.setWriteTimeout(Duration.fromSecs(5uL)).expect("set_write_timeout")
                    val expected = RustAllocString.from("POST /empty HTTP/1.1\r\ncontent-length: 0\r\nhost: $addr\r\n\r\n")
                    val buf = MutableList(4096) { 0 }
                    var n = 0
                    while (n < buf.len() && n < expected.len()) {
                        n +=
                            run {
                                val matchVal1 = inc.read(buf.subList(n, buf.size))
                                when (matchVal1) { is Result.Ok<*, *> -> {
                                    val n1 = matchVal1.okValue()
                                    n1
                                }; is Result.Err<*, *> -> {
                                    val e = matchVal1.errValue()
                                    error("failed to read request, partially read = ${s(buf[0 until n])}, error: $e")
                                } }
                            }
                    }
                    check(s(buf[0 until n]) == expected)
                    inc.writeAll(REPLY_OK).expect("write_all")
                    tx.send(Result.Ok<Any?, Error>(Unit))
                }).expect("thread spawn")
                val rx1 = rx.expect("thread panicked")
                rt1.blockOn(tryJoin(res, rx1).mapOk({ r -> r.first })).map({ resp1 ->
                    val extra1 = resp1.extensionsMut().remove<HttpInfo>().expect("HttpConnector should set HttpInfo")
                    check(extra1.remoteAddr == addr)
                    resp1
                })
            }.expect("test")
        check(res1.status() == StatusCode.OK)
        val (body1, trailers) = rt.blockOn(concatWithTrailers(res1)).expect("body concat wait")
        val expectedResBody = Option.from(null).unwrapOrDefault()
        check(body1.asRef() == expectedResBody)
    }

    @kotlin.test.Test
    public fun clientHeadIgnoresBody() {
        tryInit()
        val rt = runtime()
        val res1 =
            run {
                val server = TcpListener.bind("127.0.0.1:0").expect("bind")
                val addr = server.localAddr().expect("local_addr")
                val rt1 = rt
                val body = BodyExt.boxed(Empty.new())
                var reqBuilder = Request.builder()
                run {
                    reqBuilder = reqBuilder.method(Method.HEAD)
                }
                run {
                    reqBuilder = reqBuilder.uri(RustAllocString.from("http://$addr/head"))
                }
                val req = reqBuilder.body(body).expect("request builder")
                val res =
                    run {
                        open class Builder(
                            public var inner: Builder,
                            public var setHost: Boolean,
                            public var http09Responses: Boolean,
                        ) {
                            public open fun setHost(value: Boolean): Builder {
                                this.setHost = value
                                return this
                            }
            
                            public open fun http09Responses(value: Boolean): Builder {
                                this.http09Responses = value
                                this.inner.http09Responses(value)
                                return this
                            }
            
                            public open fun deref(): Builder = this.inner
            
                            public open fun derefMut(): Builder = this.inner
                        }
                        fun builderNew(): Builder = Builder(inner = builderNew(), setHost = true, http09Responses = false)
                        val builder = builderNew()
                        if (req.version() == Version.HTTP_09 && !builder.http09Responses) {
                            return Result.Err(Error.UnsupportedVersion)
                        }
                        if (req.version() == Version.HTTP_2) {
                            return Result.Err(Error.UnsupportedVersion)
                        }
                        val host = req.uri().host().okOr(Error.AbsoluteUriRequired)
                        val port = req.uri().portU16().unwrapOr(80)
                        val stream = TcpStream.connect(RustAllocString.from("$host:$port"))
                        val extra = HttpInfo(remoteAddr = stream.peerAddr().unwrap())
                        if (builder.setHost) {
                            val host1 = req.uri().host().expect("no host in uri")
                            val port1 = req.uri().portU16().expect("no port in uri")
                            val host2 = RustAllocString.from("$host1:$port1")
                            req.headersMut().append("Host", HeaderValue.fromStr(host2.asStr()).unwrap())
                        }
                        var (sender, conn) = builder.handshake(TokioIo.new(stream))
                        spawn(when (val matchVal = conn) {
                            is Result.Err -> {
                                val err = matchVal.errValue()
                                error("$err")
                            }
                            else -> {}
                        })
                        var builder1 = Uri.builder()
                        if (req.method() == Method.CONNECT) {
                            builder1 = builder1.authority(RustAllocString.from("${req.uri().host().unwrap()}:${req.uri().portU16().unwrap()}"))
                        } else {
                            builder1 = builder1.pathAndQuery(
                                req
                                    .uri()
                                    .pathAndQuery()
                                    .cloned()
                                    .unwrapOr(PathAndQuery.fromStatic("/")),
                            )
                        }
                        req.uriMut() = builder1.build().unwrap()
                        val resp = sender.sendRequest(req)
                        resp.extensionsMut().insert(extra)
                        Result.Ok(resp)
                    }
                val (tx, rx) = channel()
                val thread = io.github.kotlinmania.rustlang.std.thread.builder.Builder.new().name((RustAllocString.from("tcp-server<" + "client_head_ignores_body" + ">")).asStr())
                thread.spawn({
                    var inc = server.accept().expect("accept").first
                    inc.setReadTimeout(Duration.fromSecs(5uL)).expect("set_read_timeout")
                    inc.setWriteTimeout(Duration.fromSecs(5uL)).expect("set_write_timeout")
                    val expected = RustAllocString.from("HEAD /head HTTP/1.1\r\nhost: $addr\r\n\r\n")
                    val buf = MutableList(4096) { 0 }
                    var n = 0
                    while (n < buf.len() && n < expected.len()) {
                        n +=
                            run {
                                val matchVal1 = inc.read(buf.subList(n, buf.size))
                                when (matchVal1) { is Result.Ok<*, *> -> {
                                    val n1 = matchVal1.okValue()
                                    n1
                                }; is Result.Err<*, *> -> {
                                    val e = matchVal1.errValue()
                                    error("failed to read request, partially read = ${s(buf[0 until n])}, error: $e")
                                } }
                            }
                    }
                    check(s(buf[0 until n]) == expected)
                    inc.writeAll("HTTP/1.1 200 OK\r\ncontent-Length: 11\r\n\r\nHello World").expect("write_all")
                    tx.send(Result.Ok<Any?, Error>(Unit))
                }).expect("thread spawn")
                val rx1 = rx.expect("thread panicked")
                rt1.blockOn(tryJoin(res, rx1).mapOk({ r -> r.first })).map({ resp1 ->
                    val extra1 = resp1.extensionsMut().remove<HttpInfo>().expect("HttpConnector should set HttpInfo")
                    check(extra1.remoteAddr == addr)
                    resp1
                })
            }.expect("test")
        check(res1.status() == StatusCode.OK)
        val (body1, trailers) = rt.blockOn(concatWithTrailers(res1)).expect("body concat wait")
        val expectedResBody = Option.from(null).unwrapOrDefault()
        check(body1.asRef() == expectedResBody)
    }

    @kotlin.test.Test
    public fun clientResponseTransferEncodingNotChunked() {
        tryInit()
        val rt = runtime()
        val res1 =
            run {
                val server = TcpListener.bind("127.0.0.1:0").expect("bind")
                val addr = server.localAddr().expect("local_addr")
                val rt1 = rt
                val body = BodyExt.boxed(Empty.new())
                var reqBuilder = Request.builder()
                run {
                    reqBuilder = reqBuilder.method(Method.GET)
                }
                run {
                    reqBuilder = reqBuilder.uri(RustAllocString.from("http://$addr/te-not-chunked"))
                }
                val req = reqBuilder.body(body).expect("request builder")
                val res =
                    run {
                        open class Builder(
                            public var inner: Builder,
                            public var setHost: Boolean,
                            public var http09Responses: Boolean,
                        ) {
                            public open fun setHost(value: Boolean): Builder {
                                this.setHost = value
                                return this
                            }
            
                            public open fun http09Responses(value: Boolean): Builder {
                                this.http09Responses = value
                                this.inner.http09Responses(value)
                                return this
                            }
            
                            public open fun deref(): Builder = this.inner
            
                            public open fun derefMut(): Builder = this.inner
                        }
                        fun builderNew(): Builder = Builder(inner = builderNew(), setHost = true, http09Responses = false)
                        val builder = builderNew()
                        if (req.version() == Version.HTTP_09 && !builder.http09Responses) {
                            return Result.Err(Error.UnsupportedVersion)
                        }
                        if (req.version() == Version.HTTP_2) {
                            return Result.Err(Error.UnsupportedVersion)
                        }
                        val host = req.uri().host().okOr(Error.AbsoluteUriRequired)
                        val port = req.uri().portU16().unwrapOr(80)
                        val stream = TcpStream.connect(RustAllocString.from("$host:$port"))
                        val extra = HttpInfo(remoteAddr = stream.peerAddr().unwrap())
                        if (builder.setHost) {
                            val host1 = req.uri().host().expect("no host in uri")
                            val port1 = req.uri().portU16().expect("no port in uri")
                            val host2 = RustAllocString.from("$host1:$port1")
                            req.headersMut().append("Host", HeaderValue.fromStr(host2.asStr()).unwrap())
                        }
                        var (sender, conn) = builder.handshake(TokioIo.new(stream))
                        spawn(when (val matchVal = conn) {
                            is Result.Err -> {
                                val err = matchVal.errValue()
                                error("$err")
                            }
                            else -> {}
                        })
                        var builder1 = Uri.builder()
                        if (req.method() == Method.CONNECT) {
                            builder1 = builder1.authority(RustAllocString.from("${req.uri().host().unwrap()}:${req.uri().portU16().unwrap()}"))
                        } else {
                            builder1 = builder1.pathAndQuery(
                                req
                                    .uri()
                                    .pathAndQuery()
                                    .cloned()
                                    .unwrapOr(PathAndQuery.fromStatic("/")),
                            )
                        }
                        req.uriMut() = builder1.build().unwrap()
                        val resp = sender.sendRequest(req)
                        resp.extensionsMut().insert(extra)
                        Result.Ok(resp)
                    }
                val (tx, rx) = channel()
                val thread = io.github.kotlinmania.rustlang.std.thread.builder.Builder.new().name((RustAllocString.from("tcp-server<" + "client_response_transfer_encoding_not_chunked" + ">")).asStr())
                thread.spawn({
                    var inc = server.accept().expect("accept").first
                    inc.setReadTimeout(Duration.fromSecs(5uL)).expect("set_read_timeout")
                    inc.setWriteTimeout(Duration.fromSecs(5uL)).expect("set_write_timeout")
                    val expected = RustAllocString.from("GET /te-not-chunked HTTP/1.1\r\nhost: $addr\r\n\r\n")
                    val buf = MutableList(4096) { 0 }
                    var n = 0
                    while (n < buf.len() && n < expected.len()) {
                        n +=
                            run {
                                val matchVal1 = inc.read(buf.subList(n, buf.size))
                                when (matchVal1) { is Result.Ok<*, *> -> {
                                    val n1 = matchVal1.okValue()
                                    n1
                                }; is Result.Err<*, *> -> {
                                    val e = matchVal1.errValue()
                                    error("failed to read request, partially read = ${s(buf[0 until n])}, error: $e")
                                } }
                            }
                    }
                    check(s(buf[0 until n]) == expected)
                    inc.writeAll("HTTP/1.1 200 OK\r\ntransfer-encoding: yolo\r\n\r\nhallo").expect("write_all")
                    tx.send(Result.Ok<Any?, Error>(Unit))
                }).expect("thread spawn")
                val rx1 = rx.expect("thread panicked")
                rt1.blockOn(tryJoin(res, rx1).mapOk({ r -> r.first })).map({ resp1 ->
                    val extra1 = resp1.extensionsMut().remove<HttpInfo>().expect("HttpConnector should set HttpInfo")
                    check(extra1.remoteAddr == addr)
                    resp1
                })
            }.expect("test")
        check(res1.status() == StatusCode.OK)
        check((res1.headers().get("transfer-encoding") ?: error("response header '\"transfer-encoding\"'")) == "yolo")
        val (body1, trailers) = rt.blockOn(concatWithTrailers(res1)).expect("body concat wait")
        val expectedResBody = Option.from("hallo".encodeToByteArray()).unwrapOrDefault()
        check(body1.asRef() == expectedResBody)
    }

    @kotlin.test.Test
    public fun clientPipelineResponsesExtra() {
        tryInit()
        val rt = runtime()
        val res1 =
            run {
                val server = TcpListener.bind("127.0.0.1:0").expect("bind")
                val addr = server.localAddr().expect("local_addr")
                val rt1 = rt
                val body = BodyExt.boxed(Empty.new())
                var reqBuilder = Request.builder()
                run {
                    reqBuilder = reqBuilder.method(Method.GET)
                }
                run {
                    reqBuilder = reqBuilder.uri(RustAllocString.from("http://$addr/pipe"))
                }
                val req = reqBuilder.body(body).expect("request builder")
                val res =
                    run {
                        open class Builder(
                            public var inner: Builder,
                            public var setHost: Boolean,
                            public var http09Responses: Boolean,
                        ) {
                            public open fun setHost(value: Boolean): Builder {
                                this.setHost = value
                                return this
                            }
            
                            public open fun http09Responses(value: Boolean): Builder {
                                this.http09Responses = value
                                this.inner.http09Responses(value)
                                return this
                            }
            
                            public open fun deref(): Builder = this.inner
            
                            public open fun derefMut(): Builder = this.inner
                        }
                        fun builderNew(): Builder = Builder(inner = builderNew(), setHost = true, http09Responses = false)
                        val builder = builderNew()
                        if (req.version() == Version.HTTP_09 && !builder.http09Responses) {
                            return Result.Err(Error.UnsupportedVersion)
                        }
                        if (req.version() == Version.HTTP_2) {
                            return Result.Err(Error.UnsupportedVersion)
                        }
                        val host = req.uri().host().okOr(Error.AbsoluteUriRequired)
                        val port = req.uri().portU16().unwrapOr(80)
                        val stream = TcpStream.connect(RustAllocString.from("$host:$port"))
                        val extra = HttpInfo(remoteAddr = stream.peerAddr().unwrap())
                        if (builder.setHost) {
                            val host1 = req.uri().host().expect("no host in uri")
                            val port1 = req.uri().portU16().expect("no port in uri")
                            val host2 = RustAllocString.from("$host1:$port1")
                            req.headersMut().append("Host", HeaderValue.fromStr(host2.asStr()).unwrap())
                        }
                        var (sender, conn) = builder.handshake(TokioIo.new(stream))
                        spawn(when (val matchVal = conn) {
                            is Result.Err -> {
                                val err = matchVal.errValue()
                                error("$err")
                            }
                            else -> {}
                        })
                        var builder1 = Uri.builder()
                        if (req.method() == Method.CONNECT) {
                            builder1 = builder1.authority(RustAllocString.from("${req.uri().host().unwrap()}:${req.uri().portU16().unwrap()}"))
                        } else {
                            builder1 = builder1.pathAndQuery(
                                req
                                    .uri()
                                    .pathAndQuery()
                                    .cloned()
                                    .unwrapOr(PathAndQuery.fromStatic("/")),
                            )
                        }
                        req.uriMut() = builder1.build().unwrap()
                        val resp = sender.sendRequest(req)
                        resp.extensionsMut().insert(extra)
                        Result.Ok(resp)
                    }
                val (tx, rx) = channel()
                val thread = io.github.kotlinmania.rustlang.std.thread.builder.Builder.new().name((RustAllocString.from("tcp-server<" + "client_pipeline_responses_extra" + ">")).asStr())
                thread.spawn({
                    var inc = server.accept().expect("accept").first
                    inc.setReadTimeout(Duration.fromSecs(5uL)).expect("set_read_timeout")
                    inc.setWriteTimeout(Duration.fromSecs(5uL)).expect("set_write_timeout")
                    val expected = RustAllocString.from("GET /pipe HTTP/1.1\r\nhost: $addr\r\n\r\n")
                    val buf = MutableList(4096) { 0 }
                    var n = 0
                    while (n < buf.len() && n < expected.len()) {
                        n +=
                            run {
                                val matchVal1 = inc.read(buf.subList(n, buf.size))
                                when (matchVal1) { is Result.Ok<*, *> -> {
                                    val n1 = matchVal1.okValue()
                                    n1
                                }; is Result.Err<*, *> -> {
                                    val e = matchVal1.errValue()
                                    error("failed to read request, partially read = ${s(buf[0 until n])}, error: $e")
                                } }
                            }
                    }
                    check(s(buf[0 until n]) == expected)
                    inc.writeAll("HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\nHTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n").expect("write_all")
                    tx.send(Result.Ok<Any?, Error>(Unit))
                }).expect("thread spawn")
                val rx1 = rx.expect("thread panicked")
                rt1.blockOn(tryJoin(res, rx1).mapOk({ r -> r.first })).map({ resp1 ->
                    val extra1 = resp1.extensionsMut().remove<HttpInfo>().expect("HttpConnector should set HttpInfo")
                    check(extra1.remoteAddr == addr)
                    resp1
                })
            }.expect("test")
        check(res1.status() == StatusCode.OK)
        val (body1, trailers) = rt.blockOn(concatWithTrailers(res1)).expect("body concat wait")
        val expectedResBody = Option.from(null).unwrapOrDefault()
        check(body1.asRef() == expectedResBody)
    }

    @kotlin.test.Test
    public fun clientRequiresAbsoluteUri() {
        ClientRequiresAbsoluteUriScope.run()
    }

    @kotlin.test.Test
    public fun clientErrorUnexpectedEof() {
        ClientErrorUnexpectedEofScope.run()
    }

    @kotlin.test.Test
    public fun clientErrorParseVersion() {
        ClientErrorParseVersionScope.run()
    }

    @kotlin.test.Test
    public fun clientErrorParseTooLarge() {
        ClientErrorParseTooLargeScope.run()
    }

    @kotlin.test.Test
    public fun clientErrorParseStatusOutOfRange() {
        ClientErrorParseStatusOutOfRangeScope.run()
    }

    @kotlin.test.Test
    public fun clientErrorParseStatusSyntacticallyInvalid() {
        ClientErrorParseStatusSyntacticallyInvalidScope.run()
    }

    @kotlin.test.Test
    public fun client100Continue() {
        tryInit()
        val rt = runtime()
        val res1 =
            run {
                val server = TcpListener.bind("127.0.0.1:0").expect("bind")
                val addr = server.localAddr().expect("local_addr")
                val rt1 = rt
                var body = BodyExt.boxed(Empty.new())
                var reqBuilder = Request.builder()
                run {
                    reqBuilder = reqBuilder.method(Method.POST)
                }
                run {
                    reqBuilder = reqBuilder.uri(RustAllocString.from("http://$addr/continue"))
                }
                run {
                    reqBuilder = reqBuilder.header("Content-Length", "7")
                }
                run {
                    body = BodyExt.boxed(Full.from("foo bar"))
                }
                val req = reqBuilder.body(body).expect("request builder")
                val res =
                    run {
                        open class Builder(
                            public var inner: Builder,
                            public var setHost: Boolean,
                            public var http09Responses: Boolean,
                        ) {
                            public open fun setHost(value: Boolean): Builder {
                                this.setHost = value
                                return this
                            }
            
                            public open fun http09Responses(value: Boolean): Builder {
                                this.http09Responses = value
                                this.inner.http09Responses(value)
                                return this
                            }
            
                            public open fun deref(): Builder = this.inner
            
                            public open fun derefMut(): Builder = this.inner
                        }
                        fun builderNew(): Builder = Builder(inner = builderNew(), setHost = true, http09Responses = false)
                        val builder = builderNew()
                        if (req.version() == Version.HTTP_09 && !builder.http09Responses) {
                            return Result.Err(Error.UnsupportedVersion)
                        }
                        if (req.version() == Version.HTTP_2) {
                            return Result.Err(Error.UnsupportedVersion)
                        }
                        val host = req.uri().host().okOr(Error.AbsoluteUriRequired)
                        val port = req.uri().portU16().unwrapOr(80)
                        val stream = TcpStream.connect(RustAllocString.from("$host:$port"))
                        val extra = HttpInfo(remoteAddr = stream.peerAddr().unwrap())
                        if (builder.setHost) {
                            val host1 = req.uri().host().expect("no host in uri")
                            val port1 = req.uri().portU16().expect("no port in uri")
                            val host2 = RustAllocString.from("$host1:$port1")
                            req.headersMut().append("Host", HeaderValue.fromStr(host2.asStr()).unwrap())
                        }
                        var (sender, conn) = builder.handshake(TokioIo.new(stream))
                        spawn(when (val matchVal = conn) {
                            is Result.Err -> {
                                val err = matchVal.errValue()
                                error("$err")
                            }
                            else -> {}
                        })
                        var builder1 = Uri.builder()
                        if (req.method() == Method.CONNECT) {
                            builder1 = builder1.authority(RustAllocString.from("${req.uri().host().unwrap()}:${req.uri().portU16().unwrap()}"))
                        } else {
                            builder1 = builder1.pathAndQuery(
                                req
                                    .uri()
                                    .pathAndQuery()
                                    .cloned()
                                    .unwrapOr(PathAndQuery.fromStatic("/")),
                            )
                        }
                        req.uriMut() = builder1.build().unwrap()
                        val resp = sender.sendRequest(req)
                        resp.extensionsMut().insert(extra)
                        Result.Ok(resp)
                    }
                val (tx, rx) = channel()
                val thread = io.github.kotlinmania.rustlang.std.thread.builder.Builder.new().name((RustAllocString.from("tcp-server<" + "client_100_continue" + ">")).asStr())
                thread.spawn({
                    var inc = server.accept().expect("accept").first
                    inc.setReadTimeout(Duration.fromSecs(5uL)).expect("set_read_timeout")
                    inc.setWriteTimeout(Duration.fromSecs(5uL)).expect("set_write_timeout")
                    val expected = RustAllocString.from("POST /continue HTTP/1.1\r\ncontent-length: 7\r\nhost: $addr\r\n\r\nfoo bar")
                    val buf = MutableList(4096) { 0 }
                    var n = 0
                    while (n < buf.len() && n < expected.len()) {
                        n +=
                            run {
                                val matchVal1 = inc.read(buf.subList(n, buf.size))
                                when (matchVal1) { is Result.Ok<*, *> -> {
                                    val n1 = matchVal1.okValue()
                                    n1
                                }; is Result.Err<*, *> -> {
                                    val e = matchVal1.errValue()
                                    error("failed to read request, partially read = ${s(buf[0 until n])}, error: $e")
                                } }
                            }
                    }
                    check(s(buf[0 until n]) == expected)
                    inc.writeAll("HTTP/1.1 100 Continue\r\n\r\nHTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n").expect("write_all")
                    tx.send(Result.Ok<Any?, Error>(Unit))
                }).expect("thread spawn")
                val rx1 = rx.expect("thread panicked")
                rt1.blockOn(tryJoin(res, rx1).mapOk({ r -> r.first })).map({ resp1 ->
                    val extra1 = resp1.extensionsMut().remove<HttpInfo>().expect("HttpConnector should set HttpInfo")
                    check(extra1.remoteAddr == addr)
                    resp1
                })
            }.expect("test")
        check(res1.status() == StatusCode.OK)
        val (body1, trailers) = rt.blockOn(concatWithTrailers(res1)).expect("body concat wait")
        val expectedResBody = Option.from(null).unwrapOrDefault()
        check(body1.asRef() == expectedResBody)
    }

    @kotlin.test.Test
    public fun clientConnectMethod() {
        tryInit()
        val rt = runtime()
        val res1 =
            run {
                val server = TcpListener.bind("127.0.0.1:0").expect("bind")
                val addr = server.localAddr().expect("local_addr")
                val rt1 = rt
                val body = BodyExt.boxed(Empty.new())
                var reqBuilder = Request.builder()
                run {
                    reqBuilder = reqBuilder.method(Method.CONNECT)
                }
                run {
                    reqBuilder = reqBuilder.uri(RustAllocString.from("$addr"))
                }
                val req = reqBuilder.body(body).expect("request builder")
                val res =
                    run {
                        open class Builder(
                            public var inner: Builder,
                            public var setHost: Boolean,
                            public var http09Responses: Boolean,
                        ) {
                            public open fun setHost(value: Boolean): Builder {
                                this.setHost = value
                                return this
                            }
            
                            public open fun http09Responses(value: Boolean): Builder {
                                this.http09Responses = value
                                this.inner.http09Responses(value)
                                return this
                            }
            
                            public open fun deref(): Builder = this.inner
            
                            public open fun derefMut(): Builder = this.inner
                        }
                        fun builderNew(): Builder = Builder(inner = builderNew(), setHost = true, http09Responses = false)
                        val builder = builderNew()
                        if (req.version() == Version.HTTP_09 && !builder.http09Responses) {
                            return Result.Err(Error.UnsupportedVersion)
                        }
                        if (req.version() == Version.HTTP_2) {
                            return Result.Err(Error.UnsupportedVersion)
                        }
                        val host = req.uri().host().okOr(Error.AbsoluteUriRequired)
                        val port = req.uri().portU16().unwrapOr(80)
                        val stream = TcpStream.connect(RustAllocString.from("$host:$port"))
                        val extra = HttpInfo(remoteAddr = stream.peerAddr().unwrap())
                        if (builder.setHost) {
                            val host1 = req.uri().host().expect("no host in uri")
                            val port1 = req.uri().portU16().expect("no port in uri")
                            val host2 = RustAllocString.from("$host1:$port1")
                            req.headersMut().append("Host", HeaderValue.fromStr(host2.asStr()).unwrap())
                        }
                        var (sender, conn) = builder.handshake(TokioIo.new(stream))
                        spawn(when (val matchVal = conn) {
                            is Result.Err -> {
                                val err = matchVal.errValue()
                                error("$err")
                            }
                            else -> {}
                        })
                        var builder1 = Uri.builder()
                        if (req.method() == Method.CONNECT) {
                            builder1 = builder1.authority(RustAllocString.from("${req.uri().host().unwrap()}:${req.uri().portU16().unwrap()}"))
                        } else {
                            builder1 = builder1.pathAndQuery(
                                req
                                    .uri()
                                    .pathAndQuery()
                                    .cloned()
                                    .unwrapOr(PathAndQuery.fromStatic("/")),
                            )
                        }
                        req.uriMut() = builder1.build().unwrap()
                        val resp = sender.sendRequest(req)
                        resp.extensionsMut().insert(extra)
                        Result.Ok(resp)
                    }
                val (tx, rx) = channel()
                val thread = io.github.kotlinmania.rustlang.std.thread.builder.Builder.new().name((RustAllocString.from("tcp-server<" + "client_connect_method" + ">")).asStr())
                thread.spawn({
                    var inc = server.accept().expect("accept").first
                    inc.setReadTimeout(Duration.fromSecs(5uL)).expect("set_read_timeout")
                    inc.setWriteTimeout(Duration.fromSecs(5uL)).expect("set_write_timeout")
                    val expected = RustAllocString.from("CONNECT $addr HTTP/1.1\r\nhost: $addr\r\n\r\n")
                    val buf = MutableList(4096) { 0 }
                    var n = 0
                    while (n < buf.len() && n < expected.len()) {
                        n +=
                            run {
                                val matchVal1 = inc.read(buf.subList(n, buf.size))
                                when (matchVal1) { is Result.Ok<*, *> -> {
                                    val n1 = matchVal1.okValue()
                                    n1
                                }; is Result.Err<*, *> -> {
                                    val e = matchVal1.errValue()
                                    error("failed to read request, partially read = ${s(buf[0 until n])}, error: $e")
                                } }
                            }
                    }
                    check(s(buf[0 until n]) == expected)
                    inc.writeAll("HTTP/1.1 200 OK\r\n\r\n").expect("write_all")
                    tx.send(Result.Ok<Any?, Error>(Unit))
                }).expect("thread spawn")
                val rx1 = rx.expect("thread panicked")
                rt1.blockOn(tryJoin(res, rx1).mapOk({ r -> r.first })).map({ resp1 ->
                    val extra1 = resp1.extensionsMut().remove<HttpInfo>().expect("HttpConnector should set HttpInfo")
                    check(extra1.remoteAddr == addr)
                    resp1
                })
            }.expect("test")
        check(res1.status() == StatusCode.OK)
        val (body1, trailers) = rt.blockOn(concatWithTrailers(res1)).expect("body concat wait")
        val expectedResBody = Option.from(null).unwrapOrDefault()
        check(body1.asRef() == expectedResBody)
    }

    @kotlin.test.Test
    public fun clientConnectMethodWithAbsoluteUri() {
        tryInit()
        val rt = runtime()
        val res1 =
            run {
                val server = TcpListener.bind("127.0.0.1:0").expect("bind")
                val addr = server.localAddr().expect("local_addr")
                val rt1 = rt
                val body = BodyExt.boxed(Empty.new())
                var reqBuilder = Request.builder()
                run {
                    reqBuilder = reqBuilder.method(Method.CONNECT)
                }
                run {
                    reqBuilder = reqBuilder.uri(RustAllocString.from("http://$addr"))
                }
                val req = reqBuilder.body(body).expect("request builder")
                val res =
                    run {
                        open class Builder(
                            public var inner: Builder,
                            public var setHost: Boolean,
                            public var http09Responses: Boolean,
                        ) {
                            public open fun setHost(value: Boolean): Builder {
                                this.setHost = value
                                return this
                            }
            
                            public open fun http09Responses(value: Boolean): Builder {
                                this.http09Responses = value
                                this.inner.http09Responses(value)
                                return this
                            }
            
                            public open fun deref(): Builder = this.inner
            
                            public open fun derefMut(): Builder = this.inner
                        }
                        fun builderNew(): Builder = Builder(inner = builderNew(), setHost = true, http09Responses = false)
                        val builder = builderNew()
                        if (req.version() == Version.HTTP_09 && !builder.http09Responses) {
                            return Result.Err(Error.UnsupportedVersion)
                        }
                        if (req.version() == Version.HTTP_2) {
                            return Result.Err(Error.UnsupportedVersion)
                        }
                        val host = req.uri().host().okOr(Error.AbsoluteUriRequired)
                        val port = req.uri().portU16().unwrapOr(80)
                        val stream = TcpStream.connect(RustAllocString.from("$host:$port"))
                        val extra = HttpInfo(remoteAddr = stream.peerAddr().unwrap())
                        if (builder.setHost) {
                            val host1 = req.uri().host().expect("no host in uri")
                            val port1 = req.uri().portU16().expect("no port in uri")
                            val host2 = RustAllocString.from("$host1:$port1")
                            req.headersMut().append("Host", HeaderValue.fromStr(host2.asStr()).unwrap())
                        }
                        var (sender, conn) = builder.handshake(TokioIo.new(stream))
                        spawn(when (val matchVal = conn) {
                            is Result.Err -> {
                                val err = matchVal.errValue()
                                error("$err")
                            }
                            else -> {}
                        })
                        var builder1 = Uri.builder()
                        if (req.method() == Method.CONNECT) {
                            builder1 = builder1.authority(RustAllocString.from("${req.uri().host().unwrap()}:${req.uri().portU16().unwrap()}"))
                        } else {
                            builder1 = builder1.pathAndQuery(
                                req
                                    .uri()
                                    .pathAndQuery()
                                    .cloned()
                                    .unwrapOr(PathAndQuery.fromStatic("/")),
                            )
                        }
                        req.uriMut() = builder1.build().unwrap()
                        val resp = sender.sendRequest(req)
                        resp.extensionsMut().insert(extra)
                        Result.Ok(resp)
                    }
                val (tx, rx) = channel()
                val thread = io.github.kotlinmania.rustlang.std.thread.builder.Builder.new().name((RustAllocString.from("tcp-server<" + "client_connect_method_with_absolute_uri" + ">")).asStr())
                thread.spawn({
                    var inc = server.accept().expect("accept").first
                    inc.setReadTimeout(Duration.fromSecs(5uL)).expect("set_read_timeout")
                    inc.setWriteTimeout(Duration.fromSecs(5uL)).expect("set_write_timeout")
                    val expected = RustAllocString.from("CONNECT $addr HTTP/1.1\r\nhost: $addr\r\n\r\n")
                    val buf = MutableList(4096) { 0 }
                    var n = 0
                    while (n < buf.len() && n < expected.len()) {
                        n +=
                            run {
                                val matchVal1 = inc.read(buf.subList(n, buf.size))
                                when (matchVal1) { is Result.Ok<*, *> -> {
                                    val n1 = matchVal1.okValue()
                                    n1
                                }; is Result.Err<*, *> -> {
                                    val e = matchVal1.errValue()
                                    error("failed to read request, partially read = ${s(buf[0 until n])}, error: $e")
                                } }
                            }
                    }
                    check(s(buf[0 until n]) == expected)
                    inc.writeAll("HTTP/1.1 200 OK\r\n\r\n").expect("write_all")
                    tx.send(Result.Ok<Any?, Error>(Unit))
                }).expect("thread spawn")
                val rx1 = rx.expect("thread panicked")
                rt1.blockOn(tryJoin(res, rx1).mapOk({ r -> r.first })).map({ resp1 ->
                    val extra1 = resp1.extensionsMut().remove<HttpInfo>().expect("HttpConnector should set HttpInfo")
                    check(extra1.remoteAddr == addr)
                    resp1
                })
            }.expect("test")
        check(res1.status() == StatusCode.OK)
        val (body1, trailers) = rt.blockOn(concatWithTrailers(res1)).expect("body concat wait")
        val expectedResBody = Option.from(null).unwrapOrDefault()
        check(body1.asRef() == expectedResBody)
    }

    @kotlin.test.Test
    public fun clientSetHostFalse() {
        tryInit()
        val rt = runtime()
        val res1 =
            run {
                val server = TcpListener.bind("127.0.0.1:0").expect("bind")
                val addr = server.localAddr().expect("local_addr")
                val rt1 = rt
                val body = BodyExt.boxed(Empty.new())
                var reqBuilder = Request.builder()
                run {
                    reqBuilder = reqBuilder.method(Method.GET)
                }
                run {
                    reqBuilder = reqBuilder.uri(RustAllocString.from("http://$addr/no-host/$addr"))
                }
                val req = reqBuilder.body(body).expect("request builder")
                val res =
                    run {
                        open class Builder(
                            public var inner: Builder,
                            public var setHost: Boolean,
                            public var http09Responses: Boolean,
                        ) {
                            public open fun setHost(value: Boolean): Builder {
                                this.setHost = value
                                return this
                            }
            
                            public open fun http09Responses(value: Boolean): Builder {
                                this.http09Responses = value
                                this.inner.http09Responses(value)
                                return this
                            }
            
                            public open fun deref(): Builder = this.inner
            
                            public open fun derefMut(): Builder = this.inner
                        }
                        fun builderNew(): Builder = Builder(inner = builderNew(), setHost = true, http09Responses = false)
                        val builder = builderNew()
                        builder.setHost(false)
                        if (req.version() == Version.HTTP_09 && !builder.http09Responses) {
                            return Result.Err(Error.UnsupportedVersion)
                        }
                        if (req.version() == Version.HTTP_2) {
                            return Result.Err(Error.UnsupportedVersion)
                        }
                        val host = req.uri().host().okOr(Error.AbsoluteUriRequired)
                        val port = req.uri().portU16().unwrapOr(80)
                        val stream = TcpStream.connect(RustAllocString.from("$host:$port"))
                        val extra = HttpInfo(remoteAddr = stream.peerAddr().unwrap())
                        if (builder.setHost) {
                            val host1 = req.uri().host().expect("no host in uri")
                            val port1 = req.uri().portU16().expect("no port in uri")
                            val host2 = RustAllocString.from("$host1:$port1")
                            req.headersMut().append("Host", HeaderValue.fromStr(host2.asStr()).unwrap())
                        }
                        var (sender, conn) = builder.handshake(TokioIo.new(stream))
                        spawn(when (val matchVal = conn) {
                            is Result.Err -> {
                                val err = matchVal.errValue()
                                error("$err")
                            }
                            else -> {}
                        })
                        var builder1 = Uri.builder()
                        if (req.method() == Method.CONNECT) {
                            builder1 = builder1.authority(RustAllocString.from("${req.uri().host().unwrap()}:${req.uri().portU16().unwrap()}"))
                        } else {
                            builder1 = builder1.pathAndQuery(
                                req
                                    .uri()
                                    .pathAndQuery()
                                    .cloned()
                                    .unwrapOr(PathAndQuery.fromStatic("/")),
                            )
                        }
                        req.uriMut() = builder1.build().unwrap()
                        val resp = sender.sendRequest(req)
                        resp.extensionsMut().insert(extra)
                        Result.Ok(resp)
                    }
                val (tx, rx) = channel()
                val thread = io.github.kotlinmania.rustlang.std.thread.builder.Builder.new().name((RustAllocString.from("tcp-server<" + "client_set_host_false" + ">")).asStr())
                thread.spawn({
                    var inc = server.accept().expect("accept").first
                    inc.setReadTimeout(Duration.fromSecs(5uL)).expect("set_read_timeout")
                    inc.setWriteTimeout(Duration.fromSecs(5uL)).expect("set_write_timeout")
                    val expected = RustAllocString.from("GET /no-host/$addr HTTP/1.1\r\n\r\n")
                    val buf = MutableList(4096) { 0 }
                    var n = 0
                    while (n < buf.len() && n < expected.len()) {
                        n +=
                            run {
                                val matchVal1 = inc.read(buf.subList(n, buf.size))
                                when (matchVal1) { is Result.Ok<*, *> -> {
                                    val n1 = matchVal1.okValue()
                                    n1
                                }; is Result.Err<*, *> -> {
                                    val e = matchVal1.errValue()
                                    error("failed to read request, partially read = ${s(buf[0 until n])}, error: $e")
                                } }
                            }
                    }
                    check(s(buf[0 until n]) == expected)
                    inc.writeAll("HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n").expect("write_all")
                    tx.send(Result.Ok<Any?, Error>(Unit))
                }).expect("thread spawn")
                val rx1 = rx.expect("thread panicked")
                rt1.blockOn(tryJoin(res, rx1).mapOk({ r -> r.first })).map({ resp1 ->
                    val extra1 = resp1.extensionsMut().remove<HttpInfo>().expect("HttpConnector should set HttpInfo")
                    check(extra1.remoteAddr == addr)
                    resp1
                })
            }.expect("test")
        check(res1.status() == StatusCode.OK)
        val (body1, trailers) = rt.blockOn(concatWithTrailers(res1)).expect("body concat wait")
        val expectedResBody = Option.from(null).unwrapOrDefault()
        check(body1.asRef() == expectedResBody)
    }

    @kotlin.test.Test
    public fun clientSetHttp1TitleCaseHeaders() {
        tryInit()
        val rt = runtime()
        val res1 =
            run {
                val server = TcpListener.bind("127.0.0.1:0").expect("bind")
                val addr = server.localAddr().expect("local_addr")
                val rt1 = rt
                val body = BodyExt.boxed(Empty.new())
                var reqBuilder = Request.builder()
                run {
                    reqBuilder = reqBuilder.method(Method.GET)
                }
                run {
                    reqBuilder = reqBuilder.uri(RustAllocString.from("http://$addr/"))
                }
                run {
                    reqBuilder = reqBuilder.header("X-Test-Header", "test")
                }
                val req = reqBuilder.body(body).expect("request builder")
                val res =
                    run {
                        open class Builder(
                            public var inner: Builder,
                            public var setHost: Boolean,
                            public var http09Responses: Boolean,
                        ) {
                            public open fun setHost(value: Boolean): Builder {
                                this.setHost = value
                                return this
                            }
            
                            public open fun http09Responses(value: Boolean): Builder {
                                this.http09Responses = value
                                this.inner.http09Responses(value)
                                return this
                            }
            
                            public open fun deref(): Builder = this.inner
            
                            public open fun derefMut(): Builder = this.inner
                        }
                        fun builderNew(): Builder = Builder(inner = builderNew(), setHost = true, http09Responses = false)
                        val builder = builderNew()
                        builder.titleCaseHeaders(true)
                        if (req.version() == Version.HTTP_09 && !builder.http09Responses) {
                            return Result.Err(Error.UnsupportedVersion)
                        }
                        if (req.version() == Version.HTTP_2) {
                            return Result.Err(Error.UnsupportedVersion)
                        }
                        val host = req.uri().host().okOr(Error.AbsoluteUriRequired)
                        val port = req.uri().portU16().unwrapOr(80)
                        val stream = TcpStream.connect(RustAllocString.from("$host:$port"))
                        val extra = HttpInfo(remoteAddr = stream.peerAddr().unwrap())
                        if (builder.setHost) {
                            val host1 = req.uri().host().expect("no host in uri")
                            val port1 = req.uri().portU16().expect("no port in uri")
                            val host2 = RustAllocString.from("$host1:$port1")
                            req.headersMut().append("Host", HeaderValue.fromStr(host2.asStr()).unwrap())
                        }
                        var (sender, conn) = builder.handshake(TokioIo.new(stream))
                        spawn(when (val matchVal = conn) {
                            is Result.Err -> {
                                val err = matchVal.errValue()
                                error("$err")
                            }
                            else -> {}
                        })
                        var builder1 = Uri.builder()
                        if (req.method() == Method.CONNECT) {
                            builder1 = builder1.authority(RustAllocString.from("${req.uri().host().unwrap()}:${req.uri().portU16().unwrap()}"))
                        } else {
                            builder1 = builder1.pathAndQuery(
                                req
                                    .uri()
                                    .pathAndQuery()
                                    .cloned()
                                    .unwrapOr(PathAndQuery.fromStatic("/")),
                            )
                        }
                        req.uriMut() = builder1.build().unwrap()
                        val resp = sender.sendRequest(req)
                        resp.extensionsMut().insert(extra)
                        Result.Ok(resp)
                    }
                val (tx, rx) = channel()
                val thread = io.github.kotlinmania.rustlang.std.thread.builder.Builder.new().name((RustAllocString.from("tcp-server<" + "client_set_http1_title_case_headers" + ">")).asStr())
                thread.spawn({
                    var inc = server.accept().expect("accept").first
                    inc.setReadTimeout(Duration.fromSecs(5uL)).expect("set_read_timeout")
                    inc.setWriteTimeout(Duration.fromSecs(5uL)).expect("set_write_timeout")
                    val expected = RustAllocString.from("GET / HTTP/1.1\r\nX-Test-Header: test\r\nHost: $addr\r\n\r\n")
                    val buf = MutableList(4096) { 0 }
                    var n = 0
                    while (n < buf.len() && n < expected.len()) {
                        n +=
                            run {
                                val matchVal1 = inc.read(buf.subList(n, buf.size))
                                when (matchVal1) { is Result.Ok<*, *> -> {
                                    val n1 = matchVal1.okValue()
                                    n1
                                }; is Result.Err<*, *> -> {
                                    val e = matchVal1.errValue()
                                    error("failed to read request, partially read = ${s(buf[0 until n])}, error: $e")
                                } }
                            }
                    }
                    check(s(buf[0 until n]) == expected)
                    inc.writeAll("HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n").expect("write_all")
                    tx.send(Result.Ok<Any?, Error>(Unit))
                }).expect("thread spawn")
                val rx1 = rx.expect("thread panicked")
                rt1.blockOn(tryJoin(res, rx1).mapOk({ r -> r.first })).map({ resp1 ->
                    val extra1 = resp1.extensionsMut().remove<HttpInfo>().expect("HttpConnector should set HttpInfo")
                    check(extra1.remoteAddr == addr)
                    resp1
                })
            }.expect("test")
        check(res1.status() == StatusCode.OK)
        val (body1, trailers) = rt.blockOn(concatWithTrailers(res1)).expect("body concat wait")
        val expectedResBody = Option.from(null).unwrapOrDefault()
        check(body1.asRef() == expectedResBody)
    }

    @kotlin.test.Test
    public fun clientH1RejectsHttp2() {
        ClientH1RejectsHttp2Scope.run()
    }

    @kotlin.test.Test
    public fun clientAlwaysRejectsHttp09() {
        ClientAlwaysRejectsHttp09Scope.run()
    }

    @kotlin.test.Test
    public fun clientHandlesContentlengthValuesOnSameLine() {
        tryInit()
        val rt = runtime()
        val res1 =
            run {
                val server = TcpListener.bind("127.0.0.1:0").expect("bind")
                val addr = server.localAddr().expect("local_addr")
                val rt1 = rt
                val body = BodyExt.boxed(Empty.new())
                var reqBuilder = Request.builder()
                run {
                    reqBuilder = reqBuilder.method(Method.GET)
                }
                run {
                    reqBuilder = reqBuilder.uri(RustAllocString.from("http://$addr/foo"))
                }
                val req = reqBuilder.body(body).expect("request builder")
                val res =
                    run {
                        open class Builder(
                            public var inner: Builder,
                            public var setHost: Boolean,
                            public var http09Responses: Boolean,
                        ) {
                            public open fun setHost(value: Boolean): Builder {
                                this.setHost = value
                                return this
                            }
            
                            public open fun http09Responses(value: Boolean): Builder {
                                this.http09Responses = value
                                this.inner.http09Responses(value)
                                return this
                            }
            
                            public open fun deref(): Builder = this.inner
            
                            public open fun derefMut(): Builder = this.inner
                        }
                        fun builderNew(): Builder = Builder(inner = builderNew(), setHost = true, http09Responses = false)
                        val builder = builderNew()
                        if (req.version() == Version.HTTP_09 && !builder.http09Responses) {
                            return Result.Err(Error.UnsupportedVersion)
                        }
                        if (req.version() == Version.HTTP_2) {
                            return Result.Err(Error.UnsupportedVersion)
                        }
                        val host = req.uri().host().okOr(Error.AbsoluteUriRequired)
                        val port = req.uri().portU16().unwrapOr(80)
                        val stream = TcpStream.connect(RustAllocString.from("$host:$port"))
                        val extra = HttpInfo(remoteAddr = stream.peerAddr().unwrap())
                        if (builder.setHost) {
                            val host1 = req.uri().host().expect("no host in uri")
                            val port1 = req.uri().portU16().expect("no port in uri")
                            val host2 = RustAllocString.from("$host1:$port1")
                            req.headersMut().append("Host", HeaderValue.fromStr(host2.asStr()).unwrap())
                        }
                        var (sender, conn) = builder.handshake(TokioIo.new(stream))
                        spawn(when (val matchVal = conn) {
                            is Result.Err -> {
                                val err = matchVal.errValue()
                                error("$err")
                            }
                            else -> {}
                        })
                        var builder1 = Uri.builder()
                        if (req.method() == Method.CONNECT) {
                            builder1 = builder1.authority(RustAllocString.from("${req.uri().host().unwrap()}:${req.uri().portU16().unwrap()}"))
                        } else {
                            builder1 = builder1.pathAndQuery(
                                req
                                    .uri()
                                    .pathAndQuery()
                                    .cloned()
                                    .unwrapOr(PathAndQuery.fromStatic("/")),
                            )
                        }
                        req.uriMut() = builder1.build().unwrap()
                        val resp = sender.sendRequest(req)
                        resp.extensionsMut().insert(extra)
                        Result.Ok(resp)
                    }
                val (tx, rx) = channel()
                val thread = io.github.kotlinmania.rustlang.std.thread.builder.Builder.new().name((RustAllocString.from("tcp-server<" + "client_handles_contentlength_values_on_same_line" + ">")).asStr())
                thread.spawn({
                    var inc = server.accept().expect("accept").first
                    inc.setReadTimeout(Duration.fromSecs(5uL)).expect("set_read_timeout")
                    inc.setWriteTimeout(Duration.fromSecs(5uL)).expect("set_write_timeout")
                    val expected = RustAllocString.from("GET /foo HTTP/1.1\r\nhost: $addr\r\n\r\n")
                    val buf = MutableList(4096) { 0 }
                    var n = 0
                    while (n < buf.len() && n < expected.len()) {
                        n +=
                            run {
                                val matchVal1 = inc.read(buf.subList(n, buf.size))
                                when (matchVal1) { is Result.Ok<*, *> -> {
                                    val n1 = matchVal1.okValue()
                                    n1
                                }; is Result.Err<*, *> -> {
                                    val e = matchVal1.errValue()
                                    error("failed to read request, partially read = ${s(buf[0 until n])}, error: $e")
                                } }
                            }
                    }
                    check(s(buf[0 until n]) == expected)
                    inc.writeAll("HTTP/1.1 200 OK\r\nContent-Length: 3,3\r\nContent-Length: 3,3\r\n\r\nabc\r\n").expect("write_all")
                    tx.send(Result.Ok<Any?, Error>(Unit))
                }).expect("thread spawn")
                val rx1 = rx.expect("thread panicked")
                rt1.blockOn(tryJoin(res, rx1).mapOk({ r -> r.first })).map({ resp1 ->
                    val extra1 = resp1.extensionsMut().remove<HttpInfo>().expect("HttpConnector should set HttpInfo")
                    check(extra1.remoteAddr == addr)
                    resp1
                })
            }.expect("test")
        check(res1.status() == StatusCode.OK)
        val (body1, trailers) = rt.blockOn(concatWithTrailers(res1)).expect("body concat wait")
        val expectedResBody = Option.from("abc".encodeToByteArray()).unwrapOrDefault()
        check(body1.asRef() == expectedResBody)
    }

    @kotlin.test.Test
    public fun clientAllowsHttp09WhenRequested() {
        tryInit()
        val rt = runtime()
        val res1 =
            run {
                val server = TcpListener.bind("127.0.0.1:0").expect("bind")
                val addr = server.localAddr().expect("local_addr")
                val rt1 = rt
                val body = BodyExt.boxed(Empty.new())
                var reqBuilder = Request.builder()
                run {
                    reqBuilder = reqBuilder.method(Method.GET)
                }
                run {
                    reqBuilder = reqBuilder.uri(RustAllocString.from("http://$addr/"))
                }
                val req = reqBuilder.body(body).expect("request builder")
                val res =
                    run {
                        open class Builder(
                            public var inner: Builder,
                            public var setHost: Boolean,
                            public var http09Responses: Boolean,
                        ) {
                            public open fun setHost(value: Boolean): Builder {
                                this.setHost = value
                                return this
                            }
            
                            public open fun http09Responses(value: Boolean): Builder {
                                this.http09Responses = value
                                this.inner.http09Responses(value)
                                return this
                            }
            
                            public open fun deref(): Builder = this.inner
            
                            public open fun derefMut(): Builder = this.inner
                        }
                        fun builderNew(): Builder = Builder(inner = builderNew(), setHost = true, http09Responses = false)
                        val builder = builderNew()
                        builder.http09Responses(true)
                        if (req.version() == Version.HTTP_09 && !builder.http09Responses) {
                            return Result.Err(Error.UnsupportedVersion)
                        }
                        if (req.version() == Version.HTTP_2) {
                            return Result.Err(Error.UnsupportedVersion)
                        }
                        val host = req.uri().host().okOr(Error.AbsoluteUriRequired)
                        val port = req.uri().portU16().unwrapOr(80)
                        val stream = TcpStream.connect(RustAllocString.from("$host:$port"))
                        val extra = HttpInfo(remoteAddr = stream.peerAddr().unwrap())
                        if (builder.setHost) {
                            val host1 = req.uri().host().expect("no host in uri")
                            val port1 = req.uri().portU16().expect("no port in uri")
                            val host2 = RustAllocString.from("$host1:$port1")
                            req.headersMut().append("Host", HeaderValue.fromStr(host2.asStr()).unwrap())
                        }
                        var (sender, conn) = builder.handshake(TokioIo.new(stream))
                        spawn(when (val matchVal = conn) {
                            is Result.Err -> {
                                val err = matchVal.errValue()
                                error("$err")
                            }
                            else -> {}
                        })
                        var builder1 = Uri.builder()
                        if (req.method() == Method.CONNECT) {
                            builder1 = builder1.authority(RustAllocString.from("${req.uri().host().unwrap()}:${req.uri().portU16().unwrap()}"))
                        } else {
                            builder1 = builder1.pathAndQuery(
                                req
                                    .uri()
                                    .pathAndQuery()
                                    .cloned()
                                    .unwrapOr(PathAndQuery.fromStatic("/")),
                            )
                        }
                        req.uriMut() = builder1.build().unwrap()
                        val resp = sender.sendRequest(req)
                        resp.extensionsMut().insert(extra)
                        Result.Ok(resp)
                    }
                val (tx, rx) = channel()
                val thread = io.github.kotlinmania.rustlang.std.thread.builder.Builder.new().name((RustAllocString.from("tcp-server<" + "client_allows_http09_when_requested" + ">")).asStr())
                thread.spawn({
                    var inc = server.accept().expect("accept").first
                    inc.setReadTimeout(Duration.fromSecs(5uL)).expect("set_read_timeout")
                    inc.setWriteTimeout(Duration.fromSecs(5uL)).expect("set_write_timeout")
                    val expected = RustAllocString.from("GET / HTTP/1.1\r\nhost: $addr\r\n\r\n")
                    val buf = MutableList(4096) { 0 }
                    var n = 0
                    while (n < buf.len() && n < expected.len()) {
                        n +=
                            run {
                                val matchVal1 = inc.read(buf.subList(n, buf.size))
                                when (matchVal1) { is Result.Ok<*, *> -> {
                                    val n1 = matchVal1.okValue()
                                    n1
                                }; is Result.Err<*, *> -> {
                                    val e = matchVal1.errValue()
                                    error("failed to read request, partially read = ${s(buf[0 until n])}, error: $e")
                                } }
                            }
                    }
                    check(s(buf[0 until n]) == expected)
                    inc.writeAll("Mmmmh, baguettes.").expect("write_all")
                    tx.send(Result.Ok<Any?, Error>(Unit))
                }).expect("thread spawn")
                val rx1 = rx.expect("thread panicked")
                rt1.blockOn(tryJoin(res, rx1).mapOk({ r -> r.first })).map({ resp1 ->
                    val extra1 = resp1.extensionsMut().remove<HttpInfo>().expect("HttpConnector should set HttpInfo")
                    check(extra1.remoteAddr == addr)
                    resp1
                })
            }.expect("test")
        check(res1.status() == StatusCode.OK)
        val (body1, trailers) = rt.blockOn(concatWithTrailers(res1)).expect("body concat wait")
        val expectedResBody = Option.from("Mmmmh, baguettes.".encodeToByteArray()).unwrapOrDefault()
        check(body1.asRef() == expectedResBody)
    }

    @kotlin.test.Test
    public fun clientObsFoldHeaders() {
        tryInit()
        val rt = runtime()
        val res1 =
            run {
                val server = TcpListener.bind("127.0.0.1:0").expect("bind")
                val addr = server.localAddr().expect("local_addr")
                val rt1 = rt
                val body = BodyExt.boxed(Empty.new())
                var reqBuilder = Request.builder()
                run {
                    reqBuilder = reqBuilder.method(Method.GET)
                }
                run {
                    reqBuilder = reqBuilder.uri(RustAllocString.from("http://$addr/"))
                }
                val req = reqBuilder.body(body).expect("request builder")
                val res =
                    run {
                        open class Builder(
                            public var inner: Builder,
                            public var setHost: Boolean,
                            public var http09Responses: Boolean,
                        ) {
                            public open fun setHost(value: Boolean): Builder {
                                this.setHost = value
                                return this
                            }
            
                            public open fun http09Responses(value: Boolean): Builder {
                                this.http09Responses = value
                                this.inner.http09Responses(value)
                                return this
                            }
            
                            public open fun deref(): Builder = this.inner
            
                            public open fun derefMut(): Builder = this.inner
                        }
                        fun builderNew(): Builder = Builder(inner = builderNew(), setHost = true, http09Responses = false)
                        val builder = builderNew()
                        builder.allowObsoleteMultilineHeadersInResponses(true)
                        if (req.version() == Version.HTTP_09 && !builder.http09Responses) {
                            return Result.Err(Error.UnsupportedVersion)
                        }
                        if (req.version() == Version.HTTP_2) {
                            return Result.Err(Error.UnsupportedVersion)
                        }
                        val host = req.uri().host().okOr(Error.AbsoluteUriRequired)
                        val port = req.uri().portU16().unwrapOr(80)
                        val stream = TcpStream.connect(RustAllocString.from("$host:$port"))
                        val extra = HttpInfo(remoteAddr = stream.peerAddr().unwrap())
                        if (builder.setHost) {
                            val host1 = req.uri().host().expect("no host in uri")
                            val port1 = req.uri().portU16().expect("no port in uri")
                            val host2 = RustAllocString.from("$host1:$port1")
                            req.headersMut().append("Host", HeaderValue.fromStr(host2.asStr()).unwrap())
                        }
                        var (sender, conn) = builder.handshake(TokioIo.new(stream))
                        spawn(when (val matchVal = conn) {
                            is Result.Err -> {
                                val err = matchVal.errValue()
                                error("$err")
                            }
                            else -> {}
                        })
                        var builder1 = Uri.builder()
                        if (req.method() == Method.CONNECT) {
                            builder1 = builder1.authority(RustAllocString.from("${req.uri().host().unwrap()}:${req.uri().portU16().unwrap()}"))
                        } else {
                            builder1 = builder1.pathAndQuery(
                                req
                                    .uri()
                                    .pathAndQuery()
                                    .cloned()
                                    .unwrapOr(PathAndQuery.fromStatic("/")),
                            )
                        }
                        req.uriMut() = builder1.build().unwrap()
                        val resp = sender.sendRequest(req)
                        resp.extensionsMut().insert(extra)
                        Result.Ok(resp)
                    }
                val (tx, rx) = channel()
                val thread = io.github.kotlinmania.rustlang.std.thread.builder.Builder.new().name((RustAllocString.from("tcp-server<" + "client_obs_fold_headers" + ">")).asStr())
                thread.spawn({
                    var inc = server.accept().expect("accept").first
                    inc.setReadTimeout(Duration.fromSecs(5uL)).expect("set_read_timeout")
                    inc.setWriteTimeout(Duration.fromSecs(5uL)).expect("set_write_timeout")
                    val expected = RustAllocString.from("GET / HTTP/1.1\r\nhost: $addr\r\n\r\n")
                    val buf = MutableList(4096) { 0 }
                    var n = 0
                    while (n < buf.len() && n < expected.len()) {
                        n +=
                            run {
                                val matchVal1 = inc.read(buf.subList(n, buf.size))
                                when (matchVal1) { is Result.Ok<*, *> -> {
                                    val n1 = matchVal1.okValue()
                                    n1
                                }; is Result.Err<*, *> -> {
                                    val e = matchVal1.errValue()
                                    error("failed to read request, partially read = ${s(buf[0 until n])}, error: $e")
                                } }
                            }
                    }
                    check(s(buf[0 until n]) == expected)
                    inc.writeAll("HTTP/1.1 200 OK\r\nContent-Length: 0\r\nFold: just\r\n some\r\n\t folding\r\n\r\n").expect("write_all")
                    tx.send(Result.Ok<Any?, Error>(Unit))
                }).expect("thread spawn")
                val rx1 = rx.expect("thread panicked")
                rt1.blockOn(tryJoin(res, rx1).mapOk({ r -> r.first })).map({ resp1 ->
                    val extra1 = resp1.extensionsMut().remove<HttpInfo>().expect("HttpConnector should set HttpInfo")
                    check(extra1.remoteAddr == addr)
                    resp1
                })
            }.expect("test")
        check(res1.status() == StatusCode.OK)
        check((res1.headers().get("fold") ?: error("response header '\"fold\"'")) == "just some folding")
        val (body1, trailers) = rt.blockOn(concatWithTrailers(res1)).expect("body concat wait")
        val expectedResBody = Option.from(null).unwrapOrDefault()
        check(body1.asRef() == expectedResBody)
    }

    @kotlin.test.Test
    public fun clientHopByHopHeaders() {
        tryInit()
        val rt = runtime()
        val res1 =
            run {
                val server = TcpListener.bind("127.0.0.1:0").expect("bind")
                val addr = server.localAddr().expect("local_addr")
                val rt1 = rt
                val body = BodyExt.boxed(Empty.new())
                var reqBuilder = Request.builder()
                run {
                    reqBuilder = reqBuilder.method(Method.GET)
                }
                run {
                    reqBuilder = reqBuilder.uri(RustAllocString.from("http://$addr/"))
                }
                run {
                    reqBuilder = reqBuilder.header("connection", "close, x-hop")
                    reqBuilder = reqBuilder.header("x-hop", "...")
                }
                val req = reqBuilder.body(body).expect("request builder")
                val res =
                    run {
                        open class Builder(
                            public var inner: Builder,
                            public var setHost: Boolean,
                            public var http09Responses: Boolean,
                        ) {
                            public open fun setHost(value: Boolean): Builder {
                                this.setHost = value
                                return this
                            }
            
                            public open fun http09Responses(value: Boolean): Builder {
                                this.http09Responses = value
                                this.inner.http09Responses(value)
                                return this
                            }
            
                            public open fun deref(): Builder = this.inner
            
                            public open fun derefMut(): Builder = this.inner
                        }
                        fun builderNew(): Builder = Builder(inner = builderNew(), setHost = true, http09Responses = false)
                        val builder = builderNew()
                        if (req.version() == Version.HTTP_09 && !builder.http09Responses) {
                            return Result.Err(Error.UnsupportedVersion)
                        }
                        if (req.version() == Version.HTTP_2) {
                            return Result.Err(Error.UnsupportedVersion)
                        }
                        val host = req.uri().host().okOr(Error.AbsoluteUriRequired)
                        val port = req.uri().portU16().unwrapOr(80)
                        val stream = TcpStream.connect(RustAllocString.from("$host:$port"))
                        val extra = HttpInfo(remoteAddr = stream.peerAddr().unwrap())
                        if (builder.setHost) {
                            val host1 = req.uri().host().expect("no host in uri")
                            val port1 = req.uri().portU16().expect("no port in uri")
                            val host2 = RustAllocString.from("$host1:$port1")
                            req.headersMut().append("Host", HeaderValue.fromStr(host2.asStr()).unwrap())
                        }
                        var (sender, conn) = builder.handshake(TokioIo.new(stream))
                        spawn(when (val matchVal = conn) {
                            is Result.Err -> {
                                val err = matchVal.errValue()
                                error("$err")
                            }
                            else -> {}
                        })
                        var builder1 = Uri.builder()
                        if (req.method() == Method.CONNECT) {
                            builder1 = builder1.authority(RustAllocString.from("${req.uri().host().unwrap()}:${req.uri().portU16().unwrap()}"))
                        } else {
                            builder1 = builder1.pathAndQuery(
                                req
                                    .uri()
                                    .pathAndQuery()
                                    .cloned()
                                    .unwrapOr(PathAndQuery.fromStatic("/")),
                            )
                        }
                        req.uriMut() = builder1.build().unwrap()
                        val resp = sender.sendRequest(req)
                        resp.extensionsMut().insert(extra)
                        Result.Ok(resp)
                    }
                val (tx, rx) = channel()
                val thread = io.github.kotlinmania.rustlang.std.thread.builder.Builder.new().name((RustAllocString.from("tcp-server<" + "client_hop_by_hop_headers" + ">")).asStr())
                thread.spawn({
                    var inc = server.accept().expect("accept").first
                    inc.setReadTimeout(Duration.fromSecs(5uL)).expect("set_read_timeout")
                    inc.setWriteTimeout(Duration.fromSecs(5uL)).expect("set_write_timeout")
                    val expected = RustAllocString.from("GET / HTTP/1.1\r\nconnection: close, x-hop\r\nx-hop: ...\r\nhost: $addr\r\n\r\n")
                    val buf = MutableList(4096) { 0 }
                    var n = 0
                    while (n < buf.len() && n < expected.len()) {
                        n +=
                            run {
                                val matchVal1 = inc.read(buf.subList(n, buf.size))
                                when (matchVal1) { is Result.Ok<*, *> -> {
                                    val n1 = matchVal1.okValue()
                                    n1
                                }; is Result.Err<*, *> -> {
                                    val e = matchVal1.errValue()
                                    error("failed to read request, partially read = ${s(buf[0 until n])}, error: $e")
                                } }
                            }
                    }
                    check(s(buf[0 until n]) == expected)
                    inc.writeAll(REPLY_OK).expect("write_all")
                    tx.send(Result.Ok<Any?, Error>(Unit))
                }).expect("thread spawn")
                val rx1 = rx.expect("thread panicked")
                rt1.blockOn(tryJoin(res, rx1).mapOk({ r -> r.first })).map({ resp1 ->
                    val extra1 = resp1.extensionsMut().remove<HttpInfo>().expect("HttpConnector should set HttpInfo")
                    check(extra1.remoteAddr == addr)
                    resp1
                })
            }.expect("test")
        check(res1.status() == StatusCode.OK)
        val (body1, trailers) = rt.blockOn(concatWithTrailers(res1)).expect("body concat wait")
        val expectedResBody = Option.from(null).unwrapOrDefault()
        check(body1.asRef() == expectedResBody)
    }
}

private object ClientRequiresAbsoluteUriScope {
    internal fun inferClosure(f: (Error) -> Boolean): (Error) -> Boolean = f

    internal fun run() {
        tryInit()
        val rt = runtime()
        val err1: Error =
            run {
                val server = TcpListener.bind("127.0.0.1:0").expect("bind")
                val addr = server.localAddr().expect("local_addr")
                val rt1 = rt
                val body = BodyExt.boxed(Empty.new())
                var reqBuilder = Request.builder()
                run {
                    reqBuilder = reqBuilder.method(Method.GET)
                }
                run {
                    reqBuilder = reqBuilder.uri(RustAllocString.from("/relative-$addr"))
                }
                val req = reqBuilder.body(body).expect("request builder")
                val res =
                    run {
                        open class Builder(
                            public var inner: Builder,
                            public var setHost: Boolean,
                            public var http09Responses: Boolean,
                        ) {
                            public open fun setHost(value: Boolean): Builder {
                                this.setHost = value
                                return this
                            }

                            public open fun http09Responses(value: Boolean): Builder {
                                this.http09Responses = value
                                this.inner.http09Responses(value)
                                return this
                            }

                            public open fun deref(): Builder = this.inner

                            public open fun derefMut(): Builder = this.inner
                        }
                        fun builderNew(): Builder = Builder(inner = builderNew(), setHost = true, http09Responses = false)
                        val builder = builderNew()
                        if (req.version() == Version.HTTP_09 && !builder.http09Responses) {
                            return Result.Err(Error.UnsupportedVersion)
                        }
                        if (req.version() == Version.HTTP_2) {
                            return Result.Err(Error.UnsupportedVersion)
                        }
                        val host = req.uri().host().okOr(Error.AbsoluteUriRequired)
                        val port = req.uri().portU16().unwrapOr(80)
                        val stream = TcpStream.connect(RustAllocString.from("$host:$port"))
                        val extra = HttpInfo(remoteAddr = stream.peerAddr().unwrap())
                        if (builder.setHost) {
                            val host1 = req.uri().host().expect("no host in uri")
                            val port1 = req.uri().portU16().expect("no port in uri")
                            val host2 = RustAllocString.from("$host1:$port1")
                            req.headersMut().append("Host", HeaderValue.fromStr(host2.asStr()).unwrap())
                        }
                        var (sender, conn) = builder.handshake(TokioIo.new(stream))
                        spawn(when (val matchVal = conn) {
                            is Result.Err -> {
                                val err = matchVal.errValue()
                                error("$err")
                            }
                            else -> {}
                        })
                        var builder1 = Uri.builder()
                        if (req.method() == Method.CONNECT) {
                            builder1 = builder1.authority(RustAllocString.from("${req.uri().host().unwrap()}:${req.uri().portU16().unwrap()}"))
                        } else {
                            builder1 = builder1.pathAndQuery(
                                req
                                    .uri()
                                    .pathAndQuery()
                                    .cloned()
                                    .unwrapOr(PathAndQuery.fromStatic("/")),
                            )
                        }
                        req.uriMut() = builder1.build().unwrap()
                        val resp = sender.sendRequest(req)
                        resp.extensionsMut().insert(extra)
                        Result.Ok(resp)
                    }
                val (tx, rx) = channel()
                val thread = io.github.kotlinmania.rustlang.std.thread.builder.Builder.new().name((RustAllocString.from("tcp-server<" + "client_requires_absolute_uri" + ">")).asStr())
                thread.spawn({
                    var inc = server.accept().expect("accept").first
                    inc.setReadTimeout(Duration.fromSecs(5uL)).expect("set_read_timeout")
                    inc.setWriteTimeout(Duration.fromSecs(5uL)).expect("set_write_timeout")
                    val expected = RustAllocString.from("won't get here $addr")
                    val buf = MutableList(4096) { 0 }
                    var n = 0
                    while (n < buf.len() && n < expected.len()) {
                        n +=
                            run {
                                val matchVal1 = inc.read(buf.subList(n, buf.size))
                                when (matchVal1) { is Result.Ok<*, *> -> {
                                    val n1 = matchVal1.okValue()
                                    n1
                                }; is Result.Err<*, *> -> {
                                    val e = matchVal1.errValue()
                                    error("failed to read request, partially read = ${s(buf[0 until n])}, error: $e")
                                } }
                            }
                    }
                    check(s(buf[0 until n]) == expected)
                    inc.writeAll("won't reply").expect("write_all")
                    tx.send(Result.Ok<Any?, Error>(Unit))
                }).expect("thread spawn")
                val rx1 = rx.expect("thread panicked")
                rt1.blockOn(tryJoin(res, rx1).mapOk({ r -> r.first })).map({ resp1 ->
                    val extra1 = resp1.extensionsMut().remove<HttpInfo>().expect("HttpConnector should set HttpInfo")
                    check(extra1.remoteAddr == addr)
                    resp1
                })
            }
                .unwrapErr()
        val closure = inferClosure({ err2: Error -> err2.toString() == "client requires absolute-form URIs" })
        if (!closure(err1)) {
            error("expected error, unexpected variant: $err1")
        }
    }
}

private object ClientErrorUnexpectedEofScope {
    internal fun inferClosure(f: (Error) -> Boolean): (Error) -> Boolean = f

    internal fun run() {
        tryInit()
        val rt = runtime()
        val err1: Error =
            run {
                val server = TcpListener.bind("127.0.0.1:0").expect("bind")
                val addr = server.localAddr().expect("local_addr")
                val rt1 = rt
                val body = BodyExt.boxed(Empty.new())
                var reqBuilder = Request.builder()
                run {
                    reqBuilder = reqBuilder.method(Method.GET)
                }
                run {
                    reqBuilder = reqBuilder.uri(RustAllocString.from("http://$addr/err"))
                }
                val req = reqBuilder.body(body).expect("request builder")
                val res =
                    run {
                        open class Builder(
                            public var inner: Builder,
                            public var setHost: Boolean,
                            public var http09Responses: Boolean,
                        ) {
                            public open fun setHost(value: Boolean): Builder {
                                this.setHost = value
                                return this
                            }

                            public open fun http09Responses(value: Boolean): Builder {
                                this.http09Responses = value
                                this.inner.http09Responses(value)
                                return this
                            }

                            public open fun deref(): Builder = this.inner

                            public open fun derefMut(): Builder = this.inner
                        }
                        fun builderNew(): Builder = Builder(inner = builderNew(), setHost = true, http09Responses = false)
                        val builder = builderNew()
                        if (req.version() == Version.HTTP_09 && !builder.http09Responses) {
                            return Result.Err(Error.UnsupportedVersion)
                        }
                        if (req.version() == Version.HTTP_2) {
                            return Result.Err(Error.UnsupportedVersion)
                        }
                        val host = req.uri().host().okOr(Error.AbsoluteUriRequired)
                        val port = req.uri().portU16().unwrapOr(80)
                        val stream = TcpStream.connect(RustAllocString.from("$host:$port"))
                        val extra = HttpInfo(remoteAddr = stream.peerAddr().unwrap())
                        if (builder.setHost) {
                            val host1 = req.uri().host().expect("no host in uri")
                            val port1 = req.uri().portU16().expect("no port in uri")
                            val host2 = RustAllocString.from("$host1:$port1")
                            req.headersMut().append("Host", HeaderValue.fromStr(host2.asStr()).unwrap())
                        }
                        var (sender, conn) = builder.handshake(TokioIo.new(stream))
                        spawn(when (val matchVal = conn) {
                            is Result.Err -> {
                                val err = matchVal.errValue()
                                error("$err")
                            }
                            else -> {}
                        })
                        var builder1 = Uri.builder()
                        if (req.method() == Method.CONNECT) {
                            builder1 = builder1.authority(RustAllocString.from("${req.uri().host().unwrap()}:${req.uri().portU16().unwrap()}"))
                        } else {
                            builder1 = builder1.pathAndQuery(
                                req
                                    .uri()
                                    .pathAndQuery()
                                    .cloned()
                                    .unwrapOr(PathAndQuery.fromStatic("/")),
                            )
                        }
                        req.uriMut() = builder1.build().unwrap()
                        val resp = sender.sendRequest(req)
                        resp.extensionsMut().insert(extra)
                        Result.Ok(resp)
                    }
                val (tx, rx) = channel()
                val thread = io.github.kotlinmania.rustlang.std.thread.builder.Builder.new().name((RustAllocString.from("tcp-server<" + "client_error_unexpected_eof" + ">")).asStr())
                thread.spawn({
                    var inc = server.accept().expect("accept").first
                    inc.setReadTimeout(Duration.fromSecs(5uL)).expect("set_read_timeout")
                    inc.setWriteTimeout(Duration.fromSecs(5uL)).expect("set_write_timeout")
                    val expected = RustAllocString.from("GET /err HTTP/1.1\r\nhost: $addr\r\n\r\n")
                    val buf = MutableList(4096) { 0 }
                    var n = 0
                    while (n < buf.len() && n < expected.len()) {
                        n +=
                            run {
                                val matchVal1 = inc.read(buf.subList(n, buf.size))
                                when (matchVal1) { is Result.Ok<*, *> -> {
                                    val n1 = matchVal1.okValue()
                                    n1
                                }; is Result.Err<*, *> -> {
                                    val e = matchVal1.errValue()
                                    error("failed to read request, partially read = ${s(buf[0 until n])}, error: $e")
                                } }
                            }
                    }
                    check(s(buf[0 until n]) == expected)
                    inc.writeAll("HTTP/1.1 200 OK\r\n").expect("write_all")
                    tx.send(Result.Ok<Any?, Error>(Unit))
                }).expect("thread spawn")
                val rx1 = rx.expect("thread panicked")
                rt1.blockOn(tryJoin(res, rx1).mapOk({ r -> r.first })).map({ resp1 ->
                    val extra1 = resp1.extensionsMut().remove<HttpInfo>().expect("HttpConnector should set HttpInfo")
                    check(extra1.remoteAddr == addr)
                    resp1
                })
            }
                .unwrapErr()
        val closure = inferClosure({ err2: Error -> err2.isIncompleteMessage() })
        if (!closure(err1)) {
            error("expected error, unexpected variant: $err1")
        }
    }
}

private object ClientErrorParseVersionScope {
    internal fun inferClosure(f: (Error) -> Boolean): (Error) -> Boolean = f

    internal fun run() {
        tryInit()
        val rt = runtime()
        val err1: Error =
            run {
                val server = TcpListener.bind("127.0.0.1:0").expect("bind")
                val addr = server.localAddr().expect("local_addr")
                val rt1 = rt
                val body = BodyExt.boxed(Empty.new())
                var reqBuilder = Request.builder()
                run {
                    reqBuilder = reqBuilder.method(Method.GET)
                }
                run {
                    reqBuilder = reqBuilder.uri(RustAllocString.from("http://$addr/err"))
                }
                val req = reqBuilder.body(body).expect("request builder")
                val res =
                    run {
                        open class Builder(
                            public var inner: Builder,
                            public var setHost: Boolean,
                            public var http09Responses: Boolean,
                        ) {
                            public open fun setHost(value: Boolean): Builder {
                                this.setHost = value
                                return this
                            }

                            public open fun http09Responses(value: Boolean): Builder {
                                this.http09Responses = value
                                this.inner.http09Responses(value)
                                return this
                            }

                            public open fun deref(): Builder = this.inner

                            public open fun derefMut(): Builder = this.inner
                        }
                        fun builderNew(): Builder = Builder(inner = builderNew(), setHost = true, http09Responses = false)
                        val builder = builderNew()
                        if (req.version() == Version.HTTP_09 && !builder.http09Responses) {
                            return Result.Err(Error.UnsupportedVersion)
                        }
                        if (req.version() == Version.HTTP_2) {
                            return Result.Err(Error.UnsupportedVersion)
                        }
                        val host = req.uri().host().okOr(Error.AbsoluteUriRequired)
                        val port = req.uri().portU16().unwrapOr(80)
                        val stream = TcpStream.connect(RustAllocString.from("$host:$port"))
                        val extra = HttpInfo(remoteAddr = stream.peerAddr().unwrap())
                        if (builder.setHost) {
                            val host1 = req.uri().host().expect("no host in uri")
                            val port1 = req.uri().portU16().expect("no port in uri")
                            val host2 = RustAllocString.from("$host1:$port1")
                            req.headersMut().append("Host", HeaderValue.fromStr(host2.asStr()).unwrap())
                        }
                        var (sender, conn) = builder.handshake(TokioIo.new(stream))
                        spawn(when (val matchVal = conn) {
                            is Result.Err -> {
                                val err = matchVal.errValue()
                                error("$err")
                            }
                            else -> {}
                        })
                        var builder1 = Uri.builder()
                        if (req.method() == Method.CONNECT) {
                            builder1 = builder1.authority(RustAllocString.from("${req.uri().host().unwrap()}:${req.uri().portU16().unwrap()}"))
                        } else {
                            builder1 = builder1.pathAndQuery(
                                req
                                    .uri()
                                    .pathAndQuery()
                                    .cloned()
                                    .unwrapOr(PathAndQuery.fromStatic("/")),
                            )
                        }
                        req.uriMut() = builder1.build().unwrap()
                        val resp = sender.sendRequest(req)
                        resp.extensionsMut().insert(extra)
                        Result.Ok(resp)
                    }
                val (tx, rx) = channel()
                val thread = io.github.kotlinmania.rustlang.std.thread.builder.Builder.new().name((RustAllocString.from("tcp-server<" + "client_error_parse_version" + ">")).asStr())
                thread.spawn({
                    var inc = server.accept().expect("accept").first
                    inc.setReadTimeout(Duration.fromSecs(5uL)).expect("set_read_timeout")
                    inc.setWriteTimeout(Duration.fromSecs(5uL)).expect("set_write_timeout")
                    val expected = RustAllocString.from("GET /err HTTP/1.1\r\nhost: $addr\r\n\r\n")
                    val buf = MutableList(4096) { 0 }
                    var n = 0
                    while (n < buf.len() && n < expected.len()) {
                        n +=
                            run {
                                val matchVal1 = inc.read(buf.subList(n, buf.size))
                                when (matchVal1) { is Result.Ok<*, *> -> {
                                    val n1 = matchVal1.okValue()
                                    n1
                                }; is Result.Err<*, *> -> {
                                    val e = matchVal1.errValue()
                                    error("failed to read request, partially read = ${s(buf[0 until n])}, error: $e")
                                } }
                            }
                    }
                    check(s(buf[0 until n]) == expected)
                    inc.writeAll("HEAT/1.1 200 OK\r\n\r\n").expect("write_all")
                    tx.send(Result.Ok<Any?, Error>(Unit))
                }).expect("thread spawn")
                val rx1 = rx.expect("thread panicked")
                rt1.blockOn(tryJoin(res, rx1).mapOk({ r -> r.first })).map({ resp1 ->
                    val extra1 = resp1.extensionsMut().remove<HttpInfo>().expect("HttpConnector should set HttpInfo")
                    check(extra1.remoteAddr == addr)
                    resp1
                })
            }
                .unwrapErr()
        val closure = inferClosure({ err2: Error -> err2.isParse() })
        if (!closure(err1)) {
            error("expected error, unexpected variant: $err1")
        }
    }
}

private object ClientErrorParseTooLargeScope {
    internal fun inferClosure(f: (Error) -> Boolean): (Error) -> Boolean = f

    internal fun run() {
        tryInit()
        val rt = runtime()
        val err1: Error =
            run {
                val server = TcpListener.bind("127.0.0.1:0").expect("bind")
                val addr = server.localAddr().expect("local_addr")
                val rt1 = rt
                val body = BodyExt.boxed(Empty.new())
                var reqBuilder = Request.builder()
                run {
                    reqBuilder = reqBuilder.method(Method.GET)
                }
                run {
                    reqBuilder = reqBuilder.uri(RustAllocString.from("http://$addr/err"))
                }
                val req = reqBuilder.body(body).expect("request builder")
                val res =
                    run {
                        open class Builder(
                            public var inner: Builder,
                            public var setHost: Boolean,
                            public var http09Responses: Boolean,
                        ) {
                            public open fun setHost(value: Boolean): Builder {
                                this.setHost = value
                                return this
                            }

                            public open fun http09Responses(value: Boolean): Builder {
                                this.http09Responses = value
                                this.inner.http09Responses(value)
                                return this
                            }

                            public open fun deref(): Builder = this.inner

                            public open fun derefMut(): Builder = this.inner
                        }
                        fun builderNew(): Builder = Builder(inner = builderNew(), setHost = true, http09Responses = false)
                        val builder = builderNew()
                        if (req.version() == Version.HTTP_09 && !builder.http09Responses) {
                            return Result.Err(Error.UnsupportedVersion)
                        }
                        if (req.version() == Version.HTTP_2) {
                            return Result.Err(Error.UnsupportedVersion)
                        }
                        val host = req.uri().host().okOr(Error.AbsoluteUriRequired)
                        val port = req.uri().portU16().unwrapOr(80)
                        val stream = TcpStream.connect(RustAllocString.from("$host:$port"))
                        val extra = HttpInfo(remoteAddr = stream.peerAddr().unwrap())
                        if (builder.setHost) {
                            val host1 = req.uri().host().expect("no host in uri")
                            val port1 = req.uri().portU16().expect("no port in uri")
                            val host2 = RustAllocString.from("$host1:$port1")
                            req.headersMut().append("Host", HeaderValue.fromStr(host2.asStr()).unwrap())
                        }
                        var (sender, conn) = builder.handshake(TokioIo.new(stream))
                        spawn(when (val matchVal = conn) {
                            is Result.Err -> {
                                val err = matchVal.errValue()
                                error("$err")
                            }
                            else -> {}
                        })
                        var builder1 = Uri.builder()
                        if (req.method() == Method.CONNECT) {
                            builder1 = builder1.authority(RustAllocString.from("${req.uri().host().unwrap()}:${req.uri().portU16().unwrap()}"))
                        } else {
                            builder1 = builder1.pathAndQuery(
                                req
                                    .uri()
                                    .pathAndQuery()
                                    .cloned()
                                    .unwrapOr(PathAndQuery.fromStatic("/")),
                            )
                        }
                        req.uriMut() = builder1.build().unwrap()
                        val resp = sender.sendRequest(req)
                        resp.extensionsMut().insert(extra)
                        Result.Ok(resp)
                    }
                val (tx, rx) = channel()
                val thread = io.github.kotlinmania.rustlang.std.thread.builder.Builder.new().name((RustAllocString.from("tcp-server<" + "client_error_parse_too_large" + ">")).asStr())
                thread.spawn({
                    var inc = server.accept().expect("accept").first
                    inc.setReadTimeout(Duration.fromSecs(5uL)).expect("set_read_timeout")
                    inc.setWriteTimeout(Duration.fromSecs(5uL)).expect("set_write_timeout")
                    val expected = RustAllocString.from("GET /err HTTP/1.1\r\nhost: $addr\r\n\r\n")
                    val buf = MutableList(4096) { 0 }
                    var n = 0
                    while (n < buf.len() && n < expected.len()) {
                        n +=
                            run {
                                val matchVal1 = inc.read(buf.subList(n, buf.size))
                                when (matchVal1) { is Result.Ok<*, *> -> {
                                    val n1 = matchVal1.okValue()
                                    n1
                                }; is Result.Err<*, *> -> {
                                    val e = matchVal1.errValue()
                                    error("failed to read request, partially read = ${s(buf[0 until n])}, error: $e")
                                } }
                            }
                    }
                    check(s(buf[0 until n]) == expected)
                    inc.writeAll(
                        run {
                            val longHeader = "A".repeat(500000)
                            RustAllocString.from("HTTP/1.1 200 OK\r\n$longHeader: $longHeader\r\n\r\n")
                        }
                            .asRef(),
                    ).expect("write_all")
                    tx.send(Result.Ok<Any?, Error>(Unit))
                }).expect("thread spawn")
                val rx1 = rx.expect("thread panicked")
                rt1.blockOn(tryJoin(res, rx1).mapOk({ r -> r.first })).map({ resp1 ->
                    val extra1 = resp1.extensionsMut().remove<HttpInfo>().expect("HttpConnector should set HttpInfo")
                    check(extra1.remoteAddr == addr)
                    resp1
                })
            }
                .unwrapErr()
        val closure = inferClosure({ err2: Error -> err2.isParse() && err2.isParseTooLarge() })
        if (!closure(err1)) {
            error("expected error, unexpected variant: $err1")
        }
    }
}

private object ClientErrorParseStatusOutOfRangeScope {
    internal fun inferClosure(f: (Error) -> Boolean): (Error) -> Boolean = f

    internal fun run() {
        tryInit()
        val rt = runtime()
        val err1: Error =
            run {
                val server = TcpListener.bind("127.0.0.1:0").expect("bind")
                val addr = server.localAddr().expect("local_addr")
                val rt1 = rt
                val body = BodyExt.boxed(Empty.new())
                var reqBuilder = Request.builder()
                run {
                    reqBuilder = reqBuilder.method(Method.GET)
                }
                run {
                    reqBuilder = reqBuilder.uri(RustAllocString.from("http://$addr/err"))
                }
                val req = reqBuilder.body(body).expect("request builder")
                val res =
                    run {
                        open class Builder(
                            public var inner: Builder,
                            public var setHost: Boolean,
                            public var http09Responses: Boolean,
                        ) {
                            public open fun setHost(value: Boolean): Builder {
                                this.setHost = value
                                return this
                            }

                            public open fun http09Responses(value: Boolean): Builder {
                                this.http09Responses = value
                                this.inner.http09Responses(value)
                                return this
                            }

                            public open fun deref(): Builder = this.inner

                            public open fun derefMut(): Builder = this.inner
                        }
                        fun builderNew(): Builder = Builder(inner = builderNew(), setHost = true, http09Responses = false)
                        val builder = builderNew()
                        if (req.version() == Version.HTTP_09 && !builder.http09Responses) {
                            return Result.Err(Error.UnsupportedVersion)
                        }
                        if (req.version() == Version.HTTP_2) {
                            return Result.Err(Error.UnsupportedVersion)
                        }
                        val host = req.uri().host().okOr(Error.AbsoluteUriRequired)
                        val port = req.uri().portU16().unwrapOr(80)
                        val stream = TcpStream.connect(RustAllocString.from("$host:$port"))
                        val extra = HttpInfo(remoteAddr = stream.peerAddr().unwrap())
                        if (builder.setHost) {
                            val host1 = req.uri().host().expect("no host in uri")
                            val port1 = req.uri().portU16().expect("no port in uri")
                            val host2 = RustAllocString.from("$host1:$port1")
                            req.headersMut().append("Host", HeaderValue.fromStr(host2.asStr()).unwrap())
                        }
                        var (sender, conn) = builder.handshake(TokioIo.new(stream))
                        spawn(when (val matchVal = conn) {
                            is Result.Err -> {
                                val err = matchVal.errValue()
                                error("$err")
                            }
                            else -> {}
                        })
                        var builder1 = Uri.builder()
                        if (req.method() == Method.CONNECT) {
                            builder1 = builder1.authority(RustAllocString.from("${req.uri().host().unwrap()}:${req.uri().portU16().unwrap()}"))
                        } else {
                            builder1 = builder1.pathAndQuery(
                                req
                                    .uri()
                                    .pathAndQuery()
                                    .cloned()
                                    .unwrapOr(PathAndQuery.fromStatic("/")),
                            )
                        }
                        req.uriMut() = builder1.build().unwrap()
                        val resp = sender.sendRequest(req)
                        resp.extensionsMut().insert(extra)
                        Result.Ok(resp)
                    }
                val (tx, rx) = channel()
                val thread = io.github.kotlinmania.rustlang.std.thread.builder.Builder.new().name((RustAllocString.from("tcp-server<" + "client_error_parse_status_out_of_range" + ">")).asStr())
                thread.spawn({
                    var inc = server.accept().expect("accept").first
                    inc.setReadTimeout(Duration.fromSecs(5uL)).expect("set_read_timeout")
                    inc.setWriteTimeout(Duration.fromSecs(5uL)).expect("set_write_timeout")
                    val expected = RustAllocString.from("GET /err HTTP/1.1\r\nhost: $addr\r\n\r\n")
                    val buf = MutableList(4096) { 0 }
                    var n = 0
                    while (n < buf.len() && n < expected.len()) {
                        n +=
                            run {
                                val matchVal1 = inc.read(buf.subList(n, buf.size))
                                when (matchVal1) { is Result.Ok<*, *> -> {
                                    val n1 = matchVal1.okValue()
                                    n1
                                }; is Result.Err<*, *> -> {
                                    val e = matchVal1.errValue()
                                    error("failed to read request, partially read = ${s(buf[0 until n])}, error: $e")
                                } }
                            }
                    }
                    check(s(buf[0 until n]) == expected)
                    inc.writeAll("HTTP/1.1 001 OK\r\n\r\n").expect("write_all")
                    tx.send(Result.Ok<Any?, Error>(Unit))
                }).expect("thread spawn")
                val rx1 = rx.expect("thread panicked")
                rt1.blockOn(tryJoin(res, rx1).mapOk({ r -> r.first })).map({ resp1 ->
                    val extra1 = resp1.extensionsMut().remove<HttpInfo>().expect("HttpConnector should set HttpInfo")
                    check(extra1.remoteAddr == addr)
                    resp1
                })
            }
                .unwrapErr()
        val closure = inferClosure({ err2: Error -> err2.isParse() && err2.isParseStatus() })
        if (!closure(err1)) {
            error("expected error, unexpected variant: $err1")
        }
    }
}

private object ClientErrorParseStatusSyntacticallyInvalidScope {
    internal fun inferClosure(f: (Error) -> Boolean): (Error) -> Boolean = f

    internal fun run() {
        tryInit()
        val rt = runtime()
        val err1: Error =
            run {
                val server = TcpListener.bind("127.0.0.1:0").expect("bind")
                val addr = server.localAddr().expect("local_addr")
                val rt1 = rt
                val body = BodyExt.boxed(Empty.new())
                var reqBuilder = Request.builder()
                run {
                    reqBuilder = reqBuilder.method(Method.GET)
                }
                run {
                    reqBuilder = reqBuilder.uri(RustAllocString.from("http://$addr/err"))
                }
                val req = reqBuilder.body(body).expect("request builder")
                val res =
                    run {
                        open class Builder(
                            public var inner: Builder,
                            public var setHost: Boolean,
                            public var http09Responses: Boolean,
                        ) {
                            public open fun setHost(value: Boolean): Builder {
                                this.setHost = value
                                return this
                            }

                            public open fun http09Responses(value: Boolean): Builder {
                                this.http09Responses = value
                                this.inner.http09Responses(value)
                                return this
                            }

                            public open fun deref(): Builder = this.inner

                            public open fun derefMut(): Builder = this.inner
                        }
                        fun builderNew(): Builder = Builder(inner = builderNew(), setHost = true, http09Responses = false)
                        val builder = builderNew()
                        if (req.version() == Version.HTTP_09 && !builder.http09Responses) {
                            return Result.Err(Error.UnsupportedVersion)
                        }
                        if (req.version() == Version.HTTP_2) {
                            return Result.Err(Error.UnsupportedVersion)
                        }
                        val host = req.uri().host().okOr(Error.AbsoluteUriRequired)
                        val port = req.uri().portU16().unwrapOr(80)
                        val stream = TcpStream.connect(RustAllocString.from("$host:$port"))
                        val extra = HttpInfo(remoteAddr = stream.peerAddr().unwrap())
                        if (builder.setHost) {
                            val host1 = req.uri().host().expect("no host in uri")
                            val port1 = req.uri().portU16().expect("no port in uri")
                            val host2 = RustAllocString.from("$host1:$port1")
                            req.headersMut().append("Host", HeaderValue.fromStr(host2.asStr()).unwrap())
                        }
                        var (sender, conn) = builder.handshake(TokioIo.new(stream))
                        spawn(when (val matchVal = conn) {
                            is Result.Err -> {
                                val err = matchVal.errValue()
                                error("$err")
                            }
                            else -> {}
                        })
                        var builder1 = Uri.builder()
                        if (req.method() == Method.CONNECT) {
                            builder1 = builder1.authority(RustAllocString.from("${req.uri().host().unwrap()}:${req.uri().portU16().unwrap()}"))
                        } else {
                            builder1 = builder1.pathAndQuery(
                                req
                                    .uri()
                                    .pathAndQuery()
                                    .cloned()
                                    .unwrapOr(PathAndQuery.fromStatic("/")),
                            )
                        }
                        req.uriMut() = builder1.build().unwrap()
                        val resp = sender.sendRequest(req)
                        resp.extensionsMut().insert(extra)
                        Result.Ok(resp)
                    }
                val (tx, rx) = channel()
                val thread = io.github.kotlinmania.rustlang.std.thread.builder.Builder.new().name((RustAllocString.from("tcp-server<" + "client_error_parse_status_syntactically_invalid" + ">")).asStr())
                thread.spawn({
                    var inc = server.accept().expect("accept").first
                    inc.setReadTimeout(Duration.fromSecs(5uL)).expect("set_read_timeout")
                    inc.setWriteTimeout(Duration.fromSecs(5uL)).expect("set_write_timeout")
                    val expected = RustAllocString.from("GET /err HTTP/1.1\r\nhost: $addr\r\n\r\n")
                    val buf = MutableList(4096) { 0 }
                    var n = 0
                    while (n < buf.len() && n < expected.len()) {
                        n +=
                            run {
                                val matchVal1 = inc.read(buf.subList(n, buf.size))
                                when (matchVal1) { is Result.Ok<*, *> -> {
                                    val n1 = matchVal1.okValue()
                                    n1
                                }; is Result.Err<*, *> -> {
                                    val e = matchVal1.errValue()
                                    error("failed to read request, partially read = ${s(buf[0 until n])}, error: $e")
                                } }
                            }
                    }
                    check(s(buf[0 until n]) == expected)
                    inc.writeAll("HTTP/1.1 1 OK\r\n\r\n").expect("write_all")
                    tx.send(Result.Ok<Any?, Error>(Unit))
                }).expect("thread spawn")
                val rx1 = rx.expect("thread panicked")
                rt1.blockOn(tryJoin(res, rx1).mapOk({ r -> r.first })).map({ resp1 ->
                    val extra1 = resp1.extensionsMut().remove<HttpInfo>().expect("HttpConnector should set HttpInfo")
                    check(extra1.remoteAddr == addr)
                    resp1
                })
            }
                .unwrapErr()
        val closure = inferClosure({ err2: Error -> err2.isParse() && err2.isParseStatus() })
        if (!closure(err1)) {
            error("expected error, unexpected variant: $err1")
        }
    }
}

private object ClientH1RejectsHttp2Scope {
    internal fun inferClosure(f: (Error) -> Boolean): (Error) -> Boolean = f

    internal fun run() {
        tryInit()
        val rt = runtime()
        val err1: Error =
            run {
                val server = TcpListener.bind("127.0.0.1:0").expect("bind")
                val addr = server.localAddr().expect("local_addr")
                val rt1 = rt
                val body = BodyExt.boxed(Empty.new())
                var reqBuilder = Request.builder()
                run {
                    reqBuilder = reqBuilder.method(Method.GET)
                }
                run {
                    reqBuilder = reqBuilder.uri(RustAllocString.from("http://$addr/"))
                }
                run {
                    reqBuilder = reqBuilder.version(Version.HTTP_2)
                }
                val req = reqBuilder.body(body).expect("request builder")
                val res =
                    run {
                        open class Builder(
                            public var inner: Builder,
                            public var setHost: Boolean,
                            public var http09Responses: Boolean,
                        ) {
                            public open fun setHost(value: Boolean): Builder {
                                this.setHost = value
                                return this
                            }

                            public open fun http09Responses(value: Boolean): Builder {
                                this.http09Responses = value
                                this.inner.http09Responses(value)
                                return this
                            }

                            public open fun deref(): Builder = this.inner

                            public open fun derefMut(): Builder = this.inner
                        }
                        fun builderNew(): Builder = Builder(inner = builderNew(), setHost = true, http09Responses = false)
                        val builder = builderNew()
                        if (req.version() == Version.HTTP_09 && !builder.http09Responses) {
                            return Result.Err(Error.UnsupportedVersion)
                        }
                        if (req.version() == Version.HTTP_2) {
                            return Result.Err(Error.UnsupportedVersion)
                        }
                        val host = req.uri().host().okOr(Error.AbsoluteUriRequired)
                        val port = req.uri().portU16().unwrapOr(80)
                        val stream = TcpStream.connect(RustAllocString.from("$host:$port"))
                        val extra = HttpInfo(remoteAddr = stream.peerAddr().unwrap())
                        if (builder.setHost) {
                            val host1 = req.uri().host().expect("no host in uri")
                            val port1 = req.uri().portU16().expect("no port in uri")
                            val host2 = RustAllocString.from("$host1:$port1")
                            req.headersMut().append("Host", HeaderValue.fromStr(host2.asStr()).unwrap())
                        }
                        var (sender, conn) = builder.handshake(TokioIo.new(stream))
                        spawn(when (val matchVal = conn) {
                            is Result.Err -> {
                                val err = matchVal.errValue()
                                error("$err")
                            }
                            else -> {}
                        })
                        var builder1 = Uri.builder()
                        if (req.method() == Method.CONNECT) {
                            builder1 = builder1.authority(RustAllocString.from("${req.uri().host().unwrap()}:${req.uri().portU16().unwrap()}"))
                        } else {
                            builder1 = builder1.pathAndQuery(
                                req
                                    .uri()
                                    .pathAndQuery()
                                    .cloned()
                                    .unwrapOr(PathAndQuery.fromStatic("/")),
                            )
                        }
                        req.uriMut() = builder1.build().unwrap()
                        val resp = sender.sendRequest(req)
                        resp.extensionsMut().insert(extra)
                        Result.Ok(resp)
                    }
                val (tx, rx) = channel()
                val thread = io.github.kotlinmania.rustlang.std.thread.builder.Builder.new().name((RustAllocString.from("tcp-server<" + "client_h1_rejects_http2" + ">")).asStr())
                thread.spawn({
                    var inc = server.accept().expect("accept").first
                    inc.setReadTimeout(Duration.fromSecs(5uL)).expect("set_read_timeout")
                    inc.setWriteTimeout(Duration.fromSecs(5uL)).expect("set_write_timeout")
                    val expected = RustAllocString.from("won't get here $addr")
                    val buf = MutableList(4096) { 0 }
                    var n = 0
                    while (n < buf.len() && n < expected.len()) {
                        n +=
                            run {
                                val matchVal1 = inc.read(buf.subList(n, buf.size))
                                when (matchVal1) { is Result.Ok<*, *> -> {
                                    val n1 = matchVal1.okValue()
                                    n1
                                }; is Result.Err<*, *> -> {
                                    val e = matchVal1.errValue()
                                    error("failed to read request, partially read = ${s(buf[0 until n])}, error: $e")
                                } }
                            }
                    }
                    check(s(buf[0 until n]) == expected)
                    inc.writeAll("won't reply").expect("write_all")
                    tx.send(Result.Ok<Any?, Error>(Unit))
                }).expect("thread spawn")
                val rx1 = rx.expect("thread panicked")
                rt1.blockOn(tryJoin(res, rx1).mapOk({ r -> r.first })).map({ resp1 ->
                    val extra1 = resp1.extensionsMut().remove<HttpInfo>().expect("HttpConnector should set HttpInfo")
                    check(extra1.remoteAddr == addr)
                    resp1
                })
            }
                .unwrapErr()
        val closure = inferClosure({ err2: Error -> err2.toString() == "request has unsupported HTTP version" })
        if (!closure(err1)) {
            error("expected error, unexpected variant: $err1")
        }
    }
}

private object ClientAlwaysRejectsHttp09Scope {
    internal fun inferClosure(f: (Error) -> Boolean): (Error) -> Boolean = f

    internal fun run() {
        tryInit()
        val rt = runtime()
        val err1: Error =
            run {
                val server = TcpListener.bind("127.0.0.1:0").expect("bind")
                val addr = server.localAddr().expect("local_addr")
                val rt1 = rt
                val body = BodyExt.boxed(Empty.new())
                var reqBuilder = Request.builder()
                run {
                    reqBuilder = reqBuilder.method(Method.GET)
                }
                run {
                    reqBuilder = reqBuilder.uri(RustAllocString.from("http://$addr/"))
                }
                run {
                    reqBuilder = reqBuilder.version(Version.HTTP_09)
                }
                val req = reqBuilder.body(body).expect("request builder")
                val res =
                    run {
                        open class Builder(
                            public var inner: Builder,
                            public var setHost: Boolean,
                            public var http09Responses: Boolean,
                        ) {
                            public open fun setHost(value: Boolean): Builder {
                                this.setHost = value
                                return this
                            }

                            public open fun http09Responses(value: Boolean): Builder {
                                this.http09Responses = value
                                this.inner.http09Responses(value)
                                return this
                            }

                            public open fun deref(): Builder = this.inner

                            public open fun derefMut(): Builder = this.inner
                        }
                        fun builderNew(): Builder = Builder(inner = builderNew(), setHost = true, http09Responses = false)
                        val builder = builderNew()
                        if (req.version() == Version.HTTP_09 && !builder.http09Responses) {
                            return Result.Err(Error.UnsupportedVersion)
                        }
                        if (req.version() == Version.HTTP_2) {
                            return Result.Err(Error.UnsupportedVersion)
                        }
                        val host = req.uri().host().okOr(Error.AbsoluteUriRequired)
                        val port = req.uri().portU16().unwrapOr(80)
                        val stream = TcpStream.connect(RustAllocString.from("$host:$port"))
                        val extra = HttpInfo(remoteAddr = stream.peerAddr().unwrap())
                        if (builder.setHost) {
                            val host1 = req.uri().host().expect("no host in uri")
                            val port1 = req.uri().portU16().expect("no port in uri")
                            val host2 = RustAllocString.from("$host1:$port1")
                            req.headersMut().append("Host", HeaderValue.fromStr(host2.asStr()).unwrap())
                        }
                        var (sender, conn) = builder.handshake(TokioIo.new(stream))
                        spawn(when (val matchVal = conn) {
                            is Result.Err -> {
                                val err = matchVal.errValue()
                                error("$err")
                            }
                            else -> {}
                        })
                        var builder1 = Uri.builder()
                        if (req.method() == Method.CONNECT) {
                            builder1 = builder1.authority(RustAllocString.from("${req.uri().host().unwrap()}:${req.uri().portU16().unwrap()}"))
                        } else {
                            builder1 = builder1.pathAndQuery(
                                req
                                    .uri()
                                    .pathAndQuery()
                                    .cloned()
                                    .unwrapOr(PathAndQuery.fromStatic("/")),
                            )
                        }
                        req.uriMut() = builder1.build().unwrap()
                        val resp = sender.sendRequest(req)
                        resp.extensionsMut().insert(extra)
                        Result.Ok(resp)
                    }
                val (tx, rx) = channel()
                val thread = io.github.kotlinmania.rustlang.std.thread.builder.Builder.new().name((RustAllocString.from("tcp-server<" + "client_always_rejects_http09" + ">")).asStr())
                thread.spawn({
                    var inc = server.accept().expect("accept").first
                    inc.setReadTimeout(Duration.fromSecs(5uL)).expect("set_read_timeout")
                    inc.setWriteTimeout(Duration.fromSecs(5uL)).expect("set_write_timeout")
                    val expected = RustAllocString.from("won't get here $addr")
                    val buf = MutableList(4096) { 0 }
                    var n = 0
                    while (n < buf.len() && n < expected.len()) {
                        n +=
                            run {
                                val matchVal1 = inc.read(buf.subList(n, buf.size))
                                when (matchVal1) { is Result.Ok<*, *> -> {
                                    val n1 = matchVal1.okValue()
                                    n1
                                }; is Result.Err<*, *> -> {
                                    val e = matchVal1.errValue()
                                    error("failed to read request, partially read = ${s(buf[0 until n])}, error: $e")
                                } }
                            }
                    }
                    check(s(buf[0 until n]) == expected)
                    inc.writeAll("won't reply").expect("write_all")
                    tx.send(Result.Ok<Any?, Error>(Unit))
                }).expect("thread spawn")
                val rx1 = rx.expect("thread panicked")
                rt1.blockOn(tryJoin(res, rx1).mapOk({ r -> r.first })).map({ resp1 ->
                    val extra1 = resp1.extensionsMut().remove<HttpInfo>().expect("HttpConnector should set HttpInfo")
                    check(extra1.remoteAddr == addr)
                    resp1
                })
            }
                .unwrapErr()
        val closure = inferClosure({ err2: Error -> err2.toString() == "request has unsupported HTTP version" })
        if (!closure(err1)) {
            error("expected error, unexpected variant: $err1")
        }
    }
}

private object Http2ShutdownDrainsQueuedRequestBeforeResolvingScope {
    public open class CaptureExecutor internal constructor(
        valueCtorArg: Sender<Pin<Future<Unit>>>,
    ) {
        public var value: Sender<Pin<Future<Unit>>> = valueCtorArg
            internal set

        public var field0: Sender<Pin<Future<Unit>>>
            get() = value
            set(v) {
                value = v
            }

        public open fun clone(): CaptureExecutor = CaptureExecutor(value)

        public companion object {
            public operator fun invoke(
                value: Sender<Pin<Future<Unit>>>,
            ): CaptureExecutor = CaptureExecutor(
                valueCtorArg = value,
            )
        }
    }

    public fun <F> CaptureExecutor.execute(future: F) where F : Future<Unit> {
        this.value.send(Box.pin(future)).unwrap()
    }

    internal fun run() {
        val (io, peer) = duplex(4096)
        val (tasksTx, tasksRx) = io.github.kotlinmania.rustlang.std.sync.mpsc.channel()
        var (client, conn) = http2.Builder.new(CaptureExecutor(tasksTx)).handshake<Empty<Bytes>>(TokioIo.new(io)).unwrap()
        drop(peer)
        // Finish the transport task without polling the request dispatcher.
        val connectionTask = tasksRx.tryRecv().unwrap()
        timeout(Duration.fromSecs(5uL), connectionTask).expect("transport task should finish")
        val response = client.trySendRequest(Request.new(Empty.new()))
        val firstPoll =
            pollFn({ cx ->
                // Force the dispatch receiver to yield even though a request is queued.
                while (true) {
                    val budget = consumeBudget()
                    io.github.kotlinmania.tokio.Pin(budget)
                    if (budget.poll(cx).isPending()) {
                        break
                    }
                }
                Poll.Ready(Pin.new(conn).poll(cx))
            })
        check(firstPoll.isPending()) { "shutdown must wait for dispatch to drain" }
        timeout(Duration.fromSecs(5uL), conn).expect("connection should finish draining")
        val err = timeout(Duration.fromSecs(5uL), response).expect("queued request should be canceled while connection is retained").expectErr("request should fail")
        check(err.error().isCanceled())
        check(err.message() != null) { "unsent request should be recoverable" }
        drop(conn)
    }
}

private object Http2RespondsBeforeConsumingRequestBodyWithTrailersScope {
    /**
     * An `HttpBody` implementation whose `isEndStream()` will
     * return `true` after sending trailers.
     */
    public open class TrailersBody(
        public var value: HeaderMap?,
    ) : Body {
        public var field0: HeaderMap?
            get() = value
            set(v) {
                value = v
            }

        public open fun pollFrame(cx: Context): Poll<Result<Frame<Bytes>, io.github.kotlinmania.hyper.error.Error>?> =
            when (val matchVal = this.value.also { this.value = null }) {
                null -> {
                    Poll.Ready(null)
                }
                else -> {
                    val trailers = matchVal
                    Poll.Ready(Result.Ok(Frame.trailers(trailers)))
                }
            }

        public override fun isEndStream(): Boolean = this.value == null

        public open fun sizeHint(): SizeHint = SizeHint.withExact(0uL)

        public companion object
    }

    internal fun run() {
        tryInit()
        val (listener, addr) = setupTkTestServer()
        // Spawn an HTTP2 server that responds before reading the whole request body.
        // It's normal case to decline the request due to headers or size of the body.
        io.github.kotlinmania.tokio.spawn(run {
            val sock = TokioIo.new(listener.accept().unwrap().first)
            io.github.kotlinmania.hyper.server.conn.http2.Builder.new(TokioExecutor()).timer(TokioTimer()).serveConnection(sock, serviceFn({ req -> run {
                val trailers = HeaderMap.new()
                trailers.insert("grpc", HeaderValue.fromStatic("0"))
                val body = TrailersBody(trailers)
                Result.Ok<Any?, io.github.kotlinmania.hyper.error.Error>(Response.new(body))
            } })).expect("serve_connection")
        })
        val io = tcpConnect(addr).expect("tcp connect")
        var (client, conn) = http2.Builder.new(TokioExecutor()).timer(TokioTimer()).handshake(io).expect("http handshake")
        io.github.kotlinmania.tokio.spawn(run {
            conn.expect("client conn shouldn't error")
        })
        // Use a channel to keep request stream open
        val (tx, recv) = io.github.kotlinmania.mpsc.channel<Result<Frame<Bytes>, Error>>(0)
        val req = Request.post("/a").body(StreamBody.new(recv)).unwrap()
        val resp = client.sendRequest(req).expect("send_request")
        check(resp.status().isSuccess())
        val (body, trailers) = concatWithTrailers(resp.intoBody()).unwrap()
        // No body:
        check(body.isEmpty())
        // Have our `grpc` trailer:
        val trailers1 = (trailers ?: error("response has trailers"))
        check(trailers1.len() == 1)
        check(trailers1.get("grpc")!! == "0")
    }
}
