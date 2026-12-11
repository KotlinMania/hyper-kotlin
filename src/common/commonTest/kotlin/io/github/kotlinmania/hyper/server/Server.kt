// port-lint: tests tests/server.rs
@file:OptIn(ExperimentalUnsignedTypes::class)

package io.github.kotlinmania.hyper.server

import io.github.kotlinmania.bytes.bytes.Bytes
import io.github.kotlinmania.futureschannel.oneshot
import io.github.kotlinmania.futuresutil.Stream
import io.github.kotlinmania.futuresutil.StreamExt
import io.github.kotlinmania.futuresutil.TryStreamExt
import io.github.kotlinmania.futuresutil.future
import io.github.kotlinmania.futuresutil.future.Either
import io.github.kotlinmania.futuresutil.future.FutureExt
import io.github.kotlinmania.futuresutil.future.Ready
import io.github.kotlinmania.futuresutil.future.err
import io.github.kotlinmania.futuresutil.future.ok
import io.github.kotlinmania.futuresutil.future.trySelect
import io.github.kotlinmania.futuresutil.stream.FuturesUnordered
import io.github.kotlinmania.futuresutil.stream.Iter
import io.github.kotlinmania.h2.client.Builder
import io.github.kotlinmania.h2.client.SendRequest
import io.github.kotlinmania.h2.client.handshake
import io.github.kotlinmania.h2.frame.reason.Reason
import io.github.kotlinmania.h2.share.RecvStream
import io.github.kotlinmania.h2.share.SendStream
import io.github.kotlinmania.h2.share.sendData
import io.github.kotlinmania.http.header.map.HeaderMap
import io.github.kotlinmania.http.header.name.HeaderName
import io.github.kotlinmania.http.header.value.HeaderValue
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
import io.github.kotlinmania.hyper.ext.informational.Response
import io.github.kotlinmania.hyper.rt.io.ReadBufCursor
import io.github.kotlinmania.hyper.rt.timer.Sleep
import io.github.kotlinmania.hyper.rt.timer.Timer
import io.github.kotlinmania.hyper.server.support.TokioExecutor
import io.github.kotlinmania.hyper.server.support.TokioIo
import io.github.kotlinmania.hyper.server.support.TokioTimer
import io.github.kotlinmania.hyper.server.support.runtime
import io.github.kotlinmania.hyper.server.support.trailers.StreamBodyWithTrailers
import io.github.kotlinmania.hyper.service.service.Service
import io.github.kotlinmania.hyper.service.util.serviceFn
import io.github.kotlinmania.hyper.support.tokiort.inner
import io.github.kotlinmania.hyper.support.tokiort.new
import io.github.kotlinmania.hyper.support.tokiort.reset
import io.github.kotlinmania.hyper.support.trailers.setTrailers
import io.github.kotlinmania.hyper.support.trailers.sizeHint
import io.github.kotlinmania.hyper.upgrade.on
import io.github.kotlinmania.prettyenvlogger.tryInit
import io.github.kotlinmania.rustlang.alloc.alloc.Global
import io.github.kotlinmania.rustlang.alloc.boxed.pin
import io.github.kotlinmania.rustlang.alloc.io.read.Read
import io.github.kotlinmania.rustlang.alloc.string.RustAllocString
import io.github.kotlinmania.rustlang.alloc.vec.Vec
import io.github.kotlinmania.rustlang.alloc.vec.withCapacity
import io.github.kotlinmania.rustlang.core.clone.clone
import io.github.kotlinmania.rustlang.core.error.Error
import io.github.kotlinmania.rustlang.core.future.future.Future
import io.github.kotlinmania.rustlang.core.io.error.ErrorKind
import io.github.kotlinmania.rustlang.core.io.write.Write
import io.github.kotlinmania.rustlang.core.mem.FieldSpec
import io.github.kotlinmania.rustlang.core.mem.PrimitiveLayouts
import io.github.kotlinmania.rustlang.core.mem.ReprKind
import io.github.kotlinmania.rustlang.core.mem.StructLayout
import io.github.kotlinmania.rustlang.core.mem.StructTypeLayout
import io.github.kotlinmania.rustlang.core.mem.drop
import io.github.kotlinmania.rustlang.core.mem.get
import io.github.kotlinmania.rustlang.core.net.ipaddr.IpAddr
import io.github.kotlinmania.rustlang.core.net.ipaddr.Ipv6Addr
import io.github.kotlinmania.rustlang.core.net.socketaddr.SocketAddr
import io.github.kotlinmania.rustlang.core.pin.Pin
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.slice.copyFromSlice
import io.github.kotlinmania.rustlang.core.slice.endsWith
import io.github.kotlinmania.rustlang.core.slice.len
import io.github.kotlinmania.rustlang.core.str.fromUtf8
import io.github.kotlinmania.rustlang.core.str.len
import io.github.kotlinmania.rustlang.core.sync.atomic.AtomicBool
import io.github.kotlinmania.rustlang.core.sync.atomic.AtomicUsize
import io.github.kotlinmania.rustlang.core.sync.atomic.Ordering
import io.github.kotlinmania.rustlang.core.sync.atomic.fetchAdd
import io.github.kotlinmania.rustlang.core.sync.atomic.load
import io.github.kotlinmania.rustlang.core.sync.atomic.new
import io.github.kotlinmania.rustlang.core.sync.atomic.store
import io.github.kotlinmania.rustlang.core.task.poll.Poll
import io.github.kotlinmania.rustlang.core.task.wake.Context
import io.github.kotlinmania.rustlang.core.time.Duration
import io.github.kotlinmania.rustlang.std.net.Shutdown
import io.github.kotlinmania.rustlang.std.net.TcpStream
import io.github.kotlinmania.rustlang.std.sync.nonpoison.mutex.Mutex
import io.github.kotlinmania.rustlang.std.thread.current
import io.github.kotlinmania.rustlang.std.thread.functions.sleep
import io.github.kotlinmania.rustlang.std.thread.joinhandle.JoinHandle
import io.github.kotlinmania.rustlang.std.time.Instant
import io.github.kotlinmania.spmc.Receiver
import io.github.kotlinmania.spmc.Sender
import io.github.kotlinmania.tokio.io.AsyncReadExt
import io.github.kotlinmania.tokio.io.AsyncWriteExt
import io.github.kotlinmania.tokio.io.util.DuplexStream
import io.github.kotlinmania.tokio.io.util.duplex
import io.github.kotlinmania.tokio.net.TcpListener
import io.github.kotlinmania.tokio.select
import io.github.kotlinmania.tokio.spawn
import io.github.kotlinmania.tokio.sync.mpsc.channel
import io.github.kotlinmania.tokio.sync.mpsc.unboundedChannel
import io.github.kotlinmania.tokio.time.timeout
import io.github.kotlinmania.hyper.body.incoming.Incoming as IncomingBody
import io.github.kotlinmania.hyper.rt.io.Read as AsyncRead
import io.github.kotlinmania.hyper.rt.io.Write as AsyncWrite
import io.github.kotlinmania.rustlang.std.net.TcpListener as StdTcpListener
import io.github.kotlinmania.tokio.net.TcpListener as TkTcpListener
import io.github.kotlinmania.tokio.net.TcpStream as TkTcpStream

public open class TestCase(
    public var version: Int,
    public var headers: List<Pair<String, String>>,
    public var body: Bd,
    public var expectsChunked: Boolean,
    public var expectsConLen: Boolean,
) {
    public companion object
}

public sealed class Bd {
    public data class Known(
        public var value: String,
    ) : Bd()
    public data class Unknown(
        public var value: String,
    ) : Bd()
}

internal fun runTest(case: TestCase) {
    tryInit()
    check(case.version == 0 || case.version == 1) { "TestCase.version must 0 or 1" }
    val server = serve()
    var reply = server.reply()
    for (header in case.headers) {
        reply = reply.header(header.first, header.second)
    }
    val bodyStr =
        when (val matchVal = case.body) {
            is Bd.Known -> {
                val (b) = matchVal
                reply.body(b)
                b
            }
            is Bd.Unknown -> {
                val (b1) = matchVal
                val body = listOf(Result.Ok(b1))
                reply.bodyStream(body)
                b1
            }
        }
    val req = connect(server.addr())
    req.append("GET / HTTP/1.${case.version}\r\nHost: example.domain\r\nConnection: close\r\n\r\n")
    val body1 = RustAllocString.new()
    req.readToString(body1).unwrap()
    check(case.expectsChunked == hasHeader(body1.asStr(), "transfer-encoding:"))
    check(case.expectsChunked == hasHeader(body1.asStr(), "chunked\r\n"))
    check(case.expectsConLen == hasHeader(body1.asStr(), "content-length:"))
    val n = body1.find("\r\n\r\n")!! + 4
    if (case.expectsChunked) {
        if (!bodyStr.isEmpty()) {
            val len = body1.len()
            check(body1[n + 1 until n + 3] == "\r\n")
            check(body1[n + 3 until len - 7] == bodyStr)
            check(body1[len - 7 until body1.size] == "\r\n0\r\n\r\n")
        } else {
            check(body1[n until body1.size] == "0\r\n\r\n")
        }
    } else {
        check(body1[n until body1.size] == bodyStr)
    }
}

public class ServerResponseBodyLengthsTests {
    @kotlin.test.Test
    public fun fixedResponseKnown() {
        runTest(TestCase(version = 1, headers = listOf(Pair("content-length", "11")), body = Bd.Known("foo bar baz"), expectsChunked = false, expectsConLen = true))
    }

    @kotlin.test.Test
    public fun fixedResponseUnknown() {
        runTest(TestCase(version = 1, headers = listOf(Pair("content-length", "11")), body = Bd.Unknown("foo bar baz"), expectsChunked = false, expectsConLen = true))
    }

    @kotlin.test.Test
    public fun fixedResponseKnownEmpty() {
        runTest(TestCase(version = 1, headers = listOf(Pair("content-length", "0")), body = Bd.Known(""), expectsChunked = false, expectsConLen = true))
    }

    @kotlin.test.Test
    public fun chunkedResponseKnown() {
        runTest(TestCase(version = 1, headers = listOf(Pair("transfer-encoding", "chunked")), body = Bd.Known("foo bar baz"), expectsChunked = true, expectsConLen = false))
    }

    @kotlin.test.Test
    public fun chunkedResponseKnownEmpty() {
        runTest(TestCase(version = 1, headers = listOf(Pair("transfer-encoding", "chunked")), body = Bd.Known(""), expectsChunked = true, expectsConLen = false))
    }

    @kotlin.test.Test
    public fun chunkedResponseUnknown() {
        runTest(TestCase(version = 1, headers = listOf(Pair("transfer-encoding", "chunked")), body = Bd.Unknown("foo bar baz"), expectsChunked = true, expectsConLen = false))
    }

    @kotlin.test.Test
    public fun teResponseAddsChunked() {
        runTest(TestCase(version = 1, headers = listOf(Pair("transfer-encoding", "gzip")), body = Bd.Unknown("foo bar baz"), expectsChunked = true, expectsConLen = false))
    }

    // This used to be the case, but providing this functionality got in the
    // way of performance. It can probably be brought back later, and doing
    // so should be backwards-compatible...
    @kotlin.test.Test
    public fun chunkedResponseTrumpsLength() {
        runTest(TestCase(version = 1, headers = listOf(Pair("transfer-encoding", "chunked"), Pair("content-length", "11")), body = Bd.Known("foo bar baz"), expectsChunked = true, expectsConLen = false))
    }

    @kotlin.test.Test
    public fun autoResponseWithUnknownLength() {
        runTest(TestCase(version = 1, headers = listOf(), body = Bd.Unknown("foo bar baz"), expectsChunked = true, expectsConLen = false))
    }

    @kotlin.test.Test
    public fun autoResponseWithKnownLength() {
        runTest(TestCase(version = 1, headers = listOf(), body = Bd.Known("foo bar baz"), expectsChunked = false, expectsConLen = true))
    }

    @kotlin.test.Test
    public fun autoResponseKnownEmpty() {
        runTest(TestCase(version = 1, headers = listOf(), body = Bd.Known(""), expectsChunked = false, expectsConLen = true))
    }

    @kotlin.test.Test
    public fun http10AutoResponseWithUnknownLength() {
        runTest(TestCase(version = 0, headers = listOf(), body = Bd.Unknown("foo bar baz"), expectsChunked = false, expectsConLen = false))
    }

    @kotlin.test.Test
    public fun http10ChunkedResponse() {
        runTest(TestCase(version = 0, headers = listOf(Pair("transfer-encoding", "chunked")), body = Bd.Unknown("foo bar baz"), expectsChunked = false, expectsConLen = false))
    }

    @kotlin.test.Test
    public fun http2AutoResponseWithKnownLength() {
        val server = serveOpts().http2().serve()
        val addrStr = RustAllocString.from("http://${server.addr()}")
        server.reply().body("Hello, World!")
        val client = TestClient.new().http2Only()
        val uri = Uri.fromStr(addrStr.asStr()).expect("server addr should parse")
        val res = client.get(uri).unwrap()
        check(res.headers().get("content-length")!! == "13")
        check(res.body().sizeHint().exact() == 13)
    }

    @kotlin.test.Test
    public fun http2AutoResponseWithConflictingLengths() {
        val server = serveOpts().http2().serve()
        val addrStr = RustAllocString.from("http://${server.addr()}")
        server.reply().header("content-length", "10").body("Hello, World!")
        val client = TestClient.new().http2Only()
        val uri = Uri.fromStr(addrStr.asStr()).expect("server addr should parse")
        val res = client.get(uri).unwrap()
        check(res.headers().get("content-length")!! == "10")
        check(res.body().sizeHint().exact() == 10)
    }

    @kotlin.test.Test
    public fun http2ImplicitEmptySizeHint() {
        val server = serveOpts().http2().serve()
        val addrStr = RustAllocString.from("http://${server.addr()}")
        server.reply()
        val client = TestClient.new().http2Only()
        val uri = Uri.fromStr(addrStr.asStr()).expect("server addr should parse")
        val res = client.get(uri).unwrap()
        check(res.headers().get("content-length") == null)
        check(res.body().sizeHint().exact() == 0)
    }
}

internal fun setupTcpListener(): Pair<TcpListener, SocketAddr> {
    tryInit()
    val listener = tcpBind("127.0.0.1:0".parse().unwrap()).unwrap()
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
    tryInit()
    val (ioa, iob) = duplex(BUF_SIZE)
    return Triple(ioa, iob, TEST_SOCKET)
}

internal fun isPingFrame(buf: List<UByte>): Boolean = buf[3] == 6u.toUByte()

internal fun assertPingFrame(buf: List<UByte>, len: Int) {
    // Assert the StreamId is zero
    val ubuf = MutableList(4) { 0u.toUByte() }
    run { val dstTmp4 = ubuf; val srcTmp4 = ((buf).subList(5, 9)); for (idxTmp4 in srcTmp4.indices) dstTmp4[idxTmp4] = srcTmp4[idxTmp4] }
    val unpacked =
        run {
            val bytesTmp5 = ubuf
            ((bytesTmp5[0].toUInt() shl 24) or (bytesTmp5[1].toUInt() shl 16) or (bytesTmp5[2].toUInt() shl 8) or bytesTmp5[3].toUInt())
        }
    check(unpacked and (1u shl 31).inv() == 0u)
    // Assert ACK flag is unset (only set for PONG).
    val flags = buf[4]
    check(flags and 0x1u.toUByte() == 0u.toUByte())
    // Assert total frame size
    check(len == 17)
}

internal fun writePongFrame(conn: TkTcpStream) {
    conn.writeAll(listOf(0, 0, 8, 6, 0x1, 0, 0, 0, 0, 0x3b, 0x7c, 0xdb, 0x7a, 0x0b, 0x87, 0x16, 0xb4)).expect("client pong")
}

// -------------------------------------------------
// the Server that is used to run all the tests with
// -------------------------------------------------
public open class Serve internal constructor(
    internal var addr: SocketAddr,
    msgRxCtorArg: io.github.kotlinmania.rustlang.core.ops.deref.Receiver<Msg>,
    trailersRxCtorArg: io.github.kotlinmania.rustlang.core.ops.deref.Receiver<HeaderMap>,
    replyTxCtorArg: Mutex<Sender<Reply>>,
    shutdownSignalCtorArg: io.github.kotlinmania.futureschannel.oneshot.Sender<Unit>?,
    threadCtorArg: JoinHandle<Unit>?,
) : AutoCloseable {
    public var msgRx: io.github.kotlinmania.rustlang.core.ops.deref.Receiver<Msg> = msgRxCtorArg
        internal set

    public var trailersRx: io.github.kotlinmania.rustlang.core.ops.deref.Receiver<HeaderMap> = trailersRxCtorArg
        internal set

    public var replyTx: Mutex<Sender<Reply>> = replyTxCtorArg
        internal set

    public var shutdownSignal: io.github.kotlinmania.futureschannel.oneshot.Sender<Unit>? = shutdownSignalCtorArg
        internal set

    public var thread: JoinHandle<Unit>? = threadCtorArg
        internal set

    override fun close() {
        this.drop()
    }

    public open fun addr(): SocketAddr = this.addr

    public open fun body(): Vec<UByte, Global> = this.tryBody().expect("body")

    public open fun bodyErr(): io.github.kotlinmania.hyper.error.Error = this.tryBody().expectErr("body_err")

    public open fun tryBody(): Result<Vec<UByte, Global>, io.github.kotlinmania.hyper.error.Error> {
        val buf = Vec.new<UByte>(PrimitiveLayouts.U8)
        while (true) {
            run {
                val matchVal = this.msgRx.recv()
                when {
                    matchVal is Result.Ok && matchVal.okValue() is Msg.Chunk -> {
                        val okValueVal = matchVal.okValue()
                        val (msg) = okValueVal as Msg.Chunk
                        buf.extend(msg)
                    }
                    matchVal is Result.Ok && matchVal.okValue() is Msg.Error -> {
                        val okValueVal1 = matchVal.okValue()
                        val (e) = okValueVal1 as Msg.Error
                        return Result.Err<Vec<UByte, Global>, io.github.kotlinmania.hyper.error.Error>(e)
                    }
                    matchVal is Result.Ok && matchVal.okValue() == Msg.End -> {
                        break
                    }
                    matchVal is Result.Err -> {
                        val e1 = matchVal.errValue()
                        error("expected body, found: $e1")
                    }
                    else -> error("unreachable")
                }
            }
        }
        return Result.Ok<Vec<UByte, Global>, io.github.kotlinmania.hyper.error.Error>(buf)
    }

    public open fun trailers(): HeaderMap = this.trailersRx.recv().expect("trailers")

    public open fun reply(): ReplyBuilder = ReplyBuilder(tx = this.replyTx)

    public open fun drop() {
        drop(this.shutdownSignal.also { this.shutdownSignal = null })
        drop(this.thread.also { this.thread = null })
    }

    public companion object {
        public operator fun invoke(
            addr: SocketAddr,
            msgRx: io.github.kotlinmania.rustlang.core.ops.deref.Receiver<Msg>,
            trailersRx: io.github.kotlinmania.rustlang.core.ops.deref.Receiver<HeaderMap>,
            replyTx: Mutex<Sender<Reply>>,
            shutdownSignal: io.github.kotlinmania.futureschannel.oneshot.Sender<Unit>?,
            thread: JoinHandle<Unit>?,
        ): Serve = Serve(
            addr = addr,
            msgRxCtorArg = msgRx,
            trailersRxCtorArg = trailersRx,
            replyTxCtorArg = replyTx,
            shutdownSignalCtorArg = shutdownSignal,
            threadCtorArg = thread,
        )
    }
}

public typealias BoxError = io.github.kotlinmania.rustlang.core.error.Error

public typealias BoxFuture = Pin<Future<Result<Response<ReplyBody>, BoxError>>>

public open class ReplyBuilder internal constructor(
    txCtorArg: Mutex<Sender<Reply>>,
) : AutoCloseable {
    public var tx: Mutex<Sender<Reply>> = txCtorArg
        internal set

    override fun close() {
        this.drop()
    }

    public open fun status(status: StatusCode): ReplyBuilder {
        this.tx
            .lock().deref().send(Reply.Status(status))
            .unwrap()
        return this
    }

    public open fun reasonPhrase(reason: String): ReplyBuilder {
        this.tx
            .lock().deref().send(Reply.ReasonPhrase(reason.encodeToByteArray().map { it.toUByte() }.tryInto().expect("reason phrase")))
            .unwrap()
        return this
    }

    public open fun version(version: io.github.kotlinmania.hyper.Version): ReplyBuilder {
        this.tx
            .lock().deref().send(Reply.Version(version))
            .unwrap()
        return this
    }

    public open fun header(name: String, value: String): ReplyBuilder {
        val name1 = HeaderName.fromBytes(name.encodeToByteArray().map { it.toUByte() }).expect("header name")
        val value1 = HeaderValue.fromStr(value).expect("header value")
        this.tx
            .lock().deref().send(Reply.Header(name1, value1))
            .unwrap()
        return this
    }

    public open fun body(body: List<UByte>) {
        val chunk = Bytes.copyFromSlice(body)
        val body1 = BodyExt.boxed(Full.new(chunk).mapErr({ e -> error("unreachable") }))
        this.tx
            .lock().deref().send(Reply.Body(body1))
            .unwrap()
    }

    public open fun <S> bodyStream(stream: S) where S : Stream<Result<Bytes, BoxError>> {
        val body = BodyExt.boxed(StreamBody.new(stream.mapOk(Frame.Data)))
        this.tx
            .lock().deref().send(Reply.Body(body))
            .unwrap()
    }

    public open fun <S> bodyStreamWithTrailers(stream: S, trailers: HeaderMap) where S : Stream<Result<Bytes, BoxError>> {
        val streamBody = StreamBodyWithTrailers.new(stream.mapOk(Frame.Data))
        streamBody.setTrailers(trailers)
        val body = BodyExt.boxed(streamBody)
        this.tx
            .lock().deref().send(Reply.Body(body))
            .unwrap()
    }

    public open fun error(err: BoxError) {
        this.tx
            .lock().deref().send(Reply.Error(err))
            .unwrap()
    }

    public open fun drop() {
        when (val matchVal = this.tx.lock()) {
            is Result.Ok -> {
                val tx = matchVal.okValue()
                tx.send(Reply.End)
            }
            else -> {}
        }
    }

    public companion object {
        public operator fun invoke(
            tx: Mutex<Sender<Reply>>,
        ): ReplyBuilder = ReplyBuilder(
            txCtorArg = tx,
        )
    }
}

public open class TestService internal constructor(
    txCtorArg: io.github.kotlinmania.rustlang.std.sync.mpsc.Sender<Msg>,
    trailersTxCtorArg: io.github.kotlinmania.rustlang.std.sync.mpsc.Sender<HeaderMap>,
    replyCtorArg: Receiver<Reply>,
) : Service<Request<IncomingBody>> {
    public var tx: io.github.kotlinmania.rustlang.std.sync.mpsc.Sender<Msg> = txCtorArg
        internal set

    public var trailersTx: io.github.kotlinmania.rustlang.std.sync.mpsc.Sender<HeaderMap> = trailersTxCtorArg
        internal set

    public var reply: Receiver<Reply> = replyCtorArg
        internal set

    public open fun clone(): TestService = TestService(tx, trailersTx, reply)

    public override fun call(req: Request<IncomingBody>): BoxFuture {
        val tx = this.tx.clone()
        val trailersTx = this.trailersTx.clone()
        val replies = this.reply.clone()
        return Box.pin(run {
            while (true) {
                val matchVal = req.frame()
                if (matchVal == null) break
                val item = matchVal
                when (item) { is Result.Ok<*, *> -> {
                    val frame = item.okValue()
                    if (frame.isData()) {
                        tx.send(Msg.Chunk(frame.intoData().unwrap().toVec())).unwrap()
                    } else if (frame.isTrailers()) {
                        val trailers = frame.intoTrailers().unwrap()
                        trailersTx.send(trailers).unwrap()
                    }
                }; is Result.Err<*, *> -> {
                    val err = item.errValue()
                    tx.send(Msg.Error(err)).unwrap()
                    return Result.Err("req body error")
                } }
            }
            tx.send(Msg.End).unwrap()
            TestService.buildReply(replies)
        })
    }

    public companion object {
        public operator fun invoke(
            tx: io.github.kotlinmania.rustlang.std.sync.mpsc.Sender<Msg>,
            trailersTx: io.github.kotlinmania.rustlang.std.sync.mpsc.Sender<HeaderMap>,
            reply: Receiver<Reply>,
        ): TestService = TestService(
            txCtorArg = tx,
            trailersTxCtorArg = trailersTx,
            replyCtorArg = reply,
        )

        public fun buildReply(replies: Receiver<Reply>): Result<Response<ReplyBody>, BoxError> {
            val empty =
                BodyExt.boxed(Empty.new().mapErr({ e ->
                    error("unreachable")
                }))
            val res = Response.new(empty)
            while (true) {
                val matchVal = replies.tryRecv()
                if (matchVal !is Result.Ok) break
                val reply = matchVal.okValue()
                when (reply) {
                    is Reply.Status -> {
                        val (s) = reply
                        res.statusMut() = s
                    }
                    is Reply.ReasonPhrase -> {
                        val (reason) = reply
                        res.extensionsMut().insert(reason)
                    }
                    is Reply.Version -> {
                        val (v) = reply
                        res.versionMut() = v
                    }
                    is Reply.Header -> {
                        val (name, value) = reply
                        res.headersMut().insert(name, value)
                    }
                    is Reply.Body -> {
                        val (body) = reply
                        res.bodyMut() = body
                    }
                    is Reply.Error -> {
                        val (err) = reply
                        return Result.Err<Response<ReplyBody>, BoxError>(err)
                    }
                    Reply.End -> {
                        break
                    }
                }
            }
            return Result.Ok<Response<ReplyBody>, BoxError>(res)
        }
    }
}

public typealias ReplyBody = BoxBody<Bytes, BoxError>

public sealed class Reply {
    public data class Status(
        public var value: StatusCode,
    ) : Reply()
    public data class ReasonPhrase(
        public var value: io.github.kotlinmania.hyper.ext.h1reasonphrase.ReasonPhrase,
    ) : Reply()
    public data class Version(
        public var value: io.github.kotlinmania.hyper.Version,
    ) : Reply()
    public data class Header(
        public var field0: HeaderName,
        public var field1: HeaderValue,
    ) : Reply()
    public class Body internal constructor(valueCtorArg: ReplyBody) : Reply() {
        public var value: ReplyBody = valueCtorArg
            internal set

        public operator fun component1(): ReplyBody = this.value

        public fun copy(value: ReplyBody = this.value): Body = Body(valueCtorArg = value)

        override fun equals(other: Any?): Boolean {
            if (this === other) return true
            if (other !is Body) return false
            if (this.value != other.value) return false
            return true
        }

        override fun hashCode(): Int = this.value.hashCode()

        public companion object {
            public operator fun invoke(
                value: ReplyBody,
            ): Body = Body(
                valueCtorArg = value,
            )
        }
    }
    public data class Error(
        public var value: BoxError,
    ) : Reply()
    public data object End : Reply()
}

public sealed class Msg {
    public class Chunk internal constructor(valueCtorArg: Vec<UByte, Global>) : Msg() {
        public var value: Vec<UByte, Global> = valueCtorArg
            internal set

        public operator fun component1(): Vec<UByte, Global> = this.value

        public fun copy(value: Vec<UByte, Global> = this.value): Chunk = Chunk(valueCtorArg = value)

        override fun equals(other: Any?): Boolean {
            if (this === other) return true
            if (other !is Chunk) return false
            if (this.value != other.value) return false
            return true
        }

        override fun hashCode(): Int = this.value.hashCode()

        public companion object {
            public operator fun invoke(
                value: Vec<UByte, Global>,
            ): Chunk = Chunk(
                valueCtorArg = value,
            )
        }
    }
    public data class Error(
        public var value: io.github.kotlinmania.hyper.error.Error,
    ) : Msg()
    public data object End : Msg()
}

public val HELLO: String = "hello"

public open class HelloWorld : Service<Request<IncomingBody>> {
    public override fun call(req: Request<IncomingBody>): Ready<Result<Response<Full<Bytes>>, io.github.kotlinmania.hyper.error.Error>> {
        val response = Response.new(Full.new(HELLO))
        return ok(response)
    }

    public companion object {
        public val TYPE_LAYOUT: StructTypeLayout<HelloWorld> =
            StructTypeLayout(
                StructLayout.compute(
                    name = "HelloWorld",
                    fields = emptyList(),
                    repr = ReprKind.RUST,
                ),
                { addr ->
                    HelloWorld()
                },
                { addr, value ->
                },
            )

        public fun typeLayout(): StructTypeLayout<HelloWorld> = TYPE_LAYOUT
    }
}

internal fun unreachableService(): Service<io.github.kotlinmania.http.request.Request<IncomingBody>, io.github.kotlinmania.http.response.Response<ReplyBody>, BoxError, BoxFuture> = serviceFn({ req -> ((Box.pin(Result.Err("request shouldn't be received")) as Any?) as BoxFuture) })

internal fun connect(addr: SocketAddr): TcpStream {
    val req = TcpStream.connect(addr).unwrap()
    req.setReadTimeout(Duration.fromSecs(1uL)).unwrap()
    req.setWriteTimeout(Duration.fromSecs(1uL)).unwrap()
    return req
}

internal fun connectAsync(addr: SocketAddr): TkTcpStream = TkTcpStream.connect(addr).expect("connect_async")

internal fun serve(): Serve = serveOpts().serve()

internal fun serveOpts(): ServeOptions = ServeOptions.default()

public open class ServeOptions(
    internal var http2: Boolean,
    internal var keepAlive: Boolean,
    internal var pipeline: Boolean,
) {
    public open fun clone(): ServeOptions = ServeOptions(http2, keepAlive, pipeline)

    public open fun http2(): ServeOptions {
        val selfMut = this.clone()
        selfMut.http2 = true
        return selfMut
    }

    public open fun keepAlive(enabled: Boolean): ServeOptions {
        val selfMut = this.clone()
        selfMut.keepAlive = enabled
        return selfMut
    }

    public open fun pipeline(enabled: Boolean): ServeOptions {
        val selfMut = this.clone()
        selfMut.pipeline = enabled
        return selfMut
    }

    public open fun serve(): Serve {
        tryInit()
        val options = this
        val (addrTx, addrRx) = io.github.kotlinmania.rustlang.std.sync.mpsc.channel()
        val (msgTx, msgRx) = io.github.kotlinmania.rustlang.std.sync.mpsc.channel()
        val (trailersTx, trailersRx) = io.github.kotlinmania.rustlang.std.sync.mpsc.channel()
        val (replyTx, replyRx) = io.github.kotlinmania.spmc.channel()
        var (shutdownTx, shutdownRx) = io.github.kotlinmania.futureschannel.oneshot.channel()
        val addr: SocketAddr = Pair(listOf(127, 0, 0, 1), 0).into()
        val threadName = RustAllocString.from("test-server-" + (current().name().unwrapOr("<unknown test case name>")))
        val thread =
            io
                .github.kotlinmania.rustlang.std.thread.builder.Builder.new()
                .name(threadName).spawn({
                runtime().blockOn(
                    run {
                        val listener = TkTcpListener.bind(addr).unwrap()
                        addrTx.send(listener.localAddr().unwrap()).expect("server addr tx")
                        while (true) {
                            val msgTx1 = msgTx.clone()
                            val trailersTx1 = trailersTx.clone()
                            val replyRx1 = replyRx.clone()
                            select(res, listener, accept, stream, res, unwrap, stream, TokioIo, new, stream, tokio, task, spawn, msgTx1, msgTx1, clone, replyRx1, replyRx1, clone, service, TestService, tx, msgTx1, trailersTx1, reply, replyRx1, options, http2, http2, Builder, new, TokioExecutor, serveConnection, stream, service, unwrap, http1, Builder, new, keepAlive, options, keepAlive, pipelineFlush, options, pipeline, serveConnection, stream, service, unwrap, shutdownRx)
                        }
                    },
                )
            })
                .expect("thread spawn")
        val addr1 = addrRx.recv().expect("server addr rx")
        return Serve(msgRx = msgRx, trailersRx = trailersRx, replyTx = Mutex.new(replyTx), addr = addr1, shutdownSignal = shutdownTx, thread = thread)
    }

    public companion object {
        public val TYPE_LAYOUT: StructTypeLayout<ServeOptions> =
            StructTypeLayout(
                StructLayout.compute(
                    name = "ServeOptions",
                    fields = listOf(
                        FieldSpec("http2", 1L, 1L),
                        FieldSpec("keepAlive", 1L, 1L),
                        FieldSpec("pipeline", 1L, 1L),
                    ),
                    repr = ReprKind.RUST,
                ),
                { addr ->
                    ServeOptions(
                        (PrimitiveLayouts.BOOL).readNative(addr),
                        (PrimitiveLayouts.BOOL).readNative(addr + 1L),
                        (PrimitiveLayouts.BOOL).readNative(addr + 2L),
                    )
                },
                { addr, value ->
                    (PrimitiveLayouts.BOOL).writeNative(addr, value.http2)
                    (PrimitiveLayouts.BOOL).writeNative(addr + 1L, value.keepAlive)
                    (PrimitiveLayouts.BOOL).writeNative(addr + 2L, value.pipeline)
                },
            )

        public fun typeLayout(): StructTypeLayout<ServeOptions> = TYPE_LAYOUT

        public fun default(): ServeOptions = ServeOptions(http2 = false, keepAlive = true, pipeline = false)
    }
}

internal fun s(buf: List<UByte>): String = fromUtf8(buf).unwrap()

internal fun hasHeader(msg: String, name: String): Boolean {
    val n = run { val optRecv6 = msg.indexOf("\r\n\r\n").takeIf { it >= 0 }; val optDefault6 = msg.length; optRecv6 ?: optDefault6 }
    return msg.substring(0 until n).contains(name)
}

internal fun tcpBind(addr: SocketAddr): Result<TcpListener, io.github.kotlinmania.rustlang.core.io.error.Error> {
    val stdListener = StdTcpListener.bind(addr).unwrap()
    stdListener.setNonblocking(true).unwrap()
    return TcpListener.fromStd(stdListener)
}

internal fun <R> readUntil(io: R, func: (List<UByte>) -> Boolean): Result<Vec<UByte, Global>, io.github.kotlinmania.rustlang.core.io.error.Error> where R : Read<R> {
    val buf = Vec.fromElem(0, 8192)
    var pos = 0
    while (true) {
        val n = when (val tryResult = run { val subSlice0 = buf.asSlice().subList(pos, buf.len()).toMutableList(); try { io.read(subSlice0) } finally { for (subIdx0 in subSlice0.indices) buf.set((pos) + subIdx0, subSlice0[subIdx0]) } }) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err<Vec<UByte, Global>, io.github.kotlinmania.rustlang.core.io.error.Error>(tryResult.errValue()) }
        pos += n
        if (func(((buf).asSlice().subList(0, pos)))) {
            break
        }
        if (pos == buf.len()) {
            return Result.Err<Vec<UByte, Global>, io.github.kotlinmania.rustlang.core.io.error.Error>(io.github.kotlinmania.rustlang.core.io.error.Error.new(ErrorKind.Other, "read_until buffer filled"))
        }
    }
    buf.truncate(pos)
    return Result.Ok<Vec<UByte, Global>, io.github.kotlinmania.rustlang.core.io.error.Error>(buf)
}

public open class DebugStream<T, D>(
    public var stream: T,
    public var debug: D,
) {
    public companion object
}

public fun <T : Read<T>, D> DebugStream<T, D>.read(buf: MutableList<UByte>): Result<Int, io.github.kotlinmania.rustlang.core.io.error.Error> = this.stream.read(buf)

public fun <T : Write<T>, D> DebugStream<T, D>.write(buf: List<UByte>): Result<Int, io.github.kotlinmania.rustlang.core.io.error.Error> = this.stream.write(buf)

public fun <T : Write<T>, D> DebugStream<T, D>.flush(): Result<Unit, io.github.kotlinmania.rustlang.core.io.error.Error> = this.stream.flush()

public fun <T : AsyncWrite, D> DebugStream<T, D>.pollWrite(cx: Context, buf: List<UByte>): Poll<Result<Int, io.github.kotlinmania.rustlang.core.io.error.Error>> = Pin.new(this.stream).pollWrite(cx, buf)

public fun <T : AsyncWrite, D> DebugStream<T, D>.pollFlush(cx: Context): Poll<Result<Unit, io.github.kotlinmania.rustlang.core.io.error.Error>> = Pin.new(this.stream).pollFlush(cx)

public fun <T : AsyncWrite, D> DebugStream<T, D>.pollShutdown(cx: Context): Poll<Result<Unit, io.github.kotlinmania.rustlang.core.io.error.Error>> = Pin.new(this.stream).pollShutdown(cx)

public fun <T : AsyncRead, D> DebugStream<T, D>.pollRead(cx: Context, buf: ReadBufCursor): Poll<Result<Unit, io.github.kotlinmania.rustlang.core.io.error.Error>> = Pin.new(this.stream).pollRead(cx, buf)

public open class Dropped(
    public var value: AtomicBool,
) : AutoCloseable {
    public var field0: AtomicBool
        get() = value
        set(v) {
            value = v
        }

    public open fun clone(): Dropped = Dropped(value)

    override fun close() {
        this.drop()
    }

    public open fun load(): Boolean = this.value.load(Ordering.SeqCst)

    public open fun drop() {
        this.value.store(true, Ordering.SeqCst)
    }

    public companion object {
        public fun new(): Dropped = Dropped(AtomicBool.new(false))
    }
}

public open class TestClient(
    internal var http2Only: Boolean,
) {
    public open fun http2Only(): TestClient {
        this.http2Only = true
        return this
    }

    public open fun get(uri: Uri): Result<Response<IncomingBody>, io.github.kotlinmania.hyper.error.Error> =
        this.request(
            Request
                .builder()
                .uri(uri)
                .method(Method.GET)
                .body(Empty.new())
                .unwrap(),
        )

    public open fun request(req: Request<Empty<Bytes>>): Result<Response<IncomingBody>, io.github.kotlinmania.hyper.error.Error> {
        val host = req.uri().host().expect("uri has no host")
        val port = req.uri().portU16().expect("uri has no port")
        val stream = TokioIo.new(TkTcpStream.connect(RustAllocString.from("$host:$port")).unwrap())
        return if (this.http2Only) {
            var (sender, conn) = io.github.kotlinmania.hyper.client.conn.http2.Builder.new(TokioExecutor()).handshake(stream).unwrap()
            io.github.kotlinmania.tokio.task.spawn(run {
                conn.unwrap()
            })
            sender.sendRequest(req)
        } else {
            var (sender1, conn1) = io.github.kotlinmania.hyper.client.conn.http1.Builder.new().handshake(stream).unwrap()
            io.github.kotlinmania.tokio.task.spawn(run {
                conn1.unwrap()
            })
            sender1.sendRequest(req)
        }
    }

    public companion object {
        public val TYPE_LAYOUT: StructTypeLayout<TestClient> =
            StructTypeLayout(
                StructLayout.compute(
                    name = "TestClient",
                    fields = listOf(
                        FieldSpec("http2Only", 1L, 1L),
                    ),
                    repr = ReprKind.RUST,
                ),
                { addr ->
                    TestClient(
                        (PrimitiveLayouts.BOOL).readNative(addr),
                    )
                },
                { addr, value ->
                    (PrimitiveLayouts.BOOL).writeNative(addr, value.http2Only)
                },
            )

        public fun typeLayout(): StructTypeLayout<TestClient> = TYPE_LAYOUT

        public fun new(): TestClient = TestClient(http2Only = false)
    }
}

public class ServerTests {
    @kotlin.test.Test
    public fun h2RequestBodyResetWithoutEndStream() {
        timeout(Duration.fromSecs(5uL), for (contentLength1 in listOf(null, "10", "3")) {
            val (clientIo1, serverIo1) = duplex(4096)
            var (bodyTx1, bodyRx1) = channel(1)
            val service1 =
                serviceFn({ req: Request<IncomingBody> ->
                    bodyTx1.trySend(req.intoBody()).unwrap()
                    Ready(Result.Ok<Any?, io.github.kotlinmania.hyper.error.Error>(Response.new(Empty.new())))
                })
            val server1 = spawn(Builder.new(TokioExecutor()).serveConnection(TokioIo.new(serverIo1), service1))
            var (client1, connection2) = handshake(clientIo1).unwrap()
            val connection3 = spawn(connection2)
            var request1 = Request.post("https://localhost/")
            if (contentLength1 != null) {
                val length1 = contentLength1
                request1 = request1.header("content-length", length1)
            }
            var (response1, stream1) = client1.sendRequest(request1.body(Unit).unwrap(), false).unwrap()
            stream1.sendData(Bytes.fromStatic("abc".encodeToByteArray().map { it.toUByte() }), false).unwrap()
            val body1 = bodyRx1.recv().unwrap()
            check(body1
                .frame()
                .unwrap()
                .unwrap()
                .intoData()
                .unwrap() == "abc")
            stream1.sendReset(Reason.NO_ERROR)
            val err3 =
                run {
                    val matchVal1 = body1.collect()
                    when (matchVal1) { is Result.Ok<*, *> -> {
                        error("reset ended the request body cleanly with Content-Length $contentLength1")
                    }; is Result.Err<*, *> -> {
                        val err2 = matchVal1.errValue()
                        err2
                    } }
                }
            val source1 = io.github.kotlinmania.rustlang.core.error.Error.source(err3).unwrap()
            check(source1.downcastRef<io.github.kotlinmania.h2.codec.Error>().unwrap().reason() == Reason.NO_ERROR)
            connection3.abort()
            server1.abort()
        }).expect("request body reset test timed out")
    }

    @kotlin.test.Test
    public fun getShouldIgnoreBody() {
        val server = serve()
        val req = connect(server.addr())
        // Connection: close = don't try to parse the body as a new request
        req.writeAll("GET / HTTP/1.1\r\nHost: example.domain\r\nConnection: close\r\n\r\nI shouldn't be read.\r\n".encodeToByteArray()).unwrap()
        req.read(MutableList(256) { 0u.toUByte() }).unwrap()
        check(server.body() == "".encodeToByteArray())
    }

    @kotlin.test.Test
    public fun getWithBody() {
        val server = serve()
        val req = connect(server.addr())
        req.writeAll("GET / HTTP/1.1\r\nHost: example.domain\r\nContent-Length: 19\r\n\r\nI'm a good request.\r\n".encodeToByteArray()).unwrap()
        req.read(MutableList(256) { 0u.toUByte() }).unwrap()
        // note: doesn't include trailing \r\n, cause Content-Length wasn't 21
        check(server.body() == "I'm a good request.".encodeToByteArray())
    }

    @kotlin.test.Test
    public fun getResponseCustomReasonPhrase() {
        tryInit()
        val server = serve()
        server.reply().reasonPhrase("Cool")
        val req = connect(server.addr())
        req.writeAll("GET / HTTP/1.1\r\nHost: example.domain\r\nConnection: close\r\n\r\n".encodeToByteArray()).unwrap()
        val response = RustAllocString.new()
        req.readToString(response).unwrap()
        val lines = response.lines()
        check(lines.next() == "HTTP/1.1 200 Cool")
        val lines1 = lines.skipWhile({ line -> !line.isEmpty() })
        check(lines1.next() == "")
        check(lines1.next() == null)
    }

    @kotlin.test.Test
    public fun getChunkedResponseWithKa() {
        val fooBar = "foo bar baz".encodeToByteArray()
        val fooBarChunk = "\r\nfoo bar baz\r\n0\r\n\r\n".encodeToByteArray()
        val server = serve()
        server.reply().header("transfer-encoding", "chunked").body(fooBar)
        val req = connect(server.addr())
        req.writeAll("GET / HTTP/1.1\r\nHost: example.domain\r\nConnection: keep-alive\r\n\r\n".encodeToByteArray()).expect("writing 1")
        readUntil(req, { buf: List<UByte> -> buf.endsWith(fooBarChunk) }).expect("reading 1")
        // try again!
        val quux = "zar quux".encodeToByteArray()
        server.reply().header("content-length", quux.size.toString()).body(quux)
        req.writeAll("GET /quux HTTP/1.1\r\nHost: example.domain\r\nConnection: close\r\n\r\n".encodeToByteArray()).expect("writing 2")
        readUntil(req, { buf: List<UByte> -> buf.endsWith(quux) }).expect("reading 2")
    }

    @kotlin.test.Test
    public fun postWithContentLengthBody() {
        val server = serve()
        val req = connect(server.addr())
        req.writeAll("POST / HTTP/1.1\r\nContent-Length: 5\r\n\r\nhello".encodeToByteArray()).unwrap()
        req.read(MutableList(256) { 0u.toUByte() }).unwrap()
        check(server.body() == "hello".encodeToByteArray())
    }

    @kotlin.test.Test
    public fun postWithInvalidPrefixContentLength() {
        val server = serve()
        val req = connect(server.addr())
        req.writeAll("POST / HTTP/1.1\r\nContent-Length: +5\r\n\r\nhello".encodeToByteArray()).unwrap()
        val buf = MutableList(256) { 0 }
        req.read(buf).unwrap()
        val expected = "HTTP/1.1 400 Bad Request\r\n"
        check(s(buf[0 until expected.length]) == expected)
    }

    @kotlin.test.Test
    public fun postWithChunkedBody() {
        val server = serve()
        val req = connect(server.addr())
        req.writeAll("POST / HTTP/1.1\r\nHost: example.domain\r\nTransfer-Encoding: chunked\r\n\r\n1\r\nq\r\n2\r\nwe\r\n2\r\nrt\r\n0\r\n\r\n".encodeToByteArray()).unwrap()
        req.read(MutableList(256) { 0u.toUByte() }).unwrap()
        check(server.body() == "qwert".encodeToByteArray())
    }

    @kotlin.test.Test
    public fun postWithChunkedOverflow() {
        val server = serve()
        val req = connect(server.addr())
        req.writeAll("POST / HTTP/1.1\r\nHost: example.domain\r\nTransfer-Encoding: chunked\r\n\r\nf0000000000000003\r\nabc\r\n0\r\n\r\nGET /sneaky HTTP/1.1\r\n\r\n".encodeToByteArray()).unwrap()
        req.read(MutableList(256) { 0u.toUByte() }).unwrap()
        val err =
            server
                .bodyErr()
                .source()
                .unwrap()
                .toString()
        check(err.contains("overflow")) { "error should be overflow: $err" }
    }

    @kotlin.test.Test
    public fun postWithIncompleteBody() {
        tryInit()
        val server = serve()
        val req = connect(server.addr())
        req.writeAll("POST / HTTP/1.1\r\nHost: example.domain\r\nContent-Length: 10\r\n\r\n12345".encodeToByteArray()).expect("write")
        req.shutdown(Shutdown.Write).expect("shutdown write")
        server.bodyErr()
        req.read(MutableList(256) { 0u.toUByte() }).expect("read")
    }

    @kotlin.test.Test
    public fun postWithChunkedMissingFinalDigit() {
        tryInit()
        val server = serve()
        val req = connect(server.addr())
        req.writeAll("POST / HTTP/1.1\r\nHost: example.domain\r\ntransfer-encoding: chunked\r\n\r\n1\r\nZ\r\n\r\n\r\n".encodeToByteArray()).expect("write")
        server.bodyErr()
        req.read(MutableList(256) { 0u.toUByte() }).expect("read")
    }

    @kotlin.test.Test
    public fun headResponseCanSendContentLength() {
        tryInit()
        val server = serve()
        server.reply().header("content-length", "1024")
        val req = connect(server.addr())
        req.writeAll("HEAD / HTTP/1.1\r\nHost: example.domain\r\nConnection: close\r\n\r\n".encodeToByteArray()).unwrap()
        val response = RustAllocString.new()
        req.readToString(response).unwrap()
        check(response.contains("content-length: 1024\r\n"))
        val lines = response.lines()
        check(lines.next() == "HTTP/1.1 200 OK")
        val lines1 = lines.skipWhile({ line -> !line.isEmpty() })
        check(lines1.next() == "")
        check(lines1.next() == null)
    }

    @kotlin.test.Test
    public fun headResponseDoesntSendBody() {
        tryInit()
        val fooBar = "foo bar baz".encodeToByteArray()
        val server = serve()
        server.reply().body(fooBar)
        val req = connect(server.addr())
        req.writeAll("HEAD / HTTP/1.1\r\nHost: example.domain\r\nConnection: close\r\n\r\n".encodeToByteArray()).unwrap()
        val response = RustAllocString.new()
        req.readToString(response).unwrap()
        check(response.contains("content-length: 11\r\n"))
        val lines = response.lines()
        check(lines.next() == "HTTP/1.1 200 OK")
        val lines1 = lines.skipWhile({ line -> !line.isEmpty() })
        check(lines1.next() == "")
        check(lines1.next() == null)
    }

    @kotlin.test.Test
    public fun responseDoesNotSetChunkedIfBodyNotAllowed() {
        tryInit()
        val server = serve()
        server.reply().status(StatusCode.NOT_MODIFIED).header("transfer-encoding", "chunked")
        val req = connect(server.addr())
        req.writeAll("GET / HTTP/1.1\r\nHost: example.domain\r\nConnection: close\r\n\r\n".encodeToByteArray()).unwrap()
        val response = RustAllocString.new()
        req.readToString(response).unwrap()
        check(!response.contains("transfer-encoding"))
        val lines = response.lines()
        check(lines.next() == "HTTP/1.1 304 Not Modified")
        // no body or 0\r\n\r\n
        val lines1 = lines.skipWhile({ line -> !line.isEmpty() })
        check(lines1.next() == "")
        check(lines1.next() == null)
    }

    @kotlin.test.Test
    public fun keepAlive() {
        val fooBar = "foo bar baz".encodeToByteArray()
        val server = serve()
        server.reply().header("content-length", fooBar.size.toString()).body(fooBar)
        val req = connect(server.addr())
        req.writeAll("GET / HTTP/1.1\r\nHost: example.domain\r\n\r\n".encodeToByteArray()).expect("writing 1")
        readUntil(req, { buf: List<UByte> -> buf.endsWith(fooBar) }).expect("reading 1")
        // try again!
        val quux = "zar quux".encodeToByteArray()
        server.reply().header("content-length", quux.size.toString()).body(quux)
        req.writeAll("GET /quux HTTP/1.1\r\nHost: example.domain\r\nConnection: close\r\n\r\n".encodeToByteArray()).expect("writing 2")
        readUntil(req, { buf: List<UByte> -> buf.endsWith(quux) }).expect("reading 2")
    }

    @kotlin.test.Test
    public fun http10KeepAlive() {
        val fooBar = "foo bar baz".encodeToByteArray()
        val server = serve()
        // Response version 1.1 with no keep-alive header will downgrade to 1.0 when served
        server.reply().header("content-length", fooBar.size.toString()).body(fooBar)
        val req = connect(server.addr())
        req.writeAll("GET / HTTP/1.0\r\nHost: example.domain\r\nConnection: keep-alive\r\n\r\n".encodeToByteArray()).expect("writing 1")
        // Connection: keep-alive header should be added when downgrading to a 1.0 response
        val res = readUntil(req, { buf: List<UByte> -> buf.endsWith(fooBar) }).expect("reading 1")
        val sres = s(res.asSlice())
        check(sres.contains("connection: keep-alive\r\n")) { "HTTP/1.0 response should have sent keep-alive: $sres" }
        // try again!
        val quux = "zar quux".encodeToByteArray()
        server.reply().header("content-length", quux.size.toString()).body(quux)
        req.writeAll("GET /quux HTTP/1.0\r\nHost: example.domain\r\n\r\n".encodeToByteArray()).expect("writing 2")
        readUntil(req, { buf: List<UByte> -> buf.endsWith(quux) }).expect("reading 2")
    }

    @kotlin.test.Test
    public fun http10CloseOnNoKa() {
        val fooBar = "foo bar baz".encodeToByteArray()
        val server = serve()
        // A server response with version 1.0 but no keep-alive header
        server
            .reply()
            .version(Version.HTTP_10)
            .header("content-length", fooBar.size.toString())
            .body(fooBar)
        val req = connect(server.addr())
        // The client request with version 1.0 that may have the keep-alive header
        req.writeAll("GET / HTTP/1.0\r\nHost: example.domain\r\nConnection: keep-alive\r\n\r\n".encodeToByteArray()).expect("writing 1")
        // server isn't keeping-alive, so the socket should be closed after
        // writing the response. thus, readToEnd should succeed.
        val buf = Vec.new<UByte>(PrimitiveLayouts.U8)
        req.readToEnd(buf).expect("reading 1")
        check(buf.endsWith(fooBar))
        val sbuf = s(buf.asSlice())
        check(!sbuf.contains("connection: keep-alive\r\n")) { "HTTP/1.0 response shouldn't have sent keep-alive: $sbuf" }
    }

    @kotlin.test.Test
    public fun disableKeepAlive() {
        val fooBar = "foo bar baz".encodeToByteArray()
        val server = serveOpts().keepAlive(false).serve()
        server.reply().header("content-length", fooBar.size.toString()).body(fooBar)
        val req = connect(server.addr())
        req.writeAll("GET / HTTP/1.1\r\nHost: example.domain\r\nConnection: keep-alive\r\n\r\n".encodeToByteArray()).expect("writing 1")
        // server isn't keeping-alive, so the socket should be closed after
        // writing the response. thus, readToEnd should succeed.
        val buf = Vec.new()
        req.readToEnd(buf).expect("reading 1")
        check(buf.endsWith(fooBar))
    }

    @kotlin.test.Test
    public fun headerConnectionClose() {
        val fooBar = "foo bar baz".encodeToByteArray()
        val server = serve()
        server
            .reply()
            .header("content-length", fooBar.size.toString())
            .header("connection", "close")
            .body(fooBar)
        val req = connect(server.addr())
        req.writeAll("GET / HTTP/1.1\r\nHost: example.domain\r\nConnection: keep-alive\r\n\r\n".encodeToByteArray()).expect("writing 1")
        // server isn't keeping-alive, so the socket should be closed after
        // writing the response. thus, readToEnd should succeed.
        val buf = Vec.new<UByte>(PrimitiveLayouts.U8)
        req.readToEnd(buf).expect("reading 1")
        check(buf.endsWith(fooBar))
        val sbuf = s(buf.asSlice())
        check(sbuf.contains("connection: close\r\n")) { "response should have sent close: $sbuf" }
    }

    @kotlin.test.Test
    public fun expectContinueSends100() {
        val server = serve()
        val req = connect(server.addr())
        server.reply()
        req.writeAll("POST /foo HTTP/1.1\r\nHost: example.domain\r\nExpect: 100-continue\r\nContent-Length: 5\r\nConnection: Close\r\n\r\n".encodeToByteArray()).expect("write 1")
        val msg = "HTTP/1.1 100 Continue\r\n\r\n".encodeToByteArray()
        val buf = Vec.fromElem(0, msg.size)
        req.readExact(buf).expect("read 1")
        check(buf == msg)
        val msg1 = "hello".encodeToByteArray()
        req.writeAll(msg1).expect("write 2")
        val body = RustAllocString.new()
        req.readToString(body).expect("read 2")
        val body1 = server.body()
        check(body1 == msg1)
    }

    @kotlin.test.Test
    public fun expectContinueAcceptsUpperCasedExpectation() {
        val server = serve()
        val req = connect(server.addr())
        server.reply()
        req.writeAll("POST /foo HTTP/1.1\r\nHost: example.domain\r\nExpect: 100-Continue\r\nContent-Length: 5\r\nConnection: Close\r\n\r\n".encodeToByteArray()).expect("write 1")
        val msg = "HTTP/1.1 100 Continue\r\n\r\n".encodeToByteArray()
        val buf = Vec.fromElem(0, msg.size)
        req.readExact(buf).expect("read 1")
        check(buf == msg)
        val msg1 = "hello".encodeToByteArray()
        req.writeAll(msg1).expect("write 2")
        val body = RustAllocString.new()
        req.readToString(body).expect("read 2")
        val body1 = server.body()
        check(body1 == msg1)
    }

    @kotlin.test.Test
    public fun expectContinueButHttp10IsIgnored() {
        val server = serve()
        val req = connect(server.addr())
        server.reply()
        req.writeAll("POST /foo HTTP/1.0\r\nHost: example.domain\r\nExpect: 100-Continue\r\nContent-Length: 5\r\nConnection: Close\r\n\r\n".encodeToByteArray()).expect("write 1")
        val msg = "hello".encodeToByteArray()
        req.writeAll(msg).expect("write 2")
        val sLine = "HTTP/1.0 200 OK\r\n".encodeToByteArray()
        val buf = Vec.fromElem(0, sLine.size)
        req.readExact(buf).expect("read 1")
        check(buf == sLine)
        val body = RustAllocString.new()
        req.readToString(body).expect("read 2")
        val body1 = server.body()
        check(body1 == msg)
    }

    @kotlin.test.Test
    public fun expectContinueButNoBodyIsIgnored() {
        val server = serve()
        val req = connect(server.addr())
        server.reply()
        // no content-length or transfer-encoding means no body!
        req.writeAll("POST /foo HTTP/1.1\r\nHost: example.domain\r\nExpect: 100-continue\r\nConnection: Close\r\n\r\n".encodeToByteArray()).expect("write")
        val expected = "HTTP/1.1 200 OK\r\n"
        val resp = RustAllocString.new()
        req.readToString(resp).expect("read")
        check(resp[0 until expected.length] == expected)
    }

    @kotlin.test.Test
    public fun expectContinueWaitsForBodyPoll() {
        val (listener, addr) = setupTcpListener()
        val child =
            io.github.kotlinmania.rustlang.std.thread.functions.spawn({
                var tcp = connect(addr)
                tcp.writeAll("POST /foo HTTP/1.1\r\nHost: example.domain\r\nExpect: 100-continue\r\nContent-Length: 100\r\nConnection: Close\r\n\r\n".encodeToByteArray()).expect("write")
                val expected = "HTTP/1.1 400 Bad Request\r\n"
                var resp = RustAllocString.new()
                tcp.readToString(resp).expect("read")
                check(resp[0 until expected.length] == expected)
            })
        val (socket, _) = listener.accept().expect("accept")
        val socket1 = TokioIo.new(socket)
        Builder.new().serveConnection(socket1, serviceFn({ req ->
            check(req.headers()["expect"] == "100-continue")
            // But! We're never going to poll the body!
            drop(req)
            TokioTimer().sleep(Duration.fromMillis(50uL)).map({
                Response.builder().status(StatusCode.BAD_REQUEST).body(Empty.new())
            })
        })).expect("serve_connection")
        child.join().expect("client thread")
    }

    @kotlin.test.Test
    public fun pipelineDisabled() {
        val server = serve()
        val req = connect(server.addr())
        server.reply().header("content-length", "12").body("Hello World!")
        server.reply().header("content-length", "12").body("Hello World!")
        req.writeAll("GET / HTTP/1.1\r\nHost: example.domain\r\n\r\nGET / HTTP/1.1\r\nHost: example.domain\r\n\r\n".encodeToByteArray()).expect("write 1")
        val buf = Vec.fromElem(0, 4096)
        val n = req.read(buf.asMutSlice()).expect("read 1")
        check(n != 0)
        // Woah there. What?
        //
        // This test is wishy-washy because of race conditions in access of the
        // socket. The test is still useful, since it allows for the responses
        // to be received in 2 reads. But it might sometimes come in 1 read.
        //
        // Note: add in a delay to the `ServeReply` interface, to allow this
        // delay to prevent the 2 writes from happening before this test thread
        // can read from the socket.
        when (val matchVal = req.read(buf.asMutSlice())) {
            is Result.Ok -> {
                val n1 = matchVal.okValue()
                // won't be 0, because we didn't say to close, and so socket
                // will be open until `server` drops
                check(n1 != 0)
            }
            else -> {}
        }
    }

    @kotlin.test.Test
    public fun pipelineEnabled() {
        val server = serveOpts().pipeline(true).serve()
        val req = connect(server.addr())
        server.reply().header("content-length", "12").body("Hello World\n")
        server.reply().header("content-length", "12").body("Hello World\n")
        req.writeAll("GET / HTTP/1.1\r\nHost: example.domain\r\n\r\nGET / HTTP/1.1\r\nHost: example.domain\r\nConnection: close\r\n\r\n".encodeToByteArray()).expect("write 1")
        val buf = Vec.fromElem(0, 4096)
        val n = req.read(buf.asMutSlice()).expect("read 1")
        check(n != 0)
        run {
            val lines = buf.split({ b -> b == 10u.toUByte() })
            check(s(lines.next()!!) == "HTTP/1.1 200 OK\r")
            check(s(lines.next()!!) == "content-length: 12\r")
            lines.next()!!
            // Date
            check(s(lines.next()!!) == "\r")
            check(s(lines.next()!!) == "Hello World")
            check(s(lines.next()!!) == "HTTP/1.1 200 OK\r")
            check(s(lines.next()!!) == "content-length: 12\r")
            // close because the last request said to close
            check(s(lines.next()!!) == "connection: close\r")
            lines.next()!!
            // Date
            check(s(lines.next()!!) == "\r")
            check(s(lines.next()!!) == "Hello World")
        }
        // with pipeline enabled, both responses should have been in the first read
        // so a second read should be EOF
        val n1 = req.read(buf.asMutSlice()).expect("read 2")
        check(n1 == 0)
    }

    @kotlin.test.Test
    public fun http10RequestReceivesHttp10Response() {
        val server = serve()
        val req = connect(server.addr())
        req.writeAll("GET / HTTP/1.0\r\n\r\n".encodeToByteArray()).unwrap()
        val expected = "HTTP/1.0 200 OK\r\ncontent-length: 0\r\n"
        val buf = MutableList(256) { 0 }
        val n = req.read(buf).unwrap()
        check(n >= expected.length) { "read: $n >= ${expected.length}" }
        check(s(buf[0 until expected.length]) == expected)
    }

    @kotlin.test.Test
    public fun http11UriTooLong() {
        val server = serve()
        val longPath = "a".repeat(65534)
        val requestLine = RustAllocString.from("GET /$longPath HTTP/1.1\r\n\r\n")
        val req = connect(server.addr())
        req.writeAll(requestLine.asBytes()).unwrap()
        val expected = "HTTP/1.1 414 URI Too Long\r\nconnection: close\r\ncontent-length: 0\r\n"
        val buf = MutableList(256) { 0 }
        val n = req.read(buf).unwrap()
        check(n >= expected.length) { "read: $n >= ${expected.length}" }
        check(s(buf[0 until expected.length]) == expected)
    }

    @kotlin.test.Test
    public fun disableKeepAliveMidRequest() {
        val (clientIo, serverIo, _) = setupDuplexTestServer()
        val (tx1, rx1) = io.github.kotlinmania.futureschannel.oneshot.channel()
        val (tx2, rx2) = io.github.kotlinmania.futureschannel.oneshot.channel()
        val clientTask =
            spawn(run {
                val clientIo1 = clientIo
                // Send partial request
                clientIo1.writeAll("GET / HTTP/1.1\r\n".encodeToByteArray()).unwrap()
                // Signal server that partial request sent
                tx1.send(Unit).unwrap()
                // Wait for server to be ready for rest of request
                rx2.unwrap()
                // Send rest of request
                clientIo1.writeAll("Host: localhost\r\n\r\n".encodeToByteArray()).unwrap()
                // Read response
                val buf = Vec.new<UByte>(PrimitiveLayouts.U8)
                clientIo1.readToEnd(buf).unwrap()
                check(buf.startsWith("HTTP/1.1 200 OK\r\n".encodeToByteArray())) { "should receive OK response, but buf: $buf" }
                val sbuf = s(buf.asSlice())
                check(sbuf.contains("connection: close\r\n")) { "response should have sent close: $sbuf" }
            })
        val serverIo1 = TokioIo.new(serverIo)
        val srv = Builder.new().serveConnection(serverIo1, HelloWorld())
        trySelect(srv, rx1).then({ r -> when {
            r is Result.Ok && r.okValue() is Either.Left -> error("expected rx first")
            r is Result.Ok && r.okValue() is Either.Right -> {
                val okValueVal1 = r.okValue()
                var conn = (okValueVal1 as Either.Right).value.second
                Pin.new(conn).gracefulShutdown()
                tx2.send(Unit).unwrap()
                conn
            }
            r is Result.Err && r.errValue() is Either.Left -> {
                val errValueVal = r.errValue()
                val e = (errValueVal as Either.Left).value.first
                error("unexpected error $e")
            }
            r is Result.Err && r.errValue() is Either.Right -> {
                val errValueVal1 = r.errValue()
                val e1 = (errValueVal1 as Either.Right).value.first
                error("unexpected error $e1")
            }
            else -> error("unreachable")
        } })
            .unwrap()
        clientTask.unwrap()
    }

    @kotlin.test.Test
    public fun disableKeepAlivePostRequest() {
        val (listener, addr) = setupTcpListener()
        val (tx1, rx1) = io.github.kotlinmania.futureschannel.oneshot.channel()
        val child =
            io.github.kotlinmania.rustlang.std.thread.functions.spawn({
                var req = connect(addr)
                req.writeAll("GET / HTTP/1.1\r\nHost: localhost\r\n\r\n".encodeToByteArray()).unwrap()
                readUntil(req, { buf: List<UByte> -> buf.endsWith(HELLO.encodeToByteArray().map { it.toUByte() }) }).expect("reading 1")
                // Connection should get closed *after* tx is sent on
                tx1.send(Unit).unwrap()
                val nread = req.read((MutableList(1024) { 0u.toUByte() }).toMutableList()).expect("keep-alive reading")
                check(nread == 0)
            })
        val dropped = Dropped.new()
        val dropped2 = dropped.clone()
        val (socket, _) = listener.accept().unwrap()
        val transport = DebugStream(stream = TokioIo.new(socket), debug = dropped2)
        val server = Builder.new().serveConnection(transport, HelloWorld())
        val fut =
            trySelect(server, rx1).then({ r -> when {
                r is Result.Ok && r.okValue() is Either.Left -> error("expected rx first")
                r is Result.Ok && r.okValue() is Either.Right -> {
                    val okValueVal1 = r.okValue()
                    var conn = (okValueVal1 as Either.Right).value.second
                    Pin.new(conn).gracefulShutdown()
                    conn
                }
                r is Result.Err && r.errValue() is Either.Left -> {
                    val errValueVal = r.errValue()
                    val e = (errValueVal as Either.Left).value.first
                    error("unexpected error $e")
                }
                r is Result.Err && r.errValue() is Either.Right -> {
                    val errValueVal1 = r.errValue()
                    val e1 = (errValueVal1 as Either.Right).value.first
                    error("unexpected error $e1")
                }
                else -> error("unreachable")
            } })
        check(!dropped.load())
        fut.unwrap()
        check(dropped.load())
        child.join().unwrap()
    }

    @kotlin.test.Test
    public fun http1GracefulShutdownAfterUpgrade() {
        val (listener, addr) = setupTcpListener()
        val (read101Tx, read101Rx) = io.github.kotlinmania.futureschannel.oneshot.channel()
        io.github.kotlinmania.rustlang.std.thread.functions.spawn({
            var tcp = connect(addr)
            tcp.writeAll("GET / HTTP/1.1\r\nUpgrade: foobar\r\nConnection: upgrade\r\n\r\neagerly optimistic".encodeToByteArray()).expect("write 1")
            val buf = MutableList(256) { 0u.toUByte() }
            tcp.read(buf).expect("read 1")
            val response = s(buf)
            check(response.startsWith("HTTP/1.1 101 Switching Protocols\r\n"))
            check(!hasHeader(response, "content-length"))
            read101Tx.send(Unit)
        })
        val (upgradesTx, upgradesRx) = io.github.kotlinmania.rustlang.std.sync.mpsc.channel()
        val svc =
            serviceFn({ req: Request<IncomingBody> ->
                val onUpgrade = on(req)
                upgradesTx.send(onUpgrade)
                ok<io.github.kotlinmania.hyper.error.Error>(Response
                    .builder()
                    .status(101)
                    .header("upgrade", "foobar")
                    .body(Empty.new())
                    .unwrap())
            })
        val (socket, _) = listener.accept().unwrap()
        val socket1 = TokioIo.new(socket)
        val conn = Builder.new().serveConnection(socket1, svc).withUpgrades()
        (conn).unwrap()
        val onUpgrade = upgradesRx.recv().unwrap()
        // wait so that we don't write until other side saw 101 response
        read101Rx.unwrap()
        val upgraded = onUpgrade.expect("on_upgrade")
        val parts = upgraded.downcast<TokioIo<TkTcpStream>>().unwrap()
        check(parts.readBuf == "eagerly optimistic")
        pin(conn)
        // graceful shutdown doesn't cause issues or panic. It should be ignored after upgrade
        conn.asMut().gracefulShutdown()
    }

    @kotlin.test.Test
    public fun emptyParseEofDoesNotReturnError() {
        val (listener, addr) = setupTcpListener()
        io.github.kotlinmania.rustlang.std.thread.functions.spawn({
            connect(addr)
        })
        val (socket, _) = listener.accept().unwrap()
        val socket1 = TokioIo.new(socket)
        Builder.new().serveConnection(socket1, HelloWorld()).expect("empty parse eof is ok")
    }

    @kotlin.test.Test
    public fun nonemptyParseEofReturnsError() {
        val (listener, addr) = setupTcpListener()
        io.github.kotlinmania.rustlang.std.thread.functions.spawn({
            var tcp = connect(addr)
            tcp.writeAll("GET / HTTP/1.1".encodeToByteArray()).unwrap()
        })
        val (socket, _) = listener.accept().unwrap()
        val socket1 = TokioIo.new(socket)
        Builder.new().serveConnection(socket1, HelloWorld()).expectErr("partial parse eof is error")
    }

    @kotlin.test.Test
    public fun http1AllowHalfClose() {
        val (listener, addr) = setupTcpListener()
        val t1 =
            io.github.kotlinmania.rustlang.std.thread.functions.spawn({
                var tcp = connect(addr)
                tcp.writeAll("GET / HTTP/1.1\r\n\r\n".encodeToByteArray()).unwrap()
                tcp.shutdown(Shutdown.Write).expect("SHDN_WR")
                val buf = MutableList(256) { 0 }
                tcp.read(buf).unwrap()
                val expected = "HTTP/1.1 200 OK\r\n"
                check(s(buf[0 until expected.length]) == expected)
            })
        val (socket, _) = listener.accept().unwrap()
        val socket1 = TokioIo.new(socket)
        Builder
            .new().halfClose(true).serveConnection(socket1, serviceFn({
                TokioTimer().sleep(Duration.fromMillis(500uL)).map({ Result.Ok<Any?, io.github.kotlinmania.hyper.error.Error>(Response.new(Empty.new())) })
            }))
            .unwrap()
        t1.join().expect("client thread")
    }

    @kotlin.test.Test
    public fun disconnectAfterReadingRequestBeforeResponding() {
        val (listener, addr) = setupTcpListener()
        io.github.kotlinmania.rustlang.std.thread.functions.spawn({
            var tcp = connect(addr)
            tcp.writeAll("GET / HTTP/1.1\r\n\r\n".encodeToByteArray()).unwrap()
        })
        val (socket, _) = listener.accept().unwrap()
        val socket1 = TokioIo.new(socket)
        Builder.new().halfClose(false).serveConnection(socket1, serviceFn({
            TokioTimer().sleep(Duration.fromSecs(2uL)).map({
                error("response future should have been dropped")
            })
        })).expectErr("socket disconnected")
    }

    @kotlin.test.Test
    public fun returning1xxResponseIsError() {
        val (listener, addr) = setupTcpListener()
        io.github.kotlinmania.rustlang.std.thread.functions.spawn({
            var tcp = connect(addr)
            tcp.writeAll("GET / HTTP/1.1\r\n\r\n".encodeToByteArray()).unwrap()
            val buf = MutableList(256) { 0 }
            tcp.read(buf).unwrap()
            val expected = "HTTP/1.1 500 "
            check(s(buf[0 until expected.length]) == expected)
        })
        val (socket, _) = listener.accept().unwrap()
        val socket1 = TokioIo.new(socket)
        Builder.new().serveConnection(socket1, serviceFn({ Result.Ok<Any?, io.github.kotlinmania.hyper.error.Error>(Response
            .builder()
            .status(StatusCode.CONTINUE)
            .body(Empty.new())
            .unwrap()) })).expectErr("1xx status code should error")
    }

    @kotlin.test.Test
    public fun headerNameTooLong() {
        val server = serve()
        val req = connect(server.addr())
        val write = Vec.withCapacity((1024 * 66).toInt())
        write.extendFromSlice("GET / HTTP/1.1\r\n".encodeToByteArray())
        write.extendFromSlice(Vec.fromElem(120u.toUByte(), (1024 * 64).toInt(), PrimitiveLayouts.U8).asSlice())
        write.extendFromSlice(": foo\r\n\r\n".encodeToByteArray())
        req.writeAll(write).unwrap()
        val buf = MutableList(1024) { 0 }
        val n = req.read(buf).unwrap()
        check(s(buf[0 until n]).startsWith("HTTP/1.1 431 Request Header Fields Too Large\r\n"))
    }

    @kotlin.test.Test
    public fun headerReadTimeoutSlowWrites() {
        val (listener, addr) = setupTcpListener()
        io.github.kotlinmania.rustlang.std.thread.functions.spawn({
            var tcp = connect(addr)
            tcp.writeAll("GET / HTTP/1.1\r\n".encodeToByteArray()).expect("write 1")
            sleep(Duration.fromSecs(3uL))
            tcp.writeAll("Something: 1\r\n".encodeToByteArray()).expect("write 2")
            sleep(Duration.fromSecs(6uL))
            tcp.writeAll("Works: 0\r\n\r\n".encodeToByteArray()).expectErr("write 3")
        })
        val (socket, _) = listener.accept().unwrap()
        val socket1 = TokioIo.new(socket)
        val conn =
            Builder
                .new()
                .timer(TokioTimer())
                .headerReadTimeout(Duration.fromSecs(5uL)).serveConnection(socket1, serviceFn({
                val res =
                    Response
                        .builder()
                        .status(200)
                        .body(Empty.new())
                        .unwrap()
                Ready(Result.Ok<Any?, io.github.kotlinmania.hyper.error.Error>(res))
            }))
        conn.withoutShutdown().expectErr("header timeout")
    }

    @kotlin.test.Test
    public fun headerReadTimeoutStartsImmediately() {
        val (listener, addr) = setupTcpListener()
        io.github.kotlinmania.rustlang.std.thread.functions.spawn({
            var tcp = connect(addr)
            sleep(Duration.fromSecs(3uL))
            var buf = UByteArray(256) { 0u.toUByte() }
            val n = tcp.read(buf.toMutableList()).expect("read 1")
            check(n == 0)
        })
        val (socket, _) = listener.accept().unwrap()
        val socket1 = TokioIo.new(socket)
        val conn =
            Builder
                .new()
                .timer(TokioTimer())
                .headerReadTimeout(Duration.fromSecs(2uL))
                .serveConnection(socket1, unreachableService())
        check(conn.unwrapErr().isTimeout())
    }

    @kotlin.test.Test
    public fun headerReadTimeoutSlowWritesMultipleRequests() {
        val (listener, addr) = setupTcpListener()
        io.github.kotlinmania.rustlang.std.thread.functions.spawn({
            var tcp = connect(addr)
            tcp.writeAll("GET / HTTP/1.1\r\n".encodeToByteArray()).expect("write 1")
            sleep(Duration.fromSecs(3uL))
            tcp.writeAll("Something: 1\r\n\r\n".encodeToByteArray()).expect("write 2")
            sleep(Duration.fromSecs(3uL))
            tcp.writeAll("GET / HTTP/1.1\r\n".encodeToByteArray()).expect("write 3")
            sleep(Duration.fromSecs(3uL))
            tcp.writeAll("Something: 1\r\n\r\n".encodeToByteArray()).expect("write 4")
            sleep(Duration.fromSecs(6uL))
            tcp.writeAll("GET / HTTP/1.1\r\nSomething: 1\r\n".encodeToByteArray()).expect("write 5")
            sleep(Duration.fromSecs(6uL))
            tcp.writeAll("Works: 0\r\n\r\n\n        ".encodeToByteArray()).expectErr("write 6")
        })
        val (socket, _) = listener.accept().unwrap()
        val socket1 = TokioIo.new(socket)
        val conn =
            Builder
                .new()
                .timer(TokioTimer())
                .headerReadTimeout(Duration.fromSecs(5uL)).serveConnection(socket1, serviceFn({
                val res =
                    Response
                        .builder()
                        .status(200)
                        .body(Empty.new())
                        .unwrap()
                Ready(Result.Ok<Any?, io.github.kotlinmania.hyper.error.Error>(res))
            }))
        check(conn.withoutShutdown().unwrapErr().isTimeout())
    }

    @kotlin.test.Test
    public fun headerReadTimeoutAsIdleTimeout() {
        val (listener, addr) = setupTcpListener()
        io.github.kotlinmania.rustlang.std.thread.functions.spawn({
            var tcp = connect(addr)
            tcp.writeAll("GET / HTTP/1.1\r\n\r\n".encodeToByteArray()).expect("request 1")
            sleep(Duration.fromSecs(6uL))
            tcp.writeAll("GET / HTTP/1.1\r\n\r\n".encodeToByteArray()).expectErr("request 2")
        })
        val (socket, _) = listener.accept().unwrap()
        val socket1 = TokioIo.new(socket)
        val conn =
            Builder
                .new()
                .timer(TokioTimer())
                .headerReadTimeout(Duration.fromSecs(3uL)).serveConnection(socket1, serviceFn({
                val res =
                    Response
                        .builder()
                        .status(200)
                        .body(Empty.new())
                        .unwrap()
                Ready(Result.Ok<Any?, io.github.kotlinmania.hyper.error.Error>(res))
            }))
        check(conn.withoutShutdown().unwrapErr().isTimeout())
    }

    @kotlin.test.Test
    public fun headerReadTimeoutReusesTimer() {
        HeaderReadTimeoutReusesTimerScope.run()
    }

    @kotlin.test.Test
    public fun upgrades() {
        val (listener, addr) = setupTcpListener()
        val (tx, rx) = io.github.kotlinmania.futureschannel.oneshot.channel()
        io.github.kotlinmania.rustlang.std.thread.functions.spawn({
            var tcp = connect(addr)
            tcp.writeAll("GET / HTTP/1.1\r\nUpgrade: foobar\r\nConnection: upgrade\r\n\r\neagerly optimistic".encodeToByteArray()).expect("write 1")
            val buf = MutableList(256) { 0 }
            tcp.read(buf).expect("read 1")
            val expected = "HTTP/1.1 101 Switching Protocols\r\n"
            check(s(buf[0 until expected.length]) == expected)
            tx.send(Unit)
            val n = tcp.read(buf).expect("read 2")
            check(s(buf[0 until n]) == "foo=bar")
            tcp.writeAll("bar=foo".encodeToByteArray()).expect("write 2")
        })
        val (socket, _) = listener.accept().unwrap()
        val socket1 = TokioIo.new(socket)
        val conn =
            Builder.new().serveConnection(socket1, serviceFn({
                val res =
                    Response
                        .builder()
                        .status(101)
                        .header("upgrade", "foobar")
                        .body(Empty.new())
                        .unwrap()
                Ready(Result.Ok<Any?, io.github.kotlinmania.hyper.error.Error>(res))
            }))
        val parts = conn.withoutShutdown().unwrap()
        check(parts.readBuf == "eagerly optimistic")
        // wait so that we don't write until other side saw 101 response
        rx.unwrap()
        val io = parts.io.inner()
        io.writeAll("foo=bar".encodeToByteArray()).unwrap()
        val vec = Vec.new()
        io.readToEnd(vec).unwrap()
        check(vec == "bar=foo".encodeToByteArray())
    }

    @kotlin.test.Test
    public fun httpConnect() {
        val (listener, addr) = setupTcpListener()
        val (tx, rx) = io.github.kotlinmania.futureschannel.oneshot.channel()
        io.github.kotlinmania.rustlang.std.thread.functions.spawn({
            var tcp = connect(addr)
            tcp.writeAll("CONNECT localhost:80 HTTP/1.1\r\n\r\neagerly optimistic".encodeToByteArray()).expect("write 1")
            val buf = MutableList(256) { 0 }
            tcp.read(buf).expect("read 1")
            val expected = "HTTP/1.1 200 OK\r\n"
            check(s(buf[0 until expected.length]) == expected)
            tx.send(Unit)
            val n = tcp.read(buf).expect("read 2")
            check(s(buf[0 until n]) == "foo=bar")
            tcp.writeAll("bar=foo".encodeToByteArray()).expect("write 2")
        })
        val (socket, _) = listener.accept().unwrap()
        val socket1 = TokioIo.new(socket)
        val conn =
            Builder.new().serveConnection(socket1, serviceFn({
                val res =
                    Response
                        .builder()
                        .status(200)
                        .body(Empty.new())
                        .unwrap()
                Ready(Result.Ok<Any?, io.github.kotlinmania.hyper.error.Error>(res))
            }))
        val parts = conn.withoutShutdown().unwrap()
        check(parts.readBuf == "eagerly optimistic")
        // wait so that we don't write until other side saw 101 response
        rx.unwrap()
        val io = parts.io.inner()
        io.writeAll("foo=bar".encodeToByteArray()).unwrap()
        val vec = Vec.new()
        io.readToEnd(vec).unwrap()
        check(vec == "bar=foo".encodeToByteArray())
    }

    @kotlin.test.Test
    public fun upgradesNew() {
        val (listener, addr) = setupTcpListener()
        val (read101Tx, read101Rx) = io.github.kotlinmania.futureschannel.oneshot.channel()
        io.github.kotlinmania.rustlang.std.thread.functions.spawn({
            var tcp = connect(addr)
            tcp.writeAll("GET / HTTP/1.1\r\nUpgrade: foobar\r\nConnection: close, Upgrade\r\n\r\neagerly optimistic".encodeToByteArray()).expect("write 1")
            val buf = MutableList(256) { 0 }
            val response = readUntil(tcp, { buf1: List<UByte> -> buf1.endsWith("\r\n\r\n".encodeToByteArray().map { it.toUByte() }) }).expect("read 1")
            val response1 = s(response.asSlice())
            check(response1.startsWith("HTTP/1.1 101 Switching Protocols\r\n"))
            check(!hasHeader(response1, "content-length"))
            check(response1.contains("\r\nconnection: upgrade\r\n")) { "$response1" }
            check(!response1.contains("close")) { "$response1" }
            read101Tx.send(Unit)
            val n = tcp.read(buf).expect("read 2")
            check(s(buf[0 until n]) == "foo=bar")
            tcp.writeAll("bar=foo".encodeToByteArray()).expect("write 2")
        })
        val (upgradesTx, upgradesRx) = io.github.kotlinmania.rustlang.std.sync.mpsc.channel()
        val svc =
            serviceFn({ req: Request<IncomingBody> ->
                val onUpgrade = on(req)
                upgradesTx.send(onUpgrade)
                ok<io.github.kotlinmania.hyper.error.Error>(Response
                    .builder()
                    .status(101)
                    .header("upgrade", "foobar")
                    .header("connection", "upgrade")
                    .body(Empty.new())
                    .unwrap())
            })
        val (socket, _) = listener.accept().unwrap()
        val socket1 = TokioIo.new(socket)
        Builder.new().serveConnection(socket1, svc).withUpgrades().unwrap()
        val onUpgrade = upgradesRx.recv().unwrap()
        // wait so that we don't write until other side saw 101 response
        read101Rx.unwrap()
        val upgraded = onUpgrade.expect("on_upgrade")
        val parts = upgraded.downcast<TokioIo<TkTcpStream>>().unwrap()
        check(parts.readBuf == "eagerly optimistic")
        val io = parts.io.inner()
        io.writeAll("foo=bar".encodeToByteArray()).unwrap()
        val vec = Vec.new()
        io.readToEnd(vec).unwrap()
        check(s(vec) == "bar=foo")
    }

    @kotlin.test.Test
    public fun upgradesIgnored() {
        val (listener, addr) = setupTcpListener()
        spawn(run {
            val svc =
                serviceFn({ req: Request<IncomingBody> ->
                    check(req.headers()["upgrade"] == "yolo")
                    ok<io.github.kotlinmania.hyper.error.Error>(Response.new(Empty.new()))
                })
            while (true) {
                val (socket, _) = listener.accept().unwrap()
                val socket1 = TokioIo.new(socket)
                io.github.kotlinmania.tokio.task.spawn(run {
                    Builder.new().serveConnection(socket1, svc).withUpgrades().expect("server task")
                })
            }
        })
        val client = TestClient.new()
        val url = RustAllocString.from("http://$addr/")
        val makeReq =
            {
                Request
                    .builder()
                    .uri(url.asStr())
                    .header("upgrade", "yolo")
                    .header("connection", "upgrade")
                    .body(Empty.new())
                    .expect("make_req")
            }
        val res1 = client.request(makeReq()).expect("req 1")
        check(res1.status() == 200)
        drop(res1)
        val res2 = client.request(makeReq()).expect("req 2")
        check(res2.status() == 200)
    }

    @kotlin.test.Test
    public fun rejectedUpgradesAreCanceled() {
        for ((request, status, statusLine) in listOf(Triple("GET / HTTP/1.1\r\nHost: localhost\r\nConnection: upgrade\r\nUpgrade: foobar\r\n\r\n", StatusCode.UNAUTHORIZED, "HTTP/1.1 401 Unauthorized\r\n"), Triple("CONNECT localhost:80 HTTP/1.1\r\nHost: localhost:80\r\n\r\n", StatusCode.PROXY_AUTHENTICATION_REQUIRED, "HTTP/1.1 407 Proxy Authentication Required\r\n"))) {
            var (client, server) = duplex(1024)
            var (upgradeTx, upgradeRx) = unboundedChannel()
            val service =
                serviceFn({ req: Request<IncomingBody> ->
                    upgradeTx.send(on(req)).unwrap()
                    var response = Response.new(Empty.new())
                    response.statusMut() = status
                    ok<io.github.kotlinmania.hyper.error.Error>(response)
                })
            val connection = spawn(Builder.new().serveConnection(TokioIo.new(server), service).withUpgrades())
            timeout(Duration.fromSecs(5uL), run {
                client.writeAll(request.encodeToByteArray().map { it.toUByte() }).unwrap()
                val response1 = Vec.fromElem(0, statusLine.length)
                client.readExact(response1).unwrap()
                check(response1.asSlice() == statusLine.encodeToByteArray().map { it.toUByte() })
                val upgrade1 = upgradeRx.recv().unwrap()
                check(upgrade1.unwrapErr().isCanceled())
            }).expect("upgrade should be canceled while the client is still connected")
            drop(client)
            connection.unwrap().unwrap()
        }
    }

    @kotlin.test.Test
    public fun httpConnectNew() {
        val (listener, addr) = setupTcpListener()
        val (read200Tx, read200Rx) = io.github.kotlinmania.futureschannel.oneshot.channel()
        io.github.kotlinmania.rustlang.std.thread.functions.spawn({
            var tcp = connect(addr)
            tcp.writeAll("CONNECT localhost HTTP/1.1\r\n\r\neagerly optimistic".encodeToByteArray()).expect("write 1")
            val buf = MutableList(256) { 0 }
            tcp.read(buf).expect("read 1")
            val expected = "HTTP/1.1 200 OK\r\n"
            check(s(buf[0 until expected.length]) == expected)
            read200Tx.send(Unit)
            val n = tcp.read(buf).expect("read 2")
            check(s(buf[0 until n]) == "foo=bar")
            tcp.writeAll("bar=foo".encodeToByteArray()).expect("write 2")
        })
        val (upgradesTx, upgradesRx) = io.github.kotlinmania.rustlang.std.sync.mpsc.channel()
        val svc =
            serviceFn({ req: Request<IncomingBody> ->
                val onUpgrade = on(req)
                upgradesTx.send(onUpgrade)
                ok<io.github.kotlinmania.hyper.error.Error>(Response
                    .builder()
                    .status(200)
                    .body(Empty.new())
                    .unwrap())
            })
        val (socket, _) = listener.accept().unwrap()
        val socket1 = TokioIo.new(socket)
        Builder.new().serveConnection(socket1, svc).withUpgrades().unwrap()
        val onUpgrade = upgradesRx.recv().unwrap()
        // wait so that we don't write until other side saw 200
        read200Rx.unwrap()
        val upgraded = onUpgrade.expect("on_upgrade")
        val parts = upgraded.downcast<TokioIo<TkTcpStream>>().unwrap()
        check(parts.readBuf == "eagerly optimistic")
        val io = parts.io.inner()
        io.writeAll("foo=bar".encodeToByteArray()).unwrap()
        val vec = Vec.new()
        io.readToEnd(vec).unwrap()
        check(s(vec) == "bar=foo")
    }

    @kotlin.test.Test
    public fun h2Connect() {
        fun connectAndRecvBread(h2: SendRequest<Bytes>): Pair<RecvStream, SendStream<Bytes>> {
            val request = Request.connect("localhost").body(Unit).unwrap()
            val (response, sendStream) = h2.sendRequest(request, false).unwrap()
            val response1 = response.unwrap()
            check(response1.status() == StatusCode.OK)
            val body = response1.intoBody()
            val bytes = body.data().unwrap().unwrap()
            check(bytes == "Bread?".encodeToByteArray())
            body.flowControl().releaseCapacity(bytes.len())
            return Pair(body, sendStream)
        }
        val (listener, addr) = setupTcpListener()
        val conn = connectAsync(addr)
        val (h2, connection) = handshake(conn).unwrap()
        spawn(run {
            connection.unwrap()
        })
        val h21 = h2.ready().unwrap()
        spawn(run {
            var (recvStream, sendStream) = connectAndRecvBread(h21)
            sendStream.sendData("Baguette!", true).unwrap()
            check(recvStream.data().unwrap().unwrap().isEmpty())
        })
        val svc =
            serviceFn({ req: Request<IncomingBody> ->
                val onUpgrade = on(req)
                spawn(run {
                    val upgraded = TokioIo.new(onUpgrade.expect("on_upgrade"))
                    upgraded.writeAll("Bread?".encodeToByteArray()).unwrap()
                    val vec = Vec.new()
                    upgraded.readToEnd(vec).unwrap()
                    check(s(vec) == "Baguette!")
                    upgraded.shutdown().unwrap()
                })
                ok<io.github.kotlinmania.hyper.error.Error>(Response
                    .builder()
                    .status(200)
                    .body(Empty.new())
                    .unwrap())
            })
        val (socket, _) = listener.accept().unwrap()
        val socket1 = TokioIo.new(socket)
        Builder.new(TokioExecutor()).serveConnection(socket1, svc).unwrap()
    }

    @kotlin.test.Test
    public fun h2ConnectWithContentLengthOnlyResetsStream() {
        timeout(Duration.fromSecs(5uL), run {
            val (clientIo1, serverIo1) = duplex(4096)
            val (startedTx1, startedRx1) = io.github.kotlinmania.futureschannel.oneshot.channel()
            val (releaseTx1, releaseRx1) = io.github.kotlinmania.futureschannel.oneshot.channel()
            val pending1 = Mutex.new(Pair(startedTx1, releaseRx1))
            val svc1 =
                serviceFn({ req: Request<IncomingBody> ->
                    check(req.method() == Method.GET)
                    val pending2 =
                        if (req.uri().path() == "/pending") {
                            pending1.lock().unwrap().take()
                        } else {
                            null
                        }
                    run {
                        if (pending2 != null) {
                            val startedTx2 = pending2.first
                            val releaseRx2 = pending2.second
                            startedTx2.send(Unit).unwrap()
                            releaseRx2.unwrap()
                        }
                        Result.Ok<Any?, io.github.kotlinmania.hyper.error.Error>(Response.new(Full.new(Bytes.fromStatic("hello".encodeToByteArray().map { it.toUByte() }))))
                    }
                })
            val server1 = spawn(Builder.new(TokioExecutor()).serveConnection(TokioIo.new(serverIo1), svc1))
            var (client2, connection2) = handshake(clientIo1).unwrap()
            val connection3 = spawn(connection2)
            val request3 = Request.get("https://localhost/pending").body(Unit).unwrap()
            val (pendingResponse1, _) = client2.sendRequest(request3, true).unwrap()
            startedRx1.unwrap()
            val request4 =
                Request
                    .connect("localhost:443")
                    .header("content-length", "1")
                    .body(Unit)
                    .unwrap()
            val (response4, requestBody1) = client2.sendRequest(request4, false).unwrap()
            val err1 = response4.expectErr("CONNECT should be reset")
            check(err1.reason() == Reason.INTERNAL_ERROR)
            drop(requestBody1)
            releaseTx1.send(Unit).unwrap()
            val response5 = pendingResponse1.unwrap()
            check(response5.status() == StatusCode.OK)
            val body2 = response5.intoBody()
            check(body2.data().unwrap().unwrap() == "hello")
            check(body2.data() == null)
            drop(body2)
            val client3 = client2.ready().unwrap()
            val request5 = Request.get("https://localhost/after").body(Unit).unwrap()
            val (response6, _) = client3.sendRequest(request5, true).unwrap()
            val response7 = response6.unwrap()
            check(response7.status() == StatusCode.OK)
            val body3 = response7.intoBody()
            check(body3.data().unwrap().unwrap() == "hello")
            check(body3.data() == null)
            drop(body3)
            drop(client3)
            connection3.unwrap().unwrap()
            server1.unwrap().unwrap()
        }).expect("connection should remain usable after resetting CONNECT")
    }

    @kotlin.test.Test
    public fun h2ConnectMultiplex() {
        val (listener, addr) = setupTcpListener()
        val conn = connectAsync(addr)
        val (h2, connection) = handshake(conn).unwrap()
        spawn(run {
            connection.unwrap()
        })
        val h21 = h2.ready().unwrap()
        spawn(run {
            val streams = Vec.new()
            for (i in 0 until 80) {
                val request = Request.connect(RustAllocString.from("localhost_${i % 4}")).body(Unit).unwrap()
                val (response, sendStream) = h21.sendRequest(request, false).unwrap()
                streams.push(Triple(i, response, sendStream))
            }
            val futures =
                ArrayDeque((ArrayDeque(streams.asSlice())).map(closure@{ (i1, response1, sendStream1) -> run {
                    if (i1 % 4 == 0) {
                        return@closure
                    }
                    val response2 = response1.unwrap()
                    check(response2.status() == StatusCode.OK)
                    if (i1 % 4 == 1) {
                        return@closure
                    }
                    val body = response2.intoBody()
                    val bytes = body.data().unwrap().unwrap()
                    check(bytes == "Bread?".encodeToByteArray())
                    body.flowControl().releaseCapacity(bytes.len())
                    if (i1 % 4 == 2) {
                        return@closure
                    }
                    sendStream1.sendData("Baguette!", true).unwrap()
                    check(body.data().unwrap().unwrap().isEmpty())
                } })).collect<FuturesUnordered>()
            futures.forEach({ Ready(it) })
        })
        val svc =
            serviceFn(closure1@{ req: Request<IncomingBody> ->
                val authority =
                    req
                        .uri()
                        .authority()
                        .unwrap()
                        .toString()
                val onUpgrade = on(req)
                spawn(run {
                    val upgradeRes = onUpgrade
                    if (authority == "localhost_0") {
                        check(upgradeRes.expectErr("upgrade cancelled").isCanceled())
                        return@closure1
                    }
                    val upgraded = TokioIo.new(upgradeRes.expect("upgrade successful"))
                    upgraded.writeAll("Bread?".encodeToByteArray()).unwrap()
                    val vec = Vec.new()
                    val readRes = upgraded.readToEnd(vec)
                    if (authority == "localhost_1" || authority == "localhost_2") {
                        val err = readRes.expectErr("read failed")
                        check(err.kind() == ErrorKind.Other)
                        check(err
                            .getRef()
                            .unwrap()
                            .downcastRef<io.github.kotlinmania.h2.codec.Error>()
                            .unwrap()
                            .reason() == Reason.CANCEL)
                        return@closure1
                    }
                    readRes.unwrap()
                    check(s(vec) == "Baguette!")
                    upgraded.shutdown().unwrap()
                })
                ok<io.github.kotlinmania.hyper.error.Error>(Response
                    .builder()
                    .status(200)
                    .body(Empty.new())
                    .unwrap())
            })
        val (socket, _) = listener.accept().unwrap()
        val socket1 = TokioIo.new(socket)
        Builder.new(TokioExecutor()).serveConnection(socket1, svc).unwrap()
    }

    @kotlin.test.Test
    public fun h2ConnectLargeBody() {
        val NO_BREAD: String = "All work and no bread makes nox a dull boy.\n"
        fun connectAndRecvBread(h2: SendRequest<Bytes>): Pair<RecvStream, SendStream<Bytes>> {
            val request = Request.connect("localhost").body(Unit).unwrap()
            val (response, sendStream) = h2.sendRequest(request, false).unwrap()
            val response1 = response.unwrap()
            check(response1.status() == StatusCode.OK)
            val body = response1.intoBody()
            val bytes = body.data().unwrap().unwrap()
            check(bytes == "Bread?".encodeToByteArray())
            body.flowControl().releaseCapacity(bytes.len())
            return Pair(body, sendStream)
        }
        val (listener, addr) = setupTcpListener()
        val conn = connectAsync(addr)
        val (h2, connection) = handshake(conn).unwrap()
        spawn(run {
            connection.unwrap()
        })
        val h21 = h2.ready().unwrap()
        spawn(run {
            var (recvStream, sendStream) = connectAndRecvBread(h21)
            val largeBody = Bytes.from(NO_BREAD.repeat(9000))
            sendStream.sendData(largeBody.clone(), false).unwrap()
            sendStream.sendData(largeBody, true).unwrap()
            check(recvStream.data().unwrap().unwrap().isEmpty())
        })
        val svc =
            serviceFn(closure2@{ req: Request<IncomingBody> ->
                val onUpgrade = on(req)
                spawn(run {
                    val upgraded = TokioIo.new(onUpgrade.expect("on_upgrade"))
                    upgraded.writeAll("Bread?".encodeToByteArray()).unwrap()
                    val vec = Vec.new()
                    if (upgraded.readToEnd(vec).isErr()) {
                        return@closure2
                    }
                    check(vec.len() == NO_BREAD.length * 9000 * 2)
                    upgraded.shutdown().unwrap()
                })
                ok<io.github.kotlinmania.hyper.error.Error>(Response
                    .builder()
                    .status(200)
                    .body(Empty.new())
                    .unwrap())
            })
        val (socket, _) = listener.accept().unwrap()
        val socket1 = TokioIo.new(socket)
        Builder.new(TokioExecutor()).serveConnection(socket1, svc).unwrap()
    }

    @kotlin.test.Test
    public fun h2ConnectEmptyFrames() {
        fun connectAndRecvBread(h2: SendRequest<Bytes>): Pair<RecvStream, SendStream<Bytes>> {
            val request = Request.connect("localhost").body(Unit).unwrap()
            val (response, sendStream) = h2.sendRequest(request, false).unwrap()
            val response1 = response.unwrap()
            check(response1.status() == StatusCode.OK)
            val body = response1.intoBody()
            val bytes = body.data().unwrap().unwrap()
            check(bytes == "Bread?".encodeToByteArray())
            body.flowControl().releaseCapacity(bytes.len())
            return Pair(body, sendStream)
        }
        val (listener, addr) = setupTcpListener()
        val conn = connectAsync(addr)
        val (h2, connection) = handshake(conn).unwrap()
        spawn(run {
            connection.unwrap()
        })
        val h21 = h2.ready().unwrap()
        spawn(run {
            var (recvStream, sendStream) = connectAndRecvBread(h21)
            sendStream.sendData("", false).unwrap()
            sendStream.sendData("", false).unwrap()
            sendStream.sendData("", false).unwrap()
            sendStream.sendData("Baguette!", false).unwrap()
            sendStream.sendData("", true).unwrap()
            check(recvStream.data().unwrap().unwrap().isEmpty())
        })
        val svc =
            serviceFn({ req: Request<IncomingBody> ->
                val onUpgrade = on(req)
                spawn(run {
                    val upgraded = TokioIo.new(onUpgrade.expect("on_upgrade"))
                    upgraded.writeAll("Bread?".encodeToByteArray()).unwrap()
                    val vec = Vec.new()
                    upgraded.readToEnd(vec).unwrap()
                    check(s(vec) == "Baguette!")
                    upgraded.shutdown().unwrap()
                })
                ok<io.github.kotlinmania.hyper.error.Error>(Response
                    .builder()
                    .status(200)
                    .body(Empty.new())
                    .unwrap())
            })
        val (socket, _) = listener.accept().unwrap()
        val socket1 = TokioIo.new(socket)
        Builder.new(TokioExecutor()).serveConnection(socket1, svc).unwrap()
    }

    @kotlin.test.Test
    public fun h2ConnectBackpressureRespected() {
        val CHUNK: List<UByte> = "backpressure test data chunk!\n".encodeToByteArray().map { it.toUByte() }
        val TOTAL_LEN: Int = CHUNK.size * 2000
        val (listener, addr) = setupTcpListener()
        val conn = connectAsync(addr)
        val builder = Builder.new()
        builder.initialWindowSize(1024)
        builder.initialConnectionWindowSize(1024)
        val (h2, connection) = builder.handshake<Bytes>(conn).unwrap()
        spawn(run {
            connection.unwrap()
        })
        val h21 = h2.ready().unwrap()
        val clientHandle =
            spawn(run {
                val request = Request.connect("localhost").body(Unit).unwrap()
                val (response, sendStream) = h21.sendRequest(request, false).unwrap()
                val response1 = response.unwrap()
                check(response1.status() == StatusCode.OK)
                val body = response1.intoBody()
                var received = 0
                while (true) {
                    val matchVal = body.data()
                    if (matchVal == null) break
                    val chunk = matchVal
                    val chunk1 = chunk.unwrap()
                    if (chunk1.isEmpty()) {
                        break
                    }
                    val len = chunk1.len()
                    received += len
                    body.flowControl().releaseCapacity(len)
                }
                check(received == TOTAL_LEN)
            })
        val svc =
            serviceFn({ req: Request<IncomingBody> ->
                val onUpgrade = on(req)
                spawn(run {
                    val upgraded = TokioIo.new(onUpgrade.expect("on_upgrade"))
                    for (unused in 0 until 2000) {
                        upgraded.writeAll(CHUNK).unwrap()
                    }
                    upgraded.shutdown().unwrap()
                })
                ok<io.github.kotlinmania.hyper.error.Error>(Response
                    .builder()
                    .status(200)
                    .body(Empty.new())
                    .unwrap())
            })
        val (socket, _) = listener.accept().unwrap()
        val socket1 = TokioIo.new(socket)
        io.github.kotlinmania.hyper.server.Builder.new(TokioExecutor()).serveConnection(socket1, svc).unwrap()
        clientHandle.unwrap()
    }

    @kotlin.test.Test
    public fun h2ConnectZeroWindowThenRelease() {
        val DATA: List<UByte> = "Hello from upgraded stream".encodeToByteArray().map { it.toUByte() }
        val (listener, addr) = setupTcpListener()
        val conn = connectAsync(addr)
        val builder = Builder.new()
        builder.initialWindowSize(65535)
        val (h2, connection) = builder.handshake<Bytes>(conn).unwrap()
        spawn(run {
            connection.unwrap()
        })
        val h21 = h2.ready().unwrap()
        val clientHandle =
            spawn(run {
                val request = Request.connect("localhost").body(Unit).unwrap()
                val (response, sendStream) = h21.sendRequest(request, false).unwrap()
                val response1 = response.unwrap()
                check(response1.status() == StatusCode.OK)
                val body = response1.intoBody()
                val received = Vec.new()
                while (true) {
                    val matchVal = body.data()
                    if (matchVal == null) break
                    val chunk = matchVal
                    val chunk1 = chunk.unwrap()
                    if (chunk1.isEmpty()) {
                        break
                    }
                    val len = chunk1.len()
                    received.extendFromSlice(chunk1)
                    body.flowControl().releaseCapacity(len)
                }
                check((received).asSlice() == DATA)
            })
        val svc =
            serviceFn({ req: Request<IncomingBody> ->
                val onUpgrade = on(req)
                spawn(run {
                    val upgraded = TokioIo.new(onUpgrade.expect("on_upgrade"))
                    upgraded.writeAll(DATA).unwrap()
                    upgraded.shutdown().unwrap()
                })
                ok<io.github.kotlinmania.hyper.error.Error>(Response
                    .builder()
                    .status(200)
                    .body(Empty.new())
                    .unwrap())
            })
        val (socket, _) = listener.accept().unwrap()
        val socket1 = TokioIo.new(socket)
        io.github.kotlinmania.hyper.server.Builder.new(TokioExecutor()).serveConnection(socket1, svc).unwrap()
        clientHandle.unwrap()
    }

    @kotlin.test.Test
    public fun h2ConnectShutdownWhileSendBackpressured() {
        val (listener, addr) = setupTcpListener()
        val conn = connectAsync(addr)
        val builder = Builder.new()
        builder.initialWindowSize(1024)
        builder.initialConnectionWindowSize(1024)
        val (h2, connection) = builder.handshake<Bytes>(conn).unwrap()
        spawn(run {})
        val h21 = h2.ready().unwrap()
        val (shutdownTx, shutdownRx) = io.github.kotlinmania.futureschannel.oneshot.channel<Boolean>()
        val shutdownTx1 = Mutex.new(shutdownTx)
        val clientHandle =
            spawn(run {
                val request = Request.connect("localhost").body(Unit).unwrap()
                val (response, sendStream) = h21.sendRequest(request, false).unwrap()
                val response1 = response.unwrap()
                check(response1.status() == StatusCode.OK)
                val body = response1.intoBody()
                val bytes = body.data().unwrap().unwrap()
                check(bytes.len() == 1024)
                // Do not release capacity. The server-side upgraded writer should
                // still observe shutdown of its mpsc sender instead of waiting for
                // more h2 send capacity.
                val shutdownCompleted = shutdownRx.unwrapOr(false)
                check(shutdownCompleted) { "upgraded shutdown should not wait for h2 capacity after the writer closes" }
            })
        val svc =
            serviceFn({ req: Request<IncomingBody> ->
                val onUpgrade = on(req)
                val shutdownTx2 = shutdownTx1.clone()
                spawn(run {
                    val upgraded = TokioIo.new(onUpgrade.expect("on_upgrade"))
                    upgraded.writeAll(UByteArray(1024) { 120u.toUByte() }).unwrap()
                    // Regression trigger: shutdown closes the mpsc sender while the
                    // send task is already parked waiting for h2 capacity.
                    val shutdownCompleted1 = timeout(Duration.fromSecs(1uL), upgraded.shutdown()).isOk()
                    when (val matchVal = shutdownTx2.lock().unwrap().take()) {
                        null -> {}
                        else -> {
                            val tx = matchVal
                            tx.send(shutdownCompleted1)
                        }
                    }
                })
                ok<io.github.kotlinmania.hyper.error.Error>(Response
                    .builder()
                    .status(200)
                    .body(Empty.new())
                    .unwrap())
            })
        val (socket, _) = listener.accept().unwrap()
        val socket1 = TokioIo.new(socket)
        io.github.kotlinmania.hyper.server.Builder.new(TokioExecutor()).serveConnection(socket1, svc)
        clientHandle.unwrap()
    }

    @kotlin.test.Test
    public fun h2ConnectResetDuringBackpressure() {
        val (listener, addr) = setupTcpListener()
        val conn = connectAsync(addr)
        val builder = Builder.new()
        builder.initialWindowSize(1024)
        builder.initialConnectionWindowSize(1024)
        val (h2, connection) = builder.handshake<Bytes>(conn).unwrap()
        spawn(run {})
        val h21 = h2.ready().unwrap()
        val (writeErrTx, writeErrRx) = io.github.kotlinmania.futureschannel.oneshot.channel<Boolean>()
        val writeErrTx1 = Mutex.new(writeErrTx)
        val (resetTx, resetRx) = io.github.kotlinmania.futureschannel.oneshot.channel<Unit>()
        val resetRx1 = Mutex.new(resetRx)
        val clientHandle =
            spawn(run {
                val request = Request.connect("localhost").body(Unit).unwrap()
                var (response, sendStream) = h21.sendRequest(request, false).unwrap()
                val response1 = response.unwrap()
                check(response1.status() == StatusCode.OK)
                val body = response1.intoBody()
                var received = 0
                while (received < 1024) {
                    val bytes = body.data().unwrap().unwrap()
                    received += bytes.len()
                }
                check(received == 1024)
                sendStream.sendReset(Reason.CANCEL)
                resetTx.send(Unit)
                drop(body)
                drop(sendStream)
                val gotErr = writeErrRx.unwrapOr(false)
                check(gotErr) { "server write side should have observed RST_STREAM" }
            })
        val svc =
            serviceFn({ req: Request<IncomingBody> ->
                val onUpgrade = on(req)
                val writeErrTx2 = writeErrTx1.clone()
                val resetRx2 = resetRx1.clone()
                spawn(run {
                    val upgraded = TokioIo.new(onUpgrade.expect("on_upgrade"))
                    upgraded.writeAll(UByteArray(1024) { 120u.toUByte() }).unwrap()
                    val resetRx3 =
                        (resetRx2
                            .lock()
                            .unwrap()
                            .take())!!
                    resetRx3.unwrap()
                    val largeData = Vec.fromElem(120u.toUByte(), (1024 * 1024).toInt(), PrimitiveLayouts.U8)
                    val write = upgraded.writeAll(largeData)
                    val shutdown = upgraded.shutdown()
                    when (val matchVal = writeErrTx2.lock().unwrap().take()) {
                        null -> {}
                        else -> {
                            val tx = matchVal
                            tx.send(write.isErr() || shutdown.isErr())
                        }
                    }
                })
                ok<io.github.kotlinmania.hyper.error.Error>(Response
                    .builder()
                    .status(200)
                    .body(Empty.new())
                    .unwrap())
            })
        val (socket, _) = listener.accept().unwrap()
        val socket1 = TokioIo.new(socket)
        io.github.kotlinmania.hyper.server.Builder.new(TokioExecutor()).serveConnection(socket1, svc)
        clientHandle.unwrap()
    }

    @kotlin.test.Test
    public fun h2ConnectBackpressureBidirectional() {
        val PATTERN: List<UByte> = "All work and no bread makes nox a dull boy.\n".encodeToByteArray().map { it.toUByte() }
        val REPEAT: Int = 500
        val (listener, addr) = setupTcpListener()
        val conn = connectAsync(addr)
        val builder = Builder.new()
        builder.initialWindowSize(2048)
        builder.initialConnectionWindowSize(4096)
        val (h2, connection) = builder.handshake<Bytes>(conn).unwrap()
        spawn(run {
            connection.unwrap()
        })
        val h21 = h2.ready().unwrap()
        val expectedLen = PATTERN.size * REPEAT
        val clientHandle =
            spawn(run {
                val request = Request.connect("localhost").body(Unit).unwrap()
                var (response, sendStream) = h21.sendRequest(request, false).unwrap()
                val response1 = response.unwrap()
                check(response1.status() == StatusCode.OK)
                val body = response1.intoBody()
                var received = 0
                while (true) {
                    val matchVal = body.data()
                    if (matchVal == null) break
                    val chunk = matchVal
                    val chunk1 = chunk.unwrap()
                    if (chunk1.isEmpty()) {
                        break
                    }
                    val len = chunk1.len()
                    received += len
                    body.flowControl().releaseCapacity(len)
                }
                check(received == expectedLen)
                sendStream.sendData("client done", true).unwrap()
            })
        val svc =
            serviceFn({ req: Request<IncomingBody> ->
                val onUpgrade = on(req)
                spawn(run {
                    val upgraded = TokioIo.new(onUpgrade.expect("on_upgrade"))
                    for (unused in 0 until REPEAT) {
                        upgraded.writeAll(PATTERN).unwrap()
                    }
                    upgraded.shutdown().unwrap()
                    val responseBuf = Vec.fromElem(0u.toUByte(), 64, PrimitiveLayouts.U8)
                    val n = upgraded.read(responseBuf.asMutSlice()).unwrap()
                    check(((responseBuf).asSlice().subList(0, n)) == "client done".encodeToByteArray())
                })
                ok<io.github.kotlinmania.hyper.error.Error>(Response
                    .builder()
                    .status(200)
                    .body(Empty.new())
                    .unwrap())
            })
        val (socket, _) = listener.accept().unwrap()
        val socket1 = TokioIo.new(socket)
        io.github.kotlinmania.hyper.server.Builder.new(TokioExecutor()).serveConnection(socket1, svc).unwrap()
        clientHandle.unwrap()
    }

    @kotlin.test.Test
    public fun parseErrorsSend4xxResponse() {
        val (listener, addr) = setupTcpListener()
        io.github.kotlinmania.rustlang.std.thread.functions.spawn({
            var tcp = connect(addr)
            tcp.writeAll("GE T / HTTP/1.1\r\n\r\n".encodeToByteArray()).unwrap()
            val buf = MutableList(256) { 0 }
            tcp.read(buf).unwrap()
            val expected = "HTTP/1.1 400 "
            check(s(buf[0 until expected.length]) == expected)
        })
        val (socket, _) = listener.accept().unwrap()
        val socket1 = TokioIo.new(socket)
        io.github.kotlinmania.hyper.server.Builder.new().serveConnection(socket1, HelloWorld()).expectErr("HTTP parse error")
    }

    @kotlin.test.Test
    public fun illegalRequestLengthReturns400Response() {
        val (listener, addr) = setupTcpListener()
        io.github.kotlinmania.rustlang.std.thread.functions.spawn({
            var tcp = connect(addr)
            tcp.writeAll("POST / HTTP/1.1\r\nContent-Length: foo\r\n\r\n".encodeToByteArray()).unwrap()
            val buf = MutableList(256) { 0 }
            tcp.read(buf).unwrap()
            val expected = "HTTP/1.1 400 "
            check(s(buf[0 until expected.length]) == expected)
        })
        val (socket, _) = listener.accept().unwrap()
        val socket1 = TokioIo.new(socket)
        io.github.kotlinmania.hyper.server.Builder.new().serveConnection(socket1, HelloWorld()).expectErr("illegal Content-Length should error")
    }

    @kotlin.test.Test
    public fun maxBufSizePanicTooSmall() {
        kotlin.test.assertFails(block = fun() {
            val MAX: Int = 8191
            io.github.kotlinmania.hyper.server.Builder.new().maxBufSize(MAX)
        })
    }

    @kotlin.test.Test
    public fun maxBufSizeNoPanic() {
        val MAX: Int = 8193
        io.github.kotlinmania.hyper.server.Builder.new().maxBufSize(MAX)
    }

    @kotlin.test.Test
    public fun maxBufSize() {
        val MAX: Int = 16000
        val (listener, addr) = setupTcpListener()
        io.github.kotlinmania.rustlang.std.thread.functions.spawn({
            var tcp = connect(addr)
            tcp.writeAll("POST /".encodeToByteArray()).expect("write 1")
            tcp.writeAll(UByteArray(MAX) { 97u.toUByte() }).expect("write 2")
            val buf = MutableList(256) { 0 }
            tcp.read(buf).expect("read 1")
            val expected = "HTTP/1.1 431 "
            check(s(buf[0 until expected.length]) == expected)
        })
        val (socket, _) = listener.accept().unwrap()
        val socket1 = TokioIo.new(socket)
        io.github.kotlinmania.hyper.server.Builder.new().maxBufSize(MAX).serveConnection(socket1, HelloWorld()).expectErr("should TooLarge error")
    }

    @kotlin.test.Test
    public fun maxBufSizeSplitHeaderBoundary() {
        val MAX: Int = 8192
        val (listener, addr) = setupTcpListener()
        io.github.kotlinmania.rustlang.std.thread.functions.spawn({
            var tcp = connect(addr)
            tcp.writeAll("GET / HTTP/1.1\r\nHost: x\r\nConnection: close\r\nX: ".encodeToByteArray()).expect("write 1")
            tcp.writeAll(UByteArray(7000) { 97u.toUByte() }).expect("write 2")
            sleep(Duration.fromMillis(100uL))
            tcp.writeAll(UByteArray(5000) { 97u.toUByte() }).expect("write 3")
            tcp.writeAll("\r\n\r\n".encodeToByteArray()).expect("write 4")
            var buf = RustAllocString.new()
            tcp.readToString(buf).expect("read response")
            val expected = "HTTP/1.1 431 "
            check(buf[0 until expected.length] == expected)
        })
        val (socket, _) = listener.accept().unwrap()
        val socket1 = TokioIo.new(socket)
        io.github.kotlinmania.hyper.server.Builder.new().maxBufSize(MAX).serveConnection(socket1, HelloWorld()).expectErr("should TooLarge error")
    }

    @kotlin.test.Test
    public fun maxHeaderSizeExceeded() {
        val MAX_HEADER: Int = 512
        val (listener, addr) = setupTcpListener()
        io.github.kotlinmania.rustlang.std.thread.functions.spawn({
            var tcp = connect(addr)
            tcp.writeAll("GET / HTTP/1.1\r\nHost: x\r\nX-Long: ".encodeToByteArray()).expect("write 1")
            tcp.writeAll(UByteArray(1000) { 97u.toUByte() }).expect("write 2")
            tcp.writeAll("\r\n\r\n".encodeToByteArray()).expect("write 3")
            val buf = MutableList(256) { 0 }
            tcp.read(buf).expect("read 1")
            val expected = "HTTP/1.1 431 "
            check(s(buf[0 until expected.length]) == expected)
        })
        val (socket, _) = listener.accept().unwrap()
        val socket1 = TokioIo.new(socket)
        io.github.kotlinmania.hyper.server.Builder.new().maxHeaderSize(MAX_HEADER).serveConnection(socket1, HelloWorld()).expectErr("should TooLarge error")
    }

    @kotlin.test.Test
    public fun maxHeaderSizeAccepted() {
        val MAX_HEADER: Int = 512
        val (listener, addr) = setupTcpListener()
        io.github.kotlinmania.rustlang.std.thread.functions.spawn({
            var tcp = connect(addr)
            tcp.writeAll("GET / HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n".encodeToByteArray()).expect("write")
            var buf = RustAllocString.new()
            tcp.readToString(buf).expect("read")
            val expected = "HTTP/1.1 200 "
            check(buf[0 until expected.length] == expected)
        })
        val (socket, _) = listener.accept().unwrap()
        val socket1 = TokioIo.new(socket)
        io.github.kotlinmania.hyper.server.Builder.new().maxHeaderSize(MAX_HEADER).serveConnection(socket1, HelloWorld()).expect("should succeed")
    }

    @kotlin.test.Test
    public fun maxHeaderSizeWithLargeMaxBufSize() {
        val MAX_HEADER: Int = 512
        val MAX_BUF: Int = 64 * 1024
        val (listener, addr) = setupTcpListener()
        io.github.kotlinmania.rustlang.std.thread.functions.spawn({
            var tcp = connect(addr)
            tcp.writeAll("GET / HTTP/1.1\r\nHost: x\r\nX-Long: ".encodeToByteArray()).expect("write 1")
            tcp.writeAll(UByteArray(1000) { 97u.toUByte() }).expect("write 2")
            tcp.writeAll("\r\n\r\n".encodeToByteArray()).expect("write 3")
            val buf = MutableList(256) { 0 }
            tcp.read(buf).expect("read 1")
            val expected = "HTTP/1.1 431 "
            check(s(buf[0 until expected.length]) == expected)
        })
        val (socket, _) = listener.accept().unwrap()
        val socket1 = TokioIo.new(socket)
        io
            .github.kotlinmania.hyper.server.Builder.new()
            .maxBufSize(MAX_BUF)
            .maxHeaderSize(MAX_HEADER)
            .serveConnection(socket1, HelloWorld()).expectErr("should TooLarge error even with large max_buf_size")
    }

    @kotlin.test.Test
    public fun gracefulShutdownBeforeFirstRequestNoBlock() {
        val (listener, addr) = setupTcpListener()
        spawn(run {
            val socket = listener.accept().unwrap().first
            val socket1 = TokioIo.new(socket)
            val future = io.github.kotlinmania.hyper.server.Builder.new().serveConnection(socket1, HelloWorld())
            pin(future)
            future.asMut().gracefulShutdown()
            future.unwrap()
        })
        val stream = TkTcpStream.connect(addr).unwrap()
        val buf = Vec.new()
        timeout(Duration.fromSecs(5uL), stream.readToEnd(buf)).expect("timed out waiting for graceful shutdown").expect("error receiving response")
    }

    @kotlin.test.Test
    public fun streamingBody() {
        val S: List<List<UByte>> = ((run { val repeatElem3 = ((UByteArray(1000) { 120u.toUByte() } as Any?) as List<UByte>); List(100) { repeatElem3 } } as Any?) as List<List<UByte>>)
        tryInit()
        // disable keep-alive so we can use readToEnd
        val server = serveOpts().keepAlive(false).serve()
        val b = Iter(ArrayDeque(S)).map({ s -> Result.Ok<Any?, BoxError>(Bytes.copyFromSlice(s)) })
        server.reply().bodyStream(b)
        val tcp = connect(server.addr())
        tcp.writeAll("GET / HTTP/1.1\r\n\r\n".encodeToByteArray()).unwrap()
        val buf = Vec.new()
        tcp.readToEnd(buf).expect("read 1")
        check(buf.startsWith("HTTP/1.1 200 OK\r\n".encodeToByteArray())) { "response is 200 OK" }
        check(buf.len() == 100808)
    }

    @kotlin.test.Test
    public fun http1ResponseWithHttp2Version() {
        val server = serve()
        val addrStr = RustAllocString.from("http://${server.addr()}")
        val rt = runtime()
        server.reply().version(io.github.kotlinmania.hyper.Version.HTTP_2)
        val client = TestClient.new()
        rt
            .blockOn(
                run {
                    val uri = addrStr.parse().expect("server addr should parse")
                    client.get(uri)
                },
            )
            .unwrap()
    }

    @kotlin.test.Test
    public fun http1Only() {
        val server = serveOpts().serve()
        val addrStr = RustAllocString.from("http://${server.addr()}")
        val rt = runtime()
        val client = TestClient.new().http2Only()
        rt
            .blockOn(
                run {
                    val uri = addrStr.parse().expect("server addr should parse")
                    client.get(uri)
                },
            )
            .unwrapErr()
    }

    @kotlin.test.Test
    public fun http2ServiceErrorSendsResetReason() {
        val server = serveOpts().http2().serve()
        val addrStr = RustAllocString.from("http://${server.addr()}")
        server.reply().error(io.github.kotlinmania.h2.codec.Error.from(Reason.INADEQUATE_SECURITY))
        val uri = addrStr.parse().expect("server addr should parse")
        dbg("start")
        val err = dbg(TestClient.new().http2Only().get(uri).expectErr("client.get"))
        val h2Err =
            err
                .source()
                .expect("err.source")
                .downcastRef<io.github.kotlinmania.h2.codec.Error>()
                .expect("downcast")
        check(h2Err.reason() == Reason.INADEQUATE_SECURITY)
    }

    @kotlin.test.Test
    public fun http2BodyUserErrorSendsResetReason() {
        val server = serveOpts().http2().serve()
        val addrStr = RustAllocString.from("http://${server.addr()}")
        val b = listOf(err<Bytes, BoxError>(io.github.kotlinmania.h2.codec.Error.from(Reason.INADEQUATE_SECURITY)))
        server.reply().bodyStream(b)
        val rt = runtime()
        val err: io.github.kotlinmania.hyper.error.Error =
            rt
                .blockOn(
                    run {
                        val client = TestClient.new().http2Only()
                        val uri = addrStr.parse().expect("server addr should parse")
                        val res = client.get(uri)
                        while (true) {
                            val matchVal = res.bodyMut().frame()
                            if (matchVal == null) break
                            val item = matchVal
                            item
                        }
                        Result.Ok<Unit, Any?>(Unit)
                    },
                )
                .unwrapErr()
        val h2Err =
            err
                .source()
                .unwrap()
                .downcastRef<io.github.kotlinmania.h2.codec.Error>()
                .unwrap()
        check(h2Err.reason() == Reason.INADEQUATE_SECURITY)
    }

    @kotlin.test.Test
    public fun skipsContentLengthFor304Responses() {
        val server = serve()
        server.reply().status(StatusCode.NOT_MODIFIED).body("foo")
        val req = connect(server.addr())
        req.writeAll("GET / HTTP/1.1\r\nHost: example.domain\r\nConnection: close\r\n\r\n".encodeToByteArray()).unwrap()
        val response = RustAllocString.new()
        req.readToString(response).unwrap()
        check(!response.contains("content-length:"))
    }

    @kotlin.test.Test
    public fun skipsContentLengthAndBodyFor304Responses() {
        val server = serve()
        server.reply().status(StatusCode.NOT_MODIFIED).body("foo")
        val req = connect(server.addr())
        req.writeAll("GET / HTTP/1.1\r\nHost: example.domain\r\nConnection: close\r\n\r\n".encodeToByteArray()).unwrap()
        val response = RustAllocString.new()
        req.readToString(response).unwrap()
        check(!response.contains("content-length:"))
        val lines = response.lines()
        check(lines.next() == "HTTP/1.1 304 Not Modified")
        val lines1 = lines.skipWhile({ line -> !line.isEmpty() })
        check(lines1.next() == "")
        check(lines1.next() == null)
    }

    @kotlin.test.Test
    public fun noImplicitZeroContentLengthForHeadResponses() {
        val server = serve()
        server.reply().status(StatusCode.OK).body(listOf())
        val req = connect(server.addr())
        req.writeAll("HEAD / HTTP/1.1\r\nHost: example.domain\r\nConnection: close\r\n\r\n".encodeToByteArray()).unwrap()
        val response = RustAllocString.new()
        req.readToString(response).unwrap()
        check(!response.contains("content-length:"))
    }

    @kotlin.test.Test
    public fun http2KeepAliveDetectsUnresponsiveClient() {
        val (listener, addr) = setupTcpListener()
        // Spawn a "client" conn that only reads until EOF
        spawn(run {
            val conn = connectAsync(addr)
            // write h2 magic preface and settings frame
            conn.writeAll("PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n".encodeToByteArray()).expect("client preface")
            conn.writeAll(listOf(0, 0, 0, 4, 0, 0, 0, 0)).expect("client settings")
            // read until eof
            val buf = UByteArray(1024) { 0u.toUByte() }
            while (true) {
                val n = conn.read(buf.toMutableList()).expect("client.read")
                if (n == 0) {
                    // eof
                    break
                }
            }
        })
        val (socket, _) = listener.accept().expect("accept")
        val socket1 = TokioIo.new(socket)
        val err =
            io
                .github.kotlinmania.hyper.server.Builder.new(TokioExecutor())
                .timer(TokioTimer())
                .keepAliveInterval(Duration.fromSecs(1uL))
                .keepAliveTimeout(Duration.fromSecs(1uL))
                .autoDateHeader(true)
                .serveConnection(socket1, unreachableService()).expectErr("serve_connection should error")
        check(err.isTimeout())
    }

    @kotlin.test.Test
    public fun http2KeepAliveWithResponsiveClient() {
        val (listener, addr) = setupTcpListener()
        spawn(run {
            val (socket, _) = listener.accept().expect("accept")
            val socket1 = TokioIo.new(socket)
            io
                .github.kotlinmania.hyper.server.Builder.new(TokioExecutor())
                .timer(TokioTimer())
                .keepAliveInterval(Duration.fromSecs(1uL))
                .keepAliveTimeout(Duration.fromSecs(1uL))
                .serveConnection(socket1, HelloWorld()).expect("serve_connection")
        })
        val tcp = TokioIo.new(connectAsync(addr))
        var (client, conn) = io.github.kotlinmania.hyper.client.conn.http2.Builder.new(TokioExecutor()).handshake(tcp).expect("http handshake")
        spawn(run {
            conn.expect("client conn")
        })
        TokioTimer().sleep(Duration.fromSecs(4uL))
        val req = io.github.kotlinmania.http.request.Request.new(Empty.new())
        client.sendRequest(req).expect("client.send_request")
    }

    @kotlin.test.Test
    public fun http2CheckDateHeaderDisabled() {
        val (listener, addr) = setupTcpListener()
        spawn(run {
            val (socket, _) = listener.accept().expect("accept")
            val socket1 = TokioIo.new(socket)
            io
                .github.kotlinmania.hyper.server.Builder.new(TokioExecutor())
                .timer(TokioTimer())
                .keepAliveInterval(Duration.fromSecs(1uL))
                .autoDateHeader(false)
                .keepAliveTimeout(Duration.fromSecs(1uL))
                .serveConnection(socket1, HelloWorld()).expect("serve_connection")
        })
        val tcp = TokioIo.new(connectAsync(addr))
        var (client, conn) = io.github.kotlinmania.hyper.client.conn.http2.Builder.new(TokioExecutor()).handshake(tcp).expect("http handshake")
        spawn(run {
            conn.expect("client conn")
        })
        TokioTimer().sleep(Duration.fromSecs(4uL))
        val req = io.github.kotlinmania.http.request.Request.new(Empty.new())
        val resp = client.sendRequest(req).expect("client.send_request")
        check(resp.headers().get("Date") == null)
    }

    @kotlin.test.Test
    public fun http2KeepAliveCountServerPings() {
        val (listener, addr) = setupTcpListener()
        spawn(run {
            val (socket, _) = listener.accept().expect("accept")
            val socket1 = TokioIo.new(socket)
            io
                .github.kotlinmania.hyper.server.Builder.new(TokioExecutor())
                .timer(TokioTimer())
                .keepAliveInterval(Duration.fromSecs(1uL))
                .keepAliveTimeout(Duration.fromSecs(1uL))
                .serveConnection(socket1, unreachableService()).expect("serve_connection")
        })
        // Spawn a "client" conn that only reads until EOF
        val conn = connectAsync(addr)
        // write h2 magic preface and settings frame
        conn.writeAll("PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n".encodeToByteArray()).expect("client preface")
        conn.writeAll(listOf(0, 0, 0, 4, 0, 0, 0, 0, 0)).expect("client settings")
        val readPings =
            run {
                // read until 3 pings are received
                var pings = 0
                val buf = MutableList(1024) { 0u.toUByte() }
                while (pings < 3) {
                    val n = conn.read(buf.toMutableList()).expect("client.read")
                    check(n != 0)
                    if (isPingFrame(buf.asList())) {
                        assertPingFrame(buf.asList(), n)
                        writePongFrame(conn)
                        pings += 1
                    }
                }
            }
        // Expect all pings to occurs under 5 seconds
        timeout(Duration.fromSecs(5uL), readPings).expect("timed out waiting for pings")
    }

    @kotlin.test.Test
    public fun http1TrailerSendFields() {
        val body = listOf(Result.Ok("hello"))
        val headers = HeaderMap.new()
        headers.insert("chunky-trailer", "header data".parse().unwrap())
        // Invalid trailer field that should not be sent
        headers.insert("Host", "www.example.com".parse().unwrap())
        // Not specified in Trailer header, so should not be sent
        headers.insert("foo", "bar".parse().unwrap())
        val server = serve()
        server
            .reply()
            .header("transfer-encoding", "chunked")
            .header("trailer", "chunky-trailer")
            .bodyStreamWithTrailers(body, headers)
        val req = connect(server.addr())
        req.writeAll("GET / HTTP/1.1\r\nHost: example.domain\r\nConnection: keep-alive\r\nTE: trailers\r\n\r\n".encodeToByteArray()).expect("writing")
        val chunkyTrailerChunk = "\r\nchunky-trailer: header data\r\n\r\n".encodeToByteArray()
        val res = readUntil(req, { buf: List<UByte> -> buf.endsWith(chunkyTrailerChunk) }).expect("reading")
        val sres = s(res.asSlice())
        val expectedHead = "HTTP/1.1 200 OK\r\ntransfer-encoding: chunked\r\ntrailer: chunky-trailer\r\n"
        check(sres.substring(0 until expectedHead.length) == expectedHead)
        // skip the date header
        val dateFragment = "GMT\r\n\r\n"
        val pos = (sres.indexOf(dateFragment).takeIf { it >= 0 } ?: error("find GMT"))
        val body1 = sres.substring(pos + dateFragment.length)
        val expectedBody = "5\r\nhello\r\n0\r\nchunky-trailer: header data\r\n\r\n"
        check(body1 == expectedBody)
    }

    @kotlin.test.Test
    public fun http1TrailerSendFieldsTitlecase() {
        val body = listOf(Result.Ok("hello"))
        val headers = HeaderMap.new()
        headers.insert("chunky-trailer", "header data".parse().unwrap())
        // Invalid trailer field that should not be sent
        headers.insert("Host", "www.example.com".parse().unwrap())
        // Not specified in Trailer header, so should not be sent
        headers.insert("foo", "bar".parse().unwrap())
        val server = serve()
        server
            .reply()
            .header("transfer-encoding", "chunked")
            .header("trailer", "Chunky-Trailer")
            .bodyStreamWithTrailers(body, headers)
        val req = connect(server.addr())
        req.writeAll("GET / HTTP/1.1\r\nHost: example.domain\r\nConnection: keep-alive\r\nTE: trailers\r\n\r\n".encodeToByteArray()).expect("writing")
        val chunkyTrailerChunk = "\r\nchunky-trailer: header data\r\n\r\n".encodeToByteArray()
        val res = readUntil(req, { buf: List<UByte> -> buf.endsWith(chunkyTrailerChunk) }).expect("reading")
        val sres = s(res.asSlice())
        val expectedHead = "HTTP/1.1 200 OK\r\ntransfer-encoding: chunked\r\ntrailer: Chunky-Trailer\r\n"
        check(sres.substring(0 until expectedHead.length) == expectedHead)
        // skip the date header
        val dateFragment = "GMT\r\n\r\n"
        val pos = (sres.indexOf(dateFragment).takeIf { it >= 0 } ?: error("find GMT"))
        val body1 = sres.substring(pos + dateFragment.length)
        val expectedBody = "5\r\nhello\r\n0\r\nchunky-trailer: header data\r\n\r\n"
        check(body1 == expectedBody)
    }

    @kotlin.test.Test
    public fun http1TrailerFieldsNotAllowed() {
        val body = listOf(Result.Ok("hello"))
        val headers = HeaderMap.new()
        headers.insert("chunky-trailer", "header data".parse().unwrap())
        val server = serve()
        server
            .reply()
            .header("transfer-encoding", "chunked")
            .header("trailer", "chunky-trailer")
            .bodyStreamWithTrailers(body, headers)
        val req = connect(server.addr())
        // TE: trailers is not specified in request headers
        req.writeAll("GET / HTTP/1.1\r\nHost: example.domain\r\nConnection: keep-alive\r\n\r\n".encodeToByteArray()).expect("writing")
        val lastChunk = "\r\n0\r\n\r\n".encodeToByteArray()
        val res = readUntil(req, { buf: List<UByte> -> buf.endsWith(lastChunk) }).expect("reading")
        val sres = s(res.asSlice())
        val expectedHead = "HTTP/1.1 200 OK\r\ntransfer-encoding: chunked\r\ntrailer: chunky-trailer\r\n"
        check(sres.substring(0 until expectedHead.length) == expectedHead)
        // skip the date header
        val dateFragment = "GMT\r\n\r\n"
        val pos = (sres.indexOf(dateFragment).takeIf { it >= 0 } ?: error("find GMT"))
        val body1 = sres.substring(pos + dateFragment.length)
        // no trailer fields should be sent because TE: trailers was not in request headers
        val expectedBody = "5\r\nhello\r\n0\r\n\r\n"
        check(body1 == expectedBody)
    }

    @kotlin.test.Test
    public fun http1TrailerFieldsAllowedWithCommaSeparatedTe() {
        val body = listOf(Result.Ok("hello"))
        val headers = HeaderMap.new()
        headers.insert("chunky-trailer", "header data".parse().unwrap())
        val server = serve()
        server
            .reply()
            .header("transfer-encoding", "chunked")
            .header("trailer", "chunky-trailer")
            .bodyStreamWithTrailers(body, headers)
        val req = connect(server.addr())
        req.writeAll("GET / HTTP/1.1\r\nHost: example.domain\r\nConnection: keep-alive\r\nTE: gzip, Trailers\r\n\r\n".encodeToByteArray()).expect("writing")
        val chunkyTrailerChunk = "\r\nchunky-trailer: header data\r\n\r\n".encodeToByteArray()
        val res = readUntil(req, { buf: List<UByte> -> buf.endsWith(chunkyTrailerChunk) }).expect("reading")
        val sres = s(res.asSlice())
        val dateFragment = "GMT\r\n\r\n"
        val pos = (sres.indexOf(dateFragment).takeIf { it >= 0 } ?: error("find GMT"))
        val body1 = sres.substring(pos + dateFragment.length)
        val expectedBody = "5\r\nhello\r\n0\r\nchunky-trailer: header data\r\n\r\n"
        check(body1 == expectedBody)
    }

    @kotlin.test.Test
    public fun http1TrailerFieldsAllowedWithMultipleTeHeaders() {
        val body = listOf(Result.Ok("hello"))
        val headers = HeaderMap.new()
        headers.insert("chunky-trailer", "header data".parse().unwrap())
        val server = serve()
        server
            .reply()
            .header("transfer-encoding", "chunked")
            .header("trailer", "chunky-trailer")
            .bodyStreamWithTrailers(body, headers)
        val req = connect(server.addr())
        req.writeAll("GET / HTTP/1.1\r\nHost: example.domain\r\nConnection: keep-alive\r\nTE: gzip\r\nTE: trailers\r\n\r\n".encodeToByteArray()).expect("writing")
        val chunkyTrailerChunk = "\r\nchunky-trailer: header data\r\n\r\n".encodeToByteArray()
        val res = readUntil(req, { buf: List<UByte> -> buf.endsWith(chunkyTrailerChunk) }).expect("reading")
        val sres = s(res.asSlice())
        val dateFragment = "GMT\r\n\r\n"
        val pos = (sres.indexOf(dateFragment).takeIf { it >= 0 } ?: error("find GMT"))
        val body1 = sres.substring(pos + dateFragment.length)
        val expectedBody = "5\r\nhello\r\n0\r\nchunky-trailer: header data\r\n\r\n"
        check(body1 == expectedBody)
    }

    @kotlin.test.Test
    public fun http1TrailerRecvFields() {
        val server = serve()
        val req = connect(server.addr())
        req.writeAll("POST / HTTP/1.1\r\ntrailer: chunky-trailer\r\nhost: example.domain\r\ntransfer-encoding: chunked\r\n\r\n5\r\nhello\r\n0\r\nchunky-trailer: header data\r\n\r\n".encodeToByteArray()).expect("writing")
        check(server.body() == "hello".encodeToByteArray())
        val trailers = server.trailers()
        check(trailers.get("chunky-trailer") == "header data".parse().unwrap())
    }

    @kotlin.test.Test
    public fun http1TrailerRecvKeepAlive() {
        val server = serve()
        server.reply().header("content-length", "2").body("ok".encodeToByteArray().map { it.toUByte() })
        val req = connect(server.addr())
        // First request: chunked POST with trailers
        req.writeAll("POST / HTTP/1.1\r\ntrailer: chunky-trailer\r\nhost: example.domain\r\ntransfer-encoding: chunked\r\n\r\n5\r\nhello\r\n0\r\nchunky-trailer: header data\r\n\r\n".encodeToByteArray()).expect("writing 1")
        check(server.body() == "hello".encodeToByteArray())
        val trailers = server.trailers()
        check(trailers.get("chunky-trailer") == "header data".parse().unwrap())
        readUntil(req, { buf: List<UByte> -> buf.endsWith("ok".encodeToByteArray().map { it.toUByte() }) }).expect("reading 1")
        // Second request: reuse the same connection to verify keep-alive
        val quux = "zar quux".encodeToByteArray()
        server.reply().header("content-length", quux.size.toString()).body(quux)
        req.writeAll("GET /quux HTTP/1.1\r\nHost: example.domain\r\nConnection: close\r\n\r\n".encodeToByteArray()).expect("writing 2")
        readUntil(req, { buf: List<UByte> -> buf.endsWith(quux) }).expect("reading 2")
    }
}

private object HeaderReadTimeoutReusesTimerScope {
    public open class CountingTimer(
        public var value: AtomicUsize,
    ) : Timer {
        public var field0: AtomicUsize
            get() = value
            set(v) {
                value = v
            }

        public open fun sleep(duration: Duration): Pin<Sleep> {
            this.value.fetchAdd(1, Ordering.SeqCst)
            return TokioTimer().sleep(duration)
        }

        public open fun sleepUntil(deadline: Instant): Pin<Sleep> {
            this.value.fetchAdd(1, Ordering.SeqCst)
            return TokioTimer().sleepUntil(deadline)
        }

        public open fun reset(sleep: Pin<Sleep>, newDeadline: Instant) {
            TokioTimer().reset(sleep, newDeadline)
        }

        public companion object
    }

    internal fun run() {
        val (listener, addr) = setupTcpListener()
        io.github.kotlinmania.rustlang.std.thread.functions.spawn({
            var tcp = connect(addr)
            for (unused in 0 until 3) {
                tcp.writeAll("GET / HTTP/1.1\r\n\r\n".encodeToByteArray()).expect("write")
                val res = Vec.new()
                val buf = UByteArray(256) { 0u.toUByte() }
                while (!res.endsWith("\r\n\r\n".encodeToByteArray())) {
                    val n = tcp.read(buf).expect("read")
                    check(n != 0)
                    res.extendFromSlice(((buf).sliceArray(0 until n)))
                }
                check(res.startsWith("HTTP/1.1 200 OK\r\n".encodeToByteArray()))
            }
        })
        val (socket, _) = listener.accept().unwrap()
        val socket1 = TokioIo.new(socket)
        val sleeps = AtomicUsize.new(0)
        val conn =
            Builder
                .new()
                .timer(CountingTimer(sleeps.clone()))
                .headerReadTimeout(Duration.fromSecs(5uL)).serveConnection(socket1, serviceFn({
                val res =
                    Response
                        .builder()
                        .status(200)
                        .body(Empty.new())
                        .unwrap()
                Ready(Result.Ok<Any?, io.github.kotlinmania.hyper.error.Error>(res))
            }))
        conn.unwrap()
        // one timer per connection - every head after the first resets it
        check(sleeps.load(Ordering.SeqCst) == 1)
    }
}
