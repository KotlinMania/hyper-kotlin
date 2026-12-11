// port-lint: tests tests/server.rs
@file:OptIn(ExperimentalUnsignedTypes::class)

package io.github.kotlinmania.hyper.tests.server.http1

import io.github.kotlinmania.bytes.bytes.Bytes
import io.github.kotlinmania.futureschannel.oneshot
import io.github.kotlinmania.futuresutil.Stream
import io.github.kotlinmania.futuresutil.TryStreamExt
import io.github.kotlinmania.futuresutil.future
import io.github.kotlinmania.futuresutil.future.Either
import io.github.kotlinmania.futuresutil.future.FutureExt
import io.github.kotlinmania.futuresutil.future.Ready
import io.github.kotlinmania.futuresutil.future.ok
import io.github.kotlinmania.h2.client.SendRequest
import io.github.kotlinmania.h2.share.RecvStream
import io.github.kotlinmania.h2.share.SendStream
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
import io.github.kotlinmania.hyper.Response
import io.github.kotlinmania.hyper.StatusCode
import io.github.kotlinmania.hyper.Uri
import io.github.kotlinmania.hyper.Version
import io.github.kotlinmania.hyper.body.Body
import io.github.kotlinmania.hyper.body.Frame
import io.github.kotlinmania.hyper.body.incoming.Incoming as IncomingBody
import io.github.kotlinmania.hyper.rt.io.Read as AsyncRead
import io.github.kotlinmania.hyper.rt.io.ReadBufCursor
import io.github.kotlinmania.hyper.rt.io.Write as AsyncWrite
import io.github.kotlinmania.hyper.rt.timer.Timer
import io.github.kotlinmania.hyper.server.conn.http1.Builder
import io.github.kotlinmania.hyper.service.service.Service
import io.github.kotlinmania.hyper.service.util.serviceFn
import io.github.kotlinmania.hyper.tests.server.http1.support.TokioExecutor
import io.github.kotlinmania.hyper.tests.server.http1.support.TokioIo
import io.github.kotlinmania.hyper.tests.server.http1.support.TokioTimer
import io.github.kotlinmania.hyper.tests.server.http1.support.runtime
import io.github.kotlinmania.hyper.tests.server.http1.support.trailers.StreamBodyWithTrailers
import io.github.kotlinmania.prettyenvlogger.tryInit
import io.github.kotlinmania.rustlang.alloc.alloc.Global
import io.github.kotlinmania.rustlang.alloc.boxed.pin
import io.github.kotlinmania.rustlang.alloc.io.read.Read
import io.github.kotlinmania.rustlang.alloc.string.RustAllocString
import io.github.kotlinmania.rustlang.alloc.vec.Vec
import io.github.kotlinmania.rustlang.alloc.vec.new
import io.github.kotlinmania.rustlang.core.clone.clone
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
import io.github.kotlinmania.rustlang.core.slice.len
import io.github.kotlinmania.rustlang.core.str.fromUtf8
import io.github.kotlinmania.rustlang.core.str.len
import io.github.kotlinmania.rustlang.core.sync.atomic.AtomicBool
import io.github.kotlinmania.rustlang.core.sync.atomic.AtomicUsize
import io.github.kotlinmania.rustlang.core.sync.atomic.Ordering
import io.github.kotlinmania.rustlang.core.sync.atomic.load
import io.github.kotlinmania.rustlang.core.sync.atomic.new
import io.github.kotlinmania.rustlang.core.sync.atomic.store
import io.github.kotlinmania.rustlang.core.task.poll.Poll
import io.github.kotlinmania.rustlang.core.task.wake.Context
import io.github.kotlinmania.rustlang.core.time.Duration
import io.github.kotlinmania.rustlang.std.net.Shutdown
import io.github.kotlinmania.rustlang.std.net.TcpListener as StdTcpListener
import io.github.kotlinmania.rustlang.std.net.TcpStream
import io.github.kotlinmania.rustlang.std.sync.mpsc.channel
import io.github.kotlinmania.rustlang.std.sync.nonpoison.mutex.Mutex
import io.github.kotlinmania.rustlang.std.thread.current
import io.github.kotlinmania.rustlang.std.thread.functions.sleep
import io.github.kotlinmania.rustlang.std.thread.functions.spawn
import io.github.kotlinmania.rustlang.std.thread.joinhandle.JoinHandle
import io.github.kotlinmania.spmc.Receiver
import io.github.kotlinmania.spmc.Sender
import io.github.kotlinmania.tokio.io.AsyncReadExt
import io.github.kotlinmania.tokio.io.AsyncWriteExt
import io.github.kotlinmania.tokio.io.util.DuplexStream
import io.github.kotlinmania.tokio.io.util.duplex
import io.github.kotlinmania.tokio.net.TcpListener
import io.github.kotlinmania.tokio.net.TcpListener as TkTcpListener
import io.github.kotlinmania.tokio.net.TcpStream as TkTcpStream
import io.github.kotlinmania.tokio.select
import io.github.kotlinmania.tokio.time.timeout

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

internal fun isPingFrame(buf: List<UByte>): Boolean {
    return buf[3] == 6u.toUByte()
}

internal fun assertPingFrame(buf: List<UByte>, len: Int) {
    // Assert the StreamId is zero
    val ubuf = MutableList(4) { 0u.toUByte() }
    run { val dstTmp0 = ubuf; val srcTmp0 = ((buf).subList(5, 9)); for (idxTmp0 in srcTmp0.indices) dstTmp0[idxTmp0] = srcTmp0[idxTmp0] }
    val unpacked = run {
        val bytesTmp1 = ubuf
        ((bytesTmp1[0].toUInt() shl 24) or (bytesTmp1[1].toUInt() shl 16) or (bytesTmp1[2].toUInt() shl 8) or bytesTmp1[3].toUInt())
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

    public open fun addr(): SocketAddr {
        return this.addr
    }

    public open fun body(): Vec<UByte, Global> {
        return this.tryBody().expect("body")
    }

    public open fun bodyErr(): io.github.kotlinmania.hyper.error.Error {
        return this.tryBody().expectErr("body_err")
    }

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

    public open fun trailers(): HeaderMap {
        return this.trailersRx.recv().expect("trailers")
    }

    public open fun reply(): ReplyBuilder {
        return ReplyBuilder(tx = this.replyTx)
    }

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

public open class ReplyBuilder internal constructor(txCtorArg: Mutex<Sender<Reply>>) : AutoCloseable {
    public var tx: Mutex<Sender<Reply>> = txCtorArg
        internal set

    override fun close() {
        this.drop()
    }

    public open fun status(status: StatusCode): ReplyBuilder {
        this.tx.lock().deref().send(Reply.Status(status)).unwrap()
        return this
    }

    public open fun reasonPhrase(reason: String): ReplyBuilder {
        this.tx.lock().deref().send(Reply.ReasonPhrase(reason.encodeToByteArray().map { it.toUByte() }.tryInto().expect("reason phrase"))).unwrap()
        return this
    }

    public open fun version(version: io.github.kotlinmania.hyper.Version): ReplyBuilder {
        this.tx.lock().deref().send(Reply.Version(version)).unwrap()
        return this
    }

    public open fun header(name: String, value: String): ReplyBuilder {
        val name1 = HeaderName.fromBytes(name.encodeToByteArray().map { it.toUByte() }).expect("header name")
        val value1 = HeaderValue.fromStr(value).expect("header value")
        this.tx.lock().deref().send(Reply.Header(name1, value1)).unwrap()
        return this
    }

    public open fun body(body: List<UByte>) {
        val chunk = Bytes.copyFromSlice(body)
        val body1 = BodyExt.boxed(Full.new(chunk).mapErr({ e -> error("unreachable") }))
        this.tx.lock().deref().send(Reply.Body(body1)).unwrap()
    }

    public open fun <S> bodyStream(stream: S) where S : Stream<Result<Bytes, BoxError>> {
        val body = BodyExt.boxed(StreamBody.new(stream.mapOk(Frame.Data)))
        this.tx.lock().deref().send(Reply.Body(body)).unwrap()
    }

    public open fun <S> bodyStreamWithTrailers(stream: S, trailers: HeaderMap) where S : Stream<Result<Bytes, BoxError>> {
        var streamBody = StreamBodyWithTrailers.new(stream.mapOk(Frame.Data))
        streamBody.setTrailers(trailers)
        val body = BodyExt.boxed(streamBody)
        this.tx.lock().deref().send(Reply.Body(body)).unwrap()
    }

    public open fun error(err: BoxError) {
        this.tx.lock().deref().send(Reply.Error(err)).unwrap()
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
            val empty = BodyExt.boxed(Empty.new().mapErr({ e ->
                return error("unreachable")
            }))
            var res = Response.new(empty)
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
    public data class Status(public var value: StatusCode) : Reply()
    public data class ReasonPhrase(public var value: io.github.kotlinmania.hyper.ext.h1reasonphrase.ReasonPhrase) : Reply()
    public data class Version(public var value: io.github.kotlinmania.hyper.Version) : Reply()
    public data class Header(public var field0: HeaderName, public var field1: HeaderValue) : Reply()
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
    public data class Error(public var value: BoxError) : Reply()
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
    public data class Error(public var value: io.github.kotlinmania.hyper.error.Error) : Msg()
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

internal fun unreachableService(): Service<io.github.kotlinmania.http.request.Request<IncomingBody>, io.github.kotlinmania.http.response.Response<ReplyBody>, BoxError, BoxFuture> {
    return serviceFn({ req -> ((Box.pin(Result.Err("request shouldn't be received")) as Any?) as BoxFuture) })
}

internal fun connect(addr: SocketAddr): TcpStream {
    val req = TcpStream.connect(addr).unwrap()
    req.setReadTimeout(Duration.fromSecs(1uL)).unwrap()
    req.setWriteTimeout(Duration.fromSecs(1uL)).unwrap()
    return req
}

internal fun connectAsync(addr: SocketAddr): TkTcpStream {
    return TkTcpStream.connect(addr).expect("connect_async")
}

internal fun serve(): Serve {
    return serveOpts().serve()
}

internal fun serveOpts(): ServeOptions {
    return ServeOptions.default()
}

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
        val (addrTx, addrRx) = channel()
        val (msgTx, msgRx) = channel()
        val (trailersTx, trailersRx) = channel()
        val (replyTx, replyRx) = io.github.kotlinmania.spmc.channel()
        var (shutdownTx, shutdownRx) = io.github.kotlinmania.futureschannel.oneshot.channel()
        val addr: SocketAddr = Pair(listOf(127, 0, 0, 1), 0).into()
        val threadName = RustAllocString.from("test-server-" + (current().name().unwrapOr("<unknown test case name>")))
        val thread = io.github.kotlinmania.rustlang.std.thread.builder.Builder.new().name(threadName).spawn({
            runtime().blockOn(run {
                val listener = TkTcpListener.bind(addr).unwrap()
                addrTx.send(listener.localAddr().unwrap()).expect("server addr tx")
                while (true) {
                    val msgTx1 = msgTx.clone()
                    val trailersTx1 = trailersTx.clone()
                    val replyRx1 = replyRx.clone()
                    select(res, listener, accept, stream, res, unwrap, stream, TokioIo, new, stream, tokio, task, spawn, msgTx1, msgTx1, clone, replyRx1, replyRx1, clone, service, TestService, tx, msgTx1, trailersTx1, reply, replyRx1, options, http2, http2, Builder, new, TokioExecutor, serveConnection, stream, service, unwrap, http1, Builder, new, keepAlive, options, keepAlive, pipelineFlush, options, pipeline, serveConnection, stream, service, unwrap, shutdownRx)
                }
            })
        }).expect("thread spawn")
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

        public fun default(): ServeOptions {
            return ServeOptions(http2 = false, keepAlive = true, pipeline = false)
        }
    }
}

internal fun s(buf: List<UByte>): String {
    return fromUtf8(buf).unwrap()
}

internal fun hasHeader(msg: String, name: String): Boolean {
    val n = run { val optRecv2 = msg.indexOf("\r\n\r\n").takeIf { it >= 0 }; val optDefault2 = msg.length; optRecv2 ?: optDefault2 }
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

public open class DebugStream<T, D>(public var stream: T, public var debug: D)

public fun <T : Read<T>, D> DebugStream<T, D>.read(buf: MutableList<UByte>): Result<Int, io.github.kotlinmania.rustlang.core.io.error.Error> {
    return this.stream.read(buf)
}

public fun <T : Write<T>, D> DebugStream<T, D>.write(buf: List<UByte>): Result<Int, io.github.kotlinmania.rustlang.core.io.error.Error> {
    return this.stream.write(buf)
}

public fun <T : Write<T>, D> DebugStream<T, D>.flush(): Result<Unit, io.github.kotlinmania.rustlang.core.io.error.Error> {
    return this.stream.flush()
}

public fun <T : AsyncWrite, D> DebugStream<T, D>.pollWrite(cx: Context, buf: List<UByte>): Poll<Result<Int, io.github.kotlinmania.rustlang.core.io.error.Error>> {
    return Pin.new(this.stream).pollWrite(cx, buf)
}

public fun <T : AsyncWrite, D> DebugStream<T, D>.pollFlush(cx: Context): Poll<Result<Unit, io.github.kotlinmania.rustlang.core.io.error.Error>> {
    return Pin.new(this.stream).pollFlush(cx)
}

public fun <T : AsyncWrite, D> DebugStream<T, D>.pollShutdown(cx: Context): Poll<Result<Unit, io.github.kotlinmania.rustlang.core.io.error.Error>> {
    return Pin.new(this.stream).pollShutdown(cx)
}

public fun <T : AsyncRead, D> DebugStream<T, D>.pollRead(cx: Context, buf: ReadBufCursor): Poll<Result<Unit, io.github.kotlinmania.rustlang.core.io.error.Error>> {
    return Pin.new(this.stream).pollRead(cx, buf)
}

public open class Dropped(public var value: AtomicBool) : AutoCloseable {
    public var field0: AtomicBool
        get() = value
        set(v) {
            value = v
        }

    public open fun clone(): Dropped = Dropped(value)

    override fun close() {
        this.drop()
    }

    public open fun load(): Boolean {
        return this.value.load(Ordering.SeqCst)
    }

    public open fun drop() {
        this.value.store(true, Ordering.SeqCst)
    }

    public companion object {
        public fun new(): Dropped {
            return Dropped(AtomicBool.new(false))
        }
    }
}

public open class TestClient(internal var http2Only: Boolean) {
    public open fun http2Only(): TestClient {
        this.http2Only = true
        return this
    }

    public open fun get(uri: Uri): Result<Response<IncomingBody>, io.github.kotlinmania.hyper.error.Error> {
        return this.request(Request.builder().uri(uri).method(Method.GET).body(Empty.new()).unwrap())
    }

    public open fun request(req: Request<Empty<Bytes>>): Result<Response<IncomingBody>, io.github.kotlinmania.hyper.error.Error> {
        val host = req.uri().host().expect("uri has no host")
        val port = req.uri().portU16().expect("uri has no port")
        val stream = TokioIo.new(TkTcpStream.connect(RustAllocString.from("$host:$port")).unwrap())
        return if (this.http2Only) {
            var (sender, conn) = io.github.kotlinmania.hyper.client.conn.http1.Builder.new(TokioExecutor).handshake(stream).unwrap()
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

        public fun new(): TestClient {
            return TestClient(http2Only = false)
        }
    }
}

public class ServerHttp1Tests {
    @kotlin.test.Test
    public fun http1AllowHalfClose() {
        val (listener, addr) = setupTcpListener()
        val t1 = spawn({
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
                TokioTimer.sleep(Duration.fromMillis(500uL)).map({ Result.Ok<Any?, io.github.kotlinmania.hyper.error.Error>(Response.new(Empty.new())) })
            }))
            .unwrap()
        t1.join().expect("client thread")
    }

    @kotlin.test.Test
    public fun disconnectAfterReadingRequestBeforeResponding() {
        val (listener, addr) = setupTcpListener()
        spawn({
            var tcp = connect(addr)
            tcp.writeAll("GET / HTTP/1.1\r\n\r\n".encodeToByteArray()).unwrap()
        })
        val (socket, _) = listener.accept().unwrap()
        val socket1 = TokioIo.new(socket)
        Builder.new().halfClose(false).serveConnection(socket1, serviceFn({
            TokioTimer.sleep(Duration.fromSecs(2uL)).map({
                error("response future should have been dropped")
            })
        })).expectErr("socket disconnected")
    }

    @kotlin.test.Test
    public fun maxBufSizePanicTooSmall() {
        kotlin.test.assertFails(block = fun() {
            val MAX: Int = 8191
            Builder.new().maxBufSize(MAX)
        })
    }

    @kotlin.test.Test
    public fun maxBufSizeNoPanic() {
        val MAX: Int = 8193
        Builder.new().maxBufSize(MAX)
    }

    @kotlin.test.Test
    public fun maxBufSize() {
        val MAX: Int = 16000
        val (listener, addr) = setupTcpListener()
        spawn({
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
        Builder.new().maxBufSize(MAX).serveConnection(socket1, HelloWorld()).expectErr("should TooLarge error")
    }

    @kotlin.test.Test
    public fun maxBufSizeSplitHeaderBoundary() {
        val MAX: Int = 8192
        val (listener, addr) = setupTcpListener()
        spawn({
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
        Builder.new().maxBufSize(MAX).serveConnection(socket1, HelloWorld()).expectErr("should TooLarge error")
    }

    @kotlin.test.Test
    public fun maxHeaderSizeExceeded() {
        val MAX_HEADER: Int = 512
        val (listener, addr) = setupTcpListener()
        spawn({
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
        Builder.new().maxHeaderSize(MAX_HEADER).serveConnection(socket1, HelloWorld()).expectErr("should TooLarge error")
    }

    @kotlin.test.Test
    public fun maxHeaderSizeAccepted() {
        val MAX_HEADER: Int = 512
        val (listener, addr) = setupTcpListener()
        spawn({
            var tcp = connect(addr)
            tcp.writeAll("GET / HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n".encodeToByteArray()).expect("write")
            var buf = RustAllocString.new()
            tcp.readToString(buf).expect("read")
            val expected = "HTTP/1.1 200 "
            check(buf[0 until expected.length] == expected)
        })
        val (socket, _) = listener.accept().unwrap()
        val socket1 = TokioIo.new(socket)
        Builder.new().maxHeaderSize(MAX_HEADER).serveConnection(socket1, HelloWorld()).expect("should succeed")
    }

    @kotlin.test.Test
    public fun maxHeaderSizeWithLargeMaxBufSize() {
        val MAX_HEADER: Int = 512
        val MAX_BUF: Int = 64 * 1024
        val (listener, addr) = setupTcpListener()
        spawn({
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
        Builder.new().maxBufSize(MAX_BUF).maxHeaderSize(MAX_HEADER).serveConnection(socket1, HelloWorld()).expectErr("should TooLarge error even with large max_buf_size")
    }

    @kotlin.test.Test
    public fun gracefulShutdownBeforeFirstRequestNoBlock() {
        val (listener, addr) = setupTcpListener()
        io.github.kotlinmania.tokio.spawn(run {
            val socket = listener.accept().unwrap().first
            val socket1 = TokioIo.new(socket)
            val future = Builder.new().serveConnection(socket1, HelloWorld())
            pin(future)
            future.asMut().gracefulShutdown()
            future.unwrap()
        })
        var stream = TkTcpStream.connect(addr).unwrap()
        val buf = Vec.new()
        timeout(Duration.fromSecs(5uL), stream.readToEnd(buf)).expect("timed out waiting for graceful shutdown").expect("error receiving response")
    }
}
