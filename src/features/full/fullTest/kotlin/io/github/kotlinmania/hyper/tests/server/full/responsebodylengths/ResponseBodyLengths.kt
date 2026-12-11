// port-lint: tests tests/server.rs
package io.github.kotlinmania.hyper.tests.server.full.responsebodylengths

import io.github.kotlinmania.bytes.bytes.Bytes
import io.github.kotlinmania.futureschannel.oneshot
import io.github.kotlinmania.futuresutil.future
import io.github.kotlinmania.futuresutil.future.Either
import io.github.kotlinmania.futuresutil.future.FutureExt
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
import io.github.kotlinmania.hyper.body.incoming.Incoming as IncomingBody
import io.github.kotlinmania.hyper.rt.io.Read as AsyncRead
import io.github.kotlinmania.hyper.rt.io.Write as AsyncWrite
import io.github.kotlinmania.hyper.rt.timer.Timer
import io.github.kotlinmania.hyper.service.service.Service
import io.github.kotlinmania.hyper.service.util.serviceFn
import io.github.kotlinmania.hyper.tests.server.full.*
import io.github.kotlinmania.prettyenvlogger.tryInit
import io.github.kotlinmania.rustlang.alloc.io.read.Read
import io.github.kotlinmania.rustlang.alloc.string.RustAllocString
import io.github.kotlinmania.rustlang.core.future.future.Future
import io.github.kotlinmania.rustlang.core.io.write.Write
import io.github.kotlinmania.rustlang.core.mem.get
import io.github.kotlinmania.rustlang.core.net.socketaddr.SocketAddr
import io.github.kotlinmania.rustlang.core.pin.Pin
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.slice.len
import io.github.kotlinmania.rustlang.core.str.len
import io.github.kotlinmania.rustlang.core.sync.atomic.AtomicBool
import io.github.kotlinmania.rustlang.core.sync.atomic.AtomicUsize
import io.github.kotlinmania.rustlang.core.sync.atomic.Ordering
import io.github.kotlinmania.rustlang.core.task.poll.Poll
import io.github.kotlinmania.rustlang.core.task.wake.Context
import io.github.kotlinmania.rustlang.core.time.Duration
import io.github.kotlinmania.rustlang.std.net.Shutdown
import io.github.kotlinmania.rustlang.std.net.TcpListener as StdTcpListener
import io.github.kotlinmania.rustlang.std.net.TcpStream
import io.github.kotlinmania.rustlang.std.sync.nonpoison.mutex.Mutex
import io.github.kotlinmania.tokio.io.AsyncReadExt
import io.github.kotlinmania.tokio.io.AsyncWriteExt
import io.github.kotlinmania.tokio.io.util.DuplexStream
import io.github.kotlinmania.tokio.net.TcpListener
import io.github.kotlinmania.tokio.net.TcpListener as TkTcpListener
import io.github.kotlinmania.tokio.net.TcpStream as TkTcpStream

public open class TestCase(
    public var version: Int,
    public var headers: List<Pair<String, String>>,
    public var body: Bd,
    public var expectsChunked: Boolean,
    public var expectsConLen: Boolean,
)

public sealed class Bd {
    public data class Known(public var value: String) : Bd()
    public data class Unknown(public var value: String) : Bd()
}

internal fun runTest(case: TestCase) {
    tryInit()
    check(case.version == 0 || case.version == 1) { "TestCase.version must 0 or 1" }
    val server = serve()
    var reply = server.reply()
    for (header in case.headers) {
        reply = reply.header(header.first, header.second)
    }
    val bodyStr = when (val matchVal = case.body) {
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
    var req = connect(server.addr())
    req.append("GET / HTTP/1.${case.version}\r\nHost: example.domain\r\nConnection: close\r\n\r\n")
    var body1 = RustAllocString.new()
    req.readToString(body1).unwrap()
    check(case.expectsChunked == hasHeader(body1, "transfer-encoding:"))
    check(case.expectsChunked == hasHeader(body1, "chunked\r\n"))
    check(case.expectsConLen == hasHeader(body1, "content-length:"))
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

public class ServerFullTests {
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
        val res = client.get(uri)!!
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
        val res = client.get(uri)!!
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
        val res = client.get(uri)!!
        check(res.headers().get("content-length") == null)
        check(res.body().sizeHint().exact() == 0)
    }
}
